/*-------------------------------------------------------------------------
 *
 * pg_install.c
 *	  Install, remove and package third-party extensions for AlohaDB.
 *
 * A package is a zip archive holding manifest.json plus:
 *		extension/<file>			control and SQL script files
 *		lib/<platform>/<file>		shared libraries, one directory per platform
 *		doc/<file>					optional documentation
 * The manifest names the package, its version and its ABI ("alohadb-22"
 * for libraries built against AlohaDB, "postgresql-19" for libraries built
 * against stock PostgreSQL 19, which the server loads only when
 * extension_abi_compat = 'pg19'), and the SHA-256 of every file.
 *
 * Installed packages are recorded in <sharedir>/pg_install/packages; removed
 * extensions (built-in or third-party) are kept in
 * <sharedir>/pg_install/removed until they are restored or deleted.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * src/bin/pg_install/pg_install.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres_fe.h"

#include <dirent.h>
#include <signal.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <time.h>
#ifndef WIN32
#include <unistd.h>
#endif

#include "common/cryptohash.h"
#include "common/extension_conflicts.h"
#include "common/jsonapi.h"
#include "common/logging.h"
#include "common/sha2.h"
#include "common/string.h"
#include "fe_utils/connect_utils.h"
#include "fe_utils/simple_list.h"
#include "getopt_long.h"
#include "libpq-fe.h"
#include "mb/pg_wchar.h"
#include "pi_zip.h"
#include "pqexpbuffer.h"

/* ---------------------------------------------------------------- platform */

#if defined(__linux__)
#define PI_OS "linux"
#elif defined(__APPLE__)
#define PI_OS "macos"
#elif defined(WIN32)
#define PI_OS "windows"
#elif defined(__FreeBSD__)
#define PI_OS "freebsd"
#else
#define PI_OS "unknown"
#endif

#if defined(__x86_64__) || defined(_M_X64)
#define PI_ARCH "x86_64"
#elif defined(__aarch64__) || defined(_M_ARM64)
#if defined(__APPLE__)
#define PI_ARCH "arm64"
#else
#define PI_ARCH "aarch64"
#endif
#else
#define PI_ARCH "unknown"
#endif

#define PI_PLATFORM PI_OS "-" PI_ARCH

#define ABI_ALOHADB "alohadb-" PG_MAJORVERSION
#define ABI_PG19 "postgresql-19"
#define RECEIPT_HEADER "pg_install-receipt 1"

typedef enum
{
	MODE_INSTALL,
	MODE_INFO,
	MODE_LIST,
	MODE_REMOVE,
	MODE_RESTORE,
	MODE_DELETE,
	MODE_BUILD,
	MODE_PACK,
} Mode;

/* An installed or removed unit: a package, or one built-in extension */
typedef struct Unit
{
	char	   *name;
	bool		is_package;
	bool		removed;
	char	   *version;
	char	   *abi;
	SimpleStringList exts;
	SimpleStringList files;		/* share/..., lib/..., doc/... */
	SimpleStringList libs;		/* library base names it references */
} Unit;

/* What a control file tells us */
typedef struct Control
{
	char	   *name;
	char	   *default_version;
	char	   *module_pathname;
	char	   *directory;
	char	   *comment;
	SimpleStringList requires;
	SimpleStringList libs;		/* library base names it references */
	SimpleStringList files;		/* its control and script files */
} Control;

typedef struct Usage
{
	char	   *ext;
	char	   *db;
} Usage;

typedef struct Manifest
{
	int			format;
	char	   *name;
	char	   *version;
	char	   *abi;
	char	   *description;
	bool		preload;
	int			nfiles;
	char	  **paths;
	char	  **hashes;
} Manifest;

static const char *progname;
static char my_exec_path[MAXPGPATH];
static char share_dir[MAXPGPATH];
static char lib_dir[MAXPGPATH];
static char doc_dir[MAXPGPATH];
static char ext_dir[MAXPGPATH];
static char state_dir[MAXPGPATH];
static char pkgs_dir[MAXPGPATH];
static char removed_dir[MAXPGPATH];
static char lock_path[MAXPGPATH];
static bool lock_held = false;

static bool dry_run = false;
static bool force = false;
static bool assume_yes = false;
static bool offline = false;
static bool all_unused = false;
static bool only_unused = false;
static ConnParams cparams;

static Unit *units;
static int	nunits;
static Control *controls;
static int	ncontrols;

static bool server_checked = false;
static char *server_abi_compat;
static SimpleStringList server_preload;	/* libraries the server needs */
static int	unchecked_dbs = 0;	/* databases we could not look into */
static Usage *ext_usage;
static int	nusage;

/* ---------------------------------------------------------------- helpers */

/* Canonical platform name, as used by the release archives (macos-arm64,
 * linux-aarch64, windows-x86_64, ...) */
static char *
normalize_platform(const char *p)
{
	char	   *s = pg_strdup(p);
	char	   *dash;
	const char *os;
	const char *arch;

	for (char *c = s; *c; c++)
		*c = pg_tolower((unsigned char) *c);
	dash = strchr(s, '-');
	if (dash == NULL)
		return s;
	*dash = '\0';
	os = s;
	arch = dash + 1;
	if (strcmp(os, "darwin") == 0 || strcmp(os, "osx") == 0)
		os = "macos";
	if (strcmp(arch, "amd64") == 0 || strcmp(arch, "x64") == 0)
		arch = "x86_64";
	if (strcmp(arch, "arm64") == 0 || strcmp(arch, "aarch64") == 0)
		arch = strcmp(os, "macos") == 0 ? "arm64" : "aarch64";
	return psprintf("%s-%s", os, arch);
}

static bool
same_platform(const char *a, const char *b)
{
	return strcmp(normalize_platform(a), normalize_platform(b)) == 0;
}

static bool
valid_chars(const char *s, const char *extra)
{
	for (const char *c = s; *c; c++)
		if (!(isalnum((unsigned char) *c) || strchr(extra, *c)))
			return false;
	return true;
}

/* Extension and package names */
static bool
valid_name(const char *s)
{
	size_t		len = strlen(s);

	return len > 0 && len < NAMEDATALEN && valid_chars(s, "_.-") &&
		s[0] != '-' && s[0] != '.' && s[len - 1] != '-' &&
		strstr(s, "--") == NULL;
}

static bool
valid_version(const char *s)
{
	size_t		len = strlen(s);

	return len > 0 && len <= 64 && valid_chars(s, "_.+~-") &&
		s[0] != '-' && s[len - 1] != '-' && strstr(s, "--") == NULL;
}

static bool
valid_filename(const char *s)
{
	size_t		len = strlen(s);

	return len > 0 && len <= 255 && valid_chars(s, "_.+-") && s[0] != '.';
}

static bool
has_suffix(const char *s, const char *suffix)
{
	size_t		ls = strlen(s),
				lx = strlen(suffix);

	return ls >= lx && pg_strcasecmp(s + ls - lx, suffix) == 0;
}

static bool
path_exists(const char *path)
{
	struct stat st;

	return stat(path, &st) == 0;
}

static bool
is_dir(const char *path)
{
	struct stat st;

	return stat(path, &st) == 0 && S_ISDIR(st.st_mode);
}

/* Absolute path of an install-relative path (share/..., lib/..., doc/...) */
static char *
abs_path(const char *rel)
{
	if (strncmp(rel, "share/", 6) == 0)
		return psprintf("%s/%s", share_dir, rel + 6);
	if (strncmp(rel, "lib/", 4) == 0)
		return psprintf("%s/%s", lib_dir, rel + 4);
	if (strncmp(rel, "doc/", 4) == 0)
		return psprintf("%s/%s", doc_dir, rel + 4);
	pg_fatal("internal error: bad install path \"%s\"", rel);
	return NULL;				/* keep compiler quiet */
}

static char *
read_file(const char *path, size_t *len)
{
	FILE	   *f = fopen(path, PG_BINARY_R);
	struct stat st;
	char	   *buf;

	if (f == NULL)
		return NULL;
	if (fstat(fileno(f), &st) != 0)
	{
		fclose(f);
		return NULL;
	}
	buf = pg_malloc(st.st_size + 1);
	if (fread(buf, 1, st.st_size, f) != (size_t) st.st_size)
	{
		fclose(f);
		pg_free(buf);
		return NULL;
	}
	fclose(f);
	buf[st.st_size] = '\0';
	if (len)
		*len = st.st_size;
	return buf;
}

static void
write_file(const char *path, const void *data, size_t len, int mode)
{
	int			fd;

	fd = open(path, O_WRONLY | O_CREAT | O_TRUNC | PG_BINARY, mode);
	if (fd < 0)
		pg_fatal("could not create file \"%s\": %m", path);
	if (len > 0 && write(fd, data, len) != (ssize_t) len)
		pg_fatal("could not write file \"%s\": %m", path);
	if (close(fd) != 0)
		pg_fatal("could not write file \"%s\": %m", path);
#ifndef WIN32
	if (chmod(path, mode) != 0)
		pg_fatal("could not set permissions of \"%s\": %m", path);
#endif
}

static void
make_parent_dir(const char *path)
{
	char		dir[MAXPGPATH];

	strlcpy(dir, path, sizeof(dir));
	get_parent_directory(dir);
	if (dir[0] && !is_dir(dir) && pg_mkdir_p(dir, 0755) != 0)
		pg_fatal("could not create directory \"%s\": %m", dir);
}

/* Copies a file or directory tree */
static bool
copy_path(const char *from, const char *to)
{
	struct stat st;

	if (stat(from, &st) != 0)
		return false;
	if (S_ISDIR(st.st_mode))
	{
		DIR		   *d;
		struct dirent *de;
		bool		ok = true;

		if (mkdir(to, 0755) != 0 && errno != EEXIST)
			return false;
		if ((d = opendir(from)) == NULL)
			return false;
		while (ok && (de = readdir(d)) != NULL)
			if (strcmp(de->d_name, ".") != 0 && strcmp(de->d_name, "..") != 0)
				ok = copy_path(psprintf("%s/%s", from, de->d_name),
							   psprintf("%s/%s", to, de->d_name));
		closedir(d);
		return ok;
	}
	else
	{
		size_t		len;
		char	   *data = read_file(from, &len);
		int			fd;
		bool		ok;

		if (data == NULL)
			return false;
		fd = open(to, O_WRONLY | O_CREAT | O_TRUNC | PG_BINARY, st.st_mode & 0777);
		ok = fd >= 0 && (len == 0 || write(fd, data, len) == (ssize_t) len);
		if (fd >= 0 && close(fd) != 0)
			ok = false;
		pg_free(data);
		return ok;
	}
}

/*
 * Moves a file or directory, copying when rename() cannot.  Returns false
 * (after reporting why) on failure, leaving "from" in place.
 */
static bool
try_move_path(const char *from, const char *to)
{
	make_parent_dir(to);
	if (rename(from, to) == 0)
		return true;
	if (errno == EXDEV)
	{
		if (copy_path(from, to))
		{
			if (is_dir(from) ? rmtree(from, true) : unlink(from) == 0)
				return true;
		}
		else if (path_exists(to))
			(void) (is_dir(to) ? rmtree(to, true) : unlink(to) == 0);
	}
	pg_log_error("could not move \"%s\" to \"%s\": %m", from, to);
	return false;
}

static void
move_path(const char *from, const char *to)
{
	if (!try_move_path(from, to))
		exit(1);
}

static void
delete_path(const char *path)
{
	if (is_dir(path))
	{
		if (!rmtree(path, true))
			pg_fatal("could not remove directory \"%s\"", path);
	}
	else if (unlink(path) != 0 && errno != ENOENT)
		pg_fatal("could not remove file \"%s\": %m", path);
}

static char *
sha256_hex(const void *data, size_t len)
{
	pg_cryptohash_ctx *ctx = pg_cryptohash_create(PG_SHA256);
	uint8		digest[PG_SHA256_DIGEST_LENGTH];
	char	   *hex = pg_malloc(PG_SHA256_DIGEST_LENGTH * 2 + 1);

	if (ctx == NULL || pg_cryptohash_init(ctx) < 0 ||
		pg_cryptohash_update(ctx, data, len) < 0 ||
		pg_cryptohash_final(ctx, digest, sizeof(digest)) < 0)
		pg_fatal("could not compute SHA-256: %s", pg_cryptohash_error(ctx));
	pg_cryptohash_free(ctx);
	for (int i = 0; i < PG_SHA256_DIGEST_LENGTH; i++)
		sprintf(hex + i * 2, "%02x", digest[i]);
	return hex;
}

static void
release_lock(void)
{
	if (lock_held)
		unlink(lock_path);
	lock_held = false;
}

/* Only one pg_install may change an installation at a time */
static void
acquire_lock(void)
{
	int			fd;
	char		pid[32];

	if (!is_dir(state_dir) && pg_mkdir_p(state_dir, 0755) != 0)
		pg_fatal("could not create directory \"%s\": %m", state_dir);
	fd = open(lock_path, O_WRONLY | O_CREAT | O_EXCL, 0644);
#ifndef WIN32
	if (fd < 0 && errno == EEXIST)
	{
		/* take over the lock of a pg_install that died */
		char	   *text = read_file(lock_path, NULL);
		int			owner = text ? atoi(text) : 0;

		if (owner > 0 && kill(owner, 0) != 0 && errno == ESRCH)
		{
			pg_log_warning("removing stale lock file \"%s\" (process %d is gone)", lock_path, owner);
			unlink(lock_path);
			fd = open(lock_path, O_WRONLY | O_CREAT | O_EXCL, 0644);
		}
		else
			errno = EEXIST;
	}
#endif
	if (fd < 0)
	{
		if (errno == EEXIST)
			pg_fatal("another pg_install is running (lock file \"%s\" exists); remove it if not",
					 lock_path);
		pg_fatal("could not create lock file \"%s\": %m", lock_path);
	}
	snprintf(pid, sizeof(pid), "%d\n", (int) getpid());
	if (write(fd, pid, strlen(pid)) < 0)
		pg_log_warning("could not write lock file \"%s\": %m", lock_path);
	close(fd);
	lock_held = true;
	atexit(release_lock);
}

static bool
confirm(const char *question)
{
	char		answer[16];

	bool		interactive;

	if (assume_yes)
		return true;
#ifdef WIN32
	{
		/* isatty() is also true for NUL: ask whether stdin is a console */
		DWORD		mode;

		interactive = GetConsoleMode(GetStdHandle(STD_INPUT_HANDLE), &mode) != 0;
	}
#else
	interactive = isatty(fileno(stdin));
#endif
	if (!interactive)
		pg_fatal("%s: use --yes to confirm when not running interactively", question);
	printf("%s [y/N] ", question);
	fflush(stdout);
	if (fgets(answer, sizeof(answer), stdin) == NULL)
		return false;
	return answer[0] == 'y' || answer[0] == 'Y';
}

static char *
list_join(const SimpleStringList *l, const char *sep)
{
	PQExpBufferData buf;
	char	   *res;

	initPQExpBuffer(&buf);
	for (SimpleStringListCell *c = l->head; c; c = c->next)
		appendPQExpBuffer(&buf, "%s%s", buf.len ? sep : "", c->val);
	res = pg_strdup(buf.data);
	termPQExpBuffer(&buf);
	return res;
}

/* Library base name from '$libdir/foo', 'foo.so', '/abs/path/foo.so' */
static char *
library_base(const char *ref)
{
	const char *b = last_dir_separator(ref);
	char	   *name = pg_strdup(b ? b + 1 : ref);

	if (has_suffix(name, DLSUFFIX))
		name[strlen(name) - strlen(DLSUFFIX)] = '\0';
	return name;
}

/* ------------------------------------------------------------ magic blocks */

/* Mirrors Pg_magic_struct in fmgr.h (identical in PostgreSQL 19) */
typedef struct PiMagic
{
	int			len;
	int			version;
	int			funcmaxargs;
	int			indexmaxkeys;
	int			namedatalen;
	int			float8byval;
	char		abi_extra[32];
	const char *name;
	const char *modversion;
} PiMagic;

static bool
library_has_magic(const unsigned char *data, size_t len, int version)
{
	PiMagic		m;
	size_t		plen = offsetof(PiMagic, name);

	memset(&m, 0, sizeof(m));
	m.len = sizeof(PiMagic);
	m.version = version;
	m.funcmaxargs = FUNC_MAX_ARGS;
	m.indexmaxkeys = INDEX_MAX_KEYS;
	m.namedatalen = NAMEDATALEN;
	m.float8byval = FLOAT8PASSBYVAL;
	strlcpy(m.abi_extra, FMGR_ABI_EXTRA, sizeof(m.abi_extra));
	if (len < plen)
		return false;
	for (size_t i = 0; i + plen <= len; i++)
		if (data[i] == ((unsigned char *) &m)[0] && memcmp(data + i, &m, plen) == 0)
			return true;
	return false;
}

/*
 * Checks that a library carries a magic block for the expected ABI.
 * Returns NULL if so, else a description of the problem.
 */
static char *
check_library_abi(const char *name, const unsigned char *data, size_t len,
				  const char *abi)
{
	int			want = strcmp(abi, ABI_PG19) == 0 ? 1900 : PG_VERSION_NUM / 100;
	int			other = want == 1900 ? PG_VERSION_NUM / 100 : 1900;

	if (library_has_magic(data, len, want))
		return NULL;
	if (library_has_magic(data, len, other))
		return psprintf("library \"%s\" was built for %s, but the package says %s",
						name, other == 1900 ? "PostgreSQL 19" : "AlohaDB " PG_MAJORVERSION,
						abi);
	return psprintf("library \"%s\" has no magic block for %s on this platform "
					"(built for another PostgreSQL version or platform?)", name, abi);
}

/*
 * Checks that a library is for this CPU (ELF e_machine, Mach-O cputype, PE
 * machine).  Returns NULL if so (or if the format is not recognized), else
 * a description of the problem.
 */
static char *
check_library_arch(const char *name, const unsigned char *d, size_t len)
{
	const char *mine;
	const char *theirs = NULL;

#if defined(__x86_64__) || defined(_M_X64)
	mine = "x86_64";
#elif defined(__aarch64__) || defined(_M_ARM64)
	mine = "aarch64";
#else
	return NULL;
#endif
	if (len >= 20 && memcmp(d, "\x7f" "ELF", 4) == 0)
	{
		unsigned	m = d[5] == 2 ? (d[18] << 8) | d[19] : d[18] | (d[19] << 8);

		theirs = m == 62 ? "x86_64" : m == 183 ? "aarch64" : "another CPU";
	}
	else if (len >= 8 && d[0] == 0xcf && d[1] == 0xfa && d[2] == 0xed && d[3] == 0xfe)
	{
		uint32		cpu = d[4] | (d[5] << 8) | (d[6] << 16) | ((uint32) d[7] << 24);

		theirs = cpu == 0x01000007 ? "x86_64" : cpu == 0x0100000c ? "aarch64" : "another CPU";
	}
	else if (len >= 8 && d[0] == 0xca && d[1] == 0xfe && d[2] == 0xba && d[3] == 0xbe)
	{
		/* universal binary: accept it if one of its slices is ours */
		uint32		n = ((uint32) d[4] << 24) | (d[5] << 16) | (d[6] << 8) | d[7];
		uint32		want = strcmp(mine, "x86_64") == 0 ? 0x01000007 : 0x0100000c;

		for (uint32 i = 0; i < n && 8 + (i + 1) * 20 <= len; i++)
		{
			const unsigned char *a = d + 8 + i * 20;

			if ((((uint32) a[0] << 24) | (a[1] << 16) | (a[2] << 8) | a[3]) == want)
				return NULL;
		}
		theirs = "other CPUs";
	}
	else if (len >= 0x40 && d[0] == 'M' && d[1] == 'Z')
	{
		uint32		pe = d[0x3c] | (d[0x3d] << 8) | (d[0x3e] << 16) | ((uint32) d[0x3f] << 24);

		if ((size_t) pe + 6 <= len && memcmp(d + pe, "PE\0\0", 4) == 0)
		{
			unsigned	m = d[pe + 4] | (d[pe + 5] << 8);

			theirs = m == 0x8664 ? "x86_64" : m == 0xaa64 ? "aarch64" : "another CPU";
		}
	}
	if (theirs == NULL || strcmp(theirs, mine) == 0)
		return NULL;
	return psprintf("library \"%s\" is built for %s, not for this %s machine", name, theirs, mine);
}

/* ---------------------------------------------------------------- controls */

static void
parse_control(const char *name, const char *text, Control *c)
{
	const char *p = text;

	memset(c, 0, sizeof(Control));
	c->name = pg_strdup(name);
	while (*p)
	{
		const char *ks,
				   *ke;
		char	   *key;
		PQExpBufferData val;

		while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n')
			p++;
		if (*p == '#')
		{
			while (*p && *p != '\n')
				p++;
			continue;
		}
		if (*p == '\0')
			break;
		ks = p;
		while (*p && (isalnum((unsigned char) *p) || *p == '_'))
			p++;
		ke = p;
		while (*p == ' ' || *p == '\t')
			p++;
		if (*p == '=')
			p++;
		while (*p == ' ' || *p == '\t')
			p++;
		initPQExpBuffer(&val);
		if (*p == '\'')
		{
			p++;
			while (*p)
			{
				if (*p == '\'' && p[1] == '\'')
				{
					appendPQExpBufferChar(&val, '\'');
					p += 2;
				}
				else if (*p == '\'')
				{
					p++;
					break;
				}
				else
					appendPQExpBufferChar(&val, *p++);
			}
		}
		else
			while (*p && *p != '\n' && *p != '#' && *p != ' ' && *p != '\t' && *p != '\r')
				appendPQExpBufferChar(&val, *p++);
		while (*p && *p != '\n')
			p++;
		key = pnstrdup(ks, ke - ks);
		if (strcmp(key, "default_version") == 0)
			c->default_version = pg_strdup(val.data);
		else if (strcmp(key, "module_pathname") == 0)
			c->module_pathname = pg_strdup(val.data);
		else if (strcmp(key, "directory") == 0)
			c->directory = pg_strdup(val.data);
		else if (strcmp(key, "comment") == 0)
			c->comment = pg_strdup(val.data);
		else if (strcmp(key, "requires") == 0)
		{
			char	   *s = pg_strdup(val.data);

			for (char *tok = strtok(s, ", \t"); tok; tok = strtok(NULL, ", \t"))
				simple_string_list_append(&c->requires, tok);
		}
		termPQExpBuffer(&val);
	}
	if (c->module_pathname)
	{
		char	   *b = library_base(c->module_pathname);

		simple_string_list_append(&c->libs, b);
	}
}

/* Adds library references ('$libdir/foo') found in SQL script text */
static void
scan_script_libs(const char *text, SimpleStringList *libs)
{
	for (const char *p = strstr(text, "$libdir/"); p; p = strstr(p, "$libdir/"))
	{
		const char *s = p + strlen("$libdir/");
		const char *e = s;
		char	   *name;

		while (isalnum((unsigned char) *e) || *e == '_' || *e == '-' || *e == '.')
			e++;
		name = library_base(pnstrdup(s, e - s));
		if (*name && !simple_string_list_member(libs, name))
			simple_string_list_append(libs, name);
		p = e;
	}
}

/*
 * Reads an installed extension's control file and finds its script files
 * and the libraries it references.
 */
static void
load_control(const char *name, Control *c)
{
	char	   *path = psprintf("%s/%s.control", ext_dir, name);
	char	   *text = read_file(path, NULL);
	char	   *sdir;
	char	   *srel;
	DIR		   *d;
	struct dirent *de;
	char	   *prefix = psprintf("%s--", name);

	if (text == NULL)
		pg_fatal("could not read file \"%s\": %m", path);
	parse_control(name, text, c);
	simple_string_list_append(&c->files, psprintf("share/extension/%s.control", name));

	if (c->directory && is_absolute_path(c->directory))
	{
		pg_log_warning("extension \"%s\" keeps its scripts in \"%s\", outside the installation; they are not managed",
					   name, c->directory);
		return;
	}
	sdir = c->directory ? psprintf("%s/%s", share_dir, c->directory) : pg_strdup(ext_dir);
	srel = c->directory ? psprintf("share/%s", c->directory) : pg_strdup("share/extension");
	d = opendir(sdir);
	if (d == NULL)
		return;
	while ((de = readdir(d)) != NULL)
	{
		if (strncmp(de->d_name, prefix, strlen(prefix)) != 0)
			continue;
		if (has_suffix(de->d_name, ".sql") || has_suffix(de->d_name, ".control"))
		{
			char	   *script;

			simple_string_list_append(&c->files, psprintf("%s/%s", srel, de->d_name));
			script = read_file(psprintf("%s/%s", sdir, de->d_name), NULL);
			if (script)
				scan_script_libs(script, &c->libs);
		}
	}
	closedir(d);
}

/* Adds the files of the named libraries (and their JIT bitcode) to a list */
static void
add_library_files(const SimpleStringList *libs, SimpleStringList *files)
{
	for (SimpleStringListCell *l = libs->head; l; l = l->next)
	{
		char	   *f = psprintf("lib/%s%s", l->val, DLSUFFIX);
		char	   *bc = psprintf("lib/bitcode/%s", l->val);
		char	   *bci = psprintf("lib/bitcode/%s.index.bc", l->val);

		if (path_exists(abs_path(f)) && !simple_string_list_member(files, f))
			simple_string_list_append(files, f);
		if (path_exists(abs_path(bc)) && !simple_string_list_member(files, bc))
			simple_string_list_append(files, bc);
		if (path_exists(abs_path(bci)) && !simple_string_list_member(files, bci))
			simple_string_list_append(files, bci);
	}
}

/* ---------------------------------------------------------------- receipts */

/* Receipt values are one line each: never let a value add a line */
static const char *
receipt_value(const char *v)
{
	char	   *s = pg_strdup(v);

	for (char *c = s; *c; c++)
		if ((unsigned char) *c < 0x20)
			*c = '?';
	return s;
}

/* An install-relative path we are willing to act on */
static bool
valid_install_path(const char *p)
{
	const char *rest;

	if (strncmp(p, "share/", 6) == 0)
		rest = p + 6;
	else if (strncmp(p, "lib/", 4) == 0 || strncmp(p, "doc/", 4) == 0)
		rest = p + 4;
	else
		return false;
	if (*rest == '\0' || strstr(p, "..") || strstr(p, "//") || strchr(p, '\\') ||
		p[strlen(p) - 1] == '/')
		return false;
	for (const char *c = p; *c; c++)
		if ((unsigned char) *c < 0x20)
			return false;
	return true;
}

static void
write_receipt(const char *path, const Unit *u)
{
	PQExpBufferData buf;

	initPQExpBuffer(&buf);
	appendPQExpBuffer(&buf, "%s\nkind %s\nname %s\n", RECEIPT_HEADER,
					  u->is_package ? "package" : "builtin", receipt_value(u->name));
	if (u->version)
		appendPQExpBuffer(&buf, "version %s\n", receipt_value(u->version));
	if (u->abi)
		appendPQExpBuffer(&buf, "abi %s\n", receipt_value(u->abi));
	for (SimpleStringListCell *c = u->exts.head; c; c = c->next)
		appendPQExpBuffer(&buf, "extension %s\n", receipt_value(c->val));
	for (SimpleStringListCell *c = u->libs.head; c; c = c->next)
		appendPQExpBuffer(&buf, "library %s\n", receipt_value(c->val));
	for (SimpleStringListCell *c = u->files.head; c; c = c->next)
		appendPQExpBuffer(&buf, "file %s\n", c->val);
	make_parent_dir(path);
	write_file(path, buf.data, buf.len, 0644);
	termPQExpBuffer(&buf);
}

static bool
read_receipt(const char *path, Unit *u)
{
	char	   *text = read_file(path, NULL);
	char	   *line;
	char	   *next;

	memset(u, 0, sizeof(Unit));
	if (text == NULL || strncmp(text, RECEIPT_HEADER "\n", strlen(RECEIPT_HEADER) + 1) != 0)
		return false;
	for (line = text; line && *line; line = next)
	{
		char	   *sp;
		char	   *val;

		next = strchr(line, '\n');
		if (next)
			*next++ = '\0';
		sp = strchr(line, ' ');

		pg_strip_crlf(line);
		if (sp == NULL)
			continue;
		*sp = '\0';
		val = sp + 1;
		if (strcmp(line, "kind") == 0)
			u->is_package = strcmp(val, "package") == 0;
		else if (strcmp(line, "name") == 0)
			u->name = pg_strdup(val);
		else if (strcmp(line, "version") == 0)
			u->version = pg_strdup(val);
		else if (strcmp(line, "abi") == 0)
			u->abi = pg_strdup(val);
		else if (strcmp(line, "extension") == 0)
			simple_string_list_append(&u->exts, val);
		else if (strcmp(line, "library") == 0)
			simple_string_list_append(&u->libs, val);
		else if (strcmp(line, "file") == 0)
		{
			/* never trust a path that could leave the installation */
			if (!valid_install_path(val))
				pg_fatal("receipt \"%s\" contains an invalid path \"%s\"", path, val);
			simple_string_list_append(&u->files, val);
		}
	}
	return u->name != NULL;
}

/* --------------------------------------------------------------- inventory */

static Unit *
add_unit(void)
{
	units = pg_realloc(units, sizeof(Unit) * (nunits + 1));
	memset(&units[nunits], 0, sizeof(Unit));
	return &units[nunits++];
}

static Unit *
find_unit(const char *name, bool removed)
{
	for (int i = 0; i < nunits; i++)
		if (units[i].removed == removed && strcmp(units[i].name, name) == 0)
			return &units[i];
	/* a removed group can also be named by any of its extensions */
	if (removed)
		for (int i = 0; i < nunits; i++)
			if (units[i].removed && !units[i].is_package &&
				simple_string_list_member(&units[i].exts, name))
				return &units[i];
	return NULL;
}

/* The present unit that provides an extension, or NULL */
static Unit *
unit_of_extension(const char *ext)
{
	for (int i = 0; i < nunits; i++)
		if (!units[i].removed && simple_string_list_member(&units[i].exts, ext))
			return &units[i];
	return NULL;
}

/* Who owns an install-relative path: a package name, or NULL */
static const char *
file_owner(const char *rel)
{
	for (int i = 0; i < nunits; i++)
		if (!units[i].removed && units[i].is_package &&
			simple_string_list_member(&units[i].files, rel))
			return units[i].name;
	return NULL;
}

static int
unit_cmp(const void *a, const void *b)
{
	return strcmp(((const Unit *) a)->name, ((const Unit *) b)->name);
}

static int
control_cmp(const void *a, const void *b)
{
	return strcmp(((const Control *) a)->name, ((const Control *) b)->name);
}

static void
load_inventory(void)
{
	DIR		   *d;
	struct dirent *de;

	/* installed packages */
	d = opendir(pkgs_dir);
	if (d)
	{
		while ((de = readdir(d)) != NULL)
		{
			Unit		u;

			if (!has_suffix(de->d_name, ".receipt"))
				continue;
			if (!read_receipt(psprintf("%s/%s", pkgs_dir, de->d_name), &u))
				pg_fatal("could not read receipt \"%s/%s\"", pkgs_dir, de->d_name);
			*add_unit() = u;
		}
		closedir(d);
	}

	/* every extension with a control file */
	d = opendir(ext_dir);
	if (d == NULL)
		pg_fatal("could not open directory \"%s\": %m", ext_dir);
	while ((de = readdir(d)) != NULL)
	{
		char	   *name;

		if (!has_suffix(de->d_name, ".control") || strstr(de->d_name, "--"))
			continue;
		name = pnstrdup(de->d_name, strlen(de->d_name) - strlen(".control"));
		controls = pg_realloc(controls, sizeof(Control) * (ncontrols + 1));
		load_control(name, &controls[ncontrols++]);
	}
	closedir(d);
	/* directory order varies between file systems; keep groups stable */
	qsort(controls, ncontrols, sizeof(Control), control_cmp);

	/*
	 * Extensions not installed by a package are built-ins.  Built-ins that
	 * share a library (e.g. jsonb_plperl and jsonb_plperlu) form one unit,
	 * so they are removed and restored together.
	 */
	{
		int		   *grp = pg_malloc(sizeof(int) * (ncontrols + 1));
		int		   *unit_of_root = pg_malloc(sizeof(int) * (ncontrols + 1));
		bool	   *builtin = pg_malloc0(sizeof(bool) * (ncontrols + 1));
		int			npkgunits = nunits;

		for (int i = 0; i < ncontrols; i++)
		{
			grp[i] = i;
			unit_of_root[i] = -1;
			builtin[i] = unit_of_extension(controls[i].name) == NULL;
		}
		for (int i = 0; i < ncontrols; i++)
			for (int j = i + 1; j < ncontrols; j++)
			{
				bool		shared = false;

				if (!builtin[i] || !builtin[j])
					continue;
				for (SimpleStringListCell *l = controls[i].libs.head; l && !shared; l = l->next)
					shared = simple_string_list_member(&controls[j].libs, l->val);
				if (shared)
				{
					int			a = i,
								b = j;

					while (grp[a] != a)
						a = grp[a];
					while (grp[b] != b)
						b = grp[b];
					if (a != b)
						grp[b] = a;
				}
			}
		for (int i = 0; i < ncontrols; i++)
		{
			Control    *c = &controls[i];
			int			root = i;
			Unit	   *u = NULL;

			if (!builtin[i])
				continue;
			while (grp[root] != root)
				root = grp[root];
			if (unit_of_root[root] >= 0)
				u = &units[unit_of_root[root]];
			else
			{
				u = add_unit();
				unit_of_root[root] = nunits - 1;
				u->name = controls[root].name;
				u->version = controls[root].default_version;
			}
			simple_string_list_append(&u->exts, c->name);
			for (SimpleStringListCell *f = c->files.head; f; f = f->next)
				simple_string_list_append(&u->files, f->val);
			for (SimpleStringListCell *l = c->libs.head; l; l = l->next)
				if (!simple_string_list_member(&u->libs, l->val))
					simple_string_list_append(&u->libs, l->val);
			add_library_files(&c->libs, &u->files);
		}
		/* name a group after its library when an extension has that name */
		for (int k = npkgunits; k < nunits; k++)
			for (SimpleStringListCell *e = units[k].exts.head; e; e = e->next)
				if (simple_string_list_member(&units[k].libs, e->val))
				{
					units[k].name = e->val;
					break;
				}
	}

	/* removed units */
	d = opendir(removed_dir);
	if (d)
	{
		while ((de = readdir(d)) != NULL)
		{
			Unit		u;
			char	   *rp;

			if (de->d_name[0] == '.')
				continue;
			rp = psprintf("%s/%s/receipt", removed_dir, de->d_name);
			if (!path_exists(rp))
				continue;
			if (!read_receipt(rp, &u))
				pg_fatal("could not read receipt \"%s\"", rp);
			u.removed = true;
			*add_unit() = u;
		}
		closedir(d);
	}
	qsort(units, nunits, sizeof(Unit), unit_cmp);
}

/* ------------------------------------------------------------------ server */

static PGconn *
connect_to(const char *dbname, bool fail_ok)
{
	ConnParams	cp = cparams;

	/* -d may be a connection string; then only its database name changes */
	if (cp.dbname == NULL)
		cp.dbname = dbname;
	else
		cp.override_dbname = dbname;
	return connectDatabase(&cp, progname, false, fail_ok, true);
}

static PGresult *
run_query(PGconn *conn, const char *sql, bool fail_ok)
{
	PGresult   *res = PQexec(conn, sql);

	if (PQresultStatus(res) != PGRES_TUPLES_OK)
	{
		if (fail_ok)
		{
			PQclear(res);
			return NULL;
		}
		pg_fatal("query failed: %s", PQerrorMessage(conn));
	}
	return res;
}

static bool
same_dir(const char *a, const char *b)
{
	char		ca[MAXPGPATH],
				cb[MAXPGPATH];

#ifndef WIN32
	/* let realpath() allocate: a fixed buffer must be PATH_MAX long */
	char	   *ra = realpath(a, NULL);
	char	   *rb = realpath(b, NULL);

	if (ra && rb)
	{
		a = ra;
		b = rb;
	}
#endif
	strlcpy(ca, a, sizeof(ca));
	strlcpy(cb, b, sizeof(cb));
	canonicalize_path(ca);
	canonicalize_path(cb);
#ifdef WIN32
	return pg_strcasecmp(ca, cb) == 0;
#else
	return strcmp(ca, cb) == 0;
#endif
}

/*
 * Connects to the server that uses this installation and collects which
 * extensions each database has created, the preloaded libraries and
 * extension_abi_compat.  Exits if the server cannot be reached (the user
 * can pass --offline to skip these checks).
 */
static void
gather_server_info(bool need_usage)
{
	PGconn	   *conn = NULL;
	PGresult   *res;
	const char *dbs[] = {"postgres", "template1"};

	if (server_checked || offline)
		return;
	if (cparams.dbname)
		conn = connect_to(NULL, true);
	else
		for (int i = 0; i < lengthof(dbs) && conn == NULL; i++)
			conn = connect_to(dbs[i], true);
	if (conn == NULL)
	{
		pg_log_error("could not connect to the server that uses this installation");
		pg_log_error_hint("Check the connection options (-h, -p, -U), or use --offline to skip the server checks.");
		exit(1);
	}

	res = run_query(conn, "SELECT current_setting('server_version_num')::int / 10000", false);
	if (atoi(PQgetvalue(res, 0, 0)) != PG_VERSION_NUM / 10000)
		pg_fatal("the server is version %s, but this installation is AlohaDB %s; connect to the right server",
				 PQgetvalue(res, 0, 0), PG_MAJORVERSION);
	PQclear(res);

	res = run_query(conn, "SELECT setting FROM pg_catalog.pg_config WHERE name = 'SHAREDIR'", true);
	if (res && PQntuples(res) == 1)
	{
		if (!same_dir(PQgetvalue(res, 0, 0), share_dir))
			pg_fatal("the server uses the installation in \"%s\", not this one (\"%s\"); run that installation's pg_install or connect to the right server",
					 PQgetvalue(res, 0, 0), share_dir);
	}
	else
		pg_log_warning("could not check which installation the server uses (needs superuser or pg_read_all_settings)");
	if (res)
		PQclear(res);

	res = run_query(conn, "SELECT current_setting('extension_abi_compat', true)", false);
	server_abi_compat = PQgetisnull(res, 0, 0) ? pg_strdup("none") : pg_strdup(PQgetvalue(res, 0, 0));
	PQclear(res);

	/*
	 * Libraries the server loads without CREATE EXTENSION: preload settings
	 * (also those set per database or role), archive_library, and logical
	 * decoding output plugins of replication slots.
	 */
	res = run_query(conn,
					"SELECT coalesce(current_setting(n, true), '') FROM unnest(ARRAY["
					"'shared_preload_libraries', 'session_preload_libraries', "
					"'local_preload_libraries', 'archive_library']) n "
					"UNION ALL "
					"SELECT substr(c, strpos(c, '=') + 1) "
					"FROM pg_catalog.pg_db_role_setting, unnest(setconfig) c "
					"WHERE split_part(c, '=', 1) IN ('shared_preload_libraries', "
					"'session_preload_libraries', 'local_preload_libraries') "
					"UNION ALL "
					"SELECT plugin::text FROM pg_catalog.pg_replication_slots WHERE plugin IS NOT NULL",
					false);
	for (int i = 0; i < PQntuples(res); i++)
	{
		char	   *s = pg_strdup(PQgetvalue(res, i, 0));

		for (char *tok = strtok(s, ","); tok; tok = strtok(NULL, ","))
		{
			char	   *t = tok;
			size_t		len;

			while (*t == ' ' || *t == '"')
				t++;
			len = strlen(t);
			while (len > 0 && (t[len - 1] == ' ' || t[len - 1] == '"'))
				t[--len] = '\0';
			if (*t)
				simple_string_list_append(&server_preload, library_base(t));
		}
	}
	PQclear(res);

	if (need_usage)
	{
		res = run_query(conn,
						"SELECT count(*) FROM pg_catalog.pg_database "
						"WHERE NOT datallowconn AND datname <> 'template0'", false);
		unchecked_dbs = atoi(PQgetvalue(res, 0, 0));
		PQclear(res);

		res = run_query(conn,
						"SELECT datname FROM pg_catalog.pg_database "
						"WHERE datallowconn ORDER BY 1", false);
		for (int i = 0; i < PQntuples(res); i++)
		{
			const char *db = PQgetvalue(res, i, 0);
			PGconn	   *dconn = connect_to(db, true);
			PGresult   *er;

			if (dconn == NULL)
				pg_fatal("could not connect to database \"%s\" to check its extensions", db);
			er = run_query(dconn, "SELECT extname FROM pg_catalog.pg_extension", false);
			for (int j = 0; j < PQntuples(er); j++)
			{
				ext_usage = pg_realloc(ext_usage, sizeof(Usage) * (nusage + 1));
				ext_usage[nusage].ext = pg_strdup(PQgetvalue(er, j, 0));
				ext_usage[nusage].db = pg_strdup(db);
				nusage++;
			}
			PQclear(er);
			PQfinish(dconn);
		}
		PQclear(res);
	}
	PQfinish(conn);
	server_checked = true;
}

/* Does an extension outside the unit reference the library too? */
static bool
library_used_elsewhere(Unit *u, const char *lib)
{
	for (int i = 0; i < ncontrols; i++)
		if (!simple_string_list_member(&u->exts, controls[i].name) &&
			simple_string_list_member(&controls[i].libs, lib))
			return true;
	return false;
}

/*
 * Databases using the unit's extensions, and its preloaded libraries (a
 * library other extensions also use stays when the unit goes, so it does
 * not count), or NULL if the unit is unused.
 */
static char *
unit_usage(Unit *u)
{
	PQExpBufferData buf;
	char	   *res;

	initPQExpBuffer(&buf);
	for (SimpleStringListCell *e = u->exts.head; e; e = e->next)
		for (int i = 0; i < nusage; i++)
			if (strcmp(ext_usage[i].ext, e->val) == 0)
				appendPQExpBuffer(&buf, "%s%s in database \"%s\"",
								  buf.len ? ", " : "", e->val, ext_usage[i].db);
	for (SimpleStringListCell *l = u->libs.head; l; l = l->next)
		if (simple_string_list_member(&server_preload, l->val) &&
			(u->is_package || !library_used_elsewhere(u, l->val)))
			appendPQExpBuffer(&buf, "%slibrary %s is preloaded or used by a replication slot",
							  buf.len ? ", " : "", l->val);
	res = buf.len ? pg_strdup(buf.data) : NULL;
	termPQExpBuffer(&buf);
	return res;
}

/* ---------------------------------------------------------------- manifest */

typedef struct ManifestParse
{
	Manifest   *m;
	int			depth;
	char	   *field;
	char	   *file;
	bool		in_files;
	char	   *error;
} ManifestParse;

static JsonParseErrorType
mp_object_start(void *state)
{
	ManifestParse *mp = state;

	mp->depth++;
	if (mp->depth == 2 && mp->field && strcmp(mp->field, "files") == 0)
		mp->in_files = true;
	else if (mp->depth != 1)
	{
		mp->error = psprintf("unexpected object in field \"%s\"", mp->field ? mp->field : "");
		return JSON_SEM_ACTION_FAILED;
	}
	return JSON_SUCCESS;
}

static JsonParseErrorType
mp_object_end(void *state)
{
	ManifestParse *mp = state;

	if (mp->depth == 2)
		mp->in_files = false;
	mp->depth--;
	return JSON_SUCCESS;
}

static JsonParseErrorType
mp_array_start(void *state)
{
	ManifestParse *mp = state;

	mp->error = psprintf("unexpected array in field \"%s\"", mp->field ? mp->field : "");
	return JSON_SEM_ACTION_FAILED;
}

static JsonParseErrorType
mp_field_start(void *state, char *fname, bool isnull)
{
	ManifestParse *mp = state;

	if (mp->depth == 1)
		mp->field = fname;
	else
		mp->file = fname;
	return JSON_SUCCESS;
}

static JsonParseErrorType
mp_scalar(void *state, char *token, JsonTokenType type)
{
	ManifestParse *mp = state;
	Manifest   *m = mp->m;

	if (mp->depth == 0)
	{
		mp->error = pg_strdup("the manifest is not a JSON object");
		return JSON_SEM_ACTION_FAILED;
	}
	if (mp->in_files)
	{
		if (type != JSON_TOKEN_STRING)
		{
			mp->error = psprintf("the checksum of \"%s\" is not a string", mp->file);
			return JSON_SEM_ACTION_FAILED;
		}
		m->paths = pg_realloc(m->paths, sizeof(char *) * (m->nfiles + 1));
		m->hashes = pg_realloc(m->hashes, sizeof(char *) * (m->nfiles + 1));
		m->paths[m->nfiles] = mp->file;
		m->hashes[m->nfiles] = token;
		m->nfiles++;
		return JSON_SUCCESS;
	}
	if (strcmp(mp->field, "format") == 0 && type == JSON_TOKEN_NUMBER)
		m->format = atoi(token);
	else if (strcmp(mp->field, "preload") == 0 &&
			 (type == JSON_TOKEN_TRUE || type == JSON_TOKEN_FALSE))
		m->preload = type == JSON_TOKEN_TRUE;
	else if (type == JSON_TOKEN_STRING && strcmp(mp->field, "name") == 0)
		m->name = token;
	else if (type == JSON_TOKEN_STRING && strcmp(mp->field, "version") == 0)
		m->version = token;
	else if (type == JSON_TOKEN_STRING && strcmp(mp->field, "abi") == 0)
		m->abi = token;
	else if (type == JSON_TOKEN_STRING && strcmp(mp->field, "description") == 0)
		m->description = token;
	else if (strcmp(mp->field, "format") == 0 || strcmp(mp->field, "preload") == 0 ||
			 strcmp(mp->field, "name") == 0 || strcmp(mp->field, "version") == 0 ||
			 strcmp(mp->field, "abi") == 0 || strcmp(mp->field, "description") == 0)
	{
		mp->error = psprintf("field \"%s\" has the wrong type", mp->field);
		return JSON_SEM_ACTION_FAILED;
	}
	/* unknown fields are ignored, for forward compatibility */
	return JSON_SUCCESS;
}

static void
parse_manifest(const char *json, size_t len, Manifest *m)
{
	JsonLexContext lex = {0};
	JsonSemAction sem = {0};
	ManifestParse mp = {0};
	JsonParseErrorType rc;

	memset(m, 0, sizeof(Manifest));
	mp.m = m;
	sem.semstate = &mp;
	sem.object_start = mp_object_start;
	sem.object_end = mp_object_end;
	sem.array_start = mp_array_start;
	sem.object_field_start = mp_field_start;
	sem.scalar = mp_scalar;
	makeJsonLexContextCstringLen(&lex, json, len, PG_UTF8, true);
	rc = pg_parse_json(&lex, &sem);
	if (rc == JSON_SEM_ACTION_FAILED)
		pg_fatal("invalid manifest.json: %s", mp.error);
	if (rc != JSON_SUCCESS)
		pg_fatal("invalid manifest.json: %s", json_errdetail(rc, &lex));
	freeJsonLexContext(&lex);

	if (m->format != 1)
		pg_fatal("unsupported package format %d (this pg_install reads format 1)", m->format);
	if (m->name == NULL || !valid_name(m->name))
		pg_fatal("invalid or missing package name in manifest.json");
	if (m->version == NULL || !valid_version(m->version))
		pg_fatal("invalid or missing package version in manifest.json");
	if (m->abi == NULL)
		pg_fatal("missing \"abi\" in manifest.json");
	if (m->nfiles == 0)
		pg_fatal("the package contains no files");
}

static void
append_json_string(PQExpBuffer buf, const char *s)
{
	appendPQExpBufferChar(buf, '"');
	for (const unsigned char *c = (const unsigned char *) s; *c; c++)
	{
		if (*c == '"' || *c == '\\')
			appendPQExpBuffer(buf, "\\%c", *c);
		else if (*c < 0x20)
			appendPQExpBuffer(buf, "\\u%04x", *c);
		else
			appendPQExpBufferChar(buf, *c);
	}
	appendPQExpBufferChar(buf, '"');
}

/*
 * Maps a package path to an install-relative path.  Returns NULL (and sets
 * *platform) for libraries of other platforms; exits on invalid paths.
 */
static char *
map_package_path(const char *path, char **platform)
{
	const char *slash;

	*platform = NULL;
	if (strncmp(path, "extension/", 10) == 0 && valid_filename(path + 10))
		return psprintf("share/extension/%s", path + 10);
	if (strncmp(path, "doc/", 4) == 0 && valid_filename(path + 4))
		return psprintf("doc/extension/%s", path + 4);
	if (strncmp(path, "lib/", 4) == 0 && (slash = strchr(path + 4, '/')) != NULL)
	{
		*platform = pnstrdup(path + 4, slash - (path + 4));
		if (valid_name(*platform) && valid_filename(slash + 1))
		{
			if (!same_platform(*platform, PI_PLATFORM))
				return NULL;
			return psprintf("lib/%s", slash + 1);
		}
	}
	pg_fatal("the package contains an invalid path \"%s\" (allowed: extension/FILE, lib/PLATFORM/FILE, doc/FILE)",
			 path);
	return NULL;				/* keep compiler quiet */
}

/* ----------------------------------------------------------------- install */

typedef struct PlanFile
{
	char	   *rel;			/* install-relative target */
	unsigned char *data;
	size_t		len;
} PlanFile;

static void
check_extension_name_conflicts(const char *ext, const SimpleStringList *requires,
							   const char *pkgname)
{
	const ExtensionConflict *c = find_extension_conflict(ext);
	Unit	   *owner;

	if (c && c->builtin == NULL)
		pg_fatal("extension \"%s\" conflicts with the AlohaDB core server: %s",
				 ext, c->reason);
	if (c && path_exists(psprintf("%s/%s.control", ext_dir, c->builtin)))
	{
		pg_log_error("extension \"%s\" conflicts with the built-in extension \"%s\": %s",
					 ext, c->builtin, c->reason);
		pg_log_error_hint("Remove the built-in extension first with \"%s --remove %s\", or do not install \"%s\".",
						  progname, c->builtin, ext);
		exit(1);
	}
	for (SimpleStringListCell *r = requires ? requires->head : NULL; r; r = r->next)
	{
		const ExtensionConflict *rc = find_extension_conflict(r->val);

		if (rc && rc->builtin == NULL)
			pg_fatal("extension \"%s\" requires \"%s\", which conflicts with the AlohaDB core server: %s",
					 ext, r->val, rc->reason);
	}
	owner = unit_of_extension(ext);
	if (owner && !(owner->is_package && strcmp(owner->name, pkgname) == 0))
	{
		if (owner->is_package)
			pg_fatal("extension \"%s\" is already installed by package \"%s\"; remove that package first",
					 ext, owner->name);
		pg_log_error("extension \"%s\" is already installed as a built-in extension", ext);
		pg_log_error_hint("Remove the built-in extension first with \"%s --remove %s\", or do not install this package.",
						  progname, ext);
		exit(1);
	}
}

static void
install_package(const char *zippath, bool info_only)
{
	char	   *err = NULL;
	ZipReader  *zr = zip_open(zippath, &err);
	const ZipEntry *me;
	unsigned char *mjson;
	size_t		mlen;
	Manifest	m;
	PlanFile   *plan;
	int			nplan = 0;
	SimpleStringList platforms = {0};
	SimpleStringList exts = {0};
	SimpleStringList libs = {0};
	bool		has_libs = false;
	Unit	   *old;
	Unit		nu;
	char	   *receipt;

	if (zr == NULL)
		pg_fatal("%s", err);
	me = zip_find(zr, "manifest.json");
	if (me == NULL)
		pg_fatal("\"%s\" is not an extension package: manifest.json is missing", zippath);
	mjson = zip_extract(zr, me, &mlen, &err);
	if (mjson == NULL)
		pg_fatal("%s", err);
	parse_manifest((char *) mjson, mlen, &m);

	/* every archive entry must be listed in the manifest, and vice versa */
	for (int i = 0; i < zr->nentries; i++)
	{
		const ZipEntry *e = &zr->entries[i];
		bool		listed = false;

		if (e->is_dir || strcmp(e->name, "manifest.json") == 0)
			continue;
		for (int j = 0; j < m.nfiles && !listed; j++)
			listed = strcmp(m.paths[j], e->name) == 0;
		if (!listed)
			pg_fatal("the package contains \"%s\", which manifest.json does not list", e->name);
		for (int j = 0; j < i; j++)
			if (strcmp(zr->entries[j].name, e->name) == 0)
				pg_fatal("the package contains \"%s\" twice", e->name);
	}

	plan = pg_malloc0(sizeof(PlanFile) * m.nfiles);
	for (int i = 0; i < m.nfiles; i++)
	{
		const ZipEntry *e = zip_find(zr, m.paths[i]);
		char	   *platform;
		char	   *rel = map_package_path(m.paths[i], &platform);
		unsigned char *data;
		size_t		len;

		if (platform)
		{
			has_libs = true;
			if (!simple_string_list_member(&platforms, platform))
				simple_string_list_append(&platforms, platform);
		}
		if (e == NULL)
			pg_fatal("manifest.json lists \"%s\", which the package does not contain", m.paths[i]);
		if (rel == NULL)
			continue;			/* another platform's library */
		for (int j = 0; j < nplan; j++)
			if (strcmp(plan[j].rel, rel) == 0)
				pg_fatal("the package installs \"%s\" twice", rel);
		data = zip_extract(zr, e, &len, &err);
		if (data == NULL)
			pg_fatal("%s", err);
		if (pg_strcasecmp(sha256_hex(data, len), m.hashes[i]) != 0)
			pg_fatal("checksum mismatch for \"%s\": the package is corrupt or was modified",
					 m.paths[i]);
		plan[nplan].rel = rel;
		plan[nplan].data = data;
		plan[nplan].len = len;
		nplan++;

		if (strncmp(rel, "share/extension/", 16) == 0 && has_suffix(rel, ".control") &&
			strstr(rel + 16, "--") == NULL)
			simple_string_list_append(&exts, pnstrdup(rel + 16, strlen(rel + 16) - strlen(".control")));
		if (strncmp(rel, "lib/", 4) == 0)
			simple_string_list_append(&libs, library_base(rel));
	}

	if (info_only)
	{
		printf("package:      %s %s\n", m.name, m.version);
		if (m.description)
			printf("description:  %s\n", m.description);
		printf("abi:          %s\n", m.abi);
		printf("platforms:    %s\n", has_libs ? list_join(&platforms, ", ") : "any (no libraries)");
		printf("extensions:   %s\n", list_join(&exts, ", "));
		printf("files:\n");
		for (int i = 0; i < m.nfiles; i++)
			printf("  %s\n", m.paths[i]);
		return;
	}

	if (strcmp(m.abi, ABI_ALOHADB) != 0 && strcmp(m.abi, ABI_PG19) != 0)
		pg_fatal("the package was built for \"%s\"; this installation accepts \"%s\" or \"%s\"",
				 m.abi, ABI_ALOHADB, ABI_PG19);
	if (has_libs && libs.head == NULL)
		pg_fatal("the package has no libraries for this platform (%s); it has: %s",
				 PI_PLATFORM, list_join(&platforms, ", "));
	if (exts.head == NULL)
		pg_fatal("the package contains no extension control file");
	for (int i = 0; i < nplan; i++)
	{
		char	   *problem;

		if (strncmp(plan[i].rel, "lib/", 4) != 0)
			continue;
		if (!has_suffix(plan[i].rel, DLSUFFIX))
			pg_fatal("library \"%s\" does not have the %s suffix this platform uses",
					 plan[i].rel + 4, DLSUFFIX);
		problem = check_library_arch(plan[i].rel + 4, plan[i].data, plan[i].len);
		if (problem == NULL)
			problem = check_library_abi(plan[i].rel + 4, plan[i].data, plan[i].len, m.abi);
		if (problem)
			pg_fatal("%s", problem);
	}

	/* extension files must belong to the package's own extensions */
	for (int i = 0; i < nplan; i++)
	{
		const char *f = plan[i].rel + 16;
		bool		mine = false;

		if (strncmp(plan[i].rel, "share/extension/", 16) != 0)
			continue;
		for (SimpleStringListCell *e = exts.head; e && !mine; e = e->next)
		{
			size_t		l = strlen(e->val);

			mine = strcmp(f, psprintf("%s.control", e->val)) == 0 ||
				(strncmp(f, e->val, l) == 0 && strncmp(f + l, "--", 2) == 0 &&
				 (has_suffix(f, ".sql") || has_suffix(f, ".control")));
		}
		if (!mine)
			pg_fatal("the package contains \"extension/%s\", which is not a control or script file of its own extensions (%s)",
					 f, list_join(&exts, ", "));
	}

	/* changing the installation: one pg_install at a time from here on */
	if (!dry_run)
		acquire_lock();
	load_inventory();
	if (find_unit(m.name, true))
		pg_fatal("a removed copy of \"%s\" exists; restore it or delete it with \"%s --delete %s\" first",
				 m.name, progname, m.name);
	old = find_unit(m.name, false);
	if (old && !old->is_package)
		old = NULL;
	if (old && strcmp(old->version, m.version) == 0 && !force)
		pg_fatal("package \"%s\" %s is already installed; use --force to reinstall it",
				 m.name, m.version);

	for (SimpleStringListCell *e = exts.head; e; e = e->next)
	{
		Control		c = {0};

		for (int i = 0; i < nplan; i++)
			if (strcmp(plan[i].rel, psprintf("share/extension/%s.control", e->val)) == 0)
				parse_control(e->val, (char *) plan[i].data, &c);
		if (!valid_name(e->val))
			pg_fatal("invalid extension name \"%s\" in the package", e->val);
		check_extension_name_conflicts(e->val, &c.requires, m.name);
	}
	for (int i = 0; i < nplan; i++)
	{
		const char *owner = file_owner(plan[i].rel);

		if (path_exists(abs_path(plan[i].rel)) &&
			(owner == NULL || strcmp(owner, m.name) != 0))
			pg_fatal("the package would overwrite \"%s\", which belongs to %s%s",
					 abs_path(plan[i].rel), owner ? "package " : "a built-in extension",
					 owner ? owner : "");
	}

	gather_server_info(old != NULL);

	/* an upgrade must not take away an extension or library still in use */
	if (old && !offline)
	{
		for (SimpleStringListCell *e = old->exts.head; e; e = e->next)
			if (!simple_string_list_member(&exts, e->val))
				for (int i = 0; i < nusage; i++)
					if (strcmp(ext_usage[i].ext, e->val) == 0 && !force)
						pg_fatal("the new version no longer contains extension \"%s\", which database \"%s\" uses; drop it first or use --force",
								 e->val, ext_usage[i].db);
		for (SimpleStringListCell *l = old->libs.head; l; l = l->next)
			if (!simple_string_list_member(&libs, l->val) &&
				simple_string_list_member(&server_preload, l->val) && !force)
				pg_fatal("the new version no longer contains library \"%s\", which the server preloads; remove it from the settings first or use --force",
						 l->val);
	}

	if (strcmp(m.abi, ABI_PG19) == 0)
	{
		if (offline)
			pg_log_warning("the package's libraries were built for PostgreSQL 19; the server loads them only with extension_abi_compat = 'pg19'");
		else if (strcmp(server_abi_compat, "pg19") != 0)
		{
			pg_log_error("the package's libraries were built for PostgreSQL 19, and the server does not accept those");
			pg_log_error_hint("Rebuild the extension against AlohaDB, or allow PostgreSQL 19 libraries with: ALTER SYSTEM SET extension_abi_compat = 'pg19'; SELECT pg_reload_conf();");
			exit(1);
		}
	}

	if (dry_run)
	{
		printf("would install package \"%s\" %s (%s) with extension(s) %s:\n",
			   m.name, m.version, m.abi, list_join(&exts, ", "));
		for (int i = 0; i < nplan; i++)
			printf("  %s\n", abs_path(plan[i].rel));
		return;
	}

	memset(&nu, 0, sizeof(nu));
	nu.name = m.name;
	nu.is_package = true;
	nu.version = m.version;
	nu.abi = m.abi;
	nu.exts = exts;
	nu.libs = libs;
	for (int i = 0; i < nplan; i++)
		simple_string_list_append(&nu.files, plan[i].rel);

	/*
	 * Record the files first (the old version's too), so that a failure
	 * part way leaves every file owned by the package: running pg_install
	 * again with --force finishes the job, and --delete cleans up.
	 */
	receipt = psprintf("%s/%s.receipt", pkgs_dir, m.name);
	{
		Unit		during = nu;

		during.files = (SimpleStringList) {0};
		for (SimpleStringListCell *f = nu.files.head; f; f = f->next)
			simple_string_list_append(&during.files, f->val);
		if (old)
			for (SimpleStringListCell *f = old->files.head; f; f = f->next)
				if (!simple_string_list_member(&during.files, f->val))
					simple_string_list_append(&during.files, f->val);
		write_receipt(receipt, &during);
	}

	/* write everything next to its target first, then rename into place */
	for (int i = 0; i < nplan; i++)
	{
		char	   *target = abs_path(plan[i].rel);
		char	   *tmp = psprintf("%s.pg_install-tmp", target);

		make_parent_dir(target);
		write_file(tmp, plan[i].data, plan[i].len,
				   strncmp(plan[i].rel, "lib/", 4) == 0 ? 0755 : 0644);
	}
	for (int i = 0; i < nplan; i++)
	{
		char	   *target = abs_path(plan[i].rel);
		char	   *tmp = psprintf("%s.pg_install-tmp", target);

		if (rename(tmp, target) != 0)
		{
			pg_log_error("could not move \"%s\" into place: %m", target);
#ifdef WIN32
			pg_log_error_hint("A library that the server has loaded cannot be replaced on Windows; stop the server and try again.");
#endif
			for (int j = i; j < nplan; j++)
				unlink(psprintf("%s.pg_install-tmp", abs_path(plan[j].rel)));
			pg_log_error_hint("The package is partly installed: fix the problem and run pg_install --force again, or remove it with pg_install --delete %s.",
							  m.name);
			exit(1);
		}
	}

	/* an upgrade drops the old version's files that the new one lacks */
	if (old)
		for (SimpleStringListCell *f = old->files.head; f; f = f->next)
			if (!simple_string_list_member(&nu.files, f->val))
				delete_path(abs_path(f->val));
	write_receipt(receipt, &nu);

	printf("installed package \"%s\" %s (%s)\n", m.name, m.version, m.abi);
	printf("To use it, run in each database that needs it:\n");
	for (SimpleStringListCell *e = exts.head; e; e = e->next)
		printf("  %s EXTENSION \"%s\";\n", old ? "CREATE (or ALTER ... UPDATE)" : "CREATE", e->val);
	if (m.preload)
		printf("The package asks to be preloaded: add %s to shared_preload_libraries and restart the server.\n",
			   list_join(&libs, ", "));
	else if (old && libs.head)
		printf("Sessions that already loaded the old library keep it until they reconnect.\n");
	if (strcmp(m.abi, ABI_PG19) == 0)
		printf("Its libraries were built for PostgreSQL 19: test the extension before relying on it.\n");
}

/* ---------------------------------------------------------- list / remove */

static void
list_extensions(void)
{
	load_inventory();
	gather_server_info(true);
	if (unchecked_dbs > 0)
		pg_log_warning("%d database(s) do not allow connections; their extensions are not shown as used",
					   unchecked_dbs);

	printf("%-28s %-12s %-24s %s\n", "NAME", "VERSION", "SOURCE", "STATUS");
	for (int pass = 0; pass < 2; pass++)
		for (int i = 0; i < nunits; i++)
		{
			Unit	   *u = &units[i];
			char	   *use;
			char	   *source;
			const char *status;

			if (u->removed != (pass == 1))
				continue;
			use = (offline || u->removed) ? NULL : unit_usage(u);
			if (only_unused && (u->removed || use || offline))
				continue;
			source = u->is_package ? psprintf("package (%s)", u->abi ? u->abi : "?") : pg_strdup("built-in");
			if (u->removed)
				status = "removed (restore with --restore)";
			else if (offline)
				status = "? (offline)";
			else
				status = use ? psprintf("used: %s", use) : "unused";
			printf("%-28s %-12s %-24s %s\n", u->name, u->version ? u->version : "", source, status);
			if (!(u->exts.head && !u->exts.head->next &&
				  strcmp(u->exts.head->val, u->name) == 0))
				printf("%-28s %-12s %-24s   extensions: %s\n", "", "", "", list_join(&u->exts, ", "));
		}
}

/* Is the unit in the set? */
static bool
in_set(Unit **set, int n, const Unit *u)
{
	for (int i = 0; i < n; i++)
		if (set[i] == u)
			return true;
	return false;
}

/* A present unit outside the set whose extension requires one in the set */
static const char *
required_by(Unit **set, int n, Unit *u, const char **which)
{
	for (int i = 0; i < ncontrols; i++)
	{
		Unit	   *owner = unit_of_extension(controls[i].name);

		if (owner == NULL || in_set(set, n, owner))
			continue;
		for (SimpleStringListCell *r = controls[i].requires.head; r; r = r->next)
			if (simple_string_list_member(&u->exts, r->val))
			{
				*which = r->val;
				return controls[i].name;
			}
	}
	return NULL;
}

/* Is the install-relative path one of the files of library "lib"? */
static bool
file_is_library(const char *rel, const char *lib)
{
	return strcmp(rel, psprintf("lib/%s%s", lib, DLSUFFIX)) == 0 ||
		strcmp(rel, psprintf("lib/bitcode/%s", lib)) == 0 ||
		strcmp(rel, psprintf("lib/bitcode/%s.index.bc", lib)) == 0;
}

/* Libraries of the set's units that something outside the set still uses */
static bool
library_shared(Unit **set, int n, const char *lib)
{
	if (simple_string_list_member(&server_preload, lib))
		return true;
	for (int i = 0; i < ncontrols; i++)
	{
		Unit	   *owner = unit_of_extension(controls[i].name);

		if (owner && !in_set(set, n, owner) &&
			simple_string_list_member(&controls[i].libs, lib))
			return true;
	}
	return false;
}

static void
remove_or_delete(SimpleStringList *names, bool delete_files)
{
	Unit	  **set = NULL;
	int			n = 0;
	Unit	  **gone = NULL;		/* removed units to delete */
	int			ngone = 0;
	bool		changed;

	if (!dry_run)
		acquire_lock();
	load_inventory();
	if (offline)
		pg_log_warning("--offline: not checking whether the extensions are in use");
	gather_server_info(true);
	if (unchecked_dbs > 0)
	{
		if (!force)
		{
			pg_log_error("%d database(s) do not allow connections, so their extensions cannot be checked",
						 unchecked_dbs);
			pg_log_error_hint("Allow connections for a moment (ALTER DATABASE ... WITH ALLOW_CONNECTIONS true), or use --force if you know they do not use these extensions.");
			exit(1);
		}
		pg_log_warning("--force: not checking %d database(s) that do not allow connections", unchecked_dbs);
	}

	if (all_unused)
	{
		for (int i = 0; i < nunits; i++)
			if (!units[i].removed && unit_usage(&units[i]) == NULL)
			{
				set = pg_realloc(set, sizeof(Unit *) * (n + 1));
				set[n++] = &units[i];
			}
		/* keep anything a remaining extension depends on */
		do
		{
			const char *which;

			changed = false;
			for (int i = 0; i < n; i++)
				if (required_by(set, n, set[i], &which))
				{
					set[i] = set[--n];
					changed = true;
					break;
				}
		} while (changed);
	}
	for (SimpleStringListCell *c = names->head; c; c = c->next)
	{
		Unit	   *u = find_unit(c->val, false);

		if (u == NULL && (u = unit_of_extension(c->val)) != NULL)
			pg_log_info("extension \"%s\" belongs to %s \"%s\"; acting on all of it (%s)",
						c->val, u->is_package ? "package" : "the built-in group", u->name,
						list_join(&u->exts, ", "));
		if (u == NULL && delete_files && (u = find_unit(c->val, true)) != NULL)
		{
			gone = pg_realloc(gone, sizeof(Unit *) * (ngone + 1));
			gone[ngone++] = u;
			continue;
		}
		if (u == NULL)
		{
			if (find_unit(c->val, true))
				pg_fatal("\"%s\" is already removed; use --delete to delete it permanently", c->val);
			pg_fatal("no installed extension or package named \"%s\"", c->val);
		}
		if (!in_set(set, n, u))
		{
			set = pg_realloc(set, sizeof(Unit *) * (n + 1));
			set[n++] = u;
		}
	}
	if (n == 0 && ngone == 0)
	{
		printf("nothing to do\n");
		return;
	}

	for (int i = 0; i < n; i++)
	{
		char	   *use = unit_usage(set[i]);
		const char *which;
		const char *req;

		if (use)
			pg_fatal("\"%s\" is in use (%s); drop it from those databases (DROP EXTENSION) or settings first",
					 set[i]->name, use);
		if ((req = required_by(set, n, set[i], &which)) != NULL)
			pg_fatal("\"%s\" cannot be removed: extension \"%s\" requires \"%s\"",
					 set[i]->name, req, which);
	}

	/* shared libraries stay when something else still uses them */
	for (int i = 0; i < n; i++)
	{
		SimpleStringList keep = {0};

		for (SimpleStringListCell *f = set[i]->files.head; f; f = f->next)
		{
			bool		shared = false;

			if (!set[i]->is_package && strncmp(f->val, "lib/", 4) == 0)
				for (SimpleStringListCell *l = set[i]->libs.head; l && !shared; l = l->next)
					if (file_is_library(f->val, l->val) &&
						library_shared(set, n, l->val))
						shared = true;
			if (!shared)
				simple_string_list_append(&keep, f->val);
			else
				pg_log_info("keeping \"%s\": another extension uses it", f->val);
		}
		set[i]->files = keep;
	}

	printf("%s:\n", delete_files ? "will permanently delete" : "will remove (restorable with --restore)");
	for (int i = 0; i < n; i++)
		printf("  %s %s (%s)\n", set[i]->is_package ? "package" : "built-in extension",
			   set[i]->name, list_join(&set[i]->exts, ", "));
	for (int i = 0; i < ngone; i++)
		printf("  removed copy of %s\n", gone[i]->name);
	if (dry_run)
	{
		for (int i = 0; i < n; i++)
			for (SimpleStringListCell *f = set[i]->files.head; f; f = f->next)
				printf("    %s\n", abs_path(f->val));
		return;
	}
	if ((delete_files || all_unused || n > 1) &&
		!confirm(delete_files ? "Delete these permanently?" : "Remove these?"))
		pg_fatal("cancelled");

	for (int i = 0; i < n; i++)
	{
		Unit	   *u = set[i];

		if (delete_files)
		{
			for (SimpleStringListCell *f = u->files.head; f; f = f->next)
				delete_path(abs_path(f->val));
		}
		else
		{
			char	   *base = psprintf("%s/%s", removed_dir, u->name);
			Unit	   *prev = find_unit(u->name, true);
			SimpleStringList moved = {0};

			/*
			 * A built-in that an AlohaDB upgrade brought back replaces its
			 * older removed copy.
			 */
			if (prev && !prev->is_package && !u->is_package)
			{
				pg_log_info("replacing the older removed copy of %s", u->name);
				delete_path(base);
			}
			else if (path_exists(base))
				pg_fatal("\"%s\" already exists; delete the old removed copy first (--delete %s)",
						 base, u->name);

			/* receipt first, then the files; undo the moves on failure */
			write_receipt(psprintf("%s/receipt", base), u);
			for (SimpleStringListCell *f = u->files.head; f; f = f->next)
			{
				if (!path_exists(abs_path(f->val)))
					continue;
				if (!try_move_path(abs_path(f->val), psprintf("%s/files/%s", base, f->val)))
				{
					for (SimpleStringListCell *m = moved.head; m; m = m->next)
						(void) try_move_path(psprintf("%s/files/%s", base, m->val), abs_path(m->val));
					delete_path(base);
					pg_log_error_hint("Nothing was removed for %s.", u->name);
					exit(1);
				}
				simple_string_list_append(&moved, f->val);
			}
		}
		if (u->is_package)
			delete_path(psprintf("%s/%s.receipt", pkgs_dir, u->name));
		printf("%s %s\n", delete_files ? "deleted" : "removed", u->name);
	}
	for (int i = 0; i < ngone; i++)
	{
		delete_path(psprintf("%s/%s", removed_dir, gone[i]->name));
		printf("deleted removed copy of %s\n", gone[i]->name);
	}
}

static void
restore_units(SimpleStringList *names)
{
	if (!dry_run)
		acquire_lock();
	load_inventory();
	for (SimpleStringListCell *c = names->head; c; c = c->next)
	{
		Unit	   *u = find_unit(c->val, true);
		char	   *base;

		if (u == NULL)
			pg_fatal("there is no removed extension or package named \"%s\"", c->val);
		for (SimpleStringListCell *e = u->exts.head; e; e = e->next)
		{
			const ExtensionConflict *cf = NULL;

			if (unit_of_extension(e->val))
				pg_fatal("cannot restore \"%s\": extension \"%s\" is installed again", u->name, e->val);
			/* a built-in comes back only if no conflicting extension took its place */
			while ((cf = next_conflict_for_builtin(e->val, cf)) != NULL)
				if (unit_of_extension(cf->extname))
					pg_fatal("cannot restore \"%s\": it conflicts with the installed extension \"%s\" (%s)",
							 e->val, cf->extname, cf->reason);
			if ((cf = find_extension_conflict(e->val)) != NULL &&
				(cf->builtin == NULL || unit_of_extension(cf->builtin)))
				pg_fatal("cannot restore \"%s\": it conflicts with %s (%s)", e->val,
						 cf->builtin ? cf->builtin : "the core server", cf->reason);
		}
		for (SimpleStringListCell *f = u->files.head; f; f = f->next)
			if (path_exists(abs_path(f->val)))
				pg_fatal("cannot restore \"%s\": \"%s\" exists", u->name, abs_path(f->val));
		if (dry_run)
		{
			printf("would restore %s\n", u->name);
			continue;
		}
		base = psprintf("%s/%s", removed_dir, u->name);
		{
			SimpleStringList moved = {0};

			for (SimpleStringListCell *f = u->files.head; f; f = f->next)
			{
				char	   *from = psprintf("%s/files/%s", base, f->val);

				if (!path_exists(from))
					continue;
				if (!try_move_path(from, abs_path(f->val)))
				{
					for (SimpleStringListCell *m = moved.head; m; m = m->next)
						(void) try_move_path(abs_path(m->val), psprintf("%s/files/%s", base, m->val));
					pg_log_error_hint("Nothing was restored for %s.", u->name);
					exit(1);
				}
				simple_string_list_append(&moved, f->val);
			}
		}
		if (u->is_package)
		{
			u->removed = false;
			write_receipt(psprintf("%s/%s.receipt", pkgs_dir, u->name), u);
		}
		delete_path(base);
		printf("restored %s\n", u->name);
	}
}

/* ------------------------------------------------------------ build / pack */

typedef struct PackFile
{
	char	   *zpath;			/* path inside the package */
	char	   *src;			/* file on disk */
} PackFile;

static int
packfile_cmp(const void *a, const void *b)
{
	return strcmp(((const PackFile *) a)->zpath, ((const PackFile *) b)->zpath);
}

static void
add_dir_files(PackFile **files, int *n, const char *dir, const char *zprefix,
			  const char *suffix)
{
	DIR		   *d = opendir(dir);
	struct dirent *de;

	if (d == NULL)
		return;
	while ((de = readdir(d)) != NULL)
	{
		char	   *src = psprintf("%s/%s", dir, de->d_name);

		if (de->d_name[0] == '.' || is_dir(src))
			continue;
		if (suffix && !has_suffix(de->d_name, suffix))
		{
			pg_log_warning("not packaging \"%s\"", src);
			continue;
		}
		if (!valid_filename(de->d_name))
			pg_fatal("cannot package \"%s\": file names may only contain letters, digits, \"_\", \".\", \"+\" and \"-\"",
					 src);
		*files = pg_realloc(*files, sizeof(PackFile) * (*n + 1));
		(*files)[*n].zpath = psprintf("%s%s", zprefix, de->d_name);
		(*files)[*n].src = src;
		(*n)++;
	}
	closedir(d);
}

/*
 * Writes a package from files laid out as extension/, lib/ and doc/ (lib/
 * either flat, meaning the given platform, or with one directory per
 * platform).
 */
static void
pack_package(const char *dir, const char *name, const char *version,
			 const char *abi, const char *platform, const char *output)
{
	PackFile   *files = NULL;
	int			n = 0;
	char	   *libdir = psprintf("%s/lib", dir);
	DIR		   *d;
	struct dirent *de;
	PQExpBufferData mj;
	char	   *err;
	ZipWriter  *zw;
	char	   *comment = NULL;
	int			ncontrol = 0;
	char	   *only_ext = NULL;

	add_dir_files(&files, &n, psprintf("%s/extension", dir), "extension/", NULL);
	add_dir_files(&files, &n, psprintf("%s/doc", dir), "doc/", NULL);
	add_dir_files(&files, &n, libdir, psprintf("lib/%s/", normalize_platform(platform)), DLSUFFIX);
	d = opendir(libdir);
	if (d)
	{
		while ((de = readdir(d)) != NULL)
		{
			char	   *sub = psprintf("%s/%s", libdir, de->d_name);

			if (de->d_name[0] != '.' && is_dir(sub))
			{
				if (!valid_name(de->d_name))
					pg_fatal("\"%s\" is not a platform name", sub);
				add_dir_files(&files, &n, sub, psprintf("lib/%s/", normalize_platform(de->d_name)), NULL);
			}
		}
		closedir(d);
	}
	if (n == 0)
		pg_fatal("nothing to package in \"%s\" (expected extension/, lib/ and doc/)", dir);
	qsort(files, n, sizeof(PackFile), packfile_cmp);

	for (int i = 0; i < n; i++)
		if (strncmp(files[i].zpath, "extension/", 10) == 0 &&
			has_suffix(files[i].zpath, ".control") && !strstr(files[i].zpath, "--"))
		{
			ncontrol++;
			only_ext = pnstrdup(files[i].zpath + 10, strlen(files[i].zpath + 10) - strlen(".control"));
		}
	if (ncontrol == 0)
		pg_fatal("no extension control file in \"%s/extension\"", dir);
	if (name == NULL)
	{
		if (ncontrol > 1)
			pg_fatal("the package has several extensions; name it with --name");
		name = only_ext;
	}
	if (!valid_name(name))
		pg_fatal("invalid package name \"%s\"", name);
	{
		char	   *ext = path_exists(psprintf("%s/extension/%s.control", dir, name)) ||
			ncontrol > 1 ? (char *) name : only_ext;
		char	   *ctext = read_file(psprintf("%s/extension/%s.control", dir, ext), NULL);
		Control		c;

		if (ctext)
		{
			parse_control(ext, ctext, &c);
			comment = c.comment;
			if (version == NULL)
				version = c.default_version;
		}
	}
	if (version == NULL || !valid_version(version))
		pg_fatal("missing or invalid package version; give one with --package-version");
	if (output == NULL)
		output = psprintf("%s-%s-%s%s%s.zip", name, version, abi,
						  is_dir(libdir) ? "-" : "",
						  is_dir(libdir) ? normalize_platform(platform) : "");

	initPQExpBuffer(&mj);
	appendPQExpBufferStr(&mj, "{\n  \"format\": 1,\n  \"name\": ");
	append_json_string(&mj, name);
	appendPQExpBufferStr(&mj, ",\n  \"version\": ");
	append_json_string(&mj, version);
	appendPQExpBufferStr(&mj, ",\n  \"abi\": ");
	append_json_string(&mj, abi);
	if (comment)
	{
		appendPQExpBufferStr(&mj, ",\n  \"description\": ");
		append_json_string(&mj, comment);
	}
	appendPQExpBufferStr(&mj, ",\n  \"files\": {");
	for (int i = 0; i < n; i++)
	{
		size_t		len;
		char	   *data = read_file(files[i].src, &len);

		if (data == NULL)
			pg_fatal("could not read file \"%s\": %m", files[i].src);
		if (strncmp(files[i].zpath, "lib/", 4) == 0)
		{
			const char *pl = files[i].zpath + 4;
			char	   *problem;

			if (strncmp(pl, psprintf("%s/", normalize_platform(PI_PLATFORM)),
						strlen(normalize_platform(PI_PLATFORM)) + 1) == 0 &&
				((problem = check_library_arch(files[i].src, (unsigned char *) data, len)) != NULL ||
				 (problem = check_library_abi(files[i].src, (unsigned char *) data, len, abi)) != NULL))
				pg_fatal("%s", problem);
		}
		appendPQExpBuffer(&mj, "%s\n    ", i ? "," : "");
		append_json_string(&mj, files[i].zpath);
		appendPQExpBuffer(&mj, ": \"%s\"", sha256_hex(data, len));
		pg_free(data);
	}
	appendPQExpBufferStr(&mj, "\n  }\n}\n");

	zw = zip_create(output, &err);
	if (zw == NULL)
		pg_fatal("%s", err);
	if (!zip_add(zw, "manifest.json", (unsigned char *) mj.data, mj.len, &err))
		pg_fatal("%s", err);
	for (int i = 0; i < n; i++)
	{
		size_t		len;
		char	   *data = read_file(files[i].src, &len);

		if (data == NULL || !zip_add(zw, files[i].zpath, (unsigned char *) data, len, &err))
			pg_fatal("%s", data ? err : "could not read file");
		pg_free(data);
	}
	if (!zip_finish(zw, &err))
		pg_fatal("%s", err);
	printf("wrote %s (%d files, %s)\n", output, n, abi);
}

static char *
shell_quote(const char *s)
{
	PQExpBufferData buf;
	char	   *res;

	initPQExpBuffer(&buf);
	appendPQExpBufferChar(&buf, '"');
	for (const char *c = s; *c; c++)
	{
		if (*c == '"' || *c == '\\' || *c == '$' || *c == '`')
		{
#ifdef WIN32
			if (*c == '"')
				pg_fatal("cannot use a path containing a double quote: %s", s);
			appendPQExpBufferChar(&buf, *c);
			continue;
#else
			appendPQExpBufferChar(&buf, '\\');
#endif
		}
		appendPQExpBufferChar(&buf, *c);
	}
	appendPQExpBufferChar(&buf, '"');
	res = pg_strdup(buf.data);
	termPQExpBuffer(&buf);
	return res;
}

static void
run_command(const char *cmd)
{
	int			rc;

	printf("%s\n", cmd);
	fflush(stdout);
	fflush(stderr);
	rc = system(cmd);
	if (rc != 0)
		pg_fatal("command failed: %s", wait_result_to_str(rc));
}

/*
 * Builds an extension source tree with PGXS and packages the result.  With
 * --pg-config pointing at a stock PostgreSQL 19 installation, the package
 * is a PostgreSQL 19 one.
 */
static void
build_package(const char *srcdir, const char *pg_config, const char *name,
			  const char *version, const char *output)
{
	char		cfg[MAXPGPATH];
	char		line[256];
	FILE	   *p;
	int			major;
	const char *abi;
	const char *make = getenv("MAKE") ? getenv("MAKE") : "make";
	const char *tmp = getenv("TMPDIR");
	char	   *stage;
	char	   *common;
	char	   *pkgdir;

	if (pg_config)
		strlcpy(cfg, pg_config, sizeof(cfg));
	else
	{
		strlcpy(cfg, my_exec_path, sizeof(cfg));
		get_parent_directory(cfg);
		strlcat(cfg, "/pg_config" EXE, sizeof(cfg));
	}
	if (!path_exists(cfg))
		pg_fatal("pg_config not found at \"%s\"", cfg);
	p = popen(psprintf("%s --version", shell_quote(cfg)), "r");
	if (p == NULL || fgets(line, sizeof(line), p) == NULL)
		pg_fatal("could not run \"%s --version\"", cfg);
	pclose(p);
	if (sscanf(line, "PostgreSQL %d", &major) != 1)
		pg_fatal("unexpected output from \"%s --version\": %s", cfg, line);
	if (major == PG_VERSION_NUM / 10000)
		abi = ABI_ALOHADB;
	else if (major == 19)
		abi = ABI_PG19;
	else
		pg_fatal("\"%s\" is for PostgreSQL %d; packages can be built for AlohaDB %s or PostgreSQL 19",
				 cfg, major, PG_MAJORVERSION);

#ifdef WIN32
	if (tmp == NULL)
		tmp = getenv("TEMP");
#endif
	/* a fresh private directory nobody else can have prepared */
	stage = psprintf("%s/pg_install-build-XXXXXX", tmp ? tmp : "/tmp");
	if (mkdtemp(stage) == NULL)
		pg_fatal("could not create a temporary directory in \"%s\": %m", tmp ? tmp : "/tmp");

	common = psprintf("%s -C %s USE_PGXS=1 PG_CONFIG=%s", make, shell_quote(srcdir), shell_quote(cfg));
	run_command(common);
	run_command(psprintf("%s install with_llvm=no datadir=%s pkglibdir=%s docdir=%s bindir=%s includedir_server=%s",
						 common,
						 shell_quote(psprintf("%s/share", stage)),
						 shell_quote(psprintf("%s/lib", stage)),
						 shell_quote(psprintf("%s/doc", stage)),
						 shell_quote(psprintf("%s/bin", stage)),
						 shell_quote(psprintf("%s/include", stage))));

	/* lay the result out as a package */
	pkgdir = psprintf("%s/pkg", stage);
	if (pg_mkdir_p(pkgdir, 0700) != 0)
		pg_fatal("could not create directory \"%s\": %m", pkgdir);
	if (is_dir(psprintf("%s/share/extension", stage)))
		move_path(psprintf("%s/share/extension", stage), psprintf("%s/extension", pkgdir));
	if (is_dir(psprintf("%s/lib", stage)))
		move_path(psprintf("%s/lib", stage), psprintf("%s/lib", pkgdir));
	if (is_dir(psprintf("%s/doc/extension", stage)))
		move_path(psprintf("%s/doc/extension", stage), psprintf("%s/doc", pkgdir));
	if (is_dir(psprintf("%s/bin", stage)))
		pg_log_warning("the extension installs programs; they are not packaged");
	pack_package(pkgdir, name, version, abi, PI_PLATFORM, output);
	rmtree(stage, true);
}

/* -------------------------------------------------------------------- main */

static void
usage(void)
{
	printf(_("%s installs, removes and packages extensions for AlohaDB.\n\n"), progname);
	printf(_("Usage:\n"));
	printf(_("  %s [OPTION]... PACKAGE.zip        install a package\n"), progname);
	printf(_("  %s --info PACKAGE.zip             show what a package contains\n"), progname);
	printf(_("  %s --list [--unused]              list extensions and where they are used\n"), progname);
	printf(_("  %s --remove NAME...               set unused extensions aside (restorable)\n"), progname);
	printf(_("  %s --restore NAME...              put removed extensions back\n"), progname);
	printf(_("  %s --delete NAME...               permanently delete unused or removed extensions\n"), progname);
	printf(_("  %s --remove --all-unused          set aside every unused extension\n"), progname);
	printf(_("  %s --build SRCDIR [-o FILE]       build with PGXS and package the result\n"), progname);
	printf(_("  %s --pack DIR [-o FILE]           package prebuilt files (extension/, lib/, doc/)\n"), progname);
	printf(_("\nOptions:\n"));
	printf(_("  -n, --dry-run              show what would happen without changing anything\n"));
	printf(_("  -f, --force                reinstall a package of the same version\n"));
	printf(_("  -y, --yes                  do not ask for confirmation\n"));
	printf(_("      --offline              do not contact the server (skips the in-use checks)\n"));
	printf(_("      --name NAME            package name (--build/--pack; default: the extension)\n"));
	printf(_("      --package-version VER  package version (default: the control file's)\n"));
	printf(_("      --abi ABI              --pack: %s (default) or %s\n"), ABI_ALOHADB, ABI_PG19);
	printf(_("      --platform PLATFORM    --pack: platform of a flat lib/ (default %s)\n"), PI_PLATFORM);
	printf(_("      --pg-config PATH       --build: pg_config to build with (default: this installation's)\n"));
	printf(_("  -o, --output FILE          --build/--pack: package file to write\n"));
	printf(_("  -V, --version              output version information, then exit\n"));
	printf(_("  -?, --help                 show this help, then exit\n"));
	printf(_("\nConnection options (to check which extensions are in use):\n"));
	printf(_("  -d, --dbname=DBNAME        database to connect to first (default: postgres)\n"));
	printf(_("  -h, --host=HOSTNAME        database server host or socket directory\n"));
	printf(_("  -p, --port=PORT            database server port\n"));
	printf(_("  -U, --username=USERNAME    user name to connect as (a superuser)\n"));
	printf(_("  -w, --no-password          never prompt for password\n"));
	printf(_("  -W, --password             force password prompt\n"));
	printf(_("\nExtensions that conflict with built-in ones are refused until the built-in\n"
			 "extension is removed. See the AlohaDB documentation.\n"));
}

int
main(int argc, char **argv)
{
	static struct option long_options[] = {
		{"list", no_argument, NULL, 1},
		{"unused", no_argument, NULL, 2},
		{"remove", no_argument, NULL, 3},
		{"restore", no_argument, NULL, 4},
		{"delete", no_argument, NULL, 5},
		{"all-unused", no_argument, NULL, 6},
		{"info", no_argument, NULL, 7},
		{"build", no_argument, NULL, 8},
		{"pack", no_argument, NULL, 9},
		{"offline", no_argument, NULL, 10},
		{"name", required_argument, NULL, 11},
		{"package-version", required_argument, NULL, 12},
		{"abi", required_argument, NULL, 13},
		{"platform", required_argument, NULL, 14},
		{"pg-config", required_argument, NULL, 15},
		{"output", required_argument, NULL, 'o'},
		{"dry-run", no_argument, NULL, 'n'},
		{"force", no_argument, NULL, 'f'},
		{"yes", no_argument, NULL, 'y'},
		{"dbname", required_argument, NULL, 'd'},
		{"host", required_argument, NULL, 'h'},
		{"port", required_argument, NULL, 'p'},
		{"username", required_argument, NULL, 'U'},
		{"no-password", no_argument, NULL, 'w'},
		{"password", no_argument, NULL, 'W'},
		{"version", no_argument, NULL, 'V'},
		{"help", no_argument, NULL, '?'},
		{NULL, 0, NULL, 0}
	};
	Mode		mode = MODE_INSTALL;
	int			nmodes = 0;
	int			c;
	const char *name = NULL;
	const char *pkg_version = NULL;
	const char *abi = ABI_ALOHADB;
	const char *platform = PI_PLATFORM;
	const char *pg_config = NULL;
	const char *output = NULL;
	SimpleStringList args = {0};

	pg_logging_init(argv[0]);
	set_pglocale_pgservice(argv[0], PG_TEXTDOMAIN("pg_install"));
	progname = get_progname(argv[0]);
	memset(&cparams, 0, sizeof(cparams));
	cparams.prompt_password = TRI_DEFAULT;

	if (argc > 1)
	{
		if (strcmp(argv[1], "--help") == 0 || strcmp(argv[1], "-?") == 0)
		{
			usage();
			exit(0);
		}
		if (strcmp(argv[1], "--version") == 0 || strcmp(argv[1], "-V") == 0)
		{
			puts("pg_install (PostgreSQL) " PG_VERSION);
			exit(0);
		}
	}

	while ((c = getopt_long(argc, argv, "d:fh:no:p:U:wWy", long_options, NULL)) != -1)
	{
		switch (c)
		{
			case 1:
				mode = MODE_LIST, nmodes++;
				break;
			case 2:
				only_unused = true;
				break;
			case 3:
				mode = MODE_REMOVE, nmodes++;
				break;
			case 4:
				mode = MODE_RESTORE, nmodes++;
				break;
			case 5:
				mode = MODE_DELETE, nmodes++;
				break;
			case 6:
				all_unused = true;
				break;
			case 7:
				mode = MODE_INFO, nmodes++;
				break;
			case 8:
				mode = MODE_BUILD, nmodes++;
				break;
			case 9:
				mode = MODE_PACK, nmodes++;
				break;
			case 10:
				offline = true;
				break;
			case 11:
				name = optarg;
				break;
			case 12:
				pkg_version = optarg;
				break;
			case 13:
				abi = optarg;
				break;
			case 14:
				platform = optarg;
				break;
			case 15:
				pg_config = optarg;
				break;
			case 'o':
				output = optarg;
				break;
			case 'n':
				dry_run = true;
				break;
			case 'f':
				force = true;
				break;
			case 'y':
				assume_yes = true;
				break;
			case 'd':
				cparams.dbname = pg_strdup(optarg);
				break;
			case 'h':
				cparams.pghost = pg_strdup(optarg);
				break;
			case 'p':
				cparams.pgport = pg_strdup(optarg);
				break;
			case 'U':
				cparams.pguser = pg_strdup(optarg);
				break;
			case 'w':
				cparams.prompt_password = TRI_NO;
				break;
			case 'W':
				cparams.prompt_password = TRI_YES;
				break;
			default:
				pg_log_error_hint("Try \"%s --help\" for more information.", progname);
				exit(1);
		}
	}
	for (int i = optind; i < argc; i++)
		simple_string_list_append(&args, argv[i]);

	if (nmodes > 1)
		pg_fatal("choose only one of --list, --info, --remove, --restore, --delete, --build and --pack");
	if (only_unused && mode != MODE_LIST)
		pg_fatal("--unused works with --list; to act on unused extensions use --all-unused");
	if (all_unused && mode != MODE_REMOVE && mode != MODE_DELETE)
		pg_fatal("--all-unused works with --remove or --delete");
	if (offline && (all_unused || only_unused))
		pg_fatal("finding unused extensions needs the server; do not use --offline");
	if (strcmp(abi, ABI_ALOHADB) != 0 && strcmp(abi, ABI_PG19) != 0)
		pg_fatal("--abi must be %s or %s", ABI_ALOHADB, ABI_PG19);
	if (!valid_name(platform) || strchr(platform, '-') == NULL)
		pg_fatal("--platform must look like %s", PI_PLATFORM);

	if (find_my_exec(argv[0], my_exec_path) < 0)
		pg_fatal("could not locate my own executable path");
	get_share_path(my_exec_path, share_dir);
	get_pkglib_path(my_exec_path, lib_dir);
	get_doc_path(my_exec_path, doc_dir);
	snprintf(ext_dir, sizeof(ext_dir), "%s/extension", share_dir);
	snprintf(state_dir, sizeof(state_dir), "%s/pg_install", share_dir);
	snprintf(pkgs_dir, sizeof(pkgs_dir), "%s/packages", state_dir);
	snprintf(removed_dir, sizeof(removed_dir), "%s/removed", state_dir);
	snprintf(lock_path, sizeof(lock_path), "%s/lock", state_dir);

	switch (mode)
	{
		case MODE_INSTALL:
		case MODE_INFO:
			if (args.head == NULL || args.head->next)
				pg_fatal("give exactly one package file (see \"%s --help\")", progname);
			install_package(args.head->val, mode == MODE_INFO);
			break;
		case MODE_LIST:
			if (args.head)
				pg_fatal("--list takes no arguments");
			list_extensions();
			break;
		case MODE_REMOVE:
		case MODE_DELETE:
			if (args.head == NULL && !all_unused)
				pg_fatal("name the extensions or packages to %s, or use --all-unused",
						 mode == MODE_REMOVE ? "remove" : "delete");
			remove_or_delete(&args, mode == MODE_DELETE);
			break;
		case MODE_RESTORE:
			if (args.head == NULL)
				pg_fatal("name the extensions or packages to restore");
			restore_units(&args);
			break;
		case MODE_BUILD:
			if (args.head == NULL || args.head->next)
				pg_fatal("give exactly one source directory");
			build_package(args.head->val, pg_config, name, pkg_version, output);
			break;
		case MODE_PACK:
			if (args.head == NULL || args.head->next)
				pg_fatal("give exactly one directory");
			pack_package(args.head->val, name, pkg_version, abi, platform, output);
			break;
	}
	return 0;
}
