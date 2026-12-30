/*-------------------------------------------------------------------------
 *
 * pq_io.c
 *	  File sources for the typed Parquet reader: location expansion (single
 *	  files, directories, glob patterns, S3 prefixes, hive-style key=value
 *	  partition directories), access checks (pg_parquetio.allowed_paths for
 *	  local files, pg_parquetio.allowed_urls for remote ones), byte-range
 *	  reads, and a per-backend cache of parsed footers.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_parquetio/pq_io.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <limits.h>

#include <sys/stat.h>

#include "access/xact.h"
#include "catalog/namespace.h"
#include "catalog/pg_type.h"
#include "nodes/makefuncs.h"
#include "commands/defrem.h"
#include "common/file_utils.h"
#include "common/hashfn.h"
#include "executor/spi.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "storage/fd.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

#include "pg_parquetio.h"
#include "pq_internal.h"

char	   *pq_allowed_urls = NULL;
int			pq_remote_timeout = 30;
int			pq_remote_max_mb = 0;
int			pq_max_footer_mb = 64;
static int	pq_cache_entries = 256;

#define PQ_FOOTER_GUESS		(64 * 1024)
#define PQ_MAX_FILES		100000
#define PQ_MAX_WALK_DEPTH	32

void
pq_io_init_gucs(void)
{
	DefineCustomStringVariable("pg_parquetio.allowed_urls",
							   "Comma-separated URL prefixes (https://..., http://..., s3://bucket/...) that pg_parquetio may read Parquet files from; \"*\" allows any",
							   "Empty (the default) disables remote reads.",
							   &pq_allowed_urls,
							   "",
							   PGC_SUSET,
							   0,
							   NULL, NULL, NULL);
	DefineCustomIntVariable("pg_parquetio.remote_timeout",
							"Seconds to wait for a remote server to connect or send data",
							NULL,
							&pq_remote_timeout,
							30, 1, 3600,
							PGC_USERSET,
							GUC_UNIT_S,
							NULL, NULL, NULL);
	DefineCustomIntVariable("pg_parquetio.remote_max_mb",
							"Maximum megabytes one scan may read from remote files (0 = no limit)",
							NULL,
							&pq_remote_max_mb,
							0, 0, INT_MAX,
							PGC_SUSET,
							GUC_UNIT_MB,
							NULL, NULL, NULL);
	DefineCustomIntVariable("pg_parquetio.max_footer_mb",
							"Largest Parquet footer (file metadata) that is read, in megabytes",
							NULL,
							&pq_max_footer_mb,
							64, 1, 1024,
							PGC_SUSET,
							GUC_UNIT_MB,
							NULL, NULL, NULL);
	DefineCustomIntVariable("pg_parquetio.metadata_cache_entries",
							"Number of parsed Parquet footers each session keeps",
							NULL,
							&pq_cache_entries,
							256, 0, 100000,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);
}

/* ================================================================
 * Access checks
 * ================================================================ */

bool
pq_is_url(const char *spec)
{
	return pg_strncasecmp(spec, "http://", 7) == 0 ||
		pg_strncasecmp(spec, "https://", 8) == 0 ||
		pg_strncasecmp(spec, "s3://", 5) == 0;
}

/* Hide userinfo and query strings (presigned URLs carry signatures) */
char *
pq_redact(const char *name)
{
	const char *scheme_end;
	const char *auth;
	const char *at;
	const char *slash;
	const char *q;
	StringInfoData s;

	if (!pq_is_url(name) || pg_strncasecmp(name, "s3://", 5) == 0)
		return pstrdup(name);
	scheme_end = strstr(name, "://");
	auth = scheme_end + 3;
	slash = strchr(auth, '/');
	at = strchr(auth, '@');
	initStringInfo(&s);
	appendBinaryStringInfo(&s, name, auth - name);
	if (at && (slash == NULL || at < slash))
		auth = at + 1;
	q = strpbrk(auth, "?#");
	if (q)
	{
		appendBinaryStringInfo(&s, auth, q - auth);
		appendStringInfoString(&s, "?...");
	}
	else
		appendStringInfoString(&s, auth);
	return s.data;
}

void
pq_check_remote_allowed(const char *url)
{
	char	   *list;
	char	   *tok;
	char	   *save;

	if (!pq_remote_available())
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("remote Parquet files are not supported by this build"),
				 errdetail("pg_parquetio was built without libcurl.")));
	if (pq_allowed_urls == NULL || pq_allowed_urls[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("remote Parquet access is disabled"),
				 errhint("A superuser can list allowed URL prefixes in pg_parquetio.allowed_urls.")));
	list = pstrdup(pq_allowed_urls);
	for (tok = strtok_r(list, ",", &save); tok; tok = strtok_r(NULL, ",", &save))
	{
		char	   *end;

		while (*tok == ' ')
			tok++;
		end = tok + strlen(tok);
		while (end > tok && end[-1] == ' ')
			*--end = '\0';
		if (*tok == '\0')
			continue;
		if (strcmp(tok, "*") == 0 || strncmp(url, tok, strlen(tok)) == 0)
			return;
	}
	ereport(ERROR,
			(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
			 errmsg("URL \"%s\" is not in pg_parquetio.allowed_urls", pq_redact(url))));
}

void
pq_check_local_allowed(const char *path)
{
	if (!parquet_validate_path(path))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("file path \"%s\" is not in an allowed directory", path),
				 errhint("Set pg_parquetio.allowed_paths to allow this directory.")));
}

/* ================================================================
 * Remote options
 * ================================================================ */

static void
load_credential(PqRemoteOpts *ro, const char *label)
{
	Oid			argtypes[1] = {TEXTOID};
	Datum		args[1];
	int			rc;
	MemoryContext caller = CurrentMemoryContext;
	HeapTuple	tup;
	TupleDesc	td;
	char	   *v;

	if (!OidIsValid(RangeVarGetRelid(makeRangeVar(NULL, "pg_objectstore_credentials", -1),
									 NoLock, true)))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_OBJECT),
				 errmsg("S3 credential \"%s\" not found", label),
				 errhint("Named credentials come from pg_objectstore (objectstore_credential_register).")));

	args[0] = CStringGetTextDatum(label);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "SPI_connect failed");
	rc = SPI_execute_with_args("SELECT config->>'access_key_id', config->>'secret_access_key', "
							   "config->>'region', config->>'endpoint', config->>'session_token' "
							   "FROM pg_objectstore_credentials WHERE label = $1 AND provider = 's3'",
							   1, argtypes, args, NULL, true, 1);
	if (rc != SPI_OK_SELECT || SPI_processed != 1)
	{
		SPI_finish();
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_OBJECT),
				 errmsg("S3 credential \"%s\" not found", label)));
	}
	tup = SPI_tuptable->vals[0];
	td = SPI_tuptable->tupdesc;
	/* copy out into the caller's context (SPI_finish frees SPI memory) */
#define GETCOL(i, field) \
	do { \
		v = SPI_getvalue(tup, td, i); \
		if (v && ro->field == NULL) \
			ro->field = MemoryContextStrdup(caller, v); \
	} while (0)
	GETCOL(1, access_key);
	GETCOL(2, secret_key);
	GETCOL(3, region);
	GETCOL(4, endpoint);
	GETCOL(5, session_token);
#undef GETCOL
	SPI_finish();
}

/* the user mapping of the current user (or PUBLIC) for a server, or NULL */
UserMapping *
pq_user_mapping(Oid serverid)
{
	Oid			userid = GetUserId();

	if (SearchSysCacheExists2(USERMAPPINGUSERSERVER, ObjectIdGetDatum(userid),
							  ObjectIdGetDatum(serverid)) ||
		SearchSysCacheExists2(USERMAPPINGUSERSERVER, ObjectIdGetDatum(InvalidOid),
							  ObjectIdGetDatum(serverid)))
		return GetUserMapping(userid, serverid);
	return NULL;
}

/*
 * Options understood for remote access (server options, user mapping
 * options, or the options jsonb of the SQL functions, flattened to
 * DefElems by the caller).  Unknown options are ignored here.
 */
PqRemoteOpts *
pq_remote_opts_from_list(List *options, PqRemoteOpts *base)
{
	PqRemoteOpts *ro = base ? base : palloc0(sizeof(PqRemoteOpts));
	ListCell   *lc;
	char	   *credential = NULL;

	foreach(lc, options)
	{
		DefElem    *d = (DefElem *) lfirst(lc);

		if (strcmp(d->defname, "region") == 0)
			ro->region = defGetString(d);
		else if (strcmp(d->defname, "endpoint") == 0)
			ro->endpoint = defGetString(d);
		else if (strcmp(d->defname, "url_style") == 0)
		{
			char	   *v = defGetString(d);

			ro->path_style_set = true;
			if (pg_strcasecmp(v, "path") == 0)
				ro->path_style = true;
			else if (pg_strcasecmp(v, "virtual") == 0 || pg_strcasecmp(v, "vhost") == 0)
				ro->path_style = false;
			else
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("url_style must be \"path\" or \"virtual\"")));
		}
		else if (strcmp(d->defname, "access_key_id") == 0)
			ro->access_key = defGetString(d);
		else if (strcmp(d->defname, "secret_access_key") == 0)
			ro->secret_key = defGetString(d);
		else if (strcmp(d->defname, "session_token") == 0)
			ro->session_token = defGetString(d);
		else if (strcmp(d->defname, "credential") == 0)
			credential = defGetString(d);
	}
	if (credential)
		load_credential(ro, credential);
	return ro;
}

/* ================================================================
 * Pattern matching and expansion
 * ================================================================ */

static bool
has_wildcard(const char *s)
{
	return strpbrk(s, "*?[") != NULL;
}

/*
 * Glob match: '*' and '?' do not cross '/', "**" matches any number of
 * characters including '/', "[...]" is a character class ("[!...]" negated).
 */
static bool
glob_match(const char *p, const char *s)
{
	check_stack_depth();
	for (; *p; p++)
	{
		switch (*p)
		{
			case '*':
				if (p[1] == '*')
				{
					const char *rest = p + 2;

					/* "**" followed by "/" also matches zero directories */
					if (*rest == '/' && glob_match(rest + 1, s))
						return true;
					for (;; s++)
					{
						if (glob_match(rest, s))
							return true;
						if (*s == '\0')
							return false;
					}
				}
				for (;; s++)
				{
					if (glob_match(p + 1, s))
						return true;
					if (*s == '\0' || *s == '/')
						return false;
				}
			case '?':
				if (*s == '\0' || *s == '/')
					return false;
				s++;
				break;
			case '[':
				{
					const char *q = p + 1;
					bool		neg = false;
					bool		hit = false;

					if (*s == '\0' || *s == '/')
						return false;
					if (*q == '!' || *q == '^')
					{
						neg = true;
						q++;
					}
					do
					{
						if (*q == '\0')
							return false;	/* unterminated class */
						if (q[1] == '-' && q[2] && q[2] != ']')
						{
							if ((unsigned char) *s >= (unsigned char) q[0] &&
								(unsigned char) *s <= (unsigned char) q[2])
								hit = true;
							q += 3;
						}
						else
						{
							if (*q == *s)
								hit = true;
							q++;
						}
					} while (*q != ']');
					if (hit == neg)
						return false;
					p = q;
					s++;
					break;
				}
			default:
				if (*p != *s)
					return false;
				s++;
				break;
		}
	}
	return *s == '\0';
}

static int
cmp_loc(const ListCell *a, const ListCell *b)
{
	return strcmp(((PqLocation *) lfirst(a))->name, ((PqLocation *) lfirst(b))->name);
}

static void
walk_dir(const char *dir, bool recursive, int depth, List **out)
{
	DIR		   *d;
	struct dirent *de;

	if (depth > PQ_MAX_WALK_DEPTH)
		return;
	d = AllocateDir(dir);
	if (d == NULL)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not open directory \"%s\": %m", dir)));
	while ((de = ReadDir(d, dir)) != NULL)
	{
		char	   *path;
		PGFileType	t;

		if (de->d_name[0] == '.')
			continue;			/* hidden files, ".", ".." */
		if (de->d_name[0] == '_')
			continue;			/* writer markers like _SUCCESS, _metadata */
		path = psprintf("%s/%s", dir, de->d_name);
		t = get_dirent_type(path, de, true, ERROR);
		if (t == PGFILETYPE_DIR)
		{
			if (recursive)
				walk_dir(path, true, depth + 1, out);
		}
		else if (t == PGFILETYPE_REG)
		{
			*out = lappend(*out, path);
			if (list_length(*out) > PQ_MAX_FILES)
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("more than %d files under \"%s\"", PQ_MAX_FILES, dir)));
		}
		CHECK_FOR_INTERRUPTS();
	}
	FreeDir(d);
}

static bool ends_with(const char *s, const char *suffix);

/* a .parquet file, or a directory with one somewhere below it */
bool
pq_has_parquet_files(const char *path)
{
	struct stat st;
	List	   *files = NIL;
	ListCell   *lc;

	if (stat(path, &st) != 0)
		return false;
	if (!S_ISDIR(st.st_mode))
		return ends_with(path, ".parquet");
	walk_dir(path, true, 0, &files);
	foreach(lc, files)
		if (ends_with((char *) lfirst(lc), ".parquet"))
			return true;
	return false;
}

static bool
ends_with(const char *s, const char *suffix)
{
	size_t		a = strlen(s),
				b = strlen(suffix);

	return a >= b && pg_strcasecmp(s + a - b, suffix) == 0;
}

/* URL-decode a hive partition value */
static char *
unescape_part(const char *s, int len)
{
	StringInfoData o;
	int			i;

	initStringInfo(&o);
	for (i = 0; i < len; i++)
	{
		if (s[i] == '%' && i + 2 < len && isxdigit((unsigned char) s[i + 1]) &&
			isxdigit((unsigned char) s[i + 2]))
		{
			char		h[3] = {s[i + 1], s[i + 2], 0};

			appendStringInfoChar(&o, (char) strtol(h, NULL, 16));
			i += 2;
		}
		else
			appendStringInfoChar(&o, s[i]);
	}
	return o.data;
}

/* parse key=value directory components of "rel" (relative to the base) */
static void
parse_partitions(PqLocation *loc, const char *rel)
{
	const char *p = rel;
	int			cap = 4;

	loc->part_keys = palloc(sizeof(char *) * cap);
	loc->part_vals = palloc(sizeof(char *) * cap);
	for (;;)
	{
		const char *slash = strchr(p, '/');
		const char *eq;

		if (slash == NULL)
			break;				/* the file name itself */
		eq = memchr(p, '=', slash - p);
		if (eq && eq > p)
		{
			char	   *v = unescape_part(eq + 1, (int) (slash - eq - 1));

			if (loc->npart >= cap)
			{
				cap *= 2;
				loc->part_keys = repalloc(loc->part_keys, sizeof(char *) * cap);
				loc->part_vals = repalloc(loc->part_vals, sizeof(char *) * cap);
			}
			loc->part_keys[loc->npart] = unescape_part(p, (int) (eq - p));
			loc->part_vals[loc->npart] =
				strcmp(v, "__HIVE_DEFAULT_PARTITION__") == 0 ? NULL : v;
			loc->npart++;
		}
		p = slash + 1;
	}
}

/* the part of a pattern before its first wildcard, cut at a '/' */
static char *
literal_dir_prefix(const char *pat)
{
	const char *w = strpbrk(pat, "*?[");
	const char *slash;

	if (w == NULL)
		return pstrdup(pat);
	slash = w;
	while (slash > pat && slash[-1] != '/')
		slash--;
	return pnstrdup(pat, slash - pat);
}

/*
 * Expand a location spec into a sorted list of PqLocation.  "hive": 1 on,
 * 0 off, -1 auto (on when key=value directories are present).
 */
List *
pq_expand(const char *spec, PqRemoteOpts *ro, int hive)
{
	List	   *names = NIL;
	List	   *locs = NIL;
	char	   *base;			/* names are matched below this prefix */
	PqSourceKind kind;
	char	   *bucket = NULL;
	ListCell   *lc;
	bool		any_part = false;

	if (spec == NULL || spec[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("no Parquet file location given")));

	if (pg_strncasecmp(spec, "http://", 7) == 0 || pg_strncasecmp(spec, "https://", 8) == 0)
	{
		PqLocation *l = palloc0(sizeof(PqLocation));

		pq_check_remote_allowed(spec);
		l->kind = PQS_HTTP;
		l->name = pstrdup(spec);
		return list_make1(l);
	}

	if (pg_strncasecmp(spec, "s3://", 5) == 0)
	{
		const char *b = spec + 5;
		const char *slash = strchr(b, '/');
		char	   *key;

		pq_check_remote_allowed(spec);
		if (ro && ro->endpoint && ro->endpoint[0])
		{
			/* requests go to the endpoint: it must be allowed as well */
			char	   *ep = pstrdup(ro->endpoint);

			while (strlen(ep) > 0 && ep[strlen(ep) - 1] == '/')
				ep[strlen(ep) - 1] = '\0';
			pq_check_remote_allowed(psprintf("%s/", ep));
		}
		kind = PQS_S3;
		if (slash == NULL || slash == b)
		{
			if (slash == b)
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("invalid S3 location \"%s\"", spec)));
			bucket = pstrdup(b);
			key = pstrdup("");
		}
		else
		{
			bucket = pnstrdup(b, slash - b);
			key = pstrdup(slash + 1);
		}
		if (!has_wildcard(key) && key[0] != '\0' && !ends_with(key, "/"))
		{
			PqLocation *l = palloc0(sizeof(PqLocation));

			l->kind = PQS_S3;
			l->name = pstrdup(spec);
			l->bucket = bucket;
			l->key = key;
			return list_make1(l);
		}
		else
		{
			char	   *prefix = literal_dir_prefix(key);
			char	   *pattern = has_wildcard(key) ? key : psprintf("%s**", key);
			List	   *keys = pq_s3_list(ro, bucket, has_wildcard(key) ? prefix : key);

			base = psprintf("s3://%s/%s", bucket, has_wildcard(key) ? prefix : key);
			foreach(lc, keys)
			{
				char	   *k = (char *) lfirst(lc);
				const char *fname = strrchr(k, '/') ? strrchr(k, '/') + 1 : k;

				if (ends_with(k, "/") || fname[0] == '.' || fname[0] == '_')
					continue;
				if (!glob_match(pattern, k))
					continue;
				if (!has_wildcard(key) && !ends_with(k, ".parquet"))
					continue;
				names = lappend(names, psprintf("s3://%s/%s", bucket, k));
			}
		}
	}
	else
	{
		struct stat st;

		kind = PQS_LOCAL;
		if (!is_absolute_path(spec))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("Parquet file path \"%s\" must be absolute", spec)));
		if (has_wildcard(spec))
		{
			char	   *dir = literal_dir_prefix(spec);
			const char *rest = spec + strlen(dir);
			bool		recursive = (strchr(rest, '/') != NULL);
			List	   *files = NIL;
			char	   *walkdir = pstrdup(dir);

			if (strlen(walkdir) > 1 && walkdir[strlen(walkdir) - 1] == '/')
				walkdir[strlen(walkdir) - 1] = '\0';
			pq_check_local_allowed(walkdir);
			base = dir;
			walk_dir(walkdir, recursive, 0, &files);
			foreach(lc, files)
			{
				char	   *f = (char *) lfirst(lc);

				if (glob_match(spec, f))
					names = lappend(names, f);
			}
		}
		else if (stat(spec, &st) == 0 && S_ISDIR(st.st_mode))
		{
			List	   *files = NIL;
			char	   *dir = pstrdup(spec);

			if (strlen(dir) > 1 && dir[strlen(dir) - 1] == '/')
				dir[strlen(dir) - 1] = '\0';
			pq_check_local_allowed(dir);
			base = psprintf("%s/", dir);
			walk_dir(dir, true, 0, &files);
			foreach(lc, files)
			{
				char	   *f = (char *) lfirst(lc);

				if (ends_with(f, ".parquet"))
					names = lappend(names, f);
			}
		}
		else
		{
			PqLocation *l = palloc0(sizeof(PqLocation));

			pq_check_local_allowed(spec);
			l->kind = PQS_LOCAL;
			l->name = pstrdup(spec);
			return list_make1(l);
		}
	}

	if (names == NIL)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_FILE),
				 errmsg("no Parquet files match \"%s\"", pq_redact(spec))));

	foreach(lc, names)
	{
		char	   *n = (char *) lfirst(lc);
		PqLocation *l = palloc0(sizeof(PqLocation));

		l->kind = kind;
		l->name = n;
		if (kind == PQS_LOCAL)
			pq_check_local_allowed(n);	/* symlinks must stay inside */
		else
		{
			l->bucket = bucket;
			l->key = pstrdup(n + 5 + strlen(bucket) + 1);
		}
		if (hive != 0 && strncmp(n, base, strlen(base)) == 0)
		{
			parse_partitions(l, n + strlen(base));
			if (l->npart > 0)
				any_part = true;
		}
		locs = lappend(locs, l);
	}
	list_sort(locs, cmp_loc);

	if (hive == 1 && !any_part)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("no key=value partition directories under \"%s\"", pq_redact(spec))));
	if (!any_part)
	{
		foreach(lc, locs)
			((PqLocation *) lfirst(lc))->npart = 0;
	}
	return locs;
}

/* ================================================================
 * Sources
 * ================================================================ */

PqSource *
pq_source_open(PqLocation *loc, PqRemoteOpts *ro, PqScanCounters *cnt)
{
	PqSource   *src = palloc0(sizeof(PqSource));

	src->loc = loc;
	src->ro = ro;
	src->fd = -1;
	src->size = -1;
	if (loc->kind == PQS_LOCAL)
	{
		struct stat st;

		src->fd = PathNameOpenFile(loc->name, O_RDONLY | PG_BINARY);
		if (src->fd < 0)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not open file \"%s\": %m", loc->name)));
		if (stat(loc->name, &st) != 0)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not stat file \"%s\": %m", loc->name)));
		src->size = (int64) st.st_size;
		src->mtime = psprintf(INT64_FORMAT ".%lu.%lu", (int64) st.st_mtime,
							  (unsigned long) st.st_ino, (unsigned long) st.st_dev);
	}
	return src;
}

void
pq_source_close(PqSource *src)
{
	if (src->fd >= 0)
		FileClose(src->fd);
	src->fd = -1;
}

void
pq_source_read(PqSource *src, int64 off, int64 len, uint8 *dst, PqScanCounters *cnt)
{
	if (len <= 0)
		return;
	if (off < 0 || (src->size >= 0 && off + len > src->size))
		pq_corrupt("read past the end of the file");
	if (cnt)
	{
		cnt->requests++;
		cnt->bytes_read += len;
	}
	if (src->loc->kind == PQS_LOCAL)
	{
		int64		done = 0;

		while (done < len)
		{
			ssize_t		n = FileRead(src->fd, dst + done,
									 (size_t) Min(len - done, (int64) 64 * 1024 * 1024),
									 (off_t) (off + done), WAIT_EVENT_DATA_FILE_READ);

			if (n < 0)
				ereport(ERROR,
						(errcode_for_file_access(),
						 errmsg("could not read file \"%s\": %m", src->loc->name)));
			if (n == 0)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("unexpected end of file \"%s\"", src->loc->name)));
			done += n;
		}
		return;
	}
	if (cnt && pq_remote_max_mb > 0 &&
		cnt->bytes_read > (int64) pq_remote_max_mb * 1024 * 1024)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("scan would read more than %d MB from remote files", pq_remote_max_mb),
				 errhint("Raise pg_parquetio.remote_max_mb.")));
	pq_remote_get(src->loc, src->ro, "GET", NULL, off, len, false, NULL, dst, len, NULL);
}

/* ================================================================
 * Footer cache
 * ================================================================ */

typedef struct PqCacheEntry
{
	uint64		hash;			/* key */
	char	   *name;
	MemoryContext cxt;
	PqFileMeta *fm;
	int64		size;
	char	   *version;		/* mtime/inode, or ETag / Last-Modified */
	TimestampTz validated;		/* statement start when last checked */
	int			pins;
} PqCacheEntry;

static HTAB *pq_cache = NULL;
static MemoryContext pq_cache_cxt = NULL;

static void
pq_cache_xact_cb(XactEvent event, void *arg)
{
	HASH_SEQ_STATUS hs;
	PqCacheEntry *e;

	if (pq_cache == NULL)
		return;
	if (event != XACT_EVENT_COMMIT && event != XACT_EVENT_ABORT &&
		event != XACT_EVENT_PARALLEL_COMMIT && event != XACT_EVENT_PARALLEL_ABORT)
		return;
	hash_seq_init(&hs, pq_cache);
	while ((e = hash_seq_search(&hs)) != NULL)
		e->pins = 0;
}

static void
pq_cache_init(void)
{
	HASHCTL		ctl;

	if (pq_cache)
		return;
	pq_cache_cxt = AllocSetContextCreate(TopMemoryContext, "pg_parquetio footer cache",
										 ALLOCSET_DEFAULT_SIZES);
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(uint64);
	ctl.entrysize = sizeof(PqCacheEntry);
	ctl.hcxt = pq_cache_cxt;
	pq_cache = hash_create("pg_parquetio footers", 64, &ctl,
						   HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	RegisterXactCallback(pq_cache_xact_cb, NULL);
}

static void
pq_cache_evict(void)
{
	HASH_SEQ_STATUS hs;
	PqCacheEntry *e;

	if (hash_get_num_entries(pq_cache) < pq_cache_entries)
		return;
	hash_seq_init(&hs, pq_cache);
	while ((e = hash_seq_search(&hs)) != NULL)
	{
		if (e->pins > 0)
			continue;
		MemoryContextDelete(e->cxt);
		hash_search(pq_cache, &e->hash, HASH_REMOVE, NULL);
	}
}

static char *
cache_key(PqSource *src)
{
	if (src->loc->kind == PQS_S3)
		return psprintf("%s|%s", src->ro && src->ro->endpoint ? src->ro->endpoint : "",
						src->loc->name);
	return pstrdup(src->loc->name);
}

/* fetch the footer and parse it */
static PqFileMeta *
read_footer(PqSource *src, PqScanCounters *cnt, MemoryContext cxt)
{
	uint8	   *tail;
	int64		tail_len;
	int64		size;
	uint32		flen;
	uint8	   *footer;
	PqFileMeta *fm;
	MemoryContext old;
	const char *disp = src->loc->name;

	if (src->loc->kind == PQS_LOCAL)
	{
		uint8		magic[4];

		size = src->size;
		if (size < 12)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_EXCEPTION),
					 errmsg("\"%s\" is not a valid Parquet file", disp)));
		pq_source_read(src, 0, 4, magic, cnt);
		if (memcmp(magic, "PAR1", 4) != 0)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_EXCEPTION),
					 errmsg("\"%s\" is not a valid Parquet file", disp)));
		tail_len = Min(size, (int64) PQ_FOOTER_GUESS);
		tail = palloc(tail_len);
		pq_source_read(src, size - tail_len, tail_len, tail, cnt);
	}
	else
	{
		StringInfoData body;
		PqHttpResult res;

		disp = pq_redact(src->loc->name);
		initStringInfo(&body);
		if (cnt)
			cnt->requests++;
		pq_remote_get(src->loc, src->ro, "GET", NULL, 0, PQ_FOOTER_GUESS, true,
					  &body, NULL, 0, &res);
		if (cnt)
			cnt->bytes_read += body.len;
		size = res.total_size >= 0 ? res.total_size : body.len;
		src->size = size;
		src->etag = res.etag;
		src->mtime = res.last_modified;
		tail = (uint8 *) body.data;
		tail_len = body.len;
		if (size < 12 || tail_len < 8)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_EXCEPTION),
					 errmsg("\"%s\" is not a valid Parquet file", disp)));
	}

	if (memcmp(tail + tail_len - 4, "PARE", 4) == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("encrypted Parquet file \"%s\" is not supported", disp)));
	if (memcmp(tail + tail_len - 4, "PAR1", 4) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_EXCEPTION),
				 errmsg("\"%s\" is not a valid Parquet file (bad footer magic)", disp)));
	flen = (uint32) tail[tail_len - 8] | ((uint32) tail[tail_len - 7] << 8) |
		((uint32) tail[tail_len - 6] << 16) | ((uint32) tail[tail_len - 5] << 24);
	if (flen == 0 || (int64) flen > size - 12)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_EXCEPTION),
				 errmsg("invalid Parquet footer length %u in \"%s\"", flen, disp)));
	if ((int64) flen > (int64) pq_max_footer_mb * 1024 * 1024)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("Parquet footer of \"%s\" is larger than %d MB", disp, pq_max_footer_mb),
				 errhint("Raise pg_parquetio.max_footer_mb.")));
	if ((int64) flen + 8 <= tail_len)
		footer = tail + tail_len - 8 - flen;
	else
	{
		footer = palloc(flen);
		pq_source_read(src, size - 8 - flen, flen, footer, cnt);
	}
	old = MemoryContextSwitchTo(cxt);
	fm = pq_parse_footer(footer, flen, size);
	MemoryContextSwitchTo(old);
	return fm;
}

static bool
same_version(PqSource *src, PqCacheEntry *e, PqScanCounters *cnt)
{
	if (src->loc->kind == PQS_LOCAL)
		return src->size == e->size && e->version && strcmp(src->mtime, e->version) == 0;

	/* remote: revalidate once per statement with a HEAD request */
	if (e->validated == GetCurrentStatementStartTimestamp())
	{
		src->size = e->size;
		return true;
	}
	{
		PqHttpResult res;
		const char *v;

		if (cnt)
			cnt->requests++;
		pq_remote_get(src->loc, src->ro, "HEAD", NULL, 0, 0, false, NULL, NULL, 0, &res);
		v = res.etag ? res.etag : res.last_modified;
		if (res.total_size != e->size || v == NULL || e->version == NULL ||
			strcmp(v, e->version) != 0)
			return false;
		src->size = e->size;
		e->validated = GetCurrentStatementStartTimestamp();
		return true;
	}
}

/*
 * Parsed footer of a source, from the cache when the file is unchanged.
 * The result stays valid until pq_meta_release() or the end of the
 * transaction.
 */
PqFileMeta *
pq_meta_get(PqSource *src, PqScanCounters *cnt)
{
	char	   *key;
	uint64		h;
	PqCacheEntry *e;
	bool		found;
	MemoryContext cxt;
	PqFileMeta *fm;

	pq_cache_init();
	key = cache_key(src);
	h = hash_bytes_extended((const unsigned char *) key, strlen(key), 0);
	e = hash_search(pq_cache, &h, HASH_FIND, NULL);
	if (e && strcmp(e->name, key) == 0 && same_version(src, e, cnt))
	{
		e->pins++;
		return e->fm;
	}
	if (e && e->pins == 0)
	{
		MemoryContextDelete(e->cxt);
		hash_search(pq_cache, &h, HASH_REMOVE, NULL);
		e = NULL;
	}

	cxt = AllocSetContextCreate(pq_cache_cxt, "parquet footer", ALLOCSET_SMALL_SIZES);
	PG_TRY();
	{
		fm = read_footer(src, cnt, cxt);
	}
	PG_CATCH();
	{
		MemoryContextDelete(cxt);
		PG_RE_THROW();
	}
	PG_END_TRY();

	if (e != NULL || pq_cache_entries == 0)
	{
		/* still pinned by another scan (or caching off): keep it private */
		MemoryContextSetParent(cxt, CurTransactionContext);
		return fm;
	}
	pq_cache_evict();
	e = hash_search(pq_cache, &h, HASH_ENTER, &found);
	e->name = MemoryContextStrdup(cxt, key);
	e->cxt = cxt;
	e->fm = fm;
	e->size = src->size;
	e->version = NULL;
	if (src->loc->kind == PQS_LOCAL)
		e->version = MemoryContextStrdup(cxt, src->mtime);
	else if (src->etag || src->mtime)
		e->version = MemoryContextStrdup(cxt, src->etag ? src->etag : src->mtime);
	e->validated = GetCurrentStatementStartTimestamp();
	e->pins = 1;
	return fm;
}

void
pq_meta_release(PqFileMeta *fm)
{
	HASH_SEQ_STATUS hs;
	PqCacheEntry *e;

	if (pq_cache == NULL || fm == NULL)
		return;
	hash_seq_init(&hs, pq_cache);
	while ((e = hash_seq_search(&hs)) != NULL)
	{
		if (e->fm == fm)
		{
			if (e->pins > 0)
				e->pins--;
			hash_seq_term(&hs);
			return;
		}
	}
}
