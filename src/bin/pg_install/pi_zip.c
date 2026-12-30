/*-------------------------------------------------------------------------
 *
 * pi_zip.c
 *	  Minimal zip archive reader and writer for pg_install.
 *
 * Supports what extension packages need: stored and deflated entries, no
 * encryption, no multi-disk archives and no ZIP64 (every size must fit in
 * 32 bits; packages are far smaller).  Written from the PKWARE APPNOTE
 * format description; zlib does the (de)compression and CRC-32.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * src/bin/pg_install/pi_zip.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres_fe.h"

#include <sys/stat.h>
#include <zlib.h>

#include "common/fe_memutils.h"
#include "pi_zip.h"

#define SIG_LOCAL		0x04034b50
#define SIG_CENTRAL		0x02014b50
#define SIG_EOCD		0x06054b50
#define LOCAL_HDR_LEN	30
#define CENTRAL_HDR_LEN 46
#define EOCD_LEN		22

static uint16
rd16(const unsigned char *p)
{
	return (uint16) (p[0] | (p[1] << 8));
}

static uint32
rd32(const unsigned char *p)
{
	return (uint32) p[0] | ((uint32) p[1] << 8) |
		((uint32) p[2] << 16) | ((uint32) p[3] << 24);
}

static void
wr16(unsigned char *p, uint16 v)
{
	p[0] = v & 0xff;
	p[1] = (v >> 8) & 0xff;
}

static void
wr32(unsigned char *p, uint32 v)
{
	p[0] = v & 0xff;
	p[1] = (v >> 8) & 0xff;
	p[2] = (v >> 16) & 0xff;
	p[3] = (v >> 24) & 0xff;
}

static char *
errf(const char *fmt, const char *arg)
{
	return psprintf(fmt, arg);
}

ZipReader *
zip_open(const char *path, char **err)
{
	FILE	   *f;
	struct stat st;
	ZipReader  *zr;
	size_t		pos;
	bool		found = false;
	uint16		nentries;
	uint32		cd_size,
				cd_offset;
	size_t		p;
	uint64		total;

	if (stat(path, &st) != 0)
	{
		*err = psprintf("could not stat \"%s\": %s", path, strerror(errno));
		return NULL;
	}
	if ((size_t) st.st_size > ZIP_MAX_ARCHIVE_SIZE)
	{
		*err = errf("\"%s\" is too large", path);
		return NULL;
	}
	if (st.st_size < EOCD_LEN)
	{
		*err = errf("\"%s\" is not a zip archive", path);
		return NULL;
	}
	f = fopen(path, PG_BINARY_R);
	if (f == NULL)
	{
		*err = psprintf("could not open \"%s\": %s", path, strerror(errno));
		return NULL;
	}
	zr = pg_malloc0(sizeof(ZipReader));
	zr->path = pg_strdup(path);
	zr->size = st.st_size;
	zr->data = pg_malloc(zr->size);
	if (fread(zr->data, 1, zr->size, f) != zr->size)
	{
		fclose(f);
		*err = errf("could not read \"%s\"", path);
		zip_close(zr);
		return NULL;
	}
	fclose(f);

	/* The end-of-central-directory record is followed by a comment <= 64kB */
	for (pos = zr->size - EOCD_LEN;; pos--)
	{
		if (rd32(zr->data + pos) == SIG_EOCD &&
			pos + EOCD_LEN + rd16(zr->data + pos + 20) == zr->size)
		{
			found = true;
			break;
		}
		if (pos == 0 || zr->size - pos > 65535 + EOCD_LEN)
			break;
	}
	if (!found)
	{
		*err = errf("\"%s\" is not a zip archive", path);
		zip_close(zr);
		return NULL;
	}
	if (rd16(zr->data + pos + 4) != 0 || rd16(zr->data + pos + 6) != 0 ||
		rd16(zr->data + pos + 8) != rd16(zr->data + pos + 10))
	{
		*err = errf("\"%s\": multi-disk zip archives are not supported", path);
		zip_close(zr);
		return NULL;
	}
	nentries = rd16(zr->data + pos + 10);
	cd_size = rd32(zr->data + pos + 12);
	cd_offset = rd32(zr->data + pos + 16);
	if (nentries == 0xffff || cd_offset == 0xffffffff)
	{
		*err = errf("\"%s\": ZIP64 archives are not supported", path);
		zip_close(zr);
		return NULL;
	}
	if (nentries > ZIP_MAX_ENTRIES ||
		(size_t) cd_offset + cd_size > pos)
	{
		*err = errf("\"%s\": corrupt central directory", path);
		zip_close(zr);
		return NULL;
	}

	zr->entries = pg_malloc0(sizeof(ZipEntry) * (nentries + 1));
	p = cd_offset;
	total = 0;
	for (int i = 0; i < nentries; i++)
	{
		const unsigned char *h = zr->data + p;
		uint16		flags,
					namelen,
					extralen,
					commentlen;
		ZipEntry   *e = &zr->entries[i];

		if (p + CENTRAL_HDR_LEN > (size_t) cd_offset + cd_size ||
			rd32(h) != SIG_CENTRAL)
		{
			*err = errf("\"%s\": corrupt central directory", path);
			zip_close(zr);
			return NULL;
		}
		flags = rd16(h + 8);
		e->method = rd16(h + 10);
		e->crc = rd32(h + 16);
		e->csize = rd32(h + 20);
		e->usize = rd32(h + 24);
		namelen = rd16(h + 28);
		extralen = rd16(h + 30);
		commentlen = rd16(h + 32);
		e->local_offset = rd32(h + 42);
		if (p + CENTRAL_HDR_LEN + namelen + extralen + commentlen >
			(size_t) cd_offset + cd_size || namelen == 0)
		{
			*err = errf("\"%s\": corrupt central directory", path);
			zip_close(zr);
			return NULL;
		}
		if (flags & 0x0001)
		{
			*err = errf("\"%s\": encrypted entries are not supported", path);
			zip_close(zr);
			return NULL;
		}
		if (e->csize == 0xffffffff || e->usize == 0xffffffff ||
			e->local_offset == 0xffffffff)
		{
			*err = errf("\"%s\": ZIP64 entries are not supported", path);
			zip_close(zr);
			return NULL;
		}
		e->name = pnstrdup((const char *) h + CENTRAL_HDR_LEN, namelen);
		if (strlen(e->name) != namelen)
		{
			*err = errf("\"%s\": entry name contains a NUL byte", path);
			zr->nentries = i + 1;
			zip_close(zr);
			return NULL;
		}
		e->is_dir = e->name[namelen - 1] == '/';

		/* bound what extracting everything could allocate */
		total += e->usize;
		if (total > ZIP_MAX_TOTAL_SIZE)
		{
			*err = errf("\"%s\" expands to more than the allowed total size", path);
			zr->nentries = i + 1;
			zip_close(zr);
			return NULL;
		}

		/*
		 * Reject symbolic links (Unix mode in the high 16 bits of the
		 * external attributes, when made on Unix).
		 */
		if ((rd16(h + 4) >> 8) == 3 &&
			((rd32(h + 38) >> 16) & 0170000) == 0120000)
		{
			*err = psprintf("\"%s\": entry \"%s\" is a symbolic link", path, e->name);
			zr->nentries = i + 1;
			zip_close(zr);
			return NULL;
		}
		zr->nentries = i + 1;
		p += CENTRAL_HDR_LEN + namelen + extralen + commentlen;
	}
	return zr;
}

const ZipEntry *
zip_find(const ZipReader *zr, const char *name)
{
	for (int i = 0; i < zr->nentries; i++)
		if (strcmp(zr->entries[i].name, name) == 0)
			return &zr->entries[i];
	return NULL;
}

unsigned char *
zip_extract(const ZipReader *zr, const ZipEntry *e, size_t *len, char **err)
{
	const unsigned char *h;
	size_t		start;
	unsigned char *out;

	if (e->usize > ZIP_MAX_ENTRY_SIZE)
	{
		*err = psprintf("entry \"%s\" is too large", e->name);
		return NULL;
	}
	if (e->local_offset + LOCAL_HDR_LEN > zr->size)
	{
		*err = psprintf("entry \"%s\": corrupt local header", e->name);
		return NULL;
	}
	h = zr->data + e->local_offset;
	if (rd32(h) != SIG_LOCAL)
	{
		*err = psprintf("entry \"%s\": corrupt local header", e->name);
		return NULL;
	}
	start = e->local_offset + LOCAL_HDR_LEN + rd16(h + 26) + rd16(h + 28);
	if (start > zr->size || e->csize > zr->size - start)
	{
		*err = psprintf("entry \"%s\" extends past the end of the archive", e->name);
		return NULL;
	}

	out = pg_malloc(e->usize + 1);
	if (e->method == 0)
	{
		if (e->csize != e->usize)
		{
			pg_free(out);
			*err = psprintf("entry \"%s\": size mismatch", e->name);
			return NULL;
		}
		memcpy(out, zr->data + start, e->usize);
	}
	else if (e->method == 8)
	{
		z_stream	zs;
		int			rc;

		memset(&zs, 0, sizeof(zs));
		if (inflateInit2(&zs, -MAX_WBITS) != Z_OK)
		{
			pg_free(out);
			*err = psprintf("entry \"%s\": could not initialize zlib", e->name);
			return NULL;
		}
		zs.next_in = (Bytef *) (zr->data + start);
		zs.avail_in = (uInt) e->csize;
		zs.next_out = out;
		zs.avail_out = (uInt) e->usize;
		rc = inflate(&zs, Z_FINISH);
		inflateEnd(&zs);

		/* the declared size is all we accept: no zip bombs */
		if (rc != Z_STREAM_END || zs.total_out != e->usize)
		{
			pg_free(out);
			*err = psprintf("entry \"%s\": corrupt compressed data", e->name);
			return NULL;
		}
	}
	else
	{
		pg_free(out);
		*err = psprintf("entry \"%s\": unsupported compression method %d",
						e->name, e->method);
		return NULL;
	}
	if (crc32(0L, out, (uInt) e->usize) != e->crc)
	{
		pg_free(out);
		*err = psprintf("entry \"%s\": CRC mismatch", e->name);
		return NULL;
	}
	out[e->usize] = '\0';
	*len = e->usize;
	return out;
}

void
zip_close(ZipReader *zr)
{
	if (zr == NULL)
		return;
	for (int i = 0; i < zr->nentries; i++)
		pg_free(zr->entries[i].name);
	pg_free(zr->entries);
	pg_free(zr->data);
	pg_free(zr->path);
	pg_free(zr);
}

/* ---------------------------------------------------------------- writer */

struct ZipWriter
{
	char	   *path;
	FILE	   *f;
	uint32		offset;			/* bytes written so far */
	unsigned char *cd;			/* central directory being built */
	size_t		cdlen;
	size_t		cdcap;
	int			nentries;
};

ZipWriter *
zip_create(const char *path, char **err)
{
	ZipWriter  *zw = pg_malloc0(sizeof(ZipWriter));

	zw->path = pg_strdup(path);
	zw->f = fopen(path, PG_BINARY_W);
	if (zw->f == NULL)
	{
		*err = psprintf("could not create \"%s\": %s", path, strerror(errno));
		pg_free(zw->path);
		pg_free(zw);
		return NULL;
	}
	zw->cdcap = 4096;
	zw->cd = pg_malloc(zw->cdcap);
	return zw;
}

bool
zip_add(ZipWriter *zw, const char *name, const unsigned char *data,
		size_t len, char **err)
{
	unsigned char hdr[LOCAL_HDR_LEN];
	unsigned char *comp;
	size_t		complen;
	uint16		method = 8;
	uint32		crc;
	size_t		namelen = strlen(name);
	z_stream	zs;
	unsigned char *c;

	if (len > ZIP_MAX_ENTRY_SIZE || namelen > 0xffff ||
		zw->nentries >= ZIP_MAX_ENTRIES)
	{
		*err = psprintf("\"%s\" is too large for a package", name);
		return false;
	}
	crc = crc32(0L, data, (uInt) len);

	memset(&zs, 0, sizeof(zs));
	if (deflateInit2(&zs, Z_BEST_COMPRESSION, Z_DEFLATED, -MAX_WBITS, 8,
					 Z_DEFAULT_STRATEGY) != Z_OK)
	{
		*err = pg_strdup("could not initialize zlib");
		return false;
	}
	complen = deflateBound(&zs, (uLong) len);
	comp = pg_malloc(complen);
	zs.next_in = (Bytef *) data;
	zs.avail_in = (uInt) len;
	zs.next_out = comp;
	zs.avail_out = (uInt) complen;
	if (deflate(&zs, Z_FINISH) != Z_STREAM_END)
	{
		deflateEnd(&zs);
		pg_free(comp);
		*err = psprintf("could not compress \"%s\"", name);
		return false;
	}
	complen = zs.total_out;
	deflateEnd(&zs);
	if (complen >= len)
	{
		/* incompressible: store it */
		method = 0;
		complen = len;
		memcpy(comp, data, len);
	}
	if ((uint64) zw->offset + LOCAL_HDR_LEN + namelen + complen > 0xfffffffe)
	{
		pg_free(comp);
		*err = pg_strdup("package is too large (zip archives are limited to 4 GB)");
		return false;
	}

	memset(hdr, 0, sizeof(hdr));
	wr32(hdr, SIG_LOCAL);
	wr16(hdr + 4, 20);			/* version needed: 2.0 */
	wr16(hdr + 6, 0x0800);		/* names are UTF-8 */
	wr16(hdr + 8, method);
	wr16(hdr + 10, 0);			/* time 00:00:00 */
	wr16(hdr + 12, (1 << 5) | 1);	/* date 1980-01-01: reproducible */
	wr32(hdr + 14, crc);
	wr32(hdr + 18, (uint32) complen);
	wr32(hdr + 22, (uint32) len);
	wr16(hdr + 26, (uint16) namelen);
	if (fwrite(hdr, 1, sizeof(hdr), zw->f) != sizeof(hdr) ||
		fwrite(name, 1, namelen, zw->f) != namelen ||
		(complen > 0 && fwrite(comp, 1, complen, zw->f) != complen))
	{
		pg_free(comp);
		*err = psprintf("could not write \"%s\": %s", zw->path, strerror(errno));
		return false;
	}
	pg_free(comp);

	while (zw->cdlen + CENTRAL_HDR_LEN + namelen > zw->cdcap)
	{
		zw->cdcap *= 2;
		zw->cd = pg_realloc(zw->cd, zw->cdcap);
	}
	c = zw->cd + zw->cdlen;
	memset(c, 0, CENTRAL_HDR_LEN);
	wr32(c, SIG_CENTRAL);
	wr16(c + 4, (3 << 8) | 20); /* made by: Unix, 2.0 */
	wr16(c + 6, 20);
	wr16(c + 8, 0x0800);
	wr16(c + 10, method);
	wr16(c + 14, (1 << 5) | 1);
	wr32(c + 16, crc);
	wr32(c + 20, (uint32) complen);
	wr32(c + 24, (uint32) len);
	wr16(c + 28, (uint16) namelen);
	wr32(c + 38, (uint32) 0100644 << 16);	/* regular file, rw-r--r-- */
	wr32(c + 42, zw->offset);
	memcpy(c + CENTRAL_HDR_LEN, name, namelen);
	zw->cdlen += CENTRAL_HDR_LEN + namelen;
	zw->offset += LOCAL_HDR_LEN + namelen + complen;
	zw->nentries++;
	return true;
}

bool
zip_finish(ZipWriter *zw, char **err)
{
	unsigned char eocd[EOCD_LEN];
	bool		ok = true;

	memset(eocd, 0, sizeof(eocd));
	wr32(eocd, SIG_EOCD);
	wr16(eocd + 8, (uint16) zw->nentries);
	wr16(eocd + 10, (uint16) zw->nentries);
	wr32(eocd + 12, (uint32) zw->cdlen);
	wr32(eocd + 16, zw->offset);
	if (fwrite(zw->cd, 1, zw->cdlen, zw->f) != zw->cdlen ||
		fwrite(eocd, 1, sizeof(eocd), zw->f) != sizeof(eocd))
	{
		*err = psprintf("could not write \"%s\": %s", zw->path, strerror(errno));
		ok = false;
	}
	if (fclose(zw->f) != 0 && ok)
	{
		*err = psprintf("could not write \"%s\": %s", zw->path, strerror(errno));
		ok = false;
	}
	pg_free(zw->cd);
	pg_free(zw->path);
	pg_free(zw);
	return ok;
}
