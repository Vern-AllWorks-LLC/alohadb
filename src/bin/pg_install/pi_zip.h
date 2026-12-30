/*-------------------------------------------------------------------------
 *
 * pi_zip.h
 *	  Minimal zip archive reader and writer for pg_install.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * src/bin/pg_install/pi_zip.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PI_ZIP_H
#define PI_ZIP_H

typedef struct ZipEntry
{
	char	   *name;			/* path inside the archive */
	bool		is_dir;
	uint32		crc;
	uint64		csize;			/* compressed size */
	uint64		usize;			/* uncompressed size */
	uint16		method;			/* 0 = stored, 8 = deflate */
	uint64		local_offset;	/* offset of the local file header */
} ZipEntry;

typedef struct ZipReader
{
	char	   *path;
	unsigned char *data;		/* whole archive in memory */
	size_t		size;
	ZipEntry   *entries;
	int			nentries;
} ZipReader;

/* Opens and indexes an archive; returns NULL and sets *err on failure */
extern ZipReader *zip_open(const char *path, char **err);

/* Returns the named entry, or NULL */
extern const ZipEntry *zip_find(const ZipReader *zr, const char *name);

/*
 * Extracts an entry into a malloc'd buffer (NUL-terminated for convenience;
 * *len excludes the terminator).  Returns NULL and sets *err on failure.
 */
extern unsigned char *zip_extract(const ZipReader *zr, const ZipEntry *e,
								  size_t *len, char **err);

extern void zip_close(ZipReader *zr);

/* Writer: entries are deflated in memory and appended */
typedef struct ZipWriter ZipWriter;

extern ZipWriter *zip_create(const char *path, char **err);
extern bool zip_add(ZipWriter *zw, const char *name,
					const unsigned char *data, size_t len, char **err);
extern bool zip_finish(ZipWriter *zw, char **err);

/* Limits that protect against malicious archives */
#define ZIP_MAX_ARCHIVE_SIZE	((size_t) 1024 * 1024 * 1024)
#define ZIP_MAX_ENTRY_SIZE		((uint64) 1024 * 1024 * 1024)
#define ZIP_MAX_ENTRIES			10000
#define ZIP_MAX_TOTAL_SIZE		((uint64) 1024 * 1024 * 1024)

#endif							/* PI_ZIP_H */
