/*-------------------------------------------------------------------------
 *
 * extension_conflicts.c
 *	  Third-party extensions that collide with parts of AlohaDB.
 *
 * See src/include/common/extension_conflicts.h.  Keep the table in sync
 * with the "Third-party extensions" section of README.md.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * src/common/extension_conflicts.c
 *
 *-------------------------------------------------------------------------
 */
#ifndef FRONTEND
#include "postgres.h"
#else
#include "postgres_fe.h"
#endif

#include "common/extension_conflicts.h"

static const ExtensionConflict conflicts[] = {
	/* an external "vector" extension */
	{"vector", "vector", NULL,
	"the core server already defines the vector type and the hnsw and ivfflat index access methods"},
	/* an external "http" extension */
	{"http", "http", "pg_http",
	"both define http_get(), http_post(), http_put() and http_delete() in the public schema"},
	/* an external "columnar" extension */
	{"columnar", "columnar", "pg_columnar",
	"both define the \"columnar\" table access method"},
	/* an external "citus_columnar" extension */
	{"citus_columnar", "citus_columnar", "pg_columnar",
	"both define the \"columnar\" table access method"},
	/* recent versions of "citus" create citus_columnar along with it */
	{"citus", "citus", "pg_columnar",
	"it installs citus_columnar, which defines the \"columnar\" table access method"},
};

const ExtensionConflict *
find_extension_conflict(const char *extname)
{
	for (int i = 0; i < lengthof(conflicts); i++)
		if (strcmp(conflicts[i].extname, extname) == 0)
			return &conflicts[i];
	return NULL;
}

const ExtensionConflict *
find_library_conflict(const char *libname)
{
	for (int i = 0; i < lengthof(conflicts); i++)
		/* case-insensitive: macOS and Windows file names are */
		if (conflicts[i].libname && pg_strcasecmp(conflicts[i].libname, libname) == 0)
			return &conflicts[i];
	return NULL;
}

const ExtensionConflict *
next_conflict_for_builtin(const char *builtin, const ExtensionConflict *prev)
{
	int			i = prev ? (int) (prev - conflicts) + 1 : 0;

	for (; i < lengthof(conflicts); i++)
		if (conflicts[i].builtin && strcmp(conflicts[i].builtin, builtin) == 0)
			return &conflicts[i];
	return NULL;
}
