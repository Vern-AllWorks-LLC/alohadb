/*-------------------------------------------------------------------------
 *
 * pg_parquetio.c
 *	  Main entry point for the pg_parquetio extension.
 *
 *	  Provides GUC configuration and path validation for the
 *	  Parquet, CSV, and JSON file reader functions, the Parquet /
 *	  Arrow IPC writer functions (write_parquet, write_arrow,
 *	  arrow_ipc_stream; version 1.2), and the typed Parquet reader with
 *	  the parquetio foreign data wrapper (version 1.4, pq_*.c).
 *
 * Copyright (c) 2025, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_parquetio/pg_parquetio.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "fmgr.h"
#include "utils/guc.h"

#include "pg_parquetio.h"
#include "pq_internal.h"

#include <limits.h>
#include <stdlib.h>
#include <string.h>

PG_MODULE_MAGIC_EXT(
					.name = "pg_parquetio",
					.version = "1.4"
);

/* GUC variables */
char *pg_parquetio_allowed_paths = "/tmp";
bool		pq_enable_page_index = true;
bool		pq_enable_pushdown = true;

void
_PG_init(void)
{
	DefineCustomStringVariable("pg_parquetio.allowed_paths",
							   "Comma-separated list of directories that pg_parquetio may read from and write to",
							   NULL,
							   &pg_parquetio_allowed_paths,
							   "/tmp",
							   PGC_SUSET,
							   0,
							   NULL, NULL, NULL);
	DefineCustomBoolVariable("pg_parquetio.enable_pushdown",
							 "Use Parquet statistics and partition values to skip data",
							 NULL,
							 &pq_enable_pushdown,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);
	DefineCustomBoolVariable("pg_parquetio.enable_page_index",
							 "Use Parquet page indexes to skip pages",
							 NULL,
							 &pq_enable_page_index,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);
	pq_io_init_gucs();
	MarkGUCPrefixReserved("pg_parquetio");
}

/*
 * Validate that a file path is within allowed directories.
 * Returns true if path is allowed, false otherwise.
 */
bool
parquet_validate_path(const char *filepath)
{
	char	   *paths_copy;
	char	   *token;
	char	   *saveptr;
	char		resolved[PARQUET_MAX_PATH_LEN];

	if (filepath == NULL || filepath[0] == '\0')
		return false;

	/* Resolve the real path */
#ifdef WIN32
	if (_fullpath(resolved, filepath, PARQUET_MAX_PATH_LEN) == NULL)
#else
	if (realpath(filepath, resolved) == NULL)
#endif
	{
		/* File might not exist yet, use the path as-is for prefix check */
		strlcpy(resolved, filepath, PARQUET_MAX_PATH_LEN);
	}

	if (pg_parquetio_allowed_paths == NULL ||
		pg_parquetio_allowed_paths[0] == '\0')
		return false;

	paths_copy = pstrdup(pg_parquetio_allowed_paths);

	for (token = strtok_r(paths_copy, ",", &saveptr);
		 token != NULL;
		 token = strtok_r(NULL, ",", &saveptr))
	{
		char   *end;

		/* Trim leading whitespace */
		while (*token == ' ')
			token++;

		/* Trim trailing whitespace */
		end = token + strlen(token) - 1;
		while (end > token && *end == ' ')
		{
			*end = '\0';
			end--;
		}

		/* a prefix match must end at a path component boundary */
		if (strncmp(resolved, token, strlen(token)) == 0 &&
			(token[0] == '\0' || token[strlen(token) - 1] == '/' ||
			 resolved[strlen(token)] == '\0' || resolved[strlen(token)] == '/'
#ifdef WIN32
			 || resolved[strlen(token)] == '\\' || token[strlen(token) - 1] == '\\'
#endif
			 ))
		{
			pfree(paths_copy);
			return true;
		}
	}

	pfree(paths_copy);
	return false;
}
