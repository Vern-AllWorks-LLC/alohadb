/*-------------------------------------------------------------------------
 *
 * pg_pipeline.h
 *	  Task pipelines (dependency graphs) run by a background worker.
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_pipeline/pg_pipeline.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef ALOHADB_PIPELINE_H
#define ALOHADB_PIPELINE_H

#include "postgres.h"
#include "fmgr.h"

extern int	pipeline_check_interval;
extern int	pipeline_max_parallel;
extern char *pipeline_database;

pg_noreturn void pg_pipeline_worker_main(Datum main_arg);
extern PGDLLEXPORT void pg_pipeline_task_main(Datum main_arg);

#endif							/* ALOHADB_PIPELINE_H */
