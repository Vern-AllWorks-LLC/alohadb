/*-------------------------------------------------------------------------
 *
 * pg_pipeline.c
 *	  Background worker that runs pipeline tasks.
 *
 *	  The scheduler worker (one per server, in pg_pipeline.database) claims
 *	  ready tasks with pipeline_claim_tasks() and starts one short-lived
 *	  background worker per task.  That worker connects as the role that
 *	  owns the pipeline, runs the task with the task's timeout, and leaves
 *	  the outcome in shared memory; the scheduler records it with
 *	  pipeline_task_finished(), which retries, skips dependents or
 *	  completes the run.  The bookkeeping is in SQL (pg_pipeline--1.1).
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_pipeline/pg_pipeline.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xact.h"
#include "catalog/pg_type_d.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/dsm.h"
#include "storage/latch.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timeout.h"
#include "utils/wait_event.h"

#include "pg_pipeline.h"

PG_MODULE_MAGIC_EXT(
					.name = "pg_pipeline",
					.version = "1.1"
);

int			pipeline_check_interval = 1;
int			pipeline_max_parallel = 4;
char	   *pipeline_database = NULL;

static uint32 pipeline_wait_event = 0;

/* Shared between the scheduler and one task worker */
typedef struct TaskShared
{
	char		database[NAMEDATALEN];
	char		username[NAMEDATALEN];
	int			timeout_ms;		/* 0 = none */
	bool		finished;		/* the task worker got to the end */
	bool		succeeded;
	char		message[1024];
	char		command[FLEXIBLE_ARRAY_MEMBER];
} TaskShared;

/* A task the scheduler started and has not yet recorded */
typedef struct RunningTask
{
	int64		task_run_id;
	dsm_segment *seg;
	TaskShared *shared;
	BackgroundWorkerHandle *handle;
	bool		terminated;		/* cancelled by the scheduler */
} RunningTask;

static List *running = NIL;

/* ----------------------------------------------------------------
 * Task worker
 * ---------------------------------------------------------------- */
PGDLLEXPORT void
pg_pipeline_task_main(Datum main_arg)
{
	dsm_segment *seg;
	TaskShared *shared;

	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	seg = dsm_attach(DatumGetUInt32(main_arg));
	if (seg == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pg_pipeline: could not map the task's shared memory")));
	shared = (TaskShared *) dsm_segment_address(seg);

	/* FATAL if the role does not exist or may not log in */
	BackgroundWorkerInitializeConnection(shared->database, shared->username, 0);
	pgstat_report_appname("pg_pipeline task");

	PG_TRY();
	{
		int			ret;

		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
		pgstat_report_activity(STATE_RUNNING, shared->command);

		/*
		 * statement_timeout is only armed for client queries; a background
		 * worker has to start the timer itself.
		 */
		if (shared->timeout_ms > 0)
			enable_timeout_after(STATEMENT_TIMEOUT, shared->timeout_ms);
		ret = SPI_execute(shared->command, false, 0);
		if (shared->timeout_ms > 0)
			disable_timeout(STATEMENT_TIMEOUT, false);

		PopActiveSnapshot();
		SPI_finish();
		CommitTransactionCommand();
		pgstat_report_activity(STATE_IDLE, NULL);

		shared->succeeded = (ret >= 0);
		if (ret < 0)
			snprintf(shared->message, sizeof(shared->message),
					 "SPI_execute returned error %d", ret);
		else
			snprintf(shared->message, sizeof(shared->message),
					 "%" PRIu64 " row(s)", (uint64) SPI_processed);
		shared->finished = true;
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(TopMemoryContext);
		edata = CopyErrorData();
		shared->succeeded = false;
		strlcpy(shared->message,
				edata->message ? edata->message : "unknown error",
				sizeof(shared->message));
		shared->finished = true;
		PG_RE_THROW();
	}
	PG_END_TRY();

	dsm_detach(seg);
}

/* ----------------------------------------------------------------
 * Scheduler
 * ---------------------------------------------------------------- */

static void
begin_tx(const char *activity)
{
	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	pgstat_report_activity(STATE_RUNNING, activity);
}

static void
end_tx(void)
{
	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();
	pgstat_report_activity(STATE_IDLE, NULL);
}

static bool
extension_ready(void)
{
	int			ret;
	char	   *v;

	ret = SPI_execute("SELECT extversion FROM pg_catalog.pg_extension "
					  "WHERE extname = 'pg_pipeline'", true, 1);
	if (ret != SPI_OK_SELECT || SPI_processed != 1)
		return false;
	v = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
	return v != NULL && strcmp(v, "1.0") != 0;
}

/* Record one task's outcome */
static void
record_outcome(int64 task_run_id, bool succeeded, const char *message)
{
	Oid			types[3] = {INT8OID, BOOLOID, TEXTOID};
	Datum		vals[3];

	vals[0] = Int64GetDatum(task_run_id);
	vals[1] = BoolGetDatum(succeeded);
	vals[2] = CStringGetTextDatum(message);
	if (SPI_execute_with_args("SELECT public.pipeline_task_finished($1, $2, $3)",
							  3, types, vals, NULL, false, 0) != SPI_OK_SELECT)
		elog(ERROR, "pg_pipeline: could not record a task outcome");
}

/* Record tasks whose workers have exited */
static void
reap_tasks(void)
{
	ListCell   *lc;
	bool		any = false;

	foreach(lc, running)
	{
		RunningTask *rt = lfirst(lc);
		pid_t		pid;

		if (GetBackgroundWorkerPid(rt->handle, &pid) == BGWH_STOPPED)
			any = true;
	}
	if (!any)
		return;

	begin_tx("pg_pipeline: recording task outcomes");
	foreach(lc, running)
	{
		RunningTask *rt = lfirst(lc);
		pid_t		pid;
		const char *msg;
		bool		ok;

		if (GetBackgroundWorkerPid(rt->handle, &pid) != BGWH_STOPPED)
			continue;

		if (rt->shared->finished)
		{
			ok = rt->shared->succeeded;
			msg = rt->shared->message;
		}
		else
		{
			ok = false;
			msg = rt->terminated ? "cancelled"
				: psprintf("the task's worker exited before finishing "
						   "(does role \"%s\" exist and have LOGIN?)",
						   rt->shared->username);
		}
		record_outcome(rt->task_run_id, ok, msg);

		dsm_detach(rt->seg);
		pfree(rt->handle);
		running = foreach_delete_current(running, lc);
		pfree(rt);
	}
	end_tx();
}

/* Terminate the tasks of cancelled runs */
static void
cancel_tasks(void)
{
	int			ret;

	if (running == NIL)
		return;
	begin_tx("pg_pipeline: checking for cancelled runs");
	ret = SPI_execute("SELECT tr.task_run_id FROM public.pg_pipeline_task_runs tr "
					  "JOIN public.pg_pipeline_runs r USING (run_id) "
					  "WHERE r.status = 'cancelled' AND tr.status = 'running'",
					  true, 0);
	if (ret == SPI_OK_SELECT)
	{
		for (uint64 i = 0; i < SPI_processed; i++)
		{
			bool		isnull;
			int64		id = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[i],
														 SPI_tuptable->tupdesc, 1, &isnull));
			ListCell   *lc;

			foreach(lc, running)
			{
				RunningTask *rt = lfirst(lc);

				if (rt->task_run_id == id && !rt->terminated)
				{
					TerminateBackgroundWorker(rt->handle);
					rt->terminated = true;
				}
			}
		}
	}
	end_tx();
}

/* Start one task worker; returns NULL if no worker slot is free */
static RunningTask *
start_task(int64 task_run_id, const char *run_as, const char *command,
		   int timeout_s)
{
	BackgroundWorker worker;
	BackgroundWorkerHandle *handle;
	dsm_segment *seg;
	TaskShared *shared;
	RunningTask *rt;
	MemoryContext old;

	old = MemoryContextSwitchTo(TopMemoryContext);
	seg = dsm_create(add_size(offsetof(TaskShared, command), strlen(command) + 1), 0);
	dsm_pin_mapping(seg);
	shared = (TaskShared *) dsm_segment_address(seg);
	memset(shared, 0, offsetof(TaskShared, command));
	strlcpy(shared->database, pipeline_database, NAMEDATALEN);
	strlcpy(shared->username, run_as, NAMEDATALEN);
	shared->timeout_ms = timeout_s > 0 ? timeout_s * 1000 : 0;
	strcpy(shared->command, command);

	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
	worker.bgw_restart_time = BGW_NEVER_RESTART;
	snprintf(worker.bgw_library_name, MAXPGPATH, "pg_pipeline");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "pg_pipeline_task_main");
	snprintf(worker.bgw_name, BGW_MAXLEN, "pg_pipeline task " INT64_FORMAT, task_run_id);
	snprintf(worker.bgw_type, BGW_MAXLEN, "pg_pipeline task");
	worker.bgw_main_arg = UInt32GetDatum(dsm_segment_handle(seg));
	worker.bgw_notify_pid = MyProcPid;

	if (!RegisterDynamicBackgroundWorker(&worker, &handle))
	{
		dsm_detach(seg);
		MemoryContextSwitchTo(old);
		return NULL;
	}

	rt = palloc0(sizeof(RunningTask));
	rt->task_run_id = task_run_id;
	rt->seg = seg;
	rt->shared = shared;
	rt->handle = handle;
	running = lappend(running, rt);
	MemoryContextSwitchTo(old);
	return rt;
}

/* Claim ready tasks up to the parallel limit and start them */
static void
launch_tasks(void)
{
	int			free_slots = pipeline_max_parallel - list_length(running);
	Oid			types[1] = {INT4OID};
	Datum		vals[1];
	int			ret;

	if (free_slots <= 0)
		return;

	begin_tx("pg_pipeline: claiming tasks");
	if (!extension_ready())
	{
		end_tx();
		return;
	}
	vals[0] = Int32GetDatum(free_slots);
	ret = SPI_execute_with_args("SELECT task_run_id, run_as, command, timeout_s "
								"FROM public.pipeline_claim_tasks($1)",
								1, types, vals, NULL, false, 0);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "pg_pipeline: could not claim tasks");

	if (SPI_processed > 0)
	{
		SPITupleTable *tt = SPI_tuptable;
		uint64		n = SPI_processed;

		for (uint64 i = 0; i < n; i++)
		{
			bool		isnull;
			int64		id = DatumGetInt64(SPI_getbinval(tt->vals[i], tt->tupdesc, 1, &isnull));
			char	   *run_as = SPI_getvalue(tt->vals[i], tt->tupdesc, 2);
			char	   *command = SPI_getvalue(tt->vals[i], tt->tupdesc, 3);
			Datum		t = SPI_getbinval(tt->vals[i], tt->tupdesc, 4, &isnull);
			int			timeout_s = isnull ? 0 : DatumGetInt32(t);
			RunningTask *rt;

			rt = start_task(id, run_as, command ? command : "", timeout_s);
			if (rt == NULL)
			{
				/*
				 * No free background worker slot: put the task back without
				 * using up an attempt, and try again shortly.
				 */
				Oid			btypes[1] = {INT8OID};
				Datum		bvals[1];

				bvals[0] = Int64GetDatum(id);
				SPI_execute_with_args("UPDATE public.pg_pipeline_task_runs "
									  "SET status = 'ready', attempt = attempt - 1, "
									  "    started_at = NULL, "
									  "    next_attempt_at = now() + interval '5 seconds', "
									  "    error_message = 'waiting for a free background worker slot' "
									  "WHERE task_run_id = $1",
									  1, btypes, bvals, NULL, false, 0);
				continue;
			}
			{
				Oid			ptypes[2] = {INT8OID, INT4OID};
				Datum		pvals[2];
				pid_t		pid = 0;

				(void) GetBackgroundWorkerPid(rt->handle, &pid);
				pvals[0] = Int64GetDatum(id);
				pvals[1] = Int32GetDatum((int32) pid);
				SPI_execute_with_args("UPDATE public.pg_pipeline_task_runs "
									  "SET worker_pid = nullif($2, 0) "
									  "WHERE task_run_id = $1",
									  2, ptypes, pvals, NULL, false, 0);
			}
		}
	}
	end_tx();
}

static void
recover_tasks(void)
{
	int			ret;

	begin_tx("pg_pipeline: recovering interrupted tasks");
	if (extension_ready())
	{
		ret = SPI_execute("SELECT public.pipeline_recover()", false, 1);
		if (ret == SPI_OK_SELECT && SPI_processed == 1)
		{
			char	   *n = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);

			if (n && strcmp(n, "0") != 0)
				ereport(LOG,
						(errmsg("pg_pipeline: %s task(s) interrupted by a restart were marked failed or queued for retry", n)));
		}
	}
	end_tx();
}

PGDLLEXPORT void
pg_pipeline_worker_main(Datum main_arg)
{
	bool		recovered = false;

	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	BackgroundWorkerInitializeConnection(pipeline_database, NULL, 0);

	ereport(LOG,
			(errmsg("pg_pipeline: background worker started, check interval %d s, "
					"at most %d tasks at a time, database \"%s\"",
					pipeline_check_interval, pipeline_max_parallel, pipeline_database)));

	for (;;)
	{
		CHECK_FOR_INTERRUPTS();
		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}

		PG_TRY();
		{
			if (!recovered)
			{
				recover_tasks();
				recovered = true;
			}
			reap_tasks();
			cancel_tasks();
			launch_tasks();
		}
		PG_CATCH();
		{
			EmitErrorReport();
			FlushErrorState();
			if (IsTransactionState())
				AbortCurrentTransaction();
			pgstat_report_activity(STATE_IDLE, NULL);
		}
		PG_END_TRY();
		pgstat_report_stat(true);

		if (pipeline_wait_event == 0)
			pipeline_wait_event = WaitEventExtensionNew("AlohadbPipelineMain");

		/* Task workers exiting set our latch (bgw_notify_pid) */
		(void) WaitLatch(MyLatch,
						 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 (long) pipeline_check_interval * 1000L,
						 pipeline_wait_event);
		ResetLatch(MyLatch);
	}
}

void
_PG_init(void)
{
	BackgroundWorker worker;

	DefineCustomIntVariable("pg_pipeline.check_interval",
							"Interval between checks for ready pipeline tasks.",
							NULL,
							&pipeline_check_interval,
							1, 1, 3600,
							PGC_SIGHUP, GUC_UNIT_S,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pg_pipeline.max_parallel",
							"Maximum number of pipeline tasks running at the same time.",
							"Each running task uses one background worker slot (max_worker_processes).",
							&pipeline_max_parallel,
							4, 1, 64,
							PGC_SIGHUP, 0,
							NULL, NULL, NULL);

	/* The worker connects once, so this can only change at server start */
	DefineCustomStringVariable("pg_pipeline.database",
							   "Database whose pipelines the background worker runs.",
							   NULL,
							   &pipeline_database,
							   "postgres",
							   process_shared_preload_libraries_in_progress
							   ? PGC_POSTMASTER : PGC_SIGHUP,
							   0,
							   NULL, NULL, NULL);

	if (!process_shared_preload_libraries_in_progress)
		return;

	MarkGUCPrefixReserved("pg_pipeline");

	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS |
		BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
	worker.bgw_restart_time = 10;
	snprintf(worker.bgw_library_name, MAXPGPATH, "pg_pipeline");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "pg_pipeline_worker_main");
	snprintf(worker.bgw_name, BGW_MAXLEN, "pg_pipeline scheduler");
	snprintf(worker.bgw_type, BGW_MAXLEN, "pg_pipeline");
	worker.bgw_main_arg = (Datum) 0;
	worker.bgw_notify_pid = 0;

	if (!IsBinaryUpgrade)		/* no background work during pg_upgrade */
		RegisterBackgroundWorker(&worker);
}
