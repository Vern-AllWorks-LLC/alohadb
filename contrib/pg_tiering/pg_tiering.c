/*-------------------------------------------------------------------------
 *
 * pg_tiering.c
 *	  Main entry point for the pg_tiering extension.
 *
 *	  Implements automatic storage tiering for partitioned tables.
 *	  A background worker periodically scans the pg_tiering_rules
 *	  table and moves partitions whose upper boundary is older than
 *	  the configured age_threshold to the specified target_tablespace
 *	  via ALTER TABLE <partition> SET TABLESPACE <target>.
 *
 *	  Time-based only -- NO access-frequency heat maps, no compression.
 *
 * Copyright (c) 2025, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_tiering/pg_tiering.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

/* Background worker essentials */
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/latch.h"

/* SPI and transaction management */
#include "access/xact.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "pgstat.h"
#include "tcop/utility.h"
#include "utils/builtins.h"
#include "utils/resowner.h"
#include "utils/memutils.h"
#include "catalog/pg_type.h"
#include "utils/guc.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"

#include "pg_tiering.h"
#include "utils/tuplestore.h"
#include "utils/wait_event.h"

PG_MODULE_MAGIC_EXT(
					.name = "pg_tiering",
					.version = "1.1"
);

/* SQL-callable function declarations */
PG_FUNCTION_INFO_V1(pg_tiering_status);
PG_FUNCTION_INFO_V1(pg_tiering_check_now);

/* ----------------------------------------------------------------
 * GUC variables
 * ---------------------------------------------------------------- */

/* Check interval in seconds; default 3600 (1 hour); 0 = no periodic checks */
static int	tiering_check_interval = TIERING_DEFAULT_INTERVAL_S;

/* Database to connect to */
static char *tiering_database = NULL;

/* Custom wait event for WaitLatch */
static uint32 tiering_wait_event = 0;

/*
 * One rule, copied out of SPI memory.  parent_table is the regclass text
 * (schema-qualified and quoted where needed).
 */
typedef struct TieringRule
{
	int			id;
	char	   *parent_table;
	char	   *age_threshold;
	char	   *target_tablespace;
} TieringRule;

/* ----------------------------------------------------------------
 * Forward declarations
 * ---------------------------------------------------------------- */

static void tiering_worker_check(void);
static int	tiering_read_rules(TieringRule **rules, MemoryContext cxt);
static int	tiering_process_rule(const TieringRule *rule);
static void tiering_record_status(int rule_id, int moved, const char *error);

/*
 * Is the extension installed in this database?  Needs SPI.
 */
static bool
tiering_rules_table_exists(void)
{
	int			ret;

	ret = SPI_execute("SELECT 1 FROM pg_catalog.pg_class c "
					  "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
					  "WHERE n.nspname = 'public' AND c.relname = 'pg_tiering_rules'",
					  true, 1);
	return ret == SPI_OK_SELECT && SPI_processed > 0;
}

/*
 * Read the enabled rules into memory allocated in cxt (which must outlive
 * the current transaction when the caller commits between rules).  Needs
 * SPI.  Returns the number of rules.
 */
static int
tiering_read_rules(TieringRule **rules, MemoryContext cxt)
{
	int			ret;
	int			n;
	MemoryContext oldcxt;

	*rules = NULL;
	if (!tiering_rules_table_exists())
		return 0;

	ret = SPI_execute("SELECT id, parent_table::regclass::text, "
					  "       age_threshold::text, target_tablespace::text "
					  "FROM public.pg_tiering_rules "
					  "WHERE enabled ORDER BY id",
					  true, 0);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "pg_tiering: could not read pg_tiering_rules");

	n = (int) SPI_processed;
	oldcxt = MemoryContextSwitchTo(cxt);
	*rules = palloc0(sizeof(TieringRule) * Max(n, 1));
	for (int i = 0; i < n; i++)
	{
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	desc = SPI_tuptable->tupdesc;
		bool		isnull;
		char	   *v;

		(*rules)[i].id = DatumGetInt32(SPI_getbinval(tup, desc, 1, &isnull));
		v = SPI_getvalue(tup, desc, 2);
		(*rules)[i].parent_table = pstrdup(v ? v : "");
		v = SPI_getvalue(tup, desc, 3);
		(*rules)[i].age_threshold = pstrdup(v ? v : "");
		v = SPI_getvalue(tup, desc, 4);
		(*rules)[i].target_tablespace = pstrdup(v ? v : "");
	}
	MemoryContextSwitchTo(oldcxt);
	return n;
}

/*
 * Move the partitions of one rule whose upper range bound is older than
 * now - age_threshold and that are not on the target tablespace yet.
 * Runs in the caller's transaction (needs SPI); errors propagate.
 * Returns the number of partitions moved.
 */
static int
tiering_process_rule(const TieringRule *rule)
{
	StringInfoData buf;
	int			ret;
	int			nparts;
	char	  **part_names;
	int			moved = 0;

	/*
	 * Child partitions with a range bound "FOR VALUES FROM (...) TO ('x')"
	 * where x, read as a timestamp, is older than the threshold.  The name
	 * is the regclass text, so it is schema-qualified and quoted as needed.
	 */
	initStringInfo(&buf);
	appendStringInfo(&buf,
					 "SELECT c.oid::regclass::text "
					 "FROM pg_catalog.pg_inherits i "
					 "JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid "
					 "LEFT JOIN pg_catalog.pg_tablespace ts ON ts.oid = c.reltablespace "
					 "WHERE i.inhparent = %s::regclass "
					 "  AND c.relispartition "
					 "  AND pg_catalog.pg_get_expr(c.relpartbound, c.oid) LIKE 'FOR VALUES FROM%%' "
					 "  AND (regexp_match(pg_catalog.pg_get_expr(c.relpartbound, c.oid), "
					 "        'TO \\(''([^'']+)''\\)'))[1]::timestamptz "
					 "      <= (current_timestamp - %s::interval) "
					 "  AND coalesce(ts.spcname, 'pg_default') <> %s "
					 "ORDER BY 1",
					 quote_literal_cstr(rule->parent_table),
					 quote_literal_cstr(rule->age_threshold),
					 quote_literal_cstr(rule->target_tablespace));

	ret = SPI_execute(buf.data, true, 0);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "pg_tiering: rule %d: could not list the partitions of %s",
			 rule->id, rule->parent_table);

	nparts = (int) SPI_processed;
	part_names = palloc(sizeof(char *) * Max(nparts, 1));
	for (int j = 0; j < nparts; j++)
	{
		char	   *v = SPI_getvalue(SPI_tuptable->vals[j],
									 SPI_tuptable->tupdesc, 1);

		part_names[j] = pstrdup(v ? v : "");
	}

	for (int j = 0; j < nparts; j++)
	{
		resetStringInfo(&buf);
		appendStringInfo(&buf, "ALTER TABLE %s SET TABLESPACE %s",
						 part_names[j],
						 quote_identifier(rule->target_tablespace));
		pgstat_report_activity(STATE_RUNNING, buf.data);
		ret = SPI_execute(buf.data, false, 0);
		if (ret != SPI_OK_UTILITY)
			elog(ERROR, "pg_tiering: could not move partition %s", part_names[j]);
		moved++;
		elog(LOG, "pg_tiering: moved partition %s to tablespace \"%s\"",
			 part_names[j], rule->target_tablespace);
	}

	pfree(buf.data);
	return moved;
}

/*
 * Record the outcome of a rule in pg_tiering_rules (last_check,
 * partitions_moved, last_error).  Needs SPI and a transaction.
 */
static void
tiering_record_status(int rule_id, int moved, const char *error)
{
	Oid			argtypes[3] = {INT4OID, INT4OID, TEXTOID};
	Datum		values[3];
	char		nulls[3] = {' ', ' ', ' '};

	values[0] = Int32GetDatum(rule_id);
	values[1] = Int32GetDatum(moved);
	if (error)
		values[2] = CStringGetTextDatum(error);
	else
		nulls[2] = 'n';

	if (SPI_execute_with_args("UPDATE public.pg_tiering_rules "
							  "SET last_check = now(), "
							  "    partitions_moved = partitions_moved + $2, "
							  "    last_error = $3 "
							  "WHERE id = $1",
							  3, argtypes, values, nulls, false, 0) != SPI_OK_UPDATE)
		elog(WARNING, "pg_tiering: could not record the status of rule %d", rule_id);
}

/*
 * One check from the background worker: each rule in its own
 * transaction.  An error in a rule is logged and recorded in last_error;
 * it does not stop the worker or the other rules.
 */
static void
tiering_worker_check(void)
{
	MemoryContext cxt;
	TieringRule *rules;
	int			nrules;

	cxt = AllocSetContextCreate(TopMemoryContext, "pg_tiering check",
								ALLOCSET_DEFAULT_SIZES);

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	pgstat_report_activity(STATE_RUNNING, "pg_tiering: reading rules");
	nrules = tiering_read_rules(&rules, cxt);
	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();

	for (int i = 0; i < nrules; i++)
	{
		int			moved = 0;
		char	   *error = NULL;

		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		PG_TRY();
		{
			SPI_connect();
			PushActiveSnapshot(GetTransactionSnapshot());
			moved = tiering_process_rule(&rules[i]);
			tiering_record_status(rules[i].id, moved, NULL);
			PopActiveSnapshot();
			SPI_finish();
			CommitTransactionCommand();
		}
		PG_CATCH();
		{
			ErrorData  *edata;

			MemoryContextSwitchTo(cxt);
			edata = CopyErrorData();
			FlushErrorState();
			AbortCurrentTransaction();
			error = edata->message ? pstrdup(edata->message) : pstrdup("unknown error");
			ereport(WARNING,
					(errmsg("pg_tiering: rule %d (%s) failed: %s",
							rules[i].id, rules[i].parent_table, error)));
			FreeErrorData(edata);
		}
		PG_END_TRY();

		if (error)
		{
			/* record the error in a fresh transaction */
			SetCurrentStatementStartTimestamp();
			StartTransactionCommand();
			SPI_connect();
			PushActiveSnapshot(GetTransactionSnapshot());
			tiering_record_status(rules[i].id, 0, error);
			PopActiveSnapshot();
			SPI_finish();
			CommitTransactionCommand();
		}
		else if (moved > 0)
			elog(LOG, "pg_tiering: rule %d (%s) moved %d partition(s) to tablespace \"%s\"",
				 rules[i].id, rules[i].parent_table, moved,
				 rules[i].target_tablespace);
	}

	pgstat_report_activity(STATE_IDLE, NULL);
	MemoryContextDelete(cxt);
}

/* ----------------------------------------------------------------
 * Background worker entry point
 * ---------------------------------------------------------------- */
void
pg_tiering_worker_main(Datum main_arg)
{
	/* Establish signal handlers before unblocking signals. */
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);

	/* We're now ready to receive signals */
	BackgroundWorkerUnblockSignals();

	/* Connect to the configured database */
	BackgroundWorkerInitializeConnection(tiering_database, NULL, 0);

	elog(LOG, "pg_tiering: background worker started, "
		 "check interval = %d s, database = \"%s\"",
		 tiering_check_interval,
		 tiering_database ? tiering_database : "postgres");

	/*
	 * Main loop: periodically check tiering rules until SIGTERM is
	 * received and processed by ProcessInterrupts (via die/CHECK_FOR_INTERRUPTS).
	 */
	for (;;)
	{
		/* Allocate or fetch the custom wait event on first use. */
		if (tiering_wait_event == 0)
			tiering_wait_event = WaitEventExtensionNew("AlohadbTieringMain");

		/*
		 * Sleep for the configured interval, waking on latch set
		 * (SIGHUP, SIGTERM) or postmaster death.
		 */
		(void) WaitLatch(MyLatch,
						 WL_LATCH_SET | WL_EXIT_ON_PM_DEATH |
						 (tiering_check_interval > 0 ? WL_TIMEOUT : 0),
						 tiering_check_interval * 1000L,
						 tiering_wait_event);
		ResetLatch(MyLatch);

		CHECK_FOR_INTERRUPTS();

		/* Reload configuration on SIGHUP. */
		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
			elog(LOG, "pg_tiering: configuration reloaded, "
				 "check interval = %d s", tiering_check_interval);
		}

		/* 0 disables periodic checks (pg_tiering_check_now() still works) */
		if (tiering_check_interval > 0)
			tiering_worker_check();

		pgstat_report_stat(true);
	}

	/* Not reachable */
}

/* ----------------------------------------------------------------
 * _PG_init
 *
 * Module load callback.  Registers GUC variables and, if loaded
 * via shared_preload_libraries, registers the background worker.
 * ---------------------------------------------------------------- */
void
_PG_init(void)
{
	BackgroundWorker worker;

	/*
	 * Define GUC: pg_tiering.check_interval
	 *
	 * This GUC can be changed via SIGHUP, so we define it even when
	 * the module is loaded outside of shared_preload_libraries (e.g.
	 * for the SQL-callable check_now function).
	 */
	DefineCustomIntVariable("pg_tiering.check_interval",
							"Interval between tiering rule checks (in seconds).",
							"Set to 0 to disable periodic checks; "
							"the worker will sleep indefinitely until signaled.",
							&tiering_check_interval,
							TIERING_DEFAULT_INTERVAL_S,
							0,
							INT_MAX / 1000,
							PGC_SIGHUP,
							GUC_UNIT_S,
							NULL,
							NULL,
							NULL);

	DefineCustomStringVariable("pg_tiering.database",
							   "Database the tiering background worker connects to.",
							   NULL,
							   &tiering_database,
							   "postgres",
							   process_shared_preload_libraries_in_progress ? PGC_POSTMASTER : PGC_SIGHUP,
							   0,
							   NULL, NULL, NULL);

	if (!process_shared_preload_libraries_in_progress)
		return;

	MarkGUCPrefixReserved("pg_tiering");

	/* Register the background worker. */
	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS |
		BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
	worker.bgw_restart_time = BGW_DEFAULT_RESTART_INTERVAL;
	snprintf(worker.bgw_library_name, MAXPGPATH, "pg_tiering");
	snprintf(worker.bgw_function_name, BGW_MAXLEN,
			 "pg_tiering_worker_main");
	snprintf(worker.bgw_name, BGW_MAXLEN, "pg_tiering worker");
	snprintf(worker.bgw_type, BGW_MAXLEN, "pg_tiering");
	worker.bgw_main_arg = (Datum) 0;
	worker.bgw_notify_pid = 0;

	if (!IsBinaryUpgrade)	/* no background work during pg_upgrade */
		RegisterBackgroundWorker(&worker);
}

/* ----------------------------------------------------------------
 * pg_tiering_check_now
 *
 * Evaluate all enabled rules now, in the caller's transaction and with
 * the caller's privileges.  Each rule runs in a subtransaction: a failing
 * rule is reported as a WARNING and recorded in last_error, and the other
 * rules still run.  Returns the number of partitions moved.
 * ---------------------------------------------------------------- */
Datum
pg_tiering_check_now(PG_FUNCTION_ARGS)
{
	MemoryContext oldcxt = CurrentMemoryContext;
	ResourceOwner oldowner = CurrentResourceOwner;
	TieringRule *rules;
	int			nrules;
	int			total = 0;

	SPI_connect();
	nrules = tiering_read_rules(&rules, oldcxt);

	for (int i = 0; i < nrules; i++)
	{
		int			moved = 0;

		BeginInternalSubTransaction(NULL);
		MemoryContextSwitchTo(oldcxt);
		PG_TRY();
		{
			moved = tiering_process_rule(&rules[i]);
			tiering_record_status(rules[i].id, moved, NULL);
			ReleaseCurrentSubTransaction();
			MemoryContextSwitchTo(oldcxt);
			CurrentResourceOwner = oldowner;
			total += moved;
		}
		PG_CATCH();
		{
			ErrorData  *edata;

			MemoryContextSwitchTo(oldcxt);
			edata = CopyErrorData();
			FlushErrorState();
			RollbackAndReleaseCurrentSubTransaction();
			MemoryContextSwitchTo(oldcxt);
			CurrentResourceOwner = oldowner;

			ereport(WARNING,
					(errmsg("pg_tiering: rule %d (%s) failed: %s",
							rules[i].id, rules[i].parent_table,
							edata->message ? edata->message : "unknown error")));
			tiering_record_status(rules[i].id, 0,
								  edata->message ? edata->message : "unknown error");
			FreeErrorData(edata);
		}
		PG_END_TRY();
	}

	SPI_finish();
	PG_RETURN_INT32(total);
}

/*
 * pg_tiering_status (1.0 C entry point).  Since 1.1 the SQL function
 * pg_tiering_status() reads the status columns of pg_tiering_rules; this
 * symbol only remains for databases that have not run
 * ALTER EXTENSION pg_tiering UPDATE yet.
 */
Datum
pg_tiering_status(PG_FUNCTION_ARGS)
{
	ereport(ERROR,
			(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
			 errmsg("pg_tiering_status() needs the 1.1 extension objects"),
			 errhint("Run ALTER EXTENSION pg_tiering UPDATE.")));
	PG_RETURN_NULL();
}
