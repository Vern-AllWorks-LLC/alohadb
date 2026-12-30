/*-------------------------------------------------------------------------
 *
 * pg_kafka.c
 *	  Inbound streaming into tables: one background worker reads every
 *	  enabled consumer in pg_kafka_consumers (Kafka-protocol topics and
 *	  Kinesis-API streams) and stores the records in pg_kafka_messages.
 *
 *	  Delivery is at least once: records are committed to the database
 *	  before the consumer position (Kafka offsets, Kinesis sequence
 *	  numbers) moves on, so a crash can repeat records but never lose
 *	  them.
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_kafka/pg_kafka.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xact.h"
#include "catalog/pg_type_d.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "nodes/miscnodes.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/latch.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/jsonb.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

#include "pg_kafka.h"

PG_MODULE_MAGIC_EXT(
					.name = "pg_kafka",
					.version = "1.1"
);

PG_FUNCTION_INFO_V1(kafka_payload_to_jsonb);

int			kafka_poll_interval_ms = 1000;
char	   *kafka_database = NULL;

static uint32 kafka_wait_event = 0;
static MemoryContext consumers_cxt = NULL;
static MemoryContext poll_cxt = NULL;
static List *consumers = NIL;
static bool warned_old_version = false;

/* ----------------------------------------------------------------
 * Payload conversion
 * ---------------------------------------------------------------- */

/*
 * Message body -> jsonb: JSON stays JSON, other UTF-8 text becomes a JSON
 * string.  Returns isnull = true for anything else (binary data, or text
 * the database encoding cannot hold); the caller then keeps the bytes.
 */
Datum
kafka_payload_datum(const char *data, size_t len, bool *isnull)
{
	static FmgrInfo jsonb_in_finfo;
	static bool finfo_ok = false;
	int			enc = GetDatabaseEncoding();
	char	   *str;
	Datum		result;
	ErrorSaveContext escontext = {T_ErrorSaveContext};
	JsonbValue	jv;

	*isnull = true;
	if (len > MaxAllocSize - 1)
		return (Datum) 0;
	if (enc != PG_UTF8 && enc != PG_SQL_ASCII)
		return (Datum) 0;
	if (!pg_verify_mbstr(PG_UTF8, data, (int) len, true))
		return (Datum) 0;

	str = palloc(len + 1);
	memcpy(str, data, len);
	str[len] = '\0';

	if (!finfo_ok)
	{
		fmgr_info_cxt(F_JSONB_IN, &jsonb_in_finfo, TopMemoryContext);
		finfo_ok = true;
	}
	if (InputFunctionCallSafe(&jsonb_in_finfo, str, JSONBOID, -1,
							  (Node *) &escontext, &result))
	{
		*isnull = false;
		return result;
	}

	/* Not JSON: store the text as a JSON string */
	jv.type = jbvString;
	jv.val.string.val = str;
	jv.val.string.len = (int) len;
	*isnull = false;
	return JsonbPGetDatum(JsonbValueToJsonb(&jv));
}

Datum
kafka_payload_to_jsonb(PG_FUNCTION_ARGS)
{
	bytea	   *b = PG_GETARG_BYTEA_PP(0);
	bool		isnull;
	Datum		d;

	d = kafka_payload_datum(VARDATA_ANY(b), VARSIZE_ANY_EXHDR(b), &isnull);
	if (isnull)
		PG_RETURN_NULL();
	PG_RETURN_DATUM(d);
}

/* ----------------------------------------------------------------
 * Errors and statistics
 * ---------------------------------------------------------------- */

/* Record an error for a consumer, in its own transaction */
void
kafka_record_error(KafkaConsumer *c, const char *msg)
{
	Oid			types[2] = {INT8OID, TEXTOID};
	Datum		vals[2];
	bool		own = !IsTransactionState();

	ereport(LOG,
			(errmsg("pg_kafka: consumer \"%s\": %s", c->name, msg)));

	if (own)
	{
		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
	}
	PG_TRY();
	{
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
		vals[0] = Int64GetDatum(c->consumer_id);
		vals[1] = CStringGetTextDatum(msg);
		SPI_execute_with_args(
			"INSERT INTO public.pg_kafka_stats (consumer_id, last_error, worker_pid) "
			"VALUES ($1, $2, pg_backend_pid()) "
			"ON CONFLICT (consumer_id) DO UPDATE "
			"SET last_error = EXCLUDED.last_error, worker_pid = EXCLUDED.worker_pid",
			2, types, vals, NULL, false, 0);
		PopActiveSnapshot();
		SPI_finish();
		if (own)
			CommitTransactionCommand();
	}
	PG_CATCH();
	{
		if (!own)
			PG_RE_THROW();
		EmitErrorReport();
		FlushErrorState();
		AbortCurrentTransaction();
	}
	PG_END_TRY();
}

/* ----------------------------------------------------------------
 * Consumer list
 * ---------------------------------------------------------------- */

static char *
col_text(HeapTuple tup, TupleDesc desc, int col)
{
	char	   *v = SPI_getvalue(tup, desc, col);

	if (v == NULL)
		return NULL;
	return MemoryContextStrdup(consumers_cxt, v);
}

static void
consumer_free(KafkaConsumer *c)
{
	if (strcmp(c->type, "kafka") == 0)
		kafka_consumer_close(c);
	else
		kinesis_consumer_close(c);
	/* strings live in consumers_cxt and are reclaimed with it */
	pfree(c);
}

/*
 * Read the enabled consumers.  A consumer whose settings changed is
 * rebuilt; one that was disabled or dropped is closed.
 */
static void
kafka_load_consumers(void)
{
	bool		have_objectstore;
	int			ret;
	ListCell   *lc;
	const char *version;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	pgstat_report_activity(STATE_RUNNING, "pg_kafka: reading consumers");

	foreach(lc, consumers)
		((KafkaConsumer *) lfirst(lc))->seen = false;

	ret = SPI_execute("SELECT extversion FROM pg_catalog.pg_extension "
					  "WHERE extname = 'pg_kafka'", true, 1);
	version = (ret == SPI_OK_SELECT && SPI_processed == 1)
		? SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1)
		: NULL;
	if (version == NULL || strcmp(version, "1.0") == 0)
	{
		if (version != NULL && !warned_old_version)
		{
			ereport(WARNING,
					(errmsg("pg_kafka: consumers do not run until the extension is updated"),
					 errhint("Run ALTER EXTENSION pg_kafka UPDATE in database \"%s\".",
							 kafka_database)));
			warned_old_version = true;
		}
		goto done;
	}

	ret = SPI_execute("SELECT 1 FROM pg_catalog.pg_class c "
					  "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
					  "WHERE n.nspname = 'public' "
					  "AND c.relname = 'pg_objectstore_credentials'", true, 1);
	have_objectstore = (ret == SPI_OK_SELECT && SPI_processed == 1);

	ret = SPI_execute(psprintf(
		"SELECT c.consumer_id, c.consumer_name, c.consumer_type, "
		"       c.broker_list, c.topic, "
		"       coalesce(c.consumer_group, 'alohadb_' || c.consumer_name), "
		"       c.offset_reset, c.stream_arn, c.aws_region, "
		"       c.shard_iterator_type, c.poll_batch_size, "
		"       c.properties - '{endpoint,access_key_id,secret_access_key,session_token}'::text[], "
		"       nullif(c.properties->>'endpoint', ''), "
		"       coalesce(c.properties->>'access_key_id', cr.config->>'access_key_id'), "
		"       coalesce(c.properties->>'secret_access_key', cr.config->>'secret_access_key'), "
		"       coalesce(c.properties->>'session_token', cr.config->>'session_token'), "
		"       md5(c::text || coalesce(cr.config::text, '')) "
		"FROM public.pg_kafka_consumers c %s "
		"WHERE c.enabled ORDER BY c.consumer_id",
		have_objectstore
		? "LEFT JOIN public.pg_objectstore_credentials cr ON cr.label = c.credential_label"
		: "LEFT JOIN (SELECT NULL::text AS label, NULL::jsonb AS config) cr ON false"),
		true, 0);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "pg_kafka: could not read pg_kafka_consumers");

	for (uint64 i = 0; i < SPI_processed; i++)
	{
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	desc = SPI_tuptable->tupdesc;
		bool		isnull;
		int64		id = DatumGetInt64(SPI_getbinval(tup, desc, 1, &isnull));
		char	   *fp = SPI_getvalue(tup, desc, 17);
		KafkaConsumer *c = NULL;

		foreach(lc, consumers)
		{
			KafkaConsumer *o = lfirst(lc);

			if (o->consumer_id == id)
			{
				c = o;
				break;
			}
		}
		if (c != NULL && strcmp(c->fingerprint, fp) == 0)
		{
			c->seen = true;
			continue;
		}
		if (c != NULL)
		{
			consumers = list_delete_ptr(consumers, c);
			consumer_free(c);
		}

		c = MemoryContextAllocZero(consumers_cxt, sizeof(KafkaConsumer));
		c->consumer_id = id;
		c->name = col_text(tup, desc, 2);
		c->type = col_text(tup, desc, 3);
		c->brokers = col_text(tup, desc, 4);
		c->topic = col_text(tup, desc, 5);
		c->group_id = col_text(tup, desc, 6);
		c->offset_reset = col_text(tup, desc, 7);
		c->stream = col_text(tup, desc, 8);
		c->region = col_text(tup, desc, 9);
		c->iterator_type = col_text(tup, desc, 10);
		c->batch_size = DatumGetInt32(SPI_getbinval(tup, desc, 11, &isnull));
		c->properties = col_text(tup, desc, 12);
		c->endpoint = col_text(tup, desc, 13);
		c->access_key = col_text(tup, desc, 14);
		c->secret_key = col_text(tup, desc, 15);
		c->session_token = col_text(tup, desc, 16);
		c->fingerprint = MemoryContextStrdup(consumers_cxt, fp);
		c->seen = true;
		{
			MemoryContext old = MemoryContextSwitchTo(consumers_cxt);

			consumers = lappend(consumers, c);
			MemoryContextSwitchTo(old);
		}
		ereport(LOG,
				(errmsg("pg_kafka: consumer \"%s\" (%s) enabled", c->name, c->type)));
	}

done:
	foreach(lc, consumers)
	{
		KafkaConsumer *c = lfirst(lc);

		if (!c->seen)
		{
			ereport(LOG,
					(errmsg("pg_kafka: consumer \"%s\" stopped", c->name)));
			consumers = foreach_delete_current(consumers, lc);
			consumer_free(c);
		}
	}

	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();
}

/* Poll one consumer; any error closes its connection so it starts afresh */
static void
kafka_poll_consumer(KafkaConsumer *c)
{
	MemoryContext oldcxt;

	if (c->retry_at != 0 && GetCurrentTimestamp() < c->retry_at)
		return;
	oldcxt = MemoryContextSwitchTo(poll_cxt);

	PG_TRY();
	{
		if (strcmp(c->type, "kafka") == 0)
			kafka_consumer_poll(c);
		else
			kinesis_consumer_poll(c);
		c->retry_at = 0;
		c->backoff_ms = 0;
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(poll_cxt);
		edata = CopyErrorData();
		FlushErrorState();
		if (IsTransactionState())
			AbortCurrentTransaction();
		if (strcmp(c->type, "kafka") == 0)
			kafka_consumer_close(c);
		else
			kinesis_consumer_close(c);
		kafka_record_error(c, edata->message);

		/* Back off: 1 s, 2 s, 4 s ... 60 s between attempts */
		c->backoff_ms = c->backoff_ms == 0 ? 1000 : Min(c->backoff_ms * 2, 60000);
		c->retry_at = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), c->backoff_ms);
	}
	PG_END_TRY();
	MemoryContextSwitchTo(oldcxt);
	MemoryContextReset(poll_cxt);
}

/* ----------------------------------------------------------------
 * Background worker
 * ---------------------------------------------------------------- */
PGDLLEXPORT void
pg_kafka_worker_main(Datum main_arg)
{
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	BackgroundWorkerInitializeConnection(kafka_database, NULL, 0);

	consumers_cxt = AllocSetContextCreate(TopMemoryContext,
										  "pg_kafka consumers",
										  ALLOCSET_DEFAULT_SIZES);
	poll_cxt = AllocSetContextCreate(TopMemoryContext,
									 "pg_kafka poll",
									 ALLOCSET_DEFAULT_SIZES);

	ereport(LOG,
			(errmsg("pg_kafka: background worker started, poll interval %d ms, database \"%s\"",
					kafka_poll_interval_ms, kafka_database)));

	for (;;)
	{
		ListCell   *lc;

		if (kafka_wait_event == 0)
			kafka_wait_event = WaitEventExtensionNew("AlohadbKafkaMain");

		CHECK_FOR_INTERRUPTS();
		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}

		PG_TRY();
		{
			kafka_load_consumers();
		}
		PG_CATCH();
		{
			EmitErrorReport();
			FlushErrorState();
			if (IsTransactionState())
				AbortCurrentTransaction();
		}
		PG_END_TRY();

		foreach(lc, consumers)
		{
			CHECK_FOR_INTERRUPTS();
			kafka_poll_consumer((KafkaConsumer *) lfirst(lc));
		}
		pgstat_report_activity(STATE_IDLE, NULL);
		pgstat_report_stat(true);

		(void) WaitLatch(MyLatch,
						 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 (long) kafka_poll_interval_ms,
						 kafka_wait_event);
		ResetLatch(MyLatch);
	}
}

void
_PG_init(void)
{
	BackgroundWorker worker;

	DefineCustomIntVariable("pg_kafka.poll_interval_ms",
							"Interval between consumer polls.",
							NULL,
							&kafka_poll_interval_ms,
							1000, 100, 60000,
							PGC_SIGHUP, GUC_UNIT_MS,
							NULL, NULL, NULL);

	/* The worker connects once, so this can only change at server start */
	DefineCustomStringVariable("pg_kafka.database",
							   "Database whose pg_kafka consumers the background worker runs.",
							   NULL,
							   &kafka_database,
							   "postgres",
							   process_shared_preload_libraries_in_progress
							   ? PGC_POSTMASTER : PGC_SIGHUP,
							   0,
							   NULL, NULL, NULL);

	if (!process_shared_preload_libraries_in_progress)
		return;

	MarkGUCPrefixReserved("pg_kafka");

	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS |
		BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
	worker.bgw_restart_time = 10;
	snprintf(worker.bgw_library_name, MAXPGPATH, "pg_kafka");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "pg_kafka_worker_main");
	snprintf(worker.bgw_name, BGW_MAXLEN, "pg_kafka worker");
	snprintf(worker.bgw_type, BGW_MAXLEN, "pg_kafka");
	worker.bgw_main_arg = (Datum) 0;
	worker.bgw_notify_pid = 0;

	if (!IsBinaryUpgrade)		/* no background work during pg_upgrade */
		RegisterBackgroundWorker(&worker);
}
