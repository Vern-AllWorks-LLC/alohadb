/*-------------------------------------------------------------------------
 *
 * restapi_realtime_replay.c
 *	  Stored broadcasts of the Realtime endpoint of pg_restapi:
 *	    - broadcast replay: a private channel joining with
 *	      config.broadcast.replay = {since: <ms epoch>, limit: <n>} receives
 *	      the broadcasts stored in realtime.messages for its topic since
 *	      that time (the newest "limit" ones, at most RT_REPLAY_MAX, oldest
 *	      first) right after the join reply, each with meta {replayed: true,
 *	      id}.  The query runs as the joining user (its role and JWT claims,
 *	      realtime.topic() = the channel's topic), so the SELECT policies of
 *	      realtime.messages decide row by row what is replayed;
 *	    - client broadcasts sent with "persist" (vsn 2.0.0 metadata) on a
 *	      private channel the user may write to are stored as well, with an
 *	      optional expiry (persist.ttl);
 *	    - retention: about once a minute the worker deletes rows older
 *	      than pg_restapi.realtime_message_retention (default 3 days) and
 *	      rows past their expires_at, in bounded batches.
 *	  realtime.send() stores its messages itself (restapi_realtime_send.c).
 *
 *	  Clean-room implementation written from public protocol documentation
 *	  (Broadcast replay) and the requests the JavaScript client sends.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_realtime_replay.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"

#include "pg_restapi.h"
#include "restapi_realtime.h"

#define RT_CLEANUP_INTERVAL_S	60
#define RT_CLEANUP_BATCH		10000

/* ----------------------------------------------------------------
 * Replay
 * ---------------------------------------------------------------- */

static void
replay_probe(void *arg)
{
	RtChannel  *ch = arg;
	Oid			types[3] = {TEXTOID, FLOAT8OID, INT4OID};
	Datum		vals[3];
	size_t		budget;
	size_t		used = 0;
	List	   *msgs = NIL;

	vals[0] = CStringGetTextDatum(ch->subtopic);
	SPI_execute_with_args("SELECT pg_catalog.set_config('realtime.topic', $1, true)",
						  1, types, vals, NULL, false, 1);
	rt_set_identity(ch->role, ch->claims);

	vals[1] = Float8GetDatum(ch->replay_since_ms);
	vals[2] = Int32GetDatum(ch->replay_limit);
	/* newest first; RLS (SELECT policies) applies as the user */
	if (SPI_execute_with_args("SELECT id::text, event, payload::text FROM realtime.messages "
							  "WHERE topic = $1 AND extension = 'broadcast' AND private "
							  "  AND inserted_at >= pg_catalog.to_timestamp($2 / 1000.0) "
							  "  AND (expires_at IS NULL OR expires_at > pg_catalog.now()) "
							  "ORDER BY inserted_at DESC, id DESC LIMIT $3",
							  3, types, vals, NULL, true, 0) != SPI_OK_SELECT)
		elog(ERROR, "replay query failed");

	/* what fits in half the connection's write buffer */
	budget = (size_t) rt_max_buffer_kb * 512;
	for (uint64 i = 0; i < SPI_processed; i++)
	{
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	td = SPI_tuptable->tupdesc;
		char	   *id = SPI_getvalue(tup, td, 1);
		char	   *event = SPI_getvalue(tup, td, 2);
		char	   *payload = SPI_getvalue(tup, td, 3);
		StringInfoData m;
		MemoryContext old;

		initStringInfo(&m);
		appendStringInfoString(&m, "{\"type\":\"broadcast\",\"event\":");
		escape_json(&m, event ? event : "");
		appendStringInfo(&m, ",\"payload\":%s,\"meta\":{\"replayed\":true,\"id\":",
						 payload ? payload : "null");
		escape_json(&m, id);
		appendStringInfoString(&m, "}}");
		if (used + m.len > budget)
			break;
		used += m.len;
		/* oldest first */
		old = MemoryContextSwitchTo(ch->cxt);
		msgs = lcons(pstrdup(m.data), msgs);
		MemoryContextSwitchTo(old);
		pfree(m.data);
	}
	ch->replay_msgs = msgs;
}

void
rt_replay_fetch(RtChannel *ch)
{
	char	   *err = NULL;

	ch->replay_msgs = NIL;
	if (!rt_subxact_probe(replay_probe, ch, &err))
	{
		elog(WARNING, "pg_restapi: realtime: broadcast replay for \"%s\" failed: %s",
			 ch->subtopic, err ? err : "error");
		ch->replay_msgs = NIL;	/* memory stays in ch->cxt */
	}
}

/* ----------------------------------------------------------------
 * Client broadcasts with "persist"
 * ---------------------------------------------------------------- */

typedef struct StoreCtx
{
	RtChannel  *ch;
	const char *event;
	const char *payload;
	int64		ttl_s;
	char	   *id;
} StoreCtx;

static void
store_xact(void *arg)
{
	StoreCtx   *s = arg;
	Oid			types[5] = {TEXTOID, TEXTOID, TEXTOID, TEXTOID, INT8OID};
	Datum		vals[5];

	vals[0] = CStringGetTextDatum(s->id);
	vals[1] = CStringGetTextDatum(s->ch->subtopic);
	vals[2] = CStringGetTextDatum(s->event);
	vals[3] = CStringGetTextDatum(s->payload);
	vals[4] = Int64GetDatum(s->ttl_s);

	/*
	 * As the sender (its role, claims and realtime.topic()), so that the
	 * INSERT policies of realtime.messages check the row actually stored:
	 * the join only probed a placeholder row, and a policy may look at
	 * event or payload.
	 */
	SPI_execute_with_args("SELECT pg_catalog.set_config('realtime.topic', $1, true)",
						  1, &types[1], &vals[1], NULL, false, 1);
	rt_set_identity(s->ch->role, s->ch->claims);
	if (SPI_execute_with_args("INSERT INTO realtime.messages "
							  "(id, topic, extension, event, payload, private, expires_at) "
							  "VALUES ($1::uuid, $2, 'broadcast', $3, $4::jsonb, true, "
							  "        CASE WHEN $5 > 0 THEN pg_catalog.now() + $5 * interval '1 second' END)",
							  5, types, vals, NULL, false, 0) != SPI_OK_INSERT)
		elog(ERROR, "could not store the message");
}

char *
rt_store_client_message(RtChannel *ch, const char *event, const char *payload,
						int64 ttl_s, char *id)
{
	StoreCtx	s;

	rt_make_uuid(id);
	s.ch = ch;
	s.event = event;
	s.payload = payload;
	s.ttl_s = ttl_s;
	s.id = id;
	if (!rt_run_in_xact(store_xact, &s, "pg_restapi: realtime store message"))
		return "could not store the message";
	return NULL;
}

/* ----------------------------------------------------------------
 * Retention
 * ---------------------------------------------------------------- */

typedef struct CleanupCtx
{
	uint64		deleted;
} CleanupCtx;

static void
cleanup_xact(void *arg)
{
	CleanupCtx *c = arg;
	Oid			types[1] = {INT8OID};
	Datum		vals[1] = {Int64GetDatum((int64) rt_message_retention_s)};

	if (SPI_execute("SELECT pg_catalog.to_regclass('realtime.messages') IS NOT NULL",
					true, 1) != SPI_OK_SELECT || SPI_processed != 1 ||
		strcmp(SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1), "t") != 0)
		return;
	/* the worker serves everyone meanwhile: keep it short */
	SPI_execute("SET LOCAL statement_timeout = '5s'", false, 0);
	SPI_execute("SET LOCAL lock_timeout = '1s'", false, 0);
	if (rt_message_retention_s > 0)
	{
		if (SPI_execute_with_args("DELETE FROM realtime.messages WHERE id IN "
								  "(SELECT id FROM realtime.messages "
								  " WHERE inserted_at < pg_catalog.now() - $1 * interval '1 second' "
								  " LIMIT " CppAsString2(RT_CLEANUP_BATCH) ")",
								  1, types, vals, NULL, false, 0) != SPI_OK_DELETE)
			elog(ERROR, "cleanup failed");
		c->deleted += SPI_processed;
	}
	if (SPI_execute("DELETE FROM realtime.messages WHERE id IN "
					"(SELECT id FROM realtime.messages "
					" WHERE expires_at IS NOT NULL AND expires_at < pg_catalog.now() "
					" LIMIT " CppAsString2(RT_CLEANUP_BATCH) ")",
					false, 0) != SPI_OK_DELETE)
		elog(ERROR, "cleanup failed");
	c->deleted += SPI_processed;
}

void
rt_messages_housekeeping(TimestampTz now)
{
	static TimestampTz next = 0;
	static int	last_retention = -1;
	CleanupCtx	c = {0};

	/* run at once when the setting changed (reload) */
	if (now < next && rt_message_retention_s == last_retention)
		return;
	last_retention = rt_message_retention_s;
	if (!rt_run_in_xact(cleanup_xact, &c, "pg_restapi: realtime message cleanup"))
		c.deleted = 0;
	if (c.deleted > 0)
		elog(DEBUG1, "pg_restapi: realtime: deleted " UINT64_FORMAT " stored messages", c.deleted);
	/* a full batch: more is due, continue next second */
	next = now + (c.deleted >= RT_CLEANUP_BATCH ? 1 : RT_CLEANUP_INTERVAL_S) * USECS_PER_SEC;
}
