/*-------------------------------------------------------------------------
 *
 * restapi_realtime.c
 *	  Realtime channels over WebSocket for pg_restapi: Phoenix channels
 *	  over WebSocket as the JavaScript realtime client speaks them,
 *	  Broadcast and Presence.  Postgres Changes live in
 *	  restapi_realtime_cdc.c, server-side broadcasts (realtime.send()) in
 *	  restapi_realtime_send.c.
 *
 *	  Clean-room implementation written from public protocol documentation,
 *	  the Phoenix channel message format and the frames the client sends.
 *
 *	  Wire format: with vsn=1.0.0 (the default) each text frame is a JSON
 *	  object {topic, event, payload, ref, join_ref}; with vsn=2.0.0 (what
 *	  current JavaScript clients use) a JSON array [join_ref, ref, topic, event,
 *	  payload], and broadcasts may also come as binary frames (type 0x03,
 *	  "user broadcast push"; relayed to other vsn 2 clients as type 0x04
 *	  when the payload is binary).
 *
 *	  Events handled: heartbeat (topic "phoenix"), phx_join (config:
 *	  broadcast.self/ack/replay/replication_ready, presence.key/enabled,
 *	  postgres_changes, private; access_token), phx_leave, access_token,
 *	  broadcast (binary pushes may carry metadata "persist", stored for
 *	  replay: restapi_realtime_replay.c), presence (track/untrack).  Sent: phx_reply, phx_close, system, broadcast,
 *	  presence_state, presence_diff, postgres_changes.
 *
 *	  Authentication: the channel's access_token (or the connection's
 *	  apikey URL parameter) goes through restapi_authenticate(), the same
 *	  rules as the REST endpoints (JWT with pg_restapi.jwt_secret, ak_ API
 *	  keys, pg_restapi.default_role); the resulting role and JWT claims are
 *	  remembered per channel and used for every authorization decision
 *	  later (postgres_changes RLS checks, private channels).  A token's
 *	  "exp" closes the channel when it passes unless refreshed with an
 *	  access_token message.
 *
 *	  Private channels (config.private = true) are authorised by RLS
 *	  policies on realtime.messages, evaluated for a probe
 *	  row (topic, extension) with realtime.topic() returning the channel's
 *	  topic: SELECT rights let the channel receive broadcasts/presence,
 *	  INSERT rights let it send them.
 *
 *	  Everything is in the memory of the single worker process: topics,
 *	  presence and subscriptions are lost when it restarts and clients
 *	  rejoin (as they do after any disconnect).
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_realtime.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>

#include "access/xact.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "utils/builtins.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/json.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"

#include "pg_restapi.h"
#include "restapi_realtime.h"
#include "restapi_ws_frame.h"

/* ----------------------------------------------------------------
 * GUCs
 * ---------------------------------------------------------------- */
bool		rt_enabled = true;
char	   *rt_publication = NULL;
char	   *rt_slot_prefix = NULL;
int			rt_poll_interval_ms = 100;
int			rt_max_message_kb = 1024;
int			rt_max_buffer_kb = 4096;
int			rt_max_channels = 100;
int			rt_heartbeat_timeout_s = 60;
int			rt_max_changes_per_poll = 1000;
int			rt_max_record_kb = 1024;
int			rt_slot_idle_s = 60;
int			rt_max_events_per_second = 100;
int			rt_message_retention_s = 3 * 86400;
bool		rt_compression = true;

void
restapi_realtime_define_gucs(void)
{
	DefineCustomBoolVariable("pg_restapi.realtime",
							 "Serve the Realtime endpoint (/realtime/v1/websocket).",
							 NULL, &rt_enabled, true, PGC_SIGHUP, 0,
							 NULL, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.realtime_publication",
							   "Publication whose tables send postgres_changes events.",
							   NULL, &rt_publication, "supabase_realtime",
							   PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.realtime_slot",
							   "Name prefix of the temporary logical replication slot used for postgres_changes.",
							   "The worker's process id is appended.",
							   &rt_slot_prefix, "pg_restapi_realtime",
							   PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.realtime_poll_interval",
							"How often the change stream is polled while there are postgres_changes subscribers.",
							NULL, &rt_poll_interval_ms, 100, 10, 10000,
							PGC_SIGHUP, GUC_UNIT_MS, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.realtime_max_message_size",
							"Largest WebSocket message accepted from a realtime client.",
							NULL, &rt_max_message_kb, 1024, 1, 65536,
							PGC_SIGHUP, GUC_UNIT_KB, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.realtime_max_buffer",
							"Unsent data allowed per realtime connection before a slow client is disconnected.",
							NULL, &rt_max_buffer_kb, 4096, 64, 1048576,
							PGC_SIGHUP, GUC_UNIT_KB, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.realtime_max_channels",
							"Channels one realtime connection may join.",
							NULL, &rt_max_channels, 100, 1, 10000,
							PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.realtime_heartbeat_timeout",
							"Close realtime connections that sent nothing (not even a heartbeat) for this long.",
							NULL, &rt_heartbeat_timeout_s, 60, 5, 3600,
							PGC_SIGHUP, GUC_UNIT_S, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.realtime_max_changes_per_poll",
							"Changes read from the replication slot per poll (whole transactions are always read).",
							NULL, &rt_max_changes_per_poll, 1000, 1, 1000000,
							PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.realtime_max_record_size",
							"Larger postgres_changes records are sent without their column values.",
							NULL, &rt_max_record_kb, 1024, 1, 65536,
							PGC_SIGHUP, GUC_UNIT_KB, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.realtime_max_events_per_second",
							"Messages per second one realtime connection may send (bursts up to as many); excess messages are dropped.",
							"0 disables the limit.",
							&rt_max_events_per_second, 100, 0, 1000000,
							PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.realtime_message_retention",
							"How long broadcasts stored in realtime.messages (for replay) are kept.",
							"0 keeps them until deleted otherwise.",
							&rt_message_retention_s, 3 * 86400, 0, INT_MAX,
							PGC_SIGHUP, GUC_UNIT_S, NULL, NULL, NULL);
	DefineCustomBoolVariable("pg_restapi.realtime_compression",
							 "Offer permessage-deflate compression (RFC 7692) to realtime clients.",
							 "Needs a build with zlib.",
							 &rt_compression, true, PGC_SIGHUP, 0,
							 NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.realtime_slot_idle_timeout",
							"Drop the replication slot after this long without postgres_changes subscribers.",
							NULL, &rt_slot_idle_s, 60, 0, 86400,
							PGC_SIGHUP, GUC_UNIT_S, NULL, NULL, NULL);
}

/* ----------------------------------------------------------------
 * State
 * ---------------------------------------------------------------- */

struct RtClient
{
	dlist_node	node;			/* in rt_clients */
	RestApiWs  *ws;
	int			vsn;			/* 1 or 2 */
	char	   *apikey;			/* from the URL, may be "" */
	dlist_head	channels;
	int			nchannels;
	/* rate limit (token bucket, pg_restapi.realtime_max_events_per_second) */
	double		tokens;
	TimestampTz refill_at;
	bool		limited_logged;
};

struct RtTopic
{
	char		key[RT_TOPIC_MAX + 2];	/* 'p' or 'n' + wire topic */
	dlist_head	channels;
};

static bool rt_json_depth_ok(const char *s, size_t len);

#define RT_MAX_PG_CHANGES_PER_CHANNEL	100
static MemoryContext RealtimeContext = NULL;
static MemoryContext rt_msg_cxt = NULL;
static dlist_head rt_clients = DLIST_STATIC_INIT(rt_clients);
static HTAB *rt_topics = NULL;
static uint64 rt_ref_counter = 0;
static TimestampTz rt_last_housekeeping = 0;

static void rt_init(void);
static void rt_channel_remove(RtChannel *ch, bool tell_presence);

long
rt_now_unix(void)
{
	return (long) (GetCurrentTimestamp() / USECS_PER_SEC +
				   (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * SECS_PER_DAY);
}

static void
rt_init(void)
{
	HASHCTL		ctl;

	if (RealtimeContext)
		return;
	RealtimeContext = AllocSetContextCreate(TopMemoryContext, "restapi realtime",
											ALLOCSET_DEFAULT_SIZES);
	rt_msg_cxt = AllocSetContextCreate(RealtimeContext, "restapi realtime message",
									   ALLOCSET_DEFAULT_SIZES);
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = RT_TOPIC_MAX + 2;
	ctl.entrysize = sizeof(RtTopic);
	ctl.hcxt = RealtimeContext;
	rt_topics = hash_create("restapi realtime topics", 256, &ctl,
							HASH_ELEM | HASH_STRINGS | HASH_CONTEXT);
	rt_send_worker_attach();
}

/* ----------------------------------------------------------------
 * Small helpers
 * ---------------------------------------------------------------- */

static char *
rt_new_ref(void)
{
	return psprintf("F%llx", (unsigned long long) ++rt_ref_counter);
}

void
rt_make_uuid(char *out)
{
	uint8		b[16];

	if (!pg_strong_random(b, sizeof(b)))
	{
		uint64		c = ++rt_ref_counter;

		memset(b, 0, sizeof(b));
		memcpy(b, &c, sizeof(c));
	}
	b[6] = (b[6] & 0x0F) | 0x40;
	b[8] = (b[8] & 0x3F) | 0x80;
	snprintf(out, 37, "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
			 b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
			 b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]);
}

static char *
rt_uuid(void)
{
	char	   *out = palloc(37);

	rt_make_uuid(out);
	return out;
}

static void
json_str_or_null(StringInfo buf, const char *s)
{
	if (s)
		escape_json(buf, s);
	else
		appendStringInfoString(buf, "null");
}

/* Serialize one message in the client's format. */
static void
rt_format(StringInfo buf, int vsn, const char *join_ref, const char *ref,
		  const char *topic, const char *event, const char *payload)
{
	if (vsn >= 2)
	{
		appendStringInfoChar(buf, '[');
		json_str_or_null(buf, join_ref);
		appendStringInfoChar(buf, ',');
		json_str_or_null(buf, ref);
		appendStringInfoChar(buf, ',');
		escape_json(buf, topic);
		appendStringInfoChar(buf, ',');
		escape_json(buf, event);
		appendStringInfoChar(buf, ',');
		appendStringInfoString(buf, payload);
		appendStringInfoChar(buf, ']');
	}
	else
	{
		appendStringInfoString(buf, "{\"topic\":");
		escape_json(buf, topic);
		appendStringInfoString(buf, ",\"event\":");
		escape_json(buf, event);
		appendStringInfoString(buf, ",\"payload\":");
		appendStringInfoString(buf, payload);
		appendStringInfoString(buf, ",\"ref\":");
		json_str_or_null(buf, ref);
		appendStringInfoString(buf, ",\"join_ref\":");
		json_str_or_null(buf, join_ref);
		appendStringInfoChar(buf, '}');
	}
}

static void
rt_client_send(RtClient *c, const char *join_ref, const char *ref,
			   const char *topic, const char *event, const char *payload)
{
	StringInfoData buf;

	initStringInfo(&buf);
	rt_format(&buf, c->vsn, join_ref, ref, topic, event, payload);
	(void) restapi_ws_send(c->ws, WS_OP_TEXT, buf.data, buf.len);
	pfree(buf.data);
}

static void
rt_reply(RtClient *c, const char *join_ref, const char *ref, const char *topic,
		 const char *status, const char *response)
{
	char	   *payload;

	if (ref == NULL)
		return;
	payload = psprintf("{\"status\":\"%s\",\"response\":%s}", status,
					   response ? response : "{}");
	rt_client_send(c, join_ref, ref, topic, "phx_reply", payload);
	pfree(payload);
}

static void
rt_reply_error(RtClient *c, const char *join_ref, const char *ref,
			   const char *topic, const char *key, const char *reason)
{
	StringInfoData r;

	initStringInfo(&r);
	appendStringInfo(&r, "{\"%s\":", key);
	escape_json(&r, reason);
	appendStringInfoChar(&r, '}');
	rt_reply(c, join_ref, ref, topic, "error", r.data);
	pfree(r.data);
}

bool
rt_channel_alive(RtChannel *ch)
{
	return restapi_ws_alive(ch->client->ws);
}

/* Server push on a channel (no ref). */
void
rt_channel_push(RtChannel *ch, const char *event, const char *payload)
{
	rt_client_send(ch->client, NULL, NULL, ch->topic, event, payload);
}

void
rt_channel_system(RtChannel *ch, const char *extension, const char *status,
				  const char *message)
{
	StringInfoData p;

	initStringInfo(&p);
	appendStringInfoString(&p, "{\"message\":");
	escape_json(&p, message);
	appendStringInfoString(&p, ",\"status\":");
	escape_json(&p, status);
	appendStringInfoString(&p, ",\"extension\":");
	escape_json(&p, extension);
	appendStringInfoString(&p, ",\"channel\":");
	escape_json(&p, ch->subtopic);
	appendStringInfoChar(&p, '}');
	rt_channel_push(ch, "system", p.data);
	pfree(p.data);
}

/*
 * Send one message to the channels of a topic.  The text is formatted at
 * most once per protocol version.  accept_fn(ch) decides per channel.
 */
typedef bool (*RtAccept) (RtChannel *target, RtChannel *sender);

static void
rt_topic_fanout(RtTopic *t, RtChannel *sender, RtAccept accept_fn,
				const char *event, const char *payload)
{
	StringInfoData v[2];
	bool		have[2] = {false, false};
	dlist_iter	it;

	if (t == NULL)
		return;
	dlist_foreach(it, &t->channels)
	{
		RtChannel  *ch = dlist_container(RtChannel, topic_node, it.cur);
		int			k = ch->client->vsn >= 2 ? 1 : 0;

		if (accept_fn && !accept_fn(ch, sender))
			continue;
		if (!restapi_ws_alive(ch->client->ws))
			continue;
		if (!have[k])
		{
			initStringInfo(&v[k]);
			rt_format(&v[k], k + 1, NULL, NULL, ch->topic, event, payload);
			have[k] = true;
		}
		(void) restapi_ws_send(ch->client->ws, WS_OP_TEXT, v[k].data, v[k].len);
	}
	for (int k = 0; k < 2; k++)
		if (have[k])
			pfree(v[k].data);
}

static RtTopic *
rt_topic_lookup(const char *topic, bool is_private, bool create)
{
	char		key[RT_TOPIC_MAX + 2];
	bool		found;
	RtTopic    *t;

	if (strlen(topic) > RT_TOPIC_MAX)
		return NULL;
	memset(key, 0, sizeof(key));
	key[0] = is_private ? 'p' : 'n';
	strlcpy(key + 1, topic, sizeof(key) - 1);
	t = hash_search(rt_topics, key, create ? HASH_ENTER : HASH_FIND, &found);
	if (t && !found)
		dlist_init(&t->channels);
	return t;
}

static RtChannel *
rt_find_channel(RtClient *c, const char *topic)
{
	dlist_iter	it;

	dlist_foreach(it, &c->channels)
	{
		RtChannel  *ch = dlist_container(RtChannel, client_node, it.cur);

		if (strcmp(ch->topic, topic) == 0)
			return ch;
	}
	return NULL;
}

/* ----------------------------------------------------------------
 * JSON access (incoming messages are parsed as jsonb)
 * ---------------------------------------------------------------- */

static bool
jb_key(JsonbContainer *c, const char *key, JsonbValue *out)
{
	if (c == NULL || !JsonContainerIsObject(c))
		return false;
	return getKeyJsonValueFromContainer(c, key, strlen(key), out) != NULL;
}

static JsonbContainer *
jb_container(JsonbValue *v)
{
	return v->type == jbvBinary ? v->val.binary.data : NULL;
}

/* string value (NULL if absent or not a string) */
static char *
jb_str(JsonbContainer *c, const char *key)
{
	JsonbValue	v;

	if (!jb_key(c, key, &v) || v.type != jbvString)
		return NULL;
	return pnstrdup(v.val.string.val, v.val.string.len);
}

static bool
jb_bool(JsonbContainer *c, const char *key, bool dflt)
{
	JsonbValue	v;

	if (!jb_key(c, key, &v) || v.type != jbvBool)
		return dflt;
	return v.val.boolean;
}

static JsonbContainer *
jb_obj(JsonbContainer *c, const char *key)
{
	JsonbValue	v;

	if (!jb_key(c, key, &v))
		return NULL;
	return jb_container(&v);
}

/* JSON text of any value */
static char *
jb_value_text(JsonbValue *v)
{
	if (v->type == jbvBinary)
		return JsonbToCString(NULL, v->val.binary.data, v->val.binary.len);
	return JsonbToCString(NULL, &JsonbValueToJsonb(v)->root, 64);
}

/* string or number ref as text, NULL for null/absent */
static char *
jb_ref(JsonbValue *v)
{
	if (v->type == jbvString)
		return pnstrdup(v->val.string.val, v->val.string.len);
	if (v->type == jbvNumeric)
		return DatumGetCString(DirectFunctionCall1(numeric_out,
												   NumericGetDatum(v->val.numeric)));
	return NULL;
}

/* ----------------------------------------------------------------
 * Transactions
 * ---------------------------------------------------------------- */

bool
rt_run_in_xact(void (*fn) (void *arg), void *arg, const char *what)
{
	MemoryContext cxt = CurrentMemoryContext;
	volatile bool ok = true;

	PG_TRY();
	{
		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
		pgstat_report_activity(STATE_RUNNING, what);
		fn(arg);
		PopActiveSnapshot();
		SPI_finish();
		CommitTransactionCommand();
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		/* report after the abort, which also undoes SET LOCAL log levels */
		MemoryContextSwitchTo(cxt);
		edata = CopyErrorData();
		FlushErrorState();
		AbortCurrentTransaction();
		MemoryContextSwitchTo(cxt);
		edata->elevel = WARNING;
		ThrowErrorData(edata);
		FreeErrorData(edata);
		ok = false;
	}
	PG_END_TRY();
	MemoryContextSwitchTo(cxt);
	pgstat_report_activity(STATE_IDLE, NULL);
	return ok;
}

/* SET LOCAL ROLE + request.jwt.claims (inside a transaction, with SPI) */
void
rt_set_identity(const char *role, const char *claims)
{
	char	   *cmd = psprintf("SET LOCAL ROLE %s", quote_identifier(role));

	if (SPI_execute(cmd, false, 0) != SPI_OK_UTILITY)
		elog(ERROR, "could not set role");
	pfree(cmd);
	restapi_set_request_claims(claims);
}

/*
 * Run probe(arg) in a subtransaction that is always rolled back (so role
 * switches and probe rows vanish).  Returns false if it raised an error;
 * *errmsg (if not NULL) receives the message, allocated in CurrentMemoryContext.
 */
bool
rt_subxact_probe(void (*probe) (void *arg), void *arg, char **errmsg)
{
	MemoryContext cxt = CurrentMemoryContext;
	ResourceOwner owner = CurrentResourceOwner;
	volatile bool ok = true;

	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(cxt);
	PG_TRY();
	{
		probe(arg);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(cxt);
		edata = CopyErrorData();
		FlushErrorState();
		if (errmsg)
			*errmsg = pstrdup(edata->message ? edata->message : "error");
		FreeErrorData(edata);
		ok = false;
	}
	PG_END_TRY();
	RollbackAndReleaseCurrentSubTransaction();
	MemoryContextSwitchTo(cxt);
	CurrentResourceOwner = owner;
	return ok;
}

/* ----------------------------------------------------------------
 * Join: authentication, private channel checks, postgres_changes
 * ---------------------------------------------------------------- */

typedef struct RtPgReq
{
	char	   *event;
	char	   *schema;
	char	   *table;
	char	   *filter;
	List	   *select_cols;
	bool		has_filter;
} RtPgReq;

typedef struct RtJoinCtx
{
	RtChannel  *ch;
	const char *token;
	bool		check_private;
	List	   *pg_reqs;		/* RtPgReq * */
	List	   *pg_subs;		/* result, RtPgSub * in ch->cxt */
	char	   *error;			/* in ch->cxt */
	/* identity result */
	char	   *role;
	char	   *claims;
	int64		exp;
} RtJoinCtx;

typedef struct RtProbe
{
	RtChannel  *ch;
	const char *extension;
	bool		result;
} RtProbe;

/* can the channel's role SELECT a realtime.messages row for its topic? */
static void
probe_read(void *arg)
{
	RtProbe    *p = arg;
	Oid			types[2] = {TEXTOID, TEXTOID};
	Datum		vals[2];
	char	   *id;

	vals[0] = CStringGetTextDatum(p->ch->subtopic);
	vals[1] = CStringGetTextDatum(p->extension);
	/* as the worker's superuser: RLS does not apply */
	if (SPI_execute_with_args("INSERT INTO realtime.messages (topic, extension, event, payload, private) "
							  "VALUES ($1, $2, 'access_check', '{}', true) RETURNING id::text",
							  2, types, vals, NULL, false, 1) != SPI_OK_INSERT_RETURNING ||
		SPI_processed != 1)
		elog(ERROR, "could not insert probe row");
	id = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
	SPI_execute_with_args("SELECT pg_catalog.set_config('realtime.topic', $1, true)",
						  1, types, vals, NULL, false, 1);
	rt_set_identity(p->ch->role, p->ch->claims);
	{
		Oid			t8[1] = {TEXTOID};
		Datum		v8[1] = {CStringGetTextDatum(id)};

		/* not read-only: the probe row must be visible (new snapshot) */
		if (SPI_execute_with_args("SELECT 1 FROM realtime.messages WHERE id = $1::uuid",
								  1, t8, v8, NULL, false, 1) != SPI_OK_SELECT)
			elog(ERROR, "probe select failed");
		p->result = SPI_processed == 1;
	}
}

/* can it INSERT one (RLS WITH CHECK, privileges)? */
static void
probe_write(void *arg)
{
	RtProbe    *p = arg;
	Oid			types[2] = {TEXTOID, TEXTOID};
	Datum		vals[2];

	vals[0] = CStringGetTextDatum(p->ch->subtopic);
	vals[1] = CStringGetTextDatum(p->extension);
	SPI_execute_with_args("SELECT pg_catalog.set_config('realtime.topic', $1, true)",
						  1, types, vals, NULL, false, 1);
	rt_set_identity(p->ch->role, p->ch->claims);
	if (SPI_execute_with_args("INSERT INTO realtime.messages (topic, extension, event, payload, private) "
							  "VALUES ($1, $2, 'access_check', '{}', true)",
							  2, types, vals, NULL, false, 0) != SPI_OK_INSERT)
		elog(ERROR, "probe insert failed");
	p->result = true;
}

static bool
rt_probe(RtChannel *ch, const char *extension, bool write)
{
	RtProbe		p = {ch, extension, false};

	if (!rt_subxact_probe(write ? probe_write : probe_read, &p, NULL))
		return false;
	return p.result;
}

/* Authenticate token, remember role/claims (needs SPI). */
static char *
rt_authenticate(const char *token, MemoryContext cxt, char **role, char **claims,
				int64 *exp)
{
	RestApiRequest *req = palloc0(sizeof(RestApiRequest));
	RestApiResponse *resp;

	if (token && token[0])
		snprintf(req->authorization, sizeof(req->authorization), "Bearer %s", token);
	resp = restapi_authenticate(req, "realtime");
	if (resp != NULL)
	{
		char	   *msg = "authentication failed";

		if (resp->body)
		{
			Datum		d;
			ErrorSaveContext escontext = {T_ErrorSaveContext};

			if (DirectInputFunctionCallSafe(jsonb_in, resp->body, InvalidOid, -1,
											(Node *) &escontext, &d))
			{
				char	   *e = jb_str(&DatumGetJsonbP(d)->root, "error");

				if (e)
					msg = e;
			}
		}
		return MemoryContextStrdup(cxt, msg);
	}
	if (SPI_execute("SELECT COALESCE(NULLIF(pg_catalog.current_setting('request.jwt.claims', true), ''), '{}'), "
					"(SELECT CASE WHEN pg_catalog.jsonb_typeof(c -> 'exp') = 'number' "
					"             THEN floor((c ->> 'exp')::numeric)::int8 END "
					"   FROM (SELECT COALESCE(NULLIF(pg_catalog.current_setting('request.jwt.claims', true), ''), '{}')::jsonb AS c) s)",
					true, 1) != SPI_OK_SELECT || SPI_processed != 1)
		elog(ERROR, "could not read request.jwt.claims");
	{
		bool		isnull;
		Datum		d;

		*claims = MemoryContextStrdup(cxt, SPI_getvalue(SPI_tuptable->vals[0],
														SPI_tuptable->tupdesc, 1));
		d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull);
		*exp = isnull ? 0 : DatumGetInt64(d);
	}
	*role = MemoryContextStrdup(cxt, req->role);
	SPI_execute("RESET ROLE", false, 0);
	return NULL;
}

static void
rt_set_channel_identity(RtChannel *ch, char *role, char *claims, int64 exp)
{
	char	   *old_role = ch->role;
	char	   *old_claims = ch->claims;
	char	   *old_ident = ch->ident;

	ch->role = role;
	ch->claims = claims;
	ch->ident = MemoryContextStrdup(ch->cxt, psprintf("%s\n%s", role, claims));
	ch->token_exp = exp;

	/*
	 * The previous identity (a token refresh): free it, or every
	 * access_token message would grow the channel's memory for as long
	 * as the connection lasts.  Nothing else keeps these pointers.
	 */
	if (old_role && old_role != role)
		pfree(old_role);
	if (old_claims && old_claims != claims)
		pfree(old_claims);
	if (old_ident)
		pfree(old_ident);
}

static void
rt_private_checks(RtChannel *ch)
{
	bool		have_table;

	if (SPI_execute("SELECT pg_catalog.to_regclass('realtime.messages') IS NOT NULL",
					true, 1) != SPI_OK_SELECT)
		elog(ERROR, "catalog lookup failed");
	have_table = strcmp(SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1), "t") == 0;
	if (!have_table)
	{
		ch->can_read_broadcast = ch->can_read_presence = false;
		ch->can_write_broadcast = ch->can_write_presence = false;
		return;
	}
	ch->can_read_broadcast = rt_probe(ch, "broadcast", false);
	ch->can_read_presence = rt_probe(ch, "presence", false);
	ch->can_write_broadcast = rt_probe(ch, "broadcast", true);
	ch->can_write_presence = rt_probe(ch, "presence", true);
}

static void
rt_join_xact(void *arg)
{
	RtJoinCtx  *j = arg;
	RtChannel  *ch = j->ch;
	ListCell   *lc;
	char	   *err;

	err = rt_authenticate(j->token, ch->cxt, &j->role, &j->claims, &j->exp);
	if (err)
	{
		j->error = MemoryContextStrdup(ch->cxt, psprintf("Unauthorized: %s", err));
		return;
	}
	rt_set_channel_identity(ch, j->role, j->claims, j->exp);

	if (ch->is_private)
	{
		rt_private_checks(ch);
		if (!ch->can_read_broadcast && !ch->can_read_presence)
		{
			j->error = MemoryContextStrdup(ch->cxt,
										   psprintf("Unauthorized: You do not have permissions to read from this Channel topic: %s",
													ch->subtopic));
			return;
		}
		if (ch->replay && ch->can_read_broadcast)
			rt_replay_fetch(ch);
	}

	foreach(lc, j->pg_reqs)
	{
		RtPgReq    *r = lfirst(lc);
		RtPgSub    *sub = MemoryContextAllocZero(ch->cxt, sizeof(RtPgSub));
		MemoryContext old = MemoryContextSwitchTo(ch->cxt);

		err = rt_cdc_prepare_sub(ch, sub, r->event, r->schema, r->table,
								 r->has_filter ? r->filter : NULL, r->select_cols);
		MemoryContextSwitchTo(old);
		if (err)
		{
			j->error = MemoryContextStrdup(ch->cxt,
										   psprintf("Invalid postgres_changes subscription (%s.%s): %s",
													r->schema ? r->schema : "*",
													r->table ? r->table : "*", err));
			return;
		}
		old = MemoryContextSwitchTo(ch->cxt);
		j->pg_subs = lappend(j->pg_subs, sub);
		MemoryContextSwitchTo(old);
	}
}

static RtChannel *
rt_channel_new(RtClient *c, const char *topic, const char *join_ref)
{
	MemoryContext cxt = AllocSetContextCreate(RealtimeContext, "restapi realtime channel",
											  ALLOCSET_SMALL_SIZES);
	RtChannel  *ch = MemoryContextAllocZero(cxt, sizeof(RtChannel));

	ch->cxt = cxt;
	ch->client = c;
	ch->topic = MemoryContextStrdup(cxt, topic);
	ch->subtopic = strncmp(ch->topic, "realtime:", 9) == 0 ? ch->topic + 9 : ch->topic;
	ch->join_ref = join_ref ? MemoryContextStrdup(cxt, join_ref) : NULL;
	return ch;
}

static bool
accept_presence(RtChannel *target, RtChannel *sender)
{
	return !target->is_private || target->can_read_presence;
}

/* presence_diff {joins, leaves} for one key to everyone on the topic */
static void
rt_presence_diff(RtChannel *ch, const char *join_meta, const char *leave_meta)
{
	StringInfoData p;

	initStringInfo(&p);
	appendStringInfoString(&p, "{\"joins\":{");
	if (join_meta)
	{
		escape_json(&p, ch->presence_key);
		appendStringInfo(&p, ":{\"metas\":[%s]}", join_meta);
	}
	appendStringInfoString(&p, "},\"leaves\":{");
	if (leave_meta)
	{
		escape_json(&p, ch->presence_key);
		appendStringInfo(&p, ":{\"metas\":[%s]}", leave_meta);
	}
	appendStringInfoString(&p, "}}");
	rt_topic_fanout(ch->topic_ent, ch, accept_presence, "presence_diff", p.data);
	pfree(p.data);
}

/* presence_state of the topic, sent to one channel */
static void
rt_presence_state(RtChannel *to)
{
	List	   *keys = NIL;
	List	   *bufs = NIL;
	dlist_iter	it;
	StringInfoData p;
	ListCell   *lk,
			   *lb;

	dlist_foreach(it, &to->topic_ent->channels)
	{
		RtChannel  *ch = dlist_container(RtChannel, topic_node, it.cur);
		StringInfo	b = NULL;

		if (!ch->presence_meta)
			continue;
		forboth(lk, keys, lb, bufs)
		{
			if (strcmp((char *) lfirst(lk), ch->presence_key) == 0)
			{
				b = lfirst(lb);
				break;
			}
		}
		if (b == NULL)
		{
			b = makeStringInfo();
			keys = lappend(keys, ch->presence_key);
			bufs = lappend(bufs, b);
		}
		else
			appendStringInfoChar(b, ',');
		appendStringInfoString(b, ch->presence_meta);
	}
	initStringInfo(&p);
	appendStringInfoChar(&p, '{');
	forboth(lk, keys, lb, bufs)
	{
		if (lk != list_head(keys))
			appendStringInfoChar(&p, ',');
		escape_json(&p, lfirst(lk));
		appendStringInfo(&p, ":{\"metas\":[%s]}", ((StringInfo) lfirst(lb))->data);
	}
	appendStringInfoChar(&p, '}');
	rt_channel_push(to, "presence_state", p.data);
}

/* JSON number as a double (false if not a finite number) */
static bool
jb_number(JsonbValue *v, double *out)
{
	char	   *txt;
	char	   *end;

	if (v->type != jbvNumeric)
		return false;
	txt = DatumGetCString(DirectFunctionCall1(numeric_out,
											  NumericGetDatum(v->val.numeric)));
	errno = 0;
	*out = strtod(txt, &end);
	return *end == '\0' && errno == 0 && !isinf(*out) && !isnan(*out);
}

/*
 * config.broadcast.replay = {since: <ms epoch>, limit: <n>}: NULL if valid
 * (stored in ch), else the join error.
 */
static const char *
rt_parse_replay(RtChannel *ch, JsonbValue *rv)
{
	JsonbContainer *rc = jb_container(rv);
	JsonbValue	v;
	double		d;

	if (rc == NULL || !JsonContainerIsObject(rc))
		return "UnableToReplayMessages: replay must be an object {since, limit}";
	if (!jb_key(rc, "since", &v) || !jb_number(&v, &d) || d < 0 || d > 1e15)
		return "UnableToReplayMessages: replay.since must be a timestamp in milliseconds since the Unix epoch";
	ch->replay_since_ms = d;
	ch->replay_limit = RT_REPLAY_MAX;
	if (jb_key(rc, "limit", &v) && v.type != jbvNull)
	{
		if (!jb_number(&v, &d) || d < 1 || d != floor(d))
			return "UnableToReplayMessages: replay.limit must be a positive integer";
		ch->replay_limit = d > RT_REPLAY_MAX ? RT_REPLAY_MAX : (int) d;
	}
	ch->replay = true;
	return NULL;
}

static void
rt_handle_join(RtClient *c, const char *join_ref, const char *ref,
			   const char *topic, JsonbContainer *payload)
{
	JsonbContainer *config = jb_obj(payload, "config");
	JsonbContainer *bc = jb_obj(config, "broadcast");
	JsonbContainer *pr = jb_obj(config, "presence");
	JsonbValue	pcv;
	RtChannel  *old;
	RtChannel  *ch;
	RtJoinCtx	j;
	char	   *token;
	StringInfoData resp;
	ListCell   *lc;
	ListCell   *lr;
	bool		ok;

	if (strlen(topic) > RT_TOPIC_MAX)
	{
		rt_reply_error(c, join_ref, ref, topic, "reason", "TopicTooLong: topic is too long");
		return;
	}

	/* rejoin of the same topic replaces the old channel */
	old = rt_find_channel(c, topic);
	if (old)
	{
		rt_client_send(c, old->join_ref, old->join_ref, old->topic, "phx_close", "{}");
		rt_channel_remove(old, true);
	}
	if (c->nchannels >= rt_max_channels)
	{
		rt_reply_error(c, join_ref, ref, topic, "reason",
					   "ChannelRateLimitReached: too many channels (pg_restapi.realtime_max_channels)");
		return;
	}

	ch = rt_channel_new(c, topic, join_ref);
	ch->bc_self = jb_bool(bc, "self", false);
	ch->bc_ack = jb_bool(bc, "ack", false);
	ch->is_private = jb_bool(config, "private", false);
	ch->presence_key = jb_str(pr, "key");
	ch->presence_enabled = jb_bool(pr, "enabled", false) ||
		(ch->presence_key != NULL && ch->presence_key[0] != '\0');
	if (ch->presence_key == NULL || ch->presence_key[0] == '\0')
		ch->presence_key = rt_uuid();
	ch->presence_key = MemoryContextStrdup(ch->cxt, ch->presence_key);
	ch->replication_ready = jb_bool(bc, "replication_ready", false);
	{
		JsonbValue	rv;

		if (jb_key(bc, "replay", &rv) && rv.type != jbvNull)
		{
			const char *err;

			if (!ch->is_private)
				err = "UnableToReplayMessages: Replay is only allowed on private channels";
			else
				err = rt_parse_replay(ch, &rv);
			if (err)
			{
				rt_reply_error(c, join_ref, ref, topic, "reason", err);
				MemoryContextDelete(ch->cxt);
				return;
			}
		}
	}

	memset(&j, 0, sizeof(j));
	j.ch = ch;
	token = jb_str(payload, "access_token");
	if (token == NULL || token[0] == '\0' || strncmp(token, "sb_", 3) == 0)
		token = c->apikey;
	j.token = token;

	/* postgres_changes requests */
	if (jb_key(config, "postgres_changes", &pcv) && pcv.type == jbvBinary &&
		JsonContainerIsArray(pcv.val.binary.data))
	{
		JsonbContainer *arr = pcv.val.binary.data;
		int			n = JsonContainerSize(arr);

		/*
		 * Each entry costs catalog lookups at the join and work for every
		 * change afterwards: bound them per channel.
		 */
		if (n > RT_MAX_PG_CHANGES_PER_CHANNEL)
		{
			rt_reply_error(c, join_ref, ref, topic, "reason",
						   psprintf("too many postgres_changes entries (at most %d per channel)",
									RT_MAX_PG_CHANGES_PER_CHANNEL));
			MemoryContextDelete(ch->cxt);
			return;
		}
		for (int i = 0; i < n; i++)
		{
			JsonbValue *e = getIthJsonbValueFromContainer(arr, i);
			JsonbContainer *ec = e ? jb_container(e) : NULL;
			RtPgReq    *r = palloc0(sizeof(RtPgReq));
			JsonbValue	sv;

			r->event = jb_str(ec, "event");
			r->schema = jb_str(ec, "schema");
			r->table = jb_str(ec, "table");
			r->filter = jb_str(ec, "filter");
			r->has_filter = r->filter != NULL;
			if (jb_key(ec, "select", &sv) && sv.type == jbvBinary &&
				JsonContainerIsArray(sv.val.binary.data))
			{
				int			m = JsonContainerSize(sv.val.binary.data);

				for (int k = 0; k < m; k++)
				{
					JsonbValue *s = getIthJsonbValueFromContainer(sv.val.binary.data, k);

					if (s && s->type == jbvString)
						r->select_cols = lappend(r->select_cols,
												 pnstrdup(s->val.string.val, s->val.string.len));
				}
			}
			j.pg_reqs = lappend(j.pg_reqs, r);
		}
	}

	ok = rt_run_in_xact(rt_join_xact, &j, "pg_restapi: realtime join");
	if (!ok || j.error)
	{
		rt_reply_error(c, join_ref, ref, topic, "reason",
					   ok ? j.error : "UnknownErrorOnChannel: internal error");
		MemoryContextDelete(ch->cxt);
		return;
	}

	/* link it */
	ch->topic_ent = rt_topic_lookup(topic, ch->is_private, true);
	dlist_push_tail(&ch->topic_ent->channels, &ch->topic_node);
	dlist_push_tail(&c->channels, &ch->client_node);
	c->nchannels++;
	ch->pg_subs = j.pg_subs;

	/* reply with the subscription ids, echoing each request */
	initStringInfo(&resp);
	appendStringInfoString(&resp, "{\"postgres_changes\":[");
	forboth(lc, j.pg_subs, lr, j.pg_reqs)
	{
		RtPgSub    *sub = lfirst(lc);
		RtPgReq    *r = lfirst(lr);

		if (lc != list_head(j.pg_subs))
			appendStringInfoChar(&resp, ',');
		appendStringInfo(&resp, "{\"id\":%u,\"event\":", sub->id);
		json_str_or_null(&resp, r->event);
		appendStringInfoString(&resp, ",\"schema\":");
		json_str_or_null(&resp, r->schema);
		appendStringInfoString(&resp, ",\"table\":");
		json_str_or_null(&resp, r->table);
		if (r->has_filter)
		{
			appendStringInfoString(&resp, ",\"filter\":");
			escape_json(&resp, r->filter);
		}
		appendStringInfoChar(&resp, '}');
	}
	appendStringInfoString(&resp, "]}");
	rt_reply(c, join_ref, ref, topic, "ok", resp.data);

	/* stored broadcasts since replay.since, oldest first */
	foreach(lc, ch->replay_msgs)
		rt_channel_push(ch, "broadcast", (const char *) lfirst(lc));
	list_free_deep(ch->replay_msgs);
	ch->replay_msgs = NIL;

	/*
	 * replication_ready: database broadcasts (realtime.send) reach the worker
	 * through shared memory, which is ready as soon as it runs.
	 */
	if (ch->replication_ready)
		rt_channel_system(ch, "system", "ok", "Replication connection established");

	if (ch->presence_enabled && accept_presence(ch, NULL))
		rt_presence_state(ch);

	foreach(lc, ch->pg_subs)
		rt_cdc_add_sub((RtPgSub *) lfirst(lc));
	if (ch->pg_subs != NIL)
		rt_cdc_channel_joined(ch);
}

/* Remove a channel; tell the topic about its presence leaving. */
static void
rt_channel_remove(RtChannel *ch, bool tell_presence)
{
	ListCell   *lc;

	foreach(lc, ch->pg_subs)
		rt_cdc_remove_sub((RtPgSub *) lfirst(lc));
	ch->pg_subs = NIL;
	if (ch->topic_ent)
	{
		dlist_delete(&ch->topic_node);
		if (tell_presence && ch->presence_meta)
			rt_presence_diff(ch, NULL, ch->presence_meta);
		if (dlist_is_empty(&ch->topic_ent->channels))
			hash_search(rt_topics, ch->topic_ent->key, HASH_REMOVE, NULL);
		ch->topic_ent = NULL;
		dlist_delete(&ch->client_node);
		ch->client->nchannels--;
	}
	MemoryContextDelete(ch->cxt);
}

/* ----------------------------------------------------------------
 * Broadcast, presence, access_token
 * ---------------------------------------------------------------- */

static bool
accept_broadcast(RtChannel *target, RtChannel *sender)
{
	if (target == sender && !sender->bc_self)
		return false;
	return !target->is_private || target->can_read_broadcast;
}

static void
rt_handle_broadcast(RtChannel *ch, const char *ref, const char *payload_text)
{
	if (ch->is_private && !ch->can_write_broadcast)
	{
		if (ch->bc_ack)
			rt_reply_error(ch->client, ch->join_ref, ref, ch->topic, "error",
						   "Unauthorized: You do not have permissions to write to this Channel topic");
		return;
	}
	rt_topic_fanout(ch->topic_ent, ch, accept_broadcast, "broadcast", payload_text);
	if (ch->bc_ack)
		rt_reply(ch->client, ch->join_ref, ref, ch->topic, "ok", "{}");
}

static void
rt_handle_presence(RtChannel *ch, const char *ref, JsonbContainer *payload)
{
	char	   *event = jb_str(payload, "event");

	if (event && strcmp(event, "track") == 0)
	{
		JsonbValue	v;
		char	   *meta_fields = "{}";
		char	   *phx_ref = rt_new_ref();
		StringInfoData m;
		char	   *old_meta = ch->presence_meta;

		if (ch->is_private && !ch->can_write_presence)
		{
			rt_reply_error(ch->client, ch->join_ref, ref, ch->topic, "reason",
						   "Unauthorized: You do not have permissions to track presence on this Channel topic");
			return;
		}
		if (jb_key(payload, "payload", &v) && v.type == jbvBinary &&
			JsonContainerIsObject(v.val.binary.data))
			meta_fields = jb_value_text(&v);
		initStringInfo(&m);
		appendStringInfoString(&m, "{\"phx_ref\":");
		escape_json(&m, phx_ref);
		if (old_meta)
		{
			/* phx_ref_prev lets clients match the update with the old meta */
			JsonbValue	ov;
			Datum		d;
			ErrorSaveContext escontext = {T_ErrorSaveContext};

			if (DirectInputFunctionCallSafe(jsonb_in, old_meta, InvalidOid, -1,
											(Node *) &escontext, &d) &&
				jb_key(&DatumGetJsonbP(d)->root, "phx_ref", &ov) && ov.type == jbvString)
			{
				appendStringInfoString(&m, ",\"phx_ref_prev\":");
				escape_json_with_len(&m, ov.val.string.val, ov.val.string.len);
			}
		}
		{
			/* the tracked fields after phx_ref (skip the leading '{') */
			const char *f = meta_fields;

			while (*f == ' ')
				f++;
			if (*f == '{')
				f++;
			while (*f == ' ')
				f++;
			if (*f != '}')
				appendStringInfo(&m, ",%s", f);
			else
				appendStringInfoChar(&m, '}');
		}
		ch->presence_meta = MemoryContextStrdup(ch->cxt, m.data);
		rt_presence_diff(ch, ch->presence_meta, old_meta);
		if (old_meta)
			pfree(old_meta);
		rt_reply(ch->client, ch->join_ref, ref, ch->topic, "ok", "{}");
	}
	else if (event && strcmp(event, "untrack") == 0)
	{
		if (ch->presence_meta)
		{
			char	   *old_meta = ch->presence_meta;

			ch->presence_meta = NULL;
			rt_presence_diff(ch, NULL, old_meta);
			pfree(old_meta);
		}
		rt_reply(ch->client, ch->join_ref, ref, ch->topic, "ok", "{}");
	}
	else
		rt_reply_error(ch->client, ch->join_ref, ref, ch->topic, "reason",
					   "unknown presence event");
}

typedef struct RtTokenCtx
{
	RtChannel  *ch;
	const char *token;
	char	   *error;
	char	   *role;
	char	   *claims;
	int64		exp;
} RtTokenCtx;

static void
rt_token_xact(void *arg)
{
	RtTokenCtx *t = arg;
	char	   *err;

	err = rt_authenticate(t->token, t->ch->cxt, &t->role, &t->claims, &t->exp);
	if (err)
	{
		t->error = err;
		return;
	}
	rt_set_channel_identity(t->ch, t->role, t->claims, t->exp);
	if (t->ch->is_private)
	{
		rt_private_checks(t->ch);
		if (!t->ch->can_read_broadcast && !t->ch->can_read_presence)
			t->error = MemoryContextStrdup(t->ch->cxt,
										   "You do not have permissions to read from this Channel topic");
	}
}

/* close a channel from the server side with a system message */
static void
rt_channel_fail(RtChannel *ch, const char *message)
{
	rt_channel_system(ch, "system", "error", message);
	rt_client_send(ch->client, ch->join_ref, ch->join_ref, ch->topic, "phx_close", "{}");
	rt_channel_remove(ch, true);
}

static void
rt_handle_access_token(RtChannel *ch, JsonbContainer *payload)
{
	RtTokenCtx	t;
	char	   *token = jb_str(payload, "access_token");

	if (token == NULL || token[0] == '\0' || strncmp(token, "sb_", 3) == 0)
		return;
	memset(&t, 0, sizeof(t));
	t.ch = ch;
	t.token = token;
	if (!rt_run_in_xact(rt_token_xact, &t, "pg_restapi: realtime access_token"))
		t.error = "internal error";
	if (t.error)
		rt_channel_fail(ch, psprintf("Invalid access token: %s", t.error));
}

/* ----------------------------------------------------------------
 * Binary broadcast push (vsn 2.0.0, type 0x03)
 * ---------------------------------------------------------------- */
static void
rt_handle_binary(RtClient *c, const uint8 *d, size_t len)
{
	WsBroadcastPush bp;
	size_t		tl,
				el,
				ml;
	char	   *join_ref,
			   *ref,
			   *topic,
			   *event,
			   *meta;
	const uint8 *pl;
	size_t		plen;
	uint8		enc;
	RtChannel  *ch;

	/* only user broadcast pushes are defined for clients */
	if (!ws_parse_broadcast_push(d, len, &bp))
		return;
	join_ref = pnstrdup(bp.join_ref, bp.join_ref_len);
	ref = bp.ref_len ? pnstrdup(bp.ref, bp.ref_len) : NULL;
	topic = pnstrdup(bp.topic, bp.topic_len);
	event = pnstrdup(bp.event, bp.event_len);
	meta = pnstrdup(bp.meta, bp.meta_len);
	tl = bp.topic_len;
	el = bp.event_len;
	ml = bp.meta_len;
	pl = bp.payload;
	plen = bp.payload_len;
	enc = bp.encoding;

	ch = rt_find_channel(c, topic);
	if (ch == NULL)
	{
		rt_reply_error(c, join_ref, ref, topic, "reason", "unmatched topic");
		return;
	}

	if (enc == 1)
	{
		/* JSON payload: relay as a text broadcast (payload text kept as is) */
		char	   *ptext = pnstrdup((const char *) pl, plen);
		Datum		dj;
		ErrorSaveContext escontext = {T_ErrorSaveContext};
		StringInfoData p;
		bool		persist = false;
		double		ttl = 0;
		char		id[37];

		if (!rt_json_depth_ok(ptext, plen) ||
			!DirectInputFunctionCallSafe(json_in, ptext, InvalidOid, -1,
										 (Node *) &escontext, &dj))
		{
			if (ch->bc_ack)
				rt_reply_error(c, join_ref, ref, topic, "error", "invalid JSON payload");
			return;
		}

		/* metadata: {"persist": true | {"ttl": <seconds>}} stores it */
		if (ml > 0)
		{
			Datum		dm;
			JsonbValue	pv;

			if (!DirectInputFunctionCallSafe(jsonb_in, meta, InvalidOid, -1,
											 (Node *) &escontext, &dm))
			{
				rt_reply_error(c, join_ref, ref, topic, "error", "invalid broadcast metadata");
				return;
			}
			if (jb_key(&DatumGetJsonbP(dm)->root, "persist", &pv))
			{
				JsonbContainer *pc = jb_container(&pv);
				JsonbValue	tv;

				if (pv.type == jbvBool)
					persist = pv.val.boolean;
				else if (pc && JsonContainerIsObject(pc))
				{
					persist = true;
					if (jb_key(pc, "ttl", &tv) &&
						(!jb_number(&tv, &ttl) || ttl < 1 || ttl > 1e9))
					{
						rt_reply_error(c, join_ref, ref, topic, "error",
									   "persist.ttl must be a positive number of seconds");
						return;
					}
				}
				else if (pv.type != jbvNull)
				{
					rt_reply_error(c, join_ref, ref, topic, "error",
								   "persist must be true or {ttl}");
					return;
				}
			}
		}
		if (persist)
		{
			char	   *err;

			if (!ch->is_private)
			{
				rt_reply_error(c, join_ref, ref, topic, "error",
							   "Realtime send() cannot store a message on a public channel.");
				return;
			}
			if (!ch->can_write_broadcast)
			{
				rt_reply_error(c, join_ref, ref, topic, "error",
							   "Unauthorized: You do not have permissions to write to this Channel topic");
				return;
			}
			err = rt_store_client_message(ch, event, ptext, (int64) ttl, id);
			if (err)
			{
				rt_reply_error(c, join_ref, ref, topic, "error", err);
				return;
			}
		}
		initStringInfo(&p);
		appendStringInfoString(&p, "{\"type\":\"broadcast\",\"event\":");
		escape_json(&p, event);
		appendStringInfo(&p, ",\"payload\":%s", ptext);
		if (persist)
			appendStringInfo(&p, ",\"meta\":{\"id\":\"%s\"}", id);
		appendStringInfoChar(&p, '}');
		rt_handle_broadcast(ch, ref, p.data);
		return;
	}

	/* binary payload: only vsn 2 clients can receive it (type 0x04) */
	if (ch->is_private && !ch->can_write_broadcast)
	{
		if (ch->bc_ack)
			rt_reply_error(c, join_ref, ref, topic, "error", "Unauthorized");
		return;
	}
	if (ml > 0 && strstr(meta, "\"persist\"") != NULL)
	{
		rt_reply_error(c, join_ref, ref, topic, "error",
					   "binary payloads cannot be stored (persist needs a JSON payload)");
		return;
	}
	ml = 0;						/* the only client metadata is "persist" */
	{
		StringInfoData f;
		dlist_iter	it;

		initStringInfo(&f);
		appendStringInfoChar(&f, 0x04);
		appendStringInfoChar(&f, (char) tl);
		appendStringInfoChar(&f, (char) el);
		appendStringInfoChar(&f, (char) ml);
		appendStringInfoChar(&f, 0);
		appendBinaryStringInfo(&f, topic, tl);
		appendBinaryStringInfo(&f, event, el);
		appendBinaryStringInfo(&f, meta, ml);
		appendBinaryStringInfo(&f, (const char *) pl, plen);
		dlist_foreach(it, &ch->topic_ent->channels)
		{
			RtChannel  *t = dlist_container(RtChannel, topic_node, it.cur);

			if (t->client->vsn >= 2 && accept_broadcast(t, ch) &&
				restapi_ws_alive(t->client->ws))
				(void) restapi_ws_send(t->client->ws, WS_OP_BINARY, f.data, f.len);
		}
	}
	if (ch->bc_ack)
		rt_reply(c, join_ref, ref, topic, "ok", "{}");
}

/* ----------------------------------------------------------------
 * Server-side broadcast (realtime.send)
 * ---------------------------------------------------------------- */

static bool
accept_server_broadcast(RtChannel *target, RtChannel *sender)
{
	return !target->is_private || target->can_read_broadcast;
}

void
rt_deliver_server_broadcast(const char *topic, bool is_private,
							const char *event, const char *payload,
							const char *id)
{
	char	   *wire = psprintf("realtime:%s", topic);
	RtTopic    *t = rt_topic_lookup(wire, is_private, false);
	StringInfoData p;

	if (t == NULL)
		return;
	initStringInfo(&p);
	appendStringInfoString(&p, "{\"type\":\"broadcast\",\"event\":");
	escape_json(&p, event);
	appendStringInfo(&p, ",\"payload\":%s,\"meta\":{\"id\":\"%s\"}}", payload, id);
	rt_topic_fanout(t, NULL, accept_server_broadcast, "broadcast", p.data);
	pfree(p.data);
	pfree(wire);
}

/* ----------------------------------------------------------------
 * Client lifecycle and dispatch
 * ---------------------------------------------------------------- */

static char *
url_param(const char *query, const char *name)
{
	size_t		nlen = strlen(name);
	const char *p = query;

	while (p && *p)
	{
		const char *amp = strchr(p, '&');
		const char *end = amp ? amp : p + strlen(p);

		if ((size_t) (end - p) > nlen && strncmp(p, name, nlen) == 0 && p[nlen] == '=')
		{
			StringInfoData out;
			const char *v = p + nlen + 1;

			initStringInfo(&out);
			while (v < end)
			{
				if (*v == '%' && end - v >= 3 && isxdigit((unsigned char) v[1]) &&
					isxdigit((unsigned char) v[2]))
				{
					char		hex[3] = {v[1], v[2], 0};

					appendStringInfoChar(&out, (char) strtol(hex, NULL, 16));
					v += 3;
				}
				else
				{
					appendStringInfoChar(&out, *v == '+' ? ' ' : *v);
					v++;
				}
			}
			return out.data;
		}
		p = amp ? amp + 1 : NULL;
	}
	return NULL;
}

RtClient *
rt_client_open(RestApiWs *ws, const char *query)
{
	RtClient   *c;
	char	   *vsn;
	char	   *apikey;

	rt_init();
	c = MemoryContextAllocZero(RealtimeContext, sizeof(RtClient));
	c->ws = ws;
	vsn = url_param(query, "vsn");
	c->vsn = (vsn && vsn[0] == '2') ? 2 : 1;
	apikey = url_param(query, "apikey");
	c->apikey = MemoryContextStrdup(RealtimeContext, apikey ? apikey : "");
	dlist_init(&c->channels);
	c->tokens = rt_max_events_per_second;
	c->refill_at = GetCurrentTimestamp();
	dlist_push_tail(&rt_clients, &c->node);
	return c;
}

void
rt_client_closed(RtClient *c)
{
	dlist_mutable_iter it;

	dlist_foreach_modify(it, &c->channels)
	{
		RtChannel  *ch = dlist_container(RtChannel, client_node, it.cur);

		rt_channel_remove(ch, true);
	}
	dlist_delete(&c->node);
	pfree(c->apikey);
	pfree(c);
}

static void
rt_dispatch(RtClient *c, char *text)
{
	Datum		d;
	ErrorSaveContext escontext = {T_ErrorSaveContext};
	Jsonb	   *jb;
	JsonbValue	v;
	JsonbValue	payload;
	char	   *join_ref = NULL;
	char	   *ref = NULL;
	char	   *topic = NULL;
	char	   *event = NULL;
	JsonbContainer *pc;
	RtChannel  *ch;

	if (!DirectInputFunctionCallSafe(jsonb_in, text, InvalidOid, -1,
									 (Node *) &escontext, &d))
		return;					/* not JSON: ignored, like Phoenix */
	jb = DatumGetJsonbP(d);
	memset(&payload, 0, sizeof(payload));
	payload.type = jbvNull;

	if (JB_ROOT_IS_ARRAY(jb) && !JB_ROOT_IS_SCALAR(jb))
	{
		JsonbValue *e;

		if (JB_ROOT_COUNT(jb) != 5)
			return;
		if ((e = getIthJsonbValueFromContainer(&jb->root, 0)))
			join_ref = jb_ref(e);
		if ((e = getIthJsonbValueFromContainer(&jb->root, 1)))
			ref = jb_ref(e);
		if ((e = getIthJsonbValueFromContainer(&jb->root, 2)) && e->type == jbvString)
			topic = pnstrdup(e->val.string.val, e->val.string.len);
		if ((e = getIthJsonbValueFromContainer(&jb->root, 3)) && e->type == jbvString)
			event = pnstrdup(e->val.string.val, e->val.string.len);
		if ((e = getIthJsonbValueFromContainer(&jb->root, 4)))
			payload = *e;
	}
	else if (JB_ROOT_IS_OBJECT(jb))
	{
		if (jb_key(&jb->root, "join_ref", &v))
			join_ref = jb_ref(&v);
		if (jb_key(&jb->root, "ref", &v))
			ref = jb_ref(&v);
		topic = jb_str(&jb->root, "topic");
		event = jb_str(&jb->root, "event");
		if (jb_key(&jb->root, "payload", &v))
			payload = v;
	}
	else
		return;
	if (topic == NULL || event == NULL)
		return;
	pc = jb_container(&payload);

	if (strcmp(topic, "phoenix") == 0)
	{
		if (strcmp(event, "heartbeat") == 0)
			rt_reply(c, NULL, ref, "phoenix", "ok", "{}");
		return;
	}
	if (strcmp(event, "phx_join") == 0)
	{
		rt_handle_join(c, join_ref, ref, topic, pc);
		return;
	}

	ch = rt_find_channel(c, topic);
	if (ch == NULL || (join_ref && ch->join_ref && strcmp(join_ref, ch->join_ref) != 0))
	{
		if (strcmp(event, "phx_leave") == 0)
			rt_reply(c, join_ref, ref, topic, "ok", "{}");
		else
			rt_reply_error(c, join_ref, ref, topic, "reason", "unmatched topic");
		return;
	}

	if (strcmp(event, "phx_leave") == 0)
	{
		rt_reply(c, ch->join_ref, ref, topic, "ok", "{}");
		rt_client_send(c, ch->join_ref, ch->join_ref, topic, "phx_close", "{}");
		rt_channel_remove(ch, true);
	}
	else if (strcmp(event, "broadcast") == 0)
	{
		char	   *ev = jb_str(pc, "event");

		if (ev == NULL || pc == NULL)
		{
			if (ch->bc_ack)
				rt_reply_error(c, ch->join_ref, ref, topic, "error", "broadcast needs an event");
			return;
		}
		rt_handle_broadcast(ch, ref, jb_value_text(&payload));
	}
	else if (strcmp(event, "presence") == 0)
		rt_handle_presence(ch, ref, pc);
	else if (strcmp(event, "access_token") == 0)
		rt_handle_access_token(ch, pc);
	else
		rt_reply_error(c, ch->join_ref, ref, topic, "reason", "unknown event");
}

bool
rt_client_message(RtClient *c, char *data, size_t len, bool binary)
{
	MemoryContext old;
	volatile bool ok = true;

	if (rt_max_events_per_second > 0)
	{
		TimestampTz now = GetCurrentTimestamp();

		c->tokens = Min((double) rt_max_events_per_second,
						c->tokens + (double) (now - c->refill_at) / USECS_PER_SEC *
						rt_max_events_per_second);
		c->refill_at = now;
		if (c->tokens < 1.0)
		{
			if (!c->limited_logged)
				elog(LOG, "pg_restapi: realtime client over pg_restapi.realtime_max_events_per_second (%d), dropping messages",
					 rt_max_events_per_second);
			c->limited_logged = true;
			return true;
		}
		c->tokens -= 1.0;
	}

	old = MemoryContextSwitchTo(rt_msg_cxt);

	/*
	 * An error that escapes the handlers (they catch their own SQL errors)
	 * must not reach the worker's event loop, which has no handler: it
	 * would end the worker and drop every client.  Only this connection
	 * is closed.
	 */
	PG_TRY();
	{
		if (binary)
			rt_handle_binary(c, (const uint8 *) data, len);
		else if (rt_json_depth_ok(data, len))
			rt_dispatch(c, pnstrdup(data, len));
		/* else: nested too deeply to parse safely; ignored like non-JSON */
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(old);
		EmitErrorReport();
		FlushErrorState();
		if (IsTransactionState() || IsSubTransaction() || IsTransactionBlock())
			AbortCurrentTransaction();
		ok = false;
	}
	PG_END_TRY();
	MemoryContextSwitchTo(old);
	MemoryContextReset(rt_msg_cxt);
	return ok;
}

/*
 * Is the JSON text at most RT_MAX_JSON_DEPTH arrays/objects deep?  The
 * JSON parser recurses per level and fails with a stack-depth ERROR (not a
 * soft error) on deep input, so it is checked before parsing.  Invalid
 * JSON may pass; the parser rejects it.
 */
#define RT_MAX_JSON_DEPTH	256

static bool
rt_json_depth_ok(const char *s, size_t len)
{
	int			depth = 0;
	bool		in_str = false;

	for (size_t i = 0; i < len; i++)
	{
		char		ch = s[i];

		if (in_str)
		{
			if (ch == '\\')
				i++;
			else if (ch == '"')
				in_str = false;
		}
		else if (ch == '"')
			in_str = true;
		else if (ch == '[' || ch == '{')
		{
			if (++depth > RT_MAX_JSON_DEPTH)
				return false;
		}
		else if ((ch == ']' || ch == '}') && depth > 0)
			depth--;
	}
	return true;
}

/* ----------------------------------------------------------------
 * Periodic work, called by the event loop before each wait
 * ---------------------------------------------------------------- */
long
restapi_realtime_tick(void)
{
	TimestampTz now;
	long		wait = RESTAPI_POLL_TIMEOUT_MS;
	MemoryContext old;

	if (RealtimeContext == NULL)
	{
		if (!rt_enabled)
			return wait;
		rt_init();
	}
	old = MemoryContextSwitchTo(rt_msg_cxt);

	rt_send_worker_drain();

	now = GetCurrentTimestamp();
	if (now - rt_last_housekeeping >= USECS_PER_SEC)
	{
		dlist_mutable_iter it;
		long		unix_now = rt_now_unix();

		rt_last_housekeeping = now;
		dlist_foreach_modify(it, &rt_clients)
		{
			RtClient   *c = dlist_container(RtClient, node, it.cur);
			dlist_mutable_iter cit;

			if (now - restapi_ws_last_recv(c->ws) >
				(int64) rt_heartbeat_timeout_s * USECS_PER_SEC)
			{
				restapi_ws_kill(c->ws, DEBUG1, "heartbeat timeout");
				continue;
			}
			dlist_foreach_modify(cit, &c->channels)
			{
				RtChannel  *ch = dlist_container(RtChannel, client_node, cit.cur);

				if (ch->token_exp > 0 && ch->token_exp < unix_now)
					rt_channel_fail(ch, psprintf("Token has expired %ld seconds ago",
												 unix_now - (long) ch->token_exp));
			}
		}
		rt_messages_housekeeping(now);
	}

	wait = Min(wait, rt_cdc_tick());
	MemoryContextSwitchTo(old);
	MemoryContextReset(rt_msg_cxt);
	return Max(wait, 1);
}
