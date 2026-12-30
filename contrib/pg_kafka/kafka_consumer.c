/*-------------------------------------------------------------------------
 *
 * kafka_consumer.c
 *	  Kafka-protocol consumer, built on librdkafka (BSD 2-clause) when the
 *	  server is built with it.
 *
 *	  Each enabled consumer keeps one client that has joined its consumer
 *	  group.  A poll stores up to poll_batch_size records in one
 *	  transaction and, once that has committed, commits the next offsets
 *	  to the broker.  Automatic offset commits are off.
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_kafka/kafka_consumer.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "pg_kafka.h"

#ifdef USE_RDKAFKA

#include <signal.h>
#ifndef WIN32
#include <pthread.h>
#endif
#include <librdkafka/rdkafka.h>

#include "access/xact.h"
#include "catalog/pg_type_d.h"
#include "common/jsonapi.h"
#include "datatype/timestamp.h"
#include "executor/spi.h"
#include "mb/pg_wchar.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"

typedef struct KafkaState
{
	rd_kafka_t *rk;
} KafkaState;

/* Settings the extension manages itself */
static const char *const managed_props[] = {
	"bootstrap.servers", "metadata.broker.list", "group.id",
	"enable.auto.commit", "enable.auto.offset.store", "auto.offset.reset",
	NULL
};

/*
 * Settings that would load code or run commands inside the database server
 * process.  Never accepted.
 */
static const char *const refused_props[] = {
	"plugin.library.paths", "ssl.engine.location", "sasl.kerberos.kinit.cmd",
	"interceptor", "oauthbearer_token_refresh_cb", "ssl_engine_callback_data",
	NULL
};

static bool
in_list(const char *key, const char *const *list)
{
	for (int i = 0; list[i]; i++)
		if (pg_strcasecmp(key, list[i]) == 0)
			return true;
	return false;
}

bool
kafka_client_available(void)
{
	return true;
}

static void
conf_set(rd_kafka_conf_t *conf, const char *key, const char *val)
{
	char		errstr[512];

	if (rd_kafka_conf_set(conf, key, val, errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK)
	{
		rd_kafka_conf_destroy(conf);
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid client setting \"%s\": %s", key, errstr)));
	}
}

/* Apply the consumer's extra properties (a jsonb object) */
static void
conf_apply_properties(rd_kafka_conf_t *conf, const char *props)
{
	Jsonb	   *jb;
	JsonbIterator *it;
	JsonbValue	v;
	JsonbIteratorToken tok;
	char	   *key = NULL;

	if (props == NULL || props[0] == '\0')
		return;
	jb = DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum(props)));
	it = JsonbIteratorInit(&jb->root);
	while ((tok = JsonbIteratorNext(&it, &v, true)) != WJB_DONE)
	{
		if (tok == WJB_KEY)
			key = pnstrdup(v.val.string.val, v.val.string.len);
		else if (tok == WJB_VALUE && key != NULL)
		{
			char	   *val;

			if (in_list(key, managed_props))
			{
				rd_kafka_conf_destroy(conf);
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("client setting \"%s\" is managed by pg_kafka", key),
						 errhint("Use the consumer's broker_list, consumer_group and offset_reset.")));
			}
			if (in_list(key, refused_props) || strstr(key, "_cb") != NULL)
			{
				rd_kafka_conf_destroy(conf);
				ereport(ERROR,
						(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
						 errmsg("client setting \"%s\" is not allowed", key)));
			}
			switch (v.type)
			{
				case jbvString:
					val = pnstrdup(v.val.string.val, v.val.string.len);
					break;
				case jbvNumeric:
					val = DatumGetCString(DirectFunctionCall1(numeric_out,
															  NumericGetDatum(v.val.numeric)));
					break;
				case jbvBool:
					val = v.val.boolean ? "true" : "false";
					break;
				default:
					rd_kafka_conf_destroy(conf);
					ereport(ERROR,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("client setting \"%s\" must be a string, number or boolean", key)));
			}
			conf_set(conf, key, val);
			key = NULL;
		}
	}
}

static KafkaState *
kafka_connect(KafkaConsumer *c)
{
	rd_kafka_conf_t *conf;
	rd_kafka_t *rk;
	rd_kafka_topic_partition_list_t *topics;
	rd_kafka_resp_err_t err;
	char		errstr[512];
	KafkaState *st;

	if (c->brokers == NULL || c->brokers[0] == '\0' ||
		c->topic == NULL || c->topic[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("broker_list and topic are required")));

	conf = rd_kafka_conf_new();
	conf_set(conf, "bootstrap.servers", c->brokers);
	conf_set(conf, "group.id", c->group_id);
	conf_set(conf, "auto.offset.reset", c->offset_reset);
	conf_set(conf, "enable.auto.commit", "false");
	conf_set(conf, "enable.auto.offset.store", "false");
	conf_set(conf, "client.id", "alohadb-pg_kafka");
	conf_apply_properties(conf, c->properties);

	/*
	 * The client starts its own threads.  They must not receive the
	 * server's signals, so block everything while they are created; the
	 * threads inherit the mask.
	 */
	{
#ifndef WIN32
		sigset_t	all,
					old;

		sigfillset(&all);
		pthread_sigmask(SIG_SETMASK, &all, &old);
#endif
		rk = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr, sizeof(errstr));
#ifndef WIN32
		pthread_sigmask(SIG_SETMASK, &old, NULL);
#endif
	}
	if (rk == NULL)
	{
		rd_kafka_conf_destroy(conf);
		ereport(ERROR,
				(errmsg("could not create the Kafka client: %s", errstr)));
	}
	rd_kafka_poll_set_consumer(rk);

	topics = rd_kafka_topic_partition_list_new(1);
	rd_kafka_topic_partition_list_add(topics, c->topic, RD_KAFKA_PARTITION_UA);
	err = rd_kafka_subscribe(rk, topics);
	rd_kafka_topic_partition_list_destroy(topics);
	if (err)
	{
		rd_kafka_destroy(rk);
		ereport(ERROR,
				(errmsg("could not subscribe to topic \"%s\": %s",
						c->topic, rd_kafka_err2str(err))));
	}

	st = MemoryContextAllocZero(TopMemoryContext, sizeof(KafkaState));
	st->rk = rk;
	return st;
}

void
kafka_consumer_close(KafkaConsumer *c)
{
	KafkaState *st = (KafkaState *) c->state;

	if (st == NULL)
		return;
	c->state = NULL;
	/* Leave the group cleanly; uncommitted records are read again */
	rd_kafka_consumer_close(st->rk);
	rd_kafka_destroy(st->rk);
	pfree(st);
}

/* Bytes -> text if valid UTF-8, else "\x<hex>" */
static char *
bytes_to_text(const void *data, size_t len)
{
	if (pg_verify_mbstr(PG_UTF8, data, (int) len, true))
		return pnstrdup(data, len);
	else
	{
		char	   *out = palloc(len * 2 + 3);

		out[0] = '\\';
		out[1] = 'x';
		hex_encode((const char *) data, len, out + 2);
		out[len * 2 + 2] = '\0';
		return out;
	}
}

/* Message headers -> jsonb object (a repeated name keeps the last value) */
static Datum
headers_jsonb(rd_kafka_message_t *msg, bool *isnull)
{
	rd_kafka_headers_t *hdrs;
	StringInfoData buf;
	size_t		idx = 0;
	const char *name;
	const void *val;
	size_t		vlen;

	*isnull = true;
	if (rd_kafka_message_headers(msg, &hdrs) != RD_KAFKA_RESP_ERR_NO_ERROR)
		return (Datum) 0;

	initStringInfo(&buf);
	appendStringInfoChar(&buf, '{');
	while (rd_kafka_header_get_all(hdrs, idx, &name, &val, &vlen) ==
		   RD_KAFKA_RESP_ERR_NO_ERROR)
	{
		if (idx > 0)
			appendStringInfoChar(&buf, ',');
		escape_json(&buf, bytes_to_text(name, strlen(name)));
		appendStringInfoChar(&buf, ':');
		if (val == NULL)
			appendStringInfoString(&buf, "null");
		else
			escape_json(&buf, bytes_to_text(val, vlen));
		idx++;
	}
	appendStringInfoChar(&buf, '}');
	*isnull = false;
	return DirectFunctionCall1(jsonb_in, CStringGetDatum(buf.data));
}

static void
store_messages(KafkaConsumer *c, rd_kafka_message_t **msgs, int n)
{
	Oid			types[8] = {INT8OID, TEXTOID, INT8OID, TEXTOID,
	JSONBOID, BYTEAOID, JSONBOID, TIMESTAMPTZOID};
	SPIPlanPtr	plan;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());

	plan = SPI_prepare(
		"INSERT INTO public.pg_kafka_messages "
		"(consumer_id, topic_partition, msg_offset, msg_key, payload, "
		" payload_raw, headers, msg_timestamp) "
		"VALUES ($1, $2, $3, $4, $5, $6, $7, $8)", 8, types);
	if (plan == NULL)
		elog(ERROR, "pg_kafka: could not prepare insert: %s",
			 SPI_result_code_string(SPI_result));

	for (int i = 0; i < n; i++)
	{
		rd_kafka_message_t *m = msgs[i];
		Datum		vals[8];
		char		nulls[8];
		bool		isnull;
		rd_kafka_timestamp_type_t tstype;
		int64		ts;

		memset(nulls, ' ', sizeof(nulls));
		vals[0] = Int64GetDatum(c->consumer_id);
		vals[1] = CStringGetTextDatum(psprintf("%s:%d",
											   rd_kafka_topic_name(m->rkt),
											   (int) m->partition));
		vals[2] = Int64GetDatum((int64) m->offset);
		if (m->key != NULL)
			vals[3] = CStringGetTextDatum(bytes_to_text(m->key, m->key_len));
		else
			nulls[3] = 'n';

		vals[4] = kafka_payload_datum(m->payload ? m->payload : "", m->len, &isnull);
		if (isnull)
		{
			bytea	   *raw = palloc(VARHDRSZ + m->len);

			SET_VARSIZE(raw, VARHDRSZ + m->len);
			memcpy(VARDATA(raw), m->payload, m->len);
			nulls[4] = 'n';
			vals[5] = PointerGetDatum(raw);
		}
		else
			nulls[5] = 'n';

		vals[6] = headers_jsonb(m, &isnull);
		if (isnull)
			nulls[6] = 'n';

		ts = rd_kafka_message_timestamp(m, &tstype);
		if (ts >= 0 && tstype != RD_KAFKA_TIMESTAMP_NOT_AVAILABLE)
			vals[7] = TimestampTzGetDatum(ts * INT64CONST(1000) -
										  (int64) (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * USECS_PER_DAY);
		else
			nulls[7] = 'n';

		if (SPI_execute_plan(plan, vals, nulls, false, 0) != SPI_OK_INSERT)
			elog(ERROR, "pg_kafka: could not store a record");
	}

	{
		Oid			stypes[3] = {INT8OID, INT8OID, INT8OID};
		Datum		svals[3];

		svals[0] = Int64GetDatum(c->consumer_id);
		svals[1] = Int64GetDatum((int64) n);
		svals[2] = Int64GetDatum((int64) msgs[n - 1]->offset);
		SPI_execute_with_args(
			"INSERT INTO public.pg_kafka_stats AS s "
			"(consumer_id, messages_consumed, last_consumed_at, last_offset, worker_pid) "
			"VALUES ($1, $2, now(), $3, pg_backend_pid()) "
			"ON CONFLICT (consumer_id) DO UPDATE "
			"SET messages_consumed = s.messages_consumed + EXCLUDED.messages_consumed, "
			"    last_consumed_at = EXCLUDED.last_consumed_at, "
			"    last_offset = EXCLUDED.last_offset, last_error = NULL, "
			"    worker_pid = EXCLUDED.worker_pid",
			3, stypes, svals, NULL, false, 0);
	}

	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();
}

void
kafka_consumer_poll(KafkaConsumer *c)
{
	MemoryContext pollcxt = CurrentMemoryContext;
	KafkaState *st;
	rd_kafka_message_t **msgs;
	int			n = 0;
	char	   *poll_error = NULL;

	if (c->state == NULL)
		c->state = kafka_connect(c);
	st = (KafkaState *) c->state;

	msgs = palloc(sizeof(rd_kafka_message_t *) * c->batch_size);
	while (n < c->batch_size)
	{
		rd_kafka_message_t *m = rd_kafka_consumer_poll(st->rk, 0);

		if (m == NULL)
			break;
		if (m->err)
		{
			if (m->err != RD_KAFKA_RESP_ERR__PARTITION_EOF && poll_error == NULL)
				poll_error = pstrdup(rd_kafka_message_errstr(m));
			rd_kafka_message_destroy(m);
			continue;
		}
		msgs[n++] = m;
	}

	if (n > 0)
	{
		rd_kafka_topic_partition_list_t *offsets;
		rd_kafka_resp_err_t err;

		PG_TRY();
		{
			store_messages(c, msgs, n);
		}
		PG_CATCH();
		{
			/*
			 * Not stored: the caller closes the client, and the
			 * uncommitted offsets are read again by the next one.
			 */
			for (int i = 0; i < n; i++)
				rd_kafka_message_destroy(msgs[i]);
			PG_RE_THROW();
		}
		PG_END_TRY();
		MemoryContextSwitchTo(pollcxt);

		offsets = rd_kafka_topic_partition_list_new(n);
		for (int i = 0; i < n; i++)
		{
			rd_kafka_topic_partition_t *p;

			p = rd_kafka_topic_partition_list_find(offsets,
												   rd_kafka_topic_name(msgs[i]->rkt),
												   msgs[i]->partition);
			if (p == NULL)
				p = rd_kafka_topic_partition_list_add(offsets,
													  rd_kafka_topic_name(msgs[i]->rkt),
													  msgs[i]->partition);
			if (msgs[i]->offset + 1 > p->offset)
				p->offset = msgs[i]->offset + 1;
			rd_kafka_message_destroy(msgs[i]);
		}

		/* Stored: move the group's position past these records */
		err = rd_kafka_commit(st->rk, offsets, 0);
		rd_kafka_topic_partition_list_destroy(offsets);
		if (err)
			kafka_record_error(c, psprintf("offset commit failed (records may be delivered again): %s",
										   rd_kafka_err2str(err)));
	}
	if (poll_error)
		kafka_record_error(c, poll_error);
}

#else							/* !USE_RDKAFKA */

bool
kafka_client_available(void)
{
	return false;
}

void
kafka_consumer_poll(KafkaConsumer *c)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("this server was built without the Kafka client library")));
}

void
kafka_consumer_close(KafkaConsumer *c)
{
	c->state = NULL;
}

#endif							/* USE_RDKAFKA */
