/*-------------------------------------------------------------------------
 *
 * kinesis_consumer.c
 *	  Kinesis-API stream consumer over HTTPS (libcurl), requests signed
 *	  with Signature Version 4 (HMAC-SHA256, OpenSSL), as described in the
 *	  service's public API reference.
 *
 *	  The consumer lists the stream's shards, reads each open shard with
 *	  GetRecords and stores the records together with the shard's last
 *	  sequence number in one transaction, so a restart continues after the
 *	  last stored record.  A child shard (after a split or merge) is read
 *	  only once its parents are finished, which keeps per-key order.
 *
 * Copyright (c) 2025-2026, AlohaDB
 *
 * IDENTIFICATION
 *	  contrib/pg_kafka/kinesis_consumer.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "pg_kafka.h"

#if defined(USE_LIBCURL) && defined(USE_OPENSSL)

#include <curl/curl.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>

#include "access/xact.h"
#include "catalog/pg_type_d.h"
#include "executor/spi.h"
#include "pgtime.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"

#define KINESIS_TARGET_PREFIX	"Kinesis_20131202."
#define KINESIS_LIST_INTERVAL_S 60
#define KINESIS_ITERATOR_TTL_S	240		/* iterators expire after 5 minutes */

typedef struct ShardIter
{
	char	   *shard_id;
	char	   *iterator;
	TimestampTz fetched_at;
} ShardIter;

typedef struct KinesisState
{
	MemoryContext cxt;
	List	   *iters;			/* ShardIter * */
	TimestampTz listed_at;
	char	   *url;
	char	   *host;			/* Host header value */
} KinesisState;

bool
kinesis_client_available(void)
{
	return true;
}

/* ----------------------------------------------------------------
 * Signature Version 4
 * ---------------------------------------------------------------- */
static void
hex(const unsigned char *in, size_t len, char *out)
{
	static const char digits[] = "0123456789abcdef";

	for (size_t i = 0; i < len; i++)
	{
		out[i * 2] = digits[in[i] >> 4];
		out[i * 2 + 1] = digits[in[i] & 15];
	}
	out[len * 2] = '\0';
}

static void
hmac(const unsigned char *key, size_t keylen, const char *data, size_t len,
	 unsigned char *out)
{
	unsigned int outlen = SHA256_DIGEST_LENGTH;

	HMAC(EVP_sha256(), key, (int) keylen, (const unsigned char *) data, len,
		 out, &outlen);
}

static void
sha256hex(const char *data, size_t len, char *out)
{
	unsigned char h[SHA256_DIGEST_LENGTH];

	SHA256((const unsigned char *) data, len, h);
	hex(h, SHA256_DIGEST_LENGTH, out);
}

static struct curl_slist *
sign_request(KafkaConsumer *c, KinesisState *st, const char *target,
			 const char *body, size_t bodylen)
{
	pg_time_t	now = (pg_time_t) time(NULL);
	struct pg_tm *tm = pg_gmtime(&now);
	char		amzdate[17];
	char		datestamp[9];
	char		bodyhash[65];
	char		creqhash[65];
	char		sighex[65];
	unsigned char k1[SHA256_DIGEST_LENGTH];
	unsigned char k2[SHA256_DIGEST_LENGTH];
	StringInfoData creq;
	StringInfoData sts;
	StringInfoData auth;
	char	   *secret;
	bool		token = c->session_token && c->session_token[0];
	const char *signed_headers = token
		? "content-type;host;x-amz-date;x-amz-security-token;x-amz-target"
		: "content-type;host;x-amz-date;x-amz-target";
	struct curl_slist *h = NULL;

	snprintf(amzdate, sizeof(amzdate), "%04d%02d%02dT%02d%02d%02dZ",
			 tm->tm_year + 1900, tm->tm_mon + 1, tm->tm_mday,
			 tm->tm_hour, tm->tm_min, tm->tm_sec);
	memcpy(datestamp, amzdate, 8);
	datestamp[8] = '\0';
	sha256hex(body, bodylen, bodyhash);

	initStringInfo(&creq);
	appendStringInfo(&creq, "POST\n/\n\n"
					 "content-type:application/x-amz-json-1.1\n"
					 "host:%s\n"
					 "x-amz-date:%s\n", st->host, amzdate);
	if (token)
		appendStringInfo(&creq, "x-amz-security-token:%s\n", c->session_token);
	appendStringInfo(&creq, "x-amz-target:%s\n\n%s\n%s",
					 target, signed_headers, bodyhash);
	sha256hex(creq.data, creq.len, creqhash);

	initStringInfo(&sts);
	appendStringInfo(&sts, "AWS4-HMAC-SHA256\n%s\n%s/%s/kinesis/aws4_request\n%s",
					 amzdate, datestamp, c->region, creqhash);

	secret = psprintf("AWS4%s", c->secret_key);
	hmac((unsigned char *) secret, strlen(secret), datestamp, strlen(datestamp), k1);
	explicit_bzero(secret, strlen(secret));
	hmac(k1, sizeof(k1), c->region, strlen(c->region), k2);
	hmac(k2, sizeof(k2), "kinesis", 7, k1);
	hmac(k1, sizeof(k1), "aws4_request", 12, k2);
	hmac(k2, sizeof(k2), sts.data, sts.len, k1);
	hex(k1, sizeof(k1), sighex);
	explicit_bzero(k1, sizeof(k1));
	explicit_bzero(k2, sizeof(k2));

	h = curl_slist_append(h, "Content-Type: application/x-amz-json-1.1");
	h = curl_slist_append(h, psprintf("X-Amz-Date: %s", amzdate));
	h = curl_slist_append(h, psprintf("X-Amz-Target: %s", target));
	if (token)
		h = curl_slist_append(h, psprintf("X-Amz-Security-Token: %s", c->session_token));
	initStringInfo(&auth);
	appendStringInfo(&auth,
					 "Authorization: AWS4-HMAC-SHA256 Credential=%s/%s/%s/kinesis/aws4_request, "
					 "SignedHeaders=%s, Signature=%s",
					 c->access_key, datestamp, c->region, signed_headers, sighex);
	h = curl_slist_append(h, auth.data);
	explicit_bzero(auth.data, auth.len);
	h = curl_slist_append(h, "Expect:");
	return h;
}

/* ----------------------------------------------------------------
 * HTTP
 * ---------------------------------------------------------------- */
static size_t
write_cb(char *ptr, size_t size, size_t nmemb, void *userdata)
{
	StringInfo	buf = (StringInfo) userdata;
	size_t		n = size * nmemb;

	if ((size_t) buf->len + n > 64 * 1024 * 1024)
		return 0;				/* refuse absurd responses */
	appendBinaryStringInfo(buf, ptr, n);
	return n;
}

/*
 * Call one API operation.  Returns the parsed response body; *status is
 * the HTTP status.  Errors from the service come back as a body with
 * "__type" and status 400/500; transport failures raise an ERROR.
 */
static Jsonb *
kinesis_call(KafkaConsumer *c, KinesisState *st, const char *op,
			 const char *body, long *status)
{
	CURL	   *curl;
	CURLcode	res;
	StringInfoData resp;
	struct curl_slist *headers;
	char	   *target = psprintf(KINESIS_TARGET_PREFIX "%s", op);
	char		errbuf[CURL_ERROR_SIZE] = "";

	headers = sign_request(c, st, target, body, strlen(body));
	initStringInfo(&resp);

	curl = curl_easy_init();
	if (curl == NULL)
	{
		curl_slist_free_all(headers);
		elog(ERROR, "pg_kafka: could not initialise an HTTP request");
	}
	curl_easy_setopt(curl, CURLOPT_URL, st->url);
	curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
	curl_easy_setopt(curl, CURLOPT_POST, 1L);
	curl_easy_setopt(curl, CURLOPT_POSTFIELDS, body);
	curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE, (long) strlen(body));
	curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_cb);
	curl_easy_setopt(curl, CURLOPT_WRITEDATA, &resp);
	curl_easy_setopt(curl, CURLOPT_ERRORBUFFER, errbuf);
	curl_easy_setopt(curl, CURLOPT_TIMEOUT, 30L);
	curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT, 10L);
	curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 0L);
	curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
#if LIBCURL_VERSION_NUM >= 0x075500
	curl_easy_setopt(curl, CURLOPT_PROTOCOLS_STR, "http,https");
#else
	curl_easy_setopt(curl, CURLOPT_PROTOCOLS, (long) (CURLPROTO_HTTP | CURLPROTO_HTTPS));
#endif

	res = curl_easy_perform(curl);
	*status = 0;
	if (res == CURLE_OK)
		curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, status);
	curl_easy_cleanup(curl);
	{
		/* the Authorization header holds a signature, not the secret */
		curl_slist_free_all(headers);
	}

	if (res != CURLE_OK)
		ereport(ERROR,
				(errmsg("%s request failed: %s", op,
						errbuf[0] ? errbuf : curl_easy_strerror(res))));

	if (resp.len == 0)
		appendStringInfoString(&resp, "{}");
	return DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum(resp.data)));
}

/* Top-level string field of a response, or NULL */
static char *
jget(Jsonb *jb, const char *key)
{
	JsonbValue	v;

	if (!JB_ROOT_IS_OBJECT(jb))
		return NULL;
	if (getKeyJsonValueFromContainer(&jb->root, key, strlen(key), &v) == NULL ||
		v.type != jbvString)
		return NULL;
	return pnstrdup(v.val.string.val, v.val.string.len);
}

/* Error type of a failed call ("ExpiredIteratorException", ...) */
static char *
error_type(Jsonb *jb)
{
	char	   *t = jget(jb, "__type");
	char	   *hash;

	if (t == NULL)
		return pstrdup("unknown error");
	hash = strrchr(t, '#');
	return hash ? hash + 1 : t;
}

static void
call_failed(const char *op, long status, Jsonb *jb)
{
	char	   *msg = jget(jb, "message");

	if (msg == NULL)
		msg = jget(jb, "Message");
	ereport(ERROR,
			(errmsg("%s failed (HTTP %ld): %s%s%s", op, status, error_type(jb),
					msg ? ": " : "", msg ? msg : "")));
}

static bool
is_throttled(const char *type)
{
	return strcmp(type, "ProvisionedThroughputExceededException") == 0 ||
		strcmp(type, "LimitExceededException") == 0 ||
		strcmp(type, "ThrottlingException") == 0;
}

/* "StreamARN":"..." or "StreamName":"..." */
static void
append_stream(StringInfo buf, KafkaConsumer *c)
{
	appendStringInfoString(buf, strncmp(c->stream, "arn:", 4) == 0
						   ? "\"StreamARN\":" : "\"StreamName\":");
	escape_json(buf, c->stream);
}

/* ----------------------------------------------------------------
 * State
 * ---------------------------------------------------------------- */
static KinesisState *
kinesis_state(KafkaConsumer *c)
{
	KinesisState *st;
	MemoryContext cxt;
	const char *ep;
	const char *hstart;
	const char *hend;

	if (c->state)
		return (KinesisState *) c->state;

	if (c->stream == NULL || c->stream[0] == '\0')
		ereport(ERROR, (errmsg("stream_arn is required")));
	if (c->region == NULL || c->region[0] == '\0')
		ereport(ERROR, (errmsg("aws_region is required")));
	if (c->access_key == NULL || c->secret_key == NULL)
		ereport(ERROR,
				(errmsg("no credentials"),
				 errhint("Set access_key_id and secret_access_key with kafka_consumer_set_properties(), "
						 "or name a pg_objectstore credential in credential_label.")));

	cxt = AllocSetContextCreate(TopMemoryContext, "pg_kafka kinesis",
								ALLOCSET_SMALL_SIZES);
	st = MemoryContextAllocZero(cxt, sizeof(KinesisState));
	st->cxt = cxt;

	ep = c->endpoint;
	if (ep == NULL)
		st->url = MemoryContextStrdup(cxt, psprintf("https://kinesis.%s.amazonaws.com/", c->region));
	else
	{
		if (strncmp(ep, "https://", 8) != 0 && strncmp(ep, "http://", 7) != 0)
			ereport(ERROR,
					(errmsg("endpoint must start with https:// or http://")));
		st->url = MemoryContextStrdup(cxt, ep);
	}
	/* Host header = authority part of the URL, exactly as curl sends it */
	hstart = strstr(st->url, "://") + 3;
	hend = strchr(hstart, '/');
	st->host = MemoryContextStrdup(cxt, hend ? pnstrdup(hstart, hend - hstart) : hstart);
	if (hend && strcmp(hend, "/") != 0)
		ereport(ERROR, (errmsg("endpoint must not have a path")));
	if (hend == NULL)
		st->url = MemoryContextStrdup(cxt, psprintf("%s/", st->url));

	c->state = st;
	return st;
}

void
kinesis_consumer_close(KafkaConsumer *c)
{
	KinesisState *st = (KinesisState *) c->state;

	if (st == NULL)
		return;
	c->state = NULL;
	MemoryContextDelete(st->cxt);
}

static ShardIter *
find_iter(KinesisState *st, const char *shard)
{
	ListCell   *lc;

	foreach(lc, st->iters)
	{
		ShardIter  *si = lfirst(lc);

		if (strcmp(si->shard_id, shard) == 0)
			return si;
	}
	return NULL;
}

static void
drop_iter(KinesisState *st, const char *shard)
{
	ShardIter  *si = find_iter(st, shard);

	if (si)
	{
		st->iters = list_delete_ptr(st->iters, si);
		pfree(si->shard_id);
		pfree(si->iterator);
		pfree(si);
	}
}

static void
set_iter(KinesisState *st, const char *shard, const char *iterator)
{
	ShardIter  *si;
	MemoryContext old = MemoryContextSwitchTo(st->cxt);

	drop_iter(st, shard);
	si = palloc0(sizeof(ShardIter));
	si->shard_id = pstrdup(shard);
	si->iterator = pstrdup(iterator);
	si->fetched_at = GetCurrentTimestamp();
	st->iters = lappend(st->iters, si);
	MemoryContextSwitchTo(old);
}

/* ----------------------------------------------------------------
 * Polling
 * ---------------------------------------------------------------- */

static void
begin_tx(void)
{
	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
}

static void
end_tx(MemoryContext back)
{
	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();
	MemoryContextSwitchTo(back);
}

/* ListShards (all pages) and record new shards */
static void
list_shards(KafkaConsumer *c, KinesisState *st, MemoryContext pollcxt)
{
	char	   *next = NULL;
	StringInfoData shards;
	bool		first = true;

	initStringInfo(&shards);
	appendStringInfoChar(&shards, '[');
	do
	{
		StringInfoData body;
		long		status;
		Jsonb	   *jb;
		JsonbValue	v;

		initStringInfo(&body);
		appendStringInfoChar(&body, '{');
		if (next)
		{
			/* with NextToken the stream must not be named again */
			appendStringInfoString(&body, "\"NextToken\":");
			escape_json(&body, next);
		}
		else
			append_stream(&body, c);
		appendStringInfoChar(&body, '}');

		jb = kinesis_call(c, st, "ListShards", body.data, &status);
		if (status != 200)
			call_failed("ListShards", status, jb);
		if (getKeyJsonValueFromContainer(&jb->root, "Shards", 6, &v) != NULL &&
			v.type == jbvBinary)
		{
			char	   *arr = JsonbToCString(NULL, v.val.binary.data, -1);

			/* concatenate the page arrays: strip [ ] */
			if (strlen(arr) > 2)
			{
				if (!first)
					appendStringInfoChar(&shards, ',');
				appendBinaryStringInfo(&shards, arr + 1, strlen(arr) - 2);
				first = false;
			}
		}
		next = jget(jb, "NextToken");
	} while (next != NULL);
	appendStringInfoChar(&shards, ']');

	begin_tx();
	{
		Oid			types[2] = {INT8OID, JSONBOID};
		Datum		vals[2];

		vals[0] = Int64GetDatum(c->consumer_id);
		vals[1] = DirectFunctionCall1(jsonb_in, CStringGetDatum(shards.data));
		if (SPI_execute_with_args(
			"INSERT INTO public.pg_kafka_kinesis_shards "
			"(consumer_id, shard_id, parent_shard_id, adjacent_parent_shard_id) "
			"SELECT $1, s->>'ShardId', s->>'ParentShardId', s->>'AdjacentParentShardId' "
			"FROM jsonb_array_elements($2) s "
			"ON CONFLICT (consumer_id, shard_id) DO NOTHING",
			2, types, vals, NULL, false, 0) != SPI_OK_INSERT)
			elog(ERROR, "pg_kafka: could not record shards");
	}
	end_tx(pollcxt);
	st->listed_at = GetCurrentTimestamp();
}

static bool shard_finished = false;

typedef struct ReadableShard
{
	char	   *shard_id;
	char	   *last_sequence;
} ReadableShard;

/* Open shards whose parents are finished (or gone) */
static List *
readable_shards(KafkaConsumer *c, MemoryContext pollcxt)
{
	List	   *result = NIL;
	Oid			types[1] = {INT8OID};
	Datum		vals[1];

	begin_tx();
	vals[0] = Int64GetDatum(c->consumer_id);
	if (SPI_execute_with_args(
		"SELECT s.shard_id, s.last_sequence "
		"FROM public.pg_kafka_kinesis_shards s "
		"WHERE s.consumer_id = $1 AND NOT s.finished "
		"AND NOT EXISTS (SELECT 1 FROM public.pg_kafka_kinesis_shards p "
		"                WHERE p.consumer_id = s.consumer_id "
		"                AND p.shard_id IN (s.parent_shard_id, s.adjacent_parent_shard_id) "
		"                AND NOT p.finished) "
		"ORDER BY s.shard_id",
		1, types, vals, NULL, true, 0) != SPI_OK_SELECT)
		elog(ERROR, "pg_kafka: could not read shards");
	{
		MemoryContext old = MemoryContextSwitchTo(pollcxt);

		for (uint64 i = 0; i < SPI_processed; i++)
		{
			ReadableShard *rs = palloc(sizeof(ReadableShard));
			char	   *seq;

			rs->shard_id = pstrdup(SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1));
			seq = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2);
			rs->last_sequence = seq ? pstrdup(seq) : NULL;
			result = lappend(result, rs);
		}
		MemoryContextSwitchTo(old);
	}
	end_tx(pollcxt);
	return result;
}

/* GetShardIterator; returns false when throttled */
static bool
get_iterator(KafkaConsumer *c, KinesisState *st, ReadableShard *rs)
{
	StringInfoData body;
	long		status;
	Jsonb	   *jb;
	char	   *it;

	initStringInfo(&body);
	appendStringInfoChar(&body, '{');
	append_stream(&body, c);
	appendStringInfoString(&body, ",\"ShardId\":");
	escape_json(&body, rs->shard_id);
	if (rs->last_sequence)
	{
		appendStringInfoString(&body, ",\"ShardIteratorType\":\"AFTER_SEQUENCE_NUMBER\","
							   "\"StartingSequenceNumber\":");
		escape_json(&body, rs->last_sequence);
	}
	else
	{
		appendStringInfoString(&body, ",\"ShardIteratorType\":");
		escape_json(&body, c->iterator_type);
	}
	appendStringInfoChar(&body, '}');

	jb = kinesis_call(c, st, "GetShardIterator", body.data, &status);
	if (status != 200)
	{
		if (is_throttled(error_type(jb)))
			return false;
		call_failed("GetShardIterator", status, jb);
	}
	it = jget(jb, "ShardIterator");
	if (it == NULL)
		ereport(ERROR, (errmsg("GetShardIterator returned no iterator")));
	set_iter(st, rs->shard_id, it);
	return true;
}

/*
 * GetRecords for one shard and store the result.  Returns the number of
 * records stored, or -1 when throttled.
 */
static int64
read_shard(KafkaConsumer *c, KinesisState *st, ReadableShard *rs, int limit,
		   MemoryContext pollcxt)
{
	ShardIter  *si = find_iter(st, rs->shard_id);
	StringInfoData body;
	long		status;
	Jsonb	   *jb;
	char	   *next;
	int64		stored = 0;

	if (si && TimestampDifferenceExceeds(si->fetched_at, GetCurrentTimestamp(),
										 KINESIS_ITERATOR_TTL_S * 1000))
	{
		drop_iter(st, rs->shard_id);
		si = NULL;
	}
	if (si == NULL)
	{
		if (!get_iterator(c, st, rs))
			return -1;
		si = find_iter(st, rs->shard_id);
	}

	initStringInfo(&body);
	appendStringInfoString(&body, "{\"ShardIterator\":");
	escape_json(&body, si->iterator);
	appendStringInfo(&body, ",\"Limit\":%d}", limit);

	jb = kinesis_call(c, st, "GetRecords", body.data, &status);
	if (status != 200)
	{
		char	   *type = error_type(jb);

		if (strcmp(type, "ExpiredIteratorException") == 0)
		{
			drop_iter(st, rs->shard_id);
			return 0;
		}
		if (is_throttled(type))
			return -1;
		call_failed("GetRecords", status, jb);
	}
	next = jget(jb, "NextShardIterator");

	begin_tx();
	{
		Oid			types[4] = {INT8OID, TEXTOID, JSONBOID, BOOLOID};
		Datum		vals[4];

		vals[0] = Int64GetDatum(c->consumer_id);
		vals[1] = CStringGetTextDatum(rs->shard_id);
		vals[2] = JsonbPGetDatum(jb);
		vals[3] = BoolGetDatum(next == NULL);

		if (SPI_execute_with_args(
			"INSERT INTO public.pg_kafka_messages "
			"(consumer_id, topic_partition, msg_sequence, msg_key, payload, "
			" payload_raw, msg_timestamp) "
			"SELECT $1, $2, r->>'SequenceNumber', r->>'PartitionKey', p.j, "
			"       CASE WHEN p.j IS NULL THEN d.b END, "
			"       to_timestamp((r->>'ApproximateArrivalTimestamp')::float8) "
			"FROM jsonb_array_elements(coalesce($3->'Records', '[]')) WITH ORDINALITY e(r, n), "
			"     LATERAL (SELECT decode(r->>'Data', 'base64') AS b) d, "
			"     LATERAL (SELECT public.kafka_payload_to_jsonb(d.b) AS j) p "
			"ORDER BY e.n",
			3, types, vals, NULL, false, 0) != SPI_OK_INSERT)
			elog(ERROR, "pg_kafka: could not store records");
		stored = (int64) SPI_processed;

		if (SPI_execute_with_args(
			"UPDATE public.pg_kafka_kinesis_shards "
			"SET last_sequence = coalesce(($3->'Records'->-1)->>'SequenceNumber', last_sequence), "
			"    finished = $4, updated_at = now() "
			"WHERE consumer_id = $1 AND shard_id = $2",
			4, types, vals, NULL, false, 0) != SPI_OK_UPDATE)
			elog(ERROR, "pg_kafka: could not record the shard position");

		if (stored > 0)
		{
			Oid			stypes[2] = {INT8OID, INT8OID};
			Datum		svals[2];

			svals[0] = Int64GetDatum(c->consumer_id);
			svals[1] = Int64GetDatum(stored);
			SPI_execute_with_args(
				"INSERT INTO public.pg_kafka_stats AS s "
				"(consumer_id, messages_consumed, last_consumed_at, worker_pid) "
				"VALUES ($1, $2, now(), pg_backend_pid()) "
				"ON CONFLICT (consumer_id) DO UPDATE "
				"SET messages_consumed = s.messages_consumed + EXCLUDED.messages_consumed, "
				"    last_consumed_at = EXCLUDED.last_consumed_at, last_error = NULL, "
				"    worker_pid = EXCLUDED.worker_pid",
				2, stypes, svals, NULL, false, 0);
		}
	}
	end_tx(pollcxt);

	if (next)
		set_iter(st, rs->shard_id, next);
	else
	{
		drop_iter(st, rs->shard_id);
		shard_finished = true;
	}
	return stored;
}

void
kinesis_consumer_poll(KafkaConsumer *c)
{
	MemoryContext pollcxt = CurrentMemoryContext;
	KinesisState *st = kinesis_state(c);
	List	   *shards;
	ListCell   *lc;
	int			budget = c->batch_size;

	shard_finished = false;

	if (st->listed_at == 0 ||
		TimestampDifferenceExceeds(st->listed_at, GetCurrentTimestamp(),
								   KINESIS_LIST_INTERVAL_S * 1000))
		list_shards(c, st, pollcxt);

	shards = readable_shards(c, pollcxt);
	foreach(lc, shards)
	{
		int64		n;

		if (budget <= 0)
			break;
		n = read_shard(c, st, lfirst(lc), Min(budget, 10000), pollcxt);
		if (n < 0)
			break;				/* throttled: try again next poll */
		budget -= (int) n;
	}

	/* A finished shard may have children we have not listed yet */
	if (shard_finished)
		st->listed_at = 0;
}

#else							/* !USE_LIBCURL */

bool
kinesis_client_available(void)
{
	return false;
}

void
kinesis_consumer_poll(KafkaConsumer *c)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("this server was built without libcurl, which Kinesis consumers need")));
}

void
kinesis_consumer_close(KafkaConsumer *c)
{
	c->state = NULL;
}

#endif							/* USE_LIBCURL && USE_OPENSSL */
