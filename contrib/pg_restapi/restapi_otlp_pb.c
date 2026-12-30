/*-------------------------------------------------------------------------
 *
 * restapi_otlp_pb.c
 *	  OTLP/HTTP protobuf support for the pg_restapi OTLP receiver.
 *
 *	  otlp_pb_traces_to_json() decodes a binary ExportTraceServiceRequest
 *	  (opentelemetry/proto/collector/trace/v1/trace_service.proto) into the
 *	  OTLP/JSON form defined by the OTLP specification, so that the same SQL
 *	  ingest function handles both encodings:
 *
 *	    - trace/span ids become lower-case hex strings,
 *	    - 64-bit integers (timestamps, intValue) become decimal strings,
 *	    - enums (kind, status code) stay numbers,
 *	    - bytesValue becomes base64,
 *	    - field names are lowerCamelCase.
 *
 *	  The decoder is a small hand-written protobuf reader for exactly the
 *	  messages above; unknown fields are skipped, as protobuf requires.
 *	  Errors (truncated or malformed input, groups, invalid strings, nesting
 *	  too deep) are reported as a message, never thrown, because the caller
 *	  runs outside a transaction.
 *
 *	  otlp_pb_status() encodes a google.rpc.Status for error responses.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_otlp_pb.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include <math.h>

#include "common/base64.h"
#include "common/shortest_dec.h"
#include "lib/stringinfo.h"
#include "mb/pg_wchar.h"
#include "utils/json.h"

#include "pg_restapi.h"

/* protobuf wire types */
#define WT_VARINT	0
#define WT_I64		1
#define WT_LEN		2
#define WT_I32		5

/* AnyValue nesting limit (arrays / kvlists inside each other) */
#define OTLP_PB_MAX_DEPTH	32

typedef struct PbReader
{
	const uint8 *p;
	const uint8 *end;
} PbReader;

typedef struct PbCtx
{
	StringInfo	out;
	size_t		max_out;		/* fail once the JSON grows beyond this */
	const char *err;			/* first error, static string */
} PbCtx;

#define FAIL(ctx, msg)	do { if ((ctx)->err == NULL) (ctx)->err = (msg); return false; } while (0)

/* ---------------------------------------------------------------- */
/* Low-level reading                                                */
/* ---------------------------------------------------------------- */

static bool
pb_varint(PbCtx *ctx, PbReader *r, uint64 *v)
{
	uint64		result = 0;
	int			shift = 0;

	while (r->p < r->end)
	{
		uint8		b = *r->p++;

		if (shift == 63 && (b & 0x7e) != 0)
			FAIL(ctx, "varint overflows 64 bits");
		result |= (uint64) (b & 0x7f) << shift;
		if ((b & 0x80) == 0)
		{
			*v = result;
			return true;
		}
		shift += 7;
		if (shift > 63)
			FAIL(ctx, "varint too long");
	}
	FAIL(ctx, "truncated varint");
}

static bool
pb_fixed(PbCtx *ctx, PbReader *r, int nbytes, uint64 *v)
{
	uint64		result = 0;

	if (r->end - r->p < nbytes)
		FAIL(ctx, "truncated fixed-width field");
	for (int i = 0; i < nbytes; i++)
		result |= (uint64) r->p[i] << (8 * i);
	r->p += nbytes;
	*v = result;
	return true;
}

/* Read a field key.  Returns false at end of input (ctx->err unset) or on error. */
static bool
pb_key(PbCtx *ctx, PbReader *r, uint32 *field, int *wt)
{
	uint64		key;

	if (r->p >= r->end)
		return false;
	if (!pb_varint(ctx, r, &key))
		return false;
	*field = (uint32) (key >> 3);
	*wt = (int) (key & 7);
	if (*field == 0 || key >> 3 > 0x1fffffff)
		FAIL(ctx, "invalid field number");
	return true;
}

/* Read a length-delimited payload into sub. */
static bool
pb_len(PbCtx *ctx, PbReader *r, PbReader *sub)
{
	uint64		len;

	if (!pb_varint(ctx, r, &len))
		return false;
	if (len > (uint64) (r->end - r->p))
		FAIL(ctx, "length-delimited field exceeds message");
	sub->p = r->p;
	sub->end = r->p + len;
	r->p += len;
	return true;
}

static bool
pb_skip(PbCtx *ctx, PbReader *r, int wt)
{
	uint64		v;
	PbReader	sub;

	switch (wt)
	{
		case WT_VARINT:
			return pb_varint(ctx, r, &v);
		case WT_I64:
			return pb_fixed(ctx, r, 8, &v);
		case WT_LEN:
			return pb_len(ctx, r, &sub);
		case WT_I32:
			return pb_fixed(ctx, r, 4, &v);
		default:
			FAIL(ctx, "unsupported protobuf wire type (groups are not allowed)");
	}
}

#define EXPECT_WT(ctx, wt, want) \
	do { if ((wt) != (want)) FAIL(ctx, "unexpected wire type for a known field"); } while (0)

/* ---------------------------------------------------------------- */
/* JSON output helpers                                              */
/* ---------------------------------------------------------------- */

static bool
check_size(PbCtx *ctx)
{
	if ((size_t) ctx->out->len > ctx->max_out)
		FAIL(ctx, "decoded request is too large");
	return true;
}

/* Comma handling for object members */
static void
member(StringInfo s, bool *first, const char *name)
{
	if (!*first)
		appendStringInfoChar(s, ',');
	*first = false;
	appendStringInfoChar(s, '"');
	appendStringInfoString(s, name);
	appendStringInfoString(s, "\":");
}

/* A protobuf string as a JSON string; must be valid UTF-8 without NULs. */
static bool
json_pb_string(PbCtx *ctx, StringInfo s, const PbReader *v)
{
	int			len = (int) (v->end - v->p);
	char	   *tmp;

	if (memchr(v->p, '\0', len) != NULL)
		FAIL(ctx, "string field contains a NUL byte");
	if (pg_encoding_verifymbstr(PG_UTF8, (const char *) v->p, len) != len)
		FAIL(ctx, "string field is not valid UTF-8");
	tmp = pnstrdup((const char *) v->p, len);
	escape_json(s, tmp);
	pfree(tmp);
	return true;
}

static void
json_hex(StringInfo s, const PbReader *v)
{
	static const char hexd[] = "0123456789abcdef";

	appendStringInfoChar(s, '"');
	for (const uint8 *p = v->p; p < v->end; p++)
	{
		appendStringInfoChar(s, hexd[*p >> 4]);
		appendStringInfoChar(s, hexd[*p & 15]);
	}
	appendStringInfoChar(s, '"');
}

static bool
json_base64(PbCtx *ctx, StringInfo s, const PbReader *v)
{
	int			len = (int) (v->end - v->p);
	int			enclen = pg_b64_enc_len(len);
	char	   *buf = palloc(enclen + 1);
	int			n;

	n = pg_b64_encode(v->p, len, buf, enclen);
	if (n < 0)
	{
		pfree(buf);
		FAIL(ctx, "could not base64-encode bytes value");
	}
	appendStringInfoChar(s, '"');
	appendBinaryStringInfo(s, buf, n);
	appendStringInfoChar(s, '"');
	pfree(buf);
	return true;
}

static void
json_u64str(StringInfo s, uint64 v)
{
	appendStringInfo(s, "\"" UINT64_FORMAT "\"", v);
}

/* ---------------------------------------------------------------- */
/* Message decoders                                                 */
/* ---------------------------------------------------------------- */

static bool dec_keyvalue(PbCtx *ctx, PbReader *r, int depth);
static bool dec_anyvalue(PbCtx *ctx, PbReader *r, int depth);

/* repeated KeyValue/AnyValue list wrapper: ArrayValue{1: values}, KeyValueList{1: values} */
static bool
dec_list(PbCtx *ctx, PbReader *r, int depth, bool kv)
{
	StringInfo	s = ctx->out;
	bool		first = true;
	uint32		f;
	int			wt;

	appendStringInfoString(s, "{\"values\":[");
	while (pb_key(ctx, r, &f, &wt))
	{
		if (f == 1)
		{
			PbReader	sub;

			EXPECT_WT(ctx, wt, WT_LEN);
			if (!pb_len(ctx, r, &sub))
				return false;
			if (!first)
				appendStringInfoChar(s, ',');
			first = false;
			if (!(kv ? dec_keyvalue(ctx, &sub, depth) : dec_anyvalue(ctx, &sub, depth)))
				return false;
		}
		else if (!pb_skip(ctx, r, wt))
			return false;
	}
	if (ctx->err)
		return false;
	appendStringInfoString(s, "]}");
	return check_size(ctx);
}

/* AnyValue: oneof string(1) bool(2) int(3) double(4) array(5) kvlist(6) bytes(7) */
static bool
dec_anyvalue(PbCtx *ctx, PbReader *r, int depth)
{
	StringInfo	s = ctx->out;
	uint32		f;
	int			wt;
	int			start = s->len;
	bool		have = false;

	if (depth > OTLP_PB_MAX_DEPTH)
		FAIL(ctx, "attribute values are nested too deeply");

	appendStringInfoChar(s, '{');
	while (pb_key(ctx, r, &f, &wt))
	{
		uint64		v;
		PbReader	sub;

		if (f < 1 || f > 7)
		{
			if (!pb_skip(ctx, r, wt))
				return false;
			continue;
		}

		/* oneof: the last value on the wire wins */
		if (have)
		{
			s->len = start + 1;
			s->data[s->len] = '\0';
		}
		have = true;

		switch (f)
		{
			case 1:
				EXPECT_WT(ctx, wt, WT_LEN);
				if (!pb_len(ctx, r, &sub))
					return false;
				appendStringInfoString(s, "\"stringValue\":");
				if (!json_pb_string(ctx, s, &sub))
					return false;
				break;
			case 2:
				EXPECT_WT(ctx, wt, WT_VARINT);
				if (!pb_varint(ctx, r, &v))
					return false;
				appendStringInfo(s, "\"boolValue\":%s", v ? "true" : "false");
				break;
			case 3:
				EXPECT_WT(ctx, wt, WT_VARINT);
				if (!pb_varint(ctx, r, &v))
					return false;
				appendStringInfo(s, "\"intValue\":\"" INT64_FORMAT "\"", (int64) v);
				break;
			case 4:
				{
					double		d;

					EXPECT_WT(ctx, wt, WT_I64);
					if (!pb_fixed(ctx, r, 8, &v))
						return false;
					memcpy(&d, &v, sizeof(d));
					appendStringInfoString(s, "\"doubleValue\":");
					if (isnan(d))
						appendStringInfoString(s, "\"NaN\"");
					else if (isinf(d))
						appendStringInfoString(s, d > 0 ? "\"Infinity\"" : "\"-Infinity\"");
					else
					{
						/* shortest round-trip form, as float8out() */
						char		dbuf[DOUBLE_SHORTEST_DECIMAL_LEN];

						(void) double_to_shortest_decimal_buf(d, dbuf);
						appendStringInfoString(s, dbuf);
					}
					break;
				}
			case 5:
			case 6:
				EXPECT_WT(ctx, wt, WT_LEN);
				if (!pb_len(ctx, r, &sub))
					return false;
				appendStringInfoString(s, f == 5 ? "\"arrayValue\":" : "\"kvlistValue\":");
				if (!dec_list(ctx, &sub, depth + 1, f == 6))
					return false;
				break;
			case 7:
				EXPECT_WT(ctx, wt, WT_LEN);
				if (!pb_len(ctx, r, &sub))
					return false;
				appendStringInfoString(s, "\"bytesValue\":");
				if (!json_base64(ctx, s, &sub))
					return false;
				break;
		}
	}
	if (ctx->err)
		return false;
	appendStringInfoChar(s, '}');
	return check_size(ctx);
}

/* KeyValue: key(1) value(2) */
static bool
dec_keyvalue(PbCtx *ctx, PbReader *r, int depth)
{
	StringInfo	s = ctx->out;
	PbReader	key = {NULL, NULL};
	PbReader	val = {NULL, NULL};
	bool		have_val = false;
	uint32		f;
	int			wt;

	while (pb_key(ctx, r, &f, &wt))
	{
		if (f == 1 || f == 2)
		{
			EXPECT_WT(ctx, wt, WT_LEN);
			if (!pb_len(ctx, r, f == 1 ? &key : &val))
				return false;
			if (f == 2)
				have_val = true;
		}
		else if (!pb_skip(ctx, r, wt))
			return false;
	}
	if (ctx->err)
		return false;

	appendStringInfoString(s, "{\"key\":");
	if (key.p == NULL)
		appendStringInfoString(s, "\"\"");
	else if (!json_pb_string(ctx, s, &key))
		return false;
	if (have_val)
	{
		appendStringInfoString(s, ",\"value\":");
		if (!dec_anyvalue(ctx, &val, depth + 1))
			return false;
	}
	appendStringInfoChar(s, '}');
	return true;
}

/*
 * Field-dispatch table entry for the simple scalar/string/bytes/repeated
 * fields shared by most messages.
 */
typedef enum
{
	K_STRING,					/* string */
	K_HEX,						/* bytes as hex (ids) */
	K_U32,						/* uint32 varint as number */
	K_ENUM,						/* int32 varint as number */
	K_FIXED64,					/* fixed64 as decimal string */
	K_FIXED32,					/* fixed32 as number */
	K_ATTRS,					/* repeated KeyValue */
} FieldKind;

typedef struct FieldSpec
{
	uint32		num;
	const char *name;
	FieldKind	kind;
} FieldSpec;

/*
 * Decode one scalar/attribute field per spec.  Repeated KeyValue fields
 * are collected into attrs (a separate buffer) so their entries may be
 * interleaved with other fields on the wire.
 */
static bool
dec_simple(PbCtx *ctx, PbReader *r, const FieldSpec *fs, int wt,
		   StringInfo obj, bool *first, StringInfo attrs)
{
	uint64		v;
	PbReader	sub;

	switch (fs->kind)
	{
		case K_STRING:
			EXPECT_WT(ctx, wt, WT_LEN);
			if (!pb_len(ctx, r, &sub))
				return false;
			member(obj, first, fs->name);
			return json_pb_string(ctx, obj, &sub);
		case K_HEX:
			EXPECT_WT(ctx, wt, WT_LEN);
			if (!pb_len(ctx, r, &sub))
				return false;
			if (sub.p == sub.end)
				return true;	/* empty id = absent */
			member(obj, first, fs->name);
			json_hex(obj, &sub);
			return true;
		case K_U32:
			EXPECT_WT(ctx, wt, WT_VARINT);
			if (!pb_varint(ctx, r, &v))
				return false;
			member(obj, first, fs->name);
			appendStringInfo(obj, "%u", (uint32) v);
			return true;
		case K_ENUM:
			EXPECT_WT(ctx, wt, WT_VARINT);
			if (!pb_varint(ctx, r, &v))
				return false;
			member(obj, first, fs->name);
			appendStringInfo(obj, "%d", (int32) v);
			return true;
		case K_FIXED64:
			EXPECT_WT(ctx, wt, WT_I64);
			if (!pb_fixed(ctx, r, 8, &v))
				return false;
			member(obj, first, fs->name);
			json_u64str(obj, v);
			return true;
		case K_FIXED32:
			EXPECT_WT(ctx, wt, WT_I32);
			if (!pb_fixed(ctx, r, 4, &v))
				return false;
			member(obj, first, fs->name);
			appendStringInfo(obj, "%u", (uint32) v);
			return true;
		case K_ATTRS:
			{
				StringInfo	save = ctx->out;
				bool		ok;

				EXPECT_WT(ctx, wt, WT_LEN);
				if (!pb_len(ctx, r, &sub))
					return false;
				if (attrs->len > 0)
					appendStringInfoChar(attrs, ',');
				ctx->out = attrs;
				ok = dec_keyvalue(ctx, &sub, 0);
				ctx->out = save;
				return ok;
			}
	}
	return false;
}

static const FieldSpec *
find_spec(const FieldSpec *specs, uint32 num)
{
	for (; specs->name != NULL; specs++)
		if (specs->num == num)
			return specs;
	return NULL;
}

/*
 * Generic decoder for messages made only of simple fields plus at most one
 * repeated-KeyValue field (named by attrs_name) and optional sub-messages
 * handled by the callback.
 */
typedef bool (*SubMsgFn) (PbCtx *ctx, uint32 field, PbReader *sub,
						  StringInfo *bufs, void *arg);

static bool
dec_message(PbCtx *ctx, PbReader *r, const FieldSpec *specs,
			SubMsgFn submsg, StringInfo *bufs, void *arg,
			StringInfo obj, bool *first)
{
	StringInfoData attrs;
	const char *attrs_name = NULL;
	uint32		f;
	int			wt;

	initStringInfo(&attrs);
	while (pb_key(ctx, r, &f, &wt))
	{
		const FieldSpec *fs = find_spec(specs, f);

		if (fs)
		{
			if (fs->kind == K_ATTRS)
				attrs_name = fs->name;
			if (!dec_simple(ctx, r, fs, wt, obj, first, &attrs))
				return false;
		}
		else if (submsg && wt == WT_LEN)
		{
			PbReader	sub;

			if (!pb_len(ctx, r, &sub))
				return false;
			/* returns false for unknown sub-messages, which are skipped */
			(void) submsg(ctx, f, &sub, bufs, arg);
			if (ctx->err)
				return false;
		}
		else if (!pb_skip(ctx, r, wt))
			return false;
		if (!check_size(ctx) || (size_t) attrs.len > ctx->max_out)
			FAIL(ctx, "decoded request is too large");
	}
	if (ctx->err)
		return false;
	if (attrs_name)
	{
		member(obj, first, attrs_name);
		appendStringInfoChar(obj, '[');
		appendBinaryStringInfo(obj, attrs.data, attrs.len);
		appendStringInfoChar(obj, ']');
	}
	pfree(attrs.data);
	return true;
}

/* Decode a whole sub-message into a fresh JSON object appended to dst. */
static bool
dec_object(PbCtx *ctx, PbReader *r, const FieldSpec *specs,
		   SubMsgFn submsg, StringInfo *bufs, int nbufs,
		   const char *const *bufnames, void *arg, StringInfo dst)
{
	StringInfoData obj;
	StringInfo	save = ctx->out;
	bool		first = true;
	bool		ok;

	initStringInfo(&obj);
	appendStringInfoChar(&obj, '{');
	ctx->out = &obj;
	for (int i = 0; i < nbufs; i++)
		resetStringInfo(bufs[i]);
	ok = dec_message(ctx, r, specs, submsg, bufs, arg, &obj, &first);
	ctx->out = save;
	if (!ok)
		return false;
	for (int i = 0; i < nbufs; i++)
	{
		if (bufnames[i][0] == '*')
		{
			/* singular sub-message: bufs[i] already holds the object */
			if (bufs[i]->len == 0)
				continue;
			member(&obj, &first, bufnames[i] + 1);
			appendBinaryStringInfo(&obj, bufs[i]->data, bufs[i]->len);
		}
		else
		{
			member(&obj, &first, bufnames[i]);
			appendStringInfoChar(&obj, '[');
			appendBinaryStringInfo(&obj, bufs[i]->data, bufs[i]->len);
			appendStringInfoChar(&obj, ']');
		}
	}
	appendStringInfoChar(&obj, '}');
	appendBinaryStringInfo(dst, obj.data, obj.len);
	pfree(obj.data);
	if ((size_t) dst->len > ctx->max_out)
		FAIL(ctx, "decoded request is too large");
	return true;
}

static void
list_sep(StringInfo buf)
{
	if (buf->len > 0)
		appendStringInfoChar(buf, ',');
}

/* --- schemas --- */

static const FieldSpec resource_spec[] = {
	{1, "attributes", K_ATTRS},
	{2, "droppedAttributesCount", K_U32},
	{0, NULL, 0}
};

static const FieldSpec scope_spec[] = {
	{1, "name", K_STRING},
	{2, "version", K_STRING},
	{3, "attributes", K_ATTRS},
	{4, "droppedAttributesCount", K_U32},
	{0, NULL, 0}
};

static const FieldSpec event_spec[] = {
	{1, "timeUnixNano", K_FIXED64},
	{2, "name", K_STRING},
	{3, "attributes", K_ATTRS},
	{4, "droppedAttributesCount", K_U32},
	{0, NULL, 0}
};

static const FieldSpec link_spec[] = {
	{1, "traceId", K_HEX},
	{2, "spanId", K_HEX},
	{3, "traceState", K_STRING},
	{4, "attributes", K_ATTRS},
	{5, "droppedAttributesCount", K_U32},
	{6, "flags", K_FIXED32},
	{0, NULL, 0}
};

static const FieldSpec status_spec[] = {
	{2, "message", K_STRING},
	{3, "code", K_ENUM},
	{0, NULL, 0}
};

static const FieldSpec span_spec[] = {
	{1, "traceId", K_HEX},
	{2, "spanId", K_HEX},
	{3, "traceState", K_STRING},
	{4, "parentSpanId", K_HEX},
	{5, "name", K_STRING},
	{6, "kind", K_ENUM},
	{7, "startTimeUnixNano", K_FIXED64},
	{8, "endTimeUnixNano", K_FIXED64},
	{9, "attributes", K_ATTRS},
	{10, "droppedAttributesCount", K_U32},
	{12, "droppedEventsCount", K_U32},
	{14, "droppedLinksCount", K_U32},
	{16, "flags", K_FIXED32},
	{0, NULL, 0}
};

static const FieldSpec schema_url_spec[] = {
	{3, "schemaUrl", K_STRING},
	{0, NULL, 0}
};

static const FieldSpec empty_spec[] = {
	{0, NULL, 0}
};

/* Span sub-messages: events(11) links(13) status(15) -> bufs[0..2] */
static bool
span_sub(PbCtx *ctx, uint32 f, PbReader *sub, StringInfo *bufs, void *arg)
{
	switch (f)
	{
		case 11:
			list_sep(bufs[0]);
			return dec_object(ctx, sub, event_spec, NULL, NULL, 0, NULL, NULL, bufs[0]);
		case 13:
			list_sep(bufs[1]);
			return dec_object(ctx, sub, link_spec, NULL, NULL, 0, NULL, NULL, bufs[1]);
		case 15:
			resetStringInfo(bufs[2]);
			return dec_object(ctx, sub, status_spec, NULL, NULL, 0, NULL, NULL, bufs[2]);
	}
	return false;
}

/* ScopeSpans: scope(1) spans(2) -> bufs[0]=scope object, bufs[1]=spans list */
static bool
scopespans_sub(PbCtx *ctx, uint32 f, PbReader *sub, StringInfo *bufs, void *arg)
{
	StringInfo *spanbufs = (StringInfo *) arg;
	static const char *const span_names[] = {"events", "links", "*status"};

	switch (f)
	{
		case 1:
			resetStringInfo(bufs[0]);
			return dec_object(ctx, sub, scope_spec, NULL, NULL, 0, NULL, NULL, bufs[0]);
		case 2:
			list_sep(bufs[1]);
			return dec_object(ctx, sub, span_spec, span_sub, spanbufs, 3,
							  span_names, NULL, bufs[1]);
	}
	return false;
}

typedef struct RsArg
{
	StringInfo *ssbufs;			/* scope + spans buffers for ScopeSpans */
	StringInfo *spanbufs;		/* events/links/status buffers for Span */
} RsArg;

/* ResourceSpans: resource(1) scope_spans(2) -> bufs[0]=resource, bufs[1]=list */
static bool
resourcespans_sub(PbCtx *ctx, uint32 f, PbReader *sub, StringInfo *bufs, void *arg)
{
	RsArg	   *a = (RsArg *) arg;
	static const char *const ss_names[] = {"*scope", "spans"};

	switch (f)
	{
		case 1:
			resetStringInfo(bufs[0]);
			return dec_object(ctx, sub, resource_spec, NULL, NULL, 0, NULL, NULL, bufs[0]);
		case 2:
			list_sep(bufs[1]);
			return dec_object(ctx, sub, schema_url_spec, scopespans_sub, a->ssbufs, 2,
							  ss_names, a->spanbufs, bufs[1]);
	}
	return false;
}

/* ExportTraceServiceRequest: resource_spans(1) -> bufs[0] */
static bool
request_sub(PbCtx *ctx, uint32 f, PbReader *sub, StringInfo *bufs, void *arg)
{
	RsArg	   *a = (RsArg *) arg;
	static const char *const rs_names[] = {"*resource", "scopeSpans"};
	StringInfo	rsbufs[2];
	bool		ok;

	if (f != 1)
		return false;
	rsbufs[0] = makeStringInfo();
	rsbufs[1] = makeStringInfo();
	list_sep(bufs[0]);
	ok = dec_object(ctx, sub, schema_url_spec, resourcespans_sub, rsbufs, 2,
					rs_names, a, bufs[0]);
	pfree(rsbufs[0]->data);
	pfree(rsbufs[1]->data);
	return ok;
}

/* ----------------------------------------------------------------
 * otlp_pb_traces_to_json
 *
 * Decode a binary ExportTraceServiceRequest into OTLP/JSON.  Returns NULL
 * and sets *errmsg (static string) on malformed input.  max_out bounds
 * the size of the JSON produced.
 * ---------------------------------------------------------------- */
char *
otlp_pb_traces_to_json(const char *buf, int len, size_t max_out,
					   int *out_len, const char **errmsg)
{
	PbCtx		ctx;
	PbReader	r;
	StringInfoData out;
	StringInfo	reqbufs[1];
	StringInfo	ssbufs[2];
	StringInfo	spanbufs[3];
	RsArg		a;
	static const char *const req_names[] = {"resourceSpans"};
	bool		ok;

	/*
	 * Each nesting level has its own child buffers.  Siblings at one level
	 * reuse them: a child is fully emitted into its parent before the next
	 * sibling starts, and dec_object() resets them on entry.
	 */
	initStringInfo(&out);
	ctx.out = &out;
	ctx.max_out = max_out;
	ctx.err = NULL;
	r.p = (const uint8 *) buf;
	r.end = (const uint8 *) buf + len;

	reqbufs[0] = makeStringInfo();
	for (int i = 0; i < 2; i++)
		ssbufs[i] = makeStringInfo();
	for (int i = 0; i < 3; i++)
		spanbufs[i] = makeStringInfo();
	a.ssbufs = ssbufs;
	a.spanbufs = spanbufs;

	ok = dec_object(&ctx, &r, empty_spec, request_sub, reqbufs, 1,
					req_names, &a, &out);
	if (!ok)
	{
		*errmsg = ctx.err ? ctx.err : "malformed protobuf message";
		return NULL;
	}
	*out_len = out.len;
	return out.data;
}

/* ----------------------------------------------------------------
 * otlp_pb_status
 *
 * Encode google.rpc.Status {code = 1 (int32), message = 2 (string)}.
 * ---------------------------------------------------------------- */
static void
put_varint(StringInfo s, uint64 v)
{
	while (v >= 0x80)
	{
		appendStringInfoChar(s, (char) ((v & 0x7f) | 0x80));
		v >>= 7;
	}
	appendStringInfoChar(s, (char) v);
}

char *
otlp_pb_status(int grpc_code, const char *message, int *out_len)
{
	StringInfoData s;
	size_t		mlen = message ? strlen(message) : 0;

	initStringInfo(&s);
	if (grpc_code != 0)
	{
		appendStringInfoChar(&s, 0x08);
		put_varint(&s, (uint64) (int64) grpc_code);
	}
	if (mlen > 0)
	{
		appendStringInfoChar(&s, 0x12);
		put_varint(&s, mlen);
		appendBinaryStringInfo(&s, message, mlen);
	}
	*out_len = s.len;
	return s.data;
}
