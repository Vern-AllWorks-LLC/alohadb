/*-------------------------------------------------------------------------
 *
 * llm_client.c
 *	  LLM API client for pg_nl2sql, and the general pg_llm_complete().
 *
 *	  One synchronous HTTPS call (libcurl) to the endpoint configured in
 *	  pg_nl2sql.endpoint, in one of three request formats
 *	  (pg_nl2sql.api_format):
 *
 *	    anthropic  POST /v1/messages (x-api-key, anthropic-version).  The
 *	               reply is the concatenation of the "text" content blocks
 *	               (thinking blocks are skipped).  stop_reason "refusal"
 *	               and "max_tokens" raise errors instead of returning a
 *	               partial answer.  A JSON Schema goes in
 *	               output_config.format; effort in output_config.effort.
 *	    openai     POST .../chat/completions (Bearer); choices[0].message.
 *	               content; finish_reason "length" raises an error.  A JSON
 *	               Schema goes in response_format.
 *	    generic    {"model", "prompt", "system", "max_tokens"}; the reply is
 *	               the first top-level "text"/"content"/"response"/"output"
 *	               string.
 *
 *	  Responses are parsed as jsonb.  The call can be cancelled
 *	  (statement_timeout, pg_cancel_backend) while it waits.
 *
 * Copyright (c) 2026, AlohaDB
 *
 * IDENTIFICATION
 *	  contrib/pg_nl2sql/llm_client.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include <curl/curl.h>

#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/jsonb.h"

#include "pg_nl2sql.h"

PG_FUNCTION_INFO_V1(pg_llm_complete);

typedef struct CurlBuf
{
	StringInfoData buf;
	bool		overflow;
} CurlBuf;

static size_t
write_cb(void *contents, size_t size, size_t nmemb, void *userp)
{
	size_t		n = size * nmemb;
	CurlBuf    *b = (CurlBuf *) userp;

	if (b->overflow || (size_t) b->buf.len + n > NL2SQL_MAX_RESPONSE_LEN)
	{
		b->overflow = true;
		return n;
	}
	appendBinaryStringInfo(&b->buf, contents, (int) n);
	return n;
}

/* Abort the transfer when a cancel or termination request arrives. */
static int
progress_cb(void *clientp, curl_off_t dltotal, curl_off_t dlnow,
			curl_off_t ultotal, curl_off_t ulnow)
{
	return (InterruptPending && (QueryCancelPending || ProcDiePending)) ? 1 : 0;
}

static int
effective_format(const char *endpoint)
{
	if (nl2sql_api_format != NL2SQL_API_AUTO)
		return nl2sql_api_format;
	if (strstr(endpoint, "anthropic.com") != NULL ||
		strstr(endpoint, "/v1/messages") != NULL)
		return NL2SQL_API_ANTHROPIC;
	if (strstr(endpoint, "openai.com") != NULL ||
		strstr(endpoint, "/chat/completions") != NULL)
		return NL2SQL_API_OPENAI;
	return NL2SQL_API_GENERIC;
}

/* Models that accept the server-side refusal fallback ("fallbacks": "default"). */
static bool
anthropic_supports_fallbacks(const char *model)
{
	static const char *const prefixes[] = {
		"claude-opus-5-5", "claude-opus-5", "claude-fable-5", "claude-sonnet-5-5", NULL
	};

	for (int i = 0; prefixes[i]; i++)
		if (strncmp(model, prefixes[i], strlen(prefixes[i])) == 0)
			return true;
	return false;
}

/* ---------------------------------------------------------------- */
/* jsonb navigation helpers                                         */
/* ---------------------------------------------------------------- */

static JsonbValue *
jb_key(JsonbContainer *c, const char *key)
{
	JsonbValue	k;

	if (c == NULL || !JsonContainerIsObject(c))
		return NULL;
	k.type = jbvString;
	k.val.string.val = (char *) key;
	k.val.string.len = strlen(key);
	return findJsonbValueFromContainer(c, JB_FOBJECT, &k);
}

static JsonbContainer *
jb_container(JsonbValue *v)
{
	return (v && v->type == jbvBinary) ? v->val.binary.data : NULL;
}

static char *
jb_cstring(JsonbValue *v)
{
	if (v == NULL || v->type != jbvString)
		return NULL;
	return pnstrdup(v->val.string.val, v->val.string.len);
}

/* ---------------------------------------------------------------- */

static void
append_json_member(StringInfo s, const char *name, const char *value)
{
	appendStringInfoChar(s, ',');
	escape_json(s, name);
	appendStringInfoChar(s, ':');
	escape_json(s, value);
}

static char *
build_body(int fmt, const char *prompt, const char *system, int max_tokens,
		   const char *model, const char *json_schema, const char *effort)
{
	StringInfoData s;

	initStringInfo(&s);
	appendStringInfoString(&s, "{\"model\":");
	escape_json(&s, model);
	appendStringInfo(&s, ",\"max_tokens\":%d", max_tokens);

	switch (fmt)
	{
		case NL2SQL_API_ANTHROPIC:
			if (system)
				append_json_member(&s, "system", system);
			appendStringInfoString(&s, ",\"messages\":[{\"role\":\"user\",\"content\":");
			escape_json(&s, prompt);
			appendStringInfoString(&s, "}]");
			if (json_schema || effort)
			{
				appendStringInfoString(&s, ",\"output_config\":{");
				if (effort)
				{
					appendStringInfoString(&s, "\"effort\":");
					escape_json(&s, effort);
				}
				if (json_schema)
					appendStringInfo(&s, "%s\"format\":{\"type\":\"json_schema\",\"schema\":%s}",
									 effort ? "," : "", json_schema);
				appendStringInfoChar(&s, '}');
			}
			if (anthropic_supports_fallbacks(model))
				appendStringInfoString(&s, ",\"fallbacks\":\"default\"");
			break;

		case NL2SQL_API_OPENAI:
			appendStringInfoString(&s, ",\"messages\":[");
			if (system)
			{
				appendStringInfoString(&s, "{\"role\":\"system\",\"content\":");
				escape_json(&s, system);
				appendStringInfoString(&s, "},");
			}
			appendStringInfoString(&s, "{\"role\":\"user\",\"content\":");
			escape_json(&s, prompt);
			appendStringInfoString(&s, "}]");
			if (json_schema)
				appendStringInfo(&s, ",\"response_format\":{\"type\":\"json_schema\","
								 "\"json_schema\":{\"name\":\"output\",\"schema\":%s}}",
								 json_schema);
			break;

		default:
			append_json_member(&s, "prompt", prompt);
			if (system)
				append_json_member(&s, "system", system);
			break;
	}
	appendStringInfoChar(&s, '}');
	return s.data;
}

static char *
parse_reply(int fmt, const char *body)
{
	Jsonb	   *jb;
	JsonbContainer *root;
	JsonbValue *v;

	jb = DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum(body)));
	root = &jb->root;

	if (fmt == NL2SQL_API_ANTHROPIC)
	{
		char	   *stop = jb_cstring(jb_key(root, "stop_reason"));
		JsonbContainer *content = jb_container(jb_key(root, "content"));
		StringInfoData out;
		JsonbIterator *it;
		JsonbValue	elem;
		JsonbIteratorToken tok;

		if (stop && strcmp(stop, "refusal") == 0)
		{
			JsonbContainer *sd = jb_container(jb_key(root, "stop_details"));
			char	   *cat = jb_cstring(jb_key(sd, "category"));

			ereport(ERROR,
					(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
					 errmsg("LLM declined the request (stop_reason \"refusal\"%s%s)",
							cat ? ", category " : "", cat ? cat : "")));
		}
		if (stop && strcmp(stop, "max_tokens") == 0)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("LLM reply was cut off at max_tokens"),
					 errhint("Pass a larger max_tokens.")));
		if (content == NULL || !JsonContainerIsArray(content))
			ereport(ERROR,
					(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
					 errmsg("LLM response has no content array"),
					 errdetail("Response: %.512s", body)));

		initStringInfo(&out);
		it = JsonbIteratorInit(content);
		while ((tok = JsonbIteratorNext(&it, &elem, true)) != WJB_DONE)
		{
			JsonbContainer *blk;
			char	   *type;

			if (tok != WJB_ELEM)
				continue;
			blk = jb_container(&elem);
			type = jb_cstring(jb_key(blk, "type"));
			if (type && strcmp(type, "text") == 0)
			{
				char	   *t = jb_cstring(jb_key(blk, "text"));

				if (t)
					appendStringInfoString(&out, t);
			}
		}
		return out.data;
	}

	if (fmt == NL2SQL_API_OPENAI)
	{
		JsonbContainer *choices = jb_container(jb_key(root, "choices"));
		JsonbValue *first = NULL;
		JsonbContainer *c0;
		char	   *finish;
		char	   *text;

		if (choices && JsonContainerIsArray(choices))
			first = getIthJsonbValueFromContainer(choices, 0);
		c0 = jb_container(first);
		finish = jb_cstring(jb_key(c0, "finish_reason"));
		if (finish && strcmp(finish, "length") == 0)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("LLM reply was cut off at max_tokens"),
					 errhint("Pass a larger max_tokens.")));
		text = jb_cstring(jb_key(jb_container(jb_key(c0, "message")), "content"));
		if (text == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
					 errmsg("LLM response has no choices[0].message.content"),
					 errdetail("Response: %.512s", body)));
		return text;
	}

	{
		static const char *const keys[] = {"text", "content", "response", "output", NULL};

		for (int i = 0; keys[i]; i++)
			if ((v = jb_key(root, keys[i])) != NULL && v->type == jbvString)
				return jb_cstring(v);
	}
	ereport(ERROR,
			(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
			 errmsg("could not find the reply text in the LLM response"),
			 errdetail("Response: %.512s", body)));
	return NULL;				/* keep compiler quiet */
}

/* ----------------------------------------------------------------
 * llm_complete
 * ---------------------------------------------------------------- */
char *
llm_complete(const char *prompt, const char *system, int max_tokens,
			 const char *model, const char *json_schema, const char *effort)
{
	const char *endpoint = nl2sql_endpoint;
	int			fmt;
	char	   *body;
	CURL	   *curl;
	volatile CURLcode res = CURLE_FAILED_INIT;
	struct curl_slist *volatile headers = NULL;
	CurlBuf		resp;
	volatile long http_code = 0;
	char		errbuf[CURL_ERROR_SIZE];
	StringInfoData h;

	if (endpoint == NULL || endpoint[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("pg_nl2sql.endpoint is not configured"),
				 errhint("ALTER SYSTEM SET pg_nl2sql.endpoint = 'https://api.anthropic.com/v1/messages';")));
	if (nl2sql_api_key == NULL || nl2sql_api_key[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("pg_nl2sql.api_key is not configured")));
	if (model == NULL || model[0] == '\0')
		model = nl2sql_model;
	if (max_tokens <= 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("max_tokens must be positive")));

	fmt = effective_format(endpoint);
	body = build_body(fmt, prompt, system, max_tokens, model, json_schema, effort);
	if (strlen(body) > NL2SQL_MAX_REQUEST_LEN)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("LLM request exceeds %d bytes", NL2SQL_MAX_REQUEST_LEN)));

	curl = curl_easy_init();
	if (curl == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("could not initialize libcurl")));

	initStringInfo(&resp.buf);
	resp.overflow = false;
	errbuf[0] = '\0';
	initStringInfo(&h);

	PG_TRY();
	{
		headers = curl_slist_append(headers, "Content-Type: application/json");
		if (fmt == NL2SQL_API_ANTHROPIC)
		{
			appendStringInfo(&h, "x-api-key: %s", nl2sql_api_key);
			headers = curl_slist_append(headers, h.data);
			resetStringInfo(&h);
			appendStringInfo(&h, "anthropic-version: %s", nl2sql_anthropic_version);
			headers = curl_slist_append(headers, h.data);
			if (anthropic_supports_fallbacks(model))
				headers = curl_slist_append(headers,
											"anthropic-beta: server-side-fallback-2026-07-01");
		}
		else
		{
			appendStringInfo(&h, "Authorization: Bearer %s", nl2sql_api_key);
			headers = curl_slist_append(headers, h.data);
		}
		/* don't keep the key in palloc'd memory longer than needed */
		memset(h.data, 0, h.maxlen);

		curl_easy_setopt(curl, CURLOPT_URL, endpoint);
		curl_easy_setopt(curl, CURLOPT_POST, 1L);
		curl_easy_setopt(curl, CURLOPT_POSTFIELDS, body);
		curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE, (long) strlen(body));
		curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
		curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_cb);
		curl_easy_setopt(curl, CURLOPT_WRITEDATA, &resp);
		curl_easy_setopt(curl, CURLOPT_TIMEOUT, (long) nl2sql_timeout);
		curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT, 30L);
		curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
		curl_easy_setopt(curl, CURLOPT_NOPROGRESS, 0L);
		curl_easy_setopt(curl, CURLOPT_XFERINFOFUNCTION, progress_cb);
		curl_easy_setopt(curl, CURLOPT_ERRORBUFFER, errbuf);

		res = curl_easy_perform(curl);
		if (res == CURLE_OK)
		{
			long		code = 0;

			curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &code);
			http_code = code;
		}
	}
	PG_FINALLY();
	{
		curl_slist_free_all(headers);
		curl_easy_cleanup(curl);
	}
	PG_END_TRY();

	if (res == CURLE_ABORTED_BY_CALLBACK)
		CHECK_FOR_INTERRUPTS();
	if (res != CURLE_OK)
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("LLM request failed: %s",
						errbuf[0] ? errbuf : curl_easy_strerror(res))));
	if (resp.overflow)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("LLM response exceeds %d bytes", NL2SQL_MAX_RESPONSE_LEN)));
	if (http_code < 200 || http_code >= 300)
		ereport(ERROR,
				(errcode(http_code == 429 || http_code >= 500
						 ? ERRCODE_CONNECTION_FAILURE
						 : ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("LLM API returned HTTP %ld", http_code),
				 errdetail("Response: %.1024s", resp.buf.data)));

	return parse_reply(fmt, resp.buf.data);
}

/* Old entry point used by pg_nl2sql()/pg_explain_query(). */
char *
nl2sql_call_llm(const char *prompt)
{
	return llm_complete(prompt, NULL, 16000, NULL, NULL, NULL);
}

/* ----------------------------------------------------------------
 * pg_llm_complete(prompt text, system text, max_tokens int,
 *                 model text, json_schema jsonb, effort text) RETURNS text
 * ---------------------------------------------------------------- */
Datum
pg_llm_complete(PG_FUNCTION_ARGS)
{
	char	   *prompt;
	char	   *system = NULL;
	int			max_tokens = 16000;
	char	   *model = NULL;
	char	   *schema = NULL;
	char	   *effort = NULL;

	if (PG_ARGISNULL(0))
		PG_RETURN_NULL();
	prompt = text_to_cstring(PG_GETARG_TEXT_PP(0));
	if (!PG_ARGISNULL(1))
		system = text_to_cstring(PG_GETARG_TEXT_PP(1));
	if (!PG_ARGISNULL(2))
		max_tokens = PG_GETARG_INT32(2);
	if (!PG_ARGISNULL(3))
		model = text_to_cstring(PG_GETARG_TEXT_PP(3));
	if (!PG_ARGISNULL(4))
		schema = JsonbToCString(NULL, &PG_GETARG_JSONB_P(4)->root, 0);
	if (!PG_ARGISNULL(5))
		effort = text_to_cstring(PG_GETARG_TEXT_PP(5));

	PG_RETURN_TEXT_P(cstring_to_text(llm_complete(prompt, system, max_tokens,
												  model, schema, effort)));
}
