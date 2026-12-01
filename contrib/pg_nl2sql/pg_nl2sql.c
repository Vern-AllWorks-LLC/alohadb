/*-------------------------------------------------------------------------
 *
 * pg_nl2sql.c
 *	  Main entry point for the pg_nl2sql extension.
 *
 *	  Provides SQL functions that translate natural language queries to SQL
 *	  via an external LLM API (Anthropic Messages API format,
 *	  OpenAI-compatible chat completions, or a generic POST endpoint).
 *
 *	  UDFs:
 *	    - pg_llm_complete(prompt, ...) RETURNS text (llm_client.c)
 *	    - pg_nl2sql(question text) RETURNS text
 *	    - pg_nl2sql_execute(question text) RETURNS SETOF record
 *	    - pg_explain_query(sql text) RETURNS text
 *
 * Copyright (c) 2025, AlohaDB
 *
 * IDENTIFICATION
 *	  contrib/pg_nl2sql/pg_nl2sql.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include <string.h>

#include "executor/spi.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/guc.h"

#include "pg_nl2sql.h"

PG_MODULE_MAGIC_EXT(
					.name = "pg_nl2sql",
					.version = "1.1"
);

/* GUC variables */
char	   *nl2sql_endpoint = NULL;
char	   *nl2sql_api_key = NULL;
char	   *nl2sql_model = NULL;
int			nl2sql_api_format = NL2SQL_API_AUTO;
int			nl2sql_timeout = 300;
char	   *nl2sql_anthropic_version = NULL;

static const struct config_enum_entry api_format_options[] = {
	{"auto", NL2SQL_API_AUTO, false},
	{"anthropic", NL2SQL_API_ANTHROPIC, false},
	{"openai", NL2SQL_API_OPENAI, false},
	{"generic", NL2SQL_API_GENERIC, false},
	{NULL, 0, false}
};

/* Function declarations */
PG_FUNCTION_INFO_V1(pg_nl2sql);
PG_FUNCTION_INFO_V1(pg_nl2sql_execute);
PG_FUNCTION_INFO_V1(pg_explain_query);

/* ----------------------------------------------------------------
 * nl2sql_extract_sql
 *
 * Clean up the LLM response to extract just the SQL statement.
 * Handles markdown code fences (```sql ... ```) and leading/trailing
 * whitespace.  Returns a palloc'd string.
 * ----------------------------------------------------------------
 */
char *
nl2sql_extract_sql(const char *response)
{
	const char *start;
	const char *end;
	size_t		len;
	char	   *result;

	if (response == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("pg_nl2sql: NULL response from LLM")));

	start = response;

	/* Skip leading whitespace */
	while (*start != '\0' && (*start == ' ' || *start == '\t' ||
							  *start == '\n' || *start == '\r'))
		start++;

	/*
	 * Check for markdown code fences: ```sql or ``` at the beginning.
	 */
	if (strncmp(start, "```sql", 6) == 0)
	{
		start += 6;
		/* Skip to end of the opening line */
		while (*start != '\0' && *start != '\n')
			start++;
		if (*start == '\n')
			start++;
	}
	else if (strncmp(start, "```", 3) == 0)
	{
		start += 3;
		while (*start != '\0' && *start != '\n')
			start++;
		if (*start == '\n')
			start++;
	}

	/* Find the end; trim trailing code fence if present */
	end = start + strlen(start);

	/* Trim trailing whitespace */
	while (end > start && (*(end - 1) == ' ' || *(end - 1) == '\t' ||
						   *(end - 1) == '\n' || *(end - 1) == '\r'))
		end--;

	/* Check for closing code fence */
	if (end - start >= 3 && strncmp(end - 3, "```", 3) == 0)
	{
		end -= 3;
		/* Trim whitespace before the closing fence */
		while (end > start && (*(end - 1) == ' ' || *(end - 1) == '\t' ||
							   *(end - 1) == '\n' || *(end - 1) == '\r'))
			end--;
	}

	len = end - start;
	if (len == 0)
		ereport(ERROR,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("pg_nl2sql: LLM returned an empty SQL response")));

	result = palloc(len + 1);
	memcpy(result, start, len);
	result[len] = '\0';

	return result;
}

/* ----------------------------------------------------------------
 * build_nl2sql_prompt
 *
 * Combine the schema context with the user question into a full
 * prompt for the LLM.  Returns a palloc'd string.
 * ----------------------------------------------------------------
 */
static char *
build_nl2sql_prompt(const char *question)
{
	StringInfoData prompt;
	char	   *schema;

	schema = nl2sql_build_schema_context();

	initStringInfo(&prompt);
	appendStringInfo(&prompt,
					 "Given this database schema:\n%s\n\n"
					 "Generate a SQL query for: %s\n\n"
					 "Respond with ONLY the SQL query, no explanation.",
					 schema, question);

	pfree(schema);
	return prompt.data;
}

/* ----------------------------------------------------------------
 * build_explain_prompt
 *
 * Build a prompt asking the LLM to explain a SQL query in the
 * context of the current database schema.  Returns a palloc'd string.
 * ----------------------------------------------------------------
 */
static char *
build_explain_prompt(const char *sql)
{
	StringInfoData prompt;
	char	   *schema;

	schema = nl2sql_build_schema_context();

	initStringInfo(&prompt);
	appendStringInfo(&prompt,
					 "Given this database schema:\n%s\n\n"
					 "Explain the following SQL query in clear, concise English. "
					 "Describe what it does, which tables and columns it uses, "
					 "any joins or filters, and what the result set will contain.\n\n"
					 "SQL:\n%s",
					 schema, sql);

	pfree(schema);
	return prompt.data;
}

/* ----------------------------------------------------------------
 * pg_nl2sql
 *
 * Translate a natural language question to a SQL query.
 *
 * Usage: SELECT pg_nl2sql('show me all active users');
 * Returns: text containing the generated SQL query
 * ----------------------------------------------------------------
 */
Datum
pg_nl2sql(PG_FUNCTION_ARGS)
{
	text	   *question_text = PG_GETARG_TEXT_PP(0);
	char	   *question;
	char	   *prompt;
	char	   *llm_response;
	char	   *sql;

	question = text_to_cstring(question_text);

	prompt = build_nl2sql_prompt(question);
	llm_response = nl2sql_call_llm(prompt);
	sql = nl2sql_extract_sql(llm_response);

	pfree(question);
	pfree(prompt);
	pfree(llm_response);

	PG_RETURN_TEXT_P(cstring_to_text(sql));
}

/* ----------------------------------------------------------------
 * pg_nl2sql_execute
 *
 * Translate a natural language question to SQL, then execute it
 * in a read-only context using SPI, returning the result set.
 *
 * Usage:
 *   SELECT * FROM pg_nl2sql_execute('show me all active users')
 *     AS t(id int, name text, active boolean);
 * ----------------------------------------------------------------
 */
Datum
pg_nl2sql_execute(PG_FUNCTION_ARGS)
{
	text	   *question_text = PG_GETARG_TEXT_PP(0);
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	char	   *question;
	char	   *prompt;
	char	   *llm_response;
	char	   *sql;
	int			ret;
	uint64		proc;
	uint64		i;
	TupleDesc	tupdesc;
	Tuplestorestate *tupstore;
	MemoryContext per_query_ctx;
	MemoryContext oldcontext;

	/* Check that caller can accept a tuplestore */
	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("set-valued function called in context that cannot accept a set")));
	if (!(rsinfo->allowedModes & SFRM_Materialize))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("materialize mode required, but it is not allowed in this context")));

	per_query_ctx = rsinfo->econtext->ecxt_per_query_memory;

	question = text_to_cstring(question_text);

	/* Generate the SQL from the natural language question */
	prompt = build_nl2sql_prompt(question);
	llm_response = nl2sql_call_llm(prompt);
	sql = nl2sql_extract_sql(llm_response);

	pfree(question);
	pfree(prompt);
	pfree(llm_response);

	ereport(NOTICE,
			(errmsg("pg_nl2sql: executing generated SQL: %s", sql)));

	/* Connect to SPI and execute in a read-only context */
	SPI_connect();

	/* Execute with read_only = true to prevent mutations */
	ret = SPI_execute(sql, true, 0);

	if (ret != SPI_OK_SELECT)
	{
		SPI_finish();
		ereport(ERROR,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("pg_nl2sql: generated SQL did not return a result set"),
				 errdetail("SPI returned: %s",
						   SPI_result_code_string(ret)),
				 errhint("Generated SQL: %s", sql)));
	}

	proc = SPI_processed;

	/* Build the result tupdesc from SPI result */
	tupdesc = CreateTupleDescCopy(SPI_tuptable->tupdesc);

	/* Switch to per-query context for the tuplestore */
	oldcontext = MemoryContextSwitchTo(per_query_ctx);
	tupstore = tuplestore_begin_heap(true, false, work_mem);
	MemoryContextSwitchTo(oldcontext);

	/* Copy rows into the tuplestore */
	for (i = 0; i < proc; i++)
	{
		HeapTuple	tuple;

		tuple = SPI_copytuple(SPI_tuptable->vals[i]);
		tuplestore_puttuple(tupstore, tuple);
		heap_freetuple(tuple);
	}

	SPI_finish();
	pfree(sql);

	/* Set up the result */
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = tupdesc;

	return (Datum) 0;
}

/* ----------------------------------------------------------------
 * pg_explain_query
 *
 * Use the LLM to explain a SQL query in plain English.
 *
 * Usage: SELECT pg_explain_query('SELECT * FROM users WHERE active');
 * Returns: text containing the explanation
 * ----------------------------------------------------------------
 */
Datum
pg_explain_query(PG_FUNCTION_ARGS)
{
	text	   *sql_text = PG_GETARG_TEXT_PP(0);
	char	   *sql;
	char	   *prompt;
	char	   *explanation;

	sql = text_to_cstring(sql_text);

	prompt = build_explain_prompt(sql);
	explanation = nl2sql_call_llm(prompt);

	pfree(sql);
	pfree(prompt);

	PG_RETURN_TEXT_P(cstring_to_text(explanation));
}

/* ----------------------------------------------------------------
 * _PG_init
 *
 * Module load callback: define custom GUC variables.
 * ----------------------------------------------------------------
 */
void
_PG_init(void)
{
	DefineCustomStringVariable("pg_nl2sql.endpoint",
							   "URL of the LLM API endpoint.",
							   "An Anthropic Messages API, OpenAI-compatible chat completions, or generic POST endpoint.",
							   &nl2sql_endpoint,
							   "",
							   PGC_SUSET,
							   0,
							   NULL, NULL, NULL);

	/* superuser-only: never shown to ordinary users (SHOW, pg_settings) */
	DefineCustomStringVariable("pg_nl2sql.api_key",
							   "API key for authenticating with the LLM endpoint.",
							   NULL,
							   &nl2sql_api_key,
							   "",
							   PGC_SUSET,
							   GUC_SUPERUSER_ONLY | GUC_NO_SHOW_ALL | GUC_NOT_IN_SAMPLE,
							   NULL, NULL, NULL);

	DefineCustomStringVariable("pg_nl2sql.model",
							   "Default LLM model name.",
							   NULL,
							   &nl2sql_model,
							   "claude-opus-5-5",
							   PGC_USERSET,
							   0,
							   NULL, NULL, NULL);

	DefineCustomEnumVariable("pg_nl2sql.api_format",
							 "Request/response format of pg_nl2sql.endpoint.",
							 "auto: anthropic for *anthropic.com* and */v1/messages endpoints, openai for "
							 "*openai.com* and */chat/completions endpoints, generic otherwise.",
							 &nl2sql_api_format,
							 NL2SQL_API_AUTO,
							 api_format_options,
							 PGC_SUSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomIntVariable("pg_nl2sql.timeout",
							"Timeout for one LLM API call.",
							NULL,
							&nl2sql_timeout,
							300, 1, 3600,
							PGC_USERSET,
							GUC_UNIT_S,
							NULL, NULL, NULL);

	DefineCustomStringVariable("pg_nl2sql.anthropic_version",
							   "anthropic-version header sent to Anthropic endpoints.",
							   NULL,
							   &nl2sql_anthropic_version,
							   "2026-10-21",
							   PGC_SUSET,
							   0,
							   NULL, NULL, NULL);

	MarkGUCPrefixReserved("pg_nl2sql");
}
