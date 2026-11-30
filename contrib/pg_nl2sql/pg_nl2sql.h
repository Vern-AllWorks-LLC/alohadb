/*-------------------------------------------------------------------------
 *
 * pg_nl2sql.h
 *	  Shared declarations for the pg_nl2sql extension.
 *
 * Copyright (c) 2025, AlohaDB
 *
 * contrib/pg_nl2sql/pg_nl2sql.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef ALOHADB_NL2SQL_H
#define ALOHADB_NL2SQL_H

#include "postgres.h"
#include "fmgr.h"
#include "lib/stringinfo.h"

/*
 * Maximum size of the schema context string sent to the LLM.
 * This limits how much schema information we pack into the prompt
 * to avoid exceeding typical LLM context windows.
 */
#define NL2SQL_MAX_SCHEMA_CONTEXT_LEN	(32 * 1024)

/*
 * Maximum size of the HTTP response buffer from the LLM API.
 */
#define NL2SQL_MAX_RESPONSE_LEN			(4 * 1024 * 1024)

/*
 * Maximum size of the request body sent to the LLM API.
 */
#define NL2SQL_MAX_REQUEST_LEN			(8 * 1024 * 1024)

/* pg_nl2sql.api_format values */
#define NL2SQL_API_AUTO			0
#define NL2SQL_API_ANTHROPIC	1
#define NL2SQL_API_OPENAI		2
#define NL2SQL_API_GENERIC		3

/* GUC variables (defined in pg_nl2sql.c) */
extern char *nl2sql_endpoint;
extern char *nl2sql_api_key;
extern char *nl2sql_model;
extern int	nl2sql_api_format;
extern int	nl2sql_timeout;		/* seconds */
extern char *nl2sql_anthropic_version;

/*
 * schema_context.c: build a concise text description of the current
 * database schema suitable for inclusion in an LLM prompt.
 */
extern char *nl2sql_build_schema_context(void);

/*
 * Utility: call the configured LLM endpoint with the given prompt and
 * return the response text.  Returns a palloc'd string, or ereport's
 * on failure.
 */
extern char *nl2sql_call_llm(const char *prompt);

/*
 * llm_client.c: one LLM call.  system, model, json_schema (a JSON Schema
 * the reply must follow, as a JSON string) and effort may be NULL.
 */
extern char *llm_complete(const char *prompt, const char *system,
						  int max_tokens, const char *model,
						  const char *json_schema, const char *effort);

/*
 * Utility: extract SQL from an LLM response string.  Handles common
 * patterns like markdown code fences.  Returns a palloc'd string.
 */
extern char *nl2sql_extract_sql(const char *response);

#endif							/* ALOHADB_NL2SQL_H */
