/* contrib/pg_nl2sql/pg_nl2sql--1.0--1.1.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_nl2sql UPDATE TO '1.1'" to load this file. \quit

--
-- pg_llm_complete(): one call to the configured LLM endpoint
-- (pg_nl2sql.endpoint / api_key / api_format / model / timeout).
--   system      system prompt (optional)
--   max_tokens  output token cap; a reply cut off there raises an error
--   model       overrides pg_nl2sql.model
--   json_schema the reply must be JSON following this schema (Anthropic
--               output_config.format / OpenAI response_format)
--   effort      Anthropic output_config.effort: low, medium, high, xhigh, max
-- Returns the reply text; NULL for a NULL prompt.  A refusal raises an error.
--
CREATE FUNCTION pg_llm_complete(
    prompt      text,
    system      text  DEFAULT NULL,
    max_tokens  int   DEFAULT 16000,
    model       text  DEFAULT NULL,
    json_schema jsonb DEFAULT NULL,
    effort      text  DEFAULT NULL)
RETURNS text
AS 'MODULE_PATHNAME', 'pg_llm_complete'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

COMMENT ON FUNCTION pg_llm_complete(text, text, int, text, jsonb, text) IS
    'Call the configured LLM endpoint (pg_nl2sql.endpoint) and return the reply text';

-- Calls cost money and send data to an external service: not for PUBLIC.
REVOKE ALL ON FUNCTION pg_llm_complete(text, text, int, text, jsonb, text) FROM PUBLIC;
