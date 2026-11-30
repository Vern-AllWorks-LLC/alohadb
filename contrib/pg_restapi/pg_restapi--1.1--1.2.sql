/* contrib/pg_restapi/pg_restapi--1.1--1.2.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_restapi UPDATE TO '1.2'" to load this file. \quit

-- ================================================================
-- 1.2: JSON Web Tokens (HS256) and Supabase-compatible APIs.
-- ================================================================

-- Sign claims with pg_restapi.jwt_secret (or the given secret).  Not for
-- PUBLIC: whoever can call it with the default secret can mint tokens for
-- any role in pg_restapi.jwt_roles.
CREATE FUNCTION pg_restapi_jwt_sign(claims jsonb, secret text DEFAULT NULL)
RETURNS text
AS 'MODULE_PATHNAME', 'pg_restapi_jwt_sign'
LANGUAGE C VOLATILE;
REVOKE ALL ON FUNCTION pg_restapi_jwt_sign(jsonb, text) FROM PUBLIC;

COMMENT ON FUNCTION pg_restapi_jwt_sign(jsonb, text) IS
'Sign a JWT (HS256) with pg_restapi.jwt_secret or the given secret; returns the compact token';

-- Verify a token as the HTTP layer would and return its claims.
CREATE FUNCTION pg_restapi_jwt_verify(token text)
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_restapi_jwt_verify'
LANGUAGE C VOLATILE STRICT;
REVOKE ALL ON FUNCTION pg_restapi_jwt_verify(text) FROM PUBLIC;

COMMENT ON FUNCTION pg_restapi_jwt_verify(text) IS
'Verify a JWT against pg_restapi.jwt_secret / jwt_aud / jwt_roles and return its claims';

-- ----------------------------------------------------------------
-- HTTP-triggered functions (/functions/v1/<name>)
-- ----------------------------------------------------------------

-- Return this from a <functions_schema>.<name>(request jsonb) function to
-- choose the HTTP status and Content-Type of the response.
CREATE TYPE pg_restapi_http_response AS (status int, headers jsonb, body text);

COMMENT ON TYPE pg_restapi_http_response IS
'Full HTTP response from a /functions/v1 function: status, headers (Content-Type is honoured), body';

-- ================================================================
-- 1.2: Realtime (Supabase-compatible WebSocket endpoint
-- /realtime/v1/websocket).  See restapi_realtime*.c.
-- ================================================================

-- Tables in this publication send postgres_changes events (opt-in as in
-- Supabase: ALTER PUBLICATION supabase_realtime ADD TABLE t).  Not part of
-- the extension, so DROP EXTENSION keeps it.
-- (Its warning about wal_level is silenced: postgres_changes report that
-- themselves, and broadcast/presence do not need logical decoding.)
DO $rt$
DECLARE
    saved text := pg_catalog.current_setting('client_min_messages');
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_publication
                   WHERE pubname = 'supabase_realtime') THEN
        PERFORM pg_catalog.set_config('client_min_messages', 'error', true);
        CREATE PUBLICATION supabase_realtime;
        PERFORM pg_catalog.set_config('client_min_messages', saved, true);
    END IF;
END
$rt$;

CREATE SCHEMA IF NOT EXISTS realtime;
GRANT USAGE ON SCHEMA realtime TO PUBLIC;

-- Authorization table for private channels: write RLS policies on it.
-- SELECT allowed = may receive, INSERT allowed = may send, per topic
-- (realtime.topic()) and extension ('broadcast' or 'presence').  The
-- worker only evaluates the policies on probe rows that it rolls back;
-- messages are not stored here.
CREATE TABLE realtime.messages (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic       text NOT NULL,
    extension   text NOT NULL CHECK (extension IN ('broadcast', 'presence')),
    event       text,
    payload     jsonb,
    private     boolean NOT NULL DEFAULT true,
    inserted_at timestamptz NOT NULL DEFAULT pg_catalog.now()
);
ALTER TABLE realtime.messages ENABLE ROW LEVEL SECURITY;
GRANT SELECT, INSERT ON realtime.messages TO PUBLIC;

-- The topic of the channel being authorised (for policies).
CREATE FUNCTION realtime.topic() RETURNS text
LANGUAGE sql STABLE
AS $$ SELECT pg_catalog.current_setting('realtime.topic', true) $$;

-- Broadcast to the channels of a topic from SQL; delivered at commit.
CREATE FUNCTION realtime.send(payload jsonb, event text, topic text,
                              private boolean DEFAULT true)
RETURNS void
AS 'MODULE_PATHNAME', 'pg_restapi_realtime_send'
LANGUAGE C VOLATILE;
REVOKE ALL ON FUNCTION realtime.send(jsonb, text, text, boolean) FROM PUBLIC;

COMMENT ON FUNCTION realtime.send(jsonb, text, text, boolean) IS
'Broadcast {event, payload} to Realtime channel "realtime:<topic>" (private or public channels) when the transaction commits';
