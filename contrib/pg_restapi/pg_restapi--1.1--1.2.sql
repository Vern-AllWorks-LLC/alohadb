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

-- Private channel authorization and broadcast replay.  RLS policies on
-- this table decide who may use a private channel: SELECT allowed = may
-- receive, INSERT allowed = may send, per topic (realtime.topic()) and
-- extension ('broadcast' or 'presence'); the worker evaluates them on probe
-- rows that it rolls back.  Messages broadcast with realtime.send() (and
-- client broadcasts sent with "persist") are stored here, so that private
-- channels can replay them on join (config.broadcast.replay), filtered by
-- the same SELECT policies.  The worker deletes rows older than
-- pg_restapi.realtime_message_retention (default 3 days) and rows past
-- their expires_at.
CREATE TABLE realtime.messages (
    id          uuid NOT NULL DEFAULT pg_catalog.gen_random_uuid() PRIMARY KEY,
    topic       text NOT NULL,
    extension   text NOT NULL CHECK (extension IN ('broadcast', 'presence')),
    event       text,
    payload     jsonb,
    private     boolean NOT NULL DEFAULT true,
    inserted_at timestamptz NOT NULL DEFAULT pg_catalog.clock_timestamp(),
    expires_at  timestamptz
);
CREATE INDEX messages_topic_inserted_at_idx ON realtime.messages (topic, inserted_at);
CREATE INDEX messages_inserted_at_idx ON realtime.messages (inserted_at);
CREATE INDEX messages_expires_at_idx ON realtime.messages (expires_at)
    WHERE expires_at IS NOT NULL;
ALTER TABLE realtime.messages ENABLE ROW LEVEL SECURITY;
GRANT SELECT, INSERT ON realtime.messages TO PUBLIC;

-- The topic of the channel being authorised (for policies).
CREATE FUNCTION realtime.topic() RETURNS text
LANGUAGE sql STABLE
AS $$ SELECT pg_catalog.current_setting('realtime.topic', true) $$;

-- Broadcast to the channels of a topic from SQL; delivered at commit and
-- stored in realtime.messages (for replay).  SECURITY DEFINER so that the
-- stored row does not depend on the caller's RLS policies; only roles
-- granted EXECUTE may call it.
CREATE FUNCTION realtime.send(payload jsonb, event text, topic text,
                              private boolean DEFAULT true)
RETURNS void
AS 'MODULE_PATHNAME', 'pg_restapi_realtime_send'
LANGUAGE C VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp;
REVOKE ALL ON FUNCTION realtime.send(jsonb, text, text, boolean) FROM PUBLIC;

COMMENT ON FUNCTION realtime.send(jsonb, text, text, boolean) IS
'Broadcast {event, payload} to Realtime channel "realtime:<topic>" (private or public channels) when the transaction commits; stored in realtime.messages for replay';

-- Broadcast a row change from a trigger, as Supabase's helper: the payload
-- is {schema, table, operation, record, old_record} (records are NULL for
-- level 'STATEMENT'), sent to a private channel.  Typical use, in a
-- SECURITY DEFINER trigger function owned by a role allowed to call
-- realtime.send():
--   PERFORM realtime.broadcast_changes('room:' || NEW.room_id, TG_OP, TG_OP,
--                                      TG_TABLE_NAME, TG_TABLE_SCHEMA, NEW, OLD);
CREATE FUNCTION realtime.broadcast_changes(topic_name text, event_name text,
                                           operation text, table_name text,
                                           table_schema text, new record,
                                           old record, level text DEFAULT 'ROW')
RETURNS void
LANGUAGE plpgsql VOLATILE
AS $$
BEGIN
    PERFORM realtime.send(
        pg_catalog.jsonb_build_object(
            'schema', table_schema,
            'table', table_name,
            'operation', operation,
            'record', CASE WHEN level = 'ROW' AND operation IN ('INSERT', 'UPDATE')
                           THEN pg_catalog.to_jsonb(new) END,
            'old_record', CASE WHEN level = 'ROW' AND operation IN ('UPDATE', 'DELETE')
                               THEN pg_catalog.to_jsonb(old) END),
        event_name, topic_name, true);
END
$$;
REVOKE ALL ON FUNCTION realtime.broadcast_changes(text, text, text, text, text, record, record, text) FROM PUBLIC;

COMMENT ON FUNCTION realtime.broadcast_changes(text, text, text, text, text, record, record, text) IS
'Broadcast a row change {schema, table, operation, record, old_record} to private channel topic_name (via realtime.send)';
