-- Database objects for realtime_e2e.js (run as a superuser; rerunnable).
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS pg_restapi;
ALTER EXTENSION pg_restapi UPDATE;

DO $$BEGIN CREATE ROLE anon NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END$$;
DO $$BEGIN CREATE ROLE authenticated NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END$$;
DO $$BEGIN CREATE ROLE rt_other NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END$$;

DROP TABLE IF EXISTS public.rt_public, public.rt_todos, public.rt_private_tab,
                     public.rt_trunc, public.rt_bc CASCADE;

-- no RLS, readable by everyone
CREATE TABLE public.rt_public (id int PRIMARY KEY, v text, n int, tags text[], doc jsonb,
                               at timestamptz DEFAULT now());
GRANT SELECT ON public.rt_public TO anon, authenticated;

-- RLS: users see their own rows; "secret" is not readable
CREATE TABLE public.rt_todos (id int PRIMARY KEY, owner text NOT NULL, title text, secret text);
ALTER TABLE public.rt_todos REPLICA IDENTITY FULL;
GRANT SELECT (id, owner, title) ON public.rt_todos TO authenticated;
ALTER TABLE public.rt_todos ENABLE ROW LEVEL SECURITY;
CREATE POLICY own ON public.rt_todos FOR SELECT TO authenticated
    USING (owner = current_setting('request.jwt.claim.sub', true));

-- not readable by authenticated at all
CREATE TABLE public.rt_private_tab (id int PRIMARY KEY, v text);

-- TRUNCATE events
CREATE TABLE public.rt_trunc (id int PRIMARY KEY, v text);
GRANT SELECT ON public.rt_trunc TO authenticated, rt_other;

-- realtime.broadcast_changes() from a trigger
CREATE TABLE public.rt_bc (id int PRIMARY KEY, v text);
CREATE OR REPLACE FUNCTION public.rt_bc_trigger() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER AS $$
BEGIN
    PERFORM realtime.broadcast_changes('replay-room-bc', TG_OP, TG_OP, TG_TABLE_NAME,
                                       TG_TABLE_SCHEMA, NEW, OLD);
    RETURN NULL;
END $$;
CREATE TRIGGER rt_bc_changes AFTER INSERT OR UPDATE OR DELETE ON public.rt_bc
    FOR EACH ROW EXECUTE FUNCTION public.rt_bc_trigger();

ALTER PUBLICATION supabase_realtime SET TABLE public.rt_public, public.rt_todos, public.rt_private_tab,
    public.rt_trunc;

-- stored broadcasts from earlier runs
DELETE FROM realtime.messages;

-- private channels: "private-shared" for every authenticated user (read and
-- write), "private-<sub>..." readable by that user only
DROP POLICY IF EXISTS rt_read ON realtime.messages;
DROP POLICY IF EXISTS rt_write ON realtime.messages;
DROP POLICY IF EXISTS rt_replay_read ON realtime.messages;
DROP POLICY IF EXISTS rt_replay_write ON realtime.messages;
DROP POLICY IF EXISTS rt_no_forged ON realtime.messages;
CREATE POLICY rt_read ON realtime.messages FOR SELECT TO authenticated
    USING (realtime.topic() = 'private-shared'
           OR realtime.topic() LIKE 'private-' || current_setting('request.jwt.claim.sub', true) || '%');
CREATE POLICY rt_write ON realtime.messages FOR INSERT TO authenticated
    WITH CHECK (realtime.topic() = 'private-shared');

-- replay: "replay-room*" readable by every authenticated user, except
-- broadcasts with event "secret" (alice only); only alice may send there
CREATE POLICY rt_replay_read ON realtime.messages FOR SELECT TO authenticated
    USING (realtime.topic() LIKE 'replay-room%'
           AND (event IS DISTINCT FROM 'secret'
                OR current_setting('request.jwt.claim.sub', true) = 'alice'));
-- a restrictive policy on the stored content (event), not just the topic
CREATE POLICY rt_no_forged ON realtime.messages AS RESTRICTIVE FOR INSERT TO authenticated
    WITH CHECK (event IS DISTINCT FROM 'forged');
CREATE POLICY rt_replay_write ON realtime.messages FOR INSERT TO authenticated
    WITH CHECK (realtime.topic() LIKE 'replay-room%'
                AND current_setting('request.jwt.claim.sub', true) = 'alice');
