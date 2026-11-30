-- Database objects for realtime_e2e.js (run as a superuser; rerunnable).
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS pg_restapi;
ALTER EXTENSION pg_restapi UPDATE;

DO $$BEGIN CREATE ROLE anon NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END$$;
DO $$BEGIN CREATE ROLE authenticated NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END$$;
DO $$BEGIN CREATE ROLE rt_other NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END$$;

DROP TABLE IF EXISTS public.rt_public, public.rt_todos, public.rt_private_tab CASCADE;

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

ALTER PUBLICATION supabase_realtime SET TABLE public.rt_public, public.rt_todos, public.rt_private_tab;

-- private channels: "private-shared" for every authenticated user (read and
-- write), "private-<sub>..." readable by that user only
DROP POLICY IF EXISTS rt_read ON realtime.messages;
DROP POLICY IF EXISTS rt_write ON realtime.messages;
CREATE POLICY rt_read ON realtime.messages FOR SELECT TO authenticated
    USING (realtime.topic() = 'private-shared'
           OR realtime.topic() LIKE 'private-' || current_setting('request.jwt.claim.sub', true) || '%');
CREATE POLICY rt_write ON realtime.messages FOR INSERT TO authenticated
    WITH CHECK (realtime.topic() = 'private-shared');
