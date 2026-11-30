-- Test schema for the PostgREST-compatible API (/rest/v1); used by
-- test_postgrest_http.sh.  Idempotent: drops and recreates everything.
SET client_min_messages = warning;
CREATE EXTENSION IF NOT EXISTS pg_restapi;
ALTER EXTENSION pg_restapi UPDATE;

DO $$BEGIN CREATE ROLE anon NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END$$;
DO $$BEGIN CREATE ROLE authenticated NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END$$;
DO $$BEGIN CREATE ROLE service_role NOLOGIN BYPASSRLS; EXCEPTION WHEN duplicate_object THEN NULL; END$$;

DROP SCHEMA IF EXISTS pgrst_test CASCADE;
DROP SCHEMA IF EXISTS api CASCADE;
DROP SCHEMA IF EXISTS hidden CASCADE;
DROP SCHEMA IF EXISTS private CASCADE;
DROP TABLE IF EXISTS countries, cities, directors, films, actors, roles, employees,
    users, profiles, todos, secrets, items, "Weird ""Name""", events, teams, matches, t1 CASCADE;
DROP VIEW IF EXISTS big_cities, city_view, notes_v;
DO $$
DECLARE f regprocedure;
BEGIN
  FOR f IN SELECT p.oid FROM pg_proc p WHERE p.pronamespace = 'public'::regnamespace
           AND p.proname IN ('add_them', 'search_cities', 'echo_json', 'city_count', 'do_nothing',
                             'stats', 'insert_city', 'city_label', 'fail_custom', 'set_status',
                             'sum_all', 'film_cast', 'whoami', 'overloaded')
  LOOP
    EXECUTE 'DROP FUNCTION ' || f || ' CASCADE';
  END LOOP;
END$$;

CREATE TABLE countries (id int PRIMARY KEY, name text NOT NULL, code text UNIQUE);
CREATE TABLE cities (
    id serial PRIMARY KEY,
    name text NOT NULL,
    country_id int REFERENCES countries(id),
    population int,
    tags text[],
    meta jsonb,
    during int4range,
    fts tsvector GENERATED ALWAYS AS (to_tsvector('english', name)) STORED,
    created_at timestamptz DEFAULT '2026-01-01 00:00:00+00'
);
COMMENT ON TABLE cities IS 'Cities of the world';
CREATE TABLE directors (id int PRIMARY KEY, name text);
CREATE TABLE films (id int PRIMARY KEY, title text, year int, director_id int REFERENCES directors(id),
                    rating numeric);
CREATE TABLE actors (id int PRIMARY KEY, name text);
CREATE TABLE roles (film_id int REFERENCES films(id), actor_id int REFERENCES actors(id),
                    character text, PRIMARY KEY (film_id, actor_id));
CREATE TABLE employees (id int PRIMARY KEY, name text, manager_id int REFERENCES employees(id));
CREATE TABLE users (id int PRIMARY KEY, username text);
CREATE TABLE profiles (user_id int PRIMARY KEY REFERENCES users(id), bio text);
CREATE TABLE todos (
    id serial PRIMARY KEY,
    owner text NOT NULL DEFAULT current_setting('request.jwt.claim.sub', true),
    task text NOT NULL,
    done boolean NOT NULL DEFAULT false
);
CREATE TABLE secrets (id int PRIMARY KEY, value text);
CREATE TABLE "Weird ""Name""" (id int PRIMARY KEY, "a b" text, "c,d" text);
CREATE TABLE events (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, kind text DEFAULT 'info',
                     payload jsonb DEFAULT '{}', at int DEFAULT 42);
CREATE TABLE teams (id int PRIMARY KEY, name text);
CREATE TABLE matches (id int PRIMARY KEY, home_team int REFERENCES teams(id), away_team int REFERENCES teams(id));
CREATE VIEW big_cities AS SELECT id, name, population FROM cities WHERE population > 1000000;

INSERT INTO countries VALUES (1, 'France', 'FR'), (2, 'Japan', 'JP'), (3, 'Brazil', 'BR'), (4, 'Nowhere', NULL);
INSERT INTO cities (name, country_id, population, tags, meta, during) VALUES
  ('Paris', 1, 2100000, '{capital,europe}', '{"mayor": {"name": "Anne"}, "rank": 1}', '[1,10)'),
  ('Lyon', 1, 520000, '{europe}', '{"mayor": {"name": "Gregory"}, "rank": 3}', '[5,20)'),
  ('Tokyo', 2, 14000000, '{capital,asia}', '{"rank": 1}', '[30,40)'),
  ('Osaka', 2, 2700000, '{asia}', NULL, NULL),
  ('Sao Paulo', 3, 12300000, '{americas}', '{"rank": 1, "note": "a,b (c)"}', '[50,60)'),
  ('O''Brien "Town"', NULL, NULL, NULL, NULL, NULL);
INSERT INTO directors VALUES (1, 'Kurosawa'), (2, 'Varda');
INSERT INTO films VALUES (1, 'Rashomon', 1950, 1, 8.2), (2, 'Ikiru', 1952, 1, 8.3),
  (3, 'Cleo from 5 to 7', 1962, 2, 7.8), (4, 'Unknown', NULL, NULL, NULL);
INSERT INTO actors VALUES (1, 'Mifune'), (2, 'Shimura'), (3, 'Marchand');
INSERT INTO roles VALUES (1, 1, 'Bandit'), (1, 2, 'Woodcutter'), (2, 2, 'Watanabe'), (3, 3, 'Cleo');
INSERT INTO employees VALUES (1, 'Boss', NULL), (2, 'Ann', 1), (3, 'Bob', 1), (4, 'Cid', 2);
INSERT INTO users VALUES (1, 'alice'), (2, 'bob');
INSERT INTO profiles VALUES (1, 'Alice bio');
INSERT INTO todos (owner, task, done) VALUES ('alice', 'alice task 1', false), ('alice', 'alice task 2', true),
  ('bob', 'bob task', false);
INSERT INTO teams VALUES (1, 'Reds'), (2, 'Blues');
INSERT INTO matches VALUES (1, 1, 2), (2, 2, 1), (3, 1, 2);
INSERT INTO secrets VALUES (1, 'top secret');
INSERT INTO "Weird ""Name""" VALUES (1, 'x y', 'p,q');

-- RLS: each user sees and writes only their own todos (JWT "sub")
ALTER TABLE todos ENABLE ROW LEVEL SECURITY;
CREATE POLICY todos_own ON todos USING (owner = current_setting('request.jwt.claim.sub', true))
    WITH CHECK (owner = current_setting('request.jwt.claim.sub', true));

-- functions
CREATE FUNCTION add_them(a int, b int DEFAULT 10) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT a + b';
CREATE FUNCTION search_cities(q text) RETURNS SETOF cities LANGUAGE sql STABLE
    AS $$SELECT * FROM cities WHERE name ILIKE '%' || q || '%' ORDER BY id$$;
CREATE FUNCTION echo_json(json) RETURNS json LANGUAGE sql IMMUTABLE AS 'SELECT $1';
CREATE FUNCTION city_count() RETURNS bigint LANGUAGE sql STABLE AS 'SELECT count(*) FROM cities';
CREATE FUNCTION do_nothing() RETURNS void LANGUAGE sql AS '';
CREATE FUNCTION stats(n int) RETURNS TABLE (i int, sq int) LANGUAGE sql IMMUTABLE
    AS 'SELECT g, g * g FROM generate_series(1, n) g';
CREATE FUNCTION insert_city(name text) RETURNS int LANGUAGE sql VOLATILE
    AS 'INSERT INTO cities (name) VALUES (name) RETURNING id';
CREATE FUNCTION fail_custom() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  RAISE SQLSTATE 'PGRST' USING
    message = '{"code":"123","message":"Payment Required","details":"Quota exceeded","hint":"Upgrade your plan"}',
    detail = '{"status":402,"headers":{"X-Powered-By":"Nerd Rage"}}';
END$$;
CREATE FUNCTION set_status() RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM set_config('response.status', '202', true);
  PERFORM set_config('response.headers', '[{"X-Custom": "yes"}]', true);
  RETURN 'accepted';
END$$;
CREATE FUNCTION sum_all(VARIADIC v int[]) RETURNS int LANGUAGE sql IMMUTABLE
    AS 'SELECT sum(x)::int FROM unnest(v) x';
CREATE FUNCTION whoami() RETURNS jsonb LANGUAGE sql STABLE
    AS $$SELECT jsonb_build_object('role', current_user, 'sub', current_setting('request.jwt.claim.sub', true),
                                    'method', current_setting('request.method', true))$$;
CREATE FUNCTION overloaded(a int) RETURNS text LANGUAGE sql AS $$SELECT 'int'$$;
CREATE FUNCTION overloaded(a text) RETURNS text LANGUAGE sql AS $$SELECT 'text'$$;
-- computed column and computed relationship
CREATE FUNCTION city_label(cities) RETURNS text LANGUAGE sql STABLE
    AS $$SELECT $1.name || ' (' || COALESCE($1.population::text, '?') || ')'$$;
CREATE FUNCTION film_cast(films) RETURNS SETOF actors LANGUAGE sql STABLE
    AS $$SELECT a.* FROM actors a JOIN roles r ON r.actor_id = a.id WHERE r.film_id = $1.id ORDER BY a.id$$;

-- second exposed schema (Accept-Profile / Content-Profile)
CREATE SCHEMA api;
CREATE TABLE api.items (id int PRIMARY KEY, label text);
INSERT INTO api.items VALUES (1, 'api one'), (2, 'api two');
CREATE FUNCTION api.ping() RETURNS text LANGUAGE sql AS $$SELECT 'pong'$$;
-- views take part in their base tables' foreign keys (also over a private schema)
CREATE VIEW city_view AS SELECT id, name AS city_name, country_id FROM cities;
CREATE SCHEMA private;
CREATE TABLE private.notes (id int PRIMARY KEY, city_id int REFERENCES cities(id), body text);
INSERT INTO private.notes VALUES (1, 1, 'note on Paris'), (2, 1, 'second'), (3, 3, 'Tokyo note');
CREATE VIEW notes_v AS SELECT id, city_id, body FROM private.notes;
GRANT SELECT ON city_view, notes_v TO anon;
-- not exposed
CREATE SCHEMA hidden;
CREATE TABLE hidden.stuff (id int);

GRANT USAGE ON SCHEMA public, api TO anon, authenticated, service_role;
GRANT SELECT ON countries, cities, directors, films, actors, roles, employees, users, profiles,
    big_cities, "Weird ""Name""", api.items, teams, matches TO anon;
GRANT SELECT, INSERT, UPDATE, DELETE ON countries, cities, directors, films, actors, roles, employees,
    users, profiles, todos, events, "Weird ""Name""", api.items TO authenticated, service_role;
GRANT SELECT ON big_cities TO authenticated, service_role;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO authenticated, service_role;
-- secrets: service_role only; insert_city: not for anon
GRANT SELECT ON secrets TO service_role;
REVOKE EXECUTE ON FUNCTION insert_city(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION insert_city(text) TO authenticated;
