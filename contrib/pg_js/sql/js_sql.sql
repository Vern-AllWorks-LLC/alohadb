--
-- pg_js: SQL access (sql``, db.query), roles, secrets, context isolation
--
CREATE TABLE js_t (id int PRIMARY KEY, v text, j jsonb, ts timestamptz, n numeric);
CREATE FUNCTION js_sql_demo() RETURNS jsonb LANGUAGE js AS $$
  const ins = await sql`insert into js_t values (${1}, ${'one'}, ${{ k: [1, 2] }}, ${new Date(Date.UTC(2020, 0, 1))}, ${'1.25'}),
                                                (${2}, ${null}, ${[1, 'x']}, ${null}, ${2.5}) returning id`;
  const rows = await sql`select id, v, j, ts, n from js_t where id = any(${[1, 2]}) order by id`;
  const q = db.query('select $1::int + $2 as s, $3 as t', [40, 2, 'text param']);
  const upd = db.query('update js_t set v = $1 where id = $2', ['two', 2]);
  const ddl = db.query('create temp table js_tmp (x int)');
  return { inserted: ins.map((r) => r.id), count: ins.count, command: ins.command, rows,
           q: q.rows[0], qcount: q.rowCount, upd: [upd.command, upd.rowCount], ddl: ddl.command,
           unsafe: sql.unsafe('select count(*)::int as c from js_t')[0].c };
$$;
SET timezone = 'UTC';
SELECT jsonb_pretty(js_sql_demo());

-- SQL errors are catchable in JavaScript; a failed statement is rolled back alone
CREATE FUNCTION js_sql_errors() RETURNS jsonb LANGUAGE js AS $$
  const out = {};
  try { await sql`insert into js_t values (1, 'dup')`; }
  catch (e) { out.dup = [e.name, e.sqlstate, e.message, e.detail]; }
  try { await sql`select * from no_such_table`; }
  catch (e) { out.missing = [e.sqlstate, e.message]; }
  try { db.query('select $1::int + $2', [1]); }
  catch (e) { out.params = e.message; }
  await sql`insert into js_t (id, v) values (3, 'kept')`;
  out.count = (await sql`select count(*)::int as c from js_t`)[0].c;
  return out;
$$;
SELECT js_sql_errors();
-- an uncaught SQL error keeps its SQLSTATE
CREATE FUNCTION js_sql_uncaught() RETURNS int LANGUAGE js AS $$ await sql`select 1/0`; $$;
SELECT js_sql_uncaught();
\echo :LAST_ERROR_SQLSTATE
-- a read-only (STABLE) function cannot write
CREATE FUNCTION js_stable_write() RETURNS int LANGUAGE js STABLE AS $$ await sql`insert into js_t (id) values (99)`; $$;
SELECT js_stable_write();
-- nested JavaScript calls through SQL
CREATE FUNCTION js_fact(n int) RETURNS numeric LANGUAGE js AS $$
  return n <= 1 ? 1 : n * (await sql`select js_fact(${n - 1}) as f`)[0].f;
$$;
SELECT js_fact(10);

-- code runs as the calling role; SECURITY DEFINER runs as the owner
CREATE ROLE js_alice;
CREATE ROLE js_bob;
GRANT SELECT ON js_t TO js_alice;
CREATE FUNCTION js_whoami() RETURNS text LANGUAGE js AS $$ return (await sql`select current_user as u`)[0].u $$;
CREATE FUNCTION js_read_t() RETURNS int LANGUAGE js AS $$ return (await sql`select count(*)::int as c from js_t`)[0].c $$;
CREATE FUNCTION js_read_t_definer() RETURNS int LANGUAGE js SECURITY DEFINER AS $$ return (await sql`select count(*)::int as c from js_t`)[0].c $$;
SET ROLE js_alice;
SELECT js_whoami(), js_read_t(), js_read_t_definer();
SET ROLE js_bob;
SELECT js_whoami(), js_read_t_definer();
SELECT js_read_t();
RESET ROLE;

-- cached contexts are per function and role: globals never cross roles
CREATE FUNCTION js_counter() RETURNS jsonb LANGUAGE js AS $$
  globalThis.seen = (globalThis.seen || 0) + 1;
  const me = (await sql`select current_user as u`)[0].u;
  globalThis.first = globalThis.first || me;
  return { seen: globalThis.seen, same_role_as_first_call: globalThis.first === me };
$$;
SELECT pg_js_reset() >= 0 AS reset;
SELECT js_counter();
SELECT js_counter();
SET ROLE js_alice;
SELECT js_counter();
SELECT js_counter();
SET ROLE js_bob;
SELECT js_counter();
RESET ROLE;
SELECT js_counter();
SELECT count(*) AS contexts, count(DISTINCT role) AS roles FROM pg_js_contexts() WHERE name = 'public.js_counter';
-- replacing the function starts a fresh context
CREATE OR REPLACE FUNCTION js_counter() RETURNS jsonb LANGUAGE js AS $$
  globalThis.seen = (globalThis.seen || 0) + 1;
  return { seen: globalThis.seen, version: 2 };
$$;
SELECT js_counter();
-- pg_js.context_reuse = off: a fresh context for every call
SET pg_js.context_reuse = off;
SELECT js_counter();
SELECT js_counter();
RESET pg_js.context_reuse;

-- secrets: env.get() reads pg_js_env with the function owner's privileges
CREATE SCHEMA js_alice_s AUTHORIZATION js_alice;
SELECT pg_js_env_set('API_KEY', 'k-123');
SELECT pg_js_env_set('API_KEY', 'k-456');
CREATE FUNCTION js_env() RETURNS jsonb LANGUAGE js AS $$
  return { key: env.get('API_KEY'), prop: env.API_KEY, missing: env.get('NOPE') === undefined, has: env.has('API_KEY') };
$$;
SELECT js_env();
SET ROLE js_alice;
SELECT js_env();                 -- owner (superuser) may read: works for any caller
CREATE FUNCTION js_alice_s.js_env_alice() RETURNS text LANGUAGE js AS $$ return env.get('API_KEY') $$;
SELECT js_alice_s.js_env_alice();  -- alice's own function: alice may not read pg_js_env
SELECT * FROM pg_js_env;
RESET ROLE;
GRANT SELECT ON pg_js_env TO js_alice;
SET ROLE js_alice;
SELECT js_alice_s.js_env_alice();
RESET ROLE;
SELECT pg_js_env_unset('API_KEY'), pg_js_env_unset('API_KEY');
SELECT js_env();
SELECT pg_js_env_set_vault('VAULTED', 'some_vault_key');
CREATE FUNCTION js_env_vault() RETURNS text LANGUAGE js AS $$ return env.get('VAULTED') $$;
SELECT js_env_vault();

DROP SCHEMA js_alice_s CASCADE;
REVOKE ALL ON pg_js_env FROM js_alice;
REVOKE ALL ON js_t FROM js_alice;
DROP ROLE js_alice;
DROP ROLE js_bob;
