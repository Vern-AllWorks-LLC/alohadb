--
-- pg_js: functions, errors, DO blocks, triggers, set-returning functions
--
CREATE EXTENSION pg_js;
SELECT lanname, lanpltrusted FROM pg_language WHERE lanname = 'js';
SELECT pg_js_engine_version() ~ '^\d+\.\d+\.\d+$' AS engine_version_ok;

-- named, unnamed and reserved-word argument names
CREATE FUNCTION js_add(a int, b int) RETURNS int LANGUAGE js AS $$ return a + b $$;
CREATE FUNCTION js_concat(text, text) RETURNS text LANGUAGE js AS $$ return $1 + '-' + $2 $$;
CREATE FUNCTION js_reserved("default" int, "new" int) RETURNS int LANGUAGE js AS $$ return $1 * $2 $$;
CREATE FUNCTION js_args(a int, b int DEFAULT 10) RETURNS text LANGUAGE js AS $$ return `${a}/${b}/${arguments.length}` $$;
SELECT js_add(2, 3), js_concat('a', 'b'), js_reserved(6, 7), js_args(1), js_args(1, 2);
CREATE FUNCTION js_strict(a int) RETURNS int LANGUAGE js STRICT AS $$ return a * 2 $$;
CREATE FUNCTION js_nonstrict(a int) RETURNS text LANGUAGE js AS $$ return a === null ? 'got null' : 'got value' $$;
SELECT js_strict(NULL), js_nonstrict(NULL), js_nonstrict(1);
CREATE FUNCTION js_void() RETURNS void LANGUAGE js AS $$ return 42 $$;
SELECT js_void();
CREATE FUNCTION js_undefined() RETURNS int LANGUAGE js AS $$ $$;
SELECT js_undefined() IS NULL AS null_result;

-- module style: a default-exported function receives the SQL arguments
CREATE FUNCTION js_mod(x int) RETURNS int LANGUAGE js AS $$
const twice = (v) => v * 2;
export default function (x) { return twice(x) + 1; }
$$;
SELECT js_mod(20);
CREATE FUNCTION js_badmod() RETURNS int LANGUAGE js AS $$ export const x = 1; $$;
SELECT js_badmod();

-- syntax errors are found at CREATE FUNCTION
CREATE FUNCTION js_syntax() RETURNS int LANGUAGE js AS $$ return 1 + ; $$;
CREATE FUNCTION js_badtype(x internal) RETURNS int LANGUAGE js AS $$ return 1 $$;
SET check_function_bodies = off;
CREATE FUNCTION js_syntax_late() RETURNS int LANGUAGE js AS $$ return ( $$;
RESET check_function_bodies;
SELECT js_syntax_late();

-- runtime errors carry the JavaScript stack
CREATE FUNCTION js_throw(kind text) RETURNS int LANGUAGE js AS $$
function check(k) {
  if (k === 'type') null.x;
  if (k === 'error') throw new RangeError('too big');
  if (k === 'string') throw 'just a string';
  if (k === 'object') throw { code: 7 };
  if (k === 'sqlstate') { const e = new Error('no such thing'); e.sqlstate = 'P0002'; e.hint = 'try another'; throw e; }
  return 0;
}
return check(kind);
$$;
SELECT js_throw('type');
SELECT js_throw('error');
SELECT js_throw('string');
SELECT js_throw('object');
SELECT js_throw('sqlstate');
\echo :LAST_ERROR_SQLSTATE
SELECT js_throw('none');

-- console output goes to the server log at pg_js.console_level
SET pg_js.console_level = notice;
DO $$ console.log('hello', { a: [1, 2], b: new Map([['k', 1]]) }, 42n); console.warn('careful'); $$ LANGUAGE js;
DO $$ console.log('%s is %d years', 'Ada', 36); console.error(new TypeError('bad')); $$ LANGUAGE js;
RESET pg_js.console_level;
DO $$ throw new Error('from DO') $$ LANGUAGE js;
DO $$
import x from 'fs';
$$ LANGUAGE js;

-- triggers: (NEW, OLD, TG)
CREATE TABLE js_items (id int PRIMARY KEY, name text, price numeric, tags text[], updated text);
CREATE FUNCTION js_items_trg() RETURNS trigger LANGUAGE js AS $$
  if (TG.op === 'DELETE') return OLD.id === 2 ? null : undefined;   // keep item 2
  if (NEW.name === 'skip') return null;
  NEW.name = NEW.name.toUpperCase();
  NEW.updated = `${TG.when} ${TG.level} ${TG.op} on ${TG.schema}.${TG.table} args=${TG.args.join(',')}`;
$$;
CREATE TRIGGER js_items_before BEFORE INSERT OR UPDATE OR DELETE ON js_items
  FOR EACH ROW EXECUTE FUNCTION js_items_trg('x', 'y');
INSERT INTO js_items VALUES (1, 'apple', 1.5, '{red}'), (2, 'pear', 2, NULL), (3, 'skip', 0, NULL);
UPDATE js_items SET name = 'green apple' WHERE id = 1;
DELETE FROM js_items;
SELECT * FROM js_items ORDER BY id;
CREATE FUNCTION js_items_after() RETURNS trigger LANGUAGE js AS $$
  await sql`insert into js_items values (100 + ${TG.args.length}, 'audit', 0, null, ${TG.op})`;
$$;
CREATE TRIGGER js_items_stmt AFTER TRUNCATE ON js_items FOR EACH STATEMENT EXECUTE FUNCTION js_items_after();
TRUNCATE js_items;
SELECT id, name, updated FROM js_items;
CREATE FUNCTION js_trg_args(a int) RETURNS trigger LANGUAGE js AS $$ $$;

-- set-returning functions: arrays or any iterable
CREATE FUNCTION js_series(n int) RETURNS SETOF int LANGUAGE js AS $$
  return (function* () { for (let i = 1; i <= n; i++) yield i * i; })();
$$;
SELECT * FROM js_series(5);
CREATE FUNCTION js_pairs(n int) RETURNS TABLE (k text, v int) LANGUAGE js AS $$
  return Array.from({ length: n }, (_, i) => ({ k: 'key' + i, v: i }));
$$;
SELECT * FROM js_pairs(3);
CREATE FUNCTION js_out(x int, OUT doubled int, OUT label text) LANGUAGE js AS $$
  return { doubled: x * 2, label: 'x=' + x };
$$;
SELECT * FROM js_out(21);
CREATE FUNCTION js_notiterable() RETURNS SETOF int LANGUAGE js AS $$ return 5 $$;
SELECT * FROM js_notiterable();
