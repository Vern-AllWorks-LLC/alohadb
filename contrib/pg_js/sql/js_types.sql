--
-- pg_js: conversions between SQL and JavaScript values
--
CREATE FUNCTION js_typeof(v anyelement) RETURNS text LANGUAGE js AS $$
  if (v === null) return 'null';
  if (v instanceof Date) return 'Date ' + v.toISOString();
  if (v instanceof Uint8Array) return 'Uint8Array [' + Array.from(v).join(',') + ']';
  if (Array.isArray(v)) return 'Array ' + JSON.stringify(v);
  if (typeof v === 'object') return 'object ' + JSON.stringify(v);
  return typeof v + ' ' + String(v);
$$;
SELECT js_typeof(true), js_typeof(1::int2), js_typeof(2::int4), js_typeof(3::int8);
SELECT js_typeof(9007199254740993::int8), js_typeof(-9007199254740991::int8);
SELECT js_typeof(1.5::float4), js_typeof(2.25::float8), js_typeof(12.345::numeric), js_typeof('NaN'::numeric);
SELECT js_typeof('héllo'::text), js_typeof('x'::varchar), js_typeof('ab'::char(3)), js_typeof('nm'::name);
SELECT js_typeof('\x00ff10'::bytea), js_typeof('{"a": [1, null, "x"]}'::jsonb), js_typeof('[1, 2]'::json);
SELECT js_typeof('2024-02-29'::date), js_typeof('2024-02-29 12:34:56.789+00'::timestamptz),
       js_typeof('2024-02-29 12:34:56.789'::timestamp);
SELECT js_typeof('infinity'::timestamptz), js_typeof('-infinity'::date);
SELECT js_typeof(ARRAY[[1, 2], [3, 4]]), js_typeof(ARRAY['a', NULL]), js_typeof('{}'::int[]);
SELECT js_typeof(ROW(1, 'two')::record);
SELECT js_typeof('10.0.0.1'::inet), js_typeof('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid);
SELECT js_typeof(NULL::int);

-- results
CREATE FUNCTION js_ret_int(v text) RETURNS int LANGUAGE js AS $$ return eval(v) $$;
SELECT js_ret_int('42'), js_ret_int('"17"'), js_ret_int('null'), js_ret_int('undefined');
SELECT js_ret_int('1.5');
SELECT js_ret_int('2**31');
SELECT js_ret_int('"abc"');
CREATE FUNCTION js_ret_int8(v text) RETURNS int8 LANGUAGE js AS $$ return eval(v) $$;
SELECT js_ret_int8('2**53'), js_ret_int8('9223372036854775807n'), js_ret_int8('"-5"');
CREATE FUNCTION js_ret_num(v text) RETURNS numeric LANGUAGE js AS $$ return eval(v) $$;
SELECT js_ret_num('0.1 + 0.2'), js_ret_num('123456789012345678901234567890n'), js_ret_num('"1.50"'), js_ret_num('1e21');
CREATE FUNCTION js_ret_f8(v text) RETURNS float8 LANGUAGE js AS $$ return eval(v) $$;
SELECT js_ret_f8('Math.PI'), js_ret_f8('1/0'), js_ret_f8('"NaN"');
CREATE FUNCTION js_ret_bool(v text) RETURNS bool LANGUAGE js AS $$ return eval(v) $$;
SELECT js_ret_bool('1'), js_ret_bool('0'), js_ret_bool('"yes"'), js_ret_bool('[]'), js_ret_bool('"off"');
CREATE FUNCTION js_ret_text(v text) RETURNS text LANGUAGE js AS $$ return eval(v) $$;
SELECT js_ret_text('"ünïcødé ✓"'), js_ret_text('12.5'), js_ret_text('[1,2]'), js_ret_text('({a:1})');
SELECT js_ret_text('"nul\0char"');
CREATE FUNCTION js_ret_jsonb(v text) RETURNS jsonb LANGUAGE js AS $$ return eval(v) $$;
SELECT js_ret_jsonb('({a: [1, "b", null, true], d: new Date(0), u: undefined})'), js_ret_jsonb('"str"'),
       js_ret_jsonb('3.25'), js_ret_jsonb('null'), js_ret_jsonb('(() => 1)');
SELECT js_ret_jsonb('({big: 1n})');
CREATE FUNCTION js_ret_bytea(v text) RETURNS bytea LANGUAGE js AS $$ return eval(v) $$;
SELECT js_ret_bytea('new Uint8Array([0, 1, 255])'), js_ret_bytea('new Uint16Array([1, 2]).buffer'),
       js_ret_bytea('new Int8Array([-1, 2])'), js_ret_bytea('"é"');
SELECT js_ret_bytea('({})');
CREATE FUNCTION js_ret_ts(v text) RETURNS timestamptz LANGUAGE js AS $$ return eval(v) $$;
SET timezone = 'UTC';
SELECT js_ret_ts('new Date(Date.UTC(2020, 0, 2, 3, 4, 5, 678))'), js_ret_ts('"2021-06-01 10:00+02"');
SELECT js_ret_ts('new Date(NaN)');
CREATE FUNCTION js_ret_date(v text) RETURNS date LANGUAGE js AS $$ return eval(v) $$;
SELECT js_ret_date('new Date(Date.UTC(1999, 11, 31, 23, 59))'), js_ret_date('"2000-01-01"');
CREATE FUNCTION js_ret_arr(v text) RETURNS int[] LANGUAGE js AS $$ return eval(v) $$;
SELECT js_ret_arr('[1, null, 3]'), js_ret_arr('[[1, 2], [3, 4]]'), js_ret_arr('[]'), js_ret_arr('"{7,8}"');
SELECT js_ret_arr('[[1, 2], [3]]');
CREATE FUNCTION js_ret_jarr(v text) RETURNS jsonb[] LANGUAGE js AS $$ return eval(v) $$;
SELECT js_ret_jarr('[[1, 2], {"a": 1}]');
CREATE TYPE js_pt AS (x float8, y float8, label text);
CREATE FUNCTION js_ret_pt(v text) RETURNS js_pt LANGUAGE js AS $$ return eval(v) $$;
SELECT * FROM js_ret_pt('({x: 1, y: 2, label: "p", extra: 9})');
SELECT * FROM js_ret_pt('[3, 4, "arr"]');
SELECT js_ret_pt('"(5,6,txt)"');
SELECT js_ret_pt('7');
CREATE FUNCTION js_pt_in(p js_pt) RETURNS text LANGUAGE js AS $$ return `${p.label}:${p.x + p.y}` $$;
SELECT js_pt_in(ROW(1.5, 2.5, 'sum')::js_pt);
CREATE FUNCTION js_ret_pts() RETURNS js_pt[] LANGUAGE js AS $$ return [{x: 1, y: 1, label: 'a'}, null] $$;
SELECT js_ret_pts();
CREATE DOMAIN js_pos AS int CHECK (VALUE > 0);
CREATE FUNCTION js_ret_pos(v int) RETURNS js_pos LANGUAGE js AS $$ return v $$;
SELECT js_ret_pos(5);
SELECT js_ret_pos(-5);
CREATE FUNCTION js_ret_inet() RETURNS inet LANGUAGE js AS $$ return '192.168.0.1/24' $$;
SELECT js_ret_inet();
CREATE FUNCTION js_record() RETURNS record LANGUAGE js AS $$ return {a: 1} $$;
SELECT * FROM js_record() AS r(a int);
SELECT js_record();
CREATE FUNCTION js_identity(v anyelement) RETURNS anyelement LANGUAGE js AS $$ return v $$;
SELECT js_identity(5), js_identity('txt'::text), js_identity(ARRAY[1.5, 2.5]), js_identity('{"k": 1}'::jsonb);
CREATE FUNCTION js_variadic(VARIADIC xs int[]) RETURNS int LANGUAGE js AS $$ return xs.reduce((a, b) => a + b, 0) $$;
SELECT js_variadic(1, 2, 3, 4);
