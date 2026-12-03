--
-- pg_js: limits and sandbox
--
CREATE FUNCTION js_run(code text) RETURNS text LANGUAGE js AS $$
  const r = await (0, eval)('(async () => {' + code + '\n})()');
  return String(r);
$$;

-- time limit: uncatchable, also inside try/finally and regular expressions
SET pg_js.time_limit = '200ms';
SELECT js_run('for (;;) {}');
SELECT js_run('try { for (;;) {} } catch (e) { return "caught"; } finally { for (;;) {} }');
SELECT js_run($$ return /^(a+)+$/.test('a'.repeat(40) + 'b') $$);
SELECT js_run('await new Promise((r) => setTimeout(r, 5000))');
SELECT js_run('return 1');      -- the context still works afterwards
RESET pg_js.time_limit;
-- pg_js.max_time_limit caps what a session or function may set
SET pg_js.max_time_limit = '150ms';
SET pg_js.time_limit = 0;
SELECT js_run('for (;;) {}');
RESET pg_js.time_limit;
RESET pg_js.max_time_limit;
-- statement_timeout and cancel stop a running script too
SET statement_timeout = '200ms';
SELECT js_run('for (;;) {}');
SELECT js_run('let x = 0; while (true) { try { x++; } catch (e) {} }');
RESET statement_timeout;

-- memory limit (per context)
SET pg_js.memory_limit = '8MB';
SELECT pg_js_reset() >= 0 AS reset;
SELECT js_run('const a = []; for (let i = 0; i < 1e8; i++) a.push({ i, s: "x".repeat(100) }); return a.length');
SELECT js_run('return "x".repeat(64 * 1024 * 1024).length');
SELECT js_run('return "recovered"');
RESET pg_js.memory_limit;
SELECT pg_js_reset() >= 0 AS reset;

-- stack depth
SELECT js_run('const f = (n) => f(n + 1) + 1; return f(0)');
SELECT js_run('const f = (n) => n === 0 ? 0 : 1 + f(n - 1); return f(1000)');

-- sandbox: no modules, files, processes or OS objects
SELECT js_run($$ return [typeof require, typeof process, typeof std, typeof os, typeof Worker,
                         typeof scriptArgs, typeof print, typeof load].join(',') $$);
SELECT js_run($$ try { await import('os'); } catch (e) { return e.message; } $$);
SELECT js_run($$ try { await import('file:///etc/passwd'); } catch (e) { return e.message; } $$);
CREATE FUNCTION js_import() RETURNS int LANGUAGE js AS $$
import { readFile } from 'fs';
export default function () { return 1; }
$$;
SELECT js_run($$ return Function('return typeof globalThis.process')() $$);
SELECT js_run($$ try { Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 10); } catch (e) { return e.name; } $$);
-- the native helpers are not reachable from user code
SELECT js_run($$ return Object.getOwnPropertyNames(globalThis).filter((n) => /native|internals|pg_js/i.test(n)).length $$);
-- a function cannot raise its own limits (superuser-only settings)
CREATE ROLE js_limited;
SET ROLE js_limited;
SET pg_js.memory_limit = '1GB';
SET pg_js.fetch_allowed_hosts = '*';
SET pg_js.max_time_limit = 0;
SET pg_js.time_limit = '1s';     -- allowed (bounded by pg_js.max_time_limit)
RESET ROLE;
DROP ROLE js_limited;
