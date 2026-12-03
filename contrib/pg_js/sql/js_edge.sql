--
-- pg_js: edge functions (request jsonb -> Request; Response -> result)
--
CREATE SCHEMA functions;
CREATE FUNCTION functions.echo(request jsonb) RETURNS jsonb LANGUAGE js AS $$
export default {
  async fetch(req, env, ctx) {
    const url = new URL(req.url);
    const body = req.method === 'GET' ? null : await req.text();
    return Response.json({ method: req.method, url: req.url, path: url.pathname, q: url.searchParams.get('q'),
                           ct: req.headers.get('content-type'), ua: req.headers.get('user-agent'),
                           body, sub: ctx.claims.sub ?? null, role: ctx.role },
                         { status: 201, headers: { 'x-trace': 'abc' } });
  }
};
$$;
-- the request object as pg_restapi passes it to JavaScript functions
SELECT jsonb_pretty(functions.echo('{"method": "POST", "path": "/sub", "url": "https://api.example.com/functions/v1/echo/sub?q=1",
  "rawQuery": "q=1", "headers": {"content-type": "text/plain", "user-agent": "t/1"}, "body": "raw text",
  "claims": {"sub": "u1"}, "role": "authenticated"}'));
-- minimal request (path and query only)
SELECT functions.echo('{"method": "GET", "path": "/x", "query": {"q": "2"}}')->'body';
-- JSON bodies are re-serialized; binary bodies arrive as bodyBase64
SELECT functions.echo('{"method": "PUT", "path": "/", "headers": {"content-type": "application/json"}, "body": {"a": 1}}')->'body'->>'body';
CREATE FUNCTION functions.bytes(request jsonb) RETURNS bytea LANGUAGE js AS $$
export default async (req) => new Response(new Uint8Array(await req.arrayBuffer()).reverse());
$$;
SELECT functions.bytes('{"method": "POST", "path": "/", "bodyBase64": "AAEC/w=="}');
-- return types: text gets the body, jsonb an envelope, void nothing
CREATE FUNCTION functions.txt(request jsonb) RETURNS text LANGUAGE js AS $$
export default { fetch: () => new Response('plain body', { status: 404 }) };
$$;
SELECT functions.txt('{}');
CREATE FUNCTION functions.bin_env(request jsonb) RETURNS jsonb LANGUAGE js AS $$
export default () => new Response(new Uint8Array([0xff, 0x00]), { headers: { 'content-type': 'application/octet-stream' } });
$$;
SELECT functions.bin_env('{}');
-- a handler may return a plain value instead of a Response
CREATE FUNCTION functions.plain(request jsonb) RETURNS jsonb LANGUAGE js AS $$
export default { async fetch(req) { return { method: req.method }; } };
$$;
SELECT functions.plain('{"method": "DELETE"}');
-- plain-body functions get the request object itself
CREATE FUNCTION functions.legacy(request jsonb) RETURNS jsonb LANGUAGE js AS $$
  return { got: request.body, method: request.method };
$$;
SELECT functions.legacy('{"method": "POST", "body": {"n": 1}}');
-- waitUntil() work finishes before the call returns
CREATE TABLE edge_log (msg text);
CREATE FUNCTION functions.bg(request jsonb) RETURNS jsonb LANGUAGE js AS $$
export default {
  fetch(req, env, ctx) {
    ctx.waitUntil((async () => { await new Promise((r) => setTimeout(r, 10)); await sql`insert into edge_log values ('later')`; })());
    return new Response(null, { status: 204 });
  }
};
$$;
SELECT functions.bg('{}');
SELECT * FROM edge_log;
-- module-level state and handler errors
CREATE FUNCTION functions.bad(request jsonb) RETURNS jsonb LANGUAGE js AS $$
export default { fetch() { return Response.error(); } };
$$;
SELECT functions.bad('{}');
CREATE FUNCTION functions.nohandler(request jsonb) RETURNS jsonb LANGUAGE js AS $$
export default { name: 'no fetch here' };
$$;
SELECT functions.nohandler('{}');
CREATE FUNCTION functions.toplevel(request jsonb) RETURNS jsonb LANGUAGE js AS $$
const config = await Promise.resolve({ greeting: 'hi' });
export default () => Response.json(config);
$$;
SELECT functions.toplevel('{}');
DROP SCHEMA functions CASCADE;
DROP TABLE edge_log;
