--
-- pg_js: async/await, timers and the web-platform APIs
--
CREATE FUNCTION js_eval(code text) RETURNS jsonb LANGUAGE js AS $$
  return await (0, eval)('(async () => {' + code + '\n})()');
$$;

-- promises, microtasks and timers run to completion
SELECT js_eval($$
  const order = [];
  setTimeout(() => order.push('timeout 20'), 20);
  setTimeout(() => order.push('timeout 0'), 0);
  queueMicrotask(() => order.push('microtask'));
  Promise.resolve().then(() => order.push('then'));
  order.push('sync');
  await new Promise((r) => setTimeout(r, 40));
  const all = await Promise.all([1, Promise.resolve(2), new Promise((r) => setTimeout(() => r(3), 5))]);
  return { order, all };
$$);
SELECT js_eval($$
  let n = 0;
  const id = setInterval(() => { n++; if (n === 3) clearInterval(id); }, 1);
  await new Promise((r) => setTimeout(r, 30));
  const t = setTimeout(() => { n = 100; }, 1);
  clearTimeout(t);
  await new Promise((r) => setTimeout(r, 5));
  return n;
$$);
SELECT js_eval($$ await Promise.reject(new TypeError('rejected!')) $$);
SELECT js_eval($$ await new Promise(() => {}) $$);
CREATE FUNCTION js_async_sync() RETURNS int LANGUAGE js AS $$
  const f = async (x) => x * 2;
  return f(21);
$$;
SELECT js_async_sync();

-- encoding
SELECT js_eval($$
  const b = new TextEncoder().encode('héllo €');
  return { bytes: Array.from(b), text: new TextDecoder().decode(b),
           lossy: new TextDecoder().decode(new Uint8Array([0x61, 0xff, 0x62])),
           bom: new TextDecoder().decode(new Uint8Array([0xef, 0xbb, 0xbf, 0x41])),
           btoa: btoa('hi there'), atob: atob('aGkgdGhlcmU=') };
$$);
SELECT js_eval($$ new TextDecoder('utf-8', { fatal: true }).decode(new Uint8Array([0xc3])) $$);

-- URL and URLSearchParams
SELECT js_eval($$
  const u = new URL('../b/./c?x=1&y=a+b#frag', 'https://User:pw@Example.COM:443/a/z/');
  u.searchParams.append('z', 'ä ö');
  return { href: u.href, origin: u.origin, host: u.host, path: u.pathname, search: u.search,
           y: u.searchParams.get('y'), hash: u.hash, user: u.username,
           ipv4: new URL('http://0x7f.0.0.1:8080').host, ipv6: new URL('http://[::1]/x').hostname,
           mailto: new URL('mailto:ada@example.com').pathname,
           params: [...new URLSearchParams({ a: '1', b: 'two words' })].join(';'),
           canParse: [URL.canParse('nope'), URL.canParse('/rel', 'http://h')] };
$$);
SELECT js_eval($$ new URL('not a url') $$);

-- Headers, Request, Response
SELECT js_eval($$
  const h = new Headers([['X-A', '1'], ['x-a', '2'], ['Set-Cookie', 'c=1'], ['set-cookie', 'd=2']]);
  const req = new Request('http://h/p?q=1', { method: 'post', headers: h, body: JSON.stringify({ n: 5 }) });
  const res = new Response('hello', { status: 201, statusText: 'Made', headers: { 'X-B': 'b' } });
  const j = Response.json({ ok: true }, { status: 202 });
  return { xa: h.get('x-a'), cookies: h.getSetCookie(), keys: [...h.keys()],
           method: req.method, body: await req.json(), ct: req.headers.get('content-type'),
           status: res.status, ok: res.ok, text: await res.text(), used: res.bodyUsed,
           jstatus: j.status, jct: j.headers.get('content-type'), jbody: await j.json(),
           redirect: Response.redirect('http://h/next', 307).headers.get('location') };
$$);
SELECT js_eval($$ new Response('x', { status: 99 }) $$);
SELECT js_eval($$ new Headers({ 'bad name': 'x' }) $$);
SELECT js_eval($$ new Request('http://h/', { method: 'GET', body: 'x' }) $$);
SELECT js_eval($$ const r = new Response('once'); await r.text(); await r.text(); $$);
SELECT js_eval($$
  const fd = await new Request('http://h/', { method: 'POST', body: new URLSearchParams('a=1&b=x+y') }).formData();
  const blob = new Blob(['ab', new Uint8Array([99])], { type: 'text/plain' });
  return { a: fd.get('a'), b: fd.get('b'), blob: await blob.text(), size: blob.size,
           clone: structuredClone({ d: new Date(0), m: new Map([[1, { x: [1] }]]) }).m.get(1).x };
$$);

-- crypto
SELECT js_eval($$
  const hex = (b) => Array.from(new Uint8Array(b), (x) => x.toString(16).padStart(2, '0')).join('');
  const enc = new TextEncoder();
  const key = await crypto.subtle.importKey('raw', enc.encode('key'), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign', 'verify']);
  const sig = await crypto.subtle.sign('HMAC', key, enc.encode('The quick brown fox jumps over the lazy dog'));
  return { sha256: hex(await crypto.subtle.digest('SHA-256', enc.encode('abc'))),
           sha1: hex(await crypto.subtle.digest({ name: 'SHA-1' }, enc.encode(''))),
           hmac: hex(sig),
           verify: await crypto.subtle.verify('HMAC', key, sig, enc.encode('The quick brown fox jumps over the lazy dog')),
           uuid: /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(crypto.randomUUID()),
           random: crypto.getRandomValues(new Uint32Array(4)).length };
$$);
SELECT js_eval($$ crypto.getRandomValues(new Uint8Array(70000)) $$);

-- fetch() is off unless pg_js.fetch_allowed_hosts lists the host
SELECT js_eval($$ try { await fetch('http://127.0.0.1:1/'); } catch (e) { return e.message; } $$);
SET pg_js.fetch_allowed_hosts = 'example.com, *.example.org';
SELECT js_eval($$ try { await fetch('http://127.0.0.1:1/'); } catch (e) { return e.message; } $$);
SELECT js_eval($$ try { await fetch('file:///etc/passwd'); } catch (e) { return e.message; } $$);
SELECT js_eval($$ try { await fetch('http://evil.example.org.attacker.test/'); } catch (e) { return e.message; } $$);
RESET pg_js.fetch_allowed_hosts;
