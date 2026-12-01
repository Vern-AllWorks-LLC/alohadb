// The JavaScript client library over HTTPS / WSS against pg_restapi with pg_restapi.ssl = on.
// Run by test_tls_http.sh, which sets up the server, the objects and the
// environment:
//   API_URL                https://127.0.0.1:<port>
//   API_ANON, API_SERVICE   JWTs   API_AUTH=1 when pg_auth is installed
//   NODE_EXTRA_CA_CERTS   the test CA (node verifies the server certificate)
//   NODE_PATH             a node_modules with @supabase/supabase-js
import { createRequire } from 'node:module';
import { execFileSync } from 'node:child_process';
import crypto from 'node:crypto';

const require = createRequire(process.env.NODE_PATH ? process.env.NODE_PATH + '/' : import.meta.url);
const { createClient } = require('@supabase/supabase-js');

const URL_ = process.env.API_URL;
const ANON = process.env.API_ANON;
const SERVICE = process.env.API_SERVICE;
const opts = { auth: { persistSession: false, autoRefreshToken: false, detectSessionInUrl: false },
  realtime: { params: { eventsPerSecond: 1000 } } };
const anon = createClient(URL_, ANON, opts);
const service = createClient(URL_, SERVICE, opts);

let passes = 0, failures = 0;
function check(name, cond, detail) {
  if (cond) { passes++; console.log(`ok   - js: ${name}`); }
  else { failures++; console.log(`FAIL - js: ${name}${detail !== undefined ? ': ' + JSON.stringify(detail).slice(0, 300) : ''}`); }
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(pred, ms = 8000) {
  const end = Date.now() + ms;
  while (Date.now() < end) { if (pred()) return true; await sleep(25); }
  return pred();
}
const psql = (sql) => execFileSync('psql', ['-X', '-At', '-q', '-v', 'ON_ERROR_STOP=1', '-d', process.env.DB || 'postgres', '-c', sql],
  { env: { ...process.env, PGOPTIONS: '-c client_min_messages=warning' } }).toString().trim();
const sha = (b) => crypto.createHash('sha256').update(b).digest('hex');
function subscribe(ch, ms = 8000) {
  return new Promise((resolve) => {
    const t = setTimeout(() => resolve('TIMEOUT'), ms);
    ch.subscribe((status) => {
      if (status === 'SUBSCRIBED' || status === 'CHANNEL_ERROR' || status === 'TIMED_OUT') { clearTimeout(t); resolve(status); }
    });
  });
}

async function main() {
  check('base URL is https', URL_.startsWith('https://'), URL_);

  // ---------------- /rest/v1
  let r = await anon.from('tls_items').select('id,name').order('id');
  check('from().select() over https', !r.error && r.data.length === 3 && r.data[0].name === 'one', r.error || r.data);
  r = await service.from('tls_items').insert({ id: 10, name: 'ten' }).select();
  check('from().insert() over https', !r.error && r.data[0].id === 10, r.error);
  r = await service.from('tls_items').delete().eq('id', 10);
  check('from().delete() over https', !r.error, r.error);

  // many parallel requests (each its own TLS handshake: Connection: close)
  const many = await Promise.all(Array.from({ length: 60 }, () => anon.from('tls_items').select('id')));
  check('60 parallel requests', many.every((x) => !x.error && x.data.length === 3), many.find((x) => x.error));

  // ---------------- /auth/v1
  if (process.env.API_AUTH === '1') {
    const email = `tls-${crypto.randomUUID().slice(0, 8)}@example.test`;
    r = await service.auth.admin.createUser({ email, password: 'tls-pass-1234', email_confirm: true });
    check('auth.admin.createUser', !r.error && r.data.user && r.data.user.email === email, r.error);
    const user = createClient(URL_, ANON, opts);
    r = await user.auth.signInWithPassword({ email, password: 'tls-pass-1234' });
    check('auth.signInWithPassword', !r.error && r.data.session && r.data.session.access_token, r.error);
    r = await user.auth.getUser();
    check('auth.getUser', !r.error && r.data.user.email === email, r.error);
    r = await user.auth.signOut();
    check('auth.signOut', !r.error, r.error);
  } else {
    console.log('# pg_auth not installed: auth tests skipped');
  }

  // ---------------- /storage/v1: upload + download, large, range
  const st = service.storage;
  await st.deleteBucket('tlsb').catch(() => {});
  await st.emptyBucket('tlsb').catch(() => {});
  await st.deleteBucket('tlsb').catch(() => {});
  r = await st.createBucket('tlsb', { public: false });
  check('storage.createBucket', !r.error, r.error);
  const small = Buffer.from('hello over tls\n');
  r = await st.from('tlsb').upload('dir/small.txt', small, { contentType: 'text/plain', upsert: true });
  check('storage upload (small)', !r.error, r.error);
  const big = crypto.randomBytes(6 * 1024 * 1024 + 12345);
  r = await st.from('tlsb').upload('dir/big.bin', big, { contentType: 'application/octet-stream', upsert: true });
  check('storage upload (6 MB)', !r.error, r.error);
  r = await st.from('tlsb').download('dir/big.bin');
  const got = r.data ? Buffer.from(await r.data.arrayBuffer()) : Buffer.alloc(0);
  check('storage download (6 MB) intact', !r.error && got.length === big.length && sha(got) === sha(big), r.error || got.length);
  r = await st.from('tlsb').download('dir/small.txt');
  check('storage download (small)', !r.error && (await r.data.text()) === small.toString(), r.error);
  const res = await fetch(`${URL_}/storage/v1/object/tlsb/dir/big.bin`,
    { headers: { authorization: `Bearer ${SERVICE}`, range: 'bytes=1000000-1999999' } });
  const part = Buffer.from(await res.arrayBuffer());
  check('storage range request -> 206', res.status === 206 && part.length === 1000000 &&
    sha(part) === sha(big.subarray(1000000, 2000000)), res.status);
  r = await st.from('tlsb').list('dir');
  check('storage list', !r.error && r.data.map((o) => o.name).sort().join() === 'big.bin,small.txt', r.error || r.data);
  // parallel downloads interleave large TLS writes on several connections
  const dl = await Promise.all(Array.from({ length: 6 }, () => st.from('tlsb').download('dir/big.bin')));
  const okdl = await Promise.all(dl.map(async (x) => !x.error && sha(Buffer.from(await x.data.arrayBuffer())) === sha(big)));
  check('6 parallel 6 MB downloads intact', okdl.every(Boolean), okdl);
  await st.from('tlsb').remove(['dir/small.txt', 'dir/big.bin']);
  await st.deleteBucket('tlsb');

  // ---------------- /functions/v1
  r = await anon.functions.invoke('hello', { body: { name: 'tls' } });
  check('functions.invoke over https', !r.error && r.data && r.data.hello === 'tls', r.error);

  // ---------------- Realtime over wss://: postgres_changes, broadcast, realtime.send()
  const rt1 = createClient(URL_, ANON, opts);
  const rt2 = createClient(URL_, ANON, opts);
  const changes = [];
  const ch = rt1.channel('tls-pc')
    .on('postgres_changes', { event: '*', schema: 'public', table: 'tls_rt' }, (p) => changes.push(p));
  check('postgres_changes: subscribe over wss', await subscribe(ch) === 'SUBSCRIBED');
  await sleep(300);
  psql(`INSERT INTO tls_rt VALUES (1, 'a')`);
  psql(`UPDATE tls_rt SET v = 'b' WHERE id = 1`);
  psql(`DELETE FROM tls_rt WHERE id = 1`);
  await waitFor(() => changes.length >= 3);
  check('postgres_changes: INSERT/UPDATE/DELETE', changes.map((p) => p.eventType).join() === 'INSERT,UPDATE,DELETE',
    changes.map((p) => p.eventType));
  // a burst: many server-initiated frames at once (TLS partial writes)
  changes.length = 0;
  psql(`INSERT INTO tls_rt SELECT g, repeat('x', 2000) FROM generate_series(2, 401) g`);
  await waitFor(() => changes.length >= 400, 20000);
  check('postgres_changes: burst of 400 changes (2 kB each)', changes.length === 400 &&
    changes.every((p, i) => p.new.id === i + 2), changes.length);
  psql(`DELETE FROM tls_rt`);

  const got1 = [], got2 = [];
  const b1 = rt1.channel('tls-bc', { config: { broadcast: { self: false, ack: true } } })
    .on('broadcast', { event: 'm' }, (p) => got1.push(p.payload));
  const b2 = rt2.channel('tls-bc', { config: { broadcast: { self: false } } })
    .on('broadcast', { event: 'm' }, (p) => got2.push(p.payload))
    .on('broadcast', { event: 'srv' }, (p) => got2.push(p.payload));
  check('broadcast: subscribe both', await subscribe(b1) === 'SUBSCRIBED' && await subscribe(b2) === 'SUBSCRIBED');
  const big64 = 'z'.repeat(60000);
  const sent = await b1.send({ type: 'broadcast', event: 'm', payload: { n: 1, big: big64 } });
  check('broadcast: send acknowledged', sent === 'ok', sent);
  await waitFor(() => got2.length >= 1);
  check('broadcast: received by the other client (60 kB payload)', got2.length === 1 && got2[0].n === 1 && got2[0].big === big64,
    got2.length);
  check('broadcast: not echoed to the sender', got1.length === 0);
  psql(`SELECT realtime.send('{"from": "sql"}'::jsonb, 'srv', 'tls-bc', false)`);
  await waitFor(() => got2.length >= 2);
  check('realtime.send() (server-initiated) received over wss', got2.length === 2 && got2[1].from === 'sql', got2);

  await rt1.removeAllChannels();
  await rt2.removeAllChannels();
  rt1.realtime.disconnect();
  rt2.realtime.disconnect();
}

main().catch((e) => { failures++; console.log(`FAIL - js: exception ${e && e.stack}`); })
  .finally(() => {
    console.log(`# js: ${passes} passed, ${failures} failed`);
    process.exit(failures ? 1 : 0);
  });
