// End-to-end test of pg_restapi's Realtime endpoint with an unmodified
// JavaScript client library (and raw WebSockets for the protocol edges).  Run by test_realtime.sh, which documents the setup.
//
//   node realtime_e2e.js            (env: RT_HTTP or RT_URL, PGHOST, PGPORT, PGDATA_DIR, PGLOG)
'use strict';
const { createClient } = require('@supabase/supabase-js');
const WebSocket = require('ws');
const net = require('net');
const tls = require('tls');
const crypto = require('crypto');
const zlib = require('zlib');
const { execFileSync } = require('child_process');

const HTTP = process.env.RT_HTTP || '18893';
// RT_URL: https://host:port for TLS (wss://; CA from NODE_EXTRA_CA_CERTS)
const URL = process.env.RT_URL || `http://127.0.0.1:${HTTP}`;
const WSURL = `${URL.replace(/^http/, 'ws')}/realtime/v1/websocket`;
const TLS = URL.startsWith('https:');
const ORIGIN = new globalThis.URL(URL);
// raw TCP (or TLS) connection to the server
const connectRaw = () => TLS
  ? tls.connect({ host: ORIGIN.hostname, port: Number(ORIGIN.port) })
  : net.connect(Number(ORIGIN.port || HTTP), ORIGIN.hostname);
const DATA = process.env.PGDATA_DIR;
const LOG = process.env.PGLOG || '/dev/null';

let failures = 0;
let passes = 0;
function check(name, cond, detail) {
  if (cond) { passes++; console.log(`ok   - ${name}`); }
  else { failures++; console.log(`FAIL - ${name}${detail !== undefined ? ': ' + JSON.stringify(detail) : ''}`); }
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(pred, ms = 5000, step = 25) {
  const end = Date.now() + ms;
  while (Date.now() < end) { if (pred()) return true; await sleep(step); }
  return pred();
}
const psql = (sql) => execFileSync('psql', ['-X', '-At', '-q', '-v', 'ON_ERROR_STOP=1', '-d', 'postgres', '-c', sql],
  { env: { ...process.env, PGOPTIONS: '-c client_min_messages=warning' } }).toString().trim();
const now = () => Math.floor(Date.now() / 1000);
const sign = (claims) => psql(`SELECT pg_restapi_jwt_sign('${JSON.stringify(claims)}'::jsonb)`);

const ANON = sign({ role: 'anon' });
const tok = (sub, extra = {}) => sign({ role: 'authenticated', sub, exp: now() + 3600, ...extra });

// a client-library instance acting with the token in ref.token (third-party auth
// style); setAuth() first, or the first join races the async token fetch and
// goes out with only the apikey
async function client(ref) {
  const c = createClient(URL, ANON, {
    accessToken: async () => ref.token,
    realtime: { params: { eventsPerSecond: 1000 } },
  });
  await c.realtime.setAuth();
  return c;
}
// subscribe, resolve with the final status
function subscribe(ch, ms = 8000) {
  return new Promise((resolve) => {
    const t = setTimeout(() => resolve('TIMEOUT'), ms);
    ch._statuses = [];
    ch.subscribe((status, err) => {
      ch._statuses.push(status);
      if (status === 'SUBSCRIBED' || status === 'CHANNEL_ERROR' || status === 'TIMED_OUT') {
        clearTimeout(t);
        ch._lastError = err;
        resolve(status);
      }
    });
  });
}

// raw WebSocket client, collecting decoded messages
function raw(params = 'vsn=2.0.0', apikey = ANON) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`${WSURL}?${params}&apikey=${apikey}`);
    ws.msgs = [];
    ws.on('message', (m, bin) => ws.msgs.push(bin ? m : JSON.parse(m.toString())));
    ws.on('open', () => resolve(ws));
    ws.on('error', reject);
  });
}
const arr = (m) => (Array.isArray(m) ? { join_ref: m[0], ref: m[1], topic: m[2], event: m[3], payload: m[4] } : m);

async function testPostgresChanges() {
  const alice = { token: tok('alice') };
  const bob = { token: tok('bob') };
  const sa = await client(alice);
  const sbb = await client(bob);
  const all = [];
  const filtered = { eq: [], in: [], gt: [], neq: [] };
  const todosA = [];
  const todosB = [];

  const ch = sa.channel('pc-all')
    .on('postgres_changes', { event: '*', schema: 'public', table: 'rt_public' }, (p) => all.push(p));
  const chf = sa.channel('pc-filter')
    .on('postgres_changes', { event: 'INSERT', schema: 'public', table: 'rt_public', filter: 'id=eq.2' }, (p) => filtered.eq.push(p.new.id))
    .on('postgres_changes', { event: 'INSERT', schema: 'public', table: 'rt_public', filter: 'id=in.(3,4)' }, (p) => filtered.in.push(p.new.id))
    .on('postgres_changes', { event: 'INSERT', schema: 'public', table: 'rt_public', filter: 'n=gt.10' }, (p) => filtered.gt.push(p.new.id))
    .on('postgres_changes', { event: 'INSERT', schema: 'public', table: 'rt_public', filter: 'v=neq.skip' }, (p) => filtered.neq.push(p.new.id));
  const cta = sa.channel('todos-a').on('postgres_changes', { event: '*', schema: 'public', table: 'rt_todos' }, (p) => todosA.push(p));
  const ctb = sbb.channel('todos-b').on('postgres_changes', { event: '*', schema: 'public', table: 'rt_todos' }, (p) => todosB.push(p));
  const sys = [];
  ch.on('system', {}, (p) => sys.push(p));

  check('postgres_changes: subscribe (no filter)', await subscribe(ch) === 'SUBSCRIBED');
  check('postgres_changes: subscribe (4 filters)', await subscribe(chf) === 'SUBSCRIBED');
  check('postgres_changes: subscribe RLS table as alice', await subscribe(cta) === 'SUBSCRIBED');
  check('postgres_changes: subscribe RLS table as bob', await subscribe(ctb) === 'SUBSCRIBED');
  check('system "Subscribed to PostgreSQL"', await waitFor(() => sys.some((s) => s.message === 'Subscribed to PostgreSQL' && s.status === 'ok')), sys);

  psql(`DELETE FROM rt_public; DELETE FROM rt_todos`);
  await sleep(300);
  all.length = 0; todosA.length = 0; todosB.length = 0;

  psql(`INSERT INTO rt_public (id, v, n, tags, doc) VALUES (1, 'a', 5, '{x,y}', '{"k": [1, 2]}')`);
  psql(`UPDATE rt_public SET v = 'b' WHERE id = 1`);
  psql(`DELETE FROM rt_public WHERE id = 1`);
  await waitFor(() => all.length >= 3);
  check('INSERT/UPDATE/DELETE received in order', all.map((p) => p.eventType).join() === 'INSERT,UPDATE,DELETE', all.map((p) => p.eventType));
  const ins = all[0] || {};
  check('payload shape: schema/table/commit_timestamp/errors',
    ins.schema === 'public' && ins.table === 'rt_public' && !isNaN(Date.parse(ins.commit_timestamp)) && ins.errors === null, ins);
  check('typed values (int, text[], jsonb)',
    ins.new && ins.new.n === 5 && JSON.stringify(ins.new.tags) === '["x","y"]' && JSON.stringify(ins.new.doc) === '{"k":[1,2]}', ins.new);
  check('UPDATE new record', all[1] && all[1].new.v === 'b');
  check('DELETE old record has the key', all[2] && all[2].old && all[2].old.id === 1, all[2]);

  // one transaction, several rows: order kept
  psql(`BEGIN; INSERT INTO rt_public (id, v, n) VALUES (2, 'skip', 1), (3, 'c', 11), (4, 'd', 20), (5, 'e', 2), (6, 'f', 30); COMMIT`);
  await waitFor(() => all.length >= 8 && filtered.neq.length >= 4 && filtered.gt.length >= 3);
  await sleep(300);
  check('transaction order', all.slice(3).map((p) => p.new.id).join() === '2,3,4,5,6', all.slice(3).map((p) => p.new && p.new.id));
  check('filter eq', filtered.eq.join() === '2', filtered.eq);
  check('filter in', filtered.in.join() === '3,4', filtered.in);
  check('filter gt', filtered.gt.join() === '3,4,6', filtered.gt);
  check('filter neq', filtered.neq.join() === '1,3,4,5,6', filtered.neq);

  // RLS and column privileges
  psql(`INSERT INTO rt_todos VALUES (1, 'alice', 'mine', 's1'), (2, 'bob', 'his', 's2')`);
  psql(`UPDATE rt_todos SET title = 'mine2' WHERE id = 1`);
  psql(`DELETE FROM rt_todos WHERE id = 1`);
  await waitFor(() => todosA.length >= 3 && todosB.length >= 1);
  await sleep(500);
  check('RLS: alice sees only her row', todosA.length === 3 && todosA[0].new.id === 1, todosA.map((p) => [p.eventType, p.new, p.old]));
  check('RLS: bob sees only his row', todosB.length === 1 && todosB[0].new.id === 2, todosB.map((p) => [p.eventType, p.new]));
  check('column privileges: no secret column', todosA.every((p) => !('secret' in p.new) && !('secret' in p.old)) &&
    todosB.every((p) => !('secret' in p.new)), todosA.map((p) => p.new));
  check('RLS table: UPDATE old record = primary key only', todosA[1] && JSON.stringify(todosA[1].old) === '{"id":1}', todosA[1] && todosA[1].old);
  check('RLS table: DELETE old record = primary key only', todosA[2] && todosA[2].eventType === 'DELETE' && JSON.stringify(todosA[2].old) === '{"id":1}', todosA[2]);

  // a policy that raises an error only affects that change, for that role
  psql(`CREATE OR REPLACE FUNCTION rt_boom(t text) RETURNS boolean LANGUAGE plpgsql AS $$
        BEGIN IF t = 'boom' THEN RAISE EXCEPTION 'boom'; END IF; RETURN true; END $$`);
  psql(`CREATE POLICY boom ON rt_todos AS RESTRICTIVE FOR SELECT TO authenticated USING (rt_boom(title))`);
  psql(`INSERT INTO rt_todos VALUES (3, 'alice', 'boom', 's'), (4, 'alice', 'fine', 's')`);
  await waitFor(() => todosA.some((p) => p.new.id === 4));
  check('policy error skips only the failing change', todosA.some((p) => p.new.id === 4) && !todosA.some((p) => p.new.id === 3), todosA.map((p) => p.new.id));
  psql(`DROP POLICY boom ON rt_todos; DELETE FROM rt_todos`);

  // errors at join
  const cp = sa.channel('no-priv').on('postgres_changes', { event: '*', schema: 'public', table: 'rt_private_tab' }, () => {});
  const st = await subscribe(cp);
  check('no SELECT privilege: join refused', st === 'CHANNEL_ERROR' && /permission denied/.test(String(cp._lastError)), [st, String(cp._lastError)]);
  const cbad = sa.channel('bad-filter').on('postgres_changes', { event: '*', schema: 'public', table: 'rt_public', filter: 'id=eq.abc' }, () => {});
  const st2 = await subscribe(cbad);
  check('bad filter value: join refused', st2 === 'CHANNEL_ERROR', [st2, String(cbad._lastError)]);
  const cbad2 = sa.channel('bad-filter2').on('postgres_changes', { event: '*', schema: 'public', table: 'rt_todos', filter: 'secret=eq.x' }, () => {});
  check('filter on unreadable column: refused', await subscribe(cbad2) === 'CHANNEL_ERROR', String(cbad2._lastError));

  await sa.removeAllChannels();
  await sbb.removeAllChannels();
}

async function testBroadcast() {
  const ra = { token: tok('alice') };
  const rb = { token: tok('bob') };
  const A = await client(ra), B = await client(rb);
  const gotA = [], gotB = [];
  const ca = A.channel('room1', { config: { broadcast: { self: true, ack: true } } }).on('broadcast', { event: 'msg' }, (p) => gotA.push(p.payload));
  const cb = B.channel('room1', { config: { broadcast: { self: false } } }).on('broadcast', { event: 'msg' }, (p) => gotB.push(p.payload));
  check('broadcast: join A', await subscribe(ca) === 'SUBSCRIBED');
  check('broadcast: join B', await subscribe(cb) === 'SUBSCRIBED');
  const ack = await ca.send({ type: 'broadcast', event: 'msg', payload: { from: 'A', n: 1 } });
  check('broadcast: ack', ack === 'ok', ack);
  await cb.send({ type: 'broadcast', event: 'msg', payload: { from: 'B' } });
  await waitFor(() => gotA.length >= 2 && gotB.length >= 1);
  await sleep(200);
  check('broadcast: B receives A', gotB.length === 1 && gotB[0].from === 'A', gotB);
  check('broadcast: self=true echoes to A', gotA.some((p) => p.from === 'A'), gotA);
  check('broadcast: A receives B', gotA.some((p) => p.from === 'B'), gotA);
  check('broadcast: self=false does not echo to B', !gotB.some((p) => p.from === 'B'), gotB);

  // server side: realtime.send()
  psql(`SELECT realtime.send('{"srv": true}', 'msg', 'room1', false)`);
  psql(`BEGIN; SELECT realtime.send('{"rolled": "back"}', 'msg', 'room1', false); ROLLBACK`);
  psql(`BEGIN; SAVEPOINT s; SELECT realtime.send('{"sub": "aborted"}', 'msg', 'room1', false); ROLLBACK TO s; SELECT realtime.send('{"after": 1}', 'msg', 'room1', false); COMMIT`);
  await waitFor(() => gotB.length >= 3);
  await sleep(300);
  check('realtime.send() reaches subscribers', gotA.some((p) => p.srv) && gotB.some((p) => p.srv), [gotA, gotB]);
  check('realtime.send() is transactional (rollback, savepoint)', !gotB.some((p) => p.rolled || p.sub) && gotB.some((p) => p.after === 1), gotB);

  // private channels (RLS on realtime.messages)
  const pa = A.channel('private-shared', { config: { private: true, broadcast: { ack: true } } }).on('broadcast', { event: 'x' }, (p) => gotA.push(p.payload));
  const pb = B.channel('private-shared', { config: { private: true } }).on('broadcast', { event: 'x' }, (p) => gotB.push(p.payload));
  check('private: alice joins private-shared', await subscribe(pa) === 'SUBSCRIBED');
  check('private: bob joins private-shared', await subscribe(pb) === 'SUBSCRIBED');
  const pba = B.channel('private-alice-room', { config: { private: true } });
  const stp = await subscribe(pba);
  check('private: bob refused on private-alice-room', stp === 'CHANNEL_ERROR' && /Unauthorized/.test(String(pba._lastError)), [stp, String(pba._lastError)]);
  const paa = A.channel('private-alice-room', { config: { private: true, broadcast: { ack: true } } });
  check('private: alice may join private-alice-room', await subscribe(paa) === 'SUBSCRIBED');
  check('private: write allowed on private-shared', await pa.send({ type: 'broadcast', event: 'x', payload: { p: 1 } }) === 'ok');
  check('private: write refused on read-only topic', await paa.send({ type: 'broadcast', event: 'x', payload: { p: 2 } }) !== 'ok');
  psql(`SELECT realtime.send('{"priv": 1}', 'x', 'private-shared')`);
  psql(`SELECT realtime.send('{"pub": 1}', 'x', 'private-shared', false)`);
  await waitFor(() => gotB.some((p) => p.priv));
  await sleep(200);
  check('private: broadcast reaches other member', gotB.some((p) => p.p === 1), gotB);
  check('private: realtime.send(private) delivered to private channel only', gotB.some((p) => p.priv) && !gotB.some((p) => p.pub), gotB);

  await A.removeAllChannels(); await B.removeAllChannels();
}

async function testPresence() {
  const A = await client({ token: tok('alice') }), B = await client({ token: tok('bob') });
  const ca = A.channel('lobby', { config: { presence: { key: 'alice' } } });
  const cb = B.channel('lobby', { config: { presence: { key: 'bob' } } });
  const joins = [], leaves = [];
  ca.on('presence', { event: 'sync' }, () => {}).on('presence', { event: 'join' }, (e) => joins.push(e.key))
    .on('presence', { event: 'leave' }, (e) => leaves.push(e.key));
  cb.on('presence', { event: 'sync' }, () => {});
  check('presence: join A', await subscribe(ca) === 'SUBSCRIBED');
  check('presence: join B', await subscribe(cb) === 'SUBSCRIBED');
  check('presence: track A', await ca.track({ name: 'Alice' }) === 'ok');
  check('presence: track B', await cb.track({ name: 'Bob' }) === 'ok');
  const both = () => Object.keys(ca.presenceState()).sort().join() === 'alice,bob' && Object.keys(cb.presenceState()).sort().join() === 'alice,bob';
  check('presence: sync state on both clients', await waitFor(both), [ca.presenceState(), cb.presenceState()]);
  check('presence: metas carry tracked fields', (ca.presenceState().bob || [])[0] && ca.presenceState().bob[0].name === 'Bob', ca.presenceState());
  check('presence: join events', joins.includes('bob'), joins);
  await cb.track({ name: 'Bob2' });
  check('presence: re-track updates meta', await waitFor(() => (ca.presenceState().bob || []).length === 1 && ca.presenceState().bob[0].name === 'Bob2'), ca.presenceState());
  await cb.untrack();
  check('presence: untrack -> leave', await waitFor(() => leaves.includes('bob') && !ca.presenceState().bob), [leaves, ca.presenceState()]);
  await cb.track({ name: 'Bob3' });
  await waitFor(() => !!ca.presenceState().bob);
  // a late joiner gets the full state
  const C = await client({ token: tok('carol') });
  const cc = C.channel('lobby', { config: { presence: { key: 'carol' } } }).on('presence', { event: 'sync' }, () => {});
  await subscribe(cc);
  check('presence: late joiner receives presence_state', await waitFor(() => Object.keys(cc.presenceState()).sort().join() === 'alice,bob'), cc.presenceState());
  B.realtime.disconnect();
  check('presence: disconnect -> leave', await waitFor(() => !ca.presenceState().bob), ca.presenceState());
  await A.removeAllChannels(); await C.removeAllChannels();
}

async function testTokens() {
  const shortTok = tok('alice', { exp: now() + 3 });
  const X = await client({ token: shortTok });
  const yref = { token: shortTok };
  const Y = await client(yref);
  const sx = [], gy = [];
  const cx = X.channel('tok').on('system', {}, (p) => sx.push(p));
  const cy = Y.channel('tok').on('broadcast', { event: 'after' }, (p) => gy.push(p.payload));
  check('token: join with short-lived JWT', await subscribe(cx) === 'SUBSCRIBED');
  check('token: second client', await subscribe(cy) === 'SUBSCRIBED');
  yref.token = tok('alice');
  await Y.realtime.setAuth();          // pushes access_token on its channels
  await sleep(5000);
  check('token: expired channel is closed (system error, phx_close)',
    cx._statuses.some((s) => s === 'CHANNEL_ERROR' || s === 'CLOSED'), cx._statuses);
  psql(`SELECT realtime.send('{"t": 1}', 'after', 'tok', false)`);
  check('token: refreshed channel keeps working', await waitFor(() => gy.length === 1), gy);
  // invalid token in access_token closes the channel
  const Z = await client({ token: tok('zed') });
  const sz = [];
  const cz = Z.channel('tok2').on('system', {}, (p) => sz.push(p));
  await subscribe(cz);
  cz.channelAdapter.push('access_token', { access_token: 'aaa.bbb.ccc' });
  check('token: bad access_token closes the channel', await waitFor(() => cz._statuses.some((s) => s === 'CHANNEL_ERROR' || s === 'CLOSED')), cz._statuses);
  // bad token at join
  const W = await client({ token: 'aaa.bbb.ccc' });
  const cw = W.channel('tok3');
  check('token: invalid JWT refused at join', await subscribe(cw) === 'CHANNEL_ERROR', String(cw._lastError));
  for (const c of [X, Y, Z, W]) await c.removeAllChannels();
}

async function testProtocol() {
  // vsn 1.0.0 object serializer
  const w1 = await raw('vsn=1.0.0', tok('alice'));
  w1.send(JSON.stringify({ topic: 'phoenix', event: 'heartbeat', payload: {}, ref: '1' }));
  w1.send(JSON.stringify({ topic: 'realtime:v1', event: 'phx_join', payload: { config: {} }, ref: '2', join_ref: '2' }));
  w1.send(JSON.stringify({ topic: 'realtime:none', event: 'broadcast', payload: { type: 'broadcast', event: 'e', payload: {} }, ref: '3', join_ref: '9' }));
  w1.send('not json');
  await waitFor(() => w1.msgs.length >= 3);
  const m = w1.msgs.map(arr);
  check('vsn1: heartbeat reply', m.some((x) => x.topic === 'phoenix' && x.event === 'phx_reply' && x.ref === '1' && x.payload.status === 'ok'), m);
  check('vsn1: join reply', m.some((x) => x.topic === 'realtime:v1' && x.ref === '2' && x.payload.status === 'ok'), m);
  check('vsn1: unmatched topic error', m.some((x) => x.ref === '3' && x.payload.status === 'error'), m);
  // leave
  w1.send(JSON.stringify({ topic: 'realtime:v1', event: 'phx_leave', payload: {}, ref: '4', join_ref: '2' }));
  await waitFor(() => w1.msgs.map(arr).some((x) => x.event === 'phx_close'));
  check('phx_leave -> reply + phx_close', w1.msgs.map(arr).some((x) => x.ref === '4' && x.payload.status === 'ok') &&
    w1.msgs.map(arr).some((x) => x.event === 'phx_close'), w1.msgs);
  // ping/pong
  let pong = false;
  w1.on('pong', () => { pong = true; });
  w1.ping('abc');
  check('WebSocket ping -> pong', await waitFor(() => pong));
  // close handshake
  let closeCode = null;
  w1.on('close', (c) => { closeCode = c; });
  w1.close(1000, 'bye');
  check('close handshake echoed', await waitFor(() => closeCode === 1000), closeCode);

  // oversized message -> 1009
  const w2 = await raw();
  let c2 = null;
  w2.on('close', (c) => { c2 = c; });
  w2.send('x'.repeat(1100 * 1024));
  check('message above pg_restapi.realtime_max_message_size -> 1009', await waitFor(() => c2 === 1009), c2);

  // invalid UTF-8 text -> 1007 (raw frame)
  const s = await rawSocket();
  s.write(frame(0x1, Buffer.from([0xc3, 0x28])));
  check('invalid UTF-8 -> close 1007', await waitFor(() => s.closeCode === 1007), s.closeCode);
  s.destroy();
  // unmasked frame -> 1002
  const s2 = await rawSocket();
  s2.write(Buffer.from([0x81, 0x02, 0x68, 0x69]));
  check('unmasked client frame -> close 1002', await waitFor(() => s2.closeCode === 1002), s2.closeCode);
  s2.destroy();
  // fragmented message with an interleaved ping
  const s3 = await rawSocket();
  const join = JSON.stringify(['1', '1', 'realtime:frag', 'phx_join', { config: {} }]);
  s3.write(frame(0x1, Buffer.from(join.slice(0, 10)), false));
  s3.write(frame(0x9, Buffer.from('p')));
  s3.write(frame(0x0, Buffer.from(join.slice(10, 20)), false));
  s3.write(frame(0x0, Buffer.from(join.slice(20)), true));
  check('fragmented message + interleaved ping', await waitFor(() => s3.texts.some((t) => t.includes('"phx_reply"') && t.includes('realtime:frag')) && s3.pongs > 0), [s3.texts, s3.pongs]);
  s3.destroy();
  // binary broadcast push (type 0x03) relayed
  const b1 = await raw(), b2 = await raw();
  b1.send(JSON.stringify(['1', '1', 'realtime:bin', 'phx_join', { config: { broadcast: { ack: true } } }]));
  b2.send(JSON.stringify(['1', '1', 'realtime:bin', 'phx_join', { config: {} }]));
  await waitFor(() => b1.msgs.length && b2.msgs.length);
  const parts = [Buffer.from('1'), Buffer.from('2'), Buffer.from('realtime:bin'), Buffer.from('ev'), Buffer.alloc(0)];
  b1.send(Buffer.concat([Buffer.from([0x03, 1, 1, 12, 2, 0, 0]), ...parts, Buffer.from([1, 2, 3, 255])]));
  check('binary broadcast relayed as type 0x04', await waitFor(() => b2.msgs.some((x) => Buffer.isBuffer(x) && x[0] === 0x04 && x.slice(-4).equals(Buffer.from([1, 2, 3, 255])))), b2.msgs);
  check('binary broadcast ack', await waitFor(() => b1.msgs.map((x) => (Buffer.isBuffer(x) ? {} : arr(x))).some((x) => x.ref === '2' && x.payload.status === 'ok')), b1.msgs);
  b1.close(); b2.close();

  // per-connection rate limit (pg_restapi.realtime_max_events_per_second = 100)
  const rl = await raw();
  for (let i = 0; i < 300; i++) rl.send(JSON.stringify([null, 'h' + i, 'phoenix', 'heartbeat', {}]));
  await sleep(1000);
  const replies = rl.msgs.length;
  check('rate limit: burst above the limit is dropped', replies >= 100 && replies < 200, replies);
  await sleep(1100);
  rl.send(JSON.stringify([null, 'again', 'phoenix', 'heartbeat', {}]));
  check('rate limit: allowed again after refill', await waitFor(() => rl.msgs.some((m) => arr(m).ref === 'again')));
  rl.close();

  // deeply nested JSON: ignored, and the server keeps serving (it used to end the worker)
  const dn = await rawSocket();
  dn.write(frame(0x1, Buffer.from('['.repeat(200000))));
  await sleep(500);
  dn.write(frame(0x1, Buffer.from(JSON.stringify(['1', 'n1', 'phoenix', 'heartbeat', {}]))));
  check('deeply nested message ignored, connection still served', await waitFor(() => dn.texts.some((t) => t.includes('"n1"'))), dn.texts);
  dn.destroy();
  const dn2 = await rawSocket();
  dn2.write(frame(0x1, Buffer.from(JSON.stringify(['1', '1', 'realtime:bin', 'phx_join', { config: {} }]))));
  await waitFor(() => dn2.texts.length > 0);
  dn2.write(frame(0x2, Buffer.concat([Buffer.from([0x03, 1, 1, 12, 2, 0, 1]), Buffer.from('12realtime:binev'), Buffer.from('['.repeat(200000))])));
  await sleep(500);
  dn2.destroy();
  const alive = await httpRaw('GET /rest/v1/ HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n');
  check('deeply nested messages: server still answers', /^HTTP\/1.1 /.test(alive), alive.slice(0, 40));

  // postgres_changes entries are limited per channel
  const pgmany = await raw();
  pgmany.send(JSON.stringify(['1', '1', 'realtime:many', 'phx_join',
    { config: { postgres_changes: Array.from({ length: 101 }, () => ({ event: '*', schema: 'public', table: 'rt_public' })) } }]));
  check('more than 100 postgres_changes entries refused', await waitFor(() => pgmany.msgs.map(arr).some((x) => x.topic === 'realtime:many' &&
    x.payload.status === 'error' && /too many postgres_changes/.test(JSON.stringify(x.payload)))), pgmany.msgs);
  pgmany.close();

  // bad handshakes
  const r1 = await httpRaw('GET /realtime/v1/websocket HTTP/1.1\r\nHost: x\r\n\r\n');
  check('plain GET on realtime path -> 400', /^HTTP\/1.1 400/.test(r1), r1.slice(0, 40));
  const r2 = await httpRaw('GET /realtime/v1/websocket HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 8\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n');
  check('wrong Sec-WebSocket-Version -> 400', /^HTTP\/1.1 400/.test(r2), r2.slice(0, 40));
}

function frame(op, payload, fin = true, rsv1 = false) {
  const mask = crypto.randomBytes(4);
  const len = payload.length;
  const b0 = (fin ? 0x80 : 0) | (rsv1 ? 0x40 : 0) | op;
  const hdr = len < 126 ? Buffer.from([b0, 0x80 | len])
    : len < 65536 ? Buffer.from([b0, 0x80 | 126, len >> 8, len & 255])
      : Buffer.concat([Buffer.from([b0, 0x80 | 127]), (() => { const b = Buffer.alloc(8); b.writeBigUInt64BE(BigInt(len)); return b; })()]);
  const body = Buffer.from(payload.map((b, i) => b ^ mask[i & 3]));
  return Buffer.concat([hdr, mask, body]);
}
// minimal client over a TCP socket (to send invalid frames, or not read)
function rawSocket(path = '/realtime/v1/websocket?vsn=2.0.0&apikey=' + ANON, extraHeaders = '') {
  return new Promise((resolve) => {
    const s = connectRaw();
    s.texts = []; s.pongs = 0; s.closeCode = null; s.bytes = 0; s.frames = []; s.head = '';
    let buf = Buffer.alloc(0), upgraded = false;
    s.on('data', (d) => {
      s.bytes += d.length;
      buf = Buffer.concat([buf, d]);
      if (!upgraded) {
        const i = buf.indexOf('\r\n\r\n');
        if (i < 0) return;
        upgraded = true; s.head = buf.slice(0, i).toString(); buf = buf.slice(i + 4); resolve(s);
      }
      for (;;) {
        if (buf.length < 2) break;
        let len = buf[1] & 127, off = 2;
        if (len === 126) { if (buf.length < 4) break; len = buf.readUInt16BE(2); off = 4; }
        else if (len === 127) { if (buf.length < 10) break; len = Number(buf.readBigUInt64BE(2)); off = 10; }
        if (buf.length < off + len) break;
        const op = buf[0] & 15, p = buf.slice(off, off + len);
        s.frames.push({ op, rsv1: (buf[0] & 0x40) !== 0, p });
        if (op === 1 && !(buf[0] & 0x40)) s.texts.push(p.toString());
        if (op === 10) s.pongs++;
        if (op === 8) s.closeCode = p.length >= 2 ? p.readUInt16BE(0) : 1005;
        buf = buf.slice(off + len);
      }
    });
    s.on('error', () => {});
    s.write(`GET ${path} HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: ${crypto.randomBytes(16).toString('base64')}\r\n${extraHeaders}\r\n`);
  });
}
function httpRaw(req) {
  return new Promise((resolve) => {
    const s = connectRaw();
    let out = '';
    s.on('data', (d) => { out += d.toString(); });
    s.on('close', () => resolve(out));
    s.on('error', () => resolve(out));
    s.write(req);
  });
}

// ---------------------------------------------------------------- replay
// collect broadcasts of a channel (any event)
function bcCollector(ch) {
  const got = [];
  ch.on('broadcast', { event: '*' }, (p) => got.push(p));
  return got;
}
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

async function testReplay() {
  const A = await client({ token: tok('alice') }), B = await client({ token: tok('bob') });
  psql(`SELECT realtime.send('{"n": 0}', 'msg', 'replay-room', true)`);
  await sleep(50);
  const since = Date.now();
  await sleep(50);
  psql(`SELECT realtime.send(jsonb_build_object('n', g), 'msg', 'replay-room', true) FROM generate_series(1, 4) g`);
  psql(`SELECT realtime.send('{"n": 5}', 'secret', 'replay-room', true)`);
  psql(`SELECT realtime.send('{"n": 6}', 'msg', 'replay-room', false)`);      // public: not replayed
  psql(`BEGIN; SELECT realtime.send('{"n": 7}', 'msg', 'replay-room', true); ROLLBACK`);
  check('replay: realtime.send() stores messages (not rolled back ones)',
    psql(`SELECT string_agg(payload->>'n', ',' ORDER BY inserted_at) FROM realtime.messages WHERE topic = 'replay-room'`) === '0,1,2,3,4,5,6');

  const ca = A.channel('replay-room', { config: { private: true, broadcast: { replay: { since } } } });
  const ga = bcCollector(ca);
  check('replay: alice joins with replay', await subscribe(ca) === 'SUBSCRIBED', String(ca._lastError));
  await waitFor(() => ga.length >= 5);
  await sleep(200);
  check('replay: messages since the timestamp, in order, private only', ga.map((p) => p.payload.n).join() === '1,2,3,4,5', ga.map((p) => p.payload));
  check('replay: meta {replayed: true, id}', ga.length && ga.every((p) => p.meta && p.meta.replayed === true && UUID_RE.test(p.meta.id)), ga.map((p) => p.meta));
  const ids = psql(`SELECT string_agg(id::text, ',' ORDER BY inserted_at) FROM realtime.messages WHERE topic = 'replay-room' AND private AND payload->>'n' <> '0'`);
  check('replay: meta.id is the realtime.messages id', ga.map((p) => p.meta && p.meta.id).join() === ids, [ids, ga.map((p) => p.meta)]);
  check('replay: event names kept', ga.map((p) => p.event).join() === 'msg,msg,msg,msg,secret', ga.map((p) => p.event));

  // live broadcast after the join: meta.id = stored id, no replayed flag
  psql(`SELECT realtime.send('{"live": 1}', 'msg', 'replay-room', true)`);
  await waitFor(() => ga.some((p) => p.payload.live));
  const live = ga.find((p) => p.payload.live);
  const liveId = psql(`SELECT id FROM realtime.messages WHERE payload->>'live' = '1'`);
  check('live realtime.send(): meta.id = stored row id', live && live.meta && live.meta.id === liveId && !live.meta.replayed, [live, liveId]);

  // limit: the newest n, oldest first
  const cl = A.channel('replay-room', { config: { private: true, broadcast: { replay: { since, limit: 2 } } } });
  const A2 = await client({ token: tok('alice') });
  const cl2 = A2.channel('replay-room', { config: { private: true, broadcast: { replay: { since, limit: 2 } } } });
  const gl = bcCollector(cl2);
  check('replay: join with limit 2', await subscribe(cl2) === 'SUBSCRIBED');
  await waitFor(() => gl.length >= 2);
  await sleep(200);
  check('replay: limit returns the newest messages, oldest first', gl.map((p) => p.payload.n === undefined ? 'live' : p.payload.n).join() === '5,live', gl.map((p) => p.payload));
  A.removeChannel(cl);

  // limit is capped at 25
  psql(`SELECT realtime.send(jsonb_build_object('c', g), 'msg', 'replay-room-cap', true) FROM generate_series(1, 30) g`);
  const cc = A2.channel('replay-room-cap', { config: { private: true, broadcast: { replay: { since, limit: 100 } } } });
  const gc = bcCollector(cc);
  check('replay: join with limit 100', await subscribe(cc) === 'SUBSCRIBED');
  await waitFor(() => gc.length >= 25);
  await sleep(300);
  check('replay: limit capped at 25 (newest)', gc.length === 25 && gc[0].payload.c === 6 && gc[24].payload.c === 30, [gc.length, gc[0] && gc[0].payload]);

  // RLS: bob does not get the "secret" event
  const cb = B.channel('replay-room', { config: { private: true, broadcast: { replay: { since } } } });
  const gb = bcCollector(cb);
  check('replay: bob joins with replay', await subscribe(cb) === 'SUBSCRIBED');
  await waitFor(() => gb.length >= 5);
  await sleep(300);
  check('replay: RLS SELECT policy filters replayed rows per user', gb.length === 5 && !gb.some((p) => p.event === 'secret'), gb.map((p) => [p.event, p.payload]));
  // a user who may not read the topic cannot join at all
  const cd = B.channel('private-alice-x', { config: { private: true, broadcast: { replay: { since } } } });
  check('replay: unauthorized topic refused', await subscribe(cd) === 'CHANNEL_ERROR', String(cd._lastError));

  // public channels: refused by the client library and by the server
  let threw = null;
  try { A.channel('replay-pub', { config: { broadcast: { replay: { since } } } }); } catch (e) { threw = String(e); }
  check('replay: the client library refuses replay on a public channel', /public channel/.test(threw || ''), threw);
  const w = await raw('vsn=2.0.0', tok('alice'));
  w.send(JSON.stringify(['1', '1', 'realtime:replay-pub', 'phx_join', { config: { broadcast: { replay: { since } } } }]));
  w.send(JSON.stringify(['2', '2', 'realtime:replay-room', 'phx_join', { config: { private: true, broadcast: { replay: { since: 'yesterday' } } } }]));
  w.send(JSON.stringify(['3', '3', 'realtime:replay-room-x', 'phx_join', { config: { private: true, broadcast: { replay: { since, limit: 0 } } } }]));
  await waitFor(() => w.msgs.length >= 3);
  const wm = w.msgs.map(arr);
  const reply = (r) => wm.find((x) => x.ref === r && x.event === 'phx_reply') || {};
  check('replay: server refuses replay on a public channel', reply('1').payload && reply('1').payload.status === 'error' &&
    /UnableToReplayMessages.*private/.test(reply('1').payload.response.reason), reply('1'));
  check('replay: invalid since / limit refused', reply('2').payload && reply('2').payload.status === 'error' &&
    reply('3').payload && reply('3').payload.status === 'error', [reply('2'), reply('3')]);
  w.close();

  // client broadcasts with persist (vsn 2.0.0)
  const cp = A2.channel('replay-room-p', { config: { private: true, broadcast: { ack: true } } });
  check('persist: alice joins replay-room-p', await subscribe(cp) === 'SUBSCRIBED');
  const r1 = await cp.send({ type: 'broadcast', event: 'kept', payload: { k: 1 }, persist: true });
  const r2 = await cp.send({ type: 'broadcast', event: 'kept', payload: { k: 2 }, persist: { ttl: 3600 } });
  const r3 = await cp.send({ type: 'broadcast', event: 'gone', payload: { k: 3 } });
  check('persist: sends acknowledged', r1 === 'ok' && r2 === 'ok' && r3 === 'ok', [r1, r2, r3]);
  check('persist: stored (with ttl -> expires_at), plain send not stored',
    psql(`SELECT string_agg((payload->>'k') || ':' || (expires_at IS NOT NULL), ',' ORDER BY inserted_at) FROM realtime.messages WHERE topic = 'replay-room-p'`) === '1:false,2:true',
    psql(`SELECT string_agg(payload::text, ',') FROM realtime.messages WHERE topic = 'replay-room-p'`));
  const cbp = B.channel('replay-room-p', { config: { private: true, broadcast: { ack: true, replay: { since } } } });
  const gbp = bcCollector(cbp);
  check('persist: bob joins with replay', await subscribe(cbp) === 'SUBSCRIBED');
  await waitFor(() => gbp.length >= 2);
  check('persist: persisted client broadcasts are replayed', gbp.map((p) => p.payload.k).join() === '1,2', gbp.map((p) => p.payload));
  const r4 = await cbp.send({ type: 'broadcast', event: 'kept', payload: { k: 4 }, persist: true });
  check('persist: refused without INSERT rights (error text returned)', r4 !== 'ok' && /Unauthorized/.test(r4), r4);
  // the INSERT policies see the stored row itself (rt_no_forged refuses event 'forged')
  const r5 = await cp.send({ type: 'broadcast', event: 'forged', payload: { k: 5 }, persist: true });
  check('persist: INSERT policy applied to the stored event/payload', r5 !== 'ok' &&
    psql(`SELECT count(*) FROM realtime.messages WHERE topic = 'replay-room-p' AND event = 'forged'`) === '0', r5);

  // realtime.broadcast_changes() from a trigger
  const cbc = A2.channel('replay-room-bc', { config: { private: true } });
  const gbc = bcCollector(cbc);
  check('broadcast_changes: join', await subscribe(cbc) === 'SUBSCRIBED');
  psql(`INSERT INTO rt_bc VALUES (1, 'a'); UPDATE rt_bc SET v = 'b'; DELETE FROM rt_bc`);
  await waitFor(() => gbc.length >= 3);
  const ops = gbc.map((p) => p.payload);
  check('broadcast_changes: INSERT/UPDATE/DELETE payloads', gbc.map((p) => p.event).join() === 'INSERT,UPDATE,DELETE' &&
    ops[0].record.v === 'a' && ops[0].old_record === null && ops[1].record.v === 'b' && ops[1].old_record.v === 'a' &&
    ops[2].record === null && ops[2].old_record.id === 1 && ops[0].table === 'rt_bc' && ops[0].schema === 'public', ops);

  // replication_ready
  const crr = A2.channel('rr', { config: { broadcast: { replication_ready: true } } });
  const sys = [];
  crr.on('system', {}, (p) => sys.push(p));
  check('replication_ready: join', await subscribe(crr) === 'SUBSCRIBED');
  check('replication_ready: system message', await waitFor(() => sys.some((p) => p.status === 'ok' && p.message === 'Replication connection established' && p.extension === 'system')), sys);

  // retention: old and expired rows are deleted by the worker
  psql(`INSERT INTO realtime.messages (topic, extension, event, payload, inserted_at) VALUES
        ('replay-room-old', 'broadcast', 'msg', '{"old": 1}', now() - interval '3 days'),
        ('replay-room-old', 'broadcast', 'msg', '{"old": 2}', now() - interval '20 hours')`);
  psql(`INSERT INTO realtime.messages (topic, extension, event, payload, expires_at) VALUES
        ('replay-room-old', 'broadcast', 'msg', '{"expired": 1}', now() - interval '1 second')`);
  psql(`ALTER SYSTEM SET pg_restapi.realtime_message_retention = '1d'`); psql('SELECT pg_reload_conf()');
  const cleaned = await waitFor(() => psql(`SELECT string_agg(payload::text, ',') FROM realtime.messages WHERE topic = 'replay-room-old'`) === '{"old": 2}', 8000, 200);
  check('retention: rows older than pg_restapi.realtime_message_retention and expired rows deleted', cleaned,
    psql(`SELECT string_agg(payload::text, ',') FROM realtime.messages WHERE topic = 'replay-room-old'`));
  check('retention: recent rows kept', Number(psql(`SELECT count(*) FROM realtime.messages WHERE topic = 'replay-room'`)) >= 7);
  psql(`ALTER SYSTEM RESET pg_restapi.realtime_message_retention`); psql('SELECT pg_reload_conf()');

  for (const c of [A, A2, B]) await c.removeAllChannels();
}

// ---------------------------------------------------------------- truncate
async function testTruncate() {
  const A = await client({ token: tok('alice') });
  const O = await client({ token: sign({ role: 'rt_other', sub: 'other', exp: now() + 3600 }) });
  const all = [], only = [], ins = [], filt = [], other = [];
  const c1 = A.channel('tr-all').on('postgres_changes', { event: '*', schema: 'public', table: 'rt_trunc' }, (p) => all.push(p));
  const c2 = A.channel('tr-only').on('postgres_changes', { event: 'TRUNCATE', schema: 'public', table: 'rt_trunc' }, (p) => only.push(p));
  const c3 = A.channel('tr-ins').on('postgres_changes', { event: 'INSERT', schema: 'public', table: 'rt_trunc' }, (p) => ins.push(p));
  const c4 = A.channel('tr-filt').on('postgres_changes', { event: '*', schema: 'public', table: 'rt_trunc', filter: 'id=eq.1' }, (p) => filt.push(p));
  const c5 = O.channel('tr-other').on('postgres_changes', { event: '*', schema: 'public', table: 'rt_trunc' }, (p) => other.push(p));
  for (const [n, c] of [['*', c1], ['TRUNCATE', c2], ['INSERT', c3], ['filtered', c4], ['rt_other', c5]])
    check(`truncate: subscribe (${n})`, await subscribe(c) === 'SUBSCRIBED', String(c._lastError));
  await sleep(500);
  psql(`INSERT INTO rt_trunc VALUES (1, 'a'), (2, 'b')`);
  await waitFor(() => ins.length >= 2 && other.length >= 2);
  psql(`REVOKE SELECT ON rt_trunc FROM rt_other`);
  psql(`TRUNCATE rt_trunc`);
  psql(`INSERT INTO rt_trunc VALUES (3, 'c')`);
  await waitFor(() => ins.length >= 3 && all.length >= 4);
  await sleep(500);
  const t = all.find((p) => p.eventType === 'TRUNCATE');
  check('truncate: "*" subscriber gets TRUNCATE in commit order', all.map((p) => p.eventType).join() === 'INSERT,INSERT,TRUNCATE,INSERT', all.map((p) => p.eventType));
  check('truncate: payload {schema, table, commit_timestamp, eventType, new: {}, old: {}}', t && t.schema === 'public' && t.table === 'rt_trunc' &&
    !isNaN(Date.parse(t.commit_timestamp)) && JSON.stringify(t.new) === '{}' && JSON.stringify(t.old) === '{}' && t.errors === null, t);
  check('truncate: "TRUNCATE" subscriber gets only TRUNCATE', only.length === 1 && only[0].eventType === 'TRUNCATE', only.map((p) => p.eventType));
  check('truncate: "INSERT" subscriber does not get TRUNCATE', ins.length === 3 && ins.every((p) => p.eventType === 'INSERT'), ins.map((p) => p.eventType));
  check('truncate: filtered "*" subscription gets TRUNCATE (rows it watched are gone)', filt.map((p) => p.eventType).join() === 'INSERT,TRUNCATE', filt.map((p) => p.eventType));
  check('truncate: role without SELECT privilege does not get it', other.length === 2 && !other.some((p) => p.eventType === 'TRUNCATE'), other.map((p) => p.eventType));
  psql(`GRANT SELECT ON rt_trunc TO rt_other`);
  const bad = A.channel('tr-bad').on('postgres_changes', { event: 'TRUNCATED', schema: 'public', table: 'rt_trunc' }, () => {});
  check('truncate: unknown event name refused', await subscribe(bad) === 'CHANNEL_ERROR', String(bad._lastError));
  await A.removeAllChannels(); await O.removeAllChannels();
}

// ---------------------------------------------------------------- compression
const PMD = 'Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n';
// compress one message as a client would (no context takeover): raw deflate,
// sync flush, without the final 00 00 ff ff
function deflateMsg(buf) {
  const z = zlib.deflateRawSync(buf, { finishFlush: zlib.constants.Z_SYNC_FLUSH });
  return z.slice(0, z.length - 4);
}
function inflateMsg(buf) {
  return zlib.inflateRawSync(Buffer.concat([buf, Buffer.from([0, 0, 255, 255])]), { finishFlush: zlib.constants.Z_SYNC_FLUSH });
}
const extOf = (s) => ((/sec-websocket-extensions: *([^\r\n]*)/i.exec(s.head) || [])[1] || null);

async function testCompression() {
  // negotiation
  const n1 = await rawSocket(undefined, PMD);
  check('deflate: negotiated with no context takeover', extOf(n1) === 'permessage-deflate; server_no_context_takeover; client_no_context_takeover', n1.head);
  n1.destroy();
  const n2 = await rawSocket(undefined, 'Sec-WebSocket-Extensions: permessage-deflate; server_max_window_bits=10\r\n');
  check('deflate: server_max_window_bits echoed', /server_max_window_bits=10$/.test(extOf(n2) || ''), extOf(n2));
  n2.destroy();
  const n3 = await rawSocket(undefined, 'Sec-WebSocket-Extensions: permessage-deflate; server_max_window_bits=8\r\n');
  check('deflate: server_max_window_bits=8 declined', extOf(n3) === null, extOf(n3));
  n3.destroy();
  const n4 = await rawSocket(undefined, 'Sec-WebSocket-Extensions: permessage-deflate; foo=1, permessage-deflate; server_no_context_takeover; server_no_context_takeover\r\nSec-WebSocket-Extensions: x-other, permessage-deflate; client_max_window_bits=15\r\n');
  check('deflate: invalid offers declined, a later valid one (other header line) accepted', /^permessage-deflate;/.test(extOf(n4) || ''), extOf(n4));
  n4.destroy();
  const n5 = await rawSocket(undefined, 'Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits=07\r\n');
  check('deflate: invalid window bits declined', extOf(n5) === null, extOf(n5));
  n5.destroy();

  // compressed frames both ways (raw socket)
  const s = await rawSocket(undefined, PMD);
  const topic = 'realtime:z' + 'z'.repeat(200);
  s.write(frame(0x1, deflateMsg(Buffer.from(JSON.stringify(['1', '1', topic, 'phx_join', { config: {} }]))), true, true));
  await waitFor(() => s.frames.some((f) => f.op === 1));
  const f0 = s.frames.find((f) => f.op === 1);
  const reply = f0 && (f0.rsv1 ? inflateMsg(f0.p) : f0.p).toString();
  check('deflate: compressed join accepted, reply sent compressed (RSV1)', f0 && f0.rsv1 && /"phx_reply".*"ok"/.test(reply), [f0 && f0.rsv1, reply]);
  // fragmented compressed message: RSV1 on the first frame only
  const hb = deflateMsg(Buffer.from(JSON.stringify([null, 'hb-frag', 'phoenix', 'heartbeat', {}])));
  s.write(frame(0x1, hb.slice(0, 3), false, true));
  s.write(frame(0x0, hb.slice(3), true, false));
  // a small uncompressed message on the same connection
  s.write(frame(0x1, Buffer.from(JSON.stringify([null, 'hb-plain', 'phoenix', 'heartbeat', {}]))));
  await waitFor(() => s.frames.filter((f) => f.op === 1).length >= 3);
  const texts = s.frames.filter((f) => f.op === 1).map((f) => (f.rsv1 ? inflateMsg(f.p) : f.p).toString());
  check('deflate: fragmented compressed message', texts.some((t) => t.includes('hb-frag')), texts);
  check('deflate: uncompressed messages still accepted', texts.some((t) => t.includes('hb-plain')), texts);
  check('deflate: small replies are not compressed', s.frames.filter((f) => f.op === 1).slice(1).every((f) => !f.rsv1), s.frames.map((f) => f.rsv1));
  // large server broadcast arrives compressed and smaller
  psql(`SELECT realtime.send(jsonb_build_object('pad', repeat('abc', 20000)), 'big', 'z${'z'.repeat(200)}', false)`);
  await waitFor(() => s.frames.some((f) => f.op === 1 && f.rsv1 && inflateMsg(f.p).toString().includes('"big"')));
  const big = s.frames.find((f) => f.op === 1 && f.rsv1 && inflateMsg(f.p).toString().includes('"big"'));
  check('deflate: large broadcast compressed', big && big.p.length < 2000 && inflateMsg(big.p).length > 60000, big && big.p.length);
  s.destroy();

  // protocol errors
  const errCase = async (name, frames, code, ext = PMD) => {
    const c = await rawSocket(undefined, ext);
    for (const f of frames) c.write(f);
    check(name, await waitFor(() => c.closeCode === code), c.closeCode);
    c.destroy();
  };
  await errCase('deflate: RSV1 without negotiation -> 1002', [frame(0x1, deflateMsg(Buffer.from('{}')), true, true)], 1002, '');
  await errCase('deflate: RSV1 on a continuation frame -> 1002', [frame(0x1, Buffer.from('['), false), frame(0x0, Buffer.from(']'), true, true)], 1002);
  await errCase('deflate: RSV1 on a control frame -> 1002', [frame(0x9, Buffer.from('x'), true, true)], 1002);
  await errCase('deflate: corrupt compressed data -> 1007', [frame(0x1, Buffer.from([0xff, 0xff, 0xff, 0x00, 0x13]), true, true)], 1007);
  await errCase('deflate: compressed invalid UTF-8 text -> 1007', [frame(0x1, deflateMsg(Buffer.from([0x22, 0xc3, 0x28, 0x22])), true, true)], 1007);
  const bomb = deflateMsg(Buffer.alloc(8 * 1024 * 1024, 0x20));
  await errCase(`deflate: decompression bomb (${bomb.length} bytes -> 8MB) -> 1009`, [frame(0x2, bomb, true, true)], 1009);
  {
    // a client keeping its compression context although told not to
    const d = zlib.createDeflateRaw();
    const parts = [];
    d.on('data', (b) => parts.push(b));
    const flush = () => new Promise((r) => d.flush(zlib.constants.Z_SYNC_FLUSH, r));
    const msg = Buffer.from(JSON.stringify([null, 'ctx', 'phoenix', 'heartbeat', { pad: 'q'.repeat(300) }]));
    d.write(msg); await flush();
    const m1 = Buffer.concat(parts.splice(0));
    d.write(msg); await flush();
    const m2 = Buffer.concat(parts.splice(0));
    d.close();
    await errCase('deflate: context takeover by the client -> 1007',
      [frame(0x1, m1.slice(0, m1.length - 4), true, true), frame(0x1, m2.slice(0, m2.length - 4), true, true)], 1007);
  }

  // the client library over the "ws" package compressing everything it sends
  class WSZ extends WebSocket {
    constructor(url, protocols) { super(url, protocols, { perMessageDeflate: { threshold: 0 } }); }
  }
  const mk = async (sub) => {
    const ref = { token: tok(sub) };
    const c = createClient(URL, ANON, { accessToken: async () => ref.token, realtime: { transport: WSZ } });
    await c.realtime.setAuth();
    return c;
  };
  const X = await mk('alice'), Y = await mk('bob');
  const gy = [];
  const cx = X.channel('zroom', { config: { broadcast: { ack: true } } });
  const cy = Y.channel('zroom').on('broadcast', { event: 'z' }, (p) => gy.push(p.payload));
  check('deflate: js client (ws transport, compressing) subscribes', await subscribe(cx) === 'SUBSCRIBED' && await subscribe(cy) === 'SUBSCRIBED');
  check('deflate: compressed broadcast acknowledged', await cx.send({ type: 'broadcast', event: 'z', payload: { t: 'x'.repeat(5000) } }) === 'ok');
  check('deflate: compressed broadcast relayed', await waitFor(() => gy.length === 1 && gy[0].t.length === 5000), gy.length);
  await X.removeAllChannels(); await Y.removeAllChannels();

  // switched off
  psql(`ALTER SYSTEM SET pg_restapi.realtime_compression = off`); psql('SELECT pg_reload_conf()');
  await sleep(500);
  const off = await rawSocket(undefined, PMD);
  check('deflate: pg_restapi.realtime_compression = off -> not negotiated', extOf(off) === null, off.head);
  off.destroy();
  psql(`ALTER SYSTEM RESET pg_restapi.realtime_compression`); psql('SELECT pg_reload_conf()');
  await sleep(300);
}

async function testScale() {
  const N = 250;
  const socks = [];
  for (let i = 0; i < N; i++) socks.push(raw('vsn=2.0.0', ANON));
  const ws = await Promise.all(socks);
  ws.forEach((w, i) => w.send(JSON.stringify([String(i), String(i), 'realtime:fanout', 'phx_join', { config: {} }])));
  const joined = await waitFor(() => ws.every((w) => w.msgs.some((m) => arr(m).event === 'phx_reply')), 20000);
  check(`${N} concurrent sockets joined`, joined, ws.filter((w) => !w.msgs.length).length);
  // plus 20 client-library instances
  const sbs = [];
  const got = [];
  for (let i = 0; i < 20; i++) {
    const c = await client({ token: tok('u' + i) });
    const ch = c.channel('fanout').on('broadcast', { event: 'all' }, () => got.push(i));
    sbs.push([c, ch]);
  }
  const sts = await Promise.all(sbs.map(([, ch]) => subscribe(ch, 20000)));
  check('20 js clients subscribed alongside', sts.every((s) => s === 'SUBSCRIBED'), sts);
  psql(`SELECT realtime.send('{"all": true}', 'all', 'fanout', false)`);
  const ok = await waitFor(() => ws.every((w) => w.msgs.some((m) => arr(m).event === 'broadcast')) && got.length === 20, 20000);
  check(`server broadcast reached all ${N + 20} sockets`, ok, [ws.filter((w) => !w.msgs.some((m) => arr(m).event === 'broadcast')).length, got.length]);
  ws.forEach((w) => w.close());
  for (const [c] of sbs) await c.removeAllChannels();
  await sleep(500);
}

async function testSlowClient() {
  const slow = await rawSocket();
  slow.write(frame(0x1, Buffer.from(JSON.stringify(['1', '1', 'realtime:flood', 'phx_join', { config: {} }]))));
  await waitFor(() => slow.texts.length > 0);
  slow.pause();                                     // stop reading
  const fast = await raw();
  fast.send(JSON.stringify(['1', '1', 'realtime:flood', 'phx_join', { config: {} }]));
  await waitFor(() => fast.msgs.length > 0);
  const t0 = Date.now();
  for (let i = 0; i < 40; i++) {
    psql(`SELECT realtime.send(jsonb_build_object('i', g, 'pad', repeat('y', 200 * 1024)), 'big', 'flood', false) FROM generate_series(${i * 5}, ${i * 5 + 4}) g`);
    await sleep(30);
  }
  const fastOk = await waitFor(() => fast.msgs.filter((m) => arr(m).event === 'broadcast').length === 200, 30000);
  check('fast client got all 200 large broadcasts while another stalls', fastOk, fast.msgs.length);
  let slowClosed = false;
  slow.on('close', () => { slowClosed = true; });
  slow.on('end', () => { slowClosed = true; });
  slow.resume();
  check('slow client disconnected (write buffer limit)', await waitFor(() => slowClosed, 15000), slow.bytes);
  check('slow client did not receive everything', slow.texts.filter((t) => t.includes('"big"')).length < 200);
  // the worker is still responsive
  const t1 = Date.now();
  fast.send(JSON.stringify([null, '77', 'phoenix', 'heartbeat', {}]));
  check('worker responsive afterwards', await waitFor(() => fast.msgs.some((m) => arr(m).ref === '77')), Date.now() - t1);
  console.log(`#   flood took ${Date.now() - t0} ms`);
  fast.close();
}

async function testRestart() {
  if (!DATA) { console.log('#   skipped restart test (PGDATA_DIR not set)'); return; }
  const A = await client({ token: tok('alice') });
  const got = [];
  const ch = A.channel('restart').on('postgres_changes', { event: 'INSERT', schema: 'public', table: 'rt_public' }, (p) => got.push(p.new.id));
  check('restart: subscribed', await subscribe(ch) === 'SUBSCRIBED');
  ch._statuses.length = 0;
  execFileSync('pg_ctl', ['-D', DATA, '-l', LOG, '-w', 'restart'], { stdio: 'ignore' });
  const back = await waitFor(() => ch._statuses.includes('SUBSCRIBED'), 40000, 200);
  check('restart: client rejoined after server restart', back, ch._statuses);
  const sys = [];
  ch.on('system', {}, (p) => sys.push(p));
  await sleep(1500);
  psql(`INSERT INTO rt_public (id, v, n) VALUES (100, 'after restart', 1)`);
  check('restart: changes flow again', await waitFor(() => got.includes(100), 10000), got);
  await A.removeAllChannels();
}

(async () => {
  const only = process.argv[2];
  const tests = { protocol: testProtocol, pg: testPostgresChanges, broadcast: testBroadcast, presence: testPresence, tokens: testTokens, replay: testReplay, truncate: testTruncate, compression: testCompression, scale: testScale, slow: testSlowClient, restart: testRestart };
  for (const [name, fn] of Object.entries(tests)) {
    if (only && only !== name) continue;
    console.log(`# ${name}`);
    try { await fn(); } catch (e) { check(`${name}: no exception`, false, String(e && e.stack || e)); }
  }
  console.log(`# ${passes} passed, ${failures} failed`);
  process.exit(failures ? 1 : 0);
})();
