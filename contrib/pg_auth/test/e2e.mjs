// End-to-end test of pg_auth's /auth/v1 API with the js client
// library.  Needs a running server with pg_restapi (and pg_auth for the mail
// worker) preloaded and pg_auth installable in $PGDATABASE; see run.sh.
//
//   AUTH_BASE   http://127.0.0.1:18891   (pg_restapi; the client appends /auth/v1)
// A local SMTP sink and a fake OpenID Connect provider are started on free
// loopback ports; nothing leaves the machine.
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { createClient } from '@supabase/supabase-js';
import { sql, sqlAsync, startSmtpSink, startOidcProvider, totp, followRedirects } from './helpers.mjs';

const BASE = process.env.AUTH_BASE || 'http://127.0.0.1:18891';
const SITE = 'http://localhost:3000';

// ---------------------------------------------------------------- setup
const smtp = await startSmtpSink();
const oidcUser = { sub: 'oidc-user-42', email: 'oauth.user@example.test', email_verified: true, name: 'OIDC User' };
const oidc = await startOidcProvider({ clientId: 'client-1', clientSecret: 'secret-1', user: oidcUser });
after(() => { smtp.close(); oidc.close(); });

sql(`SET client_min_messages = warning;
     DROP TABLE IF EXISTS public.notes CASCADE;
     DROP EXTENSION IF EXISTS pg_auth CASCADE;
     CREATE EXTENSION pg_auth CASCADE;`);
const cfg = {
  site_url: SITE, api_external_url: BASE, uri_allow_list: `${SITE}/**`,
  smtp_url: `smtp://127.0.0.1:${smtp.port}`, smtp_tls: 'off', smtp_admin_email: 'auth@example.test',
  smtp_sender_name: 'pg_auth test', smtp_max_frequency: '0', refresh_token_reuse_interval: '0',
  external_anonymous_users_enabled: 'true', rate_limit_sign_in: '1000', rate_limit_verify: '1000',
  rate_limit_otp: '1000', rate_limit_email_sent: '1000', password_max_failures: '3',
};
sql(Object.entries(cfg).map(([k, v]) => `SELECT auth.configure('${k}', '${v}');`).join('\n'));
const ANON = sql(`SELECT auth.sign_api_key('anon')`);
const SERVICE = sql(`SELECT auth.sign_api_key('service_role')`);

// RLS through the RPC API: notes visible to their owner only
sql(`CREATE TABLE public.notes (id serial PRIMARY KEY, owner uuid NOT NULL DEFAULT auth.uid(), body text NOT NULL);
     ALTER TABLE public.notes ENABLE ROW LEVEL SECURITY;
     CREATE POLICY own_notes ON public.notes USING (owner = auth.uid()) WITH CHECK (owner = auth.uid());
     GRANT SELECT, INSERT ON public.notes TO authenticated;
     GRANT USAGE ON SEQUENCE public.notes_id_seq TO authenticated;
     CREATE OR REPLACE FUNCTION public.add_note(body text) RETURNS public.notes LANGUAGE sql
       AS 'INSERT INTO public.notes (body) VALUES (body) RETURNING *';
     CREATE OR REPLACE FUNCTION public.my_notes() RETURNS SETOF public.notes LANGUAGE sql
       AS 'SELECT * FROM public.notes ORDER BY id';
     CREATE OR REPLACE FUNCTION public.whoami() RETURNS jsonb LANGUAGE sql
       AS $$SELECT jsonb_build_object('uid', auth.uid(), 'role', auth.role(), 'email', auth.email(),
                                      'aal', auth.jwt() ->> 'aal')$$;
     REVOKE EXECUTE ON FUNCTION public.add_note(text), public.my_notes() FROM PUBLIC;
     GRANT EXECUTE ON FUNCTION public.add_note(text), public.my_notes() TO authenticated;`);


function memoryStorage() {
  const m = new Map();
  return { getItem: (k) => m.get(k) ?? null, setItem: (k, v) => m.set(k, v), removeItem: (k) => m.delete(k) };
}
function client(flowType = 'implicit', key = ANON) {
  return createClient(BASE, key, {
    auth: { storage: memoryStorage(), persistSession: true, autoRefreshToken: false, detectSessionInUrl: false, flowType },
  });
}
const admin = createClient(BASE, SERVICE, { auth: { persistSession: false, autoRefreshToken: false } });
const rpc = (fn, args, token) => fetch(`${BASE}/rpc/${fn}`, {
  method: 'POST', headers: { 'content-type': 'application/json', ...(token ? { authorization: `Bearer ${token}` } : {}) },
  body: JSON.stringify(args ?? {}),
});
const uniq = () => crypto.randomUUID().slice(0, 8);

// ---------------------------------------------------------------- tests
test('health, settings and API key', async () => {
  let r = await fetch(`${BASE}/auth/v1/health`);
  assert.equal(r.status, 200);
  assert.equal((await r.json()).name, 'pg_auth');
  r = await fetch(`${BASE}/auth/v1/settings`);
  assert.equal(r.status, 401);                       // apikey required
  r = await fetch(`${BASE}/auth/v1/settings`, { headers: { apikey: ANON } });
  const s = await r.json();
  assert.equal(s.external.email, true);
  assert.equal(s.external.anonymous_users, true);
});

const alice = { email: `alice-${uniq()}@example.test`, password: 'correct-horse-1' };
let aliceSession;

test('signUp sends a confirmation; verifyOtp confirms and signs in', async () => {
  const cli = client();
  const { data, error } = await cli.auth.signUp({ ...alice, options: { data: { name: 'Alice' }, emailRedirectTo: `${SITE}/welcome` } });
  assert.equal(error, null);
  assert.equal(data.session, null);
  assert.equal(data.user.email, alice.email);
  assert.equal(data.user.user_metadata.name, 'Alice');
  assert.ok(data.user.confirmation_sent_at);

  const mail = await smtp.waitFor(alice.email, /Confirm/);
  assert.match(mail.link, /type=signup/);
  assert.match(decodeURIComponent(mail.link), /redirect_to=http:\/\/localhost:3000\/welcome/);

  // not confirmed yet
  const early = await cli.auth.signInWithPassword(alice);
  assert.equal(early.error?.code, 'email_not_confirmed');

  const v = await cli.auth.verifyOtp({ email: alice.email, token: mail.code, type: 'signup' });
  assert.equal(v.error, null);
  assert.ok(v.data.session.access_token);
  assert.ok(v.data.user.email_confirmed_at);
  // the code is single-use
  const again = await cli.auth.verifyOtp({ email: alice.email, token: mail.code, type: 'signup' });
  assert.equal(again.error?.code, 'otp_expired');
});

test('no account enumeration on sign-up of an existing address', async () => {
  const { data, error } = await client().auth.signUp(alice);
  assert.equal(error, null);
  assert.equal(data.session, null);
  assert.deepEqual(data.user.identities, []);
});

test('signInWithPassword, getUser, updateUser', async () => {
  const cli = client();
  const bad = await cli.auth.signInWithPassword({ email: alice.email, password: 'nope' });
  assert.equal(bad.error?.status, 400);
  assert.equal(bad.error?.code, 'invalid_credentials');
  const unknown = await cli.auth.signInWithPassword({ email: `nobody-${uniq()}@example.test`, password: 'nope' });
  assert.equal(unknown.error?.code, 'invalid_credentials');

  const { data, error } = await cli.auth.signInWithPassword(alice);
  assert.equal(error, null);
  aliceSession = data.session;
  assert.equal(data.session.token_type, 'bearer');
  assert.equal(data.session.expires_in, 3600);
  const claims = JSON.parse(Buffer.from(data.session.access_token.split('.')[1], 'base64url'));
  assert.equal(claims.sub, data.user.id);
  assert.equal(claims.role, 'authenticated');
  assert.equal(claims.aud, 'authenticated');
  assert.equal(claims.aal, 'aal1');
  assert.equal(claims.amr[0].method, 'password');
  assert.ok(claims.session_id);
  assert.equal(claims.iss, `${BASE}/auth/v1`);

  const u = await cli.auth.getUser();
  assert.equal(u.data.user.id, data.user.id);
  const up = await cli.auth.updateUser({ data: { theme: 'dark', name: null } });
  assert.equal(up.error, null);
  assert.deepEqual(up.data.user.user_metadata, { theme: 'dark' });

  const gc = await cli.auth.getClaims();
  assert.equal(gc.error, null);
  assert.equal(gc.data.claims.sub, data.user.id);

  const weak = await cli.auth.updateUser({ password: 'x' });
  assert.equal(weak.error?.code, 'weak_password');
  assert.deepEqual(weak.error?.reasons, ['length']);
});

test('brute-force protection on one account', async () => {
  const victim = { email: `victim-${uniq()}@example.test`, password: 'victim-pass-1' };
  await admin.auth.admin.createUser({ ...victim, email_confirm: true });
  const cli = client();
  for (let i = 0; i < 3; i++) {
    assert.equal((await cli.auth.signInWithPassword({ email: victim.email, password: 'guess' + i })).error?.code, 'invalid_credentials');
  }
  const locked = await cli.auth.signInWithPassword(victim);
  assert.equal(locked.error?.status, 429);
});

test('refreshSession rotates; reusing a revoked refresh token ends the session', async () => {
  const cli = client();
  const { data } = await cli.auth.signInWithPassword(alice);
  const first = data.session.refresh_token;
  const r1 = await cli.auth.refreshSession();
  assert.equal(r1.error, null);
  assert.notEqual(r1.data.session.refresh_token, first);
  const latest = r1.data.session;

  // an attacker replays the first (now revoked) token
  const thief = client();
  const reuse = await thief.auth.refreshSession({ refresh_token: first });
  assert.equal(reuse.error?.code, 'refresh_token_already_used');
  // ... which revoked the whole session, including the latest tokens
  const after = await fetch(`${BASE}/auth/v1/user`, { headers: { apikey: ANON, authorization: `Bearer ${latest.access_token}` } });
  assert.equal(after.status, 403);
  assert.equal((await after.json()).error_code, 'session_not_found');
  const r2 = await thief.auth.refreshSession({ refresh_token: latest.refresh_token });
  assert.ok(r2.error);
});

test('signOut scopes', async () => {
  const a = client(); const b = client();
  await a.auth.signInWithPassword(alice);
  await b.auth.signInWithPassword(alice);
  const tokenA = (await a.auth.getSession()).data.session.access_token;
  const tokenB = (await b.auth.getSession()).data.session.access_token;
  assert.equal((await a.auth.signOut({ scope: 'others' })).error, null);
  const ua = await fetch(`${BASE}/auth/v1/user`, { headers: { apikey: ANON, authorization: `Bearer ${tokenA}` } });
  const ub = await fetch(`${BASE}/auth/v1/user`, { headers: { apikey: ANON, authorization: `Bearer ${tokenB}` } });
  assert.equal(ua.status, 200);
  assert.equal(ub.status, 403);
  assert.equal((await a.auth.signOut()).error, null);       // global
  assert.equal((await a.auth.getSession()).data.session, null);
  const ua2 = await fetch(`${BASE}/auth/v1/user`, { headers: { apikey: ANON, authorization: `Bearer ${tokenA}` } });
  assert.equal(ua2.status, 403);
});

test('resetPasswordForEmail + verifyOtp(recovery) + updateUser(password)', async () => {
  const cli = client();
  const { error } = await cli.auth.resetPasswordForEmail(alice.email, { redirectTo: `${SITE}/reset` });
  assert.equal(error, null);
  // unknown addresses get the same answer
  assert.equal((await cli.auth.resetPasswordForEmail(`ghost-${uniq()}@example.test`)).error, null);
  const mail = await smtp.waitFor(alice.email, /Reset/);
  const v = await cli.auth.verifyOtp({ email: alice.email, token: mail.code, type: 'recovery' });
  assert.equal(v.error, null);
  alice.password = 'new-password-2';
  assert.equal((await cli.auth.updateUser({ password: alice.password })).error, null);
  const same = await cli.auth.updateUser({ password: alice.password });
  assert.equal(same.error?.code, 'same_password');
  assert.equal((await client().auth.signInWithPassword(alice)).error, null);
});

test('secure password change: reauthenticate() nonce', async () => {
  sql(`SELECT auth.configure('secure_password_change', 'true')`);
  try {
    const cli = client();
    await cli.auth.signInWithPassword(alice);
    const no = await cli.auth.updateUser({ password: 'changed-pass-3' });
    assert.equal(no.error?.code, 'reauthentication_needed');
    assert.equal((await cli.auth.reauthenticate()).error, null);
    const mail = await smtp.waitFor(alice.email, /Confirm it is you/);
    const bad = await cli.auth.updateUser({ password: 'changed-pass-3', nonce: '000000' === mail.code ? '111111' : '000000' });
    assert.equal(bad.error?.code, 'reauthentication_not_valid');
    const ok = await cli.auth.updateUser({ password: 'changed-pass-3', nonce: mail.code });
    assert.equal(ok.error, null);
    alice.password = 'changed-pass-3';
  } finally {
    sql(`SELECT auth.configure('secure_password_change', NULL)`);
  }
});

test('PKCE recovery link: GET /verify redirects with ?code=, exchangeCodeForSession', async () => {
  const cli = client('pkce');
  assert.equal((await cli.auth.resetPasswordForEmail(alice.email, { redirectTo: `${SITE}/reset` })).error, null);
  const mail = await smtp.waitFor(alice.email, /Reset/);
  assert.match(mail.link, /token=pkce_/);
  const final = await followRedirects(mail.link, (u) => u.startsWith(SITE));
  const url = new URL(final);
  assert.equal(url.pathname, '/reset');
  const code = url.searchParams.get('code');
  assert.ok(code);
  const ex = await cli.auth.exchangeCodeForSession(code);
  assert.equal(ex.error, null);
  assert.equal(ex.data.user.email, alice.email);
  // the code is single-use
  assert.ok((await client('pkce').auth.exchangeCodeForSession(code)).error);
});

test('signInWithOtp: e-mail code and magic link', async () => {
  const cli = client();
  assert.equal((await cli.auth.signInWithOtp({ email: alice.email })).error, null);
  const mail = await smtp.waitFor(alice.email, /sign-in link/);
  const v = await cli.auth.verifyOtp({ email: alice.email, token: mail.code, type: 'email' });
  assert.equal(v.error, null);
  assert.equal(v.data.user.email, alice.email);

  // magic link (implicit flow): tokens in the URL fragment
  assert.equal((await cli.auth.signInWithOtp({ email: alice.email, options: { emailRedirectTo: `${SITE}/in` } })).error, null);
  const m2 = await smtp.waitFor(alice.email, /sign-in link/);
  const final = new URL(await followRedirects(m2.link, (u) => u.startsWith(SITE)));
  const frag = new URLSearchParams(final.hash.slice(1));
  assert.equal(final.pathname, '/in');
  assert.ok(frag.get('access_token'));
  assert.ok(frag.get('refresh_token'));
  assert.equal(frag.get('type'), 'magiclink');

  // new address with shouldCreateUser: false
  const no = await cli.auth.signInWithOtp({ email: `new-${uniq()}@example.test`, options: { shouldCreateUser: false } });
  assert.equal(no.error?.code, 'otp_disabled');
  // a wrong code
  const wrong = await cli.auth.verifyOtp({ email: alice.email, token: '000000', type: 'email' });
  assert.equal(wrong.error?.code, 'otp_expired');
});

test('redirect allow-list: a foreign redirect_to falls back to the site URL', async () => {
  const cli = client();
  const email = `redir-${uniq()}@example.test`;
  await cli.auth.signUp({ email, password: 'redirect-pass-1', options: { emailRedirectTo: 'https://evil.example/steal' } });
  const mail = await smtp.waitFor(email, /Confirm/);
  assert.doesNotMatch(decodeURIComponent(mail.link), /evil/);
  const final = await followRedirects(mail.link + '&redirect_to=' + encodeURIComponent('https://evil.example/x'),
                                      (u) => !u.startsWith(BASE));
  assert.ok(final.startsWith(SITE), final);
});

test('resend (with smtp_max_frequency)', async () => {
  const email = `resend-${uniq()}@example.test`;
  const cli = client();
  await cli.auth.signUp({ email, password: 'resend-pass-1' });
  await smtp.waitFor(email, /Confirm/);
  assert.equal((await cli.auth.resend({ type: 'signup', email })).error, null);
  const m = await smtp.waitFor(email, /Confirm/);
  sql(`SELECT auth.configure('smtp_max_frequency', '60')`);
  try {
    const r = await cli.auth.resend({ type: 'signup', email });
    assert.equal(r.error?.status, 429);
    assert.equal(r.error?.code, 'over_email_send_rate_limit');
  } finally {
    sql(`SELECT auth.configure('smtp_max_frequency', '0')`);
  }
  assert.equal((await cli.auth.verifyOtp({ email, token: m.code, type: 'signup' })).error, null);
});

test('email change needs both confirmations (secure email change)', async () => {
  const cli = client();
  const user = { email: `change-${uniq()}@example.test`, password: 'change-pass-1' };
  await admin.auth.admin.createUser({ ...user, email_confirm: true });
  await cli.auth.signInWithPassword(user);
  const newEmail = `changed-${uniq()}@example.test`;
  const up = await cli.auth.updateUser({ email: newEmail });
  assert.equal(up.error, null);
  assert.equal(up.data.user.new_email, newEmail);
  const toNew = await smtp.waitFor(newEmail, /new e-mail/);
  const toOld = await smtp.waitFor(user.email, /new e-mail/);
  const v1 = await cli.auth.verifyOtp({ email: newEmail, token: toNew.code, type: 'email_change' });
  assert.equal(v1.error, null);
  assert.equal((await admin.auth.admin.getUserById(up.data.user.id)).data.user.email, user.email);
  const v2 = await cli.auth.verifyOtp({ email: user.email, token: toOld.code, type: 'email_change' });
  assert.equal(v2.error, null);
  assert.equal(v2.data.user.email, newEmail);
});

test('signInWithIdToken: RS256 / ES256 ID tokens checked against the provider keys', async () => {
  await sqlAsync(`SELECT auth.set_provider('fakeoidc', 'client-1', 'secret-1', kind => 'oidc',
         issuer => '${oidc.issuer}', discover => true, id_token_audiences => ARRAY['ios-client'])`);
  assert.equal(sql(`SELECT jwks_url FROM auth.providers WHERE name = 'fakeoidc'`), `${oidc.issuer}/jwks`);
  const now = Math.floor(Date.now() / 1000);
  const nonce = crypto.randomUUID();
  const hashed = crypto.createHash('sha256').update(nonce).digest('hex');
  const base = { iss: oidc.issuer, aud: 'client-1', sub: 'idt-user-1', email: 'IdToken.User@example.test',
                 email_verified: true, name: 'Id Token', iat: now, exp: now + 300, nonce: hashed };
  const cli = client();
  const hits0 = oidc.jwksHits();
  let r = await cli.auth.signInWithIdToken({ provider: 'fakeoidc', token: oidc.signIdToken(base), nonce });
  assert.equal(r.error, null);
  assert.equal(r.data.user.email, 'idtoken.user@example.test');
  assert.ok(r.data.user.email_confirmed_at);
  assert.equal(r.data.user.app_metadata.provider, 'fakeoidc');
  assert.equal(r.data.user.identities[0].id, 'idt-user-1');
  assert.equal((await cli.auth.getUser()).data.user.id, r.data.user.id);
  const uid = r.data.user.id;
  // ES256, the "custom:" prefix and an extra audience; the key set is cached
  r = await client().auth.signInWithIdToken({ provider: 'custom:fakeoidc', nonce,
    token: oidc.signIdToken({ ...base, aud: 'ios-client' }, { alg: 'ES256' }) });
  assert.equal(r.error, null);
  assert.equal(r.data.user.id, uid);
  assert.equal(oidc.jwksHits() - hits0, 1);
  // access_token with a matching at_hash is returned as provider_token
  const access = 'prov-access-token';
  const atHash = crypto.createHash('sha256').update(access).digest().subarray(0, 16).toString('base64url');
  r = await client().auth.signInWithIdToken({ provider: 'fakeoidc', nonce, access_token: access,
    token: oidc.signIdToken({ ...base, at_hash: atHash }) });
  assert.equal(r.error, null);
  assert.equal(r.data.session.provider_token, access);

  const refused = async (what, cred, pattern) => {
    const x = await client().auth.signInWithIdToken({ provider: 'fakeoidc', nonce, ...cred });
    assert.ok(x.error, `${what}: accepted`);
    assert.match(x.error.message, pattern, what);
  };
  const other = crypto.generateKeyPairSync('rsa', { modulusLength: 2048 }).privateKey;
  await refused('signed by another key', { token: oidc.signIdToken(base, { key: other }) }, /invalid JWT signature/);
  const [h, , sg] = oidc.signIdToken(base).split('.');
  const forged = `${h}.${Buffer.from(JSON.stringify({ ...base, sub: 'someone-else' })).toString('base64url')}.${sg}`;
  await refused('changed claims', { token: forged }, /invalid JWT signature/);
  await refused('unknown key id', { token: oidc.signIdToken(base, { kid: 'nope' }) }, /no key/);
  await refused('alg none', { token: `${Buffer.from('{"alg":"none"}').toString('base64url')}.${forged.split('.')[1]}.` },
                /unsupported JWT algorithm/);
  await refused('another issuer', { token: oidc.signIdToken({ ...base, iss: 'https://evil.test' }) }, /issuer/);
  await refused('another audience', { token: oidc.signIdToken({ ...base, aud: 'client-2' }) }, /audience/);
  await refused('expired', { token: oidc.signIdToken({ ...base, exp: now - 3600 }) }, /expired/);
  await refused('no exp', { token: oidc.signIdToken({ ...base, exp: undefined }) }, /no exp/);
  await refused('wrong nonce', { token: oidc.signIdToken(base), nonce: 'other-nonce' }, /nonces mismatch/);
  await refused('the hashed nonce replayed as the nonce', { token: oidc.signIdToken(base), nonce: hashed },
                /nonces mismatch/);
  await refused('nonce in the token but not sent', { token: oidc.signIdToken(base), nonce: undefined },
                /should either both exist or not/);
  await refused('at_hash of another access token',
                { token: oidc.signIdToken({ ...base, at_hash: atHash }), access_token: 'other' }, /at_hash/);
  const unk = await client().auth.signInWithIdToken({ provider: 'nope', token: oidc.signIdToken(base) });
  assert.equal(unk.error?.code, 'provider_disabled');
  // a provider without jwks_url cannot take ID tokens
  await sqlAsync(`UPDATE auth.providers SET jwks_url = NULL WHERE name = 'fakeoidc'`);
  assert.equal((await client().auth.signInWithIdToken({ provider: 'fakeoidc', nonce, token: oidc.signIdToken(base) })).error?.code,
               'provider_disabled');
  // id_token_skip_nonce: tokens with a nonce are taken without one
  await sqlAsync(`SELECT auth.set_provider('fakeoidc', 'client-1', 'secret-1', kind => 'oidc',
         issuer => '${oidc.issuer}', discover => true, id_token_skip_nonce => true)`);
  r = await client().auth.signInWithIdToken({ provider: 'fakeoidc', token: oidc.signIdToken(base) });
  assert.equal(r.error, null);
  assert.equal(r.data.user.id, uid);
  // ID token sessions are pg_auth sessions; an RS256 token is never one
  assert.equal(sql(`SELECT auth._jwt_claims('${oidc.signIdToken({ ...base, role: 'authenticated' })}') IS NULL`), 't');
  await sqlAsync(`SELECT auth.set_provider('fakeoidc', 'client-1', 'secret-1', kind => 'oidc',
         issuer => '${oidc.issuer}', discover => true)`);
});

test('OAuth / OIDC: authorize -> provider -> callback -> exchangeCodeForSession', async () => {
  await sqlAsync(`SELECT auth.set_provider('fakeoidc', 'client-1', 'secret-1', kind => 'oidc',
         issuer => '${oidc.issuer}', discover => true)`);
  const s = await (await fetch(`${BASE}/auth/v1/settings`, { headers: { apikey: ANON } })).json();
  assert.equal(s.external.fakeoidc, true);

  const cli = client('pkce');
  const { data, error } = await cli.auth.signInWithOAuth({
    provider: 'fakeoidc', options: { skipBrowserRedirect: true, redirectTo: `${SITE}/auth/cb`, scopes: 'groups' },
  });
  assert.equal(error, null);
  assert.match(data.url, /\/auth\/v1\/authorize\?provider=fakeoidc/);
  const final = new URL(await followRedirects(data.url, (u) => u.startsWith(SITE)));
  assert.equal(oidc.server.lastAuthorize.redirect_uri, `${BASE}/auth/v1/callback`);
  assert.match(oidc.server.lastAuthorize.scope, /openid/);
  assert.match(oidc.server.lastAuthorize.scope, /groups/);
  assert.ok(oidc.server.lastAuthorize.state.length >= 32);
  assert.equal(final.pathname, '/auth/cb');
  const ex = await cli.auth.exchangeCodeForSession(final.searchParams.get('code'));
  assert.equal(ex.error, null);
  assert.equal(ex.data.user.email, oidcUser.email);
  assert.ok(ex.data.user.email_confirmed_at);
  assert.equal(ex.data.user.app_metadata.provider, 'fakeoidc');
  assert.equal(ex.data.user.identities[0].provider, 'fakeoidc');
  assert.equal(ex.data.user.identities[0].id, oidcUser.sub);
  assert.ok(ex.data.session.provider_token);

  // a second sign-in finds the same user
  const sb2 = client('pkce');
  const d2 = await sb2.auth.signInWithOAuth({ provider: 'fakeoidc', options: { skipBrowserRedirect: true, redirectTo: `${SITE}/auth/cb` } });
  const f2 = new URL(await followRedirects(d2.data.url, (u) => u.startsWith(SITE)));
  const ex2 = await sb2.auth.exchangeCodeForSession(f2.searchParams.get('code'));
  assert.equal(ex2.data.user.id, ex.data.user.id);

  // link a second provider identity to a password user, then unlink it
  const linker = client('pkce');
  await linker.auth.signInWithPassword(alice);
  oidc.setUser({ sub: 'oidc-alice', email: 'alice.elsewhere@example.test', email_verified: true, name: 'Alice' });
  const ln = await linker.auth.linkIdentity({ provider: 'fakeoidc', options: { redirectTo: `${SITE}/linked` } });
  assert.equal(ln.error, null);
  const lf = new URL(await followRedirects(ln.data.url, (u) => u.startsWith(SITE)));
  const lx = await linker.auth.exchangeCodeForSession(lf.searchParams.get('code'));
  assert.equal(lx.error, null);
  assert.equal(lx.data.user.email, alice.email);
  const ids = (await linker.auth.getUserIdentities()).data.identities;
  assert.deepEqual(ids.map((i) => i.provider).sort(), ['email', 'fakeoidc']);
  assert.equal((await linker.auth.unlinkIdentity(ids.find((i) => i.provider === 'fakeoidc'))).error, null);
  assert.deepEqual((await linker.auth.getUserIdentities()).data.identities.map((i) => i.provider), ['email']);
  const last = await linker.auth.unlinkIdentity((await linker.auth.getUserIdentities()).data.identities[0]);
  assert.equal(last.error?.code, 'single_identity_not_deletable');
  oidc.setUser(oidcUser);

  // forged / replayed state
  const bad = await fetch(`${BASE}/auth/v1/callback?code=x&state=forged`, { redirect: 'manual' });
  assert.equal(bad.status, 302);
  assert.match(bad.headers.get('location'), /error_code=bad_oauth_state/);
  // unknown provider
  const unk = await fetch(`${BASE}/auth/v1/authorize?provider=nope`, { redirect: 'manual' });
  assert.equal(unk.status, 400);
});

test('MFA: enroll TOTP, challenge, verify (aal2), unenroll', async () => {
  const cli = client();
  await cli.auth.signInWithPassword(alice);
  const en = await cli.auth.mfa.enroll({ factorType: 'totp', friendlyName: 'phone app' });
  assert.equal(en.error, null);
  assert.equal(en.data.type, 'totp');
  assert.match(en.data.totp.uri, /^otpauth:\/\/totp\//);
  const secret = en.data.totp.secret;
  const dup = await cli.auth.mfa.enroll({ factorType: 'totp', friendlyName: 'phone app' });
  assert.equal(dup.error?.code, 'mfa_factor_name_conflict');

  const ch = await cli.auth.mfa.challenge({ factorId: en.data.id });
  assert.equal(ch.error, null);
  const wrong = await cli.auth.mfa.verify({ factorId: en.data.id, challengeId: ch.data.id, code: '000000' === totp(secret) ? '111111' : '000000' });
  assert.equal(wrong.error?.code, 'mfa_verification_failed');
  const ok = await cli.auth.mfa.verify({ factorId: en.data.id, challengeId: ch.data.id, code: totp(secret) });
  assert.equal(ok.error, null);
  const aal = await cli.auth.mfa.getAuthenticatorAssuranceLevel();
  assert.equal(aal.data.currentLevel, 'aal2');
  assert.equal(aal.data.nextLevel, 'aal2');
  assert.ok(aal.data.currentAuthenticationMethods.some((m) => m.method === 'totp'));
  // the same code cannot be used twice
  const ch2 = await cli.auth.mfa.challenge({ factorId: en.data.id });
  const replay = await cli.auth.mfa.verify({ factorId: en.data.id, challengeId: ch2.data.id, code: totp(secret) });
  assert.equal(replay.error?.code, 'mfa_verification_failed');

  const list = await cli.auth.mfa.listFactors();
  assert.equal(list.data.totp.length, 1);
  assert.equal(list.data.totp[0].status, 'verified');

  // a fresh aal1 session must step up before it can remove the factor
  const other = client();
  await other.auth.signInWithPassword(alice);
  assert.equal((await other.auth.mfa.getAuthenticatorAssuranceLevel()).data.nextLevel, 'aal2');
  const denied = await other.auth.mfa.unenroll({ factorId: en.data.id });
  assert.equal(denied.error?.code, 'insufficient_aal');
  assert.equal((await cli.auth.mfa.unenroll({ factorId: en.data.id })).error, null);
  assert.equal((await cli.auth.mfa.listFactors()).data.totp.length, 0);
});

test('anonymous sign-in', async () => {
  const cli = client();
  const { data, error } = await cli.auth.signInAnonymously({ options: { data: { guest: true } } });
  assert.equal(error, null);
  assert.equal(data.user.is_anonymous, true);
  const claims = JSON.parse(Buffer.from(data.session.access_token.split('.')[1], 'base64url'));
  assert.equal(claims.is_anonymous, true);
  assert.equal(claims.role, 'authenticated');
});

test('admin API', async () => {
  const email = `admin-made-${uniq()}@example.test`;
  const c = await admin.auth.admin.createUser({ email, password: 'admin-pass-1', email_confirm: true, user_metadata: { a: 1 }, app_metadata: { plan: 'pro' } });
  assert.equal(c.error, null);
  assert.equal(c.data.user.app_metadata.plan, 'pro');
  const dup = await admin.auth.admin.createUser({ email, password: 'admin-pass-1' });
  assert.equal(dup.error?.code, 'email_exists');

  const list = await admin.auth.admin.listUsers({ page: 1, perPage: 2 });
  assert.equal(list.error, null);
  assert.equal(list.data.users.length, 2);
  assert.ok(list.data.total >= 5);
  assert.equal(list.data.nextPage, 2);

  const g = await admin.auth.admin.getUserById(c.data.user.id);
  assert.equal(g.data.user.email, email);

  const ban = await admin.auth.admin.updateUserById(c.data.user.id, { ban_duration: '24h', user_metadata: { b: 2 } });
  assert.equal(ban.error, null);
  assert.ok(new Date(ban.data.user.banned_until) > new Date());
  assert.deepEqual(ban.data.user.user_metadata, { a: 1, b: 2 });
  const banned = await client().auth.signInWithPassword({ email, password: 'admin-pass-1' });
  assert.equal(banned.error?.code, 'user_banned');
  await admin.auth.admin.updateUserById(c.data.user.id, { ban_duration: 'none' });
  assert.equal((await client().auth.signInWithPassword({ email, password: 'admin-pass-1' })).error, null);

  // role must be safe
  const su = await admin.auth.admin.updateUserById(c.data.user.id, { role: 'otto' });
  assert.equal(su.error?.status, 400);

  // generate_link (no e-mail sent) + verifyOtp with the hashed token
  const gl = await admin.auth.admin.generateLink({ type: 'magiclink', email, options: { redirectTo: `${SITE}/x` } });
  assert.equal(gl.error, null);
  assert.equal(gl.data.properties.verification_type, 'magiclink');
  assert.match(gl.data.properties.action_link, /\/auth\/v1\/verify\?.*token=/);
  const vh = await client().auth.verifyOtp({ token_hash: gl.data.properties.hashed_token, type: 'magiclink' });
  assert.equal(vh.error, null);
  assert.equal(vh.data.user.email, email);

  // invite
  const invited = `invited-${uniq()}@example.test`;
  const inv = await admin.auth.admin.inviteUserByEmail(invited, { data: { team: 'x' }, redirectTo: `${SITE}/join` });
  assert.equal(inv.error, null);
  assert.ok(inv.data.user.invited_at);
  const im = await smtp.waitFor(invited, /invited/);
  const joined = new URL(await followRedirects(im.link, (u) => u.startsWith(SITE)));
  assert.equal(joined.pathname, '/join');
  assert.equal(new URLSearchParams(joined.hash.slice(1)).get('type'), 'invite');

  // signOut a user's sessions as admin
  const cli = client();
  const s = await cli.auth.signInWithPassword({ email, password: 'admin-pass-1' });
  assert.equal((await admin.auth.admin.signOut(s.data.session.access_token, 'global')).error, null);
  const gone = await fetch(`${BASE}/auth/v1/user`, { headers: { apikey: ANON, authorization: `Bearer ${s.data.session.access_token}` } });
  assert.equal(gone.status, 403);

  // delete
  assert.equal((await admin.auth.admin.deleteUser(c.data.user.id)).error, null);
  assert.equal((await admin.auth.admin.getUserById(c.data.user.id)).error?.status, 404);

  // the anon key is not an admin
  const anonAdmin = createClient(BASE, ANON, { auth: { persistSession: false } });
  const denied = await anonAdmin.auth.admin.listUsers();
  assert.equal(denied.error?.status, 403);
});

test('RLS with auth.uid() through POST /rpc', async () => {
  const bob = { email: `bob-${uniq()}@example.test`, password: 'bob-pass-123' };
  await admin.auth.admin.createUser({ ...bob, email_confirm: true });
  const a = (await client().auth.signInWithPassword(alice)).data.session;
  const b = (await client().auth.signInWithPassword(bob)).data.session;

  assert.equal((await rpc('add_note', { body: 'alice 1' }, a.access_token)).status, 200);
  assert.equal((await rpc('add_note', { body: 'alice 2' }, a.access_token)).status, 200);
  assert.equal((await rpc('add_note', { body: 'bob 1' }, b.access_token)).status, 200);
  const na = await (await rpc('my_notes', {}, a.access_token)).json();
  const nb = await (await rpc('my_notes', {}, b.access_token)).json();
  assert.deepEqual(na.map((n) => n.body), ['alice 1', 'alice 2']);
  assert.deepEqual(nb.map((n) => n.body), ['bob 1']);
  assert.ok(na.every((n) => n.owner === a.user.id));

  const who = await (await rpc('whoami', {}, a.access_token)).json();
  assert.deepEqual(who, { uid: a.user.id, role: 'authenticated', email: alice.email, aal: 'aal1' });
  // the anon key cannot run them
  assert.equal((await rpc('my_notes', {}, ANON)).status, 404);
});

test('audit log and secrets', () => {
  const actions = sql(`SELECT string_agg(DISTINCT payload->>'action', ',' ORDER BY payload->>'action') FROM auth.audit_log_entries`);
  for (const a of ['login', 'logout', 'token_refreshed', 'token_revoked', 'user_signedup', 'user_deleted', 'login_failed']) {
    assert.ok(actions.split(',').includes(a), `${a} in ${actions}`);
  }
  // tokens are stored hashed only; sent mails no longer hold links
  assert.equal(sql(`SELECT count(*) FROM auth.email_outbox WHERE status = 'sent' AND body_html IS NOT NULL`), '0');
  assert.equal(sql(`SELECT count(*) FROM auth.refresh_tokens WHERE length(token_hash) <> 64`), '0');
  // ordinary roles cannot read auth tables
  assert.equal(sql(`SELECT has_table_privilege('authenticated', 'auth.users', 'SELECT')
                     OR has_table_privilege('anon', 'auth.config', 'SELECT')
                     OR has_table_privilege('service_role', 'auth.providers', 'SELECT')`), 'f');
});
