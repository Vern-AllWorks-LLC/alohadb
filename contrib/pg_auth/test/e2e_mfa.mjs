// End-to-end tests of pg_auth's SMS providers, phone MFA and WebAuthn MFA
// with the js client library.  Same server requirements as
// e2e.mjs (see run.sh); a fake SMS gateway (Twilio, Twilio Verify,
// MessageBird, Vonage, Textlocal, signed webhook) listens on
// SMS_FAKE_PORT (default: a free port) and WebAuthn ceremonies run against
// a software authenticator through a navigator.credentials stub, so
// the js client's own mfa.webauthn.register() / authenticate() are used.
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createClient } from '@supabase/supabase-js';
import { sql, totp } from './helpers.mjs';
import { startSmsGateway, SMS_CREDS, SoftAuthenticator, installWebAuthnStub, asBrowser, cbor, RawCbor } from './mfa_helpers.mjs';

const BASE = process.env.AUTH_BASE || 'http://127.0.0.1:18891';
const SITE = 'http://localhost:3000';
const RP = { rpId: 'localhost', rpOrigins: [SITE] };

const sms = await startSmsGateway(Number(process.env.SMS_FAKE_PORT || 0));
after(() => sms.close());
const holder = { current: null, origin: null };
installWebAuthnStub(holder, { origin: SITE });

sql(`SET client_min_messages = warning;
     DROP EXTENSION IF EXISTS pg_auth CASCADE;
     CREATE EXTENSION pg_auth CASCADE;`);
const configure = (cfg) => sql(Object.entries(cfg).map(([k, v]) =>
  `SELECT auth.configure('${k}', ${v === null ? 'NULL' : `'${String(v).replace(/'/g, "''")}'`});`).join('\n'));
configure({
  site_url: SITE, api_external_url: BASE, mailer_autoconfirm: 'true', external_phone_enabled: 'true',
  smtp_max_frequency: '0', rate_limit_sign_in: '1000', rate_limit_verify: '1000', rate_limit_otp: '1000',
  rate_limit_sms_sent: '1000', sms_provider_url: sms.url,
  sms_twilio_account_sid: SMS_CREDS.twilioSid, sms_twilio_auth_token: SMS_CREDS.twilioToken,
  sms_twilio_message_service_sid: SMS_CREDS.twilioFrom, sms_twilio_verify_service_sid: SMS_CREDS.verifyService,
  sms_messagebird_access_key: SMS_CREDS.messagebirdKey, sms_messagebird_originator: 'pgauth',
  sms_vonage_api_key: SMS_CREDS.vonageKey, sms_vonage_api_secret: SMS_CREDS.vonageSecret, sms_vonage_from: 'pgauth',
  sms_textlocal_api_key: SMS_CREDS.textlocalKey, sms_textlocal_sender: 'pgauth',
  sms_webhook_url: `${sms.url}/hook`, sms_webhook_secret: `v1,whsec_${SMS_CREDS.webhookSecret}`,
  sms_provider: 'twilio',
  mfa_phone_enroll_enabled: 'true', mfa_phone_verify_enabled: 'true',
  mfa_webauthn_enroll_enabled: 'true', mfa_webauthn_verify_enabled: 'true',
});
const ANON = sql(`SELECT auth.sign_api_key('anon')`);
const SERVICE = sql(`SELECT auth.sign_api_key('service_role')`);

function memoryStorage() {
  const m = new Map();
  return { getItem: (k) => m.get(k) ?? null, setItem: (k, v) => m.set(k, v), removeItem: (k) => m.delete(k) };
}
function client() {
  const cli = createClient(BASE, ANON, {
    auth: { storage: memoryStorage(), persistSession: true, autoRefreshToken: false, detectSessionInUrl: false },
  });
  // the js client runs WebAuthn ceremonies only where it sees a browser
  const wa = cli.auth.mfa.webauthn;
  for (const k of ['register', 'authenticate', 'challenge']) {
    const f = wa[k];
    wa[k] = (...args) => asBrowser(() => f(...args));
  }
  return cli;
}
const admin = createClient(BASE, SERVICE, { auth: { persistSession: false, autoRefreshToken: false } });
const uniq = () => crypto.randomUUID().slice(0, 8);
const phoneNo = () => '+1555' + String(crypto.randomInt(1e7)).padStart(7, '0');

// a confirmed e-mail user signed in on a fresh client (aal1)
async function newUser() {
  const creds = { email: `mfa-${uniq()}@example.test`, password: 'correct horse 1' };
  const { error } = await admin.auth.admin.createUser({ ...creds, email_confirm: true });
  assert.equal(error, null);
  const cli = client();
  assert.equal((await cli.auth.signInWithPassword(creds)).error, null);
  return { cli, creds };
}
async function signInAgain(creds) {
  const cli = client();
  assert.equal((await cli.auth.signInWithPassword(creds)).error, null);
  return cli;
}
const aal = async (cli) => (await cli.auth.mfa.getAuthenticatorAssuranceLevel()).data;
// the HTTP API exactly as the js client calls it
async function api(cli, method, path, body) {
  const { data: { session } } = await cli.auth.getSession();
  const r = await fetch(`${BASE}/auth/v1${path}`, {
    method, headers: { apikey: ANON, authorization: `Bearer ${session.access_token}`, 'content-type': 'application/json' },
    body: body === undefined ? undefined : typeof body === 'string' ? body : JSON.stringify(body),
  });
  return { status: r.status, body: await r.json().catch(() => null) };
}

// ---------------------------------------------------------------- SMS providers
test('phone sign-in OTP through each SMS provider', async () => {
  for (const prov of ['twilio', 'messagebird', 'vonage', 'textlocal', 'webhook']) {
    configure({ sms_provider: prov });
    const phone = phoneNo();
    const cli = client();
    const sent = await cli.auth.signInWithOtp({ phone });
    assert.equal(sent.error, null, `${prov}: ${sent.error?.message}`);
    const m = sms.last(phone);
    assert.equal(m?.provider, prov);
    assert.match(m.text, /^Your code is \d{6}$/);
    assert.ok(sent.data.messageId, `${prov} message id`);
    if (prov === 'twilio') {
      assert.equal(m.to, phone);
      assert.equal(m.from, SMS_CREDS.twilioFrom);
    } else if (prov === 'webhook') {
      assert.equal(m.otp, m.code);
      assert.equal(m.kind, 'sms');
    } else {
      assert.equal(m.to.replace(/^\+/, ''), phone.slice(1));
    }
    const wrong = await cli.auth.verifyOtp({ phone, token: m.code === '000000' ? '111111' : '000000', type: 'sms' });
    assert.equal(wrong.error?.code, 'otp_expired');
    const ok = await cli.auth.verifyOtp({ phone, token: m.code, type: 'sms' });
    assert.equal(ok.error, null, `${prov}: ${ok.error?.message}`);
    assert.equal(ok.data.user.phone, phone.slice(1));
  }
  // a Messaging Service SID goes as MessagingServiceSid
  configure({ sms_provider: 'twilio', sms_twilio_message_service_sid: 'MG0123456789abcdef0123456789abcdef' });
  const phone = phoneNo();
  assert.equal((await client().auth.signInWithOtp({ phone })).error, null);
  assert.equal(sms.last(phone).service, 'MG0123456789abcdef0123456789abcdef');
  configure({ sms_twilio_message_service_sid: SMS_CREDS.twilioFrom });
});

test('SMS hook function and WhatsApp channel', async () => {
  sql(`CREATE TABLE IF NOT EXISTS public.sms_sent (phone text, body text, kind text);
       CREATE OR REPLACE FUNCTION public.test_sms_hook(phone text, body text, kind text) RETURNS text
         LANGUAGE sql AS $$ INSERT INTO public.sms_sent VALUES (phone, body, kind) RETURNING 'hook-' || kind $$;
       GRANT SELECT, INSERT ON public.sms_sent TO auth_admin;
       GRANT EXECUTE ON FUNCTION public.test_sms_hook(text, text, text) TO auth_admin;`);
  configure({ sms_provider: 'hook', sms_hook: 'public.test_sms_hook' });
  const phone = phoneNo();
  const cli = client();
  assert.equal((await cli.auth.signInWithOtp({ phone, options: { channel: 'whatsapp' } })).error, null);
  const row = sql(`SELECT phone || '|' || body || '|' || kind FROM public.sms_sent WHERE phone LIKE '%${phone.slice(1)}'`);
  assert.match(row, new RegExp(`^whatsapp:\\${phone}\\|Your code is (\\d{6})\\|sms$`));
  const code = row.match(/(\d{6})\|sms$/)[1];
  assert.equal((await cli.auth.verifyOtp({ phone, token: code, type: 'sms' })).error, null);

  configure({ sms_provider: 'twilio' });
  const p2 = phoneNo();
  assert.equal((await client().auth.signInWithOtp({ phone: p2, options: { channel: 'whatsapp' } })).error, null);
  assert.equal(sms.last(p2).to, `whatsapp:${p2}`);
  assert.equal(sms.last(p2).from, `whatsapp:${SMS_CREDS.twilioFrom}`);
  configure({ sms_provider: 'vonage' });
  const wa = await client().auth.signInWithOtp({ phone: phoneNo(), options: { channel: 'whatsapp' } });
  assert.equal(wa.error?.code, 'sms_send_failed');
  configure({ sms_provider: 'twilio' });
});

test('Twilio Verify: the provider makes and checks the code', async () => {
  configure({ sms_provider: 'twilio_verify' });
  const phone = phoneNo();
  const cli = client();
  assert.equal((await cli.auth.signInWithOtp({ phone })).error, null);
  const m = sms.last(phone);
  assert.equal(m.provider, 'twilio_verify');
  assert.equal(m.channel, 'sms');
  assert.equal(sql(`SELECT count(*) FROM auth.one_time_tokens WHERE relates_to = '${phone.slice(1)}' AND otp_hash IS NULL`), '1');
  const wrong = await cli.auth.verifyOtp({ phone, token: m.code === '000000' ? '111111' : '000000', type: 'sms' });
  assert.equal(wrong.error?.code, 'otp_expired');
  const ok = await cli.auth.verifyOtp({ phone, token: m.code, type: 'sms' });
  assert.equal(ok.error, null);
  configure({ sms_provider: 'twilio' });
});

test('SMS provider failures, rate limit and secrets', async () => {
  // provider rejects: a clean error, no token left behind
  const phone = phoneNo();
  sms.failNext(401, { code: 20003, message: 'Authenticate', status: 401 });
  const r = await client().auth.signInWithOtp({ phone });
  assert.equal(r.error?.code, 'sms_send_failed');
  assert.match(r.error.message, /Twilio: Authenticate/);
  assert.equal(sql(`SELECT count(*) FROM auth.one_time_tokens WHERE relates_to = '${phone.slice(1)}'`), '0');
  // wrong credentials for each provider
  for (const [prov, key] of [['messagebird', 'sms_messagebird_access_key'], ['vonage', 'sms_vonage_api_secret'],
    ['textlocal', 'sms_textlocal_api_key'], ['webhook', 'sms_webhook_secret']]) {
    const old = sql(`SELECT value FROM auth.config WHERE key = '${key}'`);
    configure({ sms_provider: prov, [key]: key === 'sms_webhook_secret' ? 'v1,whsec_d3Jvbmc=' : 'wrong' });
    const e = await client().auth.signInWithOtp({ phone: phoneNo() });
    assert.equal(e.error?.code, 'sms_send_failed', prov);
    configure({ [key]: old });
  }
  // unreachable provider
  configure({ sms_provider: 'twilio', sms_provider_url: 'http://127.0.0.1:9' });
  const down = await client().auth.signInWithOtp({ phone: phoneNo() });
  assert.equal(down.error?.code, 'sms_send_failed');
  assert.doesNotMatch(down.error.message, /127\.0\.0\.1|AC0123/);
  configure({ sms_provider_url: sms.url });
  // rate_limit_sms_sent (per hour, all users)
  sql(`DELETE FROM auth.rate_limits WHERE bucket = 'sms_sent'`);
  configure({ rate_limit_sms_sent: '2' });
  assert.equal((await client().auth.signInWithOtp({ phone: phoneNo() })).error, null);
  assert.equal((await client().auth.signInWithOtp({ phone: phoneNo() })).error, null);
  assert.equal((await client().auth.signInWithOtp({ phone: phoneNo() })).error?.code, 'over_sms_send_rate_limit');
  configure({ rate_limit_sms_sent: '1000' });
  // settings: secrets masked; GET /settings names the provider
  const masked = sql(`SELECT string_agg(key || '=' || value, ',') FROM auth.settings()
                       WHERE key IN ('sms_twilio_auth_token', 'sms_vonage_api_secret', 'sms_messagebird_access_key',
                                     'sms_textlocal_api_key', 'sms_webhook_secret')`);
  assert.doesNotMatch(masked, /secret-|twilio-secret|whsec/);
  assert.equal((masked.match(/\*{8}/g) || []).length, 5);
  const settings = await (await fetch(`${BASE}/auth/v1/settings`, { headers: { apikey: ANON } })).json();
  assert.equal(settings.sms_provider, 'twilio');
  // bad values are refused
  assert.throws(() => configure({ sms_provider: 'carrier-pigeon' }));
  assert.throws(() => configure({ sms_provider_url: 'file:///etc/passwd' }));
  assert.throws(() => configure({ mfa_webauthn_rp_origins: 'localhost:3000' }));
});

// ---------------------------------------------------------------- phone MFA
test('phone MFA: enroll, challenge, verify (aal2), list, unenroll', async () => {
  const { cli, creds } = await newUser();
  const phone = phoneNo();
  const en = await cli.auth.mfa.enroll({ factorType: 'phone', phone, friendlyName: 'my phone' });
  assert.equal(en.error, null);
  assert.equal(en.data.type, 'phone');
  assert.equal(en.data.phone, phone);
  const ch = await cli.auth.mfa.challenge({ factorId: en.data.id, channel: 'sms' });
  assert.equal(ch.error, null);
  assert.equal(ch.data.type, 'phone');
  assert.ok(ch.data.expires_at > Date.now() / 1000);
  const m = sms.last(phone);
  assert.match(m.text, /^Your code is \d{6}$/);
  const bad = await cli.auth.mfa.verify({ factorId: en.data.id, challengeId: ch.data.id, code: m.code === '000000' ? '111111' : '000000' });
  assert.equal(bad.error?.code, 'mfa_verification_failed');
  const ok = await cli.auth.mfa.verify({ factorId: en.data.id, challengeId: ch.data.id, code: m.code });
  assert.equal(ok.error, null);
  const level = await aal(cli);
  assert.equal(level.currentLevel, 'aal2');
  assert.ok(level.currentAuthenticationMethods.some((x) => x.method === 'mfa/phone'));
  // a verified challenge cannot be used again
  const again = await cli.auth.mfa.verify({ factorId: en.data.id, challengeId: ch.data.id, code: m.code });
  assert.equal(again.error?.code, 'mfa_challenge_not_found');
  const dup = await cli.auth.mfa.enroll({ factorType: 'phone', phone, friendlyName: 'again' });
  assert.equal(dup.error?.code, 'phone_exists');
  const list = await cli.auth.mfa.listFactors();
  assert.equal(list.data.phone.length, 1);
  assert.equal(list.data.phone[0].phone, phone);

  // a new aal1 session steps up through WhatsApp
  const other = await signInAgain(creds);
  assert.equal((await aal(other)).nextLevel, 'aal2');
  const wch = await other.auth.mfa.challenge({ factorId: en.data.id, channel: 'whatsapp' });
  assert.equal(wch.error, null);
  assert.equal(sms.last(phone).to, `whatsapp:${phone}`);
  assert.equal((await other.auth.mfa.verify({ factorId: en.data.id, challengeId: wch.data.id, code: sms.last(phone).code })).error, null);
  assert.equal((await aal(other)).currentLevel, 'aal2');

  // aal1 sessions can neither add a factor nor remove a verified one
  const third = await signInAgain(creds);
  assert.equal((await third.auth.mfa.enroll({ factorType: 'totp' })).error?.code, 'insufficient_aal');
  assert.equal((await third.auth.mfa.unenroll({ factorId: en.data.id })).error?.code, 'insufficient_aal');
  assert.equal((await cli.auth.mfa.unenroll({ factorId: en.data.id })).error, null);
  assert.equal((await cli.auth.mfa.listFactors()).data.phone.length, 0);
  // an unenrolled factor cannot be challenged or verified
  assert.equal((await cli.auth.mfa.challenge({ factorId: en.data.id })).error?.code, 'mfa_factor_not_found');
  assert.equal((await cli.auth.mfa.verify({ factorId: en.data.id, challengeId: ch.data.id, code: '123456' })).error?.code, 'mfa_factor_not_found');
});

test('phone MFA limits: attempts, expiry, resend frequency, Twilio Verify, disabled', async () => {
  const { cli } = await newUser();
  const phone = phoneNo();
  const en = await cli.auth.mfa.enroll({ factorType: 'phone', phone });
  // otp_max_attempts wrong codes void the challenge
  const ch = await cli.auth.mfa.challenge({ factorId: en.data.id });
  const code = sms.last(phone).code;
  const wrong = code === '000000' ? '111111' : '000000';
  for (let i = 0; i < 5; i++) {
    assert.equal((await cli.auth.mfa.verify({ factorId: en.data.id, challengeId: ch.data.id, code: wrong })).error?.code, 'mfa_verification_failed');
  }
  assert.equal((await cli.auth.mfa.verify({ factorId: en.data.id, challengeId: ch.data.id, code })).error?.code, 'mfa_challenge_expired');
  // sms_otp_exp
  configure({ sms_otp_exp: '1' });
  const ch2 = await cli.auth.mfa.challenge({ factorId: en.data.id });
  await new Promise((r) => setTimeout(r, 2100));
  assert.equal((await cli.auth.mfa.verify({ factorId: en.data.id, challengeId: ch2.data.id, code: sms.last(phone).code })).error?.code, 'mfa_challenge_expired');
  configure({ sms_otp_exp: null });
  // resend frequency (smtp_max_frequency, as for SMS sign-in codes)
  configure({ smtp_max_frequency: '60' });
  assert.equal((await cli.auth.mfa.challenge({ factorId: en.data.id })).error?.code, 'over_sms_send_rate_limit');
  configure({ smtp_max_frequency: '0' });
  // Twilio Verify texts and checks the code
  configure({ sms_provider: 'twilio_verify' });
  const ch3 = await cli.auth.mfa.challenge({ factorId: en.data.id });
  assert.equal(sms.last(phone).provider, 'twilio_verify');
  assert.equal((await cli.auth.mfa.verify({ factorId: en.data.id, challengeId: ch3.data.id, code: wrong })).error?.code, 'mfa_verification_failed');
  assert.equal((await cli.auth.mfa.verify({ factorId: en.data.id, challengeId: ch3.data.id, code: sms.last(phone).code })).error, null);
  configure({ sms_provider: 'twilio' });
  // disabled
  const { cli: sb2 } = await newUser();
  configure({ mfa_phone_enroll_enabled: 'false' });
  assert.equal((await sb2.auth.mfa.enroll({ factorType: 'phone', phone: phoneNo() })).error?.code, 'mfa_phone_enroll_not_enabled');
  configure({ mfa_phone_enroll_enabled: 'true', mfa_phone_verify_enabled: 'false' });
  assert.equal((await cli.auth.mfa.challenge({ factorId: en.data.id })).error?.code, 'mfa_phone_verify_not_enabled');
  configure({ mfa_phone_verify_enabled: 'true' });
  assert.equal((await sb2.auth.mfa.enroll({ factorType: 'phone', phone: 'not a number' })).error?.code, 'validation_failed');
});

test('TOTP challengeAndVerify', async () => {
  const { cli } = await newUser();
  const en = await cli.auth.mfa.enroll({ factorType: 'totp' });
  const r = await cli.auth.mfa.challengeAndVerify({ factorId: en.data.id, code: totp(en.data.totp.secret) });
  assert.equal(r.error, null);
  assert.equal((await aal(cli)).currentLevel, 'aal2');
});

// ---------------------------------------------------------------- WebAuthn MFA
async function registerWebAuthn(cli, auth, name = `key-${uniq()}`) {
  holder.current = auth;
  const r = await cli.auth.mfa.webauthn.register({ friendlyName: name, webauthn: RP });
  return r;
}
const webauthnFactor = async (cli) => (await cli.auth.mfa.listFactors()).data.webauthn[0];

test('WebAuthn: register and authenticate with the js client (ES256, attestation none)', async () => {
  const { cli, creds } = await newUser();
  const stale = await cli.auth.mfa.enroll({ factorType: 'webauthn', friendlyName: 'never finished' });
  assert.equal(stale.error, null);
  const key = new SoftAuthenticator();
  const reg = await registerWebAuthn(cli, key, 'yubikey');
  assert.equal(reg.error, null, reg.error?.message);
  assert.ok(reg.data.access_token);
  const opts = key.lastOptions;
  assert.equal(opts.rp.id, 'localhost');
  assert.equal(opts.attestation, 'none');
  assert.deepEqual(opts.pubKeyCredParams.map((p) => p.alg), [-7, -8, -257]);
  let level = await aal(cli);
  assert.equal(level.currentLevel, 'aal2');
  assert.ok(level.currentAuthenticationMethods.some((x) => x.method === 'mfa/webauthn'));
  const f = await webauthnFactor(cli);
  assert.equal(f.friendly_name, 'yubikey');
  assert.equal(f.status, 'verified');
  assert.equal(sql(`SELECT attestation_format || ',' || attestation_type || ',' || alg || ',' || sign_count
                    FROM auth.mfa_webauthn_credentials WHERE factor_id = '${f.id}'`), 'none,none,-7,0');

  // a new aal1 session steps up with the security key
  const sb2 = await signInAgain(creds);
  assert.equal((await aal(sb2)).nextLevel, 'aal2');
  const au = await sb2.auth.mfa.webauthn.authenticate({ factorId: f.id, webauthn: RP });
  assert.equal(au.error, null, au.error?.message);
  assert.equal(key.lastOptions.rpId, 'localhost');
  assert.equal(key.lastOptions.allowCredentials.length, 1);
  level = await aal(sb2);
  assert.equal(level.currentLevel, 'aal2');
  assert.equal(sql(`SELECT sign_count FROM auth.mfa_webauthn_credentials WHERE factor_id = '${f.id}'`), '1');
  // rpId / rpOrigins default to window.location in a browser
  const sb3 = await signInAgain(creds);
  assert.equal((await sb3.auth.mfa.webauthn.authenticate({ factorId: f.id })).error, null);

  // aal checks: an aal1 session cannot unenroll or add factors
  const sb4 = await signInAgain(creds);
  assert.equal((await sb4.auth.mfa.unenroll({ factorId: f.id })).error?.code, 'insufficient_aal');
  assert.equal((await sb4.auth.mfa.enroll({ factorType: 'webauthn', friendlyName: 'second' })).error?.code, 'insufficient_aal');
  // ... nor complete a factor left unverified before the first one was verified
  holder.current = new SoftAuthenticator();
  assert.equal((await sb4.auth.mfa.webauthn.challenge({ factorId: stale.data.id, webauthn: RP })).error?.code, 'insufficient_aal');
  assert.equal((await cli.auth.mfa.webauthn.challenge({ factorId: stale.data.id, webauthn: RP })).error, null);
  // the admin API lists it
  const listed = await admin.auth.admin.mfa.listFactors({ userId: reg.data.user.id });
  assert.equal(listed.data.factors[0].factor_type, 'webauthn');
  assert.equal((await cli.auth.mfa.unenroll({ factorId: f.id })).error, null);
  assert.equal(sql(`SELECT count(*) FROM auth.mfa_webauthn_credentials WHERE factor_id = '${f.id}'`), '0');
  // unenrolled: gone
  assert.equal((await cli.auth.mfa.challenge({ factorId: f.id, webauthn: RP })).error?.code, 'mfa_factor_not_found');
});

test('WebAuthn: algorithms and attestation formats', async () => {
  for (const [alg, fmt] of [['EdDSA', 'none'], ['RS256', 'none'], ['ES256', 'packed-self'], ['EdDSA', 'packed-self'],
    ['RS256', 'packed-self'], ['ES256', 'packed'], ['RS256', 'packed'], ['ES256', 'fido-u2f']]) {
    const { cli, creds } = await newUser();
    const key = new SoftAuthenticator({ alg, fmt });
    const reg = await registerWebAuthn(cli, key);
    assert.equal(reg.error, null, `${alg}/${fmt}: ${reg.error?.message}`);
    const f = await webauthnFactor(cli);
    const row = sql(`SELECT attestation_format || ',' || attestation_type || ',' || alg FROM auth.mfa_webauthn_credentials WHERE factor_id = '${f.id}'`);
    const want = { none: 'none,none', 'packed-self': 'packed,self', packed: 'packed,basic', 'fido-u2f': 'fido-u2f,basic' }[fmt];
    assert.equal(row, `${want},${{ ES256: -7, EdDSA: -8, RS256: -257 }[alg]}`);
    const sb2 = await signInAgain(creds);
    const au = await sb2.auth.mfa.webauthn.authenticate({ factorId: f.id, webauthn: RP });
    assert.equal(au.error, null, `${alg}/${fmt} authenticate: ${au.error?.message}`);
    assert.equal((await aal(sb2)).currentLevel, 'aal2');
  }
});

test('WebAuthn: rejected registrations', async () => {
  const cases = [
    ['challenge', /challenge does not match/], ['origin', /origin .* not allowed/], ['rpIdHash', /rpIdHash/],
    ['noUP', /user presence/], ['type', /type is wrong/], ['crossOrigin', /cross-origin/], ['signature', /signature/],
  ];
  const { cli } = await newUser();
  for (const [fault, msg] of cases) {
    const key = new SoftAuthenticator({ fmt: fault === 'signature' ? 'packed-self' : 'none' });
    key.fault = fault;
    const r = await registerWebAuthn(cli, key, `bad-${fault}`);
    assert.equal(r.error?.code, 'mfa_verification_failed', fault);
    assert.match(r.error.message, msg, fault);
  }
  // UV required by the server, not performed by the authenticator
  configure({ mfa_webauthn_user_verification: 'required' });
  const r = await registerWebAuthn(cli, new SoftAuthenticator({ uv: false }), 'no-uv');
  assert.match(r.error?.message ?? '', /user verification/);
  configure({ mfa_webauthn_user_verification: 'preferred' });
  assert.equal(sql(`SELECT count(*) FROM auth.mfa_factors f JOIN auth.users u ON u.id = f.user_id
                    WHERE f.status = 'verified' AND f.factor_type = 'webauthn' AND f.friendly_name LIKE 'bad-%'`), '0');
  // the server refuses a client-chosen RP ID or origin it was not configured for
  const en = await cli.auth.mfa.enroll({ factorType: 'webauthn', friendlyName: 'rp-check' });
  const c1 = await cli.auth.mfa.challenge({ factorId: en.data.id, webauthn: { rpId: 'evil.example', rpOrigins: ['https://evil.example'] } });
  assert.equal(c1.error?.code, 'validation_failed');
  const c2 = await cli.auth.mfa.challenge({ factorId: en.data.id, webauthn: { rpId: 'localhost', rpOrigins: ['http://localhost:4000'] } });
  assert.equal(c2.error?.code, 'validation_failed');
  // a credential can be registered once only (across users)
  const key = new SoftAuthenticator();
  assert.equal((await registerWebAuthn(cli, key, 'mine')).error, null);
  const { cli: other } = await newUser();
  const stolen = await registerWebAuthn(other, key, 'stolen');
  assert.match(stolen.error?.message ?? '', /already registered/);
  // disabled
  const { cli: sb3 } = await newUser();
  configure({ mfa_webauthn_enroll_enabled: 'false' });
  assert.equal((await sb3.auth.mfa.enroll({ factorType: 'webauthn', friendlyName: 'x' })).error?.code, 'mfa_webauthn_enroll_not_enabled');
  configure({ mfa_webauthn_enroll_enabled: 'true' });
});

test('WebAuthn: rejected assertions, replay and counter regression', async () => {
  const { cli, creds } = await newUser();
  const key = new SoftAuthenticator();
  assert.equal((await registerWebAuthn(cli, key)).error, null);
  const f = await webauthnFactor(cli);
  const sb2 = await signInAgain(creds);
  holder.current = key;
  for (const [fault, msg] of [['challenge', /challenge/], ['origin', /origin/], ['rpIdHash', /rpIdHash/],
    ['noUP', /user presence/], ['signature', /invalid assertion signature/], ['type', /type is wrong/],
    ['credId', /not the one registered/], ['userHandle', /userHandle/]]) {
    key.fault = fault;
    const r = await sb2.auth.mfa.webauthn.authenticate({ factorId: f.id, webauthn: RP });
    assert.equal(r.error?.code, 'mfa_verification_failed', fault);
    assert.match(r.error.message, msg, fault);
    assert.equal((await aal(sb2)).currentLevel, 'aal1', fault);
  }
  key.fault = null;

  // replay: a challenge is single-use even when the first answer succeeded
  const ch = await sb2.auth.mfa.webauthn.challenge({ factorId: f.id, webauthn: RP });
  assert.equal(ch.error, null);
  const cred = ch.data.webauthn.credential_response;
  const v1 = await sb2.auth.mfa.verify({ factorId: f.id, challengeId: ch.data.challengeId,
    webauthn: { type: 'request', ...RP, credential_response: cred } });
  assert.equal(v1.error, null);
  const v2 = await sb2.auth.mfa.verify({ factorId: f.id, challengeId: ch.data.challengeId,
    webauthn: { type: 'request', ...RP, credential_response: cred } });
  assert.equal(v2.error?.code, 'mfa_challenge_not_found');
  // ... and the same assertion against a fresh challenge fails on the challenge
  const ch2 = await sb2.auth.mfa.challenge({ factorId: f.id, webauthn: RP });
  const v3 = await sb2.auth.mfa.verify({ factorId: f.id, challengeId: ch2.data.id,
    webauthn: { type: 'request', ...RP, credential_response: cred } });
  assert.match(v3.error?.message ?? '', /challenge does not match/);
  // a failed answer also consumes the challenge
  const v4 = await sb2.auth.mfa.verify({ factorId: f.id, challengeId: ch2.data.id,
    webauthn: { type: 'request', ...RP, credential_response: cred } });
  assert.equal(v4.error?.code, 'mfa_challenge_not_found');

  // signature counter regression (cloned authenticator)
  const count = Number(sql(`SELECT sign_count FROM auth.mfa_webauthn_credentials WHERE factor_id = '${f.id}'`));
  assert.ok(count >= 1);
  key.fault = 'counterRegress';
  const cr = await sb2.auth.mfa.webauthn.authenticate({ factorId: f.id, webauthn: RP });
  assert.match(cr.error?.message ?? '', /signature counter/);
  key.fault = null;
  key.counter = count + 5;
  assert.equal((await sb2.auth.mfa.webauthn.authenticate({ factorId: f.id, webauthn: RP })).error, null);
  // expired challenge
  configure({ mfa_challenge_expiry: '1' });
  const ch3 = await sb2.auth.mfa.webauthn.challenge({ factorId: f.id, webauthn: RP });
  await new Promise((r) => setTimeout(r, 2100));
  const v5 = await sb2.auth.mfa.verify({ factorId: f.id, challengeId: ch3.data.challengeId,
    webauthn: { type: 'request', ...RP, credential_response: ch3.data.webauthn.credential_response } });
  assert.equal(v5.error?.code, 'mfa_challenge_expired');
  configure({ mfa_challenge_expiry: null });
  // the wrong ceremony type for the challenge
  const ch4 = await sb2.auth.mfa.webauthn.challenge({ factorId: f.id, webauthn: RP });
  const v6 = await api(sb2, 'POST', `/factors/${f.id}/verify`, { challenge_id: ch4.data.challengeId,
    webauthn: { type: 'create', ...RP, credential_response: JSON.parse(JSON.stringify({ id: 'x', response: {} })) } });
  assert.equal(v6.status, 422);
  assert.match(v6.body.msg, /webauthn.type must be "request"/);
});

test('WebAuthn: malformed and oversize input (fuzz)', async () => {
  const { cli } = await newUser();
  const en = await cli.auth.mfa.enroll({ factorType: 'webauthn', friendlyName: 'fuzz' });
  const key = new SoftAuthenticator();
  holder.current = key;
  const b64 = (b) => Buffer.from(b).toString('base64url');
  // a valid registration response to mutate
  async function attempt(mutate) {
    const ch = await api(cli, 'POST', `/factors/${en.data.id}/challenge`, { webauthn: RP });
    assert.equal(ch.status, 200, JSON.stringify(ch.body));
    const pk = ch.body.webauthn.credential_options.publicKey;
    const cred = key.makeCredential({ ...pk, challenge: Buffer.from(pk.challenge, 'base64url'),
      user: { ...pk.user, id: Buffer.from(pk.user.id, 'base64url') } }, SITE);
    const response = {
      clientDataJSON: b64(cred.response.clientDataJSON), attestationObject: b64(cred.response.attestationObject),
    };
    const body = { challenge_id: ch.body.id, webauthn: { type: 'create', ...RP,
      credential_response: { id: cred.id, rawId: cred.id, type: 'public-key', response } } };
    mutate(body.webauthn.credential_response.response, Buffer.from(cred.response.attestationObject), body);
    return api(cli, 'POST', `/factors/${en.data.id}/verify`, body);
  }
  const rnd = (n) => crypto.randomBytes(n);
  const mutations = [
    (r) => { r.attestationObject = b64(rnd(64)); },
    (r) => { r.attestationObject = b64(Buffer.from([0xbf, 0x63, 0x66, 0x6d, 0x74, 0x64, 0x6e, 0x6f, 0x6e, 0x65, 0xff])); },   // indefinite map
    (r) => { r.attestationObject = b64(Buffer.concat([Buffer.alloc(40, 0x81), Buffer.from([0])])); },                     // deep nesting
    (r) => { r.attestationObject = b64(Buffer.from([0x9b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff])); },          // huge array
    (r) => { r.attestationObject = b64(Buffer.from([0xa2, 0x61, 0x61, 0x01, 0x61, 0x61, 0x02])); },                      // duplicate key
    (r) => { r.attestationObject = b64(Buffer.from([0xc2, 0x41, 0x00])); },                                              // tag
    (r) => { r.attestationObject = b64(cbor({ fmt: 'none', attStmt: {}, authData: rnd(36) })); },
    (r) => { r.attestationObject = b64(cbor({ fmt: 'tpm', attStmt: {}, authData: rnd(100) })); },
    (r) => { r.attestationObject = b64(cbor({ fmt: 'none', attStmt: { x: 1 }, authData: new RawCbor([0x40]) })); },
    (r) => { r.attestationObject = b64(rnd(70000)); },                                                                   // oversize
    (r) => { r.attestationObject = 'not base64url!'; },
    (r) => { r.attestationObject = 'A'; },
    (r) => { r.clientDataJSON = b64(Buffer.from('{"type":')); },
    (r) => { r.clientDataJSON = b64(Buffer.from([0xff, 0xfe, 0x00])); },
    (r) => { r.clientDataJSON = b64(Buffer.alloc(9000, 0x20)); },
    (r) => { delete r.clientDataJSON; },
    (r, a, body) => { body.webauthn.credential_response = 'x'; },
    (r, a, body) => { body.webauthn = [1, 2]; },
    (r, a, body) => { body.webauthn.credential_response.id = b64(rnd(2000)); body.webauthn.credential_response.rawId = undefined; },
  ];
  // bit flips, truncations and extensions of the valid attestation object
  for (let i = 0; i < 60; i++) {
    mutations.push((r, att) => {
      const b = Buffer.from(att);
      if (i % 3 === 0) b[crypto.randomInt(b.length)] ^= 1 << crypto.randomInt(8);
      if (i % 3 === 1) { r.attestationObject = b64(b.subarray(0, crypto.randomInt(b.length))); return; }
      if (i % 3 === 2) { r.attestationObject = b64(Buffer.concat([b, rnd(1 + crypto.randomInt(8))])); return; }
      r.attestationObject = b64(b);
    });
  }
  let accepted = false;
  const reasons = new Set();
  for (const m of mutations) {
    const r = await attempt(m);
    assert.ok(r.status === 422 || r.status === 400 || r.status === 200, `HTTP ${r.status}: ${JSON.stringify(r.body)}`);
    if (r.status === 200) { accepted = true; break; }  // a flip in an unchecked byte (e.g. the AAGUID)
    reasons.add(r.body.msg.replace(/[0-9a-f-]{36}/g, ''));
  }
  if (process.env.SHOW_FUZZ) console.log([...reasons].join('\n'));
  assert.ok(reasons.size >= 15, [...reasons].join('\n'));
  // the unmodified response is accepted
  if (!accepted) assert.equal((await attempt(() => {})).status, 200);
  // the server is still fine
  assert.equal((await fetch(`${BASE}/auth/v1/health`)).status, 200);
  // a huge body is refused before any crypto
  const big = await api(cli, 'POST', `/factors/${en.data.id}/verify`, { challenge_id: crypto.randomUUID(),
    webauthn: { type: 'create', credential_response: { response: { attestationObject: 'A'.repeat(2_000_000) } } } });
  assert.ok(big.status >= 400 && big.status < 500, `HTTP ${big.status}`);
});

test('no secrets in the server log', () => {
  const logFile = process.env.PG_LOG;
  if (!logFile) return;
  const log = readFileSync(logFile, 'utf8');
  for (const s of [SMS_CREDS.twilioToken, SMS_CREDS.messagebirdKey, SMS_CREDS.vonageSecret, SMS_CREDS.textlocalKey, SMS_CREDS.webhookSecret]) {
    assert.ok(!log.includes(s), 'secret in server log');
  }
});
