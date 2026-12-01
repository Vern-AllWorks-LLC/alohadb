// Test helpers for the phone and WebAuthn MFA tests (e2e_mfa.mjs):
//  - a fake SMS gateway speaking the Twilio Messages, Twilio Verify,
//    MessageBird, Vonage and Textlocal APIs plus a signed webhook, which
//    keeps every message in memory;
//  - a software WebAuthn authenticator (node:crypto keys, hand-built CBOR
//    attestation objects, authenticator data and clientDataJSON, X.509
//    attestation certificates), with fault injection for negative tests;
//  - a navigator.credentials / PublicKeyCredential stub so that
//    the js client's own mfa.webauthn API runs under node.
import http from 'node:http';
import crypto from 'node:crypto';

const b64u = (b) => Buffer.from(b).toString('base64url');
const sha256 = (b) => crypto.createHash('sha256').update(b).digest();

// ---------------------------------------------------------------- fake SMS gateway
export const SMS_CREDS = {
  twilioSid: 'ACtest-fake-account-sid', twilioToken: 'twilio-secret-token-1',
  verifyService: 'VAtest-fake-verify-sid', twilioFrom: '+15550001111',
  messagebirdKey: 'mb-live-secret-key-2', vonageKey: 'vonage-key', vonageSecret: 'vonage-secret-3',
  textlocalKey: 'textlocal-secret-key-4', webhookSecret: Buffer.from('webhook-signing-secret-5').toString('base64'),
};

export async function startSmsGateway(port = 0) {
  const messages = [];
  const verifications = new Map();   // phone -> code (Twilio Verify)
  let failNext = null;               // {status, body} for the next request
  let seq = 0;
  const server = http.createServer((req, res) => {
    let raw = '';
    req.on('data', (d) => (raw += d));
    req.on('end', () => {
      const json = (status, obj) => { res.writeHead(status, { 'content-type': 'application/json' }); res.end(JSON.stringify(obj)); };
      if (failNext) { const f = failNext; failNext = null; return json(f.status, f.body); }
      const url = new URL(req.url, 'http://x');
      const form = Object.fromEntries(new URLSearchParams(raw));
      const auth = req.headers.authorization || '';
      const basicOk = auth === 'Basic ' + Buffer.from(`${SMS_CREDS.twilioSid}:${SMS_CREDS.twilioToken}`).toString('base64');
      const record = (m) => { m.id = `msg-${++seq}`; m.code = (m.text?.match(/(\d{6,10})/) || [])[1]; m.headers = req.headers; m.raw = raw; messages.push(m); return m; };
      let m;
      if ((m = url.pathname.match(/^\/2010-04-01\/Accounts\/([^/]+)\/Messages\.json$/)) && req.method === 'POST') {
        if (!basicOk || m[1] !== SMS_CREDS.twilioSid) return json(401, { code: 20003, message: 'Authenticate', status: 401 });
        const r = record({ provider: 'twilio', to: form.To, from: form.From, service: form.MessagingServiceSid, text: form.Body });
        return json(201, { sid: 'SM' + r.id, status: 'queued', error_code: null, error_message: null });
      }
      if ((m = url.pathname.match(/^\/v2\/Services\/([^/]+)\/(Verifications|VerificationCheck)$/)) && req.method === 'POST') {
        if (!basicOk || m[1] !== SMS_CREDS.verifyService) return json(401, { code: 20003, message: 'Authenticate', status: 401 });
        if (m[2] === 'Verifications') {
          const code = String(crypto.randomInt(1e6)).padStart(6, '0');
          verifications.set(form.To, code);
          const r = record({ provider: 'twilio_verify', to: form.To, channel: form.Channel, text: `Your verification code is ${code}` });
          return json(201, { sid: 'VE' + r.id, status: 'pending', to: form.To, channel: form.Channel });
        }
        const ok = verifications.get(form.To) === form.Code;
        if (ok) verifications.delete(form.To);
        if (!verifications.has(form.To) && !ok) return json(404, { code: 20404, message: 'not found', status: 404 });
        return json(200, { sid: 'VE-check', status: ok ? 'approved' : 'pending', valid: ok });
      }
      if (url.pathname === '/messages' && req.method === 'POST') {
        if (auth !== `AccessKey ${SMS_CREDS.messagebirdKey}`) return json(401, { errors: [{ code: 2, description: 'Request not allowed (incorrect access_key)' }] });
        const r = record({ provider: 'messagebird', to: form.recipients, from: form.originator, text: form.body });
        return json(201, { id: 'mb-' + r.id, recipients: { totalCount: 1 } });
      }
      if (url.pathname === '/sms/json' && req.method === 'POST') {
        if (form.api_key !== SMS_CREDS.vonageKey || form.api_secret !== SMS_CREDS.vonageSecret) {
          return json(200, { 'message-count': '1', messages: [{ status: '4', 'error-text': 'Bad Credentials' }] });
        }
        const r = record({ provider: 'vonage', to: form.to, from: form.from, text: form.text });
        return json(200, { 'message-count': '1', messages: [{ status: '0', 'message-id': 'vn-' + r.id, to: form.to }] });
      }
      if (url.pathname === '/send/' && req.method === 'POST') {
        if (form.apikey !== SMS_CREDS.textlocalKey) return json(200, { status: 'failure', errors: [{ code: 3, message: 'Invalid login details' }] });
        const r = record({ provider: 'textlocal', to: form.numbers, from: form.sender, text: form.message });
        return json(200, { status: 'success', batch_id: 99, messages: [{ id: 'tl-' + r.id, recipient: Number(form.numbers) }] });
      }
      if (url.pathname === '/hook' && req.method === 'POST') {
        // Standard Webhooks signature: base64(HMAC-SHA256(key, id.timestamp.body))
        const id = req.headers['webhook-id'], ts = req.headers['webhook-timestamp'];
        const want = 'v1,' + crypto.createHmac('sha256', Buffer.from(SMS_CREDS.webhookSecret, 'base64')).update(`${id}.${ts}.${raw}`).digest('base64');
        if (req.headers['webhook-signature'] !== want || Math.abs(Date.now() / 1000 - Number(ts)) > 300) {
          return json(401, { error: { message: 'bad signature' } });
        }
        const p = JSON.parse(raw);
        const r = record({ provider: 'webhook', to: p.sms.phone, text: p.sms.message, otp: p.sms.otp, kind: p.sms.kind, channel: p.sms.channel, payload: p });
        return json(200, { message_id: 'wh-' + r.id });
      }
      json(404, { error: 'not_found' });
    });
  });
  await new Promise((r) => server.listen(port, '127.0.0.1', r));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    messages,
    failNext: (status, body) => { failNext = { status, body }; },
    last: (to) => [...messages].reverse().find((x) => !to || String(x.to).replace(/^whatsapp:/, '').replace(/^\+/, '') === to.replace(/^\+/, '')),
    close: () => server.close(),
  };
}

// ---------------------------------------------------------------- CBOR / DER encoders
export class RawCbor { constructor(buf) { this.buf = Buffer.from(buf); } }

function cborHead(major, n) {
  const m = major << 5;
  if (typeof n === 'bigint' || n >= 2 ** 32) { const b = Buffer.alloc(9); b[0] = m | 27; b.writeBigUInt64BE(BigInt(n), 1); return b; }
  if (n < 24) return Buffer.from([m | n]);
  if (n < 256) return Buffer.from([m | 24, n]);
  if (n < 65536) { const b = Buffer.alloc(3); b[0] = m | 25; b.writeUInt16BE(n, 1); return b; }
  const b = Buffer.alloc(5); b[0] = m | 26; b.writeUInt32BE(n, 1); return b;
}

export function cbor(v) {
  if (v instanceof RawCbor) return v.buf;
  if (v === false) return Buffer.from([0xf4]);
  if (v === true) return Buffer.from([0xf5]);
  if (v === null) return Buffer.from([0xf6]);
  if (typeof v === 'number') return v >= 0 ? cborHead(0, v) : cborHead(1, -1 - v);
  if (typeof v === 'string') { const b = Buffer.from(v, 'utf8'); return Buffer.concat([cborHead(3, b.length), b]); }
  if (v instanceof Uint8Array) return Buffer.concat([cborHead(2, v.length), Buffer.from(v)]);
  if (Array.isArray(v)) return Buffer.concat([cborHead(4, v.length), ...v.map(cbor)]);
  const entries = v instanceof Map ? [...v.entries()] : Object.entries(v);
  return Buffer.concat([cborHead(5, entries.length), ...entries.flatMap(([k, x]) => [cbor(k), cbor(x)])]);
}

function derLen(n) {
  if (n < 128) return Buffer.from([n]);
  const bytes = []; while (n > 0) { bytes.unshift(n & 255); n >>= 8; }
  return Buffer.from([0x80 | bytes.length, ...bytes]);
}
const der = (tag, ...parts) => { const body = Buffer.concat(parts); return Buffer.concat([Buffer.from([tag]), derLen(body.length), body]); };
const seq = (...p) => der(0x30, ...p);
const set = (...p) => der(0x31, ...p);
function oid(s) {
  const a = s.split('.').map(Number);
  const out = [40 * a[0] + a[1]];
  for (const n of a.slice(2)) { const b = [n & 127]; let x = n >> 7; while (x > 0) { b.unshift((x & 127) | 128); x >>= 7; } out.push(...b); }
  return der(0x06, Buffer.from(out));
}
const utf8 = (s) => der(0x0c, Buffer.from(s, 'utf8'));
const printable = (s) => der(0x13, Buffer.from(s, 'ascii'));
const octet = (b) => der(0x04, b);
const derInt = (n) => der(0x02, Buffer.from([n]));
function utcTime(d) {
  const p = (x) => String(x).padStart(2, '0');
  return der(0x17, Buffer.from(`${p(d.getUTCFullYear() % 100)}${p(d.getUTCMonth() + 1)}${p(d.getUTCDate())}000000Z`));
}
function name({ C = 'US', O = 'Soft Authenticators', OU = 'Authenticator Attestation', CN = 'Soft Key' } = {}) {
  const rdn = (o, v) => set(seq(oid(o), v));
  return seq(...[C && rdn('2.5.4.6', printable(C)), O && rdn('2.5.4.10', utf8(O)),
    OU && rdn('2.5.4.11', utf8(OU)), CN && rdn('2.5.4.3', utf8(CN))].filter(Boolean));
}

// An X.509 v3 attestation certificate for pubKey signed by caKey (ES256).
export function makeCert(pubKey, caKey, { aaguid, subject, ca = false } = {}) {
  const sigAlg = seq(oid('1.2.840.10045.4.3.2'));
  const exts = [seq(oid('2.5.29.19'), der(0x01, Buffer.from([0xff])), octet(ca ? seq(der(0x01, Buffer.from([0xff]))) : seq()))];
  if (aaguid) exts.push(seq(oid('1.3.6.1.4.1.45724.1.1.4'), octet(octet(aaguid))));
  const now = new Date();
  const tbs = seq(der(0xa0, derInt(2)), der(0x02, crypto.randomBytes(8).fill(1, 0, 1)), sigAlg, name({ CN: 'Soft CA', OU: 'CA' }),
    seq(utcTime(new Date(now - 86400e3)), utcTime(new Date(+now + 365 * 86400e3))), name(subject),
    pubKey.export({ type: 'spki', format: 'der' }), der(0xa3, seq(...exts)));
  const sig = crypto.sign('sha256', tbs, caKey);
  return seq(tbs, sigAlg, der(0x03, Buffer.concat([Buffer.from([0]), sig])));
}

// ---------------------------------------------------------------- software authenticator
const ALGS = { ES256: -7, EdDSA: -8, RS256: -257 };

export class SoftAuthenticator {
  // alg: ES256 | EdDSA | RS256; fmt: none | packed-self | packed | fido-u2f
  constructor({ alg = 'ES256', fmt = 'none', uv = true } = {}) {
    this.alg = alg;
    this.fmt = fmt;
    this.uv = uv;
    this.keys = alg === 'ES256' ? crypto.generateKeyPairSync('ec', { namedCurve: 'P-256' })
      : alg === 'EdDSA' ? crypto.generateKeyPairSync('ed25519')
        : crypto.generateKeyPairSync('rsa', { modulusLength: 2048 });
    this.credId = crypto.randomBytes(32);
    this.aaguid = fmt === 'fido-u2f' ? Buffer.alloc(16) : crypto.randomBytes(16);
    this.counter = 0;
    this.fault = null;          // see clientData() / authData() / sign()
    this.userHandle = null;
    this.last = null;           // the last credential returned
  }

  coseKey() {
    const jwk = this.keys.publicKey.export({ format: 'jwk' });
    const b = (s) => Buffer.from(s, 'base64url');
    if (this.alg === 'ES256') return new Map([[1, 2], [3, -7], [-1, 1], [-2, b(jwk.x)], [-3, b(jwk.y)]]);
    if (this.alg === 'EdDSA') return new Map([[1, 1], [3, -8], [-1, 6], [-2, b(jwk.x)]]);
    return new Map([[1, 3], [3, -257], [-1, b(jwk.n)], [-2, b(jwk.e)]]);
  }

  sign(data, key = this.keys.privateKey, alg = this.alg) {
    const sig = crypto.sign(alg === 'EdDSA' ? null : 'sha256', data, key);
    if (this.fault === 'signature') sig[sig.length - 1] ^= 1;
    return sig;
  }

  authData(rpId, attested) {
    const flags = (this.fault === 'noUP' ? 0 : 0x01) | (this.uv ? 0x04 : 0) | (attested ? 0x40 : 0);
    if (!attested) this.counter += this.fault === 'counterRegress' ? -1 : 1;
    const head = Buffer.alloc(37);
    sha256(this.fault === 'rpIdHash' ? 'evil.example' : rpId).copy(head, 0);
    head[32] = flags;
    head.writeUInt32BE(Math.max(this.counter, 0), 33);
    if (!attested) return head;
    const len = Buffer.alloc(2); len.writeUInt16BE(this.credId.length);
    return Buffer.concat([head, this.aaguid, len, this.credId, cbor(this.coseKey())]);
  }

  clientData(type, challenge, origin) {
    const cd = {
      type: this.fault === 'type' ? (type === 'webauthn.get' ? 'webauthn.create' : 'webauthn.get') : type,
      challenge: this.fault === 'challenge' ? b64u(crypto.randomBytes(32)) : b64u(challenge),
      origin: this.fault === 'origin' ? 'https://evil.example' : origin,
      crossOrigin: this.fault === 'crossOrigin',
    };
    return Buffer.from(JSON.stringify(cd));
  }

  attStmt(authData, cdh) {
    const tbs = Buffer.concat([authData, cdh]);
    if (this.fmt === 'none') return {};
    if (this.fmt === 'packed-self') return { alg: ALGS[this.alg], sig: this.sign(tbs) };
    const ca = crypto.generateKeyPairSync('ec', { namedCurve: 'P-256' });
    const att = crypto.generateKeyPairSync('ec', { namedCurve: 'P-256' });
    if (this.fmt === 'packed') {
      const cert = makeCert(att.publicKey, ca.privateKey, { aaguid: this.aaguid });
      return { alg: -7, sig: this.sign(tbs, att.privateKey, 'ES256'), x5c: [cert] };
    }
    if (this.fmt === 'fido-u2f') {
      const cert = makeCert(att.publicKey, ca.privateKey, { subject: { OU: 'U2F', CN: 'U2F key' } });
      const jwk = this.keys.publicKey.export({ format: 'jwk' });
      const pub = Buffer.concat([Buffer.from([4]), Buffer.from(jwk.x, 'base64url'), Buffer.from(jwk.y, 'base64url')]);
      const vd = Buffer.concat([Buffer.from([0]), authData.subarray(0, 32), cdh, this.credId, pub]);
      return { sig: this.sign(vd, att.privateKey, 'ES256'), x5c: [cert] };
    }
    throw new Error(`unknown fmt ${this.fmt}`);
  }

  // navigator.credentials.create({ publicKey })
  makeCredential(pk, origin) {
    const cd = this.clientData('webauthn.create', Buffer.from(pk.challenge), origin);
    const ad = this.authData(pk.rp.id, true);
    this.userHandle = Buffer.from(pk.user.id);
    const attObj = cbor({ fmt: this.fmt.startsWith('packed') ? 'packed' : this.fmt, attStmt: this.attStmt(ad, sha256(cd)), authData: ad });
    this.lastOptions = pk;
    return this.credential({ clientDataJSON: cd, attestationObject: attObj, getTransports: () => ['usb'] });
  }

  // navigator.credentials.get({ publicKey })
  getAssertion(pk, origin) {
    if (!pk.allowCredentials?.some((c) => Buffer.from(c.id).equals(this.credId))) throw Object.assign(new Error('no credential'), { name: 'NotAllowedError' });
    const cd = this.clientData('webauthn.get', Buffer.from(pk.challenge), origin);
    const ad = this.authData(pk.rpId, false);
    const sig = this.sign(Buffer.concat([ad, sha256(cd)]));
    const uh = this.fault === 'userHandle' ? crypto.randomBytes(16) : this.userHandle;
    this.lastOptions = pk;
    return this.credential({ clientDataJSON: cd, authenticatorData: ad, signature: sig, userHandle: uh });
  }

  credential(response) {
    const ab = (b) => (b == null ? null : Uint8Array.from(b).buffer);
    const r = Object.fromEntries(Object.entries(response).map(([k, v]) => [k, typeof v === 'function' ? v : ab(v)]));
    const c = new globalThis.PublicKeyCredential();
    Object.assign(c, {
      id: this.fault === 'credId' ? b64u(crypto.randomBytes(32)) : b64u(this.credId),
      rawId: ab(this.credId), type: 'public-key', response: r, authenticatorAttachment: 'cross-platform',
      getClientExtensionResults: () => ({}),
    });
    this.last = c;
    return c;
  }
}

// Install window.PublicKeyCredential and navigator.credentials, backed by
// whatever authenticator holder.current is.  The js client only runs WebAuthn
// ceremonies where it sees a browser (window and document); see asBrowser().
export function installWebAuthnStub(holder, { origin = 'http://localhost:3000' } = {}) {
  class PublicKeyCredential {}
  globalThis.PublicKeyCredential = PublicKeyCredential;
  const u = new URL(origin);
  globalThis.window = { PublicKeyCredential, location: { hostname: u.hostname, origin: u.origin } };
  const credentials = {
    create: async ({ publicKey }) => holder.current.makeCredential(publicKey, holder.origin ?? origin),
    get: async ({ publicKey }) => holder.current.getAssertion(publicKey, holder.origin ?? origin),
  };
  Object.defineProperty(globalThis, 'navigator', { value: { userAgent: 'node', credentials }, configurable: true, writable: true });
}

// Run fn with a global `document`, so that the js client's browserSupportsWebAuthn()
// is true for its duration.  `document` is not left defined: auth client
// instances created in "browser mode" would start browser-only machinery
// (BroadcastChannel, visibility listeners) that keeps node running.
export async function asBrowser(fn) {
  globalThis.document = { visibilityState: 'visible' };
  try {
    return await fn();
  } finally {
    delete globalThis.document;
  }
}
