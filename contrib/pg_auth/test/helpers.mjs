// Test helpers for the pg_auth end-to-end tests: a local SMTP sink, a fake
// OpenID Connect provider, TOTP codes and psql.
import net from 'node:net';
import http from 'node:http';
import crypto from 'node:crypto';
import { execFileSync, execFile } from 'node:child_process';

// ---------------------------------------------------------------- psql
export function sql(query) {
  return execFileSync('psql', ['-X', '-q', '-At', '-v', 'ON_ERROR_STOP=1', '-c', query], {
    encoding: 'utf8', env: process.env,
  }).trim();
}

// without blocking the event loop (for statements that call back into this
// process, like OpenID discovery against the fake provider)
export function sqlAsync(query) {
  return new Promise((resolve, reject) => {
    execFile('psql', ['-X', '-q', '-At', '-v', 'ON_ERROR_STOP=1', '-c', query], { encoding: 'utf8', env: process.env },
      (err, stdout, stderr) => (err ? reject(new Error(stderr || err.message)) : resolve(stdout.trim())));
  });
}

// ---------------------------------------------------------------- SMTP sink
// Accepts every message (no TLS, no auth) and keeps it in memory.
export async function startSmtpSink(port = 0) {
  const messages = [];
  const waiters = [];
  const server = net.createServer((sock) => {
    let buf = '';
    let inData = false;
    let data = '';
    let rcpt = [];
    sock.write('220 sink ESMTP\r\n');
    sock.on('data', (chunk) => {
      buf += chunk.toString('latin1');
      for (;;) {
        if (inData) {
          const end = buf.indexOf('\r\n.\r\n');
          if (end < 0) return;
          data += buf.slice(0, end);
          buf = buf.slice(end + 5);
          inData = false;
          const msg = parseMessage(data, rcpt);
          messages.push(msg);
          for (const w of [...waiters]) if (w.match(msg)) { waiters.splice(waiters.indexOf(w), 1); w.resolve(msg); }
          data = '';
          rcpt = [];
          sock.write('250 OK queued\r\n');
          continue;
        }
        const nl = buf.indexOf('\r\n');
        if (nl < 0) return;
        const line = buf.slice(0, nl);
        buf = buf.slice(nl + 2);
        const cmd = line.slice(0, 4).toUpperCase();
        if (cmd === 'EHLO' || cmd === 'HELO') sock.write('250-sink\r\n250 8BITMIME\r\n');
        else if (cmd === 'MAIL') sock.write('250 OK\r\n');
        else if (cmd === 'RCPT') { rcpt.push(line.replace(/^RCPT TO:\s*<?([^>]*)>?.*$/i, '$1')); sock.write('250 OK\r\n'); }
        else if (cmd === 'DATA') { inData = true; sock.write('354 go ahead\r\n'); }
        else if (cmd === 'QUIT') { sock.end('221 bye\r\n'); }
        else sock.write('250 OK\r\n');
      }
    });
    sock.on('error', () => {});
  });
  await new Promise((r) => server.listen(port, '127.0.0.1', r));
  return {
    port: server.address().port,
    messages,
    close: () => server.close(),
    // next message to `to` (optionally matching a subject regexp)
    waitFor(to, subject, timeoutMs = 15000) {
      const match = (m) => m.to.includes(to) && (!subject || subject.test(m.subject)) && !m.taken;
      const found = messages.find(match);
      if (found) { found.taken = true; return Promise.resolve(found); }
      return new Promise((resolve, reject) => {
        const w = { match, resolve: (m) => { m.taken = true; clearTimeout(t); resolve(m); } };
        const t = setTimeout(() => { waiters.splice(waiters.indexOf(w), 1); reject(new Error(`no mail to ${to} ${subject ?? ''}`)); }, timeoutMs);
        waiters.push(w);
      });
    },
  };
}

function parseMessage(raw, rcpt) {
  const [head] = raw.split('\r\n\r\n');
  const subjectLine = (head.match(/^Subject: (.*)$/m) || [])[1] || '';
  const subject = subjectLine.replace(/=\?UTF-8\?B\?([^?]*)\?=/g, (_, b) => Buffer.from(b, 'base64').toString('utf8'));
  const parts = {};
  for (const m of raw.matchAll(/Content-Type: (text\/(?:plain|html)); charset=UTF-8\r\nContent-Transfer-Encoding: base64\r\n\r\n([A-Za-z0-9+/=\r\n]+)/g)) {
    parts[m[1]] = Buffer.from(m[2].replace(/\r\n/g, ''), 'base64').toString('utf8');
  }
  const text = parts['text/plain'] || '';
  const link = (text.match(/https?:\/\/\S+\/auth\/v1\/verify\?\S+/) || [])[0];
  const code = (text.match(/code[a-z ]*: (\d{6,10})/) || [])[1];
  return { to: rcpt, subject, text, html: parts['text/html'] || '', link, code, raw };
}

// ---------------------------------------------------------------- TOTP (RFC 6238)
export function base32Decode(s) {
  const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';
  let bits = 0, value = 0; const out = [];
  for (const c of s.replace(/=+$/, '').toUpperCase()) {
    value = (value << 5) | alphabet.indexOf(c); bits += 5;
    if (bits >= 8) { out.push((value >>> (bits - 8)) & 255); bits -= 8; }
  }
  return Buffer.from(out);
}

export function totp(secret, t = Date.now(), stepOffset = 0) {
  const counter = Math.floor(t / 1000 / 30) + stepOffset;
  const msg = Buffer.alloc(8);
  msg.writeBigUInt64BE(BigInt(counter));
  const h = crypto.createHmac('sha1', base32Decode(secret)).update(msg).digest();
  const o = h[19] & 15;
  const bin = ((h[o] & 127) << 24) | (h[o + 1] << 16) | (h[o + 2] << 8) | h[o + 3];
  return String(bin % 1e6).padStart(6, '0');
}

// ---------------------------------------------------------------- fake OIDC provider
// Authorization code flow with PKCE; /authorize approves at once as the
// configured user.  Tokens are checked like a real provider would.
// signIdToken(claims, {alg, kid}) makes ID tokens for signInWithIdToken,
// signed with the RS256 ("rsa-1") or ES256 ("ec-1") key published at /jwks.
export async function startOidcProvider({ clientId, clientSecret, user: initialUser }) {
  let user = initialUser;
  let issuer;
  const codes = new Map();
  const tokens = new Map();
  const b64u = (b) => Buffer.from(b).toString('base64url');
  const keys = {
    'rsa-1': { alg: 'RS256', ...crypto.generateKeyPairSync('rsa', { modulusLength: 2048 }) },
    'ec-1': { alg: 'ES256', ...crypto.generateKeyPairSync('ec', { namedCurve: 'P-256' }) },
  };
  const jwks = { keys: Object.entries(keys).map(([kid, k]) => ({ ...k.publicKey.export({ format: 'jwk' }), kid, alg: k.alg, use: 'sig' })) };
  let jwksHits = 0;
  const signIdToken = (claims, { alg = 'RS256', kid, key } = {}) => {
    kid = kid ?? (alg === 'RS256' ? 'rsa-1' : 'ec-1');
    const head = `${b64u(JSON.stringify({ alg, kid, typ: 'JWT' }))}.${b64u(JSON.stringify(claims))}`;
    const priv = key ?? keys[alg === 'RS256' ? 'rsa-1' : 'ec-1'].privateKey;
    const sig = crypto.sign('sha256', Buffer.from(head), alg === 'ES256' ? { key: priv, dsaEncoding: 'ieee-p1363' } : priv);
    return `${head}.${b64u(sig)}`;
  };
  const server = http.createServer((req, res) => {
    const url = new URL(req.url, issuer);
    let body = '';
    req.on('data', (d) => (body += d));
    req.on('end', () => {
      const json = (status, obj) => { res.writeHead(status, { 'content-type': 'application/json' }); res.end(JSON.stringify(obj)); };
      if (url.pathname === '/.well-known/openid-configuration') {
        return json(200, { issuer, authorization_endpoint: `${issuer}/authorize`, token_endpoint: `${issuer}/token`,
          userinfo_endpoint: `${issuer}/userinfo`, jwks_uri: `${issuer}/jwks`, response_types_supported: ['code'] });
      }
      if (url.pathname === '/jwks') {
        jwksHits++;
        return json(200, jwks);
      }
      if (url.pathname === '/authorize') {
        const p = url.searchParams;
        if (p.get('client_id') !== clientId || p.get('response_type') !== 'code' || p.get('code_challenge_method') !== 'S256') {
          return json(400, { error: 'invalid_request' });
        }
        const code = crypto.randomBytes(16).toString('hex');
        codes.set(code, { challenge: p.get('code_challenge'), redirect: p.get('redirect_uri'), nonce: p.get('nonce'), scope: p.get('scope') });
        server.lastAuthorize = Object.fromEntries(p);
        const back = new URL(p.get('redirect_uri'));
        back.searchParams.set('code', code);
        back.searchParams.set('state', p.get('state'));
        res.writeHead(302, { location: back.toString() });
        return res.end();
      }
      if (url.pathname === '/token' && req.method === 'POST') {
        const p = new URLSearchParams(body);
        const c = codes.get(p.get('code'));
        codes.delete(p.get('code'));
        const verifierOk = c && b64u(crypto.createHash('sha256').update(p.get('code_verifier') || '').digest()) === c.challenge;
        if (!c || p.get('client_id') !== clientId || p.get('client_secret') !== clientSecret || !verifierOk ||
            p.get('redirect_uri') !== c.redirect || p.get('grant_type') !== 'authorization_code') {
          return json(400, { error: 'invalid_grant' });
        }
        const access = crypto.randomBytes(16).toString('hex');
        tokens.set(access, user);
        const now = Math.floor(Date.now() / 1000);
        const idToken = [b64u(JSON.stringify({ alg: 'RS256', typ: 'JWT' })),
          b64u(JSON.stringify({ iss: issuer, aud: clientId, sub: user.sub, email: user.email, email_verified: true,
                                nonce: c.nonce, iat: now, exp: now + 300 })), b64u('unsigned-test-token')].join('.');
        return json(200, { access_token: access, token_type: 'Bearer', expires_in: 300, refresh_token: 'prov-refresh', id_token: idToken });
      }
      if (url.pathname === '/userinfo') {
        const u = tokens.get((req.headers.authorization || '').replace(/^Bearer /, ''));
        return u ? json(200, u) : json(401, { error: 'invalid_token' });
      }
      json(404, { error: 'not_found' });
    });
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  issuer = `http://127.0.0.1:${server.address().port}`;
  return { issuer, server, setUser: (u) => { user = u; }, close: () => server.close(), signIdToken,
           jwksHits: () => jwksHits };
}

// Follow redirects by hand (fetch with redirect: 'manual') until a URL
// matching stop is reached; returns that URL.
export async function followRedirects(url, stop, max = 10) {
  for (let i = 0; i < max; i++) {
    if (stop(url)) return url;
    const r = await fetch(url, { redirect: 'manual' });
    const loc = r.headers.get('location');
    if (!loc) throw new Error(`no redirect from ${url}: HTTP ${r.status} ${await r.text()}`);
    url = new URL(loc, url).toString();
  }
  throw new Error('too many redirects');
}
