// End-to-end test of SAML 2.0 single sign-on in pg_auth (/auth/v1/sso,
// /sso/saml/metadata, /sso/saml/acs, /admin/sso/providers) with the official
// supabase-js client and a local identity provider (saml_idp.py, run with
// $SAML_PYTHON: a Python with signxml, lxml and cryptography).  Server
// requirements as for e2e.mjs (see run.sh); recreates the pg_auth extension.
//
//   AUTH_BASE    http://127.0.0.1:18891
//   SAML_PYTHON  /path/to/venv/bin/python
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { inflateRawSync } from 'node:zlib';
import { createInterface } from 'node:readline';
import { createClient } from '@supabase/supabase-js';
import { sql } from './helpers.mjs';

const BASE = process.env.AUTH_BASE || 'http://127.0.0.1:18891';
const SITE = 'http://localhost:3000';
const ACS = `${BASE}/auth/v1/sso/saml/acs`;
const SP_ENTITY = `${BASE}/auth/v1/sso/saml/metadata`;

// ---------------------------------------------------------------- server
sql(`SET client_min_messages = warning;
     DROP EXTENSION IF EXISTS pg_auth CASCADE;
     CREATE EXTENSION pg_auth CASCADE;`);
const cfg = {
  site_url: SITE, api_external_url: BASE, uri_allow_list: `${SITE}/**`, saml_enabled: 'true',
  rate_limit_sign_in: '10000', rate_limit_verify: '10000', rate_limit_otp: '10000',
};
const configure = (c) => sql(Object.entries(c).map(([k, v]) =>
  `SELECT auth.configure('${k}', ${v === null ? 'NULL' : `'${v}'`});`).join('\n'));
configure(cfg);
// pg_auth built without libxml2: only the error answers can be checked
const AVAILABLE = sql(`SELECT auth._saml_available()`) === 't';
const samlTest = AVAILABLE ? test : test.skip;
const ANON = sql(`SELECT auth.sign_api_key('anon')`);
const SERVICE = sql(`SELECT auth.sign_api_key('service_role')`);

// ---------------------------------------------------------------- IdP
const idpProc = !AVAILABLE ? null : spawn(process.env.SAML_PYTHON || 'python3', [new URL('./saml_idp.py', import.meta.url).pathname, '0'],
  { stdio: ['ignore', 'pipe', 'inherit'] });
const idpInfo = !AVAILABLE ? {} : await new Promise((resolve, reject) => {
  const rl = createInterface({ input: idpProc.stdout });
  rl.once('line', (l) => resolve(JSON.parse(l)));
  idpProc.once('exit', (c) => reject(new Error(`saml_idp.py exited with ${c}`)));
});
const IDP = `http://127.0.0.1:${idpInfo.port}`;
const IDP_ENTITY = idpInfo.entity_id;
after(() => idpProc?.kill());

const idp = {
  metadata: async (key = 'rsa') => (await fetch(`${IDP}/metadata?key=${key}`)).text(),
  forge: async (opts) => {
    const r = await fetch(`${IDP}/forge`, { method: 'POST', body: JSON.stringify({ acs: ACS, sp_entity_id: SP_ENTITY, ...opts }) });
    const j = await r.json();
    if (r.status !== 200) throw new Error(j.error);
    return j;
  },
  setUser: (u) => fetch(`${IDP}/user`, { method: 'POST', body: JSON.stringify(u) }),
};

function memoryStorage() {
  const m = new Map();
  return { getItem: (k) => m.get(k) ?? null, setItem: (k, v) => m.set(k, v), removeItem: (k) => m.delete(k) };
}
const client = (flowType = 'pkce') => createClient(BASE, ANON, {
  auth: { storage: memoryStorage(), persistSession: true, autoRefreshToken: false, detectSessionInUrl: false, flowType },
});
const adminApi = (method, path, body, key = SERVICE) => fetch(`${BASE}/auth/v1/admin/sso/providers${path}`, {
  method, headers: { apikey: key, authorization: `Bearer ${key}`, 'content-type': 'application/json' },
  body: body ? JSON.stringify(body) : undefined,
});

// Post a SAMLResponse to the ACS like a browser's auto-submitted form.
async function postAcs(samlResponse, relayState) {
  const form = new URLSearchParams({ SAMLResponse: samlResponse });
  if (relayState !== undefined) form.set('RelayState', relayState);
  return fetch(ACS, { method: 'POST', redirect: 'manual', body: form,
    headers: { 'content-type': 'application/x-www-form-urlencoded' } });
}

// Start an SP-initiated sign-in without the client: {requestId, relayState, url}
async function startRequest(body = {}) {
  const r = await fetch(`${BASE}/auth/v1/sso`, {
    method: 'POST', headers: { apikey: ANON, 'content-type': 'application/json' },
    body: JSON.stringify({ domain: 'example.org', redirect_to: `${SITE}/cb`, skip_http_redirect: true,
      code_challenge: 'x'.repeat(43), code_challenge_method: 's256', ...body }),
  });
  const j = await r.json();
  assert.equal(r.status, 200, JSON.stringify(j));
  const u = new URL(j.url);
  const xml = inflateRawSync(Buffer.from(u.searchParams.get('SAMLRequest'), 'base64')).toString();
  return { url: j.url, xml, requestId: xml.match(/ ID="([^"]+)"/)[1], relayState: u.searchParams.get('RelayState') };
}

// A forged response to a fresh request; resolves to the ACS answer.
async function attempt(opts = {}, { relay = true, startBody } = {}) {
  const req = await startRequest(startBody);
  const f = await idp.forge({ in_response_to: req.requestId, ...opts });
  return postAcs(f.SAMLResponse, relay ? req.relayState : undefined);
}
// The error_code a rejected (PKCE) sign-in is redirected back with
async function rejected(resp) {
  if (resp.status === 400) return (await resp.json()).error_code;
  assert.equal(resp.status, 303, `unexpected HTTP ${resp.status}`);
  const loc = new URL(resp.headers.get('location'));
  assert.ok(loc.href.startsWith(`${SITE}/cb`), loc.href);
  assert.equal(loc.searchParams.get('code'), null, `accepted: ${loc.href}`);
  return loc.searchParams.get('error_code') + ': ' + loc.searchParams.get('error_description');
}
async function accepted(resp) {
  const loc = resp.headers.get('location');
  assert.equal(resp.status, 303, `HTTP ${resp.status} ${loc ?? await resp.text()}`);
  const u = new URL(loc);
  assert.ok(u.searchParams.get('code'), `rejected: ${loc}`);
  return u.searchParams.get('code');
}

let providerId;

// ---------------------------------------------------------------- tests
test('without libxml2 the SAML endpoints answer a clear error', { skip: AVAILABLE }, async () => {
  for (const [m, p] of [['POST', '/sso'], ['GET', '/sso/saml/metadata'], ['POST', '/sso/saml/acs']]) {
    const r = await fetch(`${BASE}/auth/v1${p}`, { method: m, headers: { apikey: ANON, 'content-type': 'application/json' },
      body: m === 'POST' ? '{}' : undefined });
    assert.equal(r.status, 501);
    assert.match((await r.json()).msg, /built without libxml2/);
  }
});

samlTest('SAML disabled: /sso answers saml_provider_disabled', async () => {
  configure({ saml_enabled: 'false' });
  const { error } = await client().auth.signInWithSSO({ domain: 'example.org' });
  assert.equal(error?.code, 'saml_provider_disabled');
  configure({ saml_enabled: 'true' });
});

samlTest('SP metadata (no API key needed), ?download=true', async () => {
  let r = await fetch(`${BASE}/auth/v1/sso/saml/metadata`);
  assert.equal(r.status, 200);
  assert.match(r.headers.get('content-type'), /xml/);
  const xml = await r.text();
  assert.ok(xml.includes(`entityID="${SP_ENTITY}"`));
  assert.ok(xml.includes(`Location="${ACS}"`));
  assert.ok(xml.includes('AuthnRequestsSigned="false"'));
  r = await fetch(`${BASE}/auth/v1/sso/saml/metadata?download=true`);
  assert.match(r.headers.get('content-disposition'), /attachment; filename="metadata.xml"/);
});

samlTest('admin API: create, list, get, update, conflicts, validation', async () => {
  // service_role only
  let r = await adminApi('GET', '', null, ANON);
  assert.equal(r.status, 403);

  r = await adminApi('POST', '', {
    type: 'saml', metadata_xml: await idp.metadata('rsa'), domains: ['Example.org', 'example.net'],
    attribute_mapping: { keys: { email: { name: 'mail' }, first_name: { names: ['gn', 'givenName'] },
      groups: { name: 'groups', array: true }, tier: { name: 'tier', default: 'basic' } } },
  });
  let p = await r.json();
  assert.equal(r.status, 201, JSON.stringify(p));
  providerId = p.id;
  assert.equal(p.saml.entity_id, IDP_ENTITY);
  assert.deepEqual(p.domains.map((d) => d.domain), ['example.net', 'example.org']);
  assert.equal(p.saml.attribute_mapping.keys.email.name, 'mail');

  r = await adminApi('GET', '');
  const list = await r.json();
  assert.equal(list.items.length, 1);
  assert.equal(list.items[0].id, providerId);
  r = await adminApi('GET', `/${providerId}`);
  assert.equal((await r.json()).saml.metadata_xml.includes('IDPSSODescriptor'), true);

  // same entity id again
  r = await adminApi('POST', '', { type: 'saml', metadata_xml: await idp.metadata('rsa') });
  assert.equal(r.status, 422);
  assert.equal((await r.json()).error_code, 'saml_idp_already_exists');
  // validation
  r = await adminApi('POST', '', { type: 'oidc', metadata_xml: 'x' });
  assert.equal(r.status, 400);
  r = await adminApi('POST', '', { type: 'saml', metadata_xml: '<x/>', metadata_url: 'https://a.test/m' });
  assert.equal(r.status, 400);
  r = await adminApi('POST', '', { type: 'saml', metadata_url: 'http://idp.example.com/metadata' });
  assert.match((await r.json()).msg, /https/);
  r = await adminApi('POST', '', { type: 'saml', metadata_xml: '<md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata" entityID="x"/>' });
  assert.match((await r.json()).msg, /IDPSSODescriptor/);
  r = await adminApi('POST', '', { type: 'saml', metadata_xml: '<!DOCTYPE x [<!ENTITY e SYSTEM "file:///etc/passwd">]><x>&e;</x>' });
  assert.match((await r.json()).msg, /DTD/);
  r = await adminApi('POST', '', { type: 'saml', metadata_xml: await idp.metadata('rsa'), domains: ['not a domain'] });
  assert.equal(r.status, 400);
  r = await adminApi('POST', '', { type: 'saml', metadata_xml: await idp.metadata('rsa'), name_id_format: 'bogus' });
  assert.equal(r.status, 400);

  // update: domains, mapping, name_id_format; the entity id cannot change
  r = await adminApi('PUT', `/${providerId}`, { domains: ['example.org'], name_id_format: 'urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress' });
  p = await r.json();
  assert.equal(r.status, 200, JSON.stringify(p));
  assert.deepEqual(p.domains.map((d) => d.domain), ['example.org']);
  assert.equal(p.saml.name_id_format, 'urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress');
  r = await adminApi('GET', '/00000000-0000-0000-0000-000000000000');
  assert.equal(r.status, 404);
  assert.equal((await r.json()).error_code, 'sso_provider_not_found');
});

samlTest('admin API: metadata_url (fetched with libcurl), domain conflict, delete', async () => {
  // a second IdP entity: the same IdP's metadata under another entity id is not possible, so
  // fetch it by URL while the first provider is temporarily deleted and re-created
  let r = await adminApi('POST', '', { type: 'saml', metadata_url: `${IDP}/metadata?key=ec`, domains: ['example.org'] });
  assert.equal(r.status, 422);       // entity id exists already (checked after the fetch)
  r = await adminApi('DELETE', `/${providerId}`);
  assert.equal(r.status, 200);
  assert.equal((await r.json()).id, providerId);
  r = await adminApi('GET', `/${providerId}`);
  assert.equal(r.status, 404);

  r = await adminApi('POST', '', { type: 'saml', metadata_url: `${IDP}/metadata?key=rsa,ec`, domains: ['example.org'],
    name_id_format: 'urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress',
    attribute_mapping: { keys: { email: { name: 'mail' }, first_name: { names: ['gn', 'givenName'] },
      groups: { name: 'groups', array: true }, tier: { name: 'tier', default: 'basic' } } } });
  const p = await r.json();
  assert.equal(r.status, 201, JSON.stringify(p));
  assert.equal(p.saml.metadata_url, `${IDP}/metadata?key=rsa,ec`);
  providerId = p.id;
});

samlTest('signInWithSSO (PKCE, by domain) -> IdP -> ACS -> exchangeCodeForSession', async () => {
  const sb = client('pkce');
  const { data, error } = await sb.auth.signInWithSSO({ domain: 'EXAMPLE.org',
    options: { redirectTo: `${SITE}/cb`, skipBrowserRedirect: true } });
  assert.equal(error, null);
  assert.ok(data.url.startsWith(`${IDP}/sso?SAMLRequest=`));
  // the browser follows the redirect; the IdP answers an auto-submitting form
  const page = await (await fetch(data.url)).text();
  const last = await (await fetch(`${IDP}/last`)).json();
  assert.equal(last.acs, ACS);
  assert.equal(last.issuer, SP_ENTITY);
  assert.equal(last.destination, `${IDP}/sso`);
  assert.equal(last.name_id_policy, 'urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress');
  const field = (n) => page.match(new RegExp(`name="${n}" value="([^"]*)"`))[1].replace(/&quot;/g, '"').replace(/&amp;/g, '&');
  const action = page.match(/action="([^"]+)"/)[1];
  assert.equal(action, ACS);
  const resp = await postAcs(field('SAMLResponse'), field('RelayState'));
  const code = await accepted(resp);
  assert.ok(resp.headers.get('location').startsWith(`${SITE}/cb?code=`));

  const ex = await sb.auth.exchangeCodeForSession(code);
  assert.equal(ex.error, null);
  const u = ex.data.user;
  assert.equal(u.email, 'alice@example.org');
  assert.equal(u.is_sso_user, true);
  assert.equal(u.app_metadata.provider, `sso:${providerId}`);
  assert.deepEqual(u.app_metadata.providers, [`sso:${providerId}`]);
  assert.equal(u.identities[0].provider, `sso:${providerId}`);
  assert.equal(u.user_metadata.first_name, 'Alice');
  assert.deepEqual(u.user_metadata.groups, ['staff', 'admins']);
  assert.equal(u.user_metadata.tier, 'basic');          // default
  assert.equal(u.user_metadata.custom_claims.email, 'alice@example.org');
  assert.equal(u.user_metadata.iss, IDP_ENTITY);
  const claims = JSON.parse(Buffer.from(ex.data.session.access_token.split('.')[1], 'base64url'));
  assert.equal(claims.amr[0].method, 'sso/saml');
  assert.equal((await sb.auth.getUser()).data.user.id, u.id);

  // the code is single use, the relay state too
  assert.ok((await client('pkce').auth.exchangeCodeForSession(code)).error);
  assert.match(await rejected(await postAcs(field('SAMLResponse'), field('RelayState'))), /saml_relay_state_not_found|replayed/);
});

samlTest('signInWithSSO (implicit, by providerId); same NameID -> same user', async () => {
  const sb = client('implicit');
  const { data, error } = await sb.auth.signInWithSSO({ providerId, options: { redirectTo: `${SITE}/home`, skipBrowserRedirect: true } });
  assert.equal(error, null);
  const page = await (await fetch(data.url)).text();
  const field = (n) => page.match(new RegExp(`name="${n}" value="([^"]*)"`))[1];
  const resp = await postAcs(field('SAMLResponse'), field('RelayState'));
  assert.equal(resp.status, 303);
  const loc = new URL(resp.headers.get('location'));
  assert.equal(loc.origin + loc.pathname, `${SITE}/home`);
  const frag = new URLSearchParams(loc.hash.slice(1));
  assert.ok(frag.get('access_token'));
  const { data: s } = await sb.auth.setSession({ access_token: frag.get('access_token'), refresh_token: frag.get('refresh_token') });
  assert.equal(s.user.email, 'alice@example.org');
  assert.equal(sql(`SELECT count(*) FROM auth.users WHERE is_sso_user`), '1');
  // refresh works
  const rr = await sb.auth.refreshSession();
  assert.equal(rr.error, null);
});

samlTest('redirect_to outside the allow list falls back to the site URL', async () => {
  const req = await startRequest({ redirect_to: 'https://evil.test/steal', code_challenge: undefined, code_challenge_method: undefined });
  const f = await idp.forge({ in_response_to: req.requestId });
  const resp = await postAcs(f.SAMLResponse, req.relayState);
  assert.equal(resp.status, 303);
  assert.ok(resp.headers.get('location').startsWith(`${SITE}#`), resp.headers.get('location'));
  assert.ok(new URLSearchParams(resp.headers.get('location').split('#')[1]).get('access_token'));
});

samlTest('SSO users sign in only through their IdP', async () => {
  const id = sql(`SELECT id FROM auth.users WHERE is_sso_user`);
  let r = await fetch(`${BASE}/auth/v1/admin/users/${id}`, { method: 'PUT',
    headers: { apikey: SERVICE, authorization: `Bearer ${SERVICE}`, 'content-type': 'application/json' },
    body: JSON.stringify({ password: 'sso-user-password-1' }) });
  assert.equal(r.status, 200);
  const { error } = await client().auth.signInWithPassword({ email: 'alice@example.org', password: 'sso-user-password-1' });
  assert.equal(error?.code, 'user_sso_managed');
});

samlTest('unknown domain / provider', async () => {
  let { error } = await client().auth.signInWithSSO({ domain: 'nowhere.test' });
  assert.equal(error?.code, 'sso_provider_not_found');
  ({ error } = await client().auth.signInWithSSO({ providerId: '00000000-0000-0000-0000-000000000000' }));
  assert.equal(error?.code, 'sso_provider_not_found');
});

samlTest('accepted variants: signed Response only, both signed, ECDSA, InclusiveNamespaces', async () => {
  await accepted(await attempt({ sign: 'response' }));
  await accepted(await attempt({ sign: 'both' }));
  await accepted(await attempt({ key: 'ec' }));
  await accepted(await attempt({ signer: 'manual' }));             // hand-made signature, PrefixList "xs"
});

samlTest('comment injection in NameID: the whole value is used', async () => {
  await idp.setUser({ name_id: 'bob@example.org.evil.test', name_id_format: 'urn:oasis:names:tc:SAML:2.0:nameid-format:persistent',
    attributes: {} });
  const sb = client();
  const req = await startRequest();
  const f = await idp.forge({ in_response_to: req.requestId, mutate: ['comment_nameid'] });
  assert.match(f.xml, /bob@example\.org<!-- injected -->\.evil\.test/);
  const code = await accepted(await postAcs(f.SAMLResponse, req.relayState));
  assert.ok(code);
  const sub = sql(`SELECT provider_id FROM auth.identities WHERE provider_id LIKE 'bob@%'`);
  assert.equal(sub, 'bob@example.org.evil.test');
  assert.equal(sql(`SELECT count(*) FROM auth.identities WHERE provider_id = 'bob@example.org'`), '0');
  await idp.setUser({ name_id: 'alice@example.org', name_id_format: 'urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress',
    attributes: { mail: ['alice@example.org'], givenName: ['Alice'], groups: ['staff', 'admins'] } });
  void sb;
});

// ---------------------------------------------------------------- negative tests
const negatives = [
  ['unsigned response', { sign: 'none' }, /neither the SAML Response nor its Assertion is signed/],
  ['signature stripped', { mutate: ['strip_signature'] }, /neither .* signed/],
  ['DOCTYPE / billion laughs', { mutate_text: ['doctype_entities'] }, /DTD/],
  ['XXE external entity', { mutate_text: ['doctype_xxe'] }, /DTD/],
  ['XXE in a UTF-16 document', { mutate_text: ['doctype_hidden_utf16'], encoding: 'utf-16' }, /not UTF-8 XML|DTD/],
  ['XSW: extra unsigned assertion', { mutate: ['xsw_prepend_assertion'] }, /exactly one Assertion|more than one Assertion/],
  ['XSW: signed assertion in Extensions, evil one with same ID', { mutate: ['xsw_extensions'] }, /exactly one Assertion|more than once/],
  ['XSW: signed assertion inside ds:Object', { mutate: ['xsw_in_signature_object'] }, /exactly one Assertion|unexpected element Object/],
  ['XSW: evil assertion with the original signature', { mutate: ['xsw_wrong_reference'] }, /does not reference it/],
  ['duplicate ID attribute', { mutate: ['duplicate_id'] }, /more than once/],
  ['signed by another key (KeyInfo not trusted)', { key: 'evil' }, /not valid for the identity provider/],
  ['1024-bit RSA key', { key: 'weak' }, /not valid for the identity provider/],
  ['NameID changed after signing', { mutate: ['tamper_nameid'] }, /digest .* does not match/],
  ['extra (XSLT) transform', { mutate: ['add_xslt_transform'] }, /unsupported signature transform/],
  ['external Reference URI', { mutate: ['external_reference'] }, /does not reference it/],
  ['encrypted assertion', { mutate: ['encrypted'] }, /encrypted assertions are not supported/],
  ['SHA-1 (disabled by default)', { digest: 'sha1', sig_alg: 'rsa-sha1' }, /SHA-1 is disabled/],
  ['status Responder', { status: 'urn:oasis:names:tc:SAML:2.0:status:Responder' }, /saml_authentication_failed/],
  ['wrong issuer', { issuer: 'https://other-idp.test/' }, /issuer does not match/],
  ['wrong audience', { audience: 'https://other-sp.test/' }, /Audience/],
  ['wrong Destination', { destination: 'https://other-sp.test/acs' }, /Destination/],
  ['wrong Recipient', { recipient: 'https://other-sp.test/acs' }, /SubjectConfirmation/],
  ['not a bearer confirmation', { sc_method: 'urn:oasis:names:tc:SAML:2.0:cm:holder-of-key' }, /SubjectConfirmation/],
  ['SubjectConfirmation expired', { sc_not_on_or_after: -300 }, /SubjectConfirmation/],
  ['Conditions NotBefore in the future', { not_before: 600 }, /saml_assertion_expired/],
  ['Conditions NotOnOrAfter in the past', { not_on_or_after: -600 }, /saml_assertion_expired/],
  ['InResponseTo of another request', { in_response_to: '_not-the-request' }, /InResponseTo|SubjectConfirmation/],
  ['SubjectConfirmation InResponseTo of another request', { sc_in_response_to: '_other' }, /SubjectConfirmation/],
];
for (const [name, opts, expect] of negatives) {
  samlTest(`rejected: ${name}`, async () => {
    assert.match(await rejected(await attempt(opts)), expect);
  });
}

samlTest('rejected: unknown InResponseTo without RelayState; unsolicited by default', async () => {
  const f = await idp.forge({ in_response_to: '_never-requested' });
  let r = await postAcs(f.SAMLResponse);
  assert.equal(r.status, 400);
  assert.equal((await r.json()).error_code, 'saml_relay_state_not_found');
  const g = await idp.forge({ in_response_to: null });
  r = await postAcs(g.SAMLResponse, `${SITE}/x`);
  assert.equal(r.status, 400);
  assert.match((await r.json()).msg, /saml_allow_idp_initiated/);
});

samlTest('InResponseTo without RelayState finds its request', async () => {
  await accepted(await attempt({}, { relay: false }));
});

samlTest('expired relay state', async () => {
  const req = await startRequest();
  sql(`UPDATE auth.saml_relay_states SET created_at = now() - interval '1 hour' WHERE id = '${req.relayState}'`);
  const f = await idp.forge({ in_response_to: req.requestId });
  assert.match(await rejected(await postAcs(f.SAMLResponse, req.relayState)), /saml_relay_state_expired/);
});

samlTest('size limit on SAMLResponse', async () => {
  const req = await startRequest();
  let r = await postAcs('A'.repeat(300000), req.relayState);
  assert.equal(r.status, 400);
  assert.match((await r.json()).msg, /saml_max_response_size/);
  r = await postAcs('%%%not base64%%%', req.relayState);
  assert.match(await rejected(r), /base64/);
});

samlTest('SHA-1 accepted with saml_allow_sha1', async (t) => {
  configure({ saml_allow_sha1: 'true' });
  try {
    const resp = await attempt({ digest: 'sha1', sig_alg: 'rsa-sha1' });
    const loc = decodeURIComponent(resp.headers.get('location') ?? '');
    if (/error_code=/.test(loc)) {
      // e.g. RHEL's crypto policy makes OpenSSL refuse SHA-1 signatures whatever we allow
      assert.doesNotMatch(loc, /SHA-1 is disabled/);
      assert.match(loc, /not valid for the identity provider/);
      t.diagnostic('the system OpenSSL refuses SHA-1 signatures; only the saml_allow_sha1 setting was checked');
    } else {
      await accepted(resp);
    }
  } finally {
    configure({ saml_allow_sha1: null });
  }
});

samlTest('IdP-initiated (saml_allow_idp_initiated): accepted once, assertion replay rejected', async () => {
  configure({ saml_allow_idp_initiated: 'true' });
  try {
    const f = await idp.forge({ in_response_to: null });
    let r = await postAcs(f.SAMLResponse, `${SITE}/landing`);
    assert.equal(r.status, 303);
    assert.ok(r.headers.get('location').startsWith(`${SITE}/landing#`), r.headers.get('location'));
    assert.match(r.headers.get('location'), /[#&]access_token=/);
    r = await postAcs(f.SAMLResponse, `${SITE}/landing`);
    assert.equal(r.status, 303);
    assert.match(r.headers.get('location'), /error_code=saml_assertion_replayed/);
    // RelayState outside the allow list: the site URL
    const g = await idp.forge({ in_response_to: null });
    r = await postAcs(g.SAMLResponse, 'https://evil.test/');
    assert.ok(r.headers.get('location').startsWith(`${SITE}#`));
    assert.match(r.headers.get('location'), /[#&]access_token=/);
    // an unsolicited response must not carry InResponseTo in its confirmation
    const h = await idp.forge({ in_response_to: null, sc_in_response_to: '_x' });
    r = await postAcs(h.SAMLResponse);
    assert.match(r.headers.get('location'), /SubjectConfirmation/);
  } finally {
    configure({ saml_allow_idp_initiated: null });
  }
});

samlTest('disabled provider', async () => {
  let r = await adminApi('PUT', `/${providerId}`, { disabled: true });
  assert.equal((await r.json()).disabled, true);
  const { error } = await client().auth.signInWithSSO({ domain: 'example.org' });
  assert.equal(error?.code, 'sso_provider_not_found');
  r = await adminApi('PUT', `/${providerId}`, { disabled: false });
  assert.equal(r.status, 200);
});

samlTest('signed AuthnRequests with saml_private_key / saml_certificate', async () => {
  const k = await (await fetch(`${IDP}/spkey`)).json();
  configure({ saml_private_key: k.key, saml_certificate: k.cert });
  try {
    const md = await (await fetch(`${BASE}/auth/v1/sso/saml/metadata`)).text();
    assert.ok(md.includes('AuthnRequestsSigned="true"'));
    assert.ok(md.includes('<ds:X509Certificate>' + k.cert.replace(/-----[A-Z ]+-----|\s/g, '')));
    assert.equal(sql(`SELECT value FROM auth.settings() WHERE key = 'saml_private_key'`), '********');
    const req = await startRequest();
    assert.match(req.url, /&SigAlg=http%3A%2F%2Fwww\.w3\.org%2F2001%2F04%2Fxmldsig-more%23rsa-sha256&Signature=/);
    const v = await (await fetch(`${IDP}/verify_redirect`, { method: 'POST', body: JSON.stringify({ url: req.url, cert: k.cert }) })).json();
    assert.equal(v.valid, true);
  } finally {
    configure({ saml_private_key: null, saml_certificate: null });
  }
});

samlTest('settings report saml_enabled', async () => {
  const r = await fetch(`${BASE}/auth/v1/settings`, { headers: { apikey: ANON } });
  assert.equal((await r.json()).saml_enabled, true);
});
