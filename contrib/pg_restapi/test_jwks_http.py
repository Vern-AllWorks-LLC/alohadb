#!/usr/bin/env python3
"""End-to-end test of RS256 / ES256 tokens (pg_restapi.jwt_jwks).

    test_jwks_http.py <http-port>

Needs a running server with pg_restapi (1.3) preloaded and:
  shared_preload_libraries = 'pg_restapi'
  pg_restapi.port = <http-port>
  pg_restapi.listen_address = '127.0.0.1'
  pg_restapi.jwt_secret = '<32+ characters>'
PGHOST/PGPORT/PGUSER must reach it as a superuser; DB defaults to postgres
(= pg_restapi.database), and PGDATA must be the server's data directory
(a JSON Web Key Set file is written there).  Uses the openssl command and
psql; a JWKS URL is served on a free loopback port.  The settings changed
here are reset at the end.  RESTAPI_URL (https://...) and SSL_CERT_FILE
test over TLS.
"""
import base64
import http.server
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

PORT = int(sys.argv[1])
DB = os.environ.get('DB', 'postgres')
BASE = os.environ.get('RESTAPI_URL', f'http://127.0.0.1:{PORT}')
PGDATA = os.environ['PGDATA']
ISS = 'https://issuer.test'
tmp = tempfile.mkdtemp()
failed = False


def check(name, cond, detail=''):
    global failed
    print(('ok   - ' if cond else 'FAIL - ') + name + ('' if cond or not detail else f': {detail}'))
    failed |= not cond


def q(sql):
    r = subprocess.run(['psql', '-X', '-At', '-q', '-d', DB, '-c', sql], capture_output=True, text=True,
                       env={**os.environ, 'PGOPTIONS': '-c client_min_messages=warning'})
    return (r.stdout + r.stderr).strip()


def conf(name, value):
    q(f"ALTER SYSTEM RESET {name}" if value is None else f"ALTER SYSTEM SET {name} = '{value}'")
    q('SELECT pg_reload_conf()')
    time.sleep(1.2)


def b64u(b):
    return base64.urlsafe_b64encode(b).rstrip(b'=').decode()


def openssl(*args, data=None):
    return subprocess.run(['openssl', *args], input=data, capture_output=True, check=True).stdout


def keygen(name, kind, bits=2048):
    path = os.path.join(tmp, name + '.pem')
    if kind == 'RSA':
        openssl('genpkey', '-algorithm', 'RSA', '-pkeyopt', f'rsa_keygen_bits:{bits}', '-out', path)
    else:
        openssl('genpkey', '-algorithm', 'EC', '-pkeyopt', 'ec_paramgen_curve:P-256', '-out', path)
    return path


def jwk(path, kid, **extra):
    der = openssl('pkey', '-in', path, '-pubout', '-outform', 'DER')
    if b'\x2a\x86\x48\xce\x3d\x02\x01' in der:		# id-ecPublicKey
        pt = der[-64:]
        k = {'kty': 'EC', 'crv': 'P-256', 'x': b64u(pt[:32]), 'y': b64u(pt[32:])}
    else:
        mod = openssl('rsa', '-in', path, '-noout', '-modulus').decode().strip().split('=')[1]
        k = {'kty': 'RSA', 'n': b64u(bytes.fromhex(mod)), 'e': 'AQAB'}
    if kid:
        k['kid'] = kid
    k.update(extra)
    return k


def der_to_raw(sig):
    # SEQUENCE { INTEGER r, INTEGER s } -> r || s (32 bytes each)
    assert sig[0] == 0x30
    i = 2 if sig[1] < 0x80 else 3
    out = b''
    for _ in range(2):
        assert sig[i] == 0x02
        n = sig[i + 1]
        v = sig[i + 2:i + 2 + n].lstrip(b'\x00')
        out += v.rjust(32, b'\x00')
        i += 2 + n
    return out


def token(path, alg, claims, kid=None, header=None):
    h = {'alg': alg, 'typ': 'JWT'}
    if kid:
        h['kid'] = kid
    if header:
        h.update(header)
    signing = (b64u(json.dumps(h).encode()) + '.' + b64u(json.dumps(claims).encode())).encode()
    if alg == 'none':
        sig = b''
    else:
        sig = openssl('dgst', '-sha256', '-sign', path, data=signing)
        if alg == 'ES256':
            sig = der_to_raw(sig)
    return signing.decode() + '.' + b64u(sig)


def claims(**kw):
    c = {'iss': ISS, 'sub': 'user-1', 'role': 'authenticated', 'exp': int(time.time()) + 300}
    c.update(kw)
    return {k: v for k, v in c.items() if v is not None}


def call(tok):
    """POST /rest/v1/rpc/jw_whoami with a bearer token: (status, body)"""
    req = urllib.request.Request(f'{BASE}/rest/v1/rpc/jw_whoami', data=b'{}', method='POST',
                                 headers={'Content-Type': 'application/json', 'Authorization': f'Bearer {tok}'})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b'null')


def expect_ok(name, tok, sub='user-1'):
    st, b = call(tok)
    check(name, st == 200 and isinstance(b, dict) and b.get('sub') == sub, f'{st} {b}')


def expect_401(name, tok, msg):
    st, b = call(tok)
    m = b.get('message', '') if isinstance(b, dict) else ''
    check(name, st == 401 and msg in m, f'{st} {b}')


# ---- keys and key sets
rsa1, rsa2, ec1, small = keygen('rsa1', 'RSA'), keygen('rsa2', 'RSA'), keygen('ec1', 'EC'), keygen('small', 'RSA', 1024)
url_keys = {'keys': [jwk(ec1, 'ec1')]}
hits = []


class Jwks(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        hits.append(time.time())
        body = json.dumps(url_keys).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


srv = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Jwks)
threading.Thread(target=srv.serve_forever, daemon=True).start()
JWKS_URL = f'http://127.0.0.1:{srv.server_address[1]}/jwks.json'
jwks_file = os.path.join(PGDATA, 'jwt_test_jwks.json')


def write_file_keys(keys):
    with open(jwks_file + '.tmp', 'w') as f:
        json.dump({'keys': keys}, f)
    os.replace(jwks_file + '.tmp', jwks_file)
    time.sleep(1.1)				# a new mtime


write_file_keys([jwk(rsa1, 'rsa1'), jwk(rsa2, 'enc-only', use='enc'), {'kty': 'oct', 'k': 'AAAA', 'kid': 'h'}])

# ---- setup
q("CREATE EXTENSION IF NOT EXISTS pg_restapi; ALTER EXTENSION pg_restapi UPDATE")
q("""DO $$BEGIN CREATE ROLE authenticated; EXCEPTION WHEN duplicate_object THEN NULL; END$$;
     CREATE OR REPLACE FUNCTION public.jw_whoami() RETURNS jsonb LANGUAGE sql AS
       $f$ SELECT jsonb_build_object('sub', current_setting('request.jwt.claim.sub', true),
                                    'role', current_user::text) $f$;
     GRANT EXECUTE ON FUNCTION public.jw_whoami() TO authenticated""")
conf('pg_restapi.jwt_issuers', ISS)
conf('pg_restapi.jwt_jwks', f'jwt_test_jwks.json, {JWKS_URL}')

try:
    # ---- accepted tokens
    expect_ok('RS256 token, key from a file (relative path)', token(rsa1, 'RS256', claims(), 'rsa1'))
    st, b = call(token(rsa1, 'RS256', claims(), 'rsa1'))
    check('... runs as the role of its claim', b.get('role') == 'authenticated', str(b))
    expect_ok('RS256 token without kid', token(rsa1, 'RS256', claims()))
    n0 = len(hits)
    expect_ok('ES256 token, key from a URL', token(ec1, 'ES256', claims(sub='user-ec'), 'ec1'), 'user-ec')
    check('the URL was fetched', len(hits) >= 1, str(hits))
    expect_ok('ES256 token again', token(ec1, 'ES256', claims(sub='user-ec'), 'ec1'), 'user-ec')
    # each HTTP worker (pg_restapi.workers) caches its own copy
    nworkers = max(1, int(q("SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'pg_restapi'") or 1))
    check('... from the cached key set', max(n0, 1) <= len(hits) <= max(n0, 1) + nworkers - 1,
          f'{len(hits)} fetches, {nworkers} worker(s)')
    hs = q("SELECT pg_restapi_jwt_sign('{\"role\": \"authenticated\", \"sub\": \"hs-user\"}')")
    expect_ok('HS256 tokens still work alongside', hs, 'hs-user')

    # ---- refused tokens
    good = token(rsa1, 'RS256', claims(), 'rsa1')
    h, p, s = good.split('.')
    tampered = h + '.' + b64u(json.dumps(claims(sub='admin')).encode()) + '.' + s
    expect_401('changed payload', tampered, 'invalid JWT signature')
    expect_401('signature of another key with the same kid', token(rsa2, 'RS256', claims(), 'rsa1'),
               'invalid JWT signature')
    expect_401('alg none', token(None, 'none', claims()), 'unsupported JWT algorithm')
    expect_401('RS512 (not supported)', h.replace(h, b64u(b'{"alg":"RS512"}')) + '.' + p + '.' + s,
               'unsupported JWT algorithm')
    expect_401('crit header', token(rsa1, 'RS256', claims(), 'rsa1', {'crit': ['exp']}), 'crit')
    # algorithm confusion: HS256 "signed" with the RSA public key as the secret
    pub_pem = openssl('pkey', '-in', rsa1, '-pubout')
    import hashlib
    import hmac
    hh = b64u(json.dumps({'alg': 'HS256', 'kid': 'rsa1'}).encode()) + '.' + b64u(json.dumps(claims()).encode())
    confused = hh + '.' + b64u(hmac.new(pub_pem, hh.encode(), hashlib.sha256).digest())
    expect_401('HS256 with the public key as secret (algorithm confusion)', confused, 'invalid JWT signature')
    expect_401('ES256 header with an RSA key id', token(ec1, 'ES256', claims(), 'rsa1'), 'no JWT signing key')
    expect_401('RS256 with a P-256 key id', token(rsa1, 'RS256', claims(), 'ec1'), 'no JWT signing key')
    expect_401('a key marked "use": "enc" is not used', token(rsa2, 'RS256', claims(), 'enc-only'),
               'no JWT signing key')
    expect_401('expired', token(rsa1, 'RS256', claims(exp=int(time.time()) - 3600), 'rsa1'), 'JWT expired')
    expect_401('not yet valid', token(rsa1, 'RS256', claims(nbf=int(time.time()) + 3600), 'rsa1'),
               'not yet valid')
    expect_401('another issuer', token(rsa1, 'RS256', claims(iss='https://evil.test'), 'rsa1'), 'issuer not accepted')
    expect_401('no issuer', token(rsa1, 'RS256', claims(iss=None), 'rsa1'), 'issuer not accepted')
    expect_401('no role claim', token(rsa1, 'RS256', claims(role=None), 'rsa1'), 'no role claim')
    expect_401('role not in jwt_roles', token(rsa1, 'RS256', claims(role='postgres'), 'rsa1'), 'not allowed')

    # ---- key rotation
    url_keys['keys'].append(jwk(rsa2, 'rsa2'))
    expect_401('a new key is not fetched again within 30 s', token(rsa2, 'RS256', claims(), 'rsa2'),
               'no JWT signing key')
    time.sleep(31)
    n1 = len(hits)
    expect_ok('after 30 s an unknown kid fetches the key set again', token(rsa2, 'RS256', claims(), 'rsa2'))
    check('... once', len(hits) == n1 + 1, f'{len(hits) - n1} fetches')
    write_file_keys([jwk(ec1, 'file-ec')])
    expect_ok('a changed key set file is read again', token(ec1, 'ES256', claims(), 'file-ec'))
    expect_401('... and its old keys are gone', token(rsa1, 'RS256', claims(), 'rsa1'), 'no JWT signing key')
    # every HTTP worker has its own copy: let each of them read the new file
    # (each call is a new connection, spread over the workers)
    for _ in range(6 * nworkers if nworkers > 1 else 0):
        call(token(ec1, 'ES256', claims(), 'file-ec'))
    with open(jwks_file, 'w') as f:
        f.write('{"keys": [')
    time.sleep(1.1)
    expect_ok('a broken key set file keeps the keys loaded before', token(ec1, 'ES256', claims(), 'file-ec'))
    write_file_keys([jwk(small, 'small')])
    expect_ok('an RSA key under 2048 bits is refused (old keys kept)', token(ec1, 'ES256', claims(), 'file-ec'))
    write_file_keys([jwk(small, 'small'), {'kty': 'RSA', 'kid': 'junk', 'n': '!!', 'e': 'AQAB'}, jwk(ec1, 'file-ec2')])
    expect_ok('unusable keys are skipped, the others load', token(ec1, 'ES256', claims(), 'file-ec2'))
    expect_401('... and the skipped key is not used', token(small, 'RS256', claims(), 'small'), 'no JWT signing key')
    os.unlink(jwks_file)
    expect_401('a removed key set file takes its keys with it', token(ec1, 'ES256', claims(), 'file-ec2'),
               'no JWT signing key')
    write_file_keys([jwk(ec1, 'file-ec')])
    expect_ok('... until it is back', token(ec1, 'ES256', claims(), 'file-ec'))
    url_keys['keys'] = []
    time.sleep(1)

    # ---- settings
    conf('pg_restapi.jwt_issuers', '*')
    expect_ok('jwt_issuers = * accepts any issuer', token(ec1, 'ES256', claims(iss='https://other.test'), 'file-ec'))
    conf('pg_restapi.jwt_issuers', None)
    expect_401('RS256/ES256 need jwt_issuers', token(ec1, 'ES256', claims(), 'file-ec'), 'jwt_issuers')
    conf('pg_restapi.jwt_issuers', ISS)
    conf('pg_restapi.jwt_aud', 'my-api')
    expect_401('jwt_aud applies to RS256/ES256 too', token(ec1, 'ES256', claims(), 'file-ec'), 'audience')
    expect_ok('... and accepts the right audience', token(ec1, 'ES256', claims(aud=['x', 'my-api']), 'file-ec'))
    conf('pg_restapi.jwt_aud', None)
    conf('pg_restapi.jwt_jwks', None)
    expect_401('without jwt_jwks RS256/ES256 tokens are refused', token(ec1, 'ES256', claims(), 'file-ec'),
               'not accepted')
    url_keys['keys'] = [jwk(rsa2, 'rsa2')]
    n2 = len(hits)
    conf('pg_restapi.jwt_jwks', JWKS_URL.replace('http://127.0.0.1', 'http://localhost:1@127.0.0.1'))
    expect_401('a JWKS URL with user info is refused', token(rsa2, 'RS256', claims(), 'rsa2'), 'no JWT signing key')
    check('... and not fetched', len(hits) == n2, f'{len(hits) - n2} fetches')
    conf('pg_restapi.jwt_jwks', 'http://127.0.0.1:1/down')
    expect_401('a source that is down', token(rsa2, 'RS256', claims(), 'rsa2'), 'no JWT signing key')
    t0 = time.time()
    for _ in range(5):
        call(token(rsa2, 'RS256', claims(), f'kid-{_}'))
    check('... is not fetched again for every unknown kid', time.time() - t0 < 3, f'{time.time() - t0:.1f} s')

    # ---- SQL functions
    write_file_keys([jwk(rsa1, 'rsa1')])
    conf('pg_restapi.jwt_jwks', 'jwt_test_jwks.json')
    tok = token(rsa1, 'RS256', claims(), 'rsa1')
    check('pg_restapi_jwt_verify() accepts RS256 tokens', q(f"SELECT pg_restapi_jwt_verify('{tok}') ->> 'sub'") == 'user-1')
    keys = json.dumps({'keys': [jwk(rsa1, 'rsa1'), jwk(ec1, 'ec1')]})
    tok_ec = token(ec1, 'ES256', claims(role=None, iss='https://anyone.test'), 'ec1')
    check('pg_restapi_jwt_verify_jwks() returns the claims',
          q(f"SELECT pg_restapi_jwt_verify_jwks('{tok_ec}', '{keys}') ->> 'iss'") == 'https://anyone.test')
    check('pg_restapi_jwt_verify_jwks() refuses a bad signature',
          'invalid JWT signature' in q(f"SELECT pg_restapi_jwt_verify_jwks('{tampered}', '{keys}')"))
    check('pg_restapi_jwt_verify_jwks() refuses HS256',
          'RS256 or ES256 required' in q(f"SELECT pg_restapi_jwt_verify_jwks('{hs}', '{keys}')"))
    check('pg_restapi_jwt_verify_jwks() refuses an expired token',
          'expired' in q("SELECT pg_restapi_jwt_verify_jwks('%s', '%s')"
                         % (token(rsa1, 'RS256', claims(exp=1), 'rsa1'), keys)))
    check('pg_restapi_jwt_verify_jwks() reports an invalid key set',
          'not valid JSON' in q(f"SELECT pg_restapi_jwt_verify_jwks('{tok}', '{{}}'::text::jsonb || '[1]')")
          or 'must be a JSON object' in q(f"SELECT pg_restapi_jwt_verify_jwks('{tok}', '[1]')"))
    check('pg_restapi_jwt_verify_jwks() with no usable key',
          'no RS256 or ES256' in q(f"SELECT pg_restapi_jwt_verify_jwks('{tok}', '{{\"keys\": []}}')"))
finally:
    conf('pg_restapi.jwt_jwks', None)
    conf('pg_restapi.jwt_issuers', None)
    conf('pg_restapi.jwt_aud', None)
    q('DROP FUNCTION IF EXISTS public.jw_whoami()')
    for f in (jwks_file, jwks_file + '.tmp'):
        if os.path.exists(f):
            os.unlink(f)
    srv.shutdown()

print('JWKS tests: ' + ('FAILED' if failed else 'all passed'))
sys.exit(1 if failed else 0)
