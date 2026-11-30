#!/usr/bin/env python3
"""A local SAML 2.0 identity provider for the pg_auth SAML tests.

Needs signxml, lxml and cryptography (see run.sh).  Listens on 127.0.0.1
(port from argv[1], 0 = any free port) and prints one JSON line with the
port once ready.  Everything is in memory; nothing leaves the machine.

  GET  /metadata?key=rsa|ec|weak    IdP metadata (entity id http://127.0.0.1:<port>/idp)
  GET  /sso?SAMLRequest=&RelayState=[&SigAlg=&Signature=]
                                    HTTP-Redirect binding: decodes the AuthnRequest and
                                    answers an auto-submit HTML form posting a signed
                                    SAMLResponse to the request's ACS URL
  GET  /last                        the last AuthnRequest seen (JSON)
  POST /user                        set the signed-in user {name_id, name_id_format, attributes}
  POST /forge                       build a SAMLResponse with options (see forge()), for
                                    negative tests: {"SAMLResponse": base64, "xml": ...}
  GET  /spkey                       a fresh RSA key + self-signed certificate (PEM) for the SP
  POST /verify_redirect             {"url", "cert"}: check an HTTP-Redirect binding signature
"""
import base64
import copy
import datetime
import json
import sys
import urllib.parse
import uuid
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, padding, rsa
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature
from cryptography.x509.oid import NameOID
from lxml import etree
from signxml import XMLSigner, methods

NS = {
    'samlp': 'urn:oasis:names:tc:SAML:2.0:protocol',
    'saml': 'urn:oasis:names:tc:SAML:2.0:assertion',
    'ds': 'http://www.w3.org/2000/09/xmldsig#',
    'md': 'urn:oasis:names:tc:SAML:2.0:metadata',
    'xs': 'http://www.w3.org/2001/XMLSchema',
    'xsi': 'http://www.w3.org/2001/XMLSchema-instance',
}
EXC_C14N = 'http://www.w3.org/2001/10/xml-exc-c14n#'


def make_cert(key, cn):
    now = datetime.datetime.now(datetime.timezone.utc)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])
    return (x509.CertificateBuilder().subject_name(name).issuer_name(name)
            .public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(days=1))
            .not_valid_after(now + datetime.timedelta(days=365))
            .sign(key, hashes.SHA256()))


def pem(obj):
    if isinstance(obj, x509.Certificate):
        return obj.public_bytes(serialization.Encoding.PEM).decode()
    return obj.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                             serialization.NoEncryption()).decode()


def der_b64(cert):
    return base64.b64encode(cert.public_bytes(serialization.Encoding.DER)).decode()


KEYS = {}
for _name, _key in [('rsa', rsa.generate_private_key(public_exponent=65537, key_size=2048)),
                    ('evil', rsa.generate_private_key(public_exponent=65537, key_size=2048)),
                    ('weak', rsa.generate_private_key(public_exponent=65537, key_size=1024)),
                    ('ec', ec.generate_private_key(ec.SECP256R1()))]:
    KEYS[_name] = (_key, make_cert(_key, 'pg_auth test IdP ' + _name))

STATE = {'port': 0, 'last': None,
         'user': {'name_id': 'alice@example.org',
                  'name_id_format': 'urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress',
                  'attributes': {'mail': ['alice@example.org'], 'givenName': ['Alice'],
                                 'groups': ['staff', 'admins']}}}


def entity_id():
    return f'http://127.0.0.1:{STATE["port"]}/idp'


def iso(dt):
    return dt.strftime('%Y-%m-%dT%H:%M:%SZ')


def metadata(keyname):
    certs = [KEYS[k][1] for k in keyname.split(',')]
    kd = ''.join(f'<md:KeyDescriptor use="signing"><ds:KeyInfo><ds:X509Data><ds:X509Certificate>'
                 f'{der_b64(c)}</ds:X509Certificate></ds:X509Data></ds:KeyInfo></md:KeyDescriptor>' for c in certs)
    base = f'http://127.0.0.1:{STATE["port"]}'
    return (f'<?xml version="1.0"?>\n<md:EntityDescriptor xmlns:md="{NS["md"]}" xmlns:ds="{NS["ds"]}" '
            f'entityID="{entity_id()}"><md:IDPSSODescriptor protocolSupportEnumeration="{NS["samlp"]}">{kd}'
            '<md:NameIDFormat>urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress</md:NameIDFormat>'
            f'<md:SingleSignOnService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect" Location="{base}/sso"/>'
            f'<md:SingleSignOnService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST" Location="{base}/sso"/>'
            '</md:IDPSSODescriptor></md:EntityDescriptor>')


def sign_signxml(elem, keyname, ref_id):
    key, cert = KEYS[keyname]
    alg = 'ecdsa-sha256' if keyname == 'ec' else 'rsa-sha256'
    signer = XMLSigner(method=methods.enveloped, signature_algorithm=alg, digest_algorithm='sha256',
                       c14n_algorithm=EXC_C14N)
    signer.namespaces = {'ds': NS['ds']}
    signed = signer.sign(elem, key=pem(key), cert=pem(cert), reference_uri=ref_id)
    # SAML wants the Signature right after the Issuer
    sig = signed.find('ds:Signature', NS)
    issuer = signed.find('saml:Issuer', NS)
    if sig is not None and issuer is not None:
        signed.remove(sig)
        issuer.addnext(sig)
    return signed


def sign_manual(elem, keyname, ref_id, digest='sha256', sig_alg='rsa-sha256', transforms=None, prefixes='xs'):
    """Enveloped XML-DSig by hand (for algorithms signxml refuses, e.g. SHA-1)."""
    key, cert = KEYS[keyname]
    dmeth = {'sha256': ('http://www.w3.org/2001/04/xmlenc#sha256', hashes.SHA256()),
             'sha1': ('http://www.w3.org/2000/09/xmldsig#sha1', hashes.SHA1())}[digest]
    smeth = {'rsa-sha256': ('http://www.w3.org/2001/04/xmldsig-more#rsa-sha256', hashes.SHA256()),
             'rsa-sha1': ('http://www.w3.org/2000/09/xmldsig#rsa-sha1', hashes.SHA1())}[sig_alg]
    transforms = transforms or ['http://www.w3.org/2000/09/xmldsig#enveloped-signature', EXC_C14N]
    ds = '{%s}' % NS['ds']
    sig = etree.Element(ds + 'Signature', nsmap={'ds': NS['ds']})
    si = etree.SubElement(sig, ds + 'SignedInfo')
    etree.SubElement(si, ds + 'CanonicalizationMethod', Algorithm=EXC_C14N)
    etree.SubElement(si, ds + 'SignatureMethod', Algorithm=smeth[0])
    ref = etree.SubElement(si, ds + 'Reference', URI='#' + ref_id)
    tr = etree.SubElement(ref, ds + 'Transforms')
    for t in transforms:
        te = etree.SubElement(tr, ds + 'Transform', Algorithm=t)
        if t == EXC_C14N and prefixes:
            etree.SubElement(te, '{%s}InclusiveNamespaces' % EXC_C14N, PrefixList=prefixes,
                             nsmap={'ec': EXC_C14N})
    etree.SubElement(ref, ds + 'DigestMethod', Algorithm=dmeth[0])
    dv = etree.SubElement(ref, ds + 'DigestValue')
    sv = etree.SubElement(sig, ds + 'SignatureValue')
    ki = etree.SubElement(sig, ds + 'KeyInfo')
    etree.SubElement(etree.SubElement(ki, ds + 'X509Data'), ds + 'X509Certificate').text = der_b64(cert)
    # digest without the signature
    c14n = etree.tostring(elem, method='c14n', exclusive=True, with_comments=False,
                          inclusive_ns_prefixes=prefixes.split() if prefixes else None)
    h = hashes.Hash(dmeth[1])
    h.update(c14n)
    dv.text = base64.b64encode(h.finalize()).decode()
    issuer = elem.find('saml:Issuer', NS)
    if issuer is not None:
        issuer.addnext(sig)
    else:
        elem.insert(0, sig)
    si_c14n = etree.tostring(si, method='c14n', exclusive=True, with_comments=False)
    if isinstance(key, rsa.RSAPrivateKey):
        sv.text = base64.b64encode(key.sign(si_c14n, padding.PKCS1v15(), smeth[1])).decode()
    else:
        r, s = decode_dss_signature(key.sign(si_c14n, ec.ECDSA(smeth[1])))
        sv.text = base64.b64encode(r.to_bytes(32, 'big') + s.to_bytes(32, 'big')).decode()
    return elem


def build(o):
    """The unsigned Response and Assertion elements for options o."""
    now = datetime.datetime.now(datetime.timezone.utc)
    sec = lambda n: iso(now + datetime.timedelta(seconds=n))
    user = o.get('user') or STATE['user']
    acs = o['acs']
    irt = o.get('in_response_to')
    rid = o.get('response_id') or '_r' + uuid.uuid4().hex
    aid = o.get('assertion_id') or '_a' + uuid.uuid4().hex
    issuer = o.get('issuer') or entity_id()
    irt_attr = f' InResponseTo="{irt}"' if irt else ''
    sc_irt = o.get('sc_in_response_to', irt)
    sc_irt_attr = f' InResponseTo="{sc_irt}"' if sc_irt else ''
    dest = o.get('destination', acs)
    dest_attr = f' Destination="{dest}"' if dest else ''
    status = o.get('status', 'urn:oasis:names:tc:SAML:2.0:status:Success')
    attrs = ''.join(
        f'<saml:Attribute Name="{k}">' + ''.join(
            f'<saml:AttributeValue xsi:type="xs:string">{v}</saml:AttributeValue>' for v in vals)
        + '</saml:Attribute>' for k, vals in user.get('attributes', {}).items())
    nif = user.get('name_id_format')
    nif_attr = f' Format="{nif}"' if nif else ''
    assertion = (
        f'<saml:Assertion xmlns:saml="{NS["saml"]}" xmlns:xs="{NS["xs"]}" xmlns:xsi="{NS["xsi"]}" '
        f'ID="{aid}" Version="2.0" IssueInstant="{sec(0)}">'
        f'<saml:Issuer>{issuer}</saml:Issuer>'
        f'<saml:Subject><saml:NameID{nif_attr}>{user["name_id"]}</saml:NameID>'
        f'<saml:SubjectConfirmation Method="{o.get("sc_method", "urn:oasis:names:tc:SAML:2.0:cm:bearer")}">'
        f'<saml:SubjectConfirmationData{sc_irt_attr} NotOnOrAfter="{sec(o.get("sc_not_on_or_after", 300))}" '
        f'Recipient="{o.get("recipient", acs)}"/></saml:SubjectConfirmation></saml:Subject>'
        f'<saml:Conditions NotBefore="{sec(o.get("not_before", -30))}" NotOnOrAfter="{sec(o.get("not_on_or_after", 300))}">'
        f'<saml:AudienceRestriction><saml:Audience>{o.get("audience", o.get("sp_entity_id"))}</saml:Audience>'
        f'</saml:AudienceRestriction></saml:Conditions>'
        f'<saml:AuthnStatement AuthnInstant="{sec(0)}" SessionIndex="{aid}"><saml:AuthnContext>'
        f'<saml:AuthnContextClassRef>urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport'
        f'</saml:AuthnContextClassRef></saml:AuthnContext></saml:AuthnStatement>'
        f'<saml:AttributeStatement>{attrs}</saml:AttributeStatement></saml:Assertion>')
    response = (
        f'<samlp:Response xmlns:samlp="{NS["samlp"]}" xmlns:saml="{NS["saml"]}" ID="{rid}" Version="2.0" '
        f'IssueInstant="{sec(0)}"{dest_attr}{irt_attr}><saml:Issuer>{issuer}</saml:Issuer>'
        f'<samlp:Status><samlp:StatusCode Value="{status}"/></samlp:Status>ASSERTION</samlp:Response>')
    return response, assertion, rid, aid


def forge(o):
    """A SAMLResponse; o: acs, sp_entity_id, in_response_to and the overrides used in build(),
    plus sign (assertion|response|both|none), key (rsa|evil|ec|weak), signer (signxml|manual),
    digest/sig_alg (manual signer), and mutate (a list of post-signing changes)."""
    response, assertion, rid, aid = build(o)
    sign = o.get('sign', 'assertion')
    key = o.get('key', 'rsa')
    manual = o.get('signer') == 'manual' or o.get('digest') == 'sha1'

    def do_sign(elem, ref):
        if manual:
            return sign_manual(elem, key, ref, digest=o.get('digest', 'sha256'),
                               sig_alg=o.get('sig_alg', 'rsa-sha256'), transforms=o.get('transforms'))
        return sign_signxml(elem, key, ref)

    a = etree.fromstring(assertion)
    if sign in ('assertion', 'both'):
        a = do_sign(a, aid)
    r = etree.fromstring(response.replace('ASSERTION', '<X/>'))
    r.replace(r.find('X'), a)
    if sign in ('response', 'both'):
        r = do_sign(r, rid)
    for m in o.get('mutate', []):
        r = mutate(r, m, o)
    xml = r if isinstance(r, str) else etree.tostring(r).decode()
    for m in o.get('mutate_text', []):
        xml = mutate_text(xml, m)
    return xml


def evil_assertion(o, aid=None):
    eo = dict(o)
    eo['user'] = {'name_id': 'mallory-admin@example.org',
                  'name_id_format': 'urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress',
                  'attributes': {'mail': ['mallory-admin@example.org']}}
    if aid:
        eo['assertion_id'] = aid
    return etree.fromstring(build(eo)[1])


def mutate(r, m, o):
    a = r.find('saml:Assertion', NS)
    if m == 'tamper_nameid':
        r.find('.//saml:NameID', NS).text = 'mallory-admin@example.org'
    elif m == 'comment_nameid':
        # <NameID>alice@example.org<!-- -->.evil.test</NameID> with the signed value split by a comment
        nid = r.find('.//saml:NameID', NS)
        text = nid.text
        cut = text.index('@example.org') + len('@example.org')
        nid.text = text[:cut]
        c = etree.Comment(' injected ')
        c.tail = text[cut:]
        nid.append(c)
    elif m == 'xsw_prepend_assertion':
        # XSW: an unsigned evil assertion before the signed one
        a.addprevious(evil_assertion(o))
    elif m == 'xsw_extensions':
        # XSW: signed assertion hidden in Extensions, evil one (same ID, copied signature) consumed
        ext = etree.Element('{%s}Extensions' % NS['samlp'])
        r.find('samlp:Status', NS).addprevious(ext)
        ev = evil_assertion(o, aid=a.get('ID'))
        ev.find('saml:Issuer', NS).addnext(copy.deepcopy(a.find('ds:Signature', NS)))
        a.addprevious(ev)
        ext.append(a)
    elif m == 'xsw_in_signature_object':
        # XSW: the signed assertion moved into ds:Object of its own (copied) signature on an evil assertion
        ev = evil_assertion(o)
        sig = copy.deepcopy(a.find('ds:Signature', NS))
        obj = etree.SubElement(sig, '{%s}Object' % NS['ds'])
        a.addprevious(ev)
        obj.append(a)
        ev.find('saml:Issuer', NS).addnext(sig)
    elif m == 'xsw_wrong_reference':
        # evil assertion carrying the original signature (whose Reference points at the original ID)
        ev = evil_assertion(o)
        ev.find('saml:Issuer', NS).addnext(copy.deepcopy(a.find('ds:Signature', NS)))
        r.replace(a, ev)
    elif m == 'duplicate_id':
        # another element in the response carries the signed assertion's ID
        ext = etree.Element('{%s}Extensions' % NS['samlp'])
        etree.SubElement(ext, '{urn:x-test}Thing', ID=a.get('ID'))
        r.find('samlp:Status', NS).addprevious(ext)
    elif m == 'encrypted':
        enc = etree.Element('{%s}EncryptedAssertion' % NS['saml'])
        etree.SubElement(enc, '{http://www.w3.org/2001/04/xmlenc#}EncryptedData').text = 'AAAA'
        r.replace(a, enc)
    elif m == 'add_xslt_transform':
        tr = r.find('.//ds:Transforms', NS)
        etree.SubElement(tr, '{%s}Transform' % NS['ds'], Algorithm='http://www.w3.org/TR/1999/REC-xslt-19991116')
    elif m == 'external_reference':
        r.find('.//ds:Reference', NS).set('URI', 'http://evil.test/assertion.xml')
    elif m == 'strip_signature':
        for s in r.iter('{%s}Signature' % NS['ds']):
            s.getparent().remove(s)
            break
    return r


def mutate_text(xml, m):
    if m == 'doctype_entities':
        # billion laughs
        ents = '<!ENTITY lol "lol">' + ''.join(
            f'<!ENTITY lol{i} "{("&lol%s;" % (i - 1 if i > 1 else "")) * 10}">' for i in range(1, 9))
        return f'<?xml version="1.0"?><!DOCTYPE samlp:Response [{ents}]>' + xml.replace(
            '</saml:Issuer>', '&lol8;</saml:Issuer>', 1)
    if m == 'doctype_xxe':
        return ('<?xml version="1.0"?><!DOCTYPE r [<!ENTITY xxe SYSTEM "file:///etc/passwd">]>'
                + xml.replace('alice@example.org</saml:NameID>', '&xxe;</saml:NameID>'))
    if m == 'doctype_hidden_utf16':
        # an XXE document in UTF-16 (send with "encoding": "utf-16") to dodge byte-level DTD checks
        return ('<?xml version="1.0" encoding="UTF-16"?><!DOCTYPE r [<!ENTITY xxe SYSTEM "file:///etc/passwd">]>'
                + xml.replace('alice@example.org</saml:NameID>', '&xxe;</saml:NameID>'))
    return xml


def deflate_decode(s):
    return zlib.decompress(base64.b64decode(s), -15).decode()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, status, body, ctype='application/json'):
        if not isinstance(body, (bytes, str)):
            body = json.dumps(body)
        if isinstance(body, str):
            body = body.encode()
        self.send_response(status)
        self.send_header('Content-Type', ctype)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def body(self):
        n = int(self.headers.get('Content-Length') or 0)
        return json.loads(self.rfile.read(n) or b'{}')

    def do_GET(self):
        u = urllib.parse.urlsplit(self.path)
        q = dict(urllib.parse.parse_qsl(u.query, keep_blank_values=True))
        if u.path == '/metadata':
            return self.reply(200, metadata(q.get('key', 'rsa')), 'application/samlmetadata+xml')
        if u.path == '/last':
            return self.reply(200, STATE['last'])
        if u.path == '/spkey':
            k = rsa.generate_private_key(public_exponent=65537, key_size=2048)
            return self.reply(200, {'key': pem(k), 'cert': pem(make_cert(k, 'pg_auth test SP'))})
        if u.path == '/sso':
            req = etree.fromstring(deflate_decode(q['SAMLRequest']).encode())
            last = {'id': req.get('ID'), 'acs': req.get('AssertionConsumerServiceURL'),
                    'destination': req.get('Destination'), 'issuer': req.find('saml:Issuer', NS).text,
                    'name_id_policy': (req.find('samlp:NameIDPolicy', NS).get('Format')
                                       if req.find('samlp:NameIDPolicy', NS) is not None else None),
                    'relay_state': q.get('RelayState'), 'signed': 'Signature' in q, 'query': u.query}
            STATE['last'] = last
            xml = forge({'acs': last['acs'], 'sp_entity_id': last['issuer'], 'in_response_to': last['id']})
            b64 = base64.b64encode(xml.encode()).decode()
            esc = lambda s: s.replace('&', '&amp;').replace('"', '&quot;').replace('<', '&lt;')
            html = (f'<html><body onload="document.forms[0].submit()"><form method="post" action="{esc(last["acs"])}">'
                    f'<input type="hidden" name="SAMLResponse" value="{b64}"/>'
                    f'<input type="hidden" name="RelayState" value="{esc(q.get("RelayState", ""))}"/>'
                    '</form></body></html>')
            return self.reply(200, html, 'text/html')
        return self.reply(404, {'error': 'not found'})

    def do_POST(self):
        u = urllib.parse.urlsplit(self.path)
        try:
            if u.path == '/user':
                STATE['user'] = self.body()
                return self.reply(200, {'ok': True})
            if u.path == '/forge':
                b = self.body()
                xml = forge(b)
                raw = xml.encode(b.get('encoding', 'utf-8'))
                return self.reply(200, {'SAMLResponse': base64.b64encode(raw).decode(), 'xml': xml})
            if u.path == '/verify_redirect':
                b = self.body()
                query = urllib.parse.urlsplit(b['url']).query
                head, _, sig = query.rpartition('&Signature=')
                cert = x509.load_pem_x509_certificate(b['cert'].encode())
                try:
                    cert.public_key().verify(base64.b64decode(urllib.parse.unquote(sig)), head.encode(),
                                             padding.PKCS1v15(), hashes.SHA256())
                    ok = True
                except Exception:
                    ok = False
                return self.reply(200, {'valid': ok})
        except Exception as e:  # report forge errors to the test
            return self.reply(500, {'error': repr(e)})
        return self.reply(404, {'error': 'not found'})


def main():
    srv = ThreadingHTTPServer(('127.0.0.1', int(sys.argv[1]) if len(sys.argv) > 1 else 0), Handler)
    STATE['port'] = srv.server_address[1]
    print(json.dumps({'port': STATE['port'], 'entity_id': entity_id()}), flush=True)
    srv.serve_forever()


if __name__ == '__main__':
    main()
