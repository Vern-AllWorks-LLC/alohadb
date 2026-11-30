-- pg_auth: SAML 2.0 single sign-on.  SQL helpers, the HTTP endpoints, and the
-- C verifier on fixed messages signed by contrib/pg_auth/test/saml_idp.py
-- (signature checks do not depend on the clock; the protocol's time checks
-- are covered by test/saml_e2e.mjs).  Without libxml2 the expected output
-- is pg_auth_saml_1.out.
SET client_min_messages = warning;
CREATE EXTENSION pg_auth CASCADE;
RESET client_min_messages;
SET pg_restapi.jwt_secret = 'regression-secret-0123456789abcdefghijklmnop';
SELECT auth.configure('api_external_url', 'https://sp.test');
SELECT auth.configure('uri_allow_list', 'https://app.example.com/**');
SELECT set_config('test.anon', auth.sign_api_key('anon'), false) IS NOT NULL AS anon_key,
       set_config('test.service', auth.sign_api_key('service_role'), false) IS NOT NULL AS service_key;

CREATE SCHEMA samltest;
CREATE FUNCTION samltest.call(m text, p text, q jsonb, b text, key text DEFAULT 'anon', ctype text DEFAULT 'application/json')
RETURNS auth.http_response LANGUAGE sql AS $$
  SELECT * FROM auth.http_request(m, p, q,
    jsonb_build_object('apikey', current_setting('test.' || key), 'content-type', ctype,
                       'authorization', 'Bearer ' || current_setting('test.' || key)),
    b, '192.0.2.10')
$$;
GRANT USAGE ON SCHEMA samltest TO auth_admin;

-- ----------------------------------------------------------------
-- helpers (no libxml2 needed)
-- ----------------------------------------------------------------
SELECT auth._deflate_stored('\x616263'::bytea) AS abc, auth._deflate_stored(''::bytea) AS empty,
       length(auth._deflate_stored(convert_to(repeat('x', 70000), 'UTF8'))) AS two_blocks;
SELECT auth._form_decode('SAMLResponse=a%2Bb%3D%3D&RelayState=x+y&RelayState=dup&empty=&%C3%A9=%E2%82%AC&novalue');
SELECT auth._form_decode('bad=%FF') AS invalid_utf8, auth._form_decode('') AS empty;
SELECT auth._saml_time('2026-01-02T03:04:05Z') = '2026-01-02 03:04:05+00' AS utc,
       auth._saml_time('2026-01-02T03:04:05.123+02:00') = '2026-01-02 01:04:05.123+00' AS offset,
       auth._saml_time('now') AS word, auth._saml_time('2026-01-02T03:04:05') AS no_zone,
       auth._saml_time('2026-13-02T03:04:05Z') AS bad_month;
SELECT auth._sso_domain_list('["Example.ORG", " example.net ", "example.org"]');
SELECT auth._sso_domain_list('["not a domain"]');
SELECT auth._sso_domain_list('"example.org"');
SELECT auth._saml_check_mapping('{"keys": {"email": {"name": "mail"}, "g": {"names": ["a", "b"], "array": true}}}') IS NOT NULL;
SELECT auth._saml_check_mapping('{"keys": {"email": {"name": 1}}}');
SELECT auth._saml_check_name_id_format('urn:oasis:names:tc:SAML:2.0:nameid-format:persistent'),
       auth._saml_check_name_id_format('');
SELECT auth._saml_check_name_id_format('email');
SELECT key, value, is_default FROM auth.settings() WHERE key LIKE 'saml%' ORDER BY key;
SELECT auth.configure('saml_private_key', 'secret-key-material');
SELECT value FROM auth.settings() WHERE key = 'saml_private_key';
SELECT auth.configure('saml_private_key', NULL);

-- ----------------------------------------------------------------
-- endpoints while SAML is off
-- ----------------------------------------------------------------
SET ROLE auth_admin;
SELECT status, body ->> 'error_code', body ->> 'msg' FROM samltest.call('POST', '/sso', '{}', '{"domain": "example.org"}');
SELECT status, body ->> 'error_code' FROM auth.http_request('GET', '/sso/saml/metadata', '{}', '{}', NULL, NULL);
SELECT status, body ->> 'error_code' FROM samltest.call('GET', '/admin/sso/providers', '{}', NULL, 'service');
SELECT body ->> 'saml_enabled' FROM samltest.call('GET', '/settings', '{}', NULL);
RESET ROLE;

SELECT auth._saml_available() AS saml_available \gset
\if :saml_available
\else
\echo 'pg_auth was built without SAML support: skipping the rest'
DROP SCHEMA samltest CASCADE;
DROP EXTENSION pg_auth;
\quit
\endif

SELECT auth.configure('saml_enabled', 'true');

-- ----------------------------------------------------------------
-- fixtures
-- ----------------------------------------------------------------
CREATE TABLE samltest.fx (name text PRIMARY KEY, v text NOT NULL);
GRANT SELECT ON samltest.fx TO auth_admin;
INSERT INTO samltest.fx VALUES
('cert_rsa', $fx$MIICyjCCAbKgAwIBAgIUFsjPm+VlVfLmOTYS3se+Uuaciv0wDQYJKoZIhvcNAQELBQAwHzEdMBsGA1UEAwwUcGdfYXV0aCB0ZXN0IElkUCByc2EwHhcNMjYxMTI5MTEzNDMyWhcNMjcxMTMwMTEzNDMyWjAfMR0wGwYDVQQDDBRwZ19hdXRoIHRlc3QgSWRQIHJzYTCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBAPn+pcoWtzWs4PJlZA3hrFIShYvUpSb7BNGqqJeUxUIEbj7nda8ry0/OI1G7yAvXnw83R34dswo4DyCbh2VWoIugTVgvf1NwmG8KoZ0NVquJbwKCAsnNJbwyGLVgmvmdJnm8uSe/RR9xkoOrjkj/smIV4U9YYC+jp+uWtMTf7fg4MeK2irUSckmh9Um+PHwUIxUwW0YCyzZj/COR/NfAtF0l405ZYjgBcduX1/DiWM0eBzo1NLLkp8HICXssV/jlpVoYaQpqh2GiYZNBHn3LnbSikgmy43D30Q77LT3qvopE5z2SIgOjQNXtdaF8u68T5WmdrrR8EiXRjAHvYrWRL4kCAwEAATANBgkqhkiG9w0BAQsFAAOCAQEAV56k2Jm6gAjbq3fAcbzNfaA7RlJFlM+rNneF8fVjUktkYTIs0/DBhnQJuLp5MUpv7GDw28aPWXjiVgA/ImgHaBHqLKLnfAJ/j0NjQOhUJ14CU+H6vKM4XlqriMKAbeEbzJ1nNJXiv5WwhKRZWKvbmwZZFB8z469wZ4cEZngb5xghJvGWZpnLqrm+CY3L2iFahCdCdxhzaBC5PcA7V8RdmbLONaR6uhGLIIkQi304UNh0MPn4x97CTmhu5SvqFBfh1xM0rUY5uPGQFO/AbfL2w8TLBIChYyjWbb2iWmn9wmil9iKeeUVS5xyrfmPOO4OggOg0Kdk9Bysa+rvilsYWqQ==$fx$),
('cert_ec', $fx$MIIBOjCB4qADAgECAhQdT8wI26nXg9pvHLjgIdVgVPzP5DAKBggqhkjOPQQDAjAeMRwwGgYDVQQDDBNwZ19hdXRoIHRlc3QgSWRQIGVjMB4XDTI2MTEyOTExMzQzMloXDTI3MTEzMDExMzQzMlowHjEcMBoGA1UEAwwTcGdfYXV0aCB0ZXN0IElkUCBlYzBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABFPOYjyUcM/rzBxC+OnLxGvWrhqZaYiOq3quC55VYS703DKazp/EovEnC5/h1PxdZ7hkVIPX4eIpNkPnmaBk88MwCgYIKoZIzj0EAwIDRwAwRAIgTJxdsvbJS/jE8O49uqe84MEKhDTU3Ms6SuPB5wLhvtwCIBeNWldXlyLYZydLMn4gMdfXgWJTYAluagaRuM2MBNWQ$fx$),
('cert_evil', $fx$MIICzDCCAbSgAwIBAgIULgDIb6nbCJJKooTttbIXzk+rGBEwDQYJKoZIhvcNAQELBQAwIDEeMBwGA1UEAwwVcGdfYXV0aCB0ZXN0IElkUCBldmlsMB4XDTI2MTEyOTExMzQzMloXDTI3MTEzMDExMzQzMlowIDEeMBwGA1UEAwwVcGdfYXV0aCB0ZXN0IElkUCBldmlsMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA6N7OBt0ZwdxQHBxdq70V4nxhDlrwdy9YTenyULAlqAsD3lhoEdcElCvb0erH2jM+nj9g6PaXO5Bmlo+TXUA97LF35xJJURGJuBuciuGoB8+/h54WO2ebSCJfREArnd62ABeT8NSpO1UbzEHZ48R/3kY+J9j1VahIHC+piWxHGfwPiBKhALWtvh3qPQ8rWNl9npT0RNnFGvbkIp+t5LN3Ue7rlZmRh2OisdtfQ+n61fnzrBB0W6qhEx1yGuAb3MfZ5/SDeTn8h8ZuaeBVLSLX+IVC97Cup4aHc64M3QJaYB7Snva9DnSyao1V0PM06DyJLci58vbqEubpeBzVQFSUKQIDAQABMA0GCSqGSIb3DQEBCwUAA4IBAQAKwwrReqZmWf9G8CITj1DCrE2SMiyEfFfeKJR8NvH5gy3EabOYD3J+h2r4zJabCIHXszrwu5Oyp6VdYAwme+rwxnfTJYMSgwTGg7qw1orLpMf5zGj3Ag7AgeWD26+HssfmmwmK1ISdQa21faWk5ryNeTwqBXjHrjV0hhwoVsMqjMikqGYXOkYfpYUjuzGSYPcLXE+M6hKCrBv/c9+/0GPetSlK+PU5gAPvDJNWyfoslxbH73EFxnlnvT1gdlVvze25+uV31UiuBp99WBEq/H7/tQTOMP7tjp66a/FEDPU0EFHboRKUIrzBlSG4NSJME7kgy5LhxGPkVBXvhfhARi6k$fx$),
('metadata', $fx$<?xml version="1.0"?>
<md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata" xmlns:ds="http://www.w3.org/2000/09/xmldsig#" entityID="http://127.0.0.1:9/idp"><md:IDPSSODescriptor protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol"><md:KeyDescriptor use="signing"><ds:KeyInfo><ds:X509Data><ds:X509Certificate>MIICyjCCAbKgAwIBAgIUFsjPm+VlVfLmOTYS3se+Uuaciv0wDQYJKoZIhvcNAQELBQAwHzEdMBsGA1UEAwwUcGdfYXV0aCB0ZXN0IElkUCByc2EwHhcNMjYxMTI5MTEzNDMyWhcNMjcxMTMwMTEzNDMyWjAfMR0wGwYDVQQDDBRwZ19hdXRoIHRlc3QgSWRQIHJzYTCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBAPn+pcoWtzWs4PJlZA3hrFIShYvUpSb7BNGqqJeUxUIEbj7nda8ry0/OI1G7yAvXnw83R34dswo4DyCbh2VWoIugTVgvf1NwmG8KoZ0NVquJbwKCAsnNJbwyGLVgmvmdJnm8uSe/RR9xkoOrjkj/smIV4U9YYC+jp+uWtMTf7fg4MeK2irUSckmh9Um+PHwUIxUwW0YCyzZj/COR/NfAtF0l405ZYjgBcduX1/DiWM0eBzo1NLLkp8HICXssV/jlpVoYaQpqh2GiYZNBHn3LnbSikgmy43D30Q77LT3qvopE5z2SIgOjQNXtdaF8u68T5WmdrrR8EiXRjAHvYrWRL4kCAwEAATANBgkqhkiG9w0BAQsFAAOCAQEAV56k2Jm6gAjbq3fAcbzNfaA7RlJFlM+rNneF8fVjUktkYTIs0/DBhnQJuLp5MUpv7GDw28aPWXjiVgA/ImgHaBHqLKLnfAJ/j0NjQOhUJ14CU+H6vKM4XlqriMKAbeEbzJ1nNJXiv5WwhKRZWKvbmwZZFB8z469wZ4cEZngb5xghJvGWZpnLqrm+CY3L2iFahCdCdxhzaBC5PcA7V8RdmbLONaR6uhGLIIkQi304UNh0MPn4x97CTmhu5SvqFBfh1xM0rUY5uPGQFO/AbfL2w8TLBIChYyjWbb2iWmn9wmil9iKeeUVS5xyrfmPOO4OggOg0Kdk9Bysa+rvilsYWqQ==</ds:X509Certificate></ds:X509Data></ds:KeyInfo></md:KeyDescriptor><md:KeyDescriptor use="signing"><ds:KeyInfo><ds:X509Data><ds:X509Certificate>MIIBOjCB4qADAgECAhQdT8wI26nXg9pvHLjgIdVgVPzP5DAKBggqhkjOPQQDAjAeMRwwGgYDVQQDDBNwZ19hdXRoIHRlc3QgSWRQIGVjMB4XDTI2MTEyOTExMzQzMloXDTI3MTEzMDExMzQzMlowHjEcMBoGA1UEAwwTcGdfYXV0aCB0ZXN0IElkUCBlYzBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABFPOYjyUcM/rzBxC+OnLxGvWrhqZaYiOq3quC55VYS703DKazp/EovEnC5/h1PxdZ7hkVIPX4eIpNkPnmaBk88MwCgYIKoZIzj0EAwIDRwAwRAIgTJxdsvbJS/jE8O49uqe84MEKhDTU3Ms6SuPB5wLhvtwCIBeNWldXlyLYZydLMn4gMdfXgWJTYAluagaRuM2MBNWQ</ds:X509Certificate></ds:X509Data></ds:KeyInfo></md:KeyDescriptor><md:NameIDFormat>urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress</md:NameIDFormat><md:SingleSignOnService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect" Location="http://127.0.0.1:9/sso"/><md:SingleSignOnService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST" Location="http://127.0.0.1:9/sso"/></md:IDPSSODescriptor></md:EntityDescriptor>$fx$),
('resp_rsa', $fx$<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol" xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="_resp1" Version="2.0" IssueInstant="2026-11-30T11:34:32Z" Destination="https://sp.test/auth/v1/sso/saml/acs" InResponseTo="_req1"><saml:Issuer>http://127.0.0.1:9/idp</saml:Issuer><samlp:Status><samlp:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"/></samlp:Status><saml:Assertion xmlns:xs="http://www.w3.org/2001/XMLSchema" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" ID="_assert1" Version="2.0" IssueInstant="2026-11-30T11:34:32Z"><saml:Issuer>http://127.0.0.1:9/idp</saml:Issuer><ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignedInfo><ds:CanonicalizationMethod Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/><ds:SignatureMethod Algorithm="http://www.w3.org/2001/04/xmldsig-more#rsa-sha256"/><ds:Reference URI="#_assert1"><ds:Transforms><ds:Transform Algorithm="http://www.w3.org/2000/09/xmldsig#enveloped-signature"/><ds:Transform Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/></ds:Transforms><ds:DigestMethod Algorithm="http://www.w3.org/2001/04/xmlenc#sha256"/><ds:DigestValue>Sz8Ch1Qy/7lwmEYKEW8Sz2eWoXbIcy57dUfIggtPLYI=</ds:DigestValue></ds:Reference></ds:SignedInfo><ds:SignatureValue>IIkWZ6phSQpsn5zNm9WQdHWRP333jCxG02oRg7klth57yhov24QsSr7JPKFxdlywFJlL7PFYjkF1NJ/Pp/Y3n1scr6B8cX6aVvWNHeCIVEZcBhGRREr/ySQtW6P5eQhMCATdHldg+onquOAqevPOhvh+f+T5GLlVjoiOil/mhYYsxKJ+aHEx5eNKMrTuheVBMJgPYwbHfM+Im7YuG56e5js3k7NUmlOGbxBI4VNip32E5FgQi1fIW63LkuFejEQdCLIFl/h4myb4VxPvOyqvltJIdk0IpphAXb4k7qbckpJMr+ktVylIoNue3XYrkFhqVOYBMmJ7GGC13vqxId93Qg==</ds:SignatureValue><ds:KeyInfo><ds:X509Data><ds:X509Certificate>MIICyjCCAbKgAwIBAgIUFsjPm+VlVfLmOTYS3se+Uuaciv0wDQYJKoZIhvcNAQEL
BQAwHzEdMBsGA1UEAwwUcGdfYXV0aCB0ZXN0IElkUCByc2EwHhcNMjYxMTI5MTEz
NDMyWhcNMjcxMTMwMTEzNDMyWjAfMR0wGwYDVQQDDBRwZ19hdXRoIHRlc3QgSWRQ
IHJzYTCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBAPn+pcoWtzWs4PJl
ZA3hrFIShYvUpSb7BNGqqJeUxUIEbj7nda8ry0/OI1G7yAvXnw83R34dswo4DyCb
h2VWoIugTVgvf1NwmG8KoZ0NVquJbwKCAsnNJbwyGLVgmvmdJnm8uSe/RR9xkoOr
jkj/smIV4U9YYC+jp+uWtMTf7fg4MeK2irUSckmh9Um+PHwUIxUwW0YCyzZj/COR
/NfAtF0l405ZYjgBcduX1/DiWM0eBzo1NLLkp8HICXssV/jlpVoYaQpqh2GiYZNB
Hn3LnbSikgmy43D30Q77LT3qvopE5z2SIgOjQNXtdaF8u68T5WmdrrR8EiXRjAHv
YrWRL4kCAwEAATANBgkqhkiG9w0BAQsFAAOCAQEAV56k2Jm6gAjbq3fAcbzNfaA7
RlJFlM+rNneF8fVjUktkYTIs0/DBhnQJuLp5MUpv7GDw28aPWXjiVgA/ImgHaBHq
LKLnfAJ/j0NjQOhUJ14CU+H6vKM4XlqriMKAbeEbzJ1nNJXiv5WwhKRZWKvbmwZZ
FB8z469wZ4cEZngb5xghJvGWZpnLqrm+CY3L2iFahCdCdxhzaBC5PcA7V8RdmbLO
NaR6uhGLIIkQi304UNh0MPn4x97CTmhu5SvqFBfh1xM0rUY5uPGQFO/AbfL2w8TL
BIChYyjWbb2iWmn9wmil9iKeeUVS5xyrfmPOO4OggOg0Kdk9Bysa+rvilsYWqQ==
</ds:X509Certificate></ds:X509Data></ds:KeyInfo></ds:Signature><saml:Subject><saml:NameID Format="urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress">carol@example.org</saml:NameID><saml:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer"><saml:SubjectConfirmationData InResponseTo="_req1" NotOnOrAfter="2026-11-30T11:39:32Z" Recipient="https://sp.test/auth/v1/sso/saml/acs"/></saml:SubjectConfirmation></saml:Subject><saml:Conditions NotBefore="2026-11-30T11:34:02Z" NotOnOrAfter="2026-11-30T11:39:32Z"><saml:AudienceRestriction><saml:Audience>https://sp.test/auth/v1/sso/saml/metadata</saml:Audience></saml:AudienceRestriction></saml:Conditions><saml:AuthnStatement AuthnInstant="2026-11-30T11:34:32Z" SessionIndex="_assert1"><saml:AuthnContext><saml:AuthnContextClassRef>urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport</saml:AuthnContextClassRef></saml:AuthnContext></saml:AuthnStatement><saml:AttributeStatement><saml:Attribute Name="mail"><saml:AttributeValue xsi:type="xs:string">carol@example.org</saml:AttributeValue></saml:Attribute><saml:Attribute Name="groups"><saml:AttributeValue xsi:type="xs:string">a</saml:AttributeValue><saml:AttributeValue xsi:type="xs:string">b</saml:AttributeValue></saml:Attribute></saml:AttributeStatement></saml:Assertion></samlp:Response>$fx$),
('resp_ec_both', $fx$<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol" xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="_resp1" Version="2.0" IssueInstant="2026-11-30T11:34:32Z" Destination="https://sp.test/auth/v1/sso/saml/acs" InResponseTo="_req1"><saml:Issuer>http://127.0.0.1:9/idp</saml:Issuer><ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignedInfo><ds:CanonicalizationMethod Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/><ds:SignatureMethod Algorithm="http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha256"/><ds:Reference URI="#_resp1"><ds:Transforms><ds:Transform Algorithm="http://www.w3.org/2000/09/xmldsig#enveloped-signature"/><ds:Transform Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/></ds:Transforms><ds:DigestMethod Algorithm="http://www.w3.org/2001/04/xmlenc#sha256"/><ds:DigestValue>PRkXBJCpaq+cyPoJXMbIqfWHAxvfuHpGRDzYLw+CTSk=</ds:DigestValue></ds:Reference></ds:SignedInfo><ds:SignatureValue>s9WEQ0CEFQcLLCg5sDsH7CricoobUtWhsdgpsji1O2zcKlfi1f6Wsg4Kv6fLh8+nFVyuNH4FBws12/X2x1O69Q==</ds:SignatureValue><ds:KeyInfo><ds:X509Data><ds:X509Certificate>MIIBOjCB4qADAgECAhQdT8wI26nXg9pvHLjgIdVgVPzP5DAKBggqhkjOPQQDAjAe
MRwwGgYDVQQDDBNwZ19hdXRoIHRlc3QgSWRQIGVjMB4XDTI2MTEyOTExMzQzMloX
DTI3MTEzMDExMzQzMlowHjEcMBoGA1UEAwwTcGdfYXV0aCB0ZXN0IElkUCBlYzBZ
MBMGByqGSM49AgEGCCqGSM49AwEHA0IABFPOYjyUcM/rzBxC+OnLxGvWrhqZaYiO
q3quC55VYS703DKazp/EovEnC5/h1PxdZ7hkVIPX4eIpNkPnmaBk88MwCgYIKoZI
zj0EAwIDRwAwRAIgTJxdsvbJS/jE8O49uqe84MEKhDTU3Ms6SuPB5wLhvtwCIBeN
WldXlyLYZydLMn4gMdfXgWJTYAluagaRuM2MBNWQ
</ds:X509Certificate></ds:X509Data></ds:KeyInfo></ds:Signature><samlp:Status><samlp:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"/></samlp:Status><saml:Assertion xmlns:xs="http://www.w3.org/2001/XMLSchema" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" ID="_assert1" Version="2.0" IssueInstant="2026-11-30T11:34:32Z"><saml:Issuer>http://127.0.0.1:9/idp</saml:Issuer><ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignedInfo><ds:CanonicalizationMethod Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/><ds:SignatureMethod Algorithm="http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha256"/><ds:Reference URI="#_assert1"><ds:Transforms><ds:Transform Algorithm="http://www.w3.org/2000/09/xmldsig#enveloped-signature"/><ds:Transform Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/></ds:Transforms><ds:DigestMethod Algorithm="http://www.w3.org/2001/04/xmlenc#sha256"/><ds:DigestValue>Sz8Ch1Qy/7lwmEYKEW8Sz2eWoXbIcy57dUfIggtPLYI=</ds:DigestValue></ds:Reference></ds:SignedInfo><ds:SignatureValue>CO9JxA0Xu5nIUSOeMinBuoXFEo/lphPaSiQgmTnTNCgCkNgO8Yw3rMmXV2MKufkQhd3U0JjGYSJwkIEIL8G/FQ==</ds:SignatureValue><ds:KeyInfo><ds:X509Data><ds:X509Certificate>MIIBOjCB4qADAgECAhQdT8wI26nXg9pvHLjgIdVgVPzP5DAKBggqhkjOPQQDAjAe
MRwwGgYDVQQDDBNwZ19hdXRoIHRlc3QgSWRQIGVjMB4XDTI2MTEyOTExMzQzMloX
DTI3MTEzMDExMzQzMlowHjEcMBoGA1UEAwwTcGdfYXV0aCB0ZXN0IElkUCBlYzBZ
MBMGByqGSM49AgEGCCqGSM49AwEHA0IABFPOYjyUcM/rzBxC+OnLxGvWrhqZaYiO
q3quC55VYS703DKazp/EovEnC5/h1PxdZ7hkVIPX4eIpNkPnmaBk88MwCgYIKoZI
zj0EAwIDRwAwRAIgTJxdsvbJS/jE8O49uqe84MEKhDTU3Ms6SuPB5wLhvtwCIBeN
WldXlyLYZydLMn4gMdfXgWJTYAluagaRuM2MBNWQ
</ds:X509Certificate></ds:X509Data></ds:KeyInfo></ds:Signature><saml:Subject><saml:NameID Format="urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress">carol@example.org</saml:NameID><saml:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer"><saml:SubjectConfirmationData InResponseTo="_req1" NotOnOrAfter="2026-11-30T11:39:32Z" Recipient="https://sp.test/auth/v1/sso/saml/acs"/></saml:SubjectConfirmation></saml:Subject><saml:Conditions NotBefore="2026-11-30T11:34:02Z" NotOnOrAfter="2026-11-30T11:39:32Z"><saml:AudienceRestriction><saml:Audience>https://sp.test/auth/v1/sso/saml/metadata</saml:Audience></saml:AudienceRestriction></saml:Conditions><saml:AuthnStatement AuthnInstant="2026-11-30T11:34:32Z" SessionIndex="_assert1"><saml:AuthnContext><saml:AuthnContextClassRef>urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport</saml:AuthnContextClassRef></saml:AuthnContext></saml:AuthnStatement><saml:AttributeStatement><saml:Attribute Name="mail"><saml:AttributeValue xsi:type="xs:string">carol@example.org</saml:AttributeValue></saml:Attribute><saml:Attribute Name="groups"><saml:AttributeValue xsi:type="xs:string">a</saml:AttributeValue><saml:AttributeValue xsi:type="xs:string">b</saml:AttributeValue></saml:Attribute></saml:AttributeStatement></saml:Assertion></samlp:Response>$fx$),
('resp_manual', $fx$<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol" xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="_resp1" Version="2.0" IssueInstant="2026-11-30T11:34:32Z" Destination="https://sp.test/auth/v1/sso/saml/acs" InResponseTo="_req1"><saml:Issuer>http://127.0.0.1:9/idp</saml:Issuer><samlp:Status><samlp:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"/></samlp:Status><saml:Assertion xmlns:xs="http://www.w3.org/2001/XMLSchema" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" ID="_assert1" Version="2.0" IssueInstant="2026-11-30T11:34:32Z"><saml:Issuer>http://127.0.0.1:9/idp</saml:Issuer><ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignedInfo><ds:CanonicalizationMethod Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/><ds:SignatureMethod Algorithm="http://www.w3.org/2001/04/xmldsig-more#rsa-sha256"/><ds:Reference URI="#_assert1"><ds:Transforms><ds:Transform Algorithm="http://www.w3.org/2000/09/xmldsig#enveloped-signature"/><ds:Transform Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"><ec:InclusiveNamespaces xmlns:ec="http://www.w3.org/2001/10/xml-exc-c14n#" PrefixList="xs"/></ds:Transform></ds:Transforms><ds:DigestMethod Algorithm="http://www.w3.org/2001/04/xmlenc#sha256"/><ds:DigestValue>Rx8b+cGdQPWgMIUPq4t5BIfcuyqr8+P6flfMC2HPvz0=</ds:DigestValue></ds:Reference></ds:SignedInfo><ds:SignatureValue>NDjlNFBzdRiD7mTqWWD+SQbMiRzaJBaY7q7zYMZjSof3ATa3O4DyKvfpDyDdaokY2ULF9q1QMi9rXoCfUxOYYA/GVjBQSKE4eCrq8O3+Pcoa1Q2RZZ9ZgYstCfoh/Ot0KbVkMGP2knJjyOFo//zodxQfDfkbp/WRXuPNyKSy2xfECmZDGaeyZcrVDJq7vizOTO3FXYkCQw3a2gGQjWqQQaUwGrznhBIDuEFdmNVM8GKH/60eQd2W6mesON3lEdeu32/Ady9Y+6Ff9sgov0PTGKTGiH51cHIivEhua/ERZZ3ILcLyCMqA9g9rXqB/10o4xn5VS5HyYxsEnTIxSE51+Q==</ds:SignatureValue><ds:KeyInfo><ds:X509Data><ds:X509Certificate>MIICyjCCAbKgAwIBAgIUFsjPm+VlVfLmOTYS3se+Uuaciv0wDQYJKoZIhvcNAQELBQAwHzEdMBsGA1UEAwwUcGdfYXV0aCB0ZXN0IElkUCByc2EwHhcNMjYxMTI5MTEzNDMyWhcNMjcxMTMwMTEzNDMyWjAfMR0wGwYDVQQDDBRwZ19hdXRoIHRlc3QgSWRQIHJzYTCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBAPn+pcoWtzWs4PJlZA3hrFIShYvUpSb7BNGqqJeUxUIEbj7nda8ry0/OI1G7yAvXnw83R34dswo4DyCbh2VWoIugTVgvf1NwmG8KoZ0NVquJbwKCAsnNJbwyGLVgmvmdJnm8uSe/RR9xkoOrjkj/smIV4U9YYC+jp+uWtMTf7fg4MeK2irUSckmh9Um+PHwUIxUwW0YCyzZj/COR/NfAtF0l405ZYjgBcduX1/DiWM0eBzo1NLLkp8HICXssV/jlpVoYaQpqh2GiYZNBHn3LnbSikgmy43D30Q77LT3qvopE5z2SIgOjQNXtdaF8u68T5WmdrrR8EiXRjAHvYrWRL4kCAwEAATANBgkqhkiG9w0BAQsFAAOCAQEAV56k2Jm6gAjbq3fAcbzNfaA7RlJFlM+rNneF8fVjUktkYTIs0/DBhnQJuLp5MUpv7GDw28aPWXjiVgA/ImgHaBHqLKLnfAJ/j0NjQOhUJ14CU+H6vKM4XlqriMKAbeEbzJ1nNJXiv5WwhKRZWKvbmwZZFB8z469wZ4cEZngb5xghJvGWZpnLqrm+CY3L2iFahCdCdxhzaBC5PcA7V8RdmbLONaR6uhGLIIkQi304UNh0MPn4x97CTmhu5SvqFBfh1xM0rUY5uPGQFO/AbfL2w8TLBIChYyjWbb2iWmn9wmil9iKeeUVS5xyrfmPOO4OggOg0Kdk9Bysa+rvilsYWqQ==</ds:X509Certificate></ds:X509Data></ds:KeyInfo></ds:Signature><saml:Subject><saml:NameID Format="urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress">carol@example.org</saml:NameID><saml:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer"><saml:SubjectConfirmationData InResponseTo="_req1" NotOnOrAfter="2026-11-30T11:39:32Z" Recipient="https://sp.test/auth/v1/sso/saml/acs"/></saml:SubjectConfirmation></saml:Subject><saml:Conditions NotBefore="2026-11-30T11:34:02Z" NotOnOrAfter="2026-11-30T11:39:32Z"><saml:AudienceRestriction><saml:Audience>https://sp.test/auth/v1/sso/saml/metadata</saml:Audience></saml:AudienceRestriction></saml:Conditions><saml:AuthnStatement AuthnInstant="2026-11-30T11:34:32Z" SessionIndex="_assert1"><saml:AuthnContext><saml:AuthnContextClassRef>urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport</saml:AuthnContextClassRef></saml:AuthnContext></saml:AuthnStatement><saml:AttributeStatement><saml:Attribute Name="mail"><saml:AttributeValue xsi:type="xs:string">carol@example.org</saml:AttributeValue></saml:Attribute><saml:Attribute Name="groups"><saml:AttributeValue xsi:type="xs:string">a</saml:AttributeValue><saml:AttributeValue xsi:type="xs:string">b</saml:AttributeValue></saml:Attribute></saml:AttributeStatement></saml:Assertion></samlp:Response>$fx$),
('resp_comment', $fx$<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol" xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="_resp1" Version="2.0" IssueInstant="2026-11-30T11:34:32Z" Destination="https://sp.test/auth/v1/sso/saml/acs" InResponseTo="_req1"><saml:Issuer>http://127.0.0.1:9/idp</saml:Issuer><samlp:Status><samlp:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"/></samlp:Status><saml:Assertion xmlns:xs="http://www.w3.org/2001/XMLSchema" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" ID="_assert1" Version="2.0" IssueInstant="2026-11-30T11:34:32Z"><saml:Issuer>http://127.0.0.1:9/idp</saml:Issuer><ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignedInfo><ds:CanonicalizationMethod Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/><ds:SignatureMethod Algorithm="http://www.w3.org/2001/04/xmldsig-more#rsa-sha256"/><ds:Reference URI="#_assert1"><ds:Transforms><ds:Transform Algorithm="http://www.w3.org/2000/09/xmldsig#enveloped-signature"/><ds:Transform Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/></ds:Transforms><ds:DigestMethod Algorithm="http://www.w3.org/2001/04/xmlenc#sha256"/><ds:DigestValue>Uymf+qN4g/GzYT/OOlheezptdkSnDOXAa/G9CIZXfcQ=</ds:DigestValue></ds:Reference></ds:SignedInfo><ds:SignatureValue>1tsKMzVnx++794LExA5T6zySglCSZ2oSPHzWCw87k2Ak6ZKg7ZBrPonE+IWUhmMfA+LYze/bLKiLvCWhf9liS8ewTnL/lIiKxPI4y+h2ANwQZEFdzovXR9x8Yty1awEAAHNDLdOwwswg458xxEZX08hXdP0qrbddSnVp3gQ3mw/kgPzHDHALB6e+54FUgQliVS0ealmKoNnITibs9pyK6uR0jFBY4JzI/OwED5bHoo69bXpcSj44DPSHEHnVrRefSFub6bHjP5/s2TJmuPMny4N0DORSOgWZ5WUNK+3LZRrQPbXce0zx5Zg1RXBo9++jwrzzeirX9LwJqFYmv5GfVQ==</ds:SignatureValue><ds:KeyInfo><ds:X509Data><ds:X509Certificate>MIICyjCCAbKgAwIBAgIUFsjPm+VlVfLmOTYS3se+Uuaciv0wDQYJKoZIhvcNAQEL
BQAwHzEdMBsGA1UEAwwUcGdfYXV0aCB0ZXN0IElkUCByc2EwHhcNMjYxMTI5MTEz
NDMyWhcNMjcxMTMwMTEzNDMyWjAfMR0wGwYDVQQDDBRwZ19hdXRoIHRlc3QgSWRQ
IHJzYTCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBAPn+pcoWtzWs4PJl
ZA3hrFIShYvUpSb7BNGqqJeUxUIEbj7nda8ry0/OI1G7yAvXnw83R34dswo4DyCb
h2VWoIugTVgvf1NwmG8KoZ0NVquJbwKCAsnNJbwyGLVgmvmdJnm8uSe/RR9xkoOr
jkj/smIV4U9YYC+jp+uWtMTf7fg4MeK2irUSckmh9Um+PHwUIxUwW0YCyzZj/COR
/NfAtF0l405ZYjgBcduX1/DiWM0eBzo1NLLkp8HICXssV/jlpVoYaQpqh2GiYZNB
Hn3LnbSikgmy43D30Q77LT3qvopE5z2SIgOjQNXtdaF8u68T5WmdrrR8EiXRjAHv
YrWRL4kCAwEAATANBgkqhkiG9w0BAQsFAAOCAQEAV56k2Jm6gAjbq3fAcbzNfaA7
RlJFlM+rNneF8fVjUktkYTIs0/DBhnQJuLp5MUpv7GDw28aPWXjiVgA/ImgHaBHq
LKLnfAJ/j0NjQOhUJ14CU+H6vKM4XlqriMKAbeEbzJ1nNJXiv5WwhKRZWKvbmwZZ
FB8z469wZ4cEZngb5xghJvGWZpnLqrm+CY3L2iFahCdCdxhzaBC5PcA7V8RdmbLO
NaR6uhGLIIkQi304UNh0MPn4x97CTmhu5SvqFBfh1xM0rUY5uPGQFO/AbfL2w8TL
BIChYyjWbb2iWmn9wmil9iKeeUVS5xyrfmPOO4OggOg0Kdk9Bysa+rvilsYWqQ==
</ds:X509Certificate></ds:X509Data></ds:KeyInfo></ds:Signature><saml:Subject><saml:NameID>carol@example.org<!-- injected -->.evil.test</saml:NameID><saml:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer"><saml:SubjectConfirmationData InResponseTo="_req1" NotOnOrAfter="2026-11-30T11:39:32Z" Recipient="https://sp.test/auth/v1/sso/saml/acs"/></saml:SubjectConfirmation></saml:Subject><saml:Conditions NotBefore="2026-11-30T11:34:02Z" NotOnOrAfter="2026-11-30T11:39:32Z"><saml:AudienceRestriction><saml:Audience>https://sp.test/auth/v1/sso/saml/metadata</saml:Audience></saml:AudienceRestriction></saml:Conditions><saml:AuthnStatement AuthnInstant="2026-11-30T11:34:32Z" SessionIndex="_assert1"><saml:AuthnContext><saml:AuthnContextClassRef>urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport</saml:AuthnContextClassRef></saml:AuthnContext></saml:AuthnStatement><saml:AttributeStatement/></saml:Assertion></samlp:Response>$fx$);
-- base64 of a (possibly modified) fixture, wrapped at 76 columns as encode() does
CREATE FUNCTION samltest.b64(x text) RETURNS text LANGUAGE sql AS $$ SELECT encode(convert_to(x, 'UTF8'), 'base64') $$;
CREATE FUNCTION samltest.fx(n text) RETURNS text LANGUAGE sql AS $$ SELECT v FROM samltest.fx WHERE name = n $$;
CREATE FUNCTION samltest.certs(VARIADIC n text[]) RETURNS text[] LANGUAGE sql AS $$
  SELECT array_agg(v ORDER BY array_position(n, name)) FROM samltest.fx WHERE name = ANY (n) $$;
-- verify, returning the error message instead of failing
CREATE FUNCTION samltest.verify(resp text, certs text[], allow_sha1 boolean DEFAULT false, max_size int DEFAULT 262144)
RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
  msg text;
BEGIN
  RETURN auth._saml_verify_response(samltest.b64(resp), certs, allow_sha1, max_size);
EXCEPTION WHEN SQLSTATE 'SAML0' THEN
  GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
  RETURN jsonb_build_object('error', msg);
END $$;

-- ----------------------------------------------------------------
-- IdP metadata
-- ----------------------------------------------------------------
SELECT md - 'certificates' AS metadata, jsonb_array_length(md -> 'certificates') AS certs,
       md -> 'certificates' ->> 0 = samltest.fx('cert_rsa') AS rsa_cert, md -> 'certificates' ->> 1 = samltest.fx('cert_ec') AS ec_cert
  FROM auth._saml_parse_metadata(samltest.fx('metadata')) md;
SELECT auth._saml_parse_metadata('<!DOCTYPE x [<!ENTITY e SYSTEM "file:///etc/passwd">]><x>&e;</x>');
SELECT auth._saml_parse_metadata('<x>');
SELECT auth._saml_parse_metadata('<md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata" entityID="sp"><md:SPSSODescriptor/></md:EntityDescriptor>');
SELECT auth._saml_parse_metadata(replace(samltest.fx('metadata'), '<ds:X509Certificate>MII', '<ds:X509Certificate>xMII'));
SELECT auth._saml_parse_metadata(regexp_replace(samltest.fx('metadata'), '<md:KeyDescriptor.*</md:KeyDescriptor>', ''));

-- ----------------------------------------------------------------
-- responses
-- ----------------------------------------------------------------
-- peek (nothing verified): issuer and InResponseTo
SELECT auth._saml_verify_response(samltest.b64(samltest.fx('resp_rsa')), NULL, false, 262144);
-- assertion signed with RSA-SHA256 (signxml)
SELECT r - 'assertion' AS response, r -> 'assertion' AS assertion
  FROM samltest.verify(samltest.fx('resp_rsa'), samltest.certs('cert_rsa')) r;
-- Response and Assertion signed with ECDSA-SHA256 (r||s); several configured certificates
SELECT r ->> 'response_signed', r ->> 'assertion_signed', r -> 'assertion' ->> 'name_id'
  FROM samltest.verify(samltest.fx('resp_ec_both'), samltest.certs('cert_rsa', 'cert_ec')) r;
-- hand-made signature with InclusiveNamespaces PrefixList="xs"
SELECT r ->> 'assertion_signed', r -> 'assertion' ->> 'name_id'
  FROM samltest.verify(samltest.fx('resp_manual'), samltest.certs('cert_rsa')) r;
-- a comment inside the signed NameID does not truncate it
SELECT position('<!-- injected -->' IN samltest.fx('resp_comment')) > 0 AS has_comment,
       r -> 'assertion' ->> 'name_id' AS name_id
  FROM samltest.verify(samltest.fx('resp_comment'), samltest.certs('cert_rsa')) r;

-- rejected
SELECT samltest.verify(samltest.fx('resp_rsa'), samltest.certs('cert_evil')) AS other_key;
SELECT samltest.verify(samltest.fx('resp_ec_both'), samltest.certs('cert_rsa')) AS ec_without_ec_cert;
SELECT samltest.verify(replace(samltest.fx('resp_rsa'), 'carol@example.org</saml:NameID>', 'mallory@example.org</saml:NameID>'),
                       samltest.certs('cert_rsa')) AS modified_nameid;
SELECT samltest.verify(replace(samltest.fx('resp_rsa'), '<saml:AttributeValue xsi:type="xs:string">a<', '<saml:AttributeValue xsi:type="xs:string">admin<'),
                       samltest.certs('cert_rsa')) AS modified_attribute;
SELECT samltest.verify('<?xml version="1.0"?><!DOCTYPE r [<!ENTITY a "aaaa"><!ENTITY b "&a;&a;&a;&a;">]>' || samltest.fx('resp_rsa'),
                       samltest.certs('cert_rsa')) AS doctype;
SELECT samltest.verify(regexp_replace(samltest.fx('resp_rsa'), '<ds:Signature .*</ds:Signature>', ''),
                       samltest.certs('cert_rsa')) AS unsigned;
SELECT samltest.verify(replace(samltest.fx('resp_rsa'), 'URI="#_assert1"', 'URI="#_resp1"'),
                       samltest.certs('cert_rsa')) AS reference_elsewhere;
SELECT samltest.verify(replace(samltest.fx('resp_rsa'), 'xmldsig-more#rsa-sha256', 'xmldsig-more#rsa-md5'),
                       samltest.certs('cert_rsa')) AS bad_algorithm;
SELECT samltest.verify(replace(samltest.fx('resp_rsa'), 'xml-exc-c14n#"/></ds:Transforms>',
                       'xml-exc-c14n#"/><ds:Transform Algorithm="http://www.w3.org/TR/1999/REC-xpath-19991116"/></ds:Transforms>'),
                       samltest.certs('cert_rsa')) AS xpath_transform;
SELECT samltest.verify(replace(samltest.fx('resp_rsa'), '</ds:SignatureValue>', '</ds:SignatureValue><ds:Object><x/></ds:Object>'),
                       samltest.certs('cert_rsa')) AS signature_object;
SELECT samltest.verify(replace(samltest.fx('resp_rsa'), '<samlp:Status>',
                       '<samlp:Extensions><saml:Assertion ID="_x" Version="2.0"/></samlp:Extensions><samlp:Status>'),
                       samltest.certs('cert_rsa')) AS second_assertion;
SELECT samltest.verify(replace(samltest.fx('resp_rsa'), '<samlp:Status>',
                       '<samlp:Extensions><x ID="_assert1"/></samlp:Extensions><samlp:Status>'),
                       samltest.certs('cert_rsa')) AS duplicate_id;
SELECT samltest.verify(regexp_replace(samltest.fx('resp_rsa'), '<saml:Assertion .*</saml:Assertion>',
                       '<saml:EncryptedAssertion><x/></saml:EncryptedAssertion>'),
                       samltest.certs('cert_rsa')) AS encrypted;
SELECT samltest.verify(replace(samltest.fx('resp_rsa'), 'status:Success', 'status:Requester'), samltest.certs('cert_rsa')) AS failed_status;
SELECT samltest.verify(samltest.fx('resp_rsa'), samltest.certs('cert_rsa'), false, 1000) AS too_large;
SELECT auth._saml_verify_response('not base64!', ARRAY[samltest.fx('cert_rsa')], false, 262144);
SELECT auth._saml_verify_response(samltest.b64('<a/>'), ARRAY[samltest.fx('cert_rsa')], false, 262144);
SELECT auth._saml_verify_response(samltest.b64(samltest.fx('resp_rsa')), ARRAY['bm90IGEgY2VydA=='], false, 262144);

-- ----------------------------------------------------------------
-- HTTP API (SAML on)
-- ----------------------------------------------------------------
SET ROLE auth_admin;
SELECT status, headers ->> 'Content-Type', body #>> '{}' FROM auth.http_request('GET', '/sso/saml/metadata', '{}', '{}', NULL, NULL);
SELECT status, body ->> 'error_code' FROM samltest.call('GET', '/admin/sso/providers', '{}', NULL, 'anon');
SELECT status, body FROM samltest.call('GET', '/admin/sso/providers', '{}', NULL, 'service');
SELECT status, body -> 'saml' ->> 'entity_id', body -> 'domains' -> 0 ->> 'domain', body -> 'saml' -> 'attribute_mapping'
  FROM samltest.call('POST', '/admin/sso/providers', '{}',
       jsonb_build_object('type', 'saml', 'metadata_xml', samltest.fx('metadata'), 'domains', jsonb_build_array('Example.org'),
                          'attribute_mapping', '{"keys": {"email": {"name": "mail"}}}'::jsonb)::text, 'service');
SELECT status, body ->> 'error_code' FROM samltest.call('POST', '/admin/sso/providers', '{}',
       jsonb_build_object('type', 'saml', 'metadata_xml', samltest.fx('metadata'))::text, 'service');
SELECT status, body ->> 'error_code', body ->> 'msg' FROM samltest.call('POST', '/admin/sso/providers', '{}',
       '{"type": "saml", "metadata_url": "http://idp.example.com/metadata"}', 'service');
SELECT status, body ->> 'error_code', body ->> 'msg' FROM samltest.call('POST', '/sso', '{}', '{"domain": "nowhere.test"}');
SELECT status, body ->> 'error_code', body ->> 'msg' FROM samltest.call('POST', '/sso', '{}', '{"domain": "a.test", "provider_id": "x"}');
-- start: an AuthnRequest for the IdP's HTTP-Redirect endpoint
SELECT status, split_part(body ->> 'url', '?', 1) AS idp, body ->> 'url' ~ '[?&]SAMLRequest=[^&]+&RelayState=[0-9a-f-]{36}$' AS query
  FROM samltest.call('POST', '/sso', '{}', '{"domain": "EXAMPLE.org", "redirect_to": "https://app.example.com/cb", "skip_http_redirect": true}');
SELECT status, headers ->> 'Location' ~ '^http://127\.0\.0\.1:9/sso\?SAMLRequest=' AS redirect
  FROM samltest.call('POST', '/sso', '{}', '{"domain": "example.org", "redirect_to": "https://evil.test/"}');
SELECT r.redirect_to, r.flow_state_id IS NULL AS implicit, r.request_id ~ '^_[0-9a-f]{40}$' AS request_id
  FROM auth.saml_relay_states r ORDER BY r.created_at, r.redirect_to;
-- ACS: answers to unknown requests, unsolicited responses, form parsing
SELECT status, body ->> 'error_code' FROM samltest.call('POST', '/sso/saml/acs', '{}',
       'SAMLResponse=' || auth._urlencode(samltest.b64(samltest.fx('resp_rsa'))), 'anon', 'application/x-www-form-urlencoded');
SELECT status, body ->> 'error_code', body ->> 'msg' FROM samltest.call('POST', '/sso/saml/acs', '{}',
       'SAMLResponse=' || auth._urlencode(samltest.b64(replace(samltest.fx('resp_rsa'), ' InResponseTo="_req1"', '')))
       || '&RelayState=https%3A%2F%2Fapp.example.com%2F', 'anon', 'application/x-www-form-urlencoded');
SELECT status, body ->> 'error_code' FROM samltest.call('POST', '/sso/saml/acs', '{}', 'RelayState=x', 'anon', 'application/x-www-form-urlencoded');
SELECT status, body ->> 'error_code' FROM samltest.call('POST', '/sso/saml/acs', '{}', 'SAMLResponse=%FF', 'anon', 'application/x-www-form-urlencoded');
SELECT status, body ->> 'error_code' FROM samltest.call('POST', '/sso/saml/acs', '{}',
       'SAMLResponse=' || repeat('A', 270000), 'anon', 'application/x-www-form-urlencoded');
-- delete
SELECT status, body -> 'domains' -> 0 ->> 'domain' FROM samltest.call('DELETE', '/admin/sso/providers/' || (SELECT id FROM auth.sso_providers), '{}', NULL, 'service');
SELECT count(*) FROM auth.saml_relay_states;
RESET ROLE;

DROP SCHEMA samltest CASCADE;
DROP EXTENSION pg_auth;
