-- pg_auth: the C parts of WebAuthn MFA (CBOR decoder, attestation and
-- assertion verification) with fixed vectors made by the software
-- authenticator of test/mfa_helpers.mjs (rp id example.com), and the SMS /
-- MFA settings checks.  The ceremonies themselves are tested end to end by
-- test/e2e_mfa.mjs.
SET client_min_messages = warning;
CREATE EXTENSION pg_auth CASCADE;
RESET client_min_messages;
SELECT auth._have_webauthn();

-- ----------------------------------------------------------------
-- CBOR (RFC 8949): valid items
-- ----------------------------------------------------------------
SELECT x, auth._cbor_diag(x) FROM unnest(ARRAY[
  '\x00', '\x17', '\x1818', '\x190100', '\x1a00010000', '\x1b7fffffffffffffff',
  '\x20', '\x3b7fffffffffffffff', '\x40', '\x43010203', '\x60', '\x6461626364', '\x63c3a978',
  '\x80', '\x83010203', '\xa0', '\xa201020304', '\xa26161016162820203', '\xa3012603272001',
  '\xf4', '\xf5', '\xf6', '\xf7', '\xf93c00', '\xfa47c35000', '\xfb3ff199999999999a',
  '\x8181818181818181818181818181818100'
]::bytea[]) x;

-- rejected: indefinite lengths, tags, reserved and simple values, overflow,
-- truncation, trailing bytes, duplicate or non-int/text keys, bad UTF-8,
-- nesting deeper than 16
SELECT auth._cbor_diag('\x9f01ff');
SELECT auth._cbor_diag('\xbf616101ff');
SELECT auth._cbor_diag('\x5f4101ff');
SELECT auth._cbor_diag('\x7f6161ff');
SELECT auth._cbor_diag('\xc11a514b67b0');
SELECT auth._cbor_diag('\x1c');
SELECT auth._cbor_diag('\xf8ff');
SELECT auth._cbor_diag('\xff');
SELECT auth._cbor_diag('\x1bffffffffffffffff');
SELECT auth._cbor_diag('\x3b8000000000000000');
SELECT auth._cbor_diag('\x1a0001');
SELECT auth._cbor_diag('\x44010203');
SELECT auth._cbor_diag('\x830102');
SELECT auth._cbor_diag('\x9bffffffffffffffff00');
SELECT auth._cbor_diag('\xbaffffffff00');
SELECT auth._cbor_diag('\x0000');
SELECT auth._cbor_diag('\xa2616101616102');
SELECT auth._cbor_diag('\xa201010102');
SELECT auth._cbor_diag('\xa1410101');
SELECT auth._cbor_diag('\xa1f401');
SELECT auth._cbor_diag('\x62c328');
SELECT auth._cbor_diag('\x6100');
SELECT auth._cbor_diag('\x818181818181818181818181818181818100');
SELECT auth._cbor_diag('');
-- more than 4096 items
SELECT auth._cbor_diag('\x9a00001001'::bytea || pg_catalog.decode(repeat('00', 4097), 'hex'));
SELECT length(auth._cbor_diag('\x9a00000fff'::bytea || pg_catalog.decode(repeat('00', 4095), 'hex')));

-- fuzz: random byte strings never fail other than with SQLSTATE 28000
DO $$
DECLARE
  ok int := 0;
  bad int := 0;
  b bytea;
BEGIN
  PERFORM pg_catalog.setseed(0.25);
  FOR i IN 1 .. 20000 LOOP
    SELECT pg_catalog.decode(COALESCE(pg_catalog.string_agg(pg_catalog.lpad(pg_catalog.to_hex(
             CASE WHEN pg_catalog.random() < 0.3 THEN (ARRAY[0, 24, 25, 26, 27, 31, 64, 96, 128, 159, 160, 191, 192, 247, 255])
                                                      [1 + pg_catalog.floor(pg_catalog.random() * 15)::int]
                  ELSE pg_catalog.floor(pg_catalog.random() * 256)::int END), 2, '0'), ''), ''), 'hex')
      INTO b FROM pg_catalog.generate_series(1, 1 + pg_catalog.floor(pg_catalog.random() * 24)::int);
    BEGIN
      PERFORM auth._cbor_diag(b);
      ok := ok + 1;
    EXCEPTION WHEN invalid_authorization_specification THEN
      bad := bad + 1;
    END;
  END LOOP;
  RAISE NOTICE 'cbor fuzz: % inputs, all handled', ok + bad;
END $$;


-- ----------------------------------------------------------------
-- WebAuthn vectors: ES256 packed self attestation, EdDSA none, RS256
-- packed full attestation (x5c, not chained to a trust store)
-- ----------------------------------------------------------------
CREATE TEMP TABLE vec (alg text, fmt text, att bytea, cdh bytea, cred_id bytea, ad bytea, acdh bytea, sig bytea);
INSERT INTO vec VALUES ('ES256', 'packed-self',
  '\xa363666d74667061636b65646761747453746d74a263616c67266373696758473045022100ffe7dd60d292594f6ffca4bfdbcc6fe2d20abc34022b5ce3cc5a8ca5bc6bc88d02202ea07e4bc5b53a9db5d916ffe0e20352f374d4e17d3365be121d14646ca961c968617574684461746158a4a379a6f6eeafb9a55e378c118034e2751e682fab9f2d30ab13d2125586ce194745000000006f1dd013e3fd122c21aee1f448227d00002000f43a17a015a90472bcca2bf5facecd2bb99c5fb17c3e62face6ec7afc24d15a5010203262001215820e0206fcbb35faefd905352013cd23ba7d817dd48bc1cdacec141c340a2bbd10622582003fcea765dbe41c57603eef3a8255d59c4aa59d8d68a5b305896c10e031f1f29'::bytea,
  '\x26c21243b29b673ec41d76ed086acff52c0616d138b57be0c66bc9b4977719c2'::bytea,
  '\x00f43a17a015a90472bcca2bf5facecd2bb99c5fb17c3e62face6ec7afc24d15'::bytea,
  '\xa379a6f6eeafb9a55e378c118034e2751e682fab9f2d30ab13d2125586ce19470500000001'::bytea,
  '\xc24fc9b359aa92ad11f7574bc9e07b26e1c0de86ee6f3f860e3a0b492ee3cfc5'::bytea,
  '\x3045022045e47d4bfd048f190af8aadbb9070ab9f7280f575027a8ff9595b70a17aa8a1e0221009f6c183b624dc0a245df852e00f1660e48aa1e90203eedc67242f1f0ca36df3a'::bytea);
INSERT INTO vec VALUES ('EdDSA', 'none',
  '\xa363666d74646e6f6e656761747453746d74a06861757468446174615881a379a6f6eeafb9a55e378c118034e2751e682fab9f2d30ab13d2125586ce194745000000001f4c96df04bafed6298dbb88380d95990020167b20b5a13070a2e3f999f145296d8e4b8fc915250b6f8d13e825ac2d893eaaa40101032720062158200f14ea1144e18bb6907e586e521ffe91a1e578a6180377e778182180471cd4b2'::bytea,
  '\xe134f88e762f274b71229955058a1e20dfa3a816c0463d04aee9fade86c60412'::bytea,
  '\x167b20b5a13070a2e3f999f145296d8e4b8fc915250b6f8d13e825ac2d893eaa'::bytea,
  '\xa379a6f6eeafb9a55e378c118034e2751e682fab9f2d30ab13d2125586ce19470500000001'::bytea,
  '\xd9d7d6a7730b8521f8eddad3039b163d563368b3f1866b216fd919a52ad61924'::bytea,
  '\x86587da62253c71e4329c8269a2165999c69a4d48fddaaf795035aa86fd6171b3dcdc333d479c7450cb119e80039f3e8a0aab782b925d8152de9a5d7f72c7f00'::bytea);
INSERT INTO vec VALUES ('RS256', 'packed',
  '\xa363666d74667061636b65646761747453746d74a363616c67266373696758473045022100b0ea0a37b9409ac2c06a44aa3984f37020b62eb6c3c781ae2738aba04bd8085802200d954bc523ed9ff9a4dec8fcecc736b94d89ca334f1249e0653ba7e5bfdf7c9263783563815901d9308201d53082017ba0030201020208016a431f3e4513b2300a06082a8648ce3d040302304a310b3009060355040613025553311c301a060355040a0c13536f66742041757468656e74696361746f7273310b3009060355040b0c0243413110300e06035504030c07536f6674204341301e170d3236313132393030303030305a170d3237313133303030303030305a3062310b3009060355040613025553311c301a060355040a0c13536f66742041757468656e74696361746f727331223020060355040b0c1941757468656e74696361746f72204174746573746174696f6e3111300f06035504030c08536f6674204b65793059301306072a8648ce3d020106082a8648ce3d03010703420004b1f8a3d8bb9f4aa750e12242d8254f9a1b944b7b0769a8839521c413062f1c9ffa62d6a68206d200b0e263a555acc1f8b510f77e40313b8bcd7f452afb9328a7a3333031300c0603551d130101ff040230003021060b2b0601040182e51c01010404120410678596f11625aeed8e727d62e50f9c2e300a06082a8648ce3d0403020348003045022004b465013d0d3e08ad0e7f21edad041e217510635f61b6ae7cd3019f27ec9541022100cfa377be0ad91994024ccb8dcf8796f1c7653e57bf31d23c11bb7716bf3669c6686175746844617461590167a379a6f6eeafb9a55e378c118034e2751e682fab9f2d30ab13d2125586ce19474500000000678596f11625aeed8e727d62e50f9c2e0020933ebd721b3a4ac83a94f60e1d54b3b6fcaa8cb239ffa003789eeb04f3daa29ba401030339010020590100b75ec30007096311572c153ab6231af0017496e9d40f0250d3acd75884cca2deb164e1c76df8505c214debafbcb54bdca54212914cf0a02e21d631633399e5580d793bedddf262cad33f2776e083e509c57a7d430080587312e2051725971cc5959073a743da435c8369bfebbfa491f810e48ba89e275ebae934ed00892f6711a17ff13e21676ec2d7771a0411ef08df0c9a80fdae7e1b08beb85c918ed341350ecc6351f460a8f461177db0abd0cd00123a240e1de0e152a49829c275c485e3a358a56feef674305bf4ce7cae9e701ee55a46a8e2c33f48bd14e39e0de90faa5eff2a8f80e1fb3f1cc01414b6db5702b776214d93d03201bbf912759cbbc0832143010001'::bytea,
  '\xa19391bec09895b62bb37cdd45ac1efe3977ed0dfdb6024f84f1986f5096e4bd'::bytea,
  '\x933ebd721b3a4ac83a94f60e1d54b3b6fcaa8cb239ffa003789eeb04f3daa29b'::bytea,
  '\xa379a6f6eeafb9a55e378c118034e2751e682fab9f2d30ab13d2125586ce19470500000001'::bytea,
  '\xa7e59561c429f95708504439942f11a5f434c3f3c03c4754f4850d21aee0c7bd'::bytea,
  '\x8d2d4c941faac77791f6b1a9061a6ab721c638c11b179662874c026626141eebb71efd15daf695ad36c31fa10e3dbe47b49602af901ad9fc284ba0c0b9ee95b23fc4367e74930d5852420284da2ea912d1c4dbfde8aebb5afa28108e8ac7a7c03c76cc770026ac643339b8e7eac53b7b79e6b5783e7468551bc7d0b7ab11ccb1e1c5b3b7c9c329bf4f92c4f6cf63caaaa1fc66a3a86d0cc9d07cd7548a89b57bb9a1656aa8a888a1b7fe3eeea460b44aca2de2425dc36b4267aad86cdae64cd93967340239eaf30d14c087bee6d388ae91ef3c1060142f5161adafd525de8a885fe131ab571b641f63d54b412f5466cd64638d86b1f4cfade5e9ba9003ed0578'::bytea);

CREATE TEMP TABLE reg AS
SELECT v.alg AS name, a.* FROM vec v, auth._webauthn_attestation(v.att, v.cdh, 'example.com', true) a;
SELECT name, r.credential_id = v.cred_id AS cred_id_ok, length(public_key) AS spki_len, r.alg, sign_count,
       r.fmt, attestation_type, flags
  FROM reg r JOIN vec v ON v.alg = r.name ORDER BY name;
-- assertions with the registered keys
SELECT v.alg, a.*
  FROM vec v JOIN reg r ON r.name = v.alg,
       auth._webauthn_assertion(v.ad, v.acdh, v.sig, 'example.com', true, r.public_key, r.alg) a ORDER BY 1;

-- registration failures
SELECT auth._webauthn_attestation(att, cdh, 'example.org', false) FROM vec WHERE alg = 'ES256';
SELECT auth._webauthn_attestation(att, sha256('other'), 'example.com', false) FROM vec WHERE alg = 'ES256';
SELECT auth._webauthn_attestation(att, sha256('other'), 'example.com', false) FROM vec WHERE alg = 'RS256';
SELECT auth._webauthn_attestation(att, '\x00', 'example.com', false) FROM vec WHERE alg = 'ES256';
SELECT auth._webauthn_attestation(att || '\x00', cdh, 'example.com', false) FROM vec WHERE alg = 'ES256';
SELECT auth._webauthn_attestation(substr(att, 1, 100), cdh, 'example.com', false) FROM vec WHERE alg = 'ES256';
SELECT auth._webauthn_attestation(pg_catalog.decode(repeat('00', 70000), 'hex'), cdh, 'example.com', false) FROM vec WHERE alg = 'ES256';
SELECT auth._webauthn_attestation(NULL, cdh, 'example.com', false) FROM vec WHERE alg = 'ES256';
SELECT auth._webauthn_attestation(att, cdh, '', false) FROM vec WHERE alg = 'ES256';
-- every single-bit flip of the ES256 attestation object is rejected
-- (packed self attestation signs the whole authenticator data)
DO $$
DECLARE
  v vec;
  b bytea;
  accepted int := 0;
BEGIN
  SELECT * INTO v FROM vec WHERE alg = 'ES256';
  FOR i IN 0 .. pg_catalog.length(v.att) - 1 LOOP
    b := pg_catalog.set_byte(v.att, i, pg_catalog.get_byte(v.att, i) # (1 << (i % 8)));
    BEGIN
      PERFORM auth._webauthn_attestation(b, v.cdh, 'example.com', false);
      accepted := accepted + 1;
    EXCEPTION WHEN invalid_authorization_specification THEN
      NULL;
    END;
  END LOOP;
  RAISE NOTICE 'bit flips accepted: %', accepted;
END $$;

-- assertion failures
SELECT auth._webauthn_assertion(v.ad, v.acdh, v.sig, 'example.org', false, r.public_key, r.alg)
  FROM vec v JOIN reg r ON r.name = v.alg WHERE v.alg = 'ES256';
SELECT auth._webauthn_assertion(v.ad, v.cdh, v.sig, 'example.com', false, r.public_key, r.alg)
  FROM vec v JOIN reg r ON r.name = v.alg WHERE v.alg = 'EdDSA';
SELECT auth._webauthn_assertion(v.ad, v.acdh, substr(v.sig, 1, 20), 'example.com', false, r.public_key, r.alg)
  FROM vec v JOIN reg r ON r.name = v.alg WHERE v.alg = 'RS256';
SELECT auth._webauthn_assertion(v.ad, v.acdh, v.sig, 'example.com', false, r.public_key, -8)
  FROM vec v JOIN reg r ON r.name = v.alg WHERE v.alg = 'ES256';
SELECT auth._webauthn_assertion(v.ad, v.acdh, v.sig, 'example.com', false, '\x3000', r.alg)
  FROM vec v JOIN reg r ON r.name = v.alg WHERE v.alg = 'ES256';
-- UP flag cleared / BS without BE / trailing bytes / attested data in an assertion
SELECT auth._webauthn_assertion(set_byte(v.ad, 32, 4), v.acdh, v.sig, 'example.com', false, r.public_key, r.alg)
  FROM vec v JOIN reg r ON r.name = v.alg WHERE v.alg = 'ES256';
SELECT auth._webauthn_assertion(set_byte(v.ad, 32, 1), v.acdh, v.sig, 'example.com', true, r.public_key, r.alg)
  FROM vec v JOIN reg r ON r.name = v.alg WHERE v.alg = 'ES256';
SELECT auth._webauthn_assertion(set_byte(v.ad, 32, 21), v.acdh, v.sig, 'example.com', false, r.public_key, r.alg)
  FROM vec v JOIN reg r ON r.name = v.alg WHERE v.alg = 'ES256';
SELECT auth._webauthn_assertion(v.ad || '\x00', v.acdh, v.sig, 'example.com', false, r.public_key, r.alg)
  FROM vec v JOIN reg r ON r.name = v.alg WHERE v.alg = 'ES256';
SELECT auth._webauthn_assertion(set_byte(v.ad, 32, 69), v.acdh, v.sig, 'example.com', false, r.public_key, r.alg)
  FROM vec v JOIN reg r ON r.name = v.alg WHERE v.alg = 'ES256';

-- ----------------------------------------------------------------
-- settings
-- ----------------------------------------------------------------
SELECT auth.configure('sms_provider', 'pigeon');
SELECT auth.configure('sms_provider_url', 'gopher://x');
SELECT auth.configure('sms_webhook_secret', 'not base64!');
SELECT auth.configure('mfa_webauthn_user_verification', 'sometimes');
SELECT auth.configure('mfa_webauthn_attestation', 'enterprise');
SELECT auth.configure('mfa_webauthn_rp_id', 'https://example.com');
SELECT auth.configure('mfa_webauthn_rp_origins', 'https://example.com/path');
SELECT auth.configure('mfa_phone_enroll_enabled', 'perhaps');
SELECT auth.configure('sms_provider', 'vonage'), auth.configure('sms_vonage_api_secret', 's3cret'),
       auth.configure('mfa_webauthn_rp_id', 'example.com'),
       auth.configure('mfa_webauthn_rp_origins', 'https://example.com, https://app.example.com:8443, https://evil.net');
SELECT key, value FROM auth.settings() WHERE key IN ('sms_provider', 'sms_vonage_api_secret', 'sms_twilio_auth_token');
-- origins outside the RP ID are dropped
SELECT auth._webauthn_rp();
SELECT auth._mfa_amr('phone'), auth._mfa_amr('webauthn'), auth._mfa_amr('totp');

DROP EXTENSION pg_auth;
