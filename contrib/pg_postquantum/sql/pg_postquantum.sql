CREATE EXTENSION pg_postquantum;
SELECT pq_available();

-- key sizes (FIPS 203 / 204; hybrid adds 32 bytes of X25519)
SELECT a, length(public_key) AS pub, length(private_key) AS priv
FROM unnest(ARRAY['X25519-ML-KEM-768', 'ML-KEM-512', 'ML-KEM-768', 'ML-KEM-1024']) a,
     LATERAL pq_kem_keypair(a);
SELECT a, length(public_key) AS pub, length(private_key) AS priv
FROM unnest(ARRAY['ML-DSA-44', 'ML-DSA-65', 'ML-DSA-87']) a,
     LATERAL pq_sign_keypair(a);

-- KEM round trip, every algorithm
-- (LATERAL, not (f()).*, which would call the function once per column)
CREATE TEMP TABLE k AS
SELECT a, kp.* FROM
  unnest(ARRAY['X25519-ML-KEM-768', 'ML-KEM-512', 'ML-KEM-768', 'ML-KEM-1024']) a,
  LATERAL pq_kem_keypair(a) kp;
SELECT a, length(e.ciphertext) AS ct, length(e.shared_secret) AS ss,
       pq_kem_decapsulate(private_key, e.ciphertext, a) = e.shared_secret AS match,
       pq_public_key(private_key, a) = public_key AS pub_derived
FROM k, LATERAL pq_kem_encapsulate(public_key, a) e ORDER BY a;
-- a different private key gives a different (implicitly rejected) secret
SELECT pq_kem_decapsulate(o.private_key, e.ciphertext, 'ML-KEM-768') <> e.shared_secret AS rejected
FROM k, LATERAL pq_kem_encapsulate(k.public_key, 'ML-KEM-768') e,
     LATERAL pq_kem_keypair('ML-KEM-768') o
WHERE k.a = 'ML-KEM-768';

-- signatures
CREATE TEMP TABLE s AS
SELECT a, kp.* FROM unnest(ARRAY['ML-DSA-44', 'ML-DSA-65', 'ML-DSA-87']) a,
  LATERAL pq_sign_keypair(a) kp;
SELECT a, length(sig) AS siglen,
       pq_verify('hello', sig, public_key, a) AS good,
       pq_verify('hellp', sig, public_key, a) AS wrong_message,
       pq_verify('hello', set_byte(sig, 7, get_byte(sig, 7) # 1), public_key, a) AS tampered,
       pq_verify('hello', '\x00', public_key, a) AS short_sig
FROM s, LATERAL pq_sign('hello', private_key, a) sig ORDER BY a;
SELECT pq_verify('m', pq_sign('m', s.private_key), s.public_key) AS default_alg
FROM s WHERE a = 'ML-DSA-65';

-- encryption: hybrid default, pure ML-KEM keys too
SELECT a, pq_decrypt_text(pq_encrypt('secret ' || a, public_key), private_key) AS plain,
       length(pq_encrypt('', public_key)) AS empty_len,
       pq_decrypt(pq_encrypt(''::bytea, public_key), private_key) = '' AS empty_ok,
       pq_encrypt('x', public_key) <> pq_encrypt('x', public_key) AS randomized
FROM k WHERE a <> 'ML-KEM-512' ORDER BY a;
SELECT length(pq_decrypt(pq_encrypt(convert_to(repeat('z', 100000), 'UTF8'), public_key),
                         private_key)) AS big
FROM k WHERE a = 'X25519-ML-KEM-768';

-- failures
SELECT pq_decrypt(pq_encrypt('x', k1.public_key), o.private_key)
FROM k k1, LATERAL pq_kem_keypair() o WHERE k1.a = 'X25519-ML-KEM-768';
SELECT pq_decrypt(set_byte(c, length(c) - 20, get_byte(c, length(c) - 20) # 1), private_key)
FROM k, LATERAL pq_encrypt('tamper me', public_key) c WHERE a = 'X25519-ML-KEM-768';
SELECT pq_decrypt(set_byte(c, 100, get_byte(c, 100) # 1), private_key)
FROM k, LATERAL pq_encrypt('tamper header', public_key) c WHERE a = 'X25519-ML-KEM-768';
SELECT pq_decrypt('\x504b', private_key) FROM k WHERE a = 'ML-KEM-768';
SELECT pq_decrypt(substr(pq_encrypt('x', public_key), 1, 40), private_key) FROM k WHERE a = 'ML-KEM-768';
SELECT pq_encrypt('x', '\x0102'::bytea);
SELECT pq_encrypt('x', public_key) FROM k WHERE a = 'ML-KEM-512';
SELECT pq_kem_keypair('ML-DSA-65');
SELECT pq_sign_keypair('RSA');
SELECT pq_kem_encapsulate('\x01', 'ML-KEM-768');
SELECT pq_sign('m', '\x01');
SELECT pq_decrypt(pq_encrypt('x', k1.public_key), k2.private_key)
FROM k k1, k k2 WHERE k1.a = 'ML-KEM-768' AND k2.a = 'ML-KEM-1024';
