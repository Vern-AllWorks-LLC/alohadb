/* contrib/pg_postquantum/pg_postquantum--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION pg_postquantum" to load this file. \quit

CREATE FUNCTION pq_available()
RETURNS boolean
AS 'MODULE_PATHNAME', 'pq_available'
LANGUAGE C STRICT STABLE PARALLEL SAFE;

COMMENT ON FUNCTION pq_available() IS
  'true when the server''s OpenSSL provides ML-KEM and ML-DSA';

-- Key encapsulation (FIPS 203 ML-KEM; X25519-ML-KEM-768 = hybrid)
CREATE FUNCTION pq_kem_keypair(algorithm text DEFAULT 'X25519-ML-KEM-768',
                               OUT public_key bytea, OUT private_key bytea)
AS 'MODULE_PATHNAME', 'pq_kem_keypair'
LANGUAGE C STRICT VOLATILE PARALLEL SAFE;

CREATE FUNCTION pq_kem_encapsulate(public_key bytea,
                                   algorithm text DEFAULT 'X25519-ML-KEM-768',
                                   OUT ciphertext bytea, OUT shared_secret bytea)
AS 'MODULE_PATHNAME', 'pq_kem_encapsulate'
LANGUAGE C STRICT VOLATILE PARALLEL SAFE;

CREATE FUNCTION pq_kem_decapsulate(private_key bytea, ciphertext bytea,
                                   algorithm text DEFAULT 'X25519-ML-KEM-768')
RETURNS bytea
AS 'MODULE_PATHNAME', 'pq_kem_decapsulate'
LANGUAGE C STRICT IMMUTABLE PARALLEL SAFE;

-- Signatures (FIPS 204 ML-DSA, hedged/randomized signing)
CREATE FUNCTION pq_sign_keypair(algorithm text DEFAULT 'ML-DSA-65',
                                OUT public_key bytea, OUT private_key bytea)
AS 'MODULE_PATHNAME', 'pq_sign_keypair'
LANGUAGE C STRICT VOLATILE PARALLEL SAFE;

CREATE FUNCTION pq_sign(message bytea, private_key bytea,
                        algorithm text DEFAULT 'ML-DSA-65')
RETURNS bytea
AS 'MODULE_PATHNAME', 'pq_sign'
LANGUAGE C STRICT VOLATILE PARALLEL SAFE;

CREATE FUNCTION pq_verify(message bytea, signature bytea, public_key bytea,
                          algorithm text DEFAULT 'ML-DSA-65')
RETURNS boolean
AS 'MODULE_PATHNAME', 'pq_verify'
LANGUAGE C STRICT IMMUTABLE PARALLEL SAFE;

CREATE FUNCTION pq_public_key(private_key bytea, algorithm text)
RETURNS bytea
AS 'MODULE_PATHNAME', 'pq_public_key'
LANGUAGE C STRICT IMMUTABLE PARALLEL SAFE;

-- Public-key encryption of data (KEM + AES-256-GCM); the scheme follows
-- from the key made by pq_kem_keypair (hybrid by default).
CREATE FUNCTION pq_encrypt(data bytea, public_key bytea)
RETURNS bytea
AS 'MODULE_PATHNAME', 'pq_encrypt'
LANGUAGE C STRICT VOLATILE PARALLEL SAFE;

CREATE FUNCTION pq_decrypt(data bytea, private_key bytea)
RETURNS bytea
AS 'MODULE_PATHNAME', 'pq_decrypt'
LANGUAGE C STRICT IMMUTABLE PARALLEL SAFE;

CREATE FUNCTION pq_encrypt(data text, public_key bytea)
RETURNS bytea
AS 'SELECT pq_encrypt(convert_to($1, ''UTF8''), $2)'
LANGUAGE SQL STRICT VOLATILE PARALLEL SAFE;

CREATE FUNCTION pq_decrypt_text(data bytea, private_key bytea)
RETURNS text
AS 'SELECT convert_from(pq_decrypt($1, $2), ''UTF8'')'
LANGUAGE SQL STRICT IMMUTABLE PARALLEL SAFE;

