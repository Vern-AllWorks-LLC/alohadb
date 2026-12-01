-- pg_restapi: RS256 / ES256 tokens checked with JSON Web Key Sets
-- (pg_restapi_jwt_verify_jwks; pg_restapi.jwt_jwks itself is tested end to
-- end by test_jwks_http.py).  Without OpenSSL the expected output is
-- pg_restapi_jwks_1.out.
CREATE EXTENSION pg_restapi;
-- Public test keys (RSA 2048 "r1", P-256 "e1"); the tokens were made with
-- openssl and carry no exp, so they stay valid.
\set jwks '{"keys":[{"kty":"RSA","kid":"r1","n":"m5C7mqsTqoGnaDIfqQaHqryf2DbT2suFDeXusmke5AQ4D6-df9aI6DM0UVdxBOJQnSS_8_Yyb2G89khM5C2odszc6n2zn419g8AlBPYK40IW5_c1ys5jJS3VC6l36AN8QJ79Dtme5HaxS6SoCFV9HmHMcCXVxU7wZruQLrY12JIWz1K8y1Cw0z5dXWaL0qXONtOjrMdydqSMsS6GUXBX8slvDTKmWeNGwCYxOKRkFTqxtrnvpdYyU-K448GTfIf2gpXKeoyxCUXa7Gt1cf4uqMDQ5rSLKjmWDiEWJCmNqpi4bxMxGyG-BV_cuoX7jy3FRNcBw1BG1BIgldRkAP5KJQ","e":"AQAB"},{"kty":"EC","crv":"P-256","kid":"e1","x":"Oae3B-arCVc_xZsJCGXkIBPxIOT99btieh3Sycp6QYU","y":"1moHhzFtfGQjkrmNXLiTE86zIoLxzlAlUKW0AnlaYhU"}]}'
\set rs 'eyJhbGciOiJSUzI1NiIsImtpZCI6InIxIn0.eyJpc3MiOiJodHRwczovL2lkcC50ZXN0Iiwic3ViIjoidTQyIiwiYXVkIjoiYXBwIn0.Ol06LsLu3ib2wD1-1t8hdi5nk_iIoM2j-UugjfrFaDGuKmfB8dGCZUjkBqQLqz8WbtiPMewgLTeSdQJzhtmHWyL3wWFH5-cqOfiqx9Fzc-1d5N_dr2S_CsrV0Wfwaj-v_dBxi5QFvWkjIFuOavB5x71aFsLZbq_yE-vwrzLwPkKUsQ-27SxmgKZKhPi3x4IursNk0xFuutPE8R9BlAL16K88vB502u2Twsnx2CyBFQv3uteUmFa0MCqCM02UHsyvkK_hcsxmWdEChqbUR8COZ93IcQyBAlrf0hDt1J8z0MDup49p7r2o4SSpfYjD-72-nzXB5jb1VomL2lT-kNHE6A'
\set es 'eyJhbGciOiJFUzI1NiIsImtpZCI6ImUxIn0.eyJpc3MiOiJodHRwczovL2lkcC50ZXN0Iiwic3ViIjoidTQyIiwiYXVkIjoiYXBwIn0.eoTsnPXIDhW19wnvNggN1jlsYPZ74EmOnb3FoayGrAZ5Q1PDtRtRNmfCupOQ-GY_57VGjx7upVyamXfzP_Xvmw'
\set other 'eyJhbGciOiJSUzI1NiIsImtpZCI6InIxIn0.eyJpc3MiOiJodHRwczovL2lkcC50ZXN0Iiwic3ViIjoidTQyIiwiYXVkIjoiYXBwIn0.cwA4ud1wRjmV-XU1bYcmX9aSPfJtxR7S_Ow8FMIok7XtclvFR87Bg_2Vxd-O3zIsGCZ3RDKG6IJIhMsZAvZBPnR34FxDfDFrOdKzTDQ-L7ebW4tYrqszHK1IsBFHTz7T2yxGc0GlvLWEaSFMhACeCZ1BjD6-mwY0qmXNu-4BApRHo0ufhPV9Np0vzXgFx4Q9yVIoDCw6r1HMt_Ed8pFQmSXtoUjX3dvxEYHeM1EJLkO4qal6iBAuYrsmCRCx7MZWMKilYsOQMvrUraUMAbyNIqaBp6HlIjJhtp86kCepsQWSA77bs2slnyqTdC0_SPYt4ElC27WvCQ4U9nQDWPNJRQ'
\set expired 'eyJhbGciOiJSUzI1NiIsImtpZCI6InIxIn0.eyJpc3MiOiJodHRwczovL2lkcC50ZXN0Iiwic3ViIjoidTQyIiwiYXVkIjoiYXBwIiwiZXhwIjoxMDAwfQ.UnOrQJjWhYk55EsK0hMT-RCvkxyXNrAhWmeNidEcSea8xKLdad0gDQ-Gbdy0wzlht3B9vlfyM-9MoqYdKL-bgvyTfKneIXgIlBsqWYd9LKGR_JEgocVmSg5HHOsW7u3m_3RKZCvVLgT6u7vnq30h2uBgUv1bcNg0vAAsVtUECLyCifn2HQdnKmAaawpwGs36fvvWWC8x7-Uc5CgSu6yY9fKkVi6isHZJMoG0w6sQZpOx_XdTNEosintYj8f5bHADYzL6aMUbX3fwmxxhqIfoEBRk5RNPzZzJNUCXiO7pw2N7i1VFb8J4X-G572d3JaULvXo2LoBoew3_UnQ52wvJsA'
SELECT pg_restapi_jwt_verify_jwks(:'rs', :'jwks') ->> 'sub' AS rs256,
       pg_restapi_jwt_verify_jwks(:'es', :'jwks') ->> 'sub' AS es256;
SELECT pg_restapi_jwt_verify_jwks(:'other', :'jwks');          -- signed by another key
SELECT pg_restapi_jwt_verify_jwks(:'rs' || 'A', :'jwks');       -- changed signature
SELECT pg_restapi_jwt_verify_jwks(:'expired', :'jwks');
SELECT pg_restapi_jwt_verify_jwks(:'rs', '{"keys": [{"kty": "oct", "k": "AAAA"}]}');   -- no usable key
SELECT pg_restapi_jwt_verify_jwks(:'rs', '{"keys": [{"kty": "RSA", "n": "AQAB", "e": "AQAB"}]}');  -- bad key
SELECT pg_restapi_jwt_verify_jwks(:'rs', jsonb_build_object('keys', jsonb_build_array(
         '{"kty": "RSA", "kid": "bad", "n": "AQAB", "e": "AQAB"}'::jsonb, (:'jwks')::jsonb -> 'keys' -> 0)))
       ->> 'sub' AS bad_key_skipped;
SELECT pg_restapi_jwt_verify_jwks(:'rs', jsonb_build_object('keys', jsonb_build_array(
         (:'jwks')::jsonb -> 'keys' -> 0 || '{"use": "enc"}')));          -- encryption key
SELECT pg_restapi_jwt_verify_jwks(:'rs', jsonb_build_object('keys', jsonb_build_array(
         (:'jwks')::jsonb -> 'keys' -> 0 || '{"alg": "RS512"}')));        -- bound to another algorithm
SELECT pg_restapi_jwt_verify_jwks(:'es', jsonb_build_object('keys', jsonb_build_array(
         (:'jwks')::jsonb -> 'keys' -> 1 || '{"kid": "r1"}')));           -- other kid
SELECT pg_restapi_jwt_verify_jwks(regexp_replace(:'rs', '^[^.]*', 'eyJhbGciOiJFUzI1NiIsImtpZCI6InIxIn0'), :'jwks');  -- ES256 header, RSA kid
SET pg_restapi.jwt_secret = 'test-secret-0123456789-0123456789-abcdef';
SELECT pg_restapi_jwt_verify_jwks(pg_restapi_jwt_sign('{"role": "anon"}'), :'jwks');   -- HS256
SELECT pg_restapi_jwt_verify(:'rs');                              -- jwt_jwks is not set
RESET pg_restapi.jwt_secret;

DROP EXTENSION pg_restapi;
