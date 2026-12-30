/*-------------------------------------------------------------------------
 *
 * pg_postquantum.c
 *	  Post-quantum cryptography for SQL: ML-KEM key encapsulation
 *	  (FIPS 203), ML-DSA signatures (FIPS 204) and hybrid public-key
 *	  encryption of stored data that stays confidential if large quantum
 *	  computers break today's elliptic curves ("harvest now, decrypt
 *	  later").
 *
 *	  The primitives come from OpenSSL 3.5 or later.  Built against an
 *	  older OpenSSL, the extension installs but every function raises
 *	  an error that names the requirement.
 *
 *	  pq_encrypt() envelope (all integers big-endian):
 *
 *		"PQE1" | scheme (1 byte) | KEM ciphertext | nonce (12) |
 *		AES-256-GCM ciphertext | tag (16)
 *
 *	  The bytes before the nonce are authenticated as additional data.
 *	  Schemes:
 *
 *		1  X25519-ML-KEM-768: ML-KEM-768 and X25519 together; the data
 *		   key is the X-Wing combiner
 *		   SHA3-256(ss_M || ss_X || ct_X || pk_X || XWingLabel), so the
 *		   data stays safe while either algorithm holds.  Keys are
 *		   ML-KEM-768 key || X25519 key, ciphertext ct_M || ct_X.
 *		2  ML-KEM-768 alone
 *		3  ML-KEM-1024 alone (CNSA 2.0 level)
 *
 *	  For schemes 2 and 3 the data key is SHA3-256(ss || ct || label).
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_postquantum/pg_postquantum.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "fmgr.h"
#include "funcapi.h"
#include "utils/builtins.h"
#include "varatt.h"

#include <openssl/opensslv.h>

#if OPENSSL_VERSION_NUMBER >= 0x30500000L
#define HAVE_PQ 1
#include <openssl/core_names.h>
#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/rand.h>
#endif

PG_MODULE_MAGIC_EXT(
					.name = "pg_postquantum",
					.version = "1.0"
);

PG_FUNCTION_INFO_V1(pq_available);
PG_FUNCTION_INFO_V1(pq_kem_keypair);
PG_FUNCTION_INFO_V1(pq_kem_encapsulate);
PG_FUNCTION_INFO_V1(pq_kem_decapsulate);
PG_FUNCTION_INFO_V1(pq_sign_keypair);
PG_FUNCTION_INFO_V1(pq_sign);
PG_FUNCTION_INFO_V1(pq_verify);
PG_FUNCTION_INFO_V1(pq_public_key);
PG_FUNCTION_INFO_V1(pq_encrypt);
PG_FUNCTION_INFO_V1(pq_decrypt);

#define HYBRID_NAME		"X25519-ML-KEM-768"
#define X25519_LEN		32
#define ENV_MAGIC		"PQE1"
#define ENV_MAGIC_LEN	4
#define NONCE_LEN		12
#define TAG_LEN			16
#define KEY_LEN			32

#ifndef HAVE_PQ

static void
no_pq(void)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("pg_postquantum requires OpenSSL 3.5 or later"),
			 errdetail("This server was built with %s.", OPENSSL_VERSION_TEXT)));
}

Datum
pq_available(PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(false);
}

#define NO_PQ(fn) Datum fn(PG_FUNCTION_ARGS) { no_pq(); PG_RETURN_NULL(); }
NO_PQ(pq_kem_keypair)
NO_PQ(pq_kem_encapsulate)
NO_PQ(pq_kem_decapsulate)
NO_PQ(pq_sign_keypair)
NO_PQ(pq_sign)
NO_PQ(pq_verify)
NO_PQ(pq_public_key)
NO_PQ(pq_encrypt)
NO_PQ(pq_decrypt)

#else							/* HAVE_PQ */

/* The kinds of key the functions accept */
typedef enum PqKind
{
	PQ_KEM,
	PQ_SIG
} PqKind;

typedef struct PqAlg
{
	const char *name;			/* SQL name, case-insensitive */
	const char *ossl;			/* OpenSSL algorithm (ML-KEM part for hybrid) */
	PqKind		kind;
	bool		hybrid;			/* ML-KEM-768 + X25519 */
	int			scheme;			/* pq_encrypt scheme byte; 0 = not usable */
	size_t		pub_len;		/* sizes of the ML part (without X25519) */
	size_t		priv_len;
	size_t		ct_len;
} PqAlg;

static const PqAlg pq_algs[] = {
	{HYBRID_NAME, "ML-KEM-768", PQ_KEM, true, 1, 1184, 2400, 1088},
	{"ML-KEM-768", "ML-KEM-768", PQ_KEM, false, 2, 1184, 2400, 1088},
	{"ML-KEM-1024", "ML-KEM-1024", PQ_KEM, false, 3, 1568, 3168, 1568},
	{"ML-KEM-512", "ML-KEM-512", PQ_KEM, false, 0, 800, 1632, 768},
	{"ML-DSA-44", "ML-DSA-44", PQ_SIG, false, 0, 1312, 2560, 0},
	{"ML-DSA-65", "ML-DSA-65", PQ_SIG, false, 0, 1952, 4032, 0},
	{"ML-DSA-87", "ML-DSA-87", PQ_SIG, false, 0, 2592, 4896, 0},
};

static const PqAlg *
find_alg(text *name, PqKind kind)
{
	char	   *s = text_to_cstring(name);

	for (int i = 0; i < lengthof(pq_algs); i++)
	{
		if (pg_strcasecmp(s, pq_algs[i].name) == 0)
		{
			if (pq_algs[i].kind != kind)
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("\"%s\" is a %s algorithm", pq_algs[i].name,
								pq_algs[i].kind == PQ_KEM ? "key encapsulation" : "signature")));
			return &pq_algs[i];
		}
	}
	ereport(ERROR,
			(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
			 errmsg("unknown post-quantum algorithm \"%s\"", s),
			 errhint(kind == PQ_KEM ?
					 "Use " HYBRID_NAME ", ML-KEM-512, ML-KEM-768 or ML-KEM-1024." :
					 "Use ML-DSA-44, ML-DSA-65 or ML-DSA-87.")));
	return NULL;				/* keep compiler quiet */
}

static size_t
full_pub_len(const PqAlg *a)
{
	return a->pub_len + (a->hybrid ? X25519_LEN : 0);
}

static size_t
full_priv_len(const PqAlg *a)
{
	return a->priv_len + (a->hybrid ? X25519_LEN : 0);
}

static size_t
full_ct_len(const PqAlg *a)
{
	return a->ct_len + (a->hybrid ? X25519_LEN : 0);
}

static void
check_len(bytea *b, size_t want, const char *what, const PqAlg *a)
{
	if (VARSIZE_ANY_EXHDR(b) != want)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("%s for %s must be %zu bytes, not %zu",
						what, a->name, want, (size_t) VARSIZE_ANY_EXHDR(b))));
}

static bytea *
make_bytea(const unsigned char *data, size_t len)
{
	bytea	   *r = (bytea *) palloc(VARHDRSZ + len);

	SET_VARSIZE(r, VARHDRSZ + len);
	memcpy(VARDATA(r), data, len);
	return r;
}


/* X-Wing combiner label: the bytes of "\./" "/^\" */
static const unsigned char xwing_label[6] = {0x5c, 0x2e, 0x2f, 0x2f, 0x5e, 0x5c};

/*
 * Report the OpenSSL error queue and clear it.  Never includes key
 * material: OpenSSL error strings only name the failing routine.
 */
pg_noreturn static void
ossl_error(const char *what)
{
	unsigned long e = ERR_get_error();
	char		buf[256];

	if (e)
		ERR_error_string_n(e, buf, sizeof(buf));
	else
		strlcpy(buf, "no detail", sizeof(buf));
	ERR_clear_error();
	ereport(ERROR,
			(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
			 errmsg("%s failed", what),
			 errdetail("OpenSSL: %s", buf)));
}

/*
 * Allocate memory for secrets: zeroed with pq_secret_free().  Plain
 * palloc so an ERROR can't leak it outside the memory context; callers
 * wipe it on the success path and on the error paths they control.
 */
static unsigned char *
pq_secret_alloc(size_t len)
{
	return palloc0(len);
}

static void
pq_secret_free(unsigned char *p, size_t len)
{
	if (p)
	{
		OPENSSL_cleanse(p, len);
		pfree(p);
	}
}

static EVP_PKEY *
import_key(const char *alg, bool private_key, const unsigned char *b, size_t len)
{
	EVP_PKEY_CTX *ctx = EVP_PKEY_CTX_new_from_name(NULL, alg, NULL);
	EVP_PKEY   *k = NULL;
	OSSL_PARAM	p[2];

	p[0] = OSSL_PARAM_construct_octet_string(private_key ? OSSL_PKEY_PARAM_PRIV_KEY : OSSL_PKEY_PARAM_PUB_KEY,
											 (void *) b, len);
	p[1] = OSSL_PARAM_construct_end();
	if (!ctx || EVP_PKEY_fromdata_init(ctx) <= 0 ||
		EVP_PKEY_fromdata(ctx, &k, private_key ? EVP_PKEY_KEYPAIR : EVP_PKEY_PUBLIC_KEY, p) <= 0)
	{
		EVP_PKEY_CTX_free(ctx);
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid %s %s key", alg, private_key ? "private" : "public")));
	}
	EVP_PKEY_CTX_free(ctx);
	return k;
}

static void
export_param(EVP_PKEY *k, const char *param, unsigned char *out, size_t len)
{
	size_t		got = 0;

	if (!EVP_PKEY_get_octet_string_param(k, param, out, len, &got) || got != len)
		ossl_error("key export");
}

static EVP_PKEY *
keygen(const char *alg)
{
	EVP_PKEY   *k = EVP_PKEY_Q_keygen(NULL, NULL, alg);

	if (!k)
		ossl_error("key generation");
	return k;
}

/* Generate a key pair in our encoding (hybrid: ML part || X25519 part) */
static void
make_keypair(const PqAlg *a, bytea **pub, bytea **priv)
{
	size_t		pl = full_pub_len(a),
				vl = full_priv_len(a);
	unsigned char *pb = palloc(pl);
	unsigned char *vb = pq_secret_alloc(vl);
	EVP_PKEY   *k = keygen(a->ossl);

	export_param(k, OSSL_PKEY_PARAM_PUB_KEY, pb, a->pub_len);
	export_param(k, OSSL_PKEY_PARAM_PRIV_KEY, vb, a->priv_len);
	EVP_PKEY_free(k);
	if (a->hybrid)
	{
		k = keygen("X25519");
		export_param(k, OSSL_PKEY_PARAM_PUB_KEY, pb + a->pub_len, X25519_LEN);
		export_param(k, OSSL_PKEY_PARAM_PRIV_KEY, vb + a->priv_len, X25519_LEN);
		EVP_PKEY_free(k);
	}
	*pub = make_bytea(pb, pl);
	*priv = make_bytea(vb, vl);
	pfree(pb);
	pq_secret_free(vb, vl);
}

static Datum
pair_result(FunctionCallInfo fcinfo, bytea *a, bytea *b)
{
	TupleDesc	td;
	Datum		v[2];
	bool		n[2] = {false, false};

	if (get_call_result_type(fcinfo, NULL, &td) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");
	td = BlessTupleDesc(td);
	v[0] = PointerGetDatum(a);
	v[1] = PointerGetDatum(b);
	return HeapTupleGetDatum(heap_form_tuple(td, v, n));
}

/* Public key of a private key (both in our encoding) */
static void
derive_public(const PqAlg *a, const unsigned char *priv, unsigned char *pub)
{
	EVP_PKEY   *k = import_key(a->ossl, true, priv, a->priv_len);

	export_param(k, OSSL_PKEY_PARAM_PUB_KEY, pub, a->pub_len);
	EVP_PKEY_free(k);
	if (a->hybrid)
	{
		k = import_key("X25519", true, priv + a->priv_len, X25519_LEN);
		export_param(k, OSSL_PKEY_PARAM_PUB_KEY, pub + a->pub_len, X25519_LEN);
		EVP_PKEY_free(k);
	}
}

/* ML-KEM encapsulation: ct (a->ct_len), ss (32) */
static void
mlkem_encap(const PqAlg *a, const unsigned char *pub, unsigned char *ct, unsigned char *ss)
{
	EVP_PKEY   *k = import_key(a->ossl, false, pub, a->pub_len);
	EVP_PKEY_CTX *ctx = EVP_PKEY_CTX_new_from_pkey(NULL, k, NULL);
	size_t		cl = a->ct_len,
				sl = KEY_LEN;

	if (!ctx || EVP_PKEY_encapsulate_init(ctx, NULL) <= 0 ||
		EVP_PKEY_encapsulate(ctx, ct, &cl, ss, &sl) <= 0 ||
		cl != a->ct_len || sl != KEY_LEN)
		ossl_error("ML-KEM encapsulation");
	EVP_PKEY_CTX_free(ctx);
	EVP_PKEY_free(k);
}

static void
mlkem_decap(const PqAlg *a, const unsigned char *priv, const unsigned char *ct, unsigned char *ss)
{
	EVP_PKEY   *k = import_key(a->ossl, true, priv, a->priv_len);
	EVP_PKEY_CTX *ctx = EVP_PKEY_CTX_new_from_pkey(NULL, k, NULL);
	size_t		sl = KEY_LEN;

	/* ML-KEM decapsulation never fails on a wrong ciphertext (implicit rejection) */
	if (!ctx || EVP_PKEY_decapsulate_init(ctx, NULL) <= 0 ||
		EVP_PKEY_decapsulate(ctx, ss, &sl, ct, a->ct_len) <= 0 || sl != KEY_LEN)
		ossl_error("ML-KEM decapsulation");
	EVP_PKEY_CTX_free(ctx);
	EVP_PKEY_free(k);
}

/* X25519 shared secret of a private key and a peer public key */
static void
x25519(EVP_PKEY *mine, const unsigned char *peer_pub, unsigned char *ss)
{
	EVP_PKEY   *peer = import_key("X25519", false, peer_pub, X25519_LEN);
	EVP_PKEY_CTX *ctx = EVP_PKEY_CTX_new_from_pkey(NULL, mine, NULL);
	size_t		sl = X25519_LEN;

	if (!ctx || EVP_PKEY_derive_init(ctx) <= 0 ||
		EVP_PKEY_derive_set_peer(ctx, peer) <= 0 ||
		EVP_PKEY_derive(ctx, ss, &sl) <= 0 || sl != X25519_LEN)
		ossl_error("X25519 key agreement");
	EVP_PKEY_CTX_free(ctx);
	EVP_PKEY_free(peer);
}

static void
sha3_256(const unsigned char *const *parts, const size_t *lens, int n, unsigned char *out)
{
	EVP_MD_CTX *m = EVP_MD_CTX_new();
	unsigned int ol = KEY_LEN;

	if (!m || EVP_DigestInit_ex2(m, EVP_sha3_256(), NULL) <= 0)
		ossl_error("SHA3-256");
	for (int i = 0; i < n; i++)
		if (EVP_DigestUpdate(m, parts[i], lens[i]) <= 0)
			ossl_error("SHA3-256");
	if (EVP_DigestFinal_ex(m, out, &ol) <= 0)
		ossl_error("SHA3-256");
	EVP_MD_CTX_free(m);
}

/*
 * Encapsulate to a public key in our encoding.  Writes the full
 * ciphertext (full_ct_len) and the 32-byte shared secret, which for the
 * hybrid is the X-Wing combiner output.
 */
static void
encapsulate(const PqAlg *a, const unsigned char *pub, unsigned char *ct, unsigned char *ss)
{
	unsigned char ss_m[KEY_LEN];

	mlkem_encap(a, pub, ct, ss_m);
	if (a->hybrid)
	{
		const unsigned char *pk_x = pub + a->pub_len;
		unsigned char *ct_x = ct + a->ct_len;
		unsigned char ss_x[X25519_LEN];
		EVP_PKEY   *eph = keygen("X25519");
		const unsigned char *parts[5];
		size_t		lens[5];

		export_param(eph, OSSL_PKEY_PARAM_PUB_KEY, ct_x, X25519_LEN);
		x25519(eph, pk_x, ss_x);
		EVP_PKEY_free(eph);
		parts[0] = ss_m; lens[0] = KEY_LEN;
		parts[1] = ss_x; lens[1] = X25519_LEN;
		parts[2] = ct_x; lens[2] = X25519_LEN;
		parts[3] = pk_x; lens[3] = X25519_LEN;
		parts[4] = xwing_label; lens[4] = sizeof(xwing_label);
		sha3_256(parts, lens, 5, ss);
		OPENSSL_cleanse(ss_x, sizeof(ss_x));
	}
	else
		memcpy(ss, ss_m, KEY_LEN);
	OPENSSL_cleanse(ss_m, sizeof(ss_m));
}

static void
decapsulate(const PqAlg *a, const unsigned char *priv, const unsigned char *ct, unsigned char *ss)
{
	unsigned char ss_m[KEY_LEN];

	mlkem_decap(a, priv, ct, ss_m);
	if (a->hybrid)
	{
		const unsigned char *ct_x = ct + a->ct_len;
		unsigned char pk_x[X25519_LEN];
		unsigned char ss_x[X25519_LEN];
		EVP_PKEY   *mine = import_key("X25519", true, priv + a->priv_len, X25519_LEN);
		const unsigned char *parts[5];
		size_t		lens[5];

		export_param(mine, OSSL_PKEY_PARAM_PUB_KEY, pk_x, X25519_LEN);
		x25519(mine, ct_x, ss_x);
		EVP_PKEY_free(mine);
		parts[0] = ss_m; lens[0] = KEY_LEN;
		parts[1] = ss_x; lens[1] = X25519_LEN;
		parts[2] = ct_x; lens[2] = X25519_LEN;
		parts[3] = pk_x; lens[3] = X25519_LEN;
		parts[4] = xwing_label; lens[4] = sizeof(xwing_label);
		sha3_256(parts, lens, 5, ss);
		OPENSSL_cleanse(ss_x, sizeof(ss_x));
	}
	else
		memcpy(ss, ss_m, KEY_LEN);
	OPENSSL_cleanse(ss_m, sizeof(ss_m));
}

Datum
pq_available(PG_FUNCTION_ARGS)
{
	EVP_KEYMGMT *kem = EVP_KEYMGMT_fetch(NULL, "ML-KEM-768", NULL);
	EVP_KEYMGMT *sig = EVP_KEYMGMT_fetch(NULL, "ML-DSA-65", NULL);
	bool		ok = kem != NULL && sig != NULL;

	EVP_KEYMGMT_free(kem);
	EVP_KEYMGMT_free(sig);
	ERR_clear_error();
	PG_RETURN_BOOL(ok);
}

Datum
pq_kem_keypair(PG_FUNCTION_ARGS)
{
	const PqAlg *a = find_alg(PG_GETARG_TEXT_PP(0), PQ_KEM);
	bytea	   *pub,
			   *priv;

	make_keypair(a, &pub, &priv);
	return pair_result(fcinfo, pub, priv);
}

Datum
pq_sign_keypair(PG_FUNCTION_ARGS)
{
	const PqAlg *a = find_alg(PG_GETARG_TEXT_PP(0), PQ_SIG);
	bytea	   *pub,
			   *priv;

	make_keypair(a, &pub, &priv);
	return pair_result(fcinfo, pub, priv);
}

Datum
pq_kem_encapsulate(PG_FUNCTION_ARGS)
{
	bytea	   *pub = PG_GETARG_BYTEA_PP(0);
	const PqAlg *a = find_alg(PG_GETARG_TEXT_PP(1), PQ_KEM);
	size_t		cl = full_ct_len(a);
	unsigned char *ct = palloc(cl);
	unsigned char ss[KEY_LEN];
	bytea	   *rct,
			   *rss;

	check_len(pub, full_pub_len(a), "public key", a);
	encapsulate(a, (unsigned char *) VARDATA_ANY(pub), ct, ss);
	rct = make_bytea(ct, cl);
	rss = make_bytea(ss, KEY_LEN);
	OPENSSL_cleanse(ss, sizeof(ss));
	return pair_result(fcinfo, rct, rss);
}

Datum
pq_kem_decapsulate(PG_FUNCTION_ARGS)
{
	bytea	   *priv = PG_GETARG_BYTEA_PP(0);
	bytea	   *ct = PG_GETARG_BYTEA_PP(1);
	const PqAlg *a = find_alg(PG_GETARG_TEXT_PP(2), PQ_KEM);
	unsigned char ss[KEY_LEN];
	bytea	   *r;

	check_len(priv, full_priv_len(a), "private key", a);
	check_len(ct, full_ct_len(a), "ciphertext", a);
	decapsulate(a, (unsigned char *) VARDATA_ANY(priv), (unsigned char *) VARDATA_ANY(ct), ss);
	r = make_bytea(ss, KEY_LEN);
	OPENSSL_cleanse(ss, sizeof(ss));
	PG_RETURN_BYTEA_P(r);
}

Datum
pq_public_key(PG_FUNCTION_ARGS)
{
	bytea	   *priv = PG_GETARG_BYTEA_PP(0);
	char	   *name = text_to_cstring(PG_GETARG_TEXT_PP(1));
	const PqAlg *a = NULL;
	size_t		pl;
	unsigned char *pub;
	bytea	   *r;

	for (int i = 0; i < lengthof(pq_algs); i++)
		if (pg_strcasecmp(name, pq_algs[i].name) == 0)
			a = &pq_algs[i];
	if (!a)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("unknown post-quantum algorithm \"%s\"", name)));
	check_len(priv, full_priv_len(a), "private key", a);
	pl = full_pub_len(a);
	pub = palloc(pl);
	derive_public(a, (unsigned char *) VARDATA_ANY(priv), pub);
	r = make_bytea(pub, pl);
	pfree(pub);
	PG_RETURN_BYTEA_P(r);
}

Datum
pq_sign(PG_FUNCTION_ARGS)
{
	bytea	   *msg = PG_GETARG_BYTEA_PP(0);
	bytea	   *priv = PG_GETARG_BYTEA_PP(1);
	const PqAlg *a = find_alg(PG_GETARG_TEXT_PP(2), PQ_SIG);
	EVP_PKEY   *k;
	EVP_MD_CTX *m;
	size_t		sl = 0;
	bytea	   *r;

	check_len(priv, a->priv_len, "private key", a);
	k = import_key(a->ossl, true, (unsigned char *) VARDATA_ANY(priv), a->priv_len);
	m = EVP_MD_CTX_new();
	if (!m || EVP_DigestSignInit_ex(m, NULL, NULL, NULL, NULL, k, NULL) <= 0 ||
		EVP_DigestSign(m, NULL, &sl, (unsigned char *) VARDATA_ANY(msg), VARSIZE_ANY_EXHDR(msg)) <= 0)
		ossl_error("ML-DSA signing");
	r = (bytea *) palloc(VARHDRSZ + sl);
	if (EVP_DigestSign(m, (unsigned char *) VARDATA(r), &sl,
					   (unsigned char *) VARDATA_ANY(msg), VARSIZE_ANY_EXHDR(msg)) <= 0)
		ossl_error("ML-DSA signing");
	SET_VARSIZE(r, VARHDRSZ + sl);
	EVP_MD_CTX_free(m);
	EVP_PKEY_free(k);
	PG_RETURN_BYTEA_P(r);
}

Datum
pq_verify(PG_FUNCTION_ARGS)
{
	bytea	   *msg = PG_GETARG_BYTEA_PP(0);
	bytea	   *sig = PG_GETARG_BYTEA_PP(1);
	bytea	   *pub = PG_GETARG_BYTEA_PP(2);
	const PqAlg *a = find_alg(PG_GETARG_TEXT_PP(3), PQ_SIG);
	EVP_PKEY   *k;
	EVP_MD_CTX *m;
	int			rc;

	check_len(pub, a->pub_len, "public key", a);
	k = import_key(a->ossl, false, (unsigned char *) VARDATA_ANY(pub), a->pub_len);
	m = EVP_MD_CTX_new();
	if (!m || EVP_DigestVerifyInit_ex(m, NULL, NULL, NULL, NULL, k, NULL) <= 0)
		ossl_error("ML-DSA verification");
	rc = EVP_DigestVerify(m, (unsigned char *) VARDATA_ANY(sig), VARSIZE_ANY_EXHDR(sig),
						  (unsigned char *) VARDATA_ANY(msg), VARSIZE_ANY_EXHDR(msg));
	ERR_clear_error();			/* a bad signature leaves an error queued */
	EVP_MD_CTX_free(m);
	EVP_PKEY_free(k);
	PG_RETURN_BOOL(rc == 1);
}

static const PqAlg *
alg_by_scheme(int scheme)
{
	for (int i = 0; i < lengthof(pq_algs); i++)
		if (pq_algs[i].scheme == scheme)
			return &pq_algs[i];
	return NULL;
}

/* Data key: the hybrid secret is already combined; the others get a label */
static void
data_key(const PqAlg *a, const unsigned char *ss, const unsigned char *ct, unsigned char *key)
{
	static const char label[] = "AlohaDB pg_postquantum v1";
	const unsigned char *parts[3];
	size_t		lens[3];

	if (a->hybrid)
	{
		memcpy(key, ss, KEY_LEN);
		return;
	}
	parts[0] = ss; lens[0] = KEY_LEN;
	parts[1] = ct; lens[1] = a->ct_len;
	parts[2] = (const unsigned char *) label; lens[2] = sizeof(label) - 1;
	sha3_256(parts, lens, 3, key);
}

/*
 * pq_encrypt(data bytea, public_key bytea) -> envelope.  The scheme
 * follows from the public key's length.
 */
Datum
pq_encrypt(PG_FUNCTION_ARGS)
{
	bytea	   *data = PG_GETARG_BYTEA_PP(0);
	bytea	   *pub = PG_GETARG_BYTEA_PP(1);
	size_t		publen = VARSIZE_ANY_EXHDR(pub);
	size_t		dl = VARSIZE_ANY_EXHDR(data);
	const PqAlg *a = NULL;
	size_t		hdr,
				total;
	bytea	   *r;
	unsigned char *p,
			   *ct,
			   *nonce;
	unsigned char ss[KEY_LEN],
				key[KEY_LEN];
	EVP_CIPHER_CTX *c;
	int			ol;

	for (int s = 1; s <= 3; s++)
		if (full_pub_len(alg_by_scheme(s)) == publen)
			a = alg_by_scheme(s);
	if (!a)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("not a pq_encrypt public key (%zu bytes)", publen),
				 errhint("Make one with pq_kem_keypair('" HYBRID_NAME "'), "
						 "pq_kem_keypair('ML-KEM-768') or pq_kem_keypair('ML-KEM-1024').")));

	hdr = ENV_MAGIC_LEN + 1 + full_ct_len(a);
	if (dl > MaxAllocSize - VARHDRSZ - hdr - NONCE_LEN - TAG_LEN)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("data too large for pq_encrypt")));
	total = hdr + NONCE_LEN + dl + TAG_LEN;
	r = (bytea *) palloc(VARHDRSZ + total);
	SET_VARSIZE(r, VARHDRSZ + total);
	p = (unsigned char *) VARDATA(r);
	memcpy(p, ENV_MAGIC, ENV_MAGIC_LEN);
	p[ENV_MAGIC_LEN] = (unsigned char) a->scheme;
	ct = p + ENV_MAGIC_LEN + 1;
	nonce = p + hdr;

	encapsulate(a, (unsigned char *) VARDATA_ANY(pub), ct, ss);
	data_key(a, ss, ct, key);
	OPENSSL_cleanse(ss, sizeof(ss));
	if (RAND_bytes(nonce, NONCE_LEN) != 1)
		ossl_error("random nonce");

	c = EVP_CIPHER_CTX_new();
	if (!c ||
		EVP_EncryptInit_ex2(c, EVP_aes_256_gcm(), key, nonce, NULL) <= 0 ||
		EVP_EncryptUpdate(c, NULL, &ol, p, (int) hdr) <= 0 ||
		(dl > 0 && EVP_EncryptUpdate(c, nonce + NONCE_LEN, &ol,
									 (unsigned char *) VARDATA_ANY(data), (int) dl) <= 0) ||
		EVP_EncryptFinal_ex(c, nonce + NONCE_LEN + dl, &ol) <= 0 ||
		EVP_CIPHER_CTX_ctrl(c, EVP_CTRL_GCM_GET_TAG, TAG_LEN, nonce + NONCE_LEN + dl) <= 0)
	{
		OPENSSL_cleanse(key, sizeof(key));
		ossl_error("AES-256-GCM encryption");
	}
	OPENSSL_cleanse(key, sizeof(key));
	EVP_CIPHER_CTX_free(c);
	PG_RETURN_BYTEA_P(r);
}

Datum
pq_decrypt(PG_FUNCTION_ARGS)
{
	bytea	   *env = PG_GETARG_BYTEA_PP(0);
	bytea	   *priv = PG_GETARG_BYTEA_PP(1);
	const unsigned char *p = (unsigned char *) VARDATA_ANY(env);
	size_t		el = VARSIZE_ANY_EXHDR(env);
	const PqAlg *a;
	size_t		hdr,
				dl;
	const unsigned char *ct,
			   *nonce,
			   *body;
	unsigned char ss[KEY_LEN],
				key[KEY_LEN];
	unsigned char tag[TAG_LEN];
	bytea	   *r;
	EVP_CIPHER_CTX *c;
	int			ol,
				ok;

	if (el < ENV_MAGIC_LEN + 1 || memcmp(p, ENV_MAGIC, ENV_MAGIC_LEN) != 0 ||
		(a = alg_by_scheme(p[ENV_MAGIC_LEN])) == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("not a pq_encrypt envelope")));
	hdr = ENV_MAGIC_LEN + 1 + full_ct_len(a);
	if (el < hdr + NONCE_LEN + TAG_LEN)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("pq_encrypt envelope is truncated")));
	check_len(priv, full_priv_len(a), "private key", a);

	ct = p + ENV_MAGIC_LEN + 1;
	nonce = p + hdr;
	body = nonce + NONCE_LEN;
	dl = el - hdr - NONCE_LEN - TAG_LEN;
	memcpy(tag, body + dl, TAG_LEN);

	decapsulate(a, (unsigned char *) VARDATA_ANY(priv), ct, ss);
	data_key(a, ss, ct, key);
	OPENSSL_cleanse(ss, sizeof(ss));

	r = (bytea *) palloc(VARHDRSZ + dl);
	SET_VARSIZE(r, VARHDRSZ + dl);
	c = EVP_CIPHER_CTX_new();
	if (!c ||
		EVP_DecryptInit_ex2(c, EVP_aes_256_gcm(), key, nonce, NULL) <= 0 ||
		EVP_DecryptUpdate(c, NULL, &ol, p, (int) hdr) <= 0 ||
		(dl > 0 && EVP_DecryptUpdate(c, (unsigned char *) VARDATA(r), &ol, body, (int) dl) <= 0) ||
		EVP_CIPHER_CTX_ctrl(c, EVP_CTRL_GCM_SET_TAG, TAG_LEN, tag) <= 0)
	{
		OPENSSL_cleanse(key, sizeof(key));
		ossl_error("AES-256-GCM decryption");
	}
	ok = EVP_DecryptFinal_ex(c, (unsigned char *) VARDATA(r) + dl, &ol);
	OPENSSL_cleanse(key, sizeof(key));
	EVP_CIPHER_CTX_free(c);
	ERR_clear_error();
	if (ok <= 0)
	{
		OPENSSL_cleanse(VARDATA(r), dl);
		ereport(ERROR,
				(errcode(ERRCODE_DATA_EXCEPTION),
				 errmsg("pq_decrypt: wrong key or corrupted data")));
	}
	PG_RETURN_BYTEA_P(r);
}

#endif							/* HAVE_PQ */
