/*-------------------------------------------------------------------------
 *
 * restapi_jwks.c
 *	  Public-key JSON Web Tokens for pg_restapi: RS256 (RSASSA-PKCS1-v1_5
 *	  with SHA-256, RFC 7518 3.3) and ES256 (ECDSA P-256 with SHA-256, RFC
 *	  7518 3.4), verified with keys from JSON Web Key Sets (RFC 7517).
 *
 *	  pg_restapi.jwt_jwks lists where the keys come from: JWKS files
 *	  (re-read when they change) and https:// URLs (fetched with libcurl,
 *	  refreshed every pg_restapi.jwt_jwks_refresh and when a token names a
 *	  key id that is not known yet, at most every 30 seconds).  When a
 *	  source cannot be read or fetched, the keys it had keep working.
 *
 *	  Algorithm confusion is ruled out by construction: each key is bound
 *	  to exactly one algorithm when it is loaded (RSA keys to RS256, P-256
 *	  keys to ES256; a JWK whose "alg", "use" or "key_ops" says otherwise
 *	  is ignored), a token is only checked against keys of its own "alg",
 *	  and HS256 never uses these keys (restapi_jwt.c).
 *
 *	  The cryptography is OpenSSL's; without OpenSSL, public-key tokens are
 *	  refused.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_jwks.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include <sys/stat.h>

#include "fmgr.h"
#include "miscadmin.h"
#include "nodes/miscnodes.h"
#include "lib/stringinfo.h"
#include "storage/fd.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"

#ifdef USE_OPENSSL
#include <openssl/bn.h>
#include <openssl/ecdsa.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/x509.h>
#endif
#ifdef USE_RESTAPI_CURL
#include <curl/curl.h>
#endif

#include "pg_restapi.h"

PG_FUNCTION_INFO_V1(pg_restapi_jwt_verify_jwks);

/* GUCs */
char	   *restapi_jwt_jwks = NULL;
char	   *restapi_jwt_issuers = NULL;
int			restapi_jwt_jwks_refresh = 600;

#define JWKS_MAX_SIZE		(1024 * 1024)	/* a key set file or response */
#define JWKS_MAX_KEYS		64
#define JWKS_RETRY_SECS		30	/* between fetches of one URL */
#define JWKS_FAILED_RETRY_SECS 300	/* ... after a failed one */
#define JWKS_FETCH_TIMEOUT_MS 5000
#define JWKS_MAX_TRIES		16	/* keys tried for a token without "kid" */

/* ----------------------------------------------------------------
 * Parsing a key set
 * ---------------------------------------------------------------- */

int
restapi_jwt_alg_from_name(const char *name, int len)
{
	if (len == 5 && strncmp(name, "HS256", 5) == 0)
		return RESTAPI_JWT_HS256;
	if (len == 5 && strncmp(name, "RS256", 5) == 0)
		return RESTAPI_JWT_RS256;
	if (len == 5 && strncmp(name, "ES256", 5) == 0)
		return RESTAPI_JWT_ES256;
	return 0;
}

#ifdef USE_OPENSSL

/* DER SubjectPublicKeyInfo pieces */
static const uint8 spki_p256_prefix[] = {
	0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01,
	0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00
};
static const uint8 rsa_alg_id[] = {
	0x30, 0x0d, 0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01, 0x05, 0x00
};

static void
der_header(StringInfo out, uint8 tag, size_t len)
{
	appendStringInfoChar(out, (char) tag);
	if (len < 128)
		appendStringInfoChar(out, (char) len);
	else if (len < 256)
	{
		appendStringInfoChar(out, (char) 0x81);
		appendStringInfoChar(out, (char) len);
	}
	else
	{
		appendStringInfoChar(out, (char) 0x82);
		appendStringInfoChar(out, (char) (len >> 8));
		appendStringInfoChar(out, (char) (len & 0xff));
	}
}

/* a positive INTEGER from big-endian bytes */
static void
der_uint(StringInfo out, const uint8 *d, size_t n)
{
	while (n > 1 && d[0] == 0)
	{
		d++;
		n--;
	}
	der_header(out, 0x02, n + ((d[0] & 0x80) ? 1 : 0));
	if (d[0] & 0x80)
		appendStringInfoChar(out, 0);
	appendBinaryStringInfo(out, (const char *) d, n);
}

/* EVP_PKEY of a DER SubjectPublicKeyInfo, NULL if invalid */
static EVP_PKEY *
pkey_from_spki(const StringInfo der)
{
	const unsigned char *p = (const unsigned char *) der->data;
	EVP_PKEY   *pk = d2i_PUBKEY(NULL, &p, (long) der->len);

	if (pk != NULL && p != (const unsigned char *) der->data + der->len)
	{
		EVP_PKEY_free(pk);
		pk = NULL;
	}
	ERR_clear_error();
	return pk;
}

#endif							/* USE_OPENSSL */

static JsonbValue *
jwk_get(JsonbContainer *obj, const char *key)
{
	JsonbValue	k;

	k.type = jbvString;
	k.val.string.val = (char *) key;
	k.val.string.len = strlen(key);
	return findJsonbValueFromContainer(obj, JB_FOBJECT, &k);
}

static bool
jv_is(JsonbValue *v, const char *s)
{
	return v != NULL && v->type == jbvString && v->val.string.len == (int) strlen(s) &&
		strncmp(v->val.string.val, s, v->val.string.len) == 0;
}

#ifdef USE_OPENSSL
/* base64url member of a JWK, decoded; NULL if absent, invalid or not minlen..maxlen bytes */
static uint8 *
jwk_bytes(JsonbContainer *obj, const char *key, int minlen, int maxlen, int *len)
{
	JsonbValue *v = jwk_get(obj, key);
	uint8	   *d;

	if (v == NULL || v->type != jbvString || v->val.string.len > 4 * maxlen)
		return NULL;
	d = restapi_b64url_decode(v->val.string.val, v->val.string.len, len);
	if (d == NULL || *len < minlen || *len > maxlen)
		return NULL;
	return d;
}
#endif

/*
 * Add one JWK (a JSON object) to the set.  Keys of other types or meant
 * for other algorithms or uses are skipped silently (returns true without
 * adding); a supported key that cannot be used (bad material, an RSA size
 * outside 2048..4096 bits, a bad kid, more than JWKS_MAX_KEYS keys) is
 * skipped too, but returns false with the reason in *err.
 */
static bool
jwks_add_key(RestApiJwkSet *set, JsonbContainer *obj, const char **err)
{
	JsonbValue *kty = jwk_get(obj, "kty");
	JsonbValue *alg = jwk_get(obj, "alg");
	JsonbValue *use = jwk_get(obj, "use");
	JsonbValue *ops = jwk_get(obj, "key_ops");
	JsonbValue *kid = jwk_get(obj, "kid");
	int			a;

	if (jv_is(kty, "RSA"))
		a = RESTAPI_JWT_RS256;
	else if (jv_is(kty, "EC") && jv_is(jwk_get(obj, "crv"), "P-256"))
		a = RESTAPI_JWT_ES256;
	else
		return true;			/* other key types and curves: not ours */
	if (alg != NULL && !jv_is(alg, a == RESTAPI_JWT_RS256 ? "RS256" : "ES256"))
		return true;			/* bound to another algorithm */
	if (use != NULL && !jv_is(use, "sig"))
		return true;			/* an encryption key */
	if (ops != NULL)
	{
		bool		verify = false;

		if (ops->type == jbvBinary)
		{
			JsonbIterator *it = JsonbIteratorInit(ops->val.binary.data);
			JsonbValue	e;
			JsonbIteratorToken tok;

			while ((tok = JsonbIteratorNext(&it, &e, true)) != WJB_DONE)
				if (tok == WJB_ELEM && jv_is(&e, "verify"))
					verify = true;
		}
		if (!verify)
			return true;
	}
	if (kid != NULL && (kid->type != jbvString || kid->val.string.len > 255))
	{
		*err = "invalid \"kid\" in a JSON Web Key";
		return false;
	}
	if (set->nkeys >= JWKS_MAX_KEYS)
	{
		*err = "too many keys in the JSON Web Key Set";
		return false;
	}

#ifdef USE_OPENSSL
	{
		StringInfoData spki;
		EVP_PKEY   *pk;
		RestApiJwk *k;

		initStringInfo(&spki);
		if (a == RESTAPI_JWT_RS256)
		{
			int			nlen,
						elen;
			uint8	   *n = jwk_bytes(obj, "n", 1, 512, &nlen);
			uint8	   *e = jwk_bytes(obj, "e", 1, 8, &elen);
			StringInfoData rsakey;
			StringInfoData bitstr;
			StringInfoData seq;

			if (n == NULL || e == NULL)
			{
				*err = "invalid RSA JSON Web Key (\"n\", \"e\")";
				return false;
			}
			initStringInfo(&rsakey);
			der_uint(&rsakey, n, nlen);
			der_uint(&rsakey, e, elen);
			initStringInfo(&bitstr);
			appendStringInfoChar(&bitstr, 0);
			der_header(&bitstr, 0x30, rsakey.len);
			appendBinaryStringInfo(&bitstr, rsakey.data, rsakey.len);
			initStringInfo(&seq);
			appendBinaryStringInfo(&seq, (const char *) rsa_alg_id, sizeof(rsa_alg_id));
			der_header(&seq, 0x03, bitstr.len);
			appendBinaryStringInfo(&seq, bitstr.data, bitstr.len);
			der_header(&spki, 0x30, seq.len);
			appendBinaryStringInfo(&spki, seq.data, seq.len);
		}
		else
		{
			int			xlen,
						ylen;
			uint8	   *x = jwk_bytes(obj, "x", 32, 32, &xlen);
			uint8	   *y = jwk_bytes(obj, "y", 32, 32, &ylen);

			if (x == NULL || y == NULL)
			{
				*err = "invalid P-256 JSON Web Key (\"x\", \"y\")";
				return false;
			}
			appendBinaryStringInfo(&spki, (const char *) spki_p256_prefix, sizeof(spki_p256_prefix));
			appendStringInfoChar(&spki, 0x04);
			appendBinaryStringInfo(&spki, (const char *) x, 32);
			appendBinaryStringInfo(&spki, (const char *) y, 32);
		}
		/* OpenSSL checks the key (an EC point must be on the curve) */
		pk = pkey_from_spki(&spki);
		if (pk == NULL)
		{
			*err = "invalid public key in a JSON Web Key";
			return false;
		}
		if (a == RESTAPI_JWT_RS256 &&
			(EVP_PKEY_base_id(pk) != EVP_PKEY_RSA || EVP_PKEY_bits(pk) < 2048 || EVP_PKEY_bits(pk) > 4096))
		{
			EVP_PKEY_free(pk);
			*err = "RSA JSON Web Keys must have 2048 to 4096 bits";
			return false;
		}
		if (set->nkeys == 0)
			set->keys = MemoryContextAllocZero(set->cxt, sizeof(RestApiJwk) * JWKS_MAX_KEYS);
		k = &set->keys[set->nkeys++];
		k->alg = a;
		if (kid)
		{
			k->kid = MemoryContextAlloc(set->cxt, kid->val.string.len + 1);
			memcpy(k->kid, kid->val.string.val, kid->val.string.len);
			k->kid[kid->val.string.len] = '\0';
		}
		else
			k->kid = NULL;
		k->pkey = pk;
	}
	return true;
#else
	*err = "RS256 and ES256 tokens need pg_restapi built with OpenSSL";
	return false;
#endif
}

/*
 * restapi_jwks_parse
 *		Load the RS256/ES256 keys of a JSON Web Key Set ({"keys": [...]}) or
 *		of a single JWK into set, allocating in set->cxt.  Keys that cannot be
 *		used are skipped and counted in set->nskipped (set->skip_reason says
 *		why the first one was).  Returns false with *err when the text is not
 *		a key set or no usable key is left.  Never throws for bad input.
 */
bool
restapi_jwks_parse(const char *json, RestApiJwkSet *set, const char **err)
{
	ErrorSaveContext escontext = {T_ErrorSaveContext};
	Datum		d;
	Jsonb	   *jb;
	JsonbValue *keys;

	set->nkeys = 0;
	set->keys = NULL;
	set->nskipped = 0;
	set->skip_reason = NULL;
	if (!DirectInputFunctionCallSafe(jsonb_in, (char *) json, InvalidOid, -1,
									 (Node *) &escontext, &d))
	{
		*err = "the JSON Web Key Set is not valid JSON";
		return false;
	}
	jb = DatumGetJsonbP(d);
	if (!JB_ROOT_IS_OBJECT(jb))
	{
		*err = "a JSON Web Key Set must be a JSON object";
		return false;
	}
	keys = jwk_get(&jb->root, "keys");
	if (keys != NULL)
	{
		JsonbIterator *it;
		JsonbValue	e;
		JsonbIteratorToken tok;

		if (keys->type != jbvBinary || !JsonContainerIsArray(keys->val.binary.data))
		{
			*err = "\"keys\" of a JSON Web Key Set must be an array";
			return false;
		}
		it = JsonbIteratorInit(keys->val.binary.data);
		while ((tok = JsonbIteratorNext(&it, &e, true)) != WJB_DONE)
		{
			if (tok != WJB_ELEM)
				continue;
			if (e.type != jbvBinary || !JsonContainerIsObject(e.val.binary.data))
			{
				*err = "each key of a JSON Web Key Set must be an object";
				restapi_jwks_free(set);
				return false;
			}
			if (!jwks_add_key(set, e.val.binary.data, err) && set->nskipped++ == 0)
				set->skip_reason = *err;
		}
	}
	else if (jwk_get(&jb->root, "kty") != NULL)
	{
		if (!jwks_add_key(set, &jb->root, err) && set->nskipped++ == 0)
			set->skip_reason = *err;
	}
	if (set->nkeys == 0)
	{
		*err = set->skip_reason ? set->skip_reason :
			"the JSON Web Key Set has no RS256 or ES256 signing key";
		return false;
	}
	return true;
}

/* Release the keys of a set (OpenSSL's, and the memory in set->cxt). */
void
restapi_jwks_free(RestApiJwkSet *set)
{
	for (int i = 0; i < set->nkeys; i++)
	{
#ifdef USE_OPENSSL
		if (set->keys[i].pkey)
			EVP_PKEY_free((EVP_PKEY *) set->keys[i].pkey);
#endif
		if (set->keys[i].kid)
			pfree(set->keys[i].kid);
	}
	if (set->keys)
		pfree(set->keys);
	set->keys = NULL;
	set->nkeys = 0;
}

/* ----------------------------------------------------------------
 * Signature checks
 * ---------------------------------------------------------------- */

#ifdef USE_OPENSSL
static bool
verify_one(EVP_PKEY *pk, int alg, const uint8 *msg, size_t msglen,
		   const uint8 *sig, size_t siglen)
{
	EVP_MD_CTX *ctx;
	unsigned char *der = NULL;
	const uint8 *s = sig;
	size_t		slen = siglen;
	bool		ok = false;

	if (alg == RESTAPI_JWT_ES256)
	{
		/* JWS carries R || S (32 bytes each); OpenSSL wants DER */
		ECDSA_SIG  *es;
		BIGNUM	   *r;
		BIGNUM	   *sv;
		int			len;

		if (siglen != 64)
			return false;
		es = ECDSA_SIG_new();
		r = BN_bin2bn(sig, 32, NULL);
		sv = BN_bin2bn(sig + 32, 32, NULL);
		if (es == NULL || r == NULL || sv == NULL || ECDSA_SIG_set0(es, r, sv) != 1)
		{
			BN_free(r);
			BN_free(sv);
			ECDSA_SIG_free(es);
			ERR_clear_error();
			return false;
		}
		len = i2d_ECDSA_SIG(es, &der);
		ECDSA_SIG_free(es);
		if (len <= 0)
		{
			ERR_clear_error();
			return false;
		}
		s = der;
		slen = len;
	}
	else if (siglen != (size_t) EVP_PKEY_size(pk))
		return false;

	ctx = EVP_MD_CTX_new();
	if (ctx != NULL &&
		EVP_DigestVerifyInit(ctx, NULL, EVP_sha256(), NULL, pk) == 1)
		ok = EVP_DigestVerify(ctx, s, slen, msg, msglen) == 1;
	EVP_MD_CTX_free(ctx);
	if (der)
		OPENSSL_free(der);
	ERR_clear_error();
	return ok;
}
#endif

/*
 * restapi_jwks_verify
 *		Check sig over msg with the keys of set for alg: the key named kid
 *		or, without a kid, each key of the algorithm.  *candidates is
 *		incremented by the number of keys tried.
 */
bool
restapi_jwks_verify(const RestApiJwkSet *set, int alg, const char *kid,
					const uint8 *msg, size_t msglen,
					const uint8 *sig, size_t siglen, int *candidates)
{
#ifdef USE_OPENSSL
	for (int i = 0; i < set->nkeys && *candidates < JWKS_MAX_TRIES; i++)
	{
		const RestApiJwk *k = &set->keys[i];

		if (k->alg != alg)
			continue;
		if (kid != NULL && (k->kid == NULL || strcmp(k->kid, kid) != 0))
			continue;
		(*candidates)++;
		if (verify_one((EVP_PKEY *) k->pkey, alg, msg, msglen, sig, siglen))
			return true;
	}
#endif
	return false;
}

/* ----------------------------------------------------------------
 * The key sets of pg_restapi.jwt_jwks
 * ---------------------------------------------------------------- */

typedef struct JwksSource
{
	char	   *spec;			/* file path or URL */
	bool		url;
	RestApiJwkSet set;			/* keys in use (nkeys = 0: none yet) */
	bool		loaded;
	time_t		mtime;			/* file: of the version loaded or tried */
	off_t		size;
	TimestampTz loaded_at;		/* URL: last successful fetch */
	TimestampTz tried_at;		/* URL: last fetch attempt */
	bool		failed;			/* URL: the last attempt failed */
} JwksSource;

static MemoryContext jwks_cxt = NULL;
static char *jwks_spec = NULL;	/* pg_restapi.jwt_jwks the sources are for */
static JwksSource *jwks_sources = NULL;
static int	jwks_nsources = 0;

bool
restapi_jwks_configured(void)
{
	return restapi_jwt_jwks != NULL && restapi_jwt_jwks[0] != '\0';
}

static bool
is_url(const char *s)
{
	return pg_strncasecmp(s, "https://", 8) == 0 || pg_strncasecmp(s, "http://", 7) == 0;
}

/*
 * https://, or http:// only to this machine (tests, a local identity
 * provider).  No user info ("user@host"), so the host is what it seems.
 */
static bool
url_allowed(const char *url)
{
	static const char *const local[] = {"localhost", "127.0.0.1", "[::1]"};
	const char *auth = strstr(url, "://") + 3;
	size_t		alen = strcspn(auth, "/?#");

	if (memchr(auth, '@', alen) != NULL || alen == 0)
		return false;
	if (pg_strncasecmp(url, "https://", 8) == 0)
		return true;
	for (int i = 0; i < lengthof(local); i++)
	{
		size_t		n = strlen(local[i]);

		if (alen >= n && pg_strncasecmp(auth, local[i], n) == 0 &&
			(alen == n || (auth[n] == ':' && alen > n + 1 &&
						   strspn(auth + n + 1, "0123456789") == alen - n - 1)))
			return true;
	}
	return false;
}

/* (Re)build the source list when pg_restapi.jwt_jwks changed. */
static void
jwks_sync_sources(void)
{
	char	   *raw;
	List	   *items = NIL;
	ListCell   *lc;
	int			i;

	if (jwks_spec != NULL && strcmp(jwks_spec, restapi_jwt_jwks ? restapi_jwt_jwks : "") == 0)
		return;
	if (jwks_cxt == NULL)
		jwks_cxt = AllocSetContextCreate(TopMemoryContext, "pg_restapi JWKS",
										 ALLOCSET_SMALL_SIZES);
	for (i = 0; i < jwks_nsources; i++)
		restapi_jwks_free(&jwks_sources[i].set);
	MemoryContextReset(jwks_cxt);
	jwks_sources = NULL;
	jwks_nsources = 0;
	jwks_spec = MemoryContextStrdup(jwks_cxt, restapi_jwt_jwks ? restapi_jwt_jwks : "");

	/* comma- or space-separated */
	raw = pstrdup(jwks_spec);
	for (char *tok = strtok(raw, ", \t\n"); tok != NULL; tok = strtok(NULL, ", \t\n"))
		items = lappend(items, tok);
	if (items == NIL)
		return;
	jwks_sources = MemoryContextAllocZero(jwks_cxt, sizeof(JwksSource) * list_length(items));
	foreach(lc, items)
	{
		JwksSource *s = &jwks_sources[jwks_nsources++];
		char	   *spec = (char *) lfirst(lc);

		s->url = is_url(spec);
		if (!s->url && !is_absolute_path(spec))
			spec = psprintf("%s/%s", DataDir, spec);
		s->spec = MemoryContextStrdup(jwks_cxt, spec);
		s->set.cxt = jwks_cxt;
	}
}

/* Replace the keys of a source with the parsed text; false with *err. */
static bool
jwks_install(JwksSource *s, const char *text, const char **err)
{
	RestApiJwkSet set = {0};

	set.cxt = jwks_cxt;
	if (!restapi_jwks_parse(text, &set, err))
		return false;
	if (set.nskipped > 0)
		ereport(WARNING,
				(errmsg("pg_restapi: skipped %d key%s of JSON Web Key Set \"%s\": %s",
						set.nskipped, set.nskipped == 1 ? "" : "s", s->spec, set.skip_reason)));
	restapi_jwks_free(&s->set);
	s->set = set;
	s->loaded = true;
	return true;
}

static void
jwks_load_file(JwksSource *s)
{
	struct stat st;
	FILE	   *f;
	StringInfoData buf;
	const char *err = NULL;

	if (stat(s->spec, &st) != 0)
	{
		/* a removed file takes its keys with it (an administrator revoking them) */
		if (s->mtime != (time_t) -1)
			ereport(WARNING,
					(errcode_for_file_access(),
					 errmsg("pg_restapi: could not read JSON Web Key Set \"%s\": %m%s", s->spec,
							s->loaded ? "; its keys are no longer accepted" : "")));
		restapi_jwks_free(&s->set);
		s->loaded = false;
		s->mtime = (time_t) -1;
		return;
	}
	if (s->loaded && st.st_mtime == s->mtime && st.st_size == s->size)
		return;
	if (!s->loaded && st.st_mtime == s->mtime && st.st_size == s->size)
		return;					/* this version failed before */
	s->mtime = st.st_mtime;
	s->size = st.st_size;
	if (st.st_size > JWKS_MAX_SIZE)
	{
		ereport(WARNING,
				(errmsg("pg_restapi: JSON Web Key Set \"%s\" is larger than 1 MB", s->spec)));
		return;
	}
	f = AllocateFile(s->spec, PG_BINARY_R);
	if (f == NULL)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("pg_restapi: could not open JSON Web Key Set \"%s\": %m", s->spec)));
		return;
	}
	initStringInfo(&buf);
	enlargeStringInfo(&buf, st.st_size + 1);
	buf.len = fread(buf.data, 1, st.st_size, f);
	buf.data[buf.len] = '\0';
	FreeFile(f);
	if (memchr(buf.data, '\0', buf.len) != NULL)
		err = "the file contains a NUL byte";
	if (err != NULL || !jwks_install(s, buf.data, &err))
		ereport(WARNING,
				(errmsg("pg_restapi: JSON Web Key Set \"%s\" not loaded: %s%s", s->spec, err,
						s->loaded ? "; keeping the keys loaded before" : "")));
	else
		ereport(LOG,
				(errmsg("pg_restapi: loaded %d signing key%s from \"%s\"",
						s->set.nkeys, s->set.nkeys == 1 ? "" : "s", s->spec)));
	pfree(buf.data);
}

#ifdef USE_RESTAPI_CURL
static bool jwks_curl_ready = false;

static size_t
jwks_write_cb(char *ptr, size_t size, size_t nmemb, void *userdata)
{
	StringInfo	buf = (StringInfo) userdata;
	size_t		n = size * nmemb;

	if ((size_t) buf->len + n > JWKS_MAX_SIZE)
		return 0;				/* too large: abort the transfer */
	appendBinaryStringInfo(buf, ptr, n);
	return n;
}
#endif

/* GET a key set; false with *err */
static bool
jwks_fetch(const char *url, StringInfo out, const char **err)
{
#ifdef USE_RESTAPI_CURL
	CURL	   *volatile curl = NULL;
	char		errbuf[CURL_ERROR_SIZE];
	CURLcode	res = CURLE_OK;
	long		status = 0;

	if (!jwks_curl_ready)
	{
		if (curl_global_init(CURL_GLOBAL_ALL) != CURLE_OK)
		{
			*err = "could not initialize libcurl";
			return false;
		}
		jwks_curl_ready = true;
	}
	errbuf[0] = '\0';
	PG_TRY();
	{
		curl = curl_easy_init();
		if (curl == NULL)
			elog(ERROR, "curl_easy_init failed");
		curl_easy_setopt(curl, CURLOPT_URL, url);
#if LIBCURL_VERSION_NUM >= 0x075500
		curl_easy_setopt(curl, CURLOPT_PROTOCOLS_STR, "http,https");
		curl_easy_setopt(curl, CURLOPT_REDIR_PROTOCOLS_STR, "https");
#else
		curl_easy_setopt(curl, CURLOPT_PROTOCOLS, (long) (CURLPROTO_HTTP | CURLPROTO_HTTPS));
		curl_easy_setopt(curl, CURLOPT_REDIR_PROTOCOLS, (long) CURLPROTO_HTTPS);
#endif
		curl_easy_setopt(curl, CURLOPT_HTTPGET, 1L);
		curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);
		curl_easy_setopt(curl, CURLOPT_MAXREDIRS, 3L);
		curl_easy_setopt(curl, CURLOPT_USERAGENT, "pg_restapi");
		curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, jwks_write_cb);
		curl_easy_setopt(curl, CURLOPT_WRITEDATA, out);
		curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, (long) JWKS_FETCH_TIMEOUT_MS);
		curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT_MS, (long) JWKS_FETCH_TIMEOUT_MS);
		curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
		curl_easy_setopt(curl, CURLOPT_ERRORBUFFER, errbuf);
		res = curl_easy_perform(curl);
		if (res == CURLE_OK)
			curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &status);
	}
	PG_FINALLY();
	{
		if (curl)
			curl_easy_cleanup(curl);
	}
	PG_END_TRY();
	if (res != CURLE_OK)
	{
		*err = psprintf("request failed: %s", errbuf[0] ? errbuf : curl_easy_strerror(res));
		return false;
	}
	if (status != 200)
	{
		*err = psprintf("HTTP status %ld", status);
		return false;
	}
	if (memchr(out->data, '\0', out->len) != NULL)
	{
		*err = "the response contains a NUL byte";
		return false;
	}
	return true;
#else
	*err = "pg_restapi was built without libcurl: use a JSON Web Key Set file";
	return false;
#endif
}

/* Fetch a URL source when due (or when force); keeps the old keys on failure. */
static void
jwks_load_url(JwksSource *s, bool force)
{
	TimestampTz now = GetCurrentTimestamp();
	StringInfoData buf;
	const char *err = NULL;

	/*
	 * A fetch holds up the requests waiting for the worker, so a token
	 * naming an unknown key can bring one about only every 30 seconds, and
	 * only every 5 minutes after a failure (a source that is down).
	 */
	if (s->tried_at != 0 &&
		!TimestampDifferenceExceeds(s->tried_at, now,
									(s->failed ? JWKS_FAILED_RETRY_SECS : JWKS_RETRY_SECS) * 1000))
		return;
	if (s->loaded && !force &&
		!TimestampDifferenceExceeds(s->loaded_at, now, restapi_jwt_jwks_refresh * 1000))
		return;
	s->tried_at = now;
	if (!url_allowed(s->spec))
	{
		ereport(WARNING,
				(errmsg("pg_restapi: JSON Web Key Set URL \"%s\" must use https:// without user info (http:// only for localhost)",
						s->spec)));
		return;
	}
	initStringInfo(&buf);
	s->failed = true;
	if (jwks_fetch(s->spec, &buf, &err) && jwks_install(s, buf.data, &err))
	{
		s->failed = false;
		s->loaded_at = now;
		ereport(DEBUG1,
				(errmsg("pg_restapi: fetched %d signing key%s from \"%s\"",
						s->set.nkeys, s->set.nkeys == 1 ? "" : "s", s->spec)));
	}
	else
		ereport(WARNING,
				(errmsg("pg_restapi: could not fetch JSON Web Key Set \"%s\": %s%s", s->spec, err,
						s->loaded ? "; keeping the keys fetched before" : "")));
	pfree(buf.data);
}

/*
 * restapi_jwks_verify_configured
 *		Verify an RS256/ES256 signature with the keys of pg_restapi.jwt_jwks.
 *		When no key matches the token's kid (a key rotation), URL sources
 *		are fetched again first.  Returns false with *err.
 */
bool
restapi_jwks_verify_configured(int alg, const char *kid,
							   const uint8 *msg, size_t msglen,
							   const uint8 *sig, size_t siglen, const char **err)
{
	int			candidates = 0;
	bool		any_url = false;

	jwks_sync_sources();
	for (int i = 0; i < jwks_nsources; i++)
	{
		JwksSource *s = &jwks_sources[i];

		if (s->url)
		{
			any_url = true;
			jwks_load_url(s, false);
		}
		else
			jwks_load_file(s);
		if (restapi_jwks_verify(&s->set, alg, kid, msg, msglen, sig, siglen, &candidates))
			return true;
	}
	if (candidates == 0 && any_url)
	{
		for (int i = 0; i < jwks_nsources; i++)
		{
			JwksSource *s = &jwks_sources[i];

			if (!s->url)
				continue;
			jwks_load_url(s, true);
			if (restapi_jwks_verify(&s->set, alg, kid, msg, msglen, sig, siglen, &candidates))
				return true;
		}
	}
	*err = candidates == 0 ? "no JWT signing key matches the token (see pg_restapi.jwt_jwks)"
		: "invalid JWT signature";
	return false;
}

/* Is iss (not NUL-terminated) listed in pg_restapi.jwt_issuers? */
bool
restapi_jwt_issuer_ok(const char *iss, int len)
{
	char	   *raw;

	if (restapi_jwt_issuers == NULL || restapi_jwt_issuers[0] == '\0')
		return false;
	raw = pstrdup(restapi_jwt_issuers);
	for (char *tok = strtok(raw, ", \t\n"); tok != NULL; tok = strtok(NULL, ", \t\n"))
	{
		if (strcmp(tok, "*") == 0)
			return true;
		if (iss != NULL && (int) strlen(tok) == len && strncmp(tok, iss, len) == 0)
			return true;
	}
	return false;
}

void
restapi_jwks_define_gucs(void)
{
	DefineCustomStringVariable("pg_restapi.jwt_jwks",
							   "JSON Web Key Sets with the public keys of RS256/ES256 tokens: files or https:// URLs, comma-separated.",
							   "Files are re-read when they change; URLs are fetched every pg_restapi.jwt_jwks_refresh "
							   "and when a token names an unknown key.  Relative paths are relative to the data directory.",
							   &restapi_jwt_jwks,
							   "",
							   PGC_SIGHUP,
							   GUC_SUPERUSER_ONLY,
							   NULL, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.jwt_issuers",
							   "Accepted \"iss\" claims of RS256/ES256 tokens (comma-separated); \"*\" accepts any.",
							   "Required when pg_restapi.jwt_jwks is set: public keys of an identity provider may "
							   "sign tokens for other applications too.",
							   &restapi_jwt_issuers,
							   "",
							   PGC_SIGHUP,
							   GUC_LIST_INPUT,
							   NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.jwt_jwks_refresh",
							"How often JSON Web Key Set URLs are fetched again.",
							NULL,
							&restapi_jwt_jwks_refresh,
							600, 60, 86400,
							PGC_SIGHUP,
							GUC_UNIT_S,
							NULL, NULL, NULL);
}

/* ----------------------------------------------------------------
 * pg_restapi_jwt_verify_jwks(token text, jwks jsonb) RETURNS jsonb
 *
 * Check an RS256/ES256 token against the given key set and its exp/nbf
 * (with pg_restapi.jwt_leeway), and return its claims.  Nothing else is
 * checked: the caller checks iss, aud, nonce and so on.  Used by pg_auth
 * for ID tokens of OpenID Connect providers (signInWithIdToken).
 * ---------------------------------------------------------------- */
Datum
pg_restapi_jwt_verify_jwks(PG_FUNCTION_ARGS)
{
	char	   *token = text_to_cstring(PG_GETARG_TEXT_PP(0));
	Jsonb	   *jwks = PG_GETARG_JSONB_P(1);
	RestApiJwkSet set = {0};
	RestApiJwtParts t;
	const char *err = NULL;
	bool		ok = false;
	int			candidates = 0;

	set.cxt = CurrentMemoryContext;
	if (!restapi_jwt_split(token, &t, &err))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("%s", err)));
	if (t.alg != RESTAPI_JWT_RS256 && t.alg != RESTAPI_JWT_ES256)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("unsupported JWT algorithm (RS256 or ES256 required)")));
	if (!restapi_jwks_parse(JsonbToCString(NULL, &jwks->root, VARSIZE(jwks)), &set, &err))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("%s", err)));
	PG_TRY();
	{
		ok = restapi_jwks_verify(&set, t.alg, t.kid, (const uint8 *) token, t.signed_len,
								 t.sig, t.siglen, &candidates);
	}
	PG_FINALLY();
	{
		restapi_jwks_free(&set);
	}
	PG_END_TRY();
	if (!ok)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("%s", candidates == 0 ? "no key of the JSON Web Key Set matches the token"
						: "invalid JWT signature")));
	if (!restapi_jwt_check_times(t.payload, &err))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("%s", err)));
	PG_RETURN_JSONB_P(t.payload);
}
