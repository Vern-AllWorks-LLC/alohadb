/*-------------------------------------------------------------------------
 *
 * restapi_jwt.c
 *	  JSON Web Tokens (RFC 7519) for pg_restapi: HS256 signing and
 *	  verification with PostgreSQL's own HMAC-SHA256 (src/common), so no
 *	  extra library is needed.
 *
 *	  Verification is strict: the header must say {"alg": "HS256"} (a token
 *	  with "none" or any other algorithm is rejected), the signature is
 *	  compared in constant time, "exp" and "nbf" are enforced (with
 *	  pg_restapi.jwt_leeway seconds of clock skew), and when
 *	  pg_restapi.jwt_aud is set the "aud" claim (string or array) must
 *	  contain it.  The role comes from the "role" claim and must be listed
 *	  in pg_restapi.jwt_roles.
 *
 * Copyright (c) 2026, AlohaDB
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_jwt.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "common/base64.h"
#include "common/hmac.h"
#include "common/sha2.h"
#include "fmgr.h"
#include "nodes/miscnodes.h"
#include "lib/stringinfo.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/jsonb.h"
#include "utils/timestamp.h"
#include "utils/varlena.h"

#include "pg_restapi.h"

PG_FUNCTION_INFO_V1(pg_restapi_jwt_sign);
PG_FUNCTION_INFO_V1(pg_restapi_jwt_verify);

/* ---------------------------------------------------------------- */
/* base64url (RFC 4648 section 5, no padding)                       */
/* ---------------------------------------------------------------- */

static char *
b64url_encode(const uint8 *data, int len)
{
	int			enclen = pg_b64_enc_len(len);
	char	   *buf = palloc(enclen + 1);
	int			n = pg_b64_encode(data, len, buf, enclen);

	if (n < 0)
		elog(ERROR, "base64 encoding failed");
	while (n > 0 && buf[n - 1] == '=')
		n--;
	buf[n] = '\0';
	for (int i = 0; i < n; i++)
	{
		if (buf[i] == '+')
			buf[i] = '-';
		else if (buf[i] == '/')
			buf[i] = '_';
	}
	return buf;
}

/* Returns NULL on invalid input. */
static uint8 *
b64url_decode(const char *in, int inlen, int *outlen)
{
	StringInfoData s;
	uint8	   *out;
	int			n;

	initStringInfo(&s);
	for (int i = 0; i < inlen; i++)
	{
		char		c = in[i];

		if (c == '-')
			c = '+';
		else if (c == '_')
			c = '/';
		else if (!(isalnum((unsigned char) c)))
			return NULL;
		appendStringInfoChar(&s, c);
	}
	while (s.len % 4 != 0)
		appendStringInfoChar(&s, '=');
	if (s.len % 4 == 1)
		return NULL;
	out = palloc(pg_b64_dec_len(s.len) + 1);
	n = pg_b64_decode(s.data, s.len, out, pg_b64_dec_len(s.len));
	if (n < 0)
		return NULL;
	out[n] = '\0';
	*outlen = n;
	return out;
}

static bool
hs256(const char *key, int keylen, const char *msg, int msglen, uint8 *out)
{
	pg_hmac_ctx *ctx = pg_hmac_create(PG_SHA256);
	bool		ok;

	if (ctx == NULL)
		return false;
	ok = pg_hmac_init(ctx, (const uint8 *) key, keylen) == 0 &&
		pg_hmac_update(ctx, (const uint8 *) msg, msglen) == 0 &&
		pg_hmac_final(ctx, out, PG_SHA256_DIGEST_LENGTH) == 0;
	pg_hmac_free(ctx);
	return ok;
}

/* ---------------------------------------------------------------- */
/* jsonb helpers                                                    */
/* ---------------------------------------------------------------- */

static JsonbValue *
jb_get(Jsonb *jb, const char *key)
{
	JsonbValue	k;

	if (!JB_ROOT_IS_OBJECT(jb))
		return NULL;
	k.type = jbvString;
	k.val.string.val = (char *) key;
	k.val.string.len = strlen(key);
	return findJsonbValueFromContainer(&jb->root, JB_FOBJECT, &k);
}

static bool
jb_numeric_seconds(JsonbValue *v, double *out)
{
	if (v == NULL || v->type != jbvNumeric)
		return false;
	*out = DatumGetFloat8(DirectFunctionCall1(numeric_float8, NumericGetDatum(v->val.numeric)));
	return true;
}

/* Parse JSON text into jsonb without throwing (soft errors); NULL if invalid. */
static Jsonb *
parse_json_object(const char *txt)
{
	ErrorSaveContext escontext = {T_ErrorSaveContext};
	Datum		d;
	Jsonb	   *jb;

	if (!DirectInputFunctionCallSafe(jsonb_in, (char *) txt, InvalidOid, -1,
									 (Node *) &escontext, &d))
		return NULL;
	jb = DatumGetJsonbP(d);
	return JB_ROOT_IS_OBJECT(jb) ? jb : NULL;
}

static bool
role_listed(const char *role)
{
	char	   *raw;
	List	   *names;
	ListCell   *lc;
	bool		found = false;

	if (restapi_jwt_roles == NULL || restapi_jwt_roles[0] == '\0')
		return false;
	raw = pstrdup(restapi_jwt_roles);
	if (!SplitIdentifierString(raw, ',', &names))
		return false;
	foreach(lc, names)
		if (strcmp((char *) lfirst(lc), role) == 0)
			found = true;
	return found;
}

/* ----------------------------------------------------------------
 * restapi_jwt_verify
 *
 * Verify an HS256 token against pg_restapi.jwt_secret.  On success return
 * true and set *role (palloc'd, from the "role" claim, which must be in
 * pg_restapi.jwt_roles) and *claims (the payload as JSON text).  On
 * failure return false with *err set to a short reason.  Never throws for
 * bad input.
 * ---------------------------------------------------------------- */
bool
restapi_jwt_verify(const char *token, char **role, char **claims, const char **err)
{
	const char *dot1;
	const char *dot2;
	uint8	   *hdr;
	uint8	   *payload;
	uint8	   *sig;
	int			hdrlen,
				paylen,
				siglen;
	uint8		expect[PG_SHA256_DIGEST_LENGTH];
	Jsonb	   *h;
	Jsonb	   *p;
	JsonbValue *v;
	double		now = (double) (GetCurrentTimestamp() / USECS_PER_SEC
								+ (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * SECS_PER_DAY);
	double		t;

	*err = NULL;
	if (restapi_jwt_secret == NULL || strlen(restapi_jwt_secret) < 32)
	{
		*err = "JWT authentication is not configured (pg_restapi.jwt_secret, at least 32 characters)";
		return false;
	}
	dot1 = strchr(token, '.');
	dot2 = dot1 ? strchr(dot1 + 1, '.') : NULL;
	if (!dot1 || !dot2 || strchr(dot2 + 1, '.') || strlen(token) > 16384)
	{
		*err = "malformed JWT";
		return false;
	}
	hdr = b64url_decode(token, dot1 - token, &hdrlen);
	payload = b64url_decode(dot1 + 1, dot2 - dot1 - 1, &paylen);
	sig = b64url_decode(dot2 + 1, strlen(dot2 + 1), &siglen);
	if (!hdr || !payload || !sig || memchr(hdr, 0, hdrlen) || memchr(payload, 0, paylen))
	{
		*err = "malformed JWT";
		return false;
	}

	h = parse_json_object((char *) hdr);
	if (h == NULL)
	{
		*err = "malformed JWT header";
		return false;
	}
	v = jb_get(h, "alg");
	if (v == NULL || v->type != jbvString || v->val.string.len != 5 ||
		strncmp(v->val.string.val, "HS256", 5) != 0)
	{
		*err = "unsupported JWT algorithm (HS256 required)";
		return false;
	}

	if (!hs256(restapi_jwt_secret, strlen(restapi_jwt_secret), token, dot2 - token, expect) ||
		siglen != PG_SHA256_DIGEST_LENGTH ||
		timingsafe_bcmp(expect, sig, PG_SHA256_DIGEST_LENGTH) != 0)
	{
		*err = "invalid JWT signature";
		return false;
	}

	p = parse_json_object((char *) payload);
	if (p == NULL)
	{
		*err = "malformed JWT payload";
		return false;
	}
	if ((v = jb_get(p, "exp")) != NULL)
	{
		if (!jb_numeric_seconds(v, &t))
		{
			*err = "invalid exp claim";
			return false;
		}
		if (now > t + restapi_jwt_leeway)
		{
			*err = "JWT expired";
			return false;
		}
	}
	if ((v = jb_get(p, "nbf")) != NULL)
	{
		if (!jb_numeric_seconds(v, &t))
		{
			*err = "invalid nbf claim";
			return false;
		}
		if (now + restapi_jwt_leeway < t)
		{
			*err = "JWT not yet valid";
			return false;
		}
	}
	if (restapi_jwt_aud && restapi_jwt_aud[0] != '\0')
	{
		bool		ok = false;
		size_t		alen = strlen(restapi_jwt_aud);

		v = jb_get(p, "aud");
		if (v && v->type == jbvString)
			ok = v->val.string.len == alen && strncmp(v->val.string.val, restapi_jwt_aud, alen) == 0;
		else if (v && v->type == jbvBinary)
		{
			JsonbIterator *it = JsonbIteratorInit(v->val.binary.data);
			JsonbValue	e;
			JsonbIteratorToken tok;

			while ((tok = JsonbIteratorNext(&it, &e, true)) != WJB_DONE)
				if (tok == WJB_ELEM && e.type == jbvString && e.val.string.len == alen &&
					strncmp(e.val.string.val, restapi_jwt_aud, alen) == 0)
					ok = true;
		}
		if (!ok)
		{
			*err = "JWT audience not accepted";
			return false;
		}
	}
	v = jb_get(p, "role");
	if (v == NULL || v->type != jbvString || v->val.string.len == 0 ||
		v->val.string.len >= NAMEDATALEN)
	{
		*err = "JWT has no role claim";
		return false;
	}
	*role = pnstrdup(v->val.string.val, v->val.string.len);
	if (!role_listed(*role))
	{
		*err = "JWT role is not allowed (see pg_restapi.jwt_roles)";
		return false;
	}
	*claims = JsonbToCString(NULL, &p->root, VARSIZE(p));
	return true;
}

/* Sign a JSON object payload; returns the compact token. */
char *
restapi_jwt_sign(const char *payload_json, const char *secret)
{
	static const char hdr[] = "{\"alg\":\"HS256\",\"typ\":\"JWT\"}";
	StringInfoData t;
	uint8		sig[PG_SHA256_DIGEST_LENGTH];

	initStringInfo(&t);
	appendStringInfoString(&t, b64url_encode((const uint8 *) hdr, strlen(hdr)));
	appendStringInfoChar(&t, '.');
	appendStringInfoString(&t, b64url_encode((const uint8 *) payload_json, strlen(payload_json)));
	if (!hs256(secret, strlen(secret), t.data, t.len, sig))
		elog(ERROR, "HMAC-SHA256 failed");
	appendStringInfoChar(&t, '.');
	appendStringInfoString(&t, b64url_encode(sig, sizeof(sig)));
	return t.data;
}

/* ----------------------------------------------------------------
 * pg_restapi_jwt_sign(claims jsonb, secret text DEFAULT NULL) RETURNS text
 *
 * Sign claims with the given secret or, by default, pg_restapi.jwt_secret
 * (superuser-only setting: the function must then run as a superuser or
 * from a SECURITY DEFINER function owned by one).
 * ---------------------------------------------------------------- */
Datum
pg_restapi_jwt_sign(PG_FUNCTION_ARGS)
{
	Jsonb	   *claims = PG_GETARG_JSONB_P(0);
	const char *secret = PG_ARGISNULL(1) ? restapi_jwt_secret : text_to_cstring(PG_GETARG_TEXT_PP(1));

	if (!JB_ROOT_IS_OBJECT(claims))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("JWT claims must be a JSON object")));
	if (secret == NULL || strlen(secret) < 32)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("JWT secret must be at least 32 characters (set pg_restapi.jwt_secret)")));
	PG_RETURN_TEXT_P(cstring_to_text(restapi_jwt_sign(JsonbToCString(NULL, &claims->root, VARSIZE(claims)),
													  secret)));
}

/* ----------------------------------------------------------------
 * pg_restapi_jwt_verify(token text) RETURNS jsonb
 *
 * The claims of a valid token (as the HTTP layer would accept it), or an
 * error with the reason.
 * ---------------------------------------------------------------- */
Datum
pg_restapi_jwt_verify(PG_FUNCTION_ARGS)
{
	char	   *token = text_to_cstring(PG_GETARG_TEXT_PP(0));
	char	   *role;
	char	   *claims;
	const char *err;

	if (!restapi_jwt_verify(token, &role, &claims, &err))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("%s", err)));
	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(claims)));
}

/* ----------------------------------------------------------------
 * restapi_jwt_decode
 *
 * Check only the structure and HS256 signature of a token against the
 * given secret and return its payload as JSON text (validated as a JSON
 * object).  Claims are not interpreted: the caller checks exp and its own
 * claims.  Used for tokens that are not request credentials, such as the
 * Storage API's signed URLs.  Never throws for bad input.
 * ---------------------------------------------------------------- */
bool
restapi_jwt_decode(const char *token, const char *secret,
				   char **payload_json, const char **err)
{
	const char *dot1 = strchr(token, '.');
	const char *dot2 = dot1 ? strchr(dot1 + 1, '.') : NULL;
	uint8	   *hdr;
	uint8	   *payload;
	uint8	   *sig;
	int			hdrlen,
				paylen,
				siglen;
	uint8		expect[PG_SHA256_DIGEST_LENGTH];
	Jsonb	   *h;
	JsonbValue *v;

	*err = "malformed token";
	if (!dot1 || !dot2 || strchr(dot2 + 1, '.') || strlen(token) > 16384)
		return false;
	hdr = b64url_decode(token, dot1 - token, &hdrlen);
	payload = b64url_decode(dot1 + 1, dot2 - dot1 - 1, &paylen);
	sig = b64url_decode(dot2 + 1, strlen(dot2 + 1), &siglen);
	if (!hdr || !payload || !sig || memchr(hdr, 0, hdrlen) || memchr(payload, 0, paylen))
		return false;
	h = parse_json_object((char *) hdr);
	if (h == NULL)
		return false;
	v = jb_get(h, "alg");
	if (v == NULL || v->type != jbvString || v->val.string.len != 5 ||
		strncmp(v->val.string.val, "HS256", 5) != 0)
		return false;
	if (!hs256(secret, strlen(secret), token, dot2 - token, expect) ||
		siglen != PG_SHA256_DIGEST_LENGTH ||
		timingsafe_bcmp(expect, sig, PG_SHA256_DIGEST_LENGTH) != 0)
	{
		*err = "invalid signature";
		return false;
	}
	if (parse_json_object((char *) payload) == NULL)
		return false;
	*payload_json = (char *) payload;
	*err = NULL;
	return true;
}
