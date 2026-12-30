/*-------------------------------------------------------------------------
 *
 * auth_webauthn.c
 *	  WebAuthn (W3C Web Authentication Level 2/3) verification for pg_auth's
 *	  WebAuthn MFA factor: registration (attestation objects) and
 *	  authentication (assertions), with OpenSSL.
 *
 *	  The SQL side (pg_auth--1.0.sql) owns the ceremony: it issues and
 *	  consumes the single-use challenges, checks clientDataJSON (type,
 *	  challenge, origin) and hashes it, keeps credentials and signature
 *	  counters.  This file does the binary parts:
 *
 *	  - authenticator data: rpIdHash, the UP/UV/BE/BS/AT/ED flags, the
 *	    signature counter, attested credential data and extensions, with
 *	    no trailing bytes;
 *	  - COSE public keys: ES256 (P-256), RS256 (2048-4096 bit) and EdDSA
 *	    (Ed25519), turned into DER SubjectPublicKeyInfo (stored by SQL);
 *	  - attestation statements: "none", "packed" (self attestation, and
 *	    full attestation with an x5c certificate whose signature and
 *	    certificate requirements are checked, but which is not chained to
 *	    any trust store) and "fido-u2f" (likewise);
 *	  - assertion signatures.
 *
 *	  Verification failures raise SQLSTATE 28000
 *	  (invalid_authorization_specification) with the reason; nothing secret
 *	  is ever part of a message.
 *
 *	  Without OpenSSL the functions raise feature_not_supported and
 *	  auth._have_webauthn() is false.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_auth/auth_webauthn.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "utils/builtins.h"
#include "utils/uuid.h"

#include "auth_cbor.h"

#ifdef USE_OPENSSL
#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/objects.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>
#endif

PG_FUNCTION_INFO_V1(pg_auth_have_webauthn);
PG_FUNCTION_INFO_V1(pg_auth_cbor_diag);
PG_FUNCTION_INFO_V1(pg_auth_webauthn_attestation);
PG_FUNCTION_INFO_V1(pg_auth_webauthn_assertion);

/* input bounds */
#define WA_MAX_ATTESTATION	(64 * 1024)
#define WA_MAX_AUTHDATA		(16 * 1024)
#define WA_MAX_SIGNATURE	1024
#define WA_MAX_PUBKEY		1024
#define WA_MAX_CRED_ID		1023
#define WA_MAX_X5C			5
#define WA_MAX_CERT			(8 * 1024)
#define CBOR_DIAG_MAX		(64 * 1024)

/* authenticator data flags */
#define AD_UP	0x01
#define AD_UV	0x04
#define AD_BE	0x08
#define AD_BS	0x10
#define AD_AT	0x40
#define AD_ED	0x80

/* COSE algorithms */
#define COSE_ES256	(-7)
#define COSE_EDDSA	(-8)
#define COSE_RS256	(-257)

#define wa_fail(...) \
	ereport(ERROR, \
			(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION), \
			 errmsg(__VA_ARGS__)))

static bytea *
arg_bytea(FunctionCallInfo fcinfo, int n, const char *what, int maxlen)
{
	bytea	   *b;

	if (PG_ARGISNULL(n))
		wa_fail("webauthn: %s is missing", what);
	b = PG_GETARG_BYTEA_PP(n);
	if (VARSIZE_ANY_EXHDR(b) > maxlen)
		wa_fail("webauthn: %s is too large", what);
	return b;
}

/* ----------------------------------------------------------------
 * auth._have_webauthn() RETURNS bool
 * ---------------------------------------------------------------- */
Datum
pg_auth_have_webauthn(PG_FUNCTION_ARGS)
{
#ifdef USE_OPENSSL
	PG_RETURN_BOOL(true);
#else
	PG_RETURN_BOOL(false);
#endif
}

/* ----------------------------------------------------------------
 * auth._cbor_diag(bytea) RETURNS text
 *
 * The CBOR item in diagnostic notation; raises 28000 on invalid CBOR.
 * Used by the regression tests (and fuzzing) of the decoder.
 * ---------------------------------------------------------------- */
Datum
pg_auth_cbor_diag(PG_FUNCTION_ARGS)
{
	bytea	   *in = arg_bytea(fcinfo, 0, "CBOR input", CBOR_DIAG_MAX);
	const char *err = NULL;
	CborItem   *item;
	StringInfoData buf;

	item = cbor_decode((const uint8 *) VARDATA_ANY(in), VARSIZE_ANY_EXHDR(in), NULL, &err);
	if (item == NULL)
		wa_fail("webauthn: %s", err);
	initStringInfo(&buf);
	cbor_to_diag(&buf, item);
	PG_RETURN_TEXT_P(cstring_to_text_with_len(buf.data, buf.len));
}

#ifdef USE_OPENSSL

/* ----------------------------------------------------------------
 * Authenticator data
 * ---------------------------------------------------------------- */
typedef struct AuthData
{
	const uint8 *rp_id_hash;
	uint8		flags;
	uint32		sign_count;
	const uint8 *aaguid;		/* attested credential data (AT) */
	const uint8 *cred_id;
	int			cred_id_len;
	const CborItem *cose;
} AuthData;

static bool
parse_auth_data(const uint8 *d, size_t n, AuthData *ad, const char **err)
{
	size_t		pos = 37;

	memset(ad, 0, sizeof(*ad));
	if (n < 37)
	{
		*err = "authenticator data is too short";
		return false;
	}
	ad->rp_id_hash = d;
	ad->flags = d[32];
	ad->sign_count = ((uint32) d[33] << 24) | ((uint32) d[34] << 16) |
		((uint32) d[35] << 8) | (uint32) d[36];
	if ((ad->flags & AD_BS) && !(ad->flags & AD_BE))
	{
		*err = "authenticator data flags are inconsistent (BS without BE)";
		return false;
	}
	if (ad->flags & AD_AT)
	{
		size_t		used;

		if (n - pos < 18)
		{
			*err = "attested credential data is truncated";
			return false;
		}
		ad->aaguid = d + pos;
		ad->cred_id_len = (d[pos + 16] << 8) | d[pos + 17];
		pos += 18;
		if (ad->cred_id_len == 0 || ad->cred_id_len > WA_MAX_CRED_ID ||
			n - pos < (size_t) ad->cred_id_len)
		{
			*err = "invalid credential ID length";
			return false;
		}
		ad->cred_id = d + pos;
		pos += ad->cred_id_len;
		ad->cose = cbor_decode(d + pos, n - pos, &used, err);
		if (ad->cose == NULL)
			return false;
		pos += used;
	}
	if (ad->flags & AD_ED)
	{
		size_t		used;
		CborItem   *ext = cbor_decode(d + pos, n - pos, &used, err);

		if (ext == NULL)
			return false;
		if (ext->type != CBOR_MAP)
		{
			*err = "authenticator extensions are not a map";
			return false;
		}
		pos += used;
	}
	if (pos != n)
	{
		*err = "trailing bytes in authenticator data";
		return false;
	}
	return true;
}

static void
sha256(const uint8 *d, size_t n, uint8 *out)
{
	unsigned int olen = 0;

	if (EVP_Digest(d, n, out, &olen, EVP_sha256(), NULL) != 1 || olen != 32)
	{
		ERR_clear_error();
		elog(ERROR, "SHA-256 failed");
	}
}

/* rpIdHash, UP and (when required) UV */
static void
check_auth_data(const AuthData *ad, const char *rp_id, bool require_uv)
{
	uint8		h[32];

	sha256((const uint8 *) rp_id, strlen(rp_id), h);
	if (memcmp(h, ad->rp_id_hash, 32) != 0)
		wa_fail("webauthn: the authenticator data is for another relying party (rpIdHash mismatch)");
	if (!(ad->flags & AD_UP))
		wa_fail("webauthn: user presence (UP) flag not set");
	if (require_uv && !(ad->flags & AD_UV))
		wa_fail("webauthn: user verification (UV) required but not performed");
}

/* ----------------------------------------------------------------
 * DER / SubjectPublicKeyInfo
 * ---------------------------------------------------------------- */
static const uint8 spki_p256_prefix[] = {
	0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01,
	0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00
};
static const uint8 spki_ed25519_prefix[] = {
	0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00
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
	appendBinaryStringInfo(out, d, n);
}

/* EVP_PKEY of a DER SubjectPublicKeyInfo, NULL if invalid */
static EVP_PKEY *
pkey_from_spki(const uint8 *der, size_t len)
{
	const unsigned char *p = der;
	EVP_PKEY   *pk;

	if (len == 0 || len > WA_MAX_PUBKEY)
		return NULL;
	pk = d2i_PUBKEY(NULL, &p, (long) len);
	if (pk != NULL && p != der + len)
	{
		EVP_PKEY_free(pk);
		pk = NULL;
	}
	ERR_clear_error();
	return pk;
}

static bool
cose_bytes(const CborItem *key, int64 label, size_t minlen, size_t maxlen,
		   const CborItem **out)
{
	const CborItem *v = cbor_map_get_int(key, label);

	if (v == NULL || v->type != CBOR_BYTES || v->len < minlen || v->len > maxlen)
		return false;
	*out = v;
	return true;
}

/*
 * The DER SubjectPublicKeyInfo of a COSE_Key (RFC 9052/9053, RFC 8230) of
 * a supported algorithm; checked by OpenSSL (the EC point must be on the
 * curve).  Fails with a reason.
 */
static void
spki_from_cose(const CborItem *key, int *alg_out, StringInfo spki)
{
	const CborItem *kty = cbor_map_get_int(key, 1);
	const CborItem *alg = cbor_map_get_int(key, 3);
	const CborItem *crv = cbor_map_get_int(key, -1);
	const CborItem *x;
	const CborItem *y;
	EVP_PKEY   *pk;
	int			bits;
	int			base;

	if (key == NULL || key->type != CBOR_MAP || kty == NULL || kty->type != CBOR_INT ||
		alg == NULL || alg->type != CBOR_INT)
		wa_fail("webauthn: the credential public key is not a valid COSE key");

	resetStringInfo(spki);
	if (kty->ival == 2 && alg->ival == COSE_ES256)
	{
		if (crv == NULL || crv->type != CBOR_INT || crv->ival != 1 ||
			!cose_bytes(key, -2, 32, 32, &x) || !cose_bytes(key, -3, 32, 32, &y))
			wa_fail("webauthn: invalid ES256 (P-256) COSE key");
		appendBinaryStringInfo(spki, spki_p256_prefix, sizeof(spki_p256_prefix));
		appendStringInfoChar(spki, 0x04);
		appendBinaryStringInfo(spki, x->data, 32);
		appendBinaryStringInfo(spki, y->data, 32);
	}
	else if (kty->ival == 1 && alg->ival == COSE_EDDSA)
	{
		if (crv == NULL || crv->type != CBOR_INT || crv->ival != 6 ||
			!cose_bytes(key, -2, 32, 32, &x))
			wa_fail("webauthn: invalid EdDSA COSE key (only Ed25519 is supported)");
		appendBinaryStringInfo(spki, spki_ed25519_prefix, sizeof(spki_ed25519_prefix));
		appendBinaryStringInfo(spki, x->data, 32);
	}
	else if (kty->ival == 3 && alg->ival == COSE_RS256)
	{
		const CborItem *n;
		const CborItem *e;
		StringInfoData rsakey;
		StringInfoData bitstr;
		StringInfoData seq;

		if (!cose_bytes(key, -1, 1, 513, &n) || !cose_bytes(key, -2, 1, 8, &e))
			wa_fail("webauthn: invalid RS256 COSE key");
		initStringInfo(&rsakey);
		der_uint(&rsakey, n->data, n->len);
		der_uint(&rsakey, e->data, e->len);
		initStringInfo(&bitstr);
		appendStringInfoChar(&bitstr, 0);
		der_header(&bitstr, 0x30, rsakey.len);
		appendBinaryStringInfo(&bitstr, rsakey.data, rsakey.len);
		initStringInfo(&seq);
		appendBinaryStringInfo(&seq, rsa_alg_id, sizeof(rsa_alg_id));
		der_header(&seq, 0x03, bitstr.len);
		appendBinaryStringInfo(&seq, bitstr.data, bitstr.len);
		der_header(spki, 0x30, seq.len);
		appendBinaryStringInfo(spki, seq.data, seq.len);
	}
	else
		wa_fail("webauthn: unsupported credential algorithm (kty %lld, alg %lld); ES256, EdDSA and RS256 are supported",
				(long long) kty->ival, (long long) alg->ival);

	pk = pkey_from_spki((const uint8 *) spki->data, spki->len);
	if (pk == NULL)
		wa_fail("webauthn: the credential public key is invalid");
	bits = EVP_PKEY_bits(pk);
	base = EVP_PKEY_base_id(pk);
	EVP_PKEY_free(pk);
	if (base == EVP_PKEY_RSA && (bits < 2048 || bits > 4096))
		wa_fail("webauthn: RSA credential keys must have 2048 to 4096 bits");
	*alg_out = (int) alg->ival;
}

/* Is the EVP key usable for this COSE algorithm? */
static bool
pkey_matches_alg(EVP_PKEY *pk, int alg)
{
	switch (alg)
	{
		case COSE_ES256:
			{
				unsigned char *der = NULL;
				int			len = i2d_PUBKEY(pk, &der);
				bool		ok;

				/* id-ecPublicKey with prime256v1, uncompressed point */
				ok = len == 91 && memcmp(der, spki_p256_prefix, sizeof(spki_p256_prefix)) == 0;
				if (der)
					OPENSSL_free(der);
				ERR_clear_error();
				return ok;
			}
		case COSE_EDDSA:
			return EVP_PKEY_base_id(pk) == EVP_PKEY_ED25519;
		case COSE_RS256:
			return EVP_PKEY_base_id(pk) == EVP_PKEY_RSA && EVP_PKEY_bits(pk) >= 2048;
	}
	return false;
}

/* verify sig over msg; false when invalid */
static bool
verify_sig(EVP_PKEY *pk, int alg, const uint8 *msg, size_t msglen,
		   const uint8 *sig, size_t siglen)
{
	EVP_MD_CTX *ctx;
	bool		ok = false;

	if (siglen == 0 || siglen > WA_MAX_SIGNATURE || !pkey_matches_alg(pk, alg))
		return false;
	ctx = EVP_MD_CTX_new();
	if (ctx == NULL)
		return false;
	if (EVP_DigestVerifyInit(ctx, NULL, alg == COSE_EDDSA ? NULL : EVP_sha256(), NULL, pk) == 1)
		ok = EVP_DigestVerify(ctx, sig, siglen, msg, msglen) == 1;
	EVP_MD_CTX_free(ctx);
	ERR_clear_error();
	return ok;
}

/* ----------------------------------------------------------------
 * Attestation statements
 * ---------------------------------------------------------------- */

/* X509 from DER, NULL if invalid */
static X509 *
cert_from_der(const CborItem *item)
{
	const unsigned char *p;
	X509	   *cert;

	if (item == NULL || item->type != CBOR_BYTES || item->len == 0 || item->len > WA_MAX_CERT)
		return NULL;
	p = item->data;
	cert = d2i_X509(NULL, &p, (long) item->len);
	if (cert != NULL && p != item->data + item->len)
	{
		X509_free(cert);
		cert = NULL;
	}
	ERR_clear_error();
	return cert;
}

/*
 * The packed attestation certificate requirements (WebAuthn section
 * 8.2.1); returns a reason, or NULL when they are met.
 */
static const char *
packed_cert_problem(X509 *cert, const uint8 *aaguid)
{
	const X509_NAME *subj = X509_get_subject_name(cert);
	int			idx;
	ASN1_OBJECT *oid;
	const char *problem = NULL;

	if (X509_get_version(cert) != 2)
		return "attestation certificate is not X.509 version 3";
	if (X509_get_extension_flags(cert) & EXFLAG_CA)
		return "attestation certificate is a CA certificate";
	idx = X509_NAME_get_index_by_NID(subj, NID_organizationalUnitName, -1);
	if (idx < 0)
		return "attestation certificate subject has no OU";
	{
		const ASN1_STRING *ou = X509_NAME_ENTRY_get_data(X509_NAME_get_entry(subj, idx));
		const char *want = "Authenticator Attestation";

		if (ou == NULL || ASN1_STRING_length(ou) != (int) strlen(want) ||
			memcmp(ASN1_STRING_get0_data(ou), want, strlen(want)) != 0)
			return "attestation certificate subject OU is not \"Authenticator Attestation\"";
	}
	if (X509_NAME_get_index_by_NID(subj, NID_countryName, -1) < 0 ||
		X509_NAME_get_index_by_NID(subj, NID_organizationName, -1) < 0 ||
		X509_NAME_get_index_by_NID(subj, NID_commonName, -1) < 0)
		return "attestation certificate subject lacks C, O or CN";

	/* id-fido-gen-ce-aaguid, when present, must match and not be critical */
	oid = OBJ_txt2obj("1.3.6.1.4.1.45724.1.1.4", 1);
	if (oid == NULL)
	{
		ERR_clear_error();
		return "could not look up the AAGUID extension";
	}
	idx = X509_get_ext_by_OBJ(cert, oid, -1);
	ASN1_OBJECT_free(oid);
	if (idx >= 0)
	{
		/* const in OpenSSL 4 (some 3.x functions still take non-const) */
		const X509_EXTENSION *ext = X509_get_ext(cert, idx);
		const ASN1_OCTET_STRING *v = X509_EXTENSION_get_data((X509_EXTENSION *) ext);
		const unsigned char *d = v ? ASN1_STRING_get0_data(v) : NULL;

		if (X509_EXTENSION_get_critical(ext))
			problem = "attestation certificate AAGUID extension is critical";
		else if (d == NULL || ASN1_STRING_length(v) != 18 || d[0] != 0x04 || d[1] != 16 ||
				 memcmp(d + 2, aaguid, 16) != 0)
			problem = "attestation certificate AAGUID does not match the authenticator data";
	}
	ERR_clear_error();
	return problem;
}

/* the x5c array of an attestation statement (1..WA_MAX_X5C certificates) */
static const CborItem *
get_x5c(const CborItem *stmt)
{
	const CborItem *x5c = cbor_map_get_text(stmt, "x5c");

	if (x5c == NULL)
		return NULL;
	if (x5c->type != CBOR_ARRAY || x5c->nitems < 1 || x5c->nitems > WA_MAX_X5C)
		wa_fail("webauthn: invalid x5c in attestation statement");
	return x5c;
}

/*
 * Verify the attestation statement; returns the attestation type
 * ("none", "self" or "basic").
 */
static const char *
verify_attestation(const char *fmt, const CborItem *stmt, const AuthData *ad,
				   const uint8 *authdata, size_t authdata_len, const uint8 *cdh,
				   int cred_alg, const StringInfo cred_spki)
{
	StringInfoData tbs;

	if (stmt->type != CBOR_MAP)
		wa_fail("webauthn: attStmt is not a map");

	initStringInfo(&tbs);
	appendBinaryStringInfo(&tbs, authdata, authdata_len);
	appendBinaryStringInfo(&tbs, cdh, 32);

	if (strcmp(fmt, "none") == 0)
	{
		if (stmt->nitems != 0)
			wa_fail("webauthn: attestation format \"none\" with a non-empty statement");
		return "none";
	}
	else if (strcmp(fmt, "packed") == 0)
	{
		const CborItem *alg = cbor_map_get_text(stmt, "alg");
		const CborItem *sig = cbor_map_get_text(stmt, "sig");
		const CborItem *x5c = get_x5c(stmt);
		EVP_PKEY   *pk;
		bool		ok;

		if (alg == NULL || alg->type != CBOR_INT || sig == NULL || sig->type != CBOR_BYTES)
			wa_fail("webauthn: packed attestation statement lacks alg or sig");
		if (cbor_map_get_text(stmt, "ecdaaKeyId") != NULL)
			wa_fail("webauthn: ECDAA attestation is not supported");
		if (x5c == NULL)
		{
			/* self attestation: signed with the credential key itself */
			if (alg->ival != cred_alg)
				wa_fail("webauthn: self attestation algorithm differs from the credential's");
			pk = pkey_from_spki((const uint8 *) cred_spki->data, cred_spki->len);
			if (pk == NULL)
				wa_fail("webauthn: the credential public key is invalid");
			ok = verify_sig(pk, cred_alg, (const uint8 *) tbs.data, tbs.len, sig->data, sig->len);
			EVP_PKEY_free(pk);
			if (!ok)
				wa_fail("webauthn: invalid self attestation signature");
			return "self";
		}
		else
		{
			X509	   *cert = cert_from_der(&x5c->items[0]);
			const char *problem;

			if (cert == NULL)
				wa_fail("webauthn: invalid attestation certificate");
			for (int i = 1; i < x5c->nitems; i++)
			{
				X509	   *c = cert_from_der(&x5c->items[i]);

				if (c == NULL)
				{
					X509_free(cert);
					wa_fail("webauthn: invalid certificate in x5c");
				}
				X509_free(c);
			}
			problem = packed_cert_problem(cert, ad->aaguid);
			if (problem == NULL)
			{
				pk = X509_get0_pubkey(cert);
				if (pk == NULL ||
					!verify_sig(pk, (int) alg->ival, (const uint8 *) tbs.data, tbs.len, sig->data, sig->len))
					problem = "invalid packed attestation signature";
			}
			X509_free(cert);
			ERR_clear_error();
			if (problem)
				wa_fail("webauthn: %s", problem);
			return "basic";
		}
	}
	else if (strcmp(fmt, "fido-u2f") == 0)
	{
		const CborItem *sig = cbor_map_get_text(stmt, "sig");
		const CborItem *x5c = get_x5c(stmt);
		X509	   *cert;
		EVP_PKEY   *pk;
		StringInfoData vd;
		bool		ok;

		if (sig == NULL || sig->type != CBOR_BYTES || x5c == NULL || x5c->nitems != 1)
			wa_fail("webauthn: fido-u2f attestation statement needs sig and exactly one certificate");
		if (cred_alg != COSE_ES256)
			wa_fail("webauthn: fido-u2f attestation needs an ES256 credential");
		cert = cert_from_der(&x5c->items[0]);
		if (cert == NULL)
			wa_fail("webauthn: invalid attestation certificate");
		/* 0x00 || rpIdHash || clientDataHash || credentialId || 0x04 || x || y */
		initStringInfo(&vd);
		appendStringInfoChar(&vd, 0);
		appendBinaryStringInfo(&vd, ad->rp_id_hash, 32);
		appendBinaryStringInfo(&vd, cdh, 32);
		appendBinaryStringInfo(&vd, ad->cred_id, ad->cred_id_len);
		appendBinaryStringInfo(&vd, cred_spki->data + sizeof(spki_p256_prefix), 65);
		pk = X509_get0_pubkey(cert);
		ok = pk != NULL &&
			verify_sig(pk, COSE_ES256, (const uint8 *) vd.data, vd.len, sig->data, sig->len);
		X509_free(cert);
		ERR_clear_error();
		if (!ok)
			wa_fail("webauthn: invalid fido-u2f attestation signature");
		return "basic";
	}
	wa_fail("webauthn: unsupported attestation format \"%s\" (none, packed and fido-u2f are supported)", fmt);
	return NULL;				/* keep compiler quiet */
}

static const uint8 *
cdh_arg(FunctionCallInfo fcinfo, int n)
{
	bytea	   *b;

	if (PG_ARGISNULL(n))
		wa_fail("webauthn: client data hash is missing");
	b = PG_GETARG_BYTEA_PP(n);
	if (VARSIZE_ANY_EXHDR(b) != 32)
		wa_fail("webauthn: client data hash must be 32 bytes");
	return (const uint8 *) VARDATA_ANY(b);
}

static char *
rp_id_arg(FunctionCallInfo fcinfo, int n)
{
	char	   *s;

	if (PG_ARGISNULL(n))
		wa_fail("webauthn: relying party ID is missing");
	s = text_to_cstring(PG_GETARG_TEXT_PP(n));
	if (s[0] == '\0' || strlen(s) > 253)
		wa_fail("webauthn: invalid relying party ID");
	return s;
}

#endif							/* USE_OPENSSL */

#ifndef USE_OPENSSL
static void
no_openssl(void)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("pg_auth was built without OpenSSL"),
			 errhint("WebAuthn needs a server built with OpenSSL.")));
}
#endif

/* ----------------------------------------------------------------
 * auth._webauthn_attestation(attestation_object bytea, client_data_hash bytea,
 *     rp_id text, require_uv boolean,
 *     OUT credential_id bytea, OUT public_key bytea, OUT alg int,
 *     OUT sign_count bigint, OUT aaguid uuid, OUT fmt text,
 *     OUT attestation_type text, OUT flags int)
 *
 * Registration steps 11-21 of WebAuthn section 7.1 for a client data hash
 * already checked by the caller.
 * ---------------------------------------------------------------- */
Datum
pg_auth_webauthn_attestation(PG_FUNCTION_ARGS)
{
#ifdef USE_OPENSSL
	bytea	   *obj = arg_bytea(fcinfo, 0, "attestation object", WA_MAX_ATTESTATION);
	const uint8 *cdh = cdh_arg(fcinfo, 1);
	char	   *rp_id = rp_id_arg(fcinfo, 2);
	bool		require_uv = PG_ARGISNULL(3) ? false : PG_GETARG_BOOL(3);
	const char *err = NULL;
	CborItem   *att;
	const CborItem *fmt;
	const CborItem *stmt;
	const CborItem *authdata;
	AuthData	ad;
	StringInfoData spki;
	int			alg = 0;
	char	   *fmtstr;
	const char *atype;
	TupleDesc	tupdesc;
	Datum		values[8];
	bool		nulls[8] = {0};
	pg_uuid_t  *aaguid;
	bytea	   *cid;
	bytea	   *pkb;

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	att = cbor_decode((const uint8 *) VARDATA_ANY(obj), VARSIZE_ANY_EXHDR(obj), NULL, &err);
	if (att == NULL)
		wa_fail("webauthn: invalid attestation object: %s", err);
	fmt = cbor_map_get_text(att, "fmt");
	stmt = cbor_map_get_text(att, "attStmt");
	authdata = cbor_map_get_text(att, "authData");
	if (att->type != CBOR_MAP || fmt == NULL || fmt->type != CBOR_TEXT || fmt->len == 0 ||
		fmt->len > 32 || stmt == NULL || authdata == NULL || authdata->type != CBOR_BYTES ||
		authdata->len > WA_MAX_AUTHDATA)
		wa_fail("webauthn: the attestation object needs fmt, attStmt and authData");
	if (!parse_auth_data(authdata->data, authdata->len, &ad, &err))
		wa_fail("webauthn: invalid authenticator data: %s", err);
	if (!(ad.flags & AD_AT) || ad.cose == NULL)
		wa_fail("webauthn: the authenticator data has no attested credential");
	check_auth_data(&ad, rp_id, require_uv);

	initStringInfo(&spki);
	spki_from_cose(ad.cose, &alg, &spki);

	fmtstr = pnstrdup((const char *) fmt->data, fmt->len);
	atype = verify_attestation(fmtstr, stmt, &ad, authdata->data, authdata->len, cdh, alg, &spki);

	cid = palloc(VARHDRSZ + ad.cred_id_len);
	SET_VARSIZE(cid, VARHDRSZ + ad.cred_id_len);
	memcpy(VARDATA(cid), ad.cred_id, ad.cred_id_len);
	pkb = palloc(VARHDRSZ + spki.len);
	SET_VARSIZE(pkb, VARHDRSZ + spki.len);
	memcpy(VARDATA(pkb), spki.data, spki.len);
	aaguid = palloc(sizeof(pg_uuid_t));
	memcpy(aaguid->data, ad.aaguid, 16);

	values[0] = PointerGetDatum(cid);
	values[1] = PointerGetDatum(pkb);
	values[2] = Int32GetDatum(alg);
	values[3] = Int64GetDatum((int64) ad.sign_count);
	values[4] = UUIDPGetDatum(aaguid);
	values[5] = CStringGetTextDatum(fmtstr);
	values[6] = CStringGetTextDatum(atype);
	values[7] = Int32GetDatum((int32) ad.flags);
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(BlessTupleDesc(tupdesc), values, nulls)));
#else
	no_openssl();
	PG_RETURN_NULL();
#endif
}

/* ----------------------------------------------------------------
 * auth._webauthn_assertion(authenticator_data bytea, client_data_hash bytea,
 *     signature bytea, rp_id text, require_uv boolean, public_key bytea,
 *     alg int, OUT sign_count bigint, OUT flags int)
 *
 * Authentication steps 13-21 of WebAuthn section 7.2 (the caller checks
 * the credential, the client data and the signature counter).
 * ---------------------------------------------------------------- */
Datum
pg_auth_webauthn_assertion(PG_FUNCTION_ARGS)
{
#ifdef USE_OPENSSL
	bytea	   *adb = arg_bytea(fcinfo, 0, "authenticator data", WA_MAX_AUTHDATA);
	const uint8 *cdh = cdh_arg(fcinfo, 1);
	bytea	   *sig = arg_bytea(fcinfo, 2, "signature", WA_MAX_SIGNATURE);
	char	   *rp_id = rp_id_arg(fcinfo, 3);
	bool		require_uv = PG_ARGISNULL(4) ? false : PG_GETARG_BOOL(4);
	bytea	   *pub = arg_bytea(fcinfo, 5, "public key", WA_MAX_PUBKEY);
	int			alg = PG_ARGISNULL(6) ? 0 : PG_GETARG_INT32(6);
	const char *err = NULL;
	AuthData	ad;
	StringInfoData tbs;
	EVP_PKEY   *pk;
	bool		ok;
	TupleDesc	tupdesc;
	Datum		values[2];
	bool		nulls[2] = {0};

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	if (!parse_auth_data((const uint8 *) VARDATA_ANY(adb), VARSIZE_ANY_EXHDR(adb), &ad, &err))
		wa_fail("webauthn: invalid authenticator data: %s", err);
	if (ad.flags & AD_AT)
		wa_fail("webauthn: unexpected attested credential data in an assertion");
	check_auth_data(&ad, rp_id, require_uv);

	pk = pkey_from_spki((const uint8 *) VARDATA_ANY(pub), VARSIZE_ANY_EXHDR(pub));
	if (pk == NULL)
		wa_fail("webauthn: the stored public key is invalid");
	initStringInfo(&tbs);
	appendBinaryStringInfo(&tbs, VARDATA_ANY(adb), VARSIZE_ANY_EXHDR(adb));
	appendBinaryStringInfo(&tbs, cdh, 32);
	ok = verify_sig(pk, alg, (const uint8 *) tbs.data, tbs.len,
					(const uint8 *) VARDATA_ANY(sig), VARSIZE_ANY_EXHDR(sig));
	EVP_PKEY_free(pk);
	if (!ok)
		wa_fail("webauthn: invalid assertion signature");

	values[0] = Int64GetDatum((int64) ad.sign_count);
	values[1] = Int32GetDatum((int32) ad.flags);
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(BlessTupleDesc(tupdesc), values, nulls)));
#else
	no_openssl();
	PG_RETURN_NULL();
#endif
}
