/*-------------------------------------------------------------------------
 *
 * auth_saml.c
 *	  SAML 2.0 single sign-on for pg_auth: the XML and cryptography parts.
 *
 *	  The SAML protocol logic (relay states, InResponseTo, issuer, audience,
 *	  recipient and time checks, the replay cache, users and sessions) is SQL
 *	  in pg_auth--1.0.sql.  This file provides the parts SQL cannot do:
 *
 *	  auth._saml_verify_response(saml_response, certificates, allow_sha1, max_size)
 *	    decodes and parses an HTTP-POST binding SAMLResponse, verifies its
 *	    XML signature(s) (XML-DSig with exclusive canonicalization) against
 *	    the identity provider's configured certificates and returns what the
 *	    SQL layer needs as JSON.  Only content inside the verified element is
 *	    returned.
 *	  auth._saml_parse_metadata(xml)
 *	    reads an identity provider's metadata (entity id, SSO URL, signing
 *	    certificates, NameID formats).
 *	  auth._saml_sign(data, key_pem)
 *	    RSA-SHA256 signature of an HTTP-Redirect binding query (when the
 *	    service provider has a signing key).
 *
 *	  Hardening (see README "SAML 2.0 single sign-on"):
 *	  - no DTDs at all: documents containing a DOCTYPE or ENTITY declaration
 *	    are refused before and during parsing (no entity expansion, XXE or
 *	    network access; XML_PARSE_NONET and a deny-all entity loader too);
 *	    the input is always parsed as UTF-8 whatever it declares;
 *	  - signature wrapping: the signed element must be the root Response or
 *	    the single Assertion directly inside it, the enveloped Signature must
 *	    be its direct child, the one Reference must point at that element's
 *	    own ID, ID attributes must be unique in the document, and only the
 *	    enveloped-signature and exclusive c14n transforms are accepted;
 *	  - keys come only from the provider's configured certificates (KeyInfo
 *	    in the message is ignored); RSA keys under 2048 bits are refused;
 *	    SHA-1 is refused unless allow_sha1;
 *	  - text is read from all text nodes of an element (comments inside a
 *	    NameID do not truncate it), elements inside NameID are refused;
 *	  - encrypted assertions / NameIDs are refused with a clear error.
 *
 *	  libxml2 state: these functions run wherever auth.http_request runs,
 *	  normally the pg_restapi background worker (via SPI), or a regular
 *	  backend when called from SQL.  Both are single-threaded.  libxml2's
 *	  error handlers and external entity loader are process-global, and core
 *	  PostgreSQL (xml.c) installs its own structured error handler while its
 *	  XML functions run; so every call here saves the current handlers,
 *	  installs ours (which only records the message, never longjmps out of
 *	  libxml2) and restores them in PG_FINALLY, and frees every libxml2 and
 *	  OpenSSL object there too (libxml2 allocates with malloc, not palloc).
 *	  We do not use core's pg_xml_init(), so SAML does not depend on core
 *	  being configured with libxml.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_auth/auth_saml.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "catalog/pg_type.h"
#include "common/base64.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/jsonb.h"

#ifdef USE_PG_AUTH_SAML
#include <libxml/c14n.h>
#include <libxml/parser.h>
#include <libxml/parserInternals.h>
#include <libxml/tree.h>
#include <libxml/xmlerror.h>
#include <libxml/xmlIO.h>
#include <libxml/xmlversion.h>

#include <openssl/bn.h>
#include <openssl/crypto.h>
#include <openssl/ec.h>
#include <openssl/ecdsa.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>

#if LIBXML_VERSION < 20900
#error "SAML support in pg_auth needs libxml2 2.9 or later"
#endif
#endif

PG_FUNCTION_INFO_V1(pg_auth_saml_available);
PG_FUNCTION_INFO_V1(pg_auth_saml_verify_response);
PG_FUNCTION_INFO_V1(pg_auth_saml_parse_metadata);
PG_FUNCTION_INFO_V1(pg_auth_saml_sign);

/* SQLSTATE of rejected SAML messages (caught by the SQL layer) */
#define ERRCODE_SAML_INVALID	MAKE_SQLSTATE('S','A','M','L','0')

Datum
pg_auth_saml_available(PG_FUNCTION_ARGS)
{
#ifdef USE_PG_AUTH_SAML
	PG_RETURN_BOOL(true);
#else
	PG_RETURN_BOOL(false);
#endif
}

#ifndef USE_PG_AUTH_SAML

static void
no_saml(void)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("SAML 2.0 is not available: pg_auth was built without libxml2 or OpenSSL")));
}

Datum
pg_auth_saml_verify_response(PG_FUNCTION_ARGS)
{
	no_saml();
	PG_RETURN_NULL();
}

Datum
pg_auth_saml_parse_metadata(PG_FUNCTION_ARGS)
{
	no_saml();
	PG_RETURN_NULL();
}

Datum
pg_auth_saml_sign(PG_FUNCTION_ARGS)
{
	no_saml();
	PG_RETURN_NULL();
}

#else							/* USE_PG_AUTH_SAML */

#define NS_SAMLP	"urn:oasis:names:tc:SAML:2.0:protocol"
#define NS_SAML		"urn:oasis:names:tc:SAML:2.0:assertion"
#define NS_MD		"urn:oasis:names:tc:SAML:2.0:metadata"
#define NS_DS		"http://www.w3.org/2000/09/xmldsig#"
#define NS_EXC		"http://www.w3.org/2001/10/xml-exc-c14n#"

#define ALG_EXC_C14N	"http://www.w3.org/2001/10/xml-exc-c14n#"
#define ALG_ENVELOPED	"http://www.w3.org/2000/09/xmldsig#enveloped-signature"

#define SAML_MAX_CERTS		10
#define SAML_MAX_ATTRS		200
#define SAML_MAX_VALUES		100
#define SAML_MAX_TEXT		65536
#define SAML_MAX_XML		(4 * 1024 * 1024)

#define saml_reject(...) \
	ereport(ERROR, (errcode(ERRCODE_SAML_INVALID), errmsg(__VA_ARGS__)))

/* ----------------------------------------------------------------
 * libxml2 global state
 * ---------------------------------------------------------------- */

typedef struct SamlXmlState
{
	xmlStructuredErrorFunc serror;
	void	   *serror_ctx;
	xmlGenericErrorFunc gerror;
	void	   *gerror_ctx;
	xmlExternalEntityLoader loader;
	bool		saved;
} SamlXmlState;

static char saml_xml_errmsg[256];
static bool saml_dtd_seen;
static bool saml_xml_initialized = false;

#if LIBXML_VERSION >= 21200
static void
saml_structured_error(void *ctx, const xmlError *err)
#else
static void
saml_structured_error(void *ctx, xmlErrorPtr err)
#endif
{
	/* keep the first error; never ereport (we are inside libxml2) */
	if (saml_xml_errmsg[0] == '\0' && err != NULL && err->message != NULL)
	{
		size_t		n;

		strlcpy(saml_xml_errmsg, err->message, sizeof(saml_xml_errmsg));
		n = strlen(saml_xml_errmsg);
		while (n > 0 && (saml_xml_errmsg[n - 1] == '\n' || saml_xml_errmsg[n - 1] == ' '))
			saml_xml_errmsg[--n] = '\0';
	}
}

static void
saml_generic_error(void *ctx, const char *msg,...)
{
	/* swallowed: structured errors carry the information */
}

static xmlParserInputPtr
saml_deny_loader(const char *URL, const char *ID, xmlParserCtxtPtr ctxt)
{
	saml_dtd_seen = true;
	return NULL;
}

/*
 * Newer libxml2 releases deprecate the process-global error and entity
 * loader settings (in favour of per-context ones that older releases lack);
 * core's xml.c uses the same calls.  Keep the build warning-free.
 */
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"
#endif

static void
saml_xml_enter(SamlXmlState *st)
{
	if (!saml_xml_initialized)
	{
		xmlInitParser();
		saml_xml_initialized = true;
	}
	saml_xml_errmsg[0] = '\0';
	saml_dtd_seen = false;
	st->serror = xmlStructuredError;
	st->serror_ctx = xmlStructuredErrorContext;
	st->gerror = xmlGenericError;
	st->gerror_ctx = xmlGenericErrorContext;
	st->loader = xmlGetExternalEntityLoader();
	st->saved = true;
	xmlSetStructuredErrorFunc(NULL, saml_structured_error);
	xmlSetGenericErrorFunc(NULL, saml_generic_error);
	xmlSetExternalEntityLoader(saml_deny_loader);
}

static void
saml_xml_leave(SamlXmlState *st)
{
	if (!st->saved)
		return;
	xmlSetStructuredErrorFunc(st->serror_ctx, st->serror);
	xmlSetGenericErrorFunc(st->gerror_ctx, st->gerror);
	xmlSetExternalEntityLoader(st->loader);
	st->saved = false;
}

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

/* SAX hooks: any DTD content stops the parser */
static void
saml_sax_internal_subset(void *ctx, const xmlChar *name, const xmlChar *ExternalID,
						 const xmlChar *SystemID)
{
	saml_dtd_seen = true;
	xmlStopParser((xmlParserCtxtPtr) ctx);
}

static void
saml_sax_entity_decl(void *ctx, const xmlChar *name, int type, const xmlChar *publicId,
					 const xmlChar *systemId, xmlChar *content)
{
	saml_dtd_seen = true;
	xmlStopParser((xmlParserCtxtPtr) ctx);
}

static bool
contains(const char *buf, size_t len, const char *needle)
{
	size_t		nl = strlen(needle);

	for (size_t i = 0; i + nl <= len; i++)
		if (buf[i] == needle[0] && memcmp(buf + i, needle, nl) == 0)
			return true;
	return false;
}

/*
 * Parse a SAML message or metadata document.  Errors are raised (the caller
 * frees the returned document in its PG_FINALLY).
 */
static xmlDocPtr
saml_parse(const char *buf, size_t len, const char *what)
{
	xmlParserCtxtPtr ctxt;
	xmlDocPtr	doc;
	bool		wellformed;

	if (len == 0)
		saml_reject("%s is empty", what);
	if (len > SAML_MAX_XML)
		saml_reject("%s is too large", what);
	if (memchr(buf, '\0', len) != NULL)
		saml_reject("%s is not UTF-8 XML", what);
	if (contains(buf, len, "<!DOCTYPE") || contains(buf, len, "<!ENTITY"))
		saml_reject("%s contains a DTD (DOCTYPE), which is not allowed", what);

	ctxt = xmlNewParserCtxt();
	if (ctxt == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("could not allocate an XML parser")));
	ctxt->sax->internalSubset = saml_sax_internal_subset;
	ctxt->sax->externalSubset = saml_sax_internal_subset;
	ctxt->sax->entityDecl = saml_sax_entity_decl;
	doc = xmlCtxtReadMemory(ctxt, buf, (int) len, NULL, "UTF-8",
							XML_PARSE_NONET | XML_PARSE_NOERROR | XML_PARSE_NOWARNING);
	wellformed = ctxt->wellFormed;
	xmlFreeParserCtxt(ctxt);

	if (doc != NULL && (saml_dtd_seen || doc->intSubset != NULL || doc->extSubset != NULL))
	{
		xmlFreeDoc(doc);
		saml_reject("%s contains a DTD (DOCTYPE), which is not allowed", what);
	}
	if (saml_dtd_seen)
	{
		if (doc)
			xmlFreeDoc(doc);
		saml_reject("%s contains a DTD (DOCTYPE), which is not allowed", what);
	}
	if (doc == NULL || !wellformed || xmlDocGetRootElement(doc) == NULL)
	{
		if (doc)
			xmlFreeDoc(doc);
		saml_reject("%s is not well-formed XML%s%s", what,
					saml_xml_errmsg[0] ? ": " : "", saml_xml_errmsg);
	}
	return doc;
}

/* ----------------------------------------------------------------
 * Tree helpers
 * ---------------------------------------------------------------- */

static bool
el_is(xmlNodePtr n, const char *ns, const char *name)
{
	return n != NULL && n->type == XML_ELEMENT_NODE && n->ns != NULL && n->ns->href != NULL &&
		strcmp((const char *) n->ns->href, ns) == 0 &&
		strcmp((const char *) n->name, name) == 0;
}

static int
child_count(xmlNodePtr parent, const char *ns, const char *name)
{
	int			n = 0;

	for (xmlNodePtr c = parent->children; c; c = c->next)
		if (el_is(c, ns, name))
			n++;
	return n;
}

/* The single child element ns:name, NULL if absent; raises if repeated. */
static xmlNodePtr
child_one(xmlNodePtr parent, const char *ns, const char *name)
{
	xmlNodePtr	found = NULL;

	for (xmlNodePtr c = parent->children; c; c = c->next)
		if (el_is(c, ns, name))
		{
			if (found)
				saml_reject("SAML message has more than one %s element in %s", name,
							(const char *) parent->name);
			found = c;
		}
	return found;
}

/* A UTF-8 string from the document, converted to the database encoding. */
static char *
to_server(const char *utf8, size_t len)
{
	char	   *s = pnstrdup(utf8, len);

	if (strlen(s) != len)
		saml_reject("SAML message contains a NUL character");
	if (!pg_verify_mbstr(PG_UTF8, s, (int) len, true))
		saml_reject("SAML message contains invalid UTF-8");
	return pg_any_to_server(s, (int) len, PG_UTF8);
}

/* Value of the un-namespaced attribute name, or NULL. */
static char *
attr(xmlNodePtr n, const char *name)
{
	xmlChar    *v = xmlGetNoNsProp(n, (const xmlChar *) name);
	char	   *s;
	size_t		len;

	if (v == NULL)
		return NULL;
	s = pstrdup((const char *) v);
	xmlFree(v);
	len = strlen(s);
	if (len > SAML_MAX_TEXT)
		saml_reject("SAML attribute %s is too long", name);
	return to_server(s, len);
}

/*
 * The text of an element: all its text and CDATA children concatenated
 * (comments and processing instructions are skipped, not treated as the end
 * of the text).  Child elements raise unless *has_elements is given, in
 * which case it is set and NULL returned.
 */
static char *
el_text(xmlNodePtr n, bool *has_elements)
{
	StringInfoData buf;

	initStringInfo(&buf);
	for (xmlNodePtr c = n->children; c; c = c->next)
	{
		switch (c->type)
		{
			case XML_TEXT_NODE:
			case XML_CDATA_SECTION_NODE:
				if (c->content)
					appendStringInfoString(&buf, (const char *) c->content);
				if (buf.len > SAML_MAX_TEXT)
					saml_reject("SAML element %s has too much text", (const char *) n->name);
				break;
			case XML_COMMENT_NODE:
			case XML_PI_NODE:
				break;
			case XML_ELEMENT_NODE:
				if (has_elements)
				{
					*has_elements = true;
					return NULL;
				}
				saml_reject("SAML element %s must contain only text", (const char *) n->name);
				break;
			default:
				saml_reject("SAML element %s has unexpected content", (const char *) n->name);
		}
	}
	if (has_elements)
		*has_elements = false;
	return to_server(buf.data, buf.len);
}

/* Text with all XML whitespace removed (base64 content). */
static char *
el_text_nows(xmlNodePtr n)
{
	char	   *s = el_text(n, NULL);
	char	   *d = s;

	for (char *p = s; *p; p++)
		if (*p != ' ' && *p != '\t' && *p != '\r' && *p != '\n')
			*d++ = *p;
	*d = '\0';
	return s;
}

static unsigned char *
b64_decode(const char *s, int *outlen, const char *what)
{
	int			len = strlen(s);
	int			max = pg_b64_dec_len(len);
	unsigned char *out = palloc(max + 1);
	int			n;

	n = pg_b64_decode(s, len, (uint8 *) out, max);
	if (n < 0 || len == 0)
		saml_reject("%s is not valid base64", what);
	*outlen = n;
	return out;
}

/* ----------------------------------------------------------------
 * Document checks
 * ---------------------------------------------------------------- */

typedef struct DocScan
{
	char	  **ids;
	int			nids;
	int			maxids;
	int			nassertions;
	int			nencrypted;
} DocScan;

static void
scan_doc(xmlNodePtr n, DocScan *scan, int depth)
{
	check_stack_depth();
	if (depth > 200)
		saml_reject("SAML message is nested too deeply");
	for (; n; n = n->next)
	{
		if (n->type == XML_ENTITY_REF_NODE || n->type == XML_ENTITY_NODE ||
			n->type == XML_DTD_NODE || n->type == XML_ENTITY_DECL)
			saml_reject("SAML message contains entity references");
		if (n->type != XML_ELEMENT_NODE)
			continue;
		if (el_is(n, NS_SAML, "Assertion"))
			scan->nassertions++;
		if (el_is(n, NS_SAML, "EncryptedAssertion") || el_is(n, NS_SAML, "EncryptedID") ||
			el_is(n, NS_SAML, "EncryptedAttribute"))
			scan->nencrypted++;
		for (xmlAttrPtr a = n->properties; a; a = a->next)
		{
			if (a->ns == NULL &&
				(strcmp((const char *) a->name, "ID") == 0 ||
				 strcmp((const char *) a->name, "Id") == 0 ||
				 strcmp((const char *) a->name, "id") == 0))
			{
				xmlChar    *v = xmlNodeListGetString(n->doc, a->children, 1);

				if (scan->nids >= scan->maxids)
				{
					scan->maxids *= 2;
					scan->ids = repalloc(scan->ids, sizeof(char *) * scan->maxids);
				}
				scan->ids[scan->nids++] = pstrdup(v ? (const char *) v : "");
				if (v)
					xmlFree(v);
			}
		}
		scan_doc(n->children, scan, depth + 1);
	}
}

static int
cmp_str(const void *a, const void *b)
{
	return strcmp(*(char *const *) a, *(char *const *) b);
}

/* ----------------------------------------------------------------
 * Canonicalization (exclusive XML c14n 1.0, without comments)
 * ---------------------------------------------------------------- */

typedef struct C14NScope
{
	xmlNodePtr	root;			/* canonicalize this subtree ... */
	xmlNodePtr	exclude;		/* ... without this one (enveloped signature) */
} C14NScope;

static int
c14n_visible(void *user_data, xmlNodePtr node, xmlNodePtr parent)
{
	C14NScope  *sc = (C14NScope *) user_data;
	xmlNodePtr	n;

	if (node == NULL)
		return 0;
	/* namespace and attribute nodes belong to their element */
	if (node->type == XML_NAMESPACE_DECL || node->type == XML_ATTRIBUTE_NODE)
		n = parent;
	else
		n = node;
	for (; n != NULL; n = n->parent)
	{
		if (sc->exclude != NULL && n == sc->exclude)
			return 0;
		if (n == sc->root)
			return 1;
		if (n->type == XML_DOCUMENT_NODE)
			break;
	}
	return 0;
}

/* InclusiveNamespaces PrefixList of a c14n method/transform element (palloc'd, NULL-terminated) */
static xmlChar **
prefix_list(xmlNodePtr method)
{
	xmlNodePtr	inc = child_one(method, NS_EXC, "InclusiveNamespaces");
	char	   *list;
	xmlChar   **out;
	int			n = 0;
	char	   *tok;
	char	   *save;

	if (inc == NULL)
		return NULL;
	list = attr(inc, "PrefixList");
	if (list == NULL)
		return NULL;
	out = palloc0(sizeof(xmlChar *) * (strlen(list) / 2 + 2));
	for (tok = strtok_r(list, " \t\r\n", &save); tok; tok = strtok_r(NULL, " \t\r\n", &save))
		out[n++] = (xmlChar *) pstrdup(tok);
	out[n] = NULL;
	return out;
}

static unsigned char *
c14n(xmlDocPtr doc, xmlNodePtr root, xmlNodePtr exclude, xmlChar **prefixes, int *outlen)
{
	C14NScope	sc = {root, exclude};
	xmlOutputBufferPtr ob = xmlAllocOutputBuffer(NULL);
	unsigned char *out = NULL;
	int			ret;

	if (ob == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("could not allocate an XML output buffer")));
	ret = xmlC14NExecute(doc, c14n_visible, &sc, XML_C14N_EXCLUSIVE_1_0, prefixes, 0, ob);
	if (ret >= 0)
	{
		const xmlChar *content = xmlOutputBufferGetContent(ob);
		size_t		size = xmlOutputBufferGetSize(ob);

		if (content != NULL && size <= (size_t) SAML_MAX_XML)
		{
			out = palloc(size + 1);
			memcpy(out, content, size);
			out[size] = '\0';
			*outlen = (int) size;
		}
	}
	xmlOutputBufferClose(ob);
	if (out == NULL)
		saml_reject("could not canonicalize the signed XML%s%s",
					saml_xml_errmsg[0] ? ": " : "", saml_xml_errmsg);
	return out;
}

/* ----------------------------------------------------------------
 * Signatures
 * ---------------------------------------------------------------- */

typedef struct SamlCrypto
{
	X509	   *certs[SAML_MAX_CERTS];
	int			ncerts;
	EVP_MD_CTX *mdctx;
	ECDSA_SIG  *ecsig;
	BIGNUM	   *r;
	BIGNUM	   *s;
} SamlCrypto;

static void
crypto_free(SamlCrypto *c)
{
	for (int i = 0; i < c->ncerts; i++)
		X509_free(c->certs[i]);
	c->ncerts = 0;
	if (c->mdctx)
		EVP_MD_CTX_free(c->mdctx);
	c->mdctx = NULL;
	if (c->ecsig)
		ECDSA_SIG_free(c->ecsig);
	c->ecsig = NULL;
	BN_free(c->r);
	BN_free(c->s);
	c->r = c->s = NULL;
	ERR_clear_error();
}

static X509 *
load_cert(const char *b64, const char *what)
{
	int			len;
	unsigned char *der = b64_decode(b64, &len, what);
	const unsigned char *p = der;
	X509	   *x = d2i_X509(NULL, &p, len);

	if (x == NULL || p != der + len)
	{
		X509_free(x);
		ERR_clear_error();
		saml_reject("%s is not a DER X.509 certificate", what);
	}
	return x;
}

static const EVP_MD *
digest_alg(const char *uri, bool allow_sha1)
{
	if (uri == NULL)
		return NULL;
	if (strcmp(uri, "http://www.w3.org/2001/04/xmlenc#sha256") == 0)
		return EVP_sha256();
	if (strcmp(uri, "http://www.w3.org/2001/04/xmldsig-more#sha384") == 0)
		return EVP_sha384();
	if (strcmp(uri, "http://www.w3.org/2001/04/xmlenc#sha512") == 0)
		return EVP_sha512();
	if (allow_sha1 && strcmp(uri, "http://www.w3.org/2000/09/xmldsig#sha1") == 0)
		return EVP_sha1();
	return NULL;
}

/* signature algorithm URI -> digest and key type (EVP_PKEY_RSA / EVP_PKEY_EC) */
static const EVP_MD *
signature_alg(const char *uri, bool allow_sha1, int *keytype)
{
	static const struct
	{
		const char *uri;
		int			keytype;
		int			bits;
	}			algs[] = {
		{"http://www.w3.org/2001/04/xmldsig-more#rsa-sha256", EVP_PKEY_RSA, 256},
		{"http://www.w3.org/2001/04/xmldsig-more#rsa-sha384", EVP_PKEY_RSA, 384},
		{"http://www.w3.org/2001/04/xmldsig-more#rsa-sha512", EVP_PKEY_RSA, 512},
		{"http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha256", EVP_PKEY_EC, 256},
		{"http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha384", EVP_PKEY_EC, 384},
		{"http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha512", EVP_PKEY_EC, 512},
		{"http://www.w3.org/2000/09/xmldsig#rsa-sha1", EVP_PKEY_RSA, 1},
		{"http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha1", EVP_PKEY_EC, 1},
	};

	if (uri == NULL)
		return NULL;
	for (int i = 0; i < lengthof(algs); i++)
		if (strcmp(uri, algs[i].uri) == 0)
		{
			*keytype = algs[i].keytype;
			switch (algs[i].bits)
			{
				case 256:
					return EVP_sha256();
				case 384:
					return EVP_sha384();
				case 512:
					return EVP_sha512();
				default:
					return allow_sha1 ? EVP_sha1() : NULL;
			}
		}
	return NULL;
}

/* Does sig (an XML-DSig SignatureValue) verify data with one of the certificates? */
static bool
verify_with_certs(SamlCrypto *c, const EVP_MD *md, int keytype,
				  const unsigned char *data, int datalen,
				  const unsigned char *sig, int siglen)
{
	for (int i = 0; i < c->ncerts; i++)
	{
		EVP_PKEY   *pkey = X509_get0_pubkey(c->certs[i]);
		const unsigned char *s = sig;
		size_t		slen = siglen;
		unsigned char *der = NULL;
		int			ok;

		if (pkey == NULL || EVP_PKEY_base_id(pkey) != keytype)
			continue;
		if (keytype == EVP_PKEY_RSA && EVP_PKEY_bits(pkey) < 2048)
			continue;
		if (keytype == EVP_PKEY_EC)
		{
			/* XML-DSig ECDSA values are r || s (RFC 4051); OpenSSL wants DER */
			int			half = siglen / 2;
			int			derlen;

			if (siglen == 0 || siglen % 2 != 0 || half > 66)
				continue;
			c->r = BN_bin2bn(sig, half, NULL);
			c->s = BN_bin2bn(sig + half, half, NULL);
			c->ecsig = ECDSA_SIG_new();
			if (!c->r || !c->s || !c->ecsig || !ECDSA_SIG_set0(c->ecsig, c->r, c->s))
				ereport(ERROR,
						(errcode(ERRCODE_OUT_OF_MEMORY),
						 errmsg("out of memory")));
			c->r = c->s = NULL; /* owned by ecsig now */
			derlen = i2d_ECDSA_SIG(c->ecsig, NULL);
			if (derlen <= 0)
				continue;
			der = palloc(derlen);
			{
				unsigned char *p = der;

				i2d_ECDSA_SIG(c->ecsig, &p);
			}
			ECDSA_SIG_free(c->ecsig);
			c->ecsig = NULL;
			s = der;
			slen = derlen;
		}
		c->mdctx = EVP_MD_CTX_new();
		if (c->mdctx == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_OUT_OF_MEMORY),
					 errmsg("out of memory")));
		ok = EVP_DigestVerifyInit(c->mdctx, NULL, md, NULL, pkey) == 1 &&
			EVP_DigestVerify(c->mdctx, s, slen, data, datalen) == 1;
		EVP_MD_CTX_free(c->mdctx);
		c->mdctx = NULL;
		ERR_clear_error();
		if (der)
			pfree(der);
		if (ok)
			return true;
	}
	return false;
}

/*
 * Verify the enveloped signature sig (a direct ds:Signature child of target)
 * over target.  Raises unless it is valid and signed by a configured key.
 */
static void
verify_enveloped(xmlDocPtr doc, xmlNodePtr target, xmlNodePtr sig, SamlCrypto *c,
				 bool allow_sha1, const char *what)
{
	char	   *id = attr(target, "ID");
	xmlNodePtr	signedinfo = NULL;
	xmlNodePtr	sigvalue = NULL;
	xmlNodePtr	c14nm = NULL;
	xmlNodePtr	sigm = NULL;
	xmlNodePtr	ref = NULL;
	xmlNodePtr	transforms = NULL;
	xmlNodePtr	digm = NULL;
	xmlNodePtr	digv = NULL;
	xmlChar   **ref_prefixes = NULL;
	char	   *uri;
	const EVP_MD *dmd;
	const EVP_MD *smd;
	int			keytype = 0;
	int			nenv = 0;
	int			nexc = 0;
	unsigned char *canon;
	int			canonlen;
	unsigned char digest[EVP_MAX_MD_SIZE];
	unsigned int digestlen;
	unsigned char *expected;
	int			expectedlen;
	unsigned char *sigbytes;
	int			siglen;

	if (id == NULL || id[0] == '\0')
		saml_reject("the signed %s has no ID", what);

	for (xmlNodePtr n = sig->children; n; n = n->next)
	{
		if (n->type != XML_ELEMENT_NODE)
			continue;
		if (el_is(n, NS_DS, "SignedInfo") && signedinfo == NULL && sigvalue == NULL)
			signedinfo = n;
		else if (el_is(n, NS_DS, "SignatureValue") && signedinfo != NULL && sigvalue == NULL)
			sigvalue = n;
		else if (el_is(n, NS_DS, "KeyInfo") && sigvalue != NULL)
			continue;			/* ignored: keys come from the configuration */
		else
			saml_reject("unexpected element %s in the signature of the %s",
						(const char *) n->name, what);
	}
	if (signedinfo == NULL || sigvalue == NULL)
		saml_reject("the signature of the %s is incomplete", what);

	for (xmlNodePtr n = signedinfo->children; n; n = n->next)
	{
		if (n->type != XML_ELEMENT_NODE)
			continue;
		if (el_is(n, NS_DS, "CanonicalizationMethod") && c14nm == NULL)
			c14nm = n;
		else if (el_is(n, NS_DS, "SignatureMethod") && sigm == NULL && c14nm != NULL)
			sigm = n;
		else if (el_is(n, NS_DS, "Reference") && ref == NULL && sigm != NULL)
			ref = n;
		else
			saml_reject("unexpected element %s in the SignedInfo of the %s (exactly one Reference is allowed)",
						(const char *) n->name, what);
	}
	if (c14nm == NULL || sigm == NULL || ref == NULL)
		saml_reject("the SignedInfo of the %s is incomplete", what);

	{
		char	   *alg = attr(c14nm, "Algorithm");

		if (alg == NULL || strcmp(alg, ALG_EXC_C14N) != 0)
			saml_reject("unsupported canonicalization method %s (only exclusive c14n without comments)",
						alg ? alg : "(none)");
	}
	{
		char	   *alg = attr(sigm, "Algorithm");

		smd = signature_alg(alg, allow_sha1, &keytype);
		if (smd == NULL)
			saml_reject("unsupported signature method %s%s", alg ? alg : "(none)",
						alg && strstr(alg, "sha1") ? " (SHA-1 is disabled: saml_allow_sha1)" : "");
	}

	/* Reference: must point at the enveloping element itself */
	uri = attr(ref, "URI");
	if (uri == NULL || uri[0] != '#' || strcmp(uri + 1, id) != 0)
		saml_reject("the signature of the %s does not reference it (Reference URI %s, ID %s)",
					what, uri ? uri : "(none)", id);
	for (xmlNodePtr n = ref->children; n; n = n->next)
	{
		if (n->type != XML_ELEMENT_NODE)
			continue;
		if (el_is(n, NS_DS, "Transforms") && transforms == NULL && digm == NULL)
			transforms = n;
		else if (el_is(n, NS_DS, "DigestMethod") && digm == NULL)
			digm = n;
		else if (el_is(n, NS_DS, "DigestValue") && digm != NULL && digv == NULL)
			digv = n;
		else
			saml_reject("unexpected element %s in the signature Reference of the %s",
						(const char *) n->name, what);
	}
	if (transforms == NULL || digm == NULL || digv == NULL)
		saml_reject("the signature Reference of the %s is incomplete", what);
	for (xmlNodePtr n = transforms->children; n; n = n->next)
	{
		char	   *alg;

		if (n->type != XML_ELEMENT_NODE)
			continue;
		if (!el_is(n, NS_DS, "Transform"))
			saml_reject("unexpected element %s in the signature transforms", (const char *) n->name);
		alg = attr(n, "Algorithm");
		if (alg && strcmp(alg, ALG_ENVELOPED) == 0 && nexc == 0)
			nenv++;
		else if (alg && strcmp(alg, ALG_EXC_C14N) == 0)
		{
			nexc++;
			ref_prefixes = prefix_list(n);
		}
		else
			saml_reject("unsupported signature transform %s (only enveloped-signature and exclusive c14n)",
						alg ? alg : "(none)");
	}
	if (nenv != 1 || nexc != 1)
		saml_reject("the signature of the %s must use exactly the enveloped-signature and exclusive c14n transforms",
					what);
	{
		char	   *alg = attr(digm, "Algorithm");

		dmd = digest_alg(alg, allow_sha1);
		if (dmd == NULL)
			saml_reject("unsupported digest method %s%s", alg ? alg : "(none)",
						alg && strstr(alg, "sha1") ? " (SHA-1 is disabled: saml_allow_sha1)" : "");
	}

	/* digest of the element without its signature */
	canon = c14n(doc, target, sig, ref_prefixes, &canonlen);
	if (EVP_Digest(canon, canonlen, digest, &digestlen, dmd, NULL) != 1)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("could not compute a digest")));
	pfree(canon);
	expected = b64_decode(el_text_nows(digv), &expectedlen, "DigestValue");
	if ((unsigned int) expectedlen != digestlen ||
		CRYPTO_memcmp(expected, digest, digestlen) != 0)
		saml_reject("the digest of the %s does not match its signature (the message was modified)", what);

	/* signature over the canonical SignedInfo */
	canon = c14n(doc, signedinfo, NULL, prefix_list(c14nm), &canonlen);
	sigbytes = b64_decode(el_text_nows(sigvalue), &siglen, "SignatureValue");
	if (!verify_with_certs(c, smd, keytype, canon, canonlen, sigbytes, siglen))
		saml_reject("the signature of the %s is not valid for the identity provider's certificate(s)", what);
}

/* ----------------------------------------------------------------
 * JSON output
 * ---------------------------------------------------------------- */

static void
json_kv(StringInfo buf, bool *first, const char *key, const char *val)
{
	if (!*first)
		appendStringInfoString(buf, ", ");
	*first = false;
	escape_json(buf, key);
	appendStringInfoString(buf, ": ");
	if (val)
		escape_json(buf, val);
	else
		appendStringInfoString(buf, "null");
}

static void
json_key(StringInfo buf, bool *first, const char *key)
{
	if (!*first)
		appendStringInfoString(buf, ", ");
	*first = false;
	escape_json(buf, key);
	appendStringInfoString(buf, ": ");
}

static Datum
json_datum(StringInfo buf)
{
	return DirectFunctionCall1(jsonb_in, CStringGetDatum(buf->data));
}

/* ----------------------------------------------------------------
 * auth._saml_verify_response(response text, certs text[], allow_sha1 boolean, max_size int)
 *
 * certs NULL: "peek" mode, nothing is verified and only the claimed
 * issuer and InResponseTo are returned (to pick the provider).
 * ---------------------------------------------------------------- */

static void
emit_assertion(StringInfo buf, xmlNodePtr a)
{
	xmlNodePtr	issuer = child_one(a, NS_SAML, "Issuer");
	xmlNodePtr	subject = child_one(a, NS_SAML, "Subject");
	xmlNodePtr	conditions = child_one(a, NS_SAML, "Conditions");
	xmlNodePtr	nameid;
	bool		first = true;
	bool		f2;
	int			nattrs = 0;

	appendStringInfoChar(buf, '{');
	json_kv(buf, &first, "id", attr(a, "ID"));
	json_kv(buf, &first, "version", attr(a, "Version"));
	json_kv(buf, &first, "issue_instant", attr(a, "IssueInstant"));
	json_kv(buf, &first, "issuer", issuer ? el_text(issuer, NULL) : NULL);

	if (subject == NULL)
		saml_reject("the SAML assertion has no Subject");
	if (child_count(subject, NS_SAML, "EncryptedID") > 0)
		saml_reject("encrypted NameIDs are not supported");
	nameid = child_one(subject, NS_SAML, "NameID");
	json_kv(buf, &first, "name_id", nameid ? el_text(nameid, NULL) : NULL);
	json_kv(buf, &first, "name_id_format", nameid ? attr(nameid, "Format") : NULL);

	json_key(buf, &first, "subject_confirmations");
	appendStringInfoChar(buf, '[');
	f2 = true;
	for (xmlNodePtr sc = subject->children; sc; sc = sc->next)
	{
		xmlNodePtr	d;
		bool		f3 = true;

		if (!el_is(sc, NS_SAML, "SubjectConfirmation"))
			continue;
		d = child_one(sc, NS_SAML, "SubjectConfirmationData");
		if (!f2)
			appendStringInfoString(buf, ", ");
		f2 = false;
		appendStringInfoChar(buf, '{');
		json_kv(buf, &f3, "method", attr(sc, "Method"));
		json_kv(buf, &f3, "recipient", d ? attr(d, "Recipient") : NULL);
		json_kv(buf, &f3, "not_on_or_after", d ? attr(d, "NotOnOrAfter") : NULL);
		json_kv(buf, &f3, "not_before", d ? attr(d, "NotBefore") : NULL);
		json_kv(buf, &f3, "in_response_to", d ? attr(d, "InResponseTo") : NULL);
		appendStringInfoChar(buf, '}');
	}
	appendStringInfoChar(buf, ']');

	json_key(buf, &first, "conditions");
	if (conditions == NULL)
		appendStringInfoString(buf, "null");
	else
	{
		bool		f3 = true;

		appendStringInfoChar(buf, '{');
		json_kv(buf, &f3, "not_before", attr(conditions, "NotBefore"));
		json_kv(buf, &f3, "not_on_or_after", attr(conditions, "NotOnOrAfter"));
		json_key(buf, &f3, "audience_restrictions");
		appendStringInfoChar(buf, '[');
		f2 = true;
		for (xmlNodePtr ar = conditions->children; ar; ar = ar->next)
		{
			bool		f4 = true;

			if (!el_is(ar, NS_SAML, "AudienceRestriction"))
				continue;
			if (!f2)
				appendStringInfoString(buf, ", ");
			f2 = false;
			appendStringInfoChar(buf, '[');
			for (xmlNodePtr au = ar->children; au; au = au->next)
			{
				if (!el_is(au, NS_SAML, "Audience"))
					continue;
				if (!f4)
					appendStringInfoString(buf, ", ");
				f4 = false;
				escape_json(buf, el_text(au, NULL));
			}
			appendStringInfoChar(buf, ']');
		}
		appendStringInfoString(buf, "]}");
	}

	/* AuthnStatement (first one) */
	{
		xmlNodePtr	as = NULL;

		for (xmlNodePtr n = a->children; n && !as; n = n->next)
			if (el_is(n, NS_SAML, "AuthnStatement"))
				as = n;
		json_key(buf, &first, "authn_statement");
		if (as == NULL)
			appendStringInfoString(buf, "null");
		else
		{
			bool		f3 = true;

			appendStringInfoChar(buf, '{');
			json_kv(buf, &f3, "authn_instant", attr(as, "AuthnInstant"));
			json_kv(buf, &f3, "session_index", attr(as, "SessionIndex"));
			json_kv(buf, &f3, "session_not_on_or_after", attr(as, "SessionNotOnOrAfter"));
			appendStringInfoChar(buf, '}');
		}
	}

	/* attributes: [{name, friendly_name, values: [...]}] */
	json_key(buf, &first, "attributes");
	appendStringInfoChar(buf, '[');
	f2 = true;
	for (xmlNodePtr st = a->children; st; st = st->next)
	{
		if (!el_is(st, NS_SAML, "AttributeStatement"))
			continue;
		for (xmlNodePtr at = st->children; at; at = at->next)
		{
			bool		f3 = true;
			bool		f4 = true;
			int			nvals = 0;

			if (!el_is(at, NS_SAML, "Attribute"))
				continue;
			if (++nattrs > SAML_MAX_ATTRS)
				saml_reject("the SAML assertion has too many attributes");
			if (!f2)
				appendStringInfoString(buf, ", ");
			f2 = false;
			appendStringInfoChar(buf, '{');
			json_kv(buf, &f3, "name", attr(at, "Name"));
			json_kv(buf, &f3, "friendly_name", attr(at, "FriendlyName"));
			json_key(buf, &f3, "values");
			appendStringInfoChar(buf, '[');
			for (xmlNodePtr v = at->children; v; v = v->next)
			{
				bool		complex;
				char	   *txt;

				if (!el_is(v, NS_SAML, "AttributeValue"))
					continue;
				if (++nvals > SAML_MAX_VALUES)
					saml_reject("a SAML attribute has too many values");
				txt = el_text(v, &complex);
				if (complex)
					continue;	/* structured values are not mapped */
				if (!f4)
					appendStringInfoString(buf, ", ");
				f4 = false;
				escape_json(buf, txt);
			}
			appendStringInfoString(buf, "]}");
		}
	}
	appendStringInfoChar(buf, ']');
	appendStringInfoChar(buf, '}');
}

Datum
pg_auth_saml_verify_response(PG_FUNCTION_ARGS)
{
	text	   *resp_t;
	bool		peek = PG_ARGISNULL(1);
	bool		allow_sha1 = PG_ARGISNULL(2) ? false : PG_GETARG_BOOL(2);
	int			max_size = PG_ARGISNULL(3) ? 262144 : PG_GETARG_INT32(3);
	char	   *resp;
	unsigned char *xml;
	int			xmllen;
	SamlXmlState st = {0};
	SamlCrypto	cr = {0};
	xmlDocPtr volatile doc = NULL;
	StringInfoData buf;

	if (PG_ARGISNULL(0))
		saml_reject("SAMLResponse is missing");
	resp_t = PG_GETARG_TEXT_PP(0);
	if (VARSIZE_ANY_EXHDR(resp_t) > max_size)
		saml_reject("SAMLResponse is larger than saml_max_response_size (%d bytes)", max_size);
	resp = text_to_cstring(resp_t);
	{
		/* strip whitespace (line-wrapped base64) */
		char	   *d = resp;

		for (char *p = resp; *p; p++)
			if (*p != ' ' && *p != '\t' && *p != '\r' && *p != '\n')
				*d++ = *p;
		*d = '\0';
	}
	xml = b64_decode(resp, &xmllen, "SAMLResponse");

	if (!peek)
	{
		ArrayType  *arr = PG_GETARG_ARRAYTYPE_P(1);
		Datum	   *elems;
		bool	   *nulls;
		int			n;

		deconstruct_array_builtin(arr, TEXTOID, &elems, &nulls, &n);
		if (n == 0)
			saml_reject("the identity provider has no signing certificate");
		if (n > SAML_MAX_CERTS)
			n = SAML_MAX_CERTS;
		PG_TRY();
		{
			for (int i = 0; i < n; i++)
				if (!nulls[i])
					cr.certs[cr.ncerts++] = load_cert(TextDatumGetCString(elems[i]),
													  "identity provider certificate");
		}
		PG_CATCH();
		{
			crypto_free(&cr);
			PG_RE_THROW();
		}
		PG_END_TRY();
	}

	initStringInfo(&buf);
	PG_TRY();
	{
		xmlNodePtr	root;
		xmlNodePtr	status;
		xmlNodePtr	code;
		xmlNodePtr	issuer;
		xmlNodePtr	assertion;
		xmlNodePtr	rsig;
		xmlNodePtr	asig = NULL;
		char	   *status_value;
		bool		first = true;
		DocScan		scan = {0};

		saml_xml_enter(&st);
		doc = saml_parse((const char *) xml, xmllen, "SAMLResponse");
		root = xmlDocGetRootElement(doc);
		if (!el_is(root, NS_SAMLP, "Response"))
			saml_reject("SAMLResponse is not a SAML 2.0 protocol Response");
		issuer = child_one(root, NS_SAML, "Issuer");

		appendStringInfoChar(&buf, '{');
		json_kv(&buf, &first, "response_id", attr(root, "ID"));
		json_kv(&buf, &first, "in_response_to", attr(root, "InResponseTo"));
		json_kv(&buf, &first, "destination", attr(root, "Destination"));
		json_kv(&buf, &first, "issuer", issuer ? el_text(issuer, NULL) : NULL);

		if (peek)
		{
			/* the (first) assertion's issuer, if the response carries none */
			assertion = NULL;
			for (xmlNodePtr n = root->children; n && !assertion; n = n->next)
				if (el_is(n, NS_SAML, "Assertion"))
					assertion = n;
			if (issuer == NULL && assertion != NULL &&
				(issuer = child_one(assertion, NS_SAML, "Issuer")) != NULL)
				json_kv(&buf, &first, "assertion_issuer", el_text(issuer, NULL));
			appendStringInfoChar(&buf, '}');
		}
		else
		{
			char	   *version = attr(root, "Version");

			if (version == NULL || strcmp(version, "2.0") != 0)
				saml_reject("SAMLResponse is not SAML version 2.0");

			status = child_one(root, NS_SAMLP, "Status");
			code = status ? child_one(status, NS_SAMLP, "StatusCode") : NULL;
			status_value = code ? attr(code, "Value") : NULL;
			if (status_value == NULL)
				saml_reject("SAMLResponse has no status");
			json_kv(&buf, &first, "status", status_value);
			{
				xmlNodePtr	sub = child_one(code, NS_SAMLP, "StatusCode");
				xmlNodePtr	msg = child_one(status, NS_SAMLP, "StatusMessage");

				json_kv(&buf, &first, "status_detail", sub ? attr(sub, "Value") : NULL);
				json_kv(&buf, &first, "status_message", msg ? el_text(msg, NULL) : NULL);
			}

			if (strcmp(status_value, "urn:oasis:names:tc:SAML:2.0:status:Success") != 0)
			{
				/* a failure carries no assertion to trust; report the status only */
				appendStringInfoChar(&buf, '}');
			}
			else
			{
				scan.maxids = 16;
				scan.ids = palloc(sizeof(char *) * scan.maxids);
				scan_doc(root, &scan, 0);
				if (scan.nencrypted > 0)
					saml_reject("encrypted assertions are not supported: configure the identity provider to sign, not encrypt, assertions");
				if (scan.nassertions != 1)
					saml_reject("SAMLResponse must contain exactly one Assertion (found %d)", scan.nassertions);
				qsort(scan.ids, scan.nids, sizeof(char *), cmp_str);
				for (int i = 1; i < scan.nids; i++)
					if (strcmp(scan.ids[i - 1], scan.ids[i]) == 0)
						saml_reject("SAMLResponse contains the ID \"%s\" more than once", scan.ids[i]);

				assertion = child_one(root, NS_SAML, "Assertion");
				if (assertion == NULL)
					saml_reject("the Assertion must be a direct child of the Response");
				{
					char	   *av = attr(assertion, "Version");

					if (av == NULL || strcmp(av, "2.0") != 0)
						saml_reject("the Assertion is not SAML version 2.0");
				}

				rsig = child_one(root, NS_DS, "Signature");
				asig = child_one(assertion, NS_DS, "Signature");
				if (rsig == NULL && asig == NULL)
					saml_reject("neither the SAML Response nor its Assertion is signed");
				if (rsig)
					verify_enveloped(doc, root, rsig, &cr, allow_sha1, "Response");
				if (asig)
					verify_enveloped(doc, assertion, asig, &cr, allow_sha1, "Assertion");

				json_key(&buf, &first, "response_signed");
				appendStringInfoString(&buf, rsig ? "true" : "false");
				json_key(&buf, &first, "assertion_signed");
				appendStringInfoString(&buf, asig ? "true" : "false");
				json_key(&buf, &first, "assertion");
				emit_assertion(&buf, assertion);
				appendStringInfoChar(&buf, '}');
			}
		}
	}
	PG_FINALLY();
	{
		if (doc)
			xmlFreeDoc(doc);
		saml_xml_leave(&st);
		crypto_free(&cr);
	}
	PG_END_TRY();

	PG_RETURN_DATUM(json_datum(&buf));
}

/* ----------------------------------------------------------------
 * auth._saml_parse_metadata(xml text) RETURNS jsonb
 *   {entity_id, sso_redirect_url, sso_post_url, certificates: [base64 DER],
 *    name_id_formats: [...], want_authn_requests_signed}
 * ---------------------------------------------------------------- */
Datum
pg_auth_saml_parse_metadata(PG_FUNCTION_ARGS)
{
	text	   *xml_t = PG_GETARG_TEXT_PP(0);
	char	   *xml;
	SamlXmlState st = {0};
	xmlDocPtr volatile doc = NULL;
	StringInfoData buf;

	/* the document is UTF-8 whatever the database encoding (NUL-terminated) */
	xml = text_to_cstring(xml_t);
	xml = pg_server_to_any(xml, strlen(xml), PG_UTF8);
	initStringInfo(&buf);
	PG_TRY();
	{
		xmlNodePtr	root;
		xmlNodePtr	ed = NULL;
		xmlNodePtr	idp;
		char	   *entity_id;
		char	   *redirect_url = NULL;
		char	   *post_url = NULL;
		bool		first = true;
		bool		f2;
		int			ncerts = 0;

		saml_xml_enter(&st);
		doc = saml_parse(xml, strlen(xml), "SAML metadata");
		root = xmlDocGetRootElement(doc);
		if (el_is(root, NS_MD, "EntityDescriptor"))
			ed = root;
		else if (el_is(root, NS_MD, "EntitiesDescriptor"))
		{
			for (xmlNodePtr n = root->children; n; n = n->next)
				if (el_is(n, NS_MD, "EntityDescriptor") && child_count(n, NS_MD, "IDPSSODescriptor") > 0)
				{
					if (ed != NULL)
						saml_reject("SAML metadata describes more than one identity provider");
					ed = n;
				}
		}
		if (ed == NULL)
			saml_reject("SAML metadata has no EntityDescriptor");
		entity_id = attr(ed, "entityID");
		if (entity_id == NULL || entity_id[0] == '\0')
			saml_reject("SAML metadata has no entityID");
		idp = NULL;
		for (xmlNodePtr n = ed->children; n && !idp; n = n->next)
			if (el_is(n, NS_MD, "IDPSSODescriptor"))
				idp = n;
		if (idp == NULL)
			saml_reject("SAML metadata has no IDPSSODescriptor (not an identity provider)");

		for (xmlNodePtr n = idp->children; n; n = n->next)
		{
			char	   *binding;

			if (!el_is(n, NS_MD, "SingleSignOnService"))
				continue;
			binding = attr(n, "Binding");
			if (binding && strcmp(binding, "urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect") == 0 && !redirect_url)
				redirect_url = attr(n, "Location");
			else if (binding && strcmp(binding, "urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST") == 0 && !post_url)
				post_url = attr(n, "Location");
		}

		appendStringInfoChar(&buf, '{');
		json_kv(&buf, &first, "entity_id", entity_id);
		json_kv(&buf, &first, "sso_redirect_url", redirect_url);
		json_kv(&buf, &first, "sso_post_url", post_url);
		{
			char	   *w = attr(idp, "WantAuthnRequestsSigned");

			json_key(&buf, &first, "want_authn_requests_signed");
			appendStringInfoString(&buf, w && (strcmp(w, "true") == 0 || strcmp(w, "1") == 0) ? "true" : "false");
		}
		json_key(&buf, &first, "certificates");
		appendStringInfoChar(&buf, '[');
		f2 = true;
		for (xmlNodePtr kd = idp->children; kd; kd = kd->next)
		{
			char	   *use;
			xmlNodePtr	ki;

			if (!el_is(kd, NS_MD, "KeyDescriptor"))
				continue;
			use = attr(kd, "use");
			if (use && strcmp(use, "signing") != 0)
				continue;
			ki = child_one(kd, NS_DS, "KeyInfo");
			if (ki == NULL)
				continue;
			for (xmlNodePtr xd = ki->children; xd; xd = xd->next)
			{
				if (!el_is(xd, NS_DS, "X509Data"))
					continue;
				for (xmlNodePtr xc = xd->children; xc; xc = xc->next)
				{
					char	   *b64;
					X509	   *x;
					EVP_PKEY   *pk;
					int			kt;

					if (!el_is(xc, NS_DS, "X509Certificate"))
						continue;
					b64 = el_text_nows(xc);
					x = load_cert(b64, "metadata certificate");
					pk = X509_get0_pubkey(x);
					kt = pk ? EVP_PKEY_base_id(pk) : 0;
					X509_free(x);
					ERR_clear_error();
					if (kt != EVP_PKEY_RSA && kt != EVP_PKEY_EC)
						saml_reject("metadata certificate has an unsupported key type (RSA or EC keys only)");
					if (++ncerts > SAML_MAX_CERTS)
						saml_reject("SAML metadata lists too many signing certificates");
					if (!f2)
						appendStringInfoString(&buf, ", ");
					f2 = false;
					escape_json(&buf, b64);
				}
			}
		}
		appendStringInfoChar(&buf, ']');
		if (ncerts == 0)
			saml_reject("SAML metadata has no signing certificate");

		json_key(&buf, &first, "name_id_formats");
		appendStringInfoChar(&buf, '[');
		f2 = true;
		for (xmlNodePtr n = idp->children; n; n = n->next)
		{
			if (!el_is(n, NS_MD, "NameIDFormat"))
				continue;
			if (!f2)
				appendStringInfoString(&buf, ", ");
			f2 = false;
			escape_json(&buf, el_text_nows(n));
		}
		appendStringInfoString(&buf, "]}");
	}
	PG_FINALLY();
	{
		if (doc)
			xmlFreeDoc(doc);
		saml_xml_leave(&st);
	}
	PG_END_TRY();

	PG_RETURN_DATUM(json_datum(&buf));
}

/* ----------------------------------------------------------------
 * auth._saml_sign(data text, key_pem text) RETURNS text
 *	 base64 RSA-SHA256 signature (HTTP-Redirect binding, SigAlg
 *	 http://www.w3.org/2001/04/xmldsig-more#rsa-sha256)
 * ---------------------------------------------------------------- */

static int
no_password_cb(char *buf, int size, int rwflag, void *u)
{
	return 0;					/* never prompt */
}

Datum
pg_auth_saml_sign(PG_FUNCTION_ARGS)
{
	text	   *data_t = PG_GETARG_TEXT_PP(0);
	char	   *pem = text_to_cstring(PG_GETARG_TEXT_PP(1));
	BIO		   *bio = NULL;
	EVP_PKEY   *volatile pkey = NULL;
	EVP_MD_CTX *volatile mdctx = NULL;
	unsigned char *sig = NULL;
	size_t		siglen = 0;
	char	   *out = NULL;

	PG_TRY();
	{
		int			n;

		bio = BIO_new_mem_buf(pem, -1);
		if (bio == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_OUT_OF_MEMORY),
					 errmsg("out of memory")));
		pkey = PEM_read_bio_PrivateKey(bio, NULL, no_password_cb, NULL);
		BIO_free(bio);
		if (pkey == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("saml_private_key is not an unencrypted PEM private key")));
		if (EVP_PKEY_base_id(pkey) != EVP_PKEY_RSA || EVP_PKEY_bits(pkey) < 2048)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("saml_private_key must be an RSA key of at least 2048 bits")));
		mdctx = EVP_MD_CTX_new();
		if (mdctx == NULL ||
			EVP_DigestSignInit(mdctx, NULL, EVP_sha256(), NULL, pkey) != 1 ||
			EVP_DigestSign(mdctx, NULL, &siglen,
						   (const unsigned char *) VARDATA_ANY(data_t), VARSIZE_ANY_EXHDR(data_t)) != 1)
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("could not sign the SAML request")));
		sig = palloc(siglen);
		if (EVP_DigestSign(mdctx, sig, &siglen,
						   (const unsigned char *) VARDATA_ANY(data_t), VARSIZE_ANY_EXHDR(data_t)) != 1)
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("could not sign the SAML request")));
		out = palloc(pg_b64_enc_len(siglen) + 1);
		n = pg_b64_encode((const uint8 *) sig, siglen, out, pg_b64_enc_len(siglen));
		if (n < 0)
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("could not encode the signature")));
		out[n] = '\0';
	}
	PG_FINALLY();
	{
		if (mdctx)
			EVP_MD_CTX_free(mdctx);
		if (pkey)
			EVP_PKEY_free(pkey);
		ERR_clear_error();
	}
	PG_END_TRY();

	PG_RETURN_TEXT_P(cstring_to_text(out));
}

#endif							/* USE_PG_AUTH_SAML */
