/*-------------------------------------------------------------------------
 *
 * restapi_tls.c
 *	  Native TLS (https://, wss://, gRPC over TLS) for the pg_restapi
 *	  HTTP server, with OpenSSL.
 *
 *	  When pg_restapi.ssl is on, every connection accepted by the worker
 *	  (the HTTP port and the OTLP/gRPC port) gets an SSL object
 *	  (RestApiConn.tls).  All socket I/O of the protocol layers goes through
 *	  restapi_conn_recv()/restapi_conn_send(), which call SSL_read() /
 *	  SSL_write() for TLS connections and plain recv()/send() otherwise, so
 *	  HTTP/1.1, WebSocket and HTTP/2 code is unchanged.  Everything is
 *	  non-blocking and driven by the worker's WaitEventSet loop
 *	  (restapi_http.c):
 *
 *	  - the handshake runs first (restapi_tls_events), waiting for whatever
 *		direction OpenSSL asks for, bounded by
 *		pg_restapi.ssl_handshake_timeout so that slow or stalled clients
 *		cannot hold connection slots;
 *	  - the first bytes are peeked before the handshake: a plaintext HTTP
 *		request on the TLS port gets a short 400 answer, anything that is
 *		not a TLS handshake record is dropped;
 *	  - SSL_read() may need the socket to be writable and SSL_write() may
 *		need it to be readable: restapi_tls_wait_events() adds those
 *		directions and restapi_tls_events() maps them back;
 *	  - SSL_write() runs in partial-write mode with a moving buffer (the
 *		WebSocket and HTTP/2 output buffers are compacted between retries;
 *		their unsent bytes stay first, so a retry always passes the same
 *		leading bytes and at least as many);
 *	  - decrypted bytes left inside the SSL object do not make the socket
 *		readable: restapi_tls_pending() makes the loop deliver them;
 *	  - a connection that completed its handshake is closed with a
 *		close_notify alert.
 *
 *	  ALPN: "h2" is selected on the gRPC port, "http/1.1" on the main port
 *	  (clients that offer neither, or no ALPN, are accepted as well).
 *
 *	  The certificate and key are loaded when the worker starts and again on
 *	  every SIGHUP (open connections keep the context they started with).
 *	  pg_restapi.ssl_cert_file / ssl_key_file default to the server's own
 *	  ssl_cert_file / ssl_key_file; relative paths are relative to the data
 *	  directory.  The key file must pass the same permission check as the
 *	  server's.  Passphrase-protected keys are not supported.
 *
 *	  Built without OpenSSL, pg_restapi.ssl cannot be turned on.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_tls.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <sys/socket.h>
#include <errno.h>

#include "libpq/libpq.h"
#include "storage/latch.h"
#include "storage/waiteventset.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"

#include "pg_restapi.h"

#ifdef USE_OPENSSL
#include <openssl/err.h>
#include <openssl/ssl.h>
#endif

/* ----------------------------------------------------------------
 * Settings
 * ---------------------------------------------------------------- */

bool		restapi_ssl = false;
static char *restapi_ssl_cert_file = NULL;
static char *restapi_ssl_key_file = NULL;
static char *restapi_ssl_ciphers = NULL;
static char *restapi_ssl_groups = NULL;
static int	restapi_ssl_min_protocol_version = PG_TLS1_2_VERSION;
static int	restapi_ssl_handshake_timeout = 10;	/* seconds */

static const struct config_enum_entry restapi_ssl_protocol_versions[] = {
	{"TLSv1", PG_TLS1_VERSION, false},
	{"TLSv1.1", PG_TLS1_1_VERSION, false},
	{"TLSv1.2", PG_TLS1_2_VERSION, false},
	{"TLSv1.3", PG_TLS1_3_VERSION, false},
	{NULL, 0, false}
};

static bool
check_restapi_ssl(bool *newval, void **extra, GucSource source)
{
#ifndef USE_OPENSSL
	if (*newval)
	{
		GUC_check_errmsg("TLS is not supported by this build of pg_restapi");
		GUC_check_errhint("Rebuild AlohaDB with OpenSSL (-Dssl=openssl / --with-ssl=openssl), or put a TLS proxy in front.");
		return false;
	}
#endif
	return true;
}

void
restapi_tls_define_gucs(void)
{
	DefineCustomBoolVariable("pg_restapi.ssl",
							 "Serve HTTPS / WSS (and gRPC over TLS on pg_restapi.otlp_grpc_port) instead of cleartext.",
							 "Applies to connections accepted after the setting takes effect (reload).",
							 &restapi_ssl,
							 false,
							 PGC_SIGHUP,
							 0,
							 check_restapi_ssl, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.ssl_cert_file",
							   "Certificate (chain) file of the pg_restapi HTTPS server, PEM.",
							   "Empty means the server's ssl_cert_file.  Relative paths are relative "
							   "to the data directory.  Reloaded on SIGHUP.",
							   &restapi_ssl_cert_file,
							   "",
							   PGC_SIGHUP,
							   GUC_SUPERUSER_ONLY,
							   NULL, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.ssl_key_file",
							   "Private key file of the pg_restapi HTTPS server, PEM (no passphrase).",
							   "Empty means the server's ssl_key_file.  Relative paths are relative "
							   "to the data directory.  Reloaded on SIGHUP.",
							   &restapi_ssl_key_file,
							   "",
							   PGC_SIGHUP,
							   GUC_SUPERUSER_ONLY,
							   NULL, NULL, NULL);
	DefineCustomEnumVariable("pg_restapi.ssl_min_protocol_version",
							 "Minimum TLS version of the pg_restapi HTTPS server.",
							 NULL,
							 &restapi_ssl_min_protocol_version,
							 PG_TLS1_2_VERSION,
							 restapi_ssl_protocol_versions,
							 PGC_SIGHUP,
							 0,
							 NULL, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.ssl_ciphers",
							   "TLS 1.2 (and older) cipher list of the pg_restapi HTTPS server (OpenSSL syntax).",
							   "TLS 1.3 cipher suites are OpenSSL's defaults.",
							   &restapi_ssl_ciphers,
							   "HIGH:!aNULL",
							   PGC_SIGHUP,
							   GUC_SUPERUSER_ONLY,
							   NULL, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.ssl_groups",
							   "Key exchange groups of the pg_restapi HTTPS server (OpenSSL syntax, colon-separated).",
							   "The default puts hybrid post-quantum key exchange (X25519 with ML-KEM-768) first; with an OpenSSL older than 3.5 it falls back to X25519:prime256v1. Empty uses OpenSSL's defaults.",
							   &restapi_ssl_groups,
							   SSL_GROUPS_DEFAULT,
							   PGC_SIGHUP,
							   GUC_SUPERUSER_ONLY,
							   NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.ssl_handshake_timeout",
							"Time a client has to complete the TLS handshake before its connection is closed.",
							NULL,
							&restapi_ssl_handshake_timeout,
							10, 1, 3600,
							PGC_SIGHUP,
							GUC_UNIT_S,
							NULL, NULL, NULL);
}

#ifdef USE_OPENSSL

/* ----------------------------------------------------------------
 * Per-connection state
 * ---------------------------------------------------------------- */

struct RestApiTls
{
	SSL		   *ssl;
	bool		sniffed;		/* first byte seen: it is a TLS handshake */
	bool		handshake_done;
	bool		fatal;			/* fatal TLS error: no close_notify */
	bool		read_wants_write;	/* last SSL_read: WANT_WRITE */
	bool		write_wants_read;	/* last SSL_write: WANT_READ */
	TimestampTz deadline;		/* handshake must be done by then */
	uint32		wanted;			/* protocol events of this round */
	uint64		round;			/* last loop round it was serviced in */
	const char *aux;			/* small write waiting for a retry */
	int			aux_len;
};

static SSL_CTX *tls_ctx = NULL;		/* NULL: new connections are cleartext */

/* the error queue as text (like the server's SSLerrmessage) */
static const char *
tls_errmsg(unsigned long ecode)
{
	static char errbuf[64];
	const char *s;

	if (ecode == 0)
		return "no TLS error reported";
	s = ERR_reason_error_string(ecode);
	if (s)
		return s;
#ifdef ERR_SYSTEM_ERROR
	/* OpenSSL 3 reports system errors (such as a missing file) this way */
	if (ERR_SYSTEM_ERROR(ecode) && ERR_GET_REASON(ecode) > 0)
		return strerror(ERR_GET_REASON(ecode));
#endif
	snprintf(errbuf, sizeof(errbuf), "TLS error code %lu", ecode);
	return errbuf;
}

/* passphrase callback: keys with a passphrase are refused, not prompted for */
static int
tls_no_passphrase_cb(char *buf, int size, int rwflag, void *userdata)
{
	if (size > 0)
		buf[0] = '\0';
	return 0;
}

static int
tls_version(int v)
{
	switch (v)
	{
		case PG_TLS1_VERSION:
			return TLS1_VERSION;
		case PG_TLS1_1_VERSION:
#ifdef TLS1_1_VERSION
			return TLS1_1_VERSION;
#else
			break;
#endif
		case PG_TLS1_2_VERSION:
#ifdef TLS1_2_VERSION
			return TLS1_2_VERSION;
#else
			break;
#endif
		case PG_TLS1_3_VERSION:
#ifdef TLS1_3_VERSION
			return TLS1_3_VERSION;
#else
			break;
#endif
	}
	return -1;
}

/* ALPN: "h2" on the gRPC port, "http/1.1" on the HTTP port */
static int
tls_alpn_cb(SSL *ssl, const unsigned char **out, unsigned char *outlen,
			const unsigned char *in, unsigned int inlen, void *arg)
{
	static const unsigned char h2[] = "\x02h2";
	static const unsigned char h1[] = "\x08http/1.1";
	RestApiConn *conn = (RestApiConn *) SSL_get_app_data(ssl);
	bool		is_h2 = conn != NULL && conn->h2 != NULL;
	unsigned char *sel = NULL;

	if (SSL_select_next_proto(&sel, outlen,
							  is_h2 ? h2 : h1,
							  is_h2 ? sizeof(h2) - 1 : sizeof(h1) - 1,
							  in, inlen) == OPENSSL_NPN_NEGOTIATED)
	{
		*out = sel;
		return SSL_TLSEXT_ERR_OK;
	}
	return SSL_TLSEXT_ERR_NOACK;
}

/*
 * Build a server context from the current settings.  Returns NULL (after
 * reporting why at elevel) if it cannot be loaded.
 */
static SSL_CTX *
tls_build_ctx(int elevel)
{
	SSL_CTX    *ctx;
	const char *cert = (restapi_ssl_cert_file && restapi_ssl_cert_file[0]) ?
		restapi_ssl_cert_file : ssl_cert_file;
	const char *key = (restapi_ssl_key_file && restapi_ssl_key_file[0]) ?
		restapi_ssl_key_file : ssl_key_file;
	int			ver = tls_version(restapi_ssl_min_protocol_version);

	ERR_clear_error();
	ctx = SSL_CTX_new(TLS_server_method());
	if (ctx == NULL)
	{
		ereport(elevel,
				(errmsg("pg_restapi: could not create TLS context: %s",
						tls_errmsg(ERR_get_error()))));
		return NULL;
	}
	SSL_CTX_set_mode(ctx, SSL_MODE_ENABLE_PARTIAL_WRITE |
					 SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER |
					 SSL_MODE_RELEASE_BUFFERS);
	SSL_CTX_set_options(ctx, SSL_OP_NO_COMPRESSION |
						SSL_OP_CIPHER_SERVER_PREFERENCE
#ifdef SSL_OP_NO_RENEGOTIATION
						| SSL_OP_NO_RENEGOTIATION
#endif
#ifdef SSL_OP_NO_CLIENT_RENEGOTIATION
						| SSL_OP_NO_CLIENT_RENEGOTIATION
#endif
		);
	SSL_CTX_set_default_passwd_cb(ctx, tls_no_passphrase_cb);

	if (cert == NULL || cert[0] == '\0' || key == NULL || key[0] == '\0')
	{
		ereport(elevel,
				(errmsg("pg_restapi: pg_restapi.ssl is on but no certificate or key file is configured")));
		goto fail;
	}
	if (SSL_CTX_use_certificate_chain_file(ctx, cert) != 1)
	{
		ereport(elevel,
				(errcode(ERRCODE_CONFIG_FILE_ERROR),
				 errmsg("pg_restapi: could not load TLS certificate file \"%s\": %s",
						cert, tls_errmsg(ERR_get_error()))));
		goto fail;
	}
	/* same ownership/permission rules as the server's ssl_key_file */
	if (!check_ssl_key_file_permissions(key, false))
	{
		ereport(elevel,
				(errcode(ERRCODE_CONFIG_FILE_ERROR),
				 errmsg("pg_restapi: TLS private key file \"%s\" is not usable (see the previous message)",
						key)));
		goto fail;
	}
	if (SSL_CTX_use_PrivateKey_file(ctx, key, SSL_FILETYPE_PEM) != 1)
	{
		ereport(elevel,
				(errcode(ERRCODE_CONFIG_FILE_ERROR),
				 errmsg("pg_restapi: could not load TLS private key file \"%s\": %s",
						key, tls_errmsg(ERR_get_error())),
				 errhint("Keys protected by a passphrase are not supported.")));
		goto fail;
	}
	if (SSL_CTX_check_private_key(ctx) != 1)
	{
		ereport(elevel,
				(errcode(ERRCODE_CONFIG_FILE_ERROR),
				 errmsg("pg_restapi: TLS private key \"%s\" does not match certificate \"%s\": %s",
						key, cert, tls_errmsg(ERR_get_error()))));
		goto fail;
	}
	if (ver < 0 || !SSL_CTX_set_min_proto_version(ctx, ver))
	{
		ereport(elevel,
				(errmsg("pg_restapi: pg_restapi.ssl_min_protocol_version is not supported by this OpenSSL")));
		goto fail;
	}
	if (restapi_ssl_ciphers && restapi_ssl_ciphers[0] &&
		SSL_CTX_set_cipher_list(ctx, restapi_ssl_ciphers) != 1)
	{
		ereport(elevel,
				(errcode(ERRCODE_CONFIG_FILE_ERROR),
				 errmsg("pg_restapi: could not set pg_restapi.ssl_ciphers \"%s\": %s",
						restapi_ssl_ciphers, tls_errmsg(ERR_get_error()))));
		goto fail;
	}
	if (restapi_ssl_groups && restapi_ssl_groups[0])
	{
		bool		ok = SSL_CTX_set1_groups_list(ctx, restapi_ssl_groups) == 1;

		/* the hybrid group of the default needs OpenSSL 3.5 */
		if (!ok && strcmp(restapi_ssl_groups, SSL_GROUPS_DEFAULT) == 0)
		{
			ERR_clear_error();
			ok = SSL_CTX_set1_groups_list(ctx, SSL_GROUPS_CLASSIC) == 1;
		}
		if (!ok)
		{
			ereport(elevel,
					(errcode(ERRCODE_CONFIG_FILE_ERROR),
					 errmsg("pg_restapi: could not set pg_restapi.ssl_groups \"%s\": %s",
							restapi_ssl_groups, tls_errmsg(ERR_get_error()))));
			goto fail;
		}
	}
	SSL_CTX_set_alpn_select_cb(ctx, tls_alpn_cb, NULL);
	ERR_clear_error();
	return ctx;

fail:
	ERR_clear_error();
	SSL_CTX_free(ctx);
	return NULL;
}

/*
 * (Re)load the TLS configuration: at worker start (failure is FATAL: the
 * worker does not fall back to cleartext) and on SIGHUP (failure keeps the
 * previous mode and certificate).  Open connections are not affected.
 */
void
restapi_tls_configure(bool worker_start)
{
	SSL_CTX    *ctx;

	if (!restapi_ssl)
	{
		if (tls_ctx)
		{
			SSL_CTX_free(tls_ctx);	/* open connections hold a reference */
			tls_ctx = NULL;
			elog(LOG, "pg_restapi: TLS disabled for new connections");
		}
		return;
	}
	ctx = tls_build_ctx(worker_start ? FATAL : WARNING);
	if (ctx == NULL)
	{
		ereport(WARNING,
				(errmsg("pg_restapi: TLS configuration was not reloaded; new connections stay %s",
						tls_ctx ? "TLS with the previous certificate" : "cleartext")));
		return;
	}
	if (tls_ctx)
		SSL_CTX_free(tls_ctx);
	else if (!worker_start)
		elog(LOG, "pg_restapi: TLS enabled for new connections");
	tls_ctx = ctx;
}

bool
restapi_tls_active(void)
{
	return tls_ctx != NULL;
}

/* ----------------------------------------------------------------
 * Connections
 * ---------------------------------------------------------------- */

/* Give a just-accepted connection TLS, if enabled.  False: close it. */
bool
restapi_tls_attach(RestApiConn *conn)
{
	RestApiTls *t;

	conn->tls = NULL;
	if (tls_ctx == NULL)
		return true;
	ERR_clear_error();
	t = MemoryContextAllocZero(TopMemoryContext, sizeof(RestApiTls));
	t->ssl = SSL_new(tls_ctx);
	if (t->ssl == NULL || SSL_set_fd(t->ssl, (int) conn->fd) != 1)
	{
		elog(WARNING, "pg_restapi: could not set up TLS for a connection: %s",
			 tls_errmsg(ERR_get_error()));
		if (t->ssl)
			SSL_free(t->ssl);
		pfree(t);
		ERR_clear_error();
		return false;
	}
	SSL_set_app_data(t->ssl, conn);
	SSL_set_accept_state(t->ssl);
	t->deadline = GetCurrentTimestamp() +
		(TimestampTz) restapi_ssl_handshake_timeout * USECS_PER_SEC;
	conn->tls = t;
	return true;
}

/* Send close_notify (once the handshake is done) and free the SSL object. */
void
restapi_tls_close(RestApiConn *conn)
{
	RestApiTls *t = conn->tls;

	if (t == NULL)
		return;
	conn->tls = NULL;
	ERR_clear_error();
	if (t->handshake_done && !t->fatal)
		(void) SSL_shutdown(t->ssl);	/* non-blocking, best effort */
	SSL_free(t->ssl);
	ERR_clear_error();
	pfree(t);
}

/* Map an SSL_read/SSL_write/SSL_do_handshake result; sets errno. */
static ssize_t
tls_result(RestApiTls *t, int r, bool reading)
{
	int			err = SSL_get_error(t->ssl, r);

	switch (err)
	{
		case SSL_ERROR_WANT_READ:
			if (!reading)
				t->write_wants_read = true;
			errno = EWOULDBLOCK;
			return -1;
		case SSL_ERROR_WANT_WRITE:
			if (reading)
				t->read_wants_write = true;
			errno = EWOULDBLOCK;
			return -1;
		case SSL_ERROR_ZERO_RETURN:
			/* close_notify from the peer: EOF, answer it on close */
			return 0;
		default:
			/* SSL_ERROR_SYSCALL (EOF / reset) or SSL_ERROR_SSL */
			t->fatal = true;
			elog(DEBUG1, "pg_restapi: TLS connection error: %s",
				 tls_errmsg(ERR_peek_error()));
			ERR_clear_error();
			if (reading && err == SSL_ERROR_SYSCALL)
				return 0;		/* EOF without close_notify */
			errno = ECONNRESET;
			return -1;
	}
}

ssize_t
restapi_conn_recv(RestApiConn *conn, void *buf, size_t len)
{
	RestApiTls *t = conn->tls;
	int			r;

	if (t == NULL)
		return recv(conn->fd, buf, len, 0);
	if (!t->handshake_done || t->fatal)
	{
		errno = t->fatal ? ECONNRESET : EWOULDBLOCK;
		return -1;
	}
	if (len == 0)
		return 0;
	t->read_wants_write = false;
	ERR_clear_error();
	r = SSL_read(t->ssl, buf, (int) Min(len, (size_t) PG_INT32_MAX));
	if (r > 0)
		return r;
	return tls_result(t, r, true);
}

/* flush a pending small write (restapi_conn_send_small); true when done */
static bool
tls_flush_aux(RestApiTls *t)
{
	int			r;

	if (t->aux_len == 0)
		return true;
	ERR_clear_error();
	r = SSL_write(t->ssl, t->aux, t->aux_len);
	if (r > 0)
	{
		t->aux += r;
		t->aux_len -= r;
		return t->aux_len == 0;
	}
	(void) tls_result(t, r, false);
	return false;
}

ssize_t
restapi_conn_send(RestApiConn *conn, const void *buf, size_t len)
{
	RestApiTls *t = conn->tls;
	int			r;

	if (t == NULL)
		return send(conn->fd, buf, len, 0);
	if (!t->handshake_done || t->fatal)
	{
		errno = t->fatal ? ECONNRESET : EWOULDBLOCK;
		return -1;
	}
	t->write_wants_read = false;
	if (!tls_flush_aux(t))
	{
		if (!t->fatal)
			errno = EWOULDBLOCK;
		return -1;
	}
	if (len == 0)
		return 0;
	ERR_clear_error();
	r = SSL_write(t->ssl, buf, (int) Min(len, (size_t) (1024 * 1024 * 1024)));
	if (r > 0)
		return r;
	return tls_result(t, r, false);
}

/*
 * A small write outside the normal output buffer ("100 Continue").  data
 * must stay valid (a static string): with TLS a record that could not be
 * sent yet is retried before the next restapi_conn_send().
 */
void
restapi_conn_send_small(RestApiConn *conn, const char *data, int len)
{
	RestApiTls *t = conn->tls;

	if (t == NULL)
	{
		if (send(conn->fd, data, len, 0) < 0)
			elog(DEBUG1, "pg_restapi: could not send %d bytes: %m", len);
		return;
	}
	if (!t->handshake_done || t->fatal || t->aux_len > 0)
		return;
	t->aux = data;
	t->aux_len = len;
	(void) tls_flush_aux(t);
}

/*
 * Look at the first byte before starting the handshake.  Returns 1 for a
 * TLS handshake record, 0 if nothing has arrived yet, -1 to close (after
 * answering a plaintext HTTP request on the HTTP port).
 */
static int
tls_sniff(RestApiConn *conn)
{
	static const char plain_resp[] =
		"HTTP/1.1 400 Bad Request\r\n"
		"Content-Type: application/json\r\n"
		"Content-Length: 60\r\n"
		"Connection: close\r\n"
		"\r\n"
		"{\"error\": \"this server speaks HTTPS: use an https:// URL\"}\r\n";
	unsigned char c;
	ssize_t		n;

	StaticAssertStmt(sizeof("{\"error\": \"this server speaks HTTPS: use an https:// URL\"}\r\n") - 1 == 60,
					 "Content-Length of plain_resp");
	n = recv(conn->fd, (char *) &c, 1, MSG_PEEK);
	if (n == 0)
		return -1;
	if (n < 0)
		return (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) ? 0 : -1;
	if (c == 0x16)				/* TLS record type "handshake" */
		return 1;
	if (c >= 'A' && c <= 'Z' && conn->h2 == NULL)
	{
		/* cleartext HTTP: say so (best effort), then close after draining */
		if (send(conn->fd, plain_resp, sizeof(plain_resp) - 1, 0) < 0)
			elog(DEBUG1, "pg_restapi: could not answer a cleartext request: %m");
		conn->error_status = 400;
		elog(DEBUG1, "pg_restapi: cleartext HTTP request on the TLS port");
	}
	return -1;
}

/* Advance the handshake: 1 done, 0 in progress, -1 failed. */
static int
tls_handshake(RestApiConn *conn)
{
	RestApiTls *t = conn->tls;
	int			r;

	if (!t->sniffed)
	{
		r = tls_sniff(conn);
		if (r <= 0)
			return r;
		t->sniffed = true;
	}
	ERR_clear_error();
	t->read_wants_write = t->write_wants_read = false;
	r = SSL_do_handshake(t->ssl);
	if (r == 1)
	{
		t->handshake_done = true;
		t->read_wants_write = t->write_wants_read = false;
		return 1;
	}
	switch (SSL_get_error(t->ssl, r))
	{
		case SSL_ERROR_WANT_READ:
			return 0;
		case SSL_ERROR_WANT_WRITE:
			t->read_wants_write = true;		/* handshake waits for writable */
			return 0;
		default:
			t->fatal = true;
			elog(DEBUG1, "pg_restapi: TLS handshake failed: %s",
				 tls_errmsg(ERR_peek_error()));
			ERR_clear_error();
			return -1;
	}
}

/*
 * Socket events to wait for, given the protocol layer's interest "wanted"
 * (WL_SOCKET_READABLE/WRITEABLE).  0 means close (handshake timeout).
 * *timeout_ms is lowered to the handshake deadline, or to 0 when decrypted
 * input is waiting inside the SSL object.
 */
uint32
restapi_tls_wait_events(RestApiConn *conn, uint32 wanted, long *timeout_ms)
{
	RestApiTls *t = conn->tls;
	uint32		ev;

	t->wanted = wanted;
	if (!t->handshake_done)
	{
		TimestampTz now = GetCurrentTimestamp();
		long		ms;

		if (now >= t->deadline)
		{
			elog(DEBUG1, "pg_restapi: TLS handshake timed out");
			t->fatal = true;
			return 0;
		}
		ms = (long) ((t->deadline - now + 999) / 1000);
		if (*timeout_ms < 0 || ms < *timeout_ms)
			*timeout_ms = ms;
		return t->read_wants_write ? WL_SOCKET_WRITEABLE : WL_SOCKET_READABLE;
	}
	ev = wanted;
	if ((wanted & WL_SOCKET_READABLE) && t->read_wants_write)
		ev |= WL_SOCKET_WRITEABLE;
	if ((wanted & WL_SOCKET_WRITEABLE) && t->write_wants_read)
		ev |= WL_SOCKET_READABLE;
	if ((wanted & WL_SOCKET_READABLE) && SSL_pending(t->ssl) > 0)
		*timeout_ms = 0;
	return ev;
}

/*
 * Socket events "events" fired for a TLS connection: drive the handshake,
 * and translate to the protocol events to deliver (possibly 0).  Returns
 * RESTAPI_TLS_CLOSE when the connection must be closed.
 */
uint32
restapi_tls_events(RestApiConn *conn, uint32 events, uint64 round)
{
	RestApiTls *t = conn->tls;
	uint32		out;

	t->round = round;
	if (!t->handshake_done)
	{
		int			r = tls_handshake(conn);

		if (r < 0)
			return RESTAPI_TLS_CLOSE;
		if (r == 0)
			return 0;
		/* the request may already be inside the SSL object */
		return t->wanted;
	}
	out = events & t->wanted;
	if ((events & WL_SOCKET_WRITEABLE) && t->read_wants_write)
		out |= (t->wanted & WL_SOCKET_READABLE);
	if ((events & WL_SOCKET_READABLE) && t->write_wants_read)
		out |= (t->wanted & WL_SOCKET_WRITEABLE);
	return out;
}

/*
 * Decrypted input waiting inside the SSL object (the socket will not
 * signal it) on a connection not yet serviced in this round.
 */
bool
restapi_tls_pending(RestApiConn *conn, uint64 round)
{
	RestApiTls *t = conn->tls;

	return t != NULL && t->handshake_done && !t->fatal && t->round != round &&
		SSL_pending(t->ssl) > 0;
}

#else							/* !USE_OPENSSL */

void
restapi_tls_configure(bool worker_start)
{
	/* pg_restapi.ssl cannot be on (check_restapi_ssl) */
}

bool
restapi_tls_active(void)
{
	return false;
}

bool
restapi_tls_attach(RestApiConn *conn)
{
	conn->tls = NULL;
	return true;
}

void
restapi_tls_close(RestApiConn *conn)
{
}

ssize_t
restapi_conn_recv(RestApiConn *conn, void *buf, size_t len)
{
	return recv(conn->fd, buf, len, 0);
}

ssize_t
restapi_conn_send(RestApiConn *conn, const void *buf, size_t len)
{
	return send(conn->fd, buf, len, 0);
}

void
restapi_conn_send_small(RestApiConn *conn, const char *data, int len)
{
	if (send(conn->fd, data, len, 0) < 0)
		elog(DEBUG1, "pg_restapi: could not send %d bytes: %m", len);
}

uint32
restapi_tls_wait_events(RestApiConn *conn, uint32 wanted, long *timeout_ms)
{
	return wanted;
}

uint32
restapi_tls_events(RestApiConn *conn, uint32 events, uint64 round)
{
	return events;
}

bool
restapi_tls_pending(RestApiConn *conn, uint64 round)
{
	return false;
}

#endif							/* USE_OPENSSL */
