/*-------------------------------------------------------------------------
 *
 * pg_auth.c
 *	  C parts of pg_auth: outbound HTTP for the OAuth / OpenID Connect
 *	  code exchange, SMTP delivery of the mail outbox (both through
 *	  libcurl when the server is built with it), and an optional
 *	  background worker that drains the outbox.
 *
 *	  Everything else (users, sessions, tokens, the /auth/v1 HTTP API
 *	  behind pg_restapi) is SQL in pg_auth--1.0.sql.
 *
 *	  The worker runs only when pg_auth is in shared_preload_libraries:
 *	  every pg_auth.mail_interval seconds it connects to pg_auth.database
 *	  and calls auth.process_outbox() as the auth_admin role.  Without it,
 *	  schedule SELECT auth.process_outbox() with pg_cronjobs.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_auth/pg_auth.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/htup_details.h"
#include "access/xact.h"
#include "common/base64.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "tcop/tcopprot.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

#ifdef USE_PG_AUTH_CURL
#include <curl/curl.h>
#endif

PG_MODULE_MAGIC_EXT(.name = "pg_auth",.version = PG_VERSION);

PG_FUNCTION_INFO_V1(pg_auth_http_fetch);
PG_FUNCTION_INFO_V1(pg_auth_smtp_send);
PG_FUNCTION_INFO_V1(pg_auth_have_curl);

PGDLLEXPORT void pg_auth_worker_main(Datum main_arg);

static char *pg_auth_database = NULL;
static int	pg_auth_mail_interval = 5;

#define MAX_HTTP_RESPONSE	(1024 * 1024)

#ifdef USE_PG_AUTH_CURL

/* ----------------------------------------------------------------
 * libcurl helpers
 * ---------------------------------------------------------------- */

static bool curl_initialized = false;

static void
ensure_curl(void)
{
	if (!curl_initialized)
	{
		if (curl_global_init(CURL_GLOBAL_ALL) != CURLE_OK)
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("could not initialize libcurl")));
		curl_initialized = true;
	}
}

typedef struct WriteBuf
{
	StringInfoData data;
	bool		overflow;
} WriteBuf;

static size_t
write_cb(char *ptr, size_t size, size_t nmemb, void *userdata)
{
	WriteBuf   *wb = (WriteBuf *) userdata;
	size_t		n = size * nmemb;

	if (wb->data.len + n > MAX_HTTP_RESPONSE)
	{
		wb->overflow = true;
		return 0;
	}
	appendBinaryStringInfo(&wb->data, ptr, n);
	return n;
}

/* abort transfers on query cancel / shutdown */
static int
progress_cb(void *clientp, curl_off_t dltotal, curl_off_t dlnow,
			curl_off_t ultotal, curl_off_t ulnow)
{
	return (InterruptPending && (QueryCancelPending || ProcDiePending)) ? 1 : 0;
}

static void
restrict_protocols(CURL *curl, bool smtp)
{
#if LIBCURL_VERSION_NUM >= 0x075500
	curl_easy_setopt(curl, CURLOPT_PROTOCOLS_STR, smtp ? "smtp,smtps" : "http,https");
#else
	curl_easy_setopt(curl, CURLOPT_PROTOCOLS,
					 smtp ? (long) (CURLPROTO_SMTP | CURLPROTO_SMTPS)
					 : (long) (CURLPROTO_HTTP | CURLPROTO_HTTPS));
#endif
}

#endif							/* USE_PG_AUTH_CURL */

#ifndef USE_PG_AUTH_CURL
static void
no_curl(void)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("pg_auth was built without libcurl"),
			 errhint("Outbound HTTP (OAuth providers) and SMTP need a server built with libcurl.")));
}
#endif

/* ----------------------------------------------------------------
 * auth._have_curl() RETURNS bool
 * ---------------------------------------------------------------- */
Datum
pg_auth_have_curl(PG_FUNCTION_ARGS)
{
#ifdef USE_PG_AUTH_CURL
	PG_RETURN_BOOL(true);
#else
	PG_RETURN_BOOL(false);
#endif
}

/* reject header values that could inject further headers */
static void
check_header_safe(const char *what, const char *s)
{
	if (s && (strchr(s, '\r') || strchr(s, '\n')))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("%s must not contain line breaks", what)));
}

/* ----------------------------------------------------------------
 * auth._http_fetch(method text, url text, headers text[], body text,
 *                  timeout_ms int, OUT status int, OUT body text)
 *
 * One HTTP(S) request, no redirects followed, response capped at 1 MB.
 * Used for the OAuth token exchange, userinfo and OIDC discovery with
 * URLs an administrator configured in auth.providers.
 * ---------------------------------------------------------------- */
Datum
pg_auth_http_fetch(PG_FUNCTION_ARGS)
{
#ifdef USE_PG_AUTH_CURL
	char	   *method;
	char	   *url;
	char	   *body = PG_ARGISNULL(3) ? NULL : text_to_cstring(PG_GETARG_TEXT_PP(3));
	int			timeout_ms = PG_ARGISNULL(4) ? 10000 : PG_GETARG_INT32(4);
	CURL	   *volatile curl = NULL;
	struct curl_slist *volatile headers = NULL;
	WriteBuf	wb;
	char		errbuf[CURL_ERROR_SIZE];
	CURLcode	res;
	long		code = 0;
	TupleDesc	tupdesc;
	Datum		values[2];
	bool		nulls[2] = {false, false};

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("method and url are required")));
	method = text_to_cstring(PG_GETARG_TEXT_PP(0));
	url = text_to_cstring(PG_GETARG_TEXT_PP(1));
	if (pg_strncasecmp(url, "http://", 7) != 0 && pg_strncasecmp(url, "https://", 8) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("only http and https URLs are allowed")));
	check_header_safe("method", method);
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	ensure_curl();
	initStringInfo(&wb.data);
	wb.overflow = false;
	errbuf[0] = '\0';

	PG_TRY();
	{
		curl = curl_easy_init();
		if (curl == NULL)
			elog(ERROR, "curl_easy_init failed");

		if (!PG_ARGISNULL(2))
		{
			ArrayType  *arr = PG_GETARG_ARRAYTYPE_P(2);
			Datum	   *elems;
			bool	   *enulls;
			int			n;

			deconstruct_array_builtin(arr, TEXTOID, &elems, &enulls, &n);
			for (int i = 0; i < n; i++)
			{
				char	   *h;

				if (enulls[i])
					continue;
				h = TextDatumGetCString(elems[i]);
				check_header_safe("header", h);
				headers = curl_slist_append(headers, h);
			}
		}
		/* no "Expect: 100-continue" round trip */
		headers = curl_slist_append(headers, "Expect:");

		curl_easy_setopt(curl, CURLOPT_URL, url);
		restrict_protocols(curl, false);
		curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, method);
		if (body)
		{
			curl_easy_setopt(curl, CURLOPT_POSTFIELDS, body);
			curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE, (long) strlen(body));
		}
		else if (pg_strcasecmp(method, "GET") == 0)
			curl_easy_setopt(curl, CURLOPT_HTTPGET, 1L);
		curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
		curl_easy_setopt(curl, CURLOPT_USERAGENT, "pg_auth");
		curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 0L);
		curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_cb);
		curl_easy_setopt(curl, CURLOPT_WRITEDATA, &wb);
		curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, (long) Max(timeout_ms, 100));
		curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT_MS, (long) Max(Min(timeout_ms, 10000), 100));
		curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
		curl_easy_setopt(curl, CURLOPT_NOPROGRESS, 0L);
		curl_easy_setopt(curl, CURLOPT_XFERINFOFUNCTION, progress_cb);
		curl_easy_setopt(curl, CURLOPT_ERRORBUFFER, errbuf);

		res = curl_easy_perform(curl);
		if (res == CURLE_OK)
			curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &code);
	}
	PG_FINALLY();
	{
		if (headers)
			curl_slist_free_all(headers);
		if (curl)
			curl_easy_cleanup(curl);
	}
	PG_END_TRY();

	CHECK_FOR_INTERRUPTS();
	if (wb.overflow)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("HTTP response from %s exceeds 1 MB", url)));
	if (res != CURLE_OK)
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("HTTP request to %s failed: %s", url,
						errbuf[0] ? errbuf : curl_easy_strerror(res))));

	values[0] = Int32GetDatum((int32) code);
	values[1] = CStringGetTextDatum(wb.data.data);
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(BlessTupleDesc(tupdesc), values, nulls)));
#else
	no_curl();
	PG_RETURN_NULL();
#endif
}

/* ----------------------------------------------------------------
 * SMTP
 * ---------------------------------------------------------------- */

/* RFC 2047 encoded-word for a header value with non-ASCII text */
static void
append_header_text(StringInfo buf, const char *s)
{
	bool		ascii = true;

	for (const char *p = s; *p; p++)
		if ((unsigned char) *p >= 0x80)
			ascii = false;
	if (ascii)
	{
		appendStringInfoString(buf, s);
		return;
	}
	{
		int			len = strlen(s);
		int			enclen = pg_b64_enc_len(len);
		char	   *enc = palloc(enclen + 1);
		int			n = pg_b64_encode((const uint8 *) s, len, enc, enclen);

		enc[n < 0 ? 0 : n] = '\0';
		appendStringInfo(buf, "=?UTF-8?B?%s?=", enc);
	}
}

/* base64 body part, wrapped at 76 columns */
static void
append_b64_body(StringInfo buf, const char *s)
{
	int			len = strlen(s);
	int			enclen = pg_b64_enc_len(len);
	char	   *enc = palloc(enclen + 1);
	int			n = pg_b64_encode((const uint8 *) s, len, enc, enclen);

	for (int i = 0; i < n; i += 76)
	{
		appendBinaryStringInfo(buf, enc + i, Min(76, n - i));
		appendStringInfoString(buf, "\r\n");
	}
}

/* address check: one addr-spec, no spaces, brackets or line breaks */
static void
check_address(const char *what, const char *addr)
{
	const char *at = strchr(addr, '@');

	if (*addr == '\0' || at == NULL || at == addr || at[1] == '\0' ||
		strpbrk(addr, " \t\r\n<>,;\"()") != NULL || strlen(addr) > 320)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid %s address", what)));
}

#ifdef USE_PG_AUTH_CURL
typedef struct ReadBuf
{
	const char *data;
	size_t		len;
	size_t		pos;
} ReadBuf;

static size_t
read_cb(char *ptr, size_t size, size_t nmemb, void *userdata)
{
	ReadBuf    *rb = (ReadBuf *) userdata;
	size_t		n = Min(size * nmemb, rb->len - rb->pos);

	memcpy(ptr, rb->data + rb->pos, n);
	rb->pos += n;
	return n;
}
#endif

/* ----------------------------------------------------------------
 * auth._smtp_send(url, username, password, tls, from_addr, from_name,
 *                 to_addr, subject, html, text, timeout_ms) RETURNS text
 *
 * Send one message (multipart/alternative: text + HTML) and return its
 * Message-ID.  url is smtp://host:port or smtps://host:port.  tls:
 * 'require' (STARTTLS must succeed), 'try' or 'off' (ignored for smtps).
 * ---------------------------------------------------------------- */
Datum
pg_auth_smtp_send(PG_FUNCTION_ARGS)
{
#ifdef USE_PG_AUTH_CURL
	char	   *url,
			   *user,
			   *pass,
			   *tls,
			   *from_addr,
			   *from_name,
			   *to_addr,
			   *subject,
			   *html,
			   *txt;
	int			timeout_ms;
	StringInfoData msg;
	char		boundary[64];
	char		msgid[128];
	char		datebuf[128];
	CURL	   *volatile curl = NULL;
	struct curl_slist *volatile rcpt = NULL;
	ReadBuf		rb;
	char		errbuf[CURL_ERROR_SIZE];
	CURLcode	res = CURLE_OK;
	uint8		rnd[16];
	char		rndhex[33];
	pg_time_t	now = (pg_time_t) time(NULL);

	if (PG_ARGISNULL(0) || PG_ARGISNULL(4) || PG_ARGISNULL(6) || PG_ARGISNULL(7))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("url, from_addr, to_addr and subject are required")));
	url = text_to_cstring(PG_GETARG_TEXT_PP(0));
	user = PG_ARGISNULL(1) ? "" : text_to_cstring(PG_GETARG_TEXT_PP(1));
	pass = PG_ARGISNULL(2) ? "" : text_to_cstring(PG_GETARG_TEXT_PP(2));
	tls = PG_ARGISNULL(3) ? "try" : text_to_cstring(PG_GETARG_TEXT_PP(3));
	from_addr = text_to_cstring(PG_GETARG_TEXT_PP(4));
	from_name = PG_ARGISNULL(5) ? "" : text_to_cstring(PG_GETARG_TEXT_PP(5));
	to_addr = text_to_cstring(PG_GETARG_TEXT_PP(6));
	subject = text_to_cstring(PG_GETARG_TEXT_PP(7));
	html = PG_ARGISNULL(8) ? NULL : text_to_cstring(PG_GETARG_TEXT_PP(8));
	txt = PG_ARGISNULL(9) ? NULL : text_to_cstring(PG_GETARG_TEXT_PP(9));
	timeout_ms = PG_ARGISNULL(10) ? 30000 : PG_GETARG_INT32(10);

	if (pg_strncasecmp(url, "smtp://", 7) != 0 && pg_strncasecmp(url, "smtps://", 8) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("SMTP URL must start with smtp:// or smtps://")));
	check_address("sender", from_addr);
	check_address("recipient", to_addr);
	check_header_safe("sender name", from_name);
	check_header_safe("subject", subject);
	if (html == NULL && txt == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("a message needs an HTML or a text body")));

	if (!pg_strong_random(rnd, sizeof(rnd)))
		elog(ERROR, "could not generate random bytes");
	for (int i = 0; i < 16; i++)
		snprintf(rndhex + 2 * i, 3, "%02x", rnd[i]);
	snprintf(boundary, sizeof(boundary), "=_pg_auth_%s", rndhex);
	snprintf(msgid, sizeof(msgid), "<%s@%s>", rndhex, strchr(from_addr, '@') + 1);
	pg_strftime(datebuf, sizeof(datebuf), "%a, %d %b %Y %H:%M:%S +0000", pg_gmtime(&now));

	initStringInfo(&msg);
	appendStringInfo(&msg, "Date: %s\r\n", datebuf);
	appendStringInfoString(&msg, "From: ");
	if (from_name[0])
	{
		append_header_text(&msg, from_name);
		appendStringInfo(&msg, " <%s>\r\n", from_addr);
	}
	else
		appendStringInfo(&msg, "<%s>\r\n", from_addr);
	appendStringInfo(&msg, "To: <%s>\r\n", to_addr);
	appendStringInfoString(&msg, "Subject: ");
	append_header_text(&msg, subject);
	appendStringInfo(&msg, "\r\nMessage-ID: %s\r\nMIME-Version: 1.0\r\n", msgid);
	appendStringInfo(&msg, "Content-Type: multipart/alternative; boundary=\"%s\"\r\n\r\n", boundary);
	if (txt)
	{
		appendStringInfo(&msg, "--%s\r\nContent-Type: text/plain; charset=UTF-8\r\n"
						 "Content-Transfer-Encoding: base64\r\n\r\n", boundary);
		append_b64_body(&msg, txt);
	}
	if (html)
	{
		appendStringInfo(&msg, "--%s\r\nContent-Type: text/html; charset=UTF-8\r\n"
						 "Content-Transfer-Encoding: base64\r\n\r\n", boundary);
		append_b64_body(&msg, html);
	}
	appendStringInfo(&msg, "--%s--\r\n", boundary);

	rb.data = msg.data;
	rb.len = msg.len;
	rb.pos = 0;
	errbuf[0] = '\0';
	ensure_curl();

	PG_TRY();
	{
		char	   *mail_from = psprintf("<%s>", from_addr);

		curl = curl_easy_init();
		if (curl == NULL)
			elog(ERROR, "curl_easy_init failed");
		rcpt = curl_slist_append(rcpt, psprintf("<%s>", to_addr));
		curl_easy_setopt(curl, CURLOPT_URL, url);
		restrict_protocols(curl, true);
		if (user[0])
		{
			curl_easy_setopt(curl, CURLOPT_USERNAME, user);
			curl_easy_setopt(curl, CURLOPT_PASSWORD, pass);
		}
		if (pg_strncasecmp(url, "smtp://", 7) == 0)
		{
			if (strcmp(tls, "require") == 0)
				curl_easy_setopt(curl, CURLOPT_USE_SSL, (long) CURLUSESSL_ALL);
			else if (strcmp(tls, "try") == 0)
				curl_easy_setopt(curl, CURLOPT_USE_SSL, (long) CURLUSESSL_TRY);
		}
		curl_easy_setopt(curl, CURLOPT_MAIL_FROM, mail_from);
		curl_easy_setopt(curl, CURLOPT_MAIL_RCPT, rcpt);
		curl_easy_setopt(curl, CURLOPT_READFUNCTION, read_cb);
		curl_easy_setopt(curl, CURLOPT_READDATA, &rb);
		curl_easy_setopt(curl, CURLOPT_UPLOAD, 1L);
		curl_easy_setopt(curl, CURLOPT_INFILESIZE_LARGE, (curl_off_t) rb.len);
		curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, (long) Max(timeout_ms, 100));
		curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT_MS, (long) Max(Min(timeout_ms, 10000), 100));
		curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
		curl_easy_setopt(curl, CURLOPT_NOPROGRESS, 0L);
		curl_easy_setopt(curl, CURLOPT_XFERINFOFUNCTION, progress_cb);
		curl_easy_setopt(curl, CURLOPT_ERRORBUFFER, errbuf);
		res = curl_easy_perform(curl);
	}
	PG_FINALLY();
	{
		if (rcpt)
			curl_slist_free_all(rcpt);
		if (curl)
			curl_easy_cleanup(curl);
	}
	PG_END_TRY();

	CHECK_FOR_INTERRUPTS();
	if (res != CURLE_OK)
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("SMTP delivery failed: %s",
						errbuf[0] ? errbuf : curl_easy_strerror(res))));
	PG_RETURN_TEXT_P(cstring_to_text(msgid));
#else
	no_curl();
	PG_RETURN_NULL();
#endif
}

/* ----------------------------------------------------------------
 * Mail background worker
 * ---------------------------------------------------------------- */

static void
deliver_once(void)
{
	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	pgstat_report_activity(STATE_RUNNING, "pg_auth: mail outbox");

	if (SPI_execute("SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'pg_auth'",
					true, 1) == SPI_OK_SELECT && SPI_processed == 1)
	{
		SPI_execute("SET LOCAL ROLE auth_admin", false, 0);
		SPI_execute("SELECT auth.process_outbox()", false, 1);
	}

	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();
	pgstat_report_activity(STATE_IDLE, NULL);
}

void
pg_auth_worker_main(Datum main_arg)
{
	uint32		wait_event = 0;

	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();
	BackgroundWorkerInitializeConnection(pg_auth_database, NULL, 0);

	elog(LOG, "pg_auth: mail worker started for database \"%s\"", pg_auth_database);

	for (;;)
	{
		if (wait_event == 0)
			wait_event = WaitEventExtensionNew("PgAuthMail");
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 (pg_auth_mail_interval > 0 ? pg_auth_mail_interval : 60) * 1000L,
						 wait_event);
		ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();
		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}
		if (pg_auth_mail_interval <= 0)
			continue;

		PG_TRY();
		{
			deliver_once();
		}
		PG_CATCH();
		{
			/* log and carry on; a broken outbox must not kill the worker */
			EmitErrorReport();
			FlushErrorState();
			AbortCurrentTransaction();
			pgstat_report_activity(STATE_IDLE, NULL);
		}
		PG_END_TRY();
		pgstat_report_stat(true);
	}
}

void
_PG_init(void)
{
	BackgroundWorker worker;

	DefineCustomStringVariable("pg_auth.database",
							   "Database whose auth.email_outbox the pg_auth mail worker delivers.",
							   "Read when the worker starts.",
							   &pg_auth_database,
							   "postgres",
							   PGC_SIGHUP,
							   0,
							   NULL, NULL, NULL);
	DefineCustomIntVariable("pg_auth.mail_interval",
							"Seconds between mail outbox runs of the pg_auth worker; 0 pauses it.",
							NULL,
							&pg_auth_mail_interval,
							5, 0, 3600,
							PGC_SIGHUP,
							GUC_UNIT_S,
							NULL, NULL, NULL);

	if (!process_shared_preload_libraries_in_progress)
		return;

	MarkGUCPrefixReserved("pg_auth");

	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
	worker.bgw_restart_time = 10;
	snprintf(worker.bgw_library_name, MAXPGPATH, "pg_auth");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "pg_auth_worker_main");
	snprintf(worker.bgw_name, BGW_MAXLEN, "pg_auth mail worker");
	snprintf(worker.bgw_type, BGW_MAXLEN, "pg_auth");
	if (!IsBinaryUpgrade)
		RegisterBackgroundWorker(&worker);
}
