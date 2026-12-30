/*-------------------------------------------------------------------------
 *
 * pg_restapi.h
 *	  Shared declarations for the pg_restapi extension.
 *
 *	  Provides an auto-generated REST API for PostgreSQL tables,
 *	  served by a background worker running a TCP HTTP server.
 *	  Supports GET/POST/PUT/DELETE mapped to SELECT/INSERT/UPDATE/DELETE,
 *	  plus an optional OTLP trace receiver: OTLP/HTTP at /v1/traces and,
 *	  on pg_restapi.otlp_grpc_port, OTLP/gRPC over cleartext HTTP/2.
 *
 * Copyright (c) 2025, Vern AllWorks LLC (vernallworks.com)
 *
 * contrib/pg_restapi/pg_restapi.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef ALOHADB_RESTAPI_H
#define ALOHADB_RESTAPI_H

#include "postgres.h"
#include "fmgr.h"
#include "utils/jsonb.h"
#include "utils/timestamp.h"

/* ----------------------------------------------------------------
 * Constants
 * ---------------------------------------------------------------- */

#define RESTAPI_DEFAULT_PORT		8432
#ifdef WIN32
/* WaitForMultipleObjects() waits on at most 64 handles, a few are taken;
 * pg_restapi.max_connections is capped to this */
#define RESTAPI_MAX_CONNECTIONS		56
#else
#define RESTAPI_MAX_CONNECTIONS		64	/* unused: pg_restapi.max_connections */
#endif
#define RESTAPI_DEFAULT_MAX_CONNECTIONS	256
#define RESTAPI_PATH_PREFIX			"/api/"
#define RESTAPI_PATH_PREFIX_LEN		5
#define RESTAPI_MAX_HEADER_SIZE		(64 * 1024)		/* request line + headers */
#define RESTAPI_CHUNK_OVERHEAD		(64 * 1024)		/* allowance for chunk framing */
#define RESTAPI_DEFAULT_MAX_BODY_KB	16384			/* pg_restapi.max_body_size */
#define RESTAPI_MAX_MAX_BODY_KB		(512 * 1024)	/* stays below MaxAllocSize */
#define RESTAPI_READ_BUF_SIZE		8192
#define RESTAPI_WRITE_BUF_SIZE		(1024 * 1024)
#define RESTAPI_LISTEN_BACKLOG		128
#define RESTAPI_POLL_TIMEOUT_MS		1000
#define RESTAPI_DEFAULT_LIMIT		100
#define RESTAPI_OTLP_TRACES_PATH	"/v1/traces"

/* ----------------------------------------------------------------
 * Connection state machine
 * ---------------------------------------------------------------- */

typedef enum RestApiConnState
{
	RESTAPI_CONN_READING,		/* accumulating request data */
	RESTAPI_CONN_PROCESSING,	/* request complete, generating response */
	RESTAPI_CONN_WRITING,		/* sending response data */
	RESTAPI_CONN_DONE			/* finished, ready to close */
} RestApiConnState;

/* ----------------------------------------------------------------
 * RestApiRequest - parsed HTTP request
 * ---------------------------------------------------------------- */

typedef struct RestApiRequest
{
	char		method[8];			/* GET, POST, PUT, DELETE */
	char		path[256];			/* e.g., /api/users/42 */
	char	   *body;				/* request body, palloc'd and NUL-terminated
									 * (binary bodies may contain NULs) */
	int			body_len;			/* length of body */
	char		role[NAMEDATALEN];	/* from X-PG-Role header */
	int			content_length;		/* from Content-Length header */
	bool		chunked;			/* Transfer-Encoding: chunked */
	char		content_type[128];	/* Content-Type header */
	char		content_encoding[64];	/* Content-Encoding header */
	char		authorization[8192];	/* Authorization header (JWTs can be long) */
	char		apikey[8192];		/* apikey header (anon/service key) */
	char	   *target;				/* full request target incl. query (palloc'd);
									 * path[] may be truncated for /storage/v1/ */
	char	   *query;				/* query string after '?' (palloc'd), or NULL */
	char	   *headers;			/* raw header block, CRLF-separated (palloc'd) */
	int			headers_len;
	const char *hdr_start;			/* raw header lines (into the connection's
									 * read buffer; see restapi_req_header) */
	const char *hdr_end;			/* final CRLF of the header block */
	bool		tls;				/* received over TLS (https://) */
} RestApiRequest;

/* ----------------------------------------------------------------
 * RestApiResponse - HTTP response to send back
 * ---------------------------------------------------------------- */

typedef struct RestApiResponse
{
	int			status_code;		/* HTTP status: 200, 201, 404, etc. */
	char	   *body;				/* response body, palloc'd */
	int			body_len;			/* length of body */
	const char *content_type;		/* static string; NULL = application/json */
	const char *extra_headers;		/* optional extra header lines, each ending
									 * in CRLF, emitted verbatim; or NULL */
	char	   *headers;			/* extra header lines, each ending in CRLF,
									 * palloc'd; NULL if none */
} RestApiResponse;

/* ----------------------------------------------------------------
 * RestApiConn - per-connection state
 * ---------------------------------------------------------------- */

typedef struct RestApiConn
{
	pgsocket		fd;				/* socket, or PGINVALID_SOCKET */
	RestApiConnState state;			/* current connection state */
	char		   *read_buf;		/* incoming data buffer */
	int				read_len;		/* bytes in read_buf */
	int				read_cap;		/* allocated size of read_buf */
	char		   *write_buf;		/* outgoing data buffer */
	int				write_len;		/* bytes in write_buf */
	int				write_pos;		/* bytes already sent */
	int				header_len;		/* bytes up to and including the blank
									 * line; 0 while headers are incomplete */
	int				content_length;	/* declared body length */
	bool			chunked;		/* Transfer-Encoding: chunked */
	int				error_status;	/* early error (400/411/413/431), or 0 */
	int				body_limit;		/* max body bytes for this request (set
									 * once the headers are in) */
	struct RestApiH2 *h2;			/* HTTP/2 (gRPC) state, NULL for HTTP/1.1 */
	struct RestApiWs *ws;			/* WebSocket (Realtime) state, or NULL */
	struct RestApiTls *tls;			/* TLS state (restapi_tls.c), or NULL */
	int				request_len;	/* bytes of the current request, once
									 * complete (more may follow: pipelining) */
	bool			keep_alive;		/* keep the connection after the response */
	int				requests;		/* responses sent on this connection */
	TimestampTz		idle_since;		/* when it started waiting for a request */
	TimestampTz		request_start;	/* first byte of the current request */
	TimestampTz		progress_at;	/* last bytes received or sent */
	int				scan_pos;		/* header end searched up to here */
	int				chunk_pos;		/* chunked body: complete chunks end here */
	int				chunk_decoded;	/* ... holding this many body bytes */
	struct RestApiProxy *proxy;		/* relayed to worker 0 (Realtime over TLS
									 * in another worker), or NULL */
	bool			handed_off;		/* worker 0: received from another worker */
	bool			relayed_tls;	/* worker 0: the client speaks TLS to the
									 * worker that relays it */
	char			peer_tag;		/* wait-event tag of the relay socket
									 * (see pg_restapi_worker_main) */
} RestApiConn;

/* ----------------------------------------------------------------
 * GUC variables (defined in pg_restapi.c)
 * ---------------------------------------------------------------- */

extern int	restapi_port;
extern char *restapi_database;
extern char *restapi_default_role;
extern char *restapi_schema;
extern char *restapi_listen_address;
extern int	restapi_max_body_size;	/* kB */
extern char *restapi_otlp_traces_function;
extern char *restapi_otlp_token;
extern char *restapi_api_token;
extern char *restapi_allowed_roles;
extern char *restapi_rpc_schemas;
extern char *restapi_jwt_secret;
extern char *restapi_functions_schema;
extern char *restapi_jwt_aud;
extern char *restapi_jwt_roles;
extern int	restapi_jwt_leeway;
extern int	restapi_otlp_grpc_port;
extern int	restapi_keepalive_timeout;	/* s, 0 = Connection: close */
extern int	restapi_keepalive_requests;
extern int	restapi_request_timeout;	/* s, 0 = none */
extern int	restapi_workers;			/* pg_restapi.workers (0 = automatic) */
extern int	restapi_nworkers;			/* HTTP workers actually started */
extern int	restapi_worker_index;		/* this worker: 0 .. restapi_nworkers - 1 */

/* "Authorization: Bearer <token>" check, constant time (restapi_otlp.c) */
extern bool restapi_bearer_ok(const char *authorization, const char *token);

/* {"error": message} response for the table API (restapi_handler.c) */
extern RestApiResponse *restapi_error_response(int status_code, const char *message);
extern char *restapi_memdup(const char *src, int len);

/* pg_restapi.max_body_size in bytes */
#define RESTAPI_MAX_BODY_BYTES()	((int) ((int64) restapi_max_body_size * 1024))

/* ----------------------------------------------------------------
 * Background worker entry point (exported for postmaster)
 * ---------------------------------------------------------------- */

extern PGDLLEXPORT void pg_restapi_worker_main(Datum main_arg);

/* ----------------------------------------------------------------
 * SQL-callable functions
 * ---------------------------------------------------------------- */

extern Datum pg_restapi_handle(PG_FUNCTION_ARGS);
extern Datum pg_restapi_status(PG_FUNCTION_ARGS);
extern Datum pg_restapi_endpoints(PG_FUNCTION_ARGS);

/* ----------------------------------------------------------------
 * HTTP layer (restapi_http.c)
 * ---------------------------------------------------------------- */

extern bool http_parse_request(const char *raw, int raw_len,
							   RestApiRequest *req);
extern char *http_format_response(RestApiResponse *resp, int keepalive_secs, int *out_len);
extern char *http_header_value(RestApiRequest *req, const char *name);
extern char *restapi_req_header(RestApiRequest *req, const char *name);
extern void restapi_req_headers_json(RestApiRequest *req, StringInfo buf,
									 const char *const *skip);

/* ----------------------------------------------------------------
 * Handler layer (restapi_handler.c)
 * ---------------------------------------------------------------- */

extern RestApiResponse *restapi_handle_request(RestApiRequest *req);

/* ----------------------------------------------------------------
 * OTLP/HTTP receiver (restapi_otlp.c)
 * ---------------------------------------------------------------- */

/* restapi_otlp_pb.c */
extern char *otlp_pb_traces_to_json(const char *buf, int len, size_t max_out,
									int *out_len, const char **errmsg);
extern char *otlp_pb_status(int grpc_code, const char *message, int *out_len);

/* google.rpc.Code values */
#define GRPC_OK					0
#define GRPC_INVALID_ARGUMENT	3
#define GRPC_NOT_FOUND			5
#define GRPC_PERMISSION_DENIED	7
#define GRPC_RESOURCE_EXHAUSTED	8
#define GRPC_UNIMPLEMENTED		12
#define GRPC_INTERNAL			13
#define GRPC_UNAVAILABLE		14
#define GRPC_UNAUTHENTICATED	16

/* outcome of an OTLP export: status 200, or HTTP status + gRPC code */
typedef struct RestApiOtlpResult
{
	int			status;
	int			grpc_code;
	char	   *message;
} RestApiOtlpResult;

extern bool restapi_otlp_check_enabled(RestApiOtlpResult *r);
extern bool restapi_otlp_check_token(const char *authorization,
									 RestApiOtlpResult *r);
extern int	restapi_otlp_inflate(const char *in, int in_len, int max_out,
								 char **out, int *out_len);
extern void restapi_otlp_ingest(const char *body, int body_len, bool pb,
								MemoryContext cxt, RestApiOtlpResult *r);
extern RestApiResponse *restapi_otlp_error(int status_code, int grpc_code,
										   const char *message);
extern RestApiResponse *restapi_handle_otlp(RestApiRequest *req,
											MemoryContext resp_cxt);

/* ----------------------------------------------------------------
 * RPC API and authentication (restapi_rpc.c)
 * ---------------------------------------------------------------- */

#define RESTAPI_RPC_PATH	"/rpc"

extern RestApiResponse *restapi_authenticate(RestApiRequest *req, const char *what);
extern void restapi_set_request_claims(const char *claims);
extern RestApiResponse *restapi_error_from_edata(ErrorData *edata);

/* HTTP-triggered functions, /functions/v1/<name> (restapi_functions.c) */
extern RestApiResponse *restapi_handle_functions(RestApiRequest *req, MemoryContext resp_cxt);

/* JSON Web Tokens (restapi_jwt.c) */
#define RESTAPI_JWT_HS256	1
#define RESTAPI_JWT_RS256	2
#define RESTAPI_JWT_ES256	3

/* a decoded compact JWS (restapi_jwt_split) */
typedef struct RestApiJwtParts
{
	int			alg;			/* RESTAPI_JWT_* */
	char	   *kid;			/* header "kid", or NULL */
	Jsonb	   *payload;		/* claims (an object) */
	uint8	   *sig;
	int			siglen;
	int			signed_len;		/* bytes of the token that are signed */
} RestApiJwtParts;

extern bool restapi_jwt_verify(const char *token, char **role, char **claims, const char **err);
extern bool restapi_jwt_configured(void);
extern bool restapi_jwt_split(const char *token, RestApiJwtParts *t, const char **err);
extern bool restapi_jwt_check_times(Jsonb *payload, const char **err);
extern uint8 *restapi_b64url_decode(const char *in, int inlen, int *outlen);
extern char *restapi_jwt_sign(const char *payload_json, const char *secret);

/* RS256 / ES256 keys from JSON Web Key Sets (restapi_jwks.c) */
typedef struct RestApiJwk
{
	char	   *kid;			/* or NULL */
	int			alg;			/* the one algorithm the key is used for */
	void	   *pkey;			/* EVP_PKEY */
} RestApiJwk;

typedef struct RestApiJwkSet
{
	MemoryContext cxt;			/* where keys[] and the kids live */
	int			nkeys;
	RestApiJwk *keys;
	int			nskipped;		/* supported keys that could not be used */
	const char *skip_reason;	/* why the first of them was skipped */
} RestApiJwkSet;

extern char *restapi_jwt_jwks;
extern char *restapi_jwt_issuers;
extern int	restapi_jwt_jwks_refresh;

extern void restapi_jwks_define_gucs(void);
extern int	restapi_jwt_alg_from_name(const char *name, int len);
extern bool restapi_jwks_parse(const char *json, RestApiJwkSet *set, const char **err);
extern void restapi_jwks_free(RestApiJwkSet *set);
extern bool restapi_jwks_verify(const RestApiJwkSet *set, int alg, const char *kid,
								const uint8 *msg, size_t msglen,
								const uint8 *sig, size_t siglen, int *candidates);
extern bool restapi_jwks_configured(void);
extern bool restapi_jwks_verify_configured(int alg, const char *kid,
										   const uint8 *msg, size_t msglen,
										   const uint8 *sig, size_t siglen, const char **err);
extern bool restapi_jwt_issuer_ok(const char *iss, int len);
extern RestApiResponse *restapi_handle_rpc(RestApiRequest *req, MemoryContext resp_cxt);

/* authentication API at /auth/v1, served by pg_auth (restapi_auth.c) */
extern RestApiResponse *restapi_handle_auth(RestApiRequest *req, RestApiConn *conn,
											MemoryContext resp_cxt);

/* ----------------------------------------------------------------
 * Storage API at /storage/v1 (restapi_storage.c)
 * ---------------------------------------------------------------- */

#define RESTAPI_STORAGE_PREFIX	"/storage/v1/"

extern char *restapi_storage_path;
extern int	restapi_storage_backend;
extern int	restapi_storage_max_file_size;	/* kB */

#define RESTAPI_STORAGE_BACKEND_FILE		0
#define RESTAPI_STORAGE_BACKEND_DATABASE	1
#define RESTAPI_STORAGE_BACKEND_S3			2	/* restapi_s3.c */

extern void restapi_storage_define_gucs(void);
extern int	restapi_storage_body_limit(void);
extern RestApiResponse *restapi_storage_error(int status, const char *code,
											  const char *message);
extern RestApiResponse *restapi_handle_storage(RestApiRequest *req,
											   MemoryContext resp_cxt);

/* verify an HS256 token's signature only (restapi_jwt.c) */
extern bool restapi_jwt_decode(const char *token, const char *secret,
							   char **payload_json, const char **err);

/* ----------------------------------------------------------------
 * OTLP/gRPC receiver: HTTP/2 connections (restapi_grpc.c)
 * ---------------------------------------------------------------- */

extern void restapi_h2_init(RestApiConn *conn);
extern uint32 restapi_h2_wait_events(RestApiConn *conn);
extern bool restapi_h2_read(RestApiConn *conn);
extern bool restapi_h2_write(RestApiConn *conn);
extern void restapi_h2_free(RestApiConn *conn);

/* ----------------------------------------------------------------
 * table REST API at /rest/v1 (restapi_postgrest.c)
 * ---------------------------------------------------------------- */

#define RESTAPI_REST_PATH	"/rest/v1"

extern char *restapi_rest_schemas;
extern int	restapi_rest_max_rows;
extern bool restapi_rest_aggregates;

extern RestApiResponse *restapi_handle_rest(RestApiRequest *req, MemoryContext resp_cxt);

/* ----------------------------------------------------------------
 * Realtime: WebSocket endpoint /realtime/v1/websocket (restapi_ws.c,
 * restapi_realtime*.c)
 * ---------------------------------------------------------------- */

extern int	restapi_max_connections;	/* pg_restapi.max_connections */

extern bool restapi_ws_is_upgrade_path(const char *path);
extern RestApiResponse *restapi_ws_upgrade(RestApiConn *conn, RestApiRequest *req);
extern uint32 restapi_ws_wait_events(RestApiConn *conn);
extern bool restapi_ws_read(RestApiConn *conn);
extern bool restapi_ws_write(RestApiConn *conn);
extern void restapi_ws_free(RestApiConn *conn);
extern void restapi_realtime_define_gucs(void);
extern long restapi_realtime_tick(void);	/* returns ms until the next tick */

/* ----------------------------------------------------------------
 * TLS (restapi_tls.c) and the socket I/O of all connections
 * ---------------------------------------------------------------- */

typedef struct RestApiTls RestApiTls;

#define RESTAPI_TLS_CLOSE	0x80000000U	/* restapi_tls_events: close it */

extern bool restapi_ssl;			/* pg_restapi.ssl */

extern void restapi_tls_define_gucs(void);
extern void restapi_tls_configure(bool worker_start);
extern bool restapi_tls_active(void);
extern bool restapi_tls_attach(RestApiConn *conn);
extern void restapi_tls_close(RestApiConn *conn);
extern uint32 restapi_tls_wait_events(RestApiConn *conn, uint32 wanted, long *timeout_ms);
extern uint32 restapi_tls_events(RestApiConn *conn, uint32 events, uint64 round);
extern bool restapi_tls_pending(RestApiConn *conn, uint64 round);

/* recv()/send() of a client connection, through TLS when it has it */
extern ssize_t restapi_conn_recv(RestApiConn *conn, void *buf, size_t len);
extern ssize_t restapi_conn_send(RestApiConn *conn, const void *buf, size_t len);
extern void restapi_conn_send_small(RestApiConn *conn, const char *data, int len);

/* ----------------------------------------------------------------
 * Several HTTP workers (restapi_workers.c)
 *
 * Each worker listens on pg_restapi.port with SO_REUSEPORT (Linux) or
 * SO_REUSEPORT_LB (FreeBSD), so the kernel spreads new connections over
 * them.  Worker 0 also runs everything that must exist once: Realtime
 * (WebSocket sessions are handed to it by the other workers), the OTLP/gRPC
 * port and the periodic jobs.  Elsewhere only one worker is started.
 * ---------------------------------------------------------------- */
#ifndef WIN32
#include <sys/socket.h>
#if (defined(__linux__) && defined(SO_REUSEPORT)) || defined(SO_REUSEPORT_LB)
#define RESTAPI_MULTI_WORKER 1
#endif
#endif

#define RESTAPI_MAX_WORKERS		64
#define RESTAPI_AUTO_MAX_WORKERS	4

extern int	restapi_workers_to_start(int setting, int max_worker_processes,
									 const char **why_one);
extern bool restapi_storage_gc_claim(TimestampTz now, int interval_secs);

#ifdef RESTAPI_MULTI_WORKER
extern void restapi_listen_lock(bool *first);
extern void restapi_listen_unlock(bool listening);
extern void restapi_listen_forget(void);
extern pgsocket restapi_handoff_listen(void);
extern bool restapi_handoff_send(pgsocket client, bool tls, const char *data,
								 int len, pgsocket *relay);
extern pgsocket restapi_handoff_receive(pgsocket listen_fd, bool *tls,
										char **data, int *len);
#endif

#endif							/* ALOHADB_RESTAPI_H */
