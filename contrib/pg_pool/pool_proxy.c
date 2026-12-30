/*-------------------------------------------------------------------------
 *
 * pool_proxy.c
 *	  The pg_pool connection proxy.
 *
 * One background worker runs a single event loop over every socket:
 *
 *	clients		connections accepted on pg_pool.port (TCP, and a Unix socket
 *				next to the server's).  A client is authenticated by the
 *				proxy itself, using the server's pg_hba.conf and the role's
 *				stored password, before it is given a server connection.
 *
 *	links		connections from the proxy to the server, opened with libpq
 *				over the server's Unix socket (or pg_pool.server_host).  They
 *				are grouped in pools, one per database, role and startup
 *				options.  A client logged in with a SCRAM password lends the
 *				pool its SCRAM keys, so the proxy can open server connections
 *				as that role without knowing the password.
 *
 * In session mode a client keeps its link until it disconnects, and the link
 * is reset with DISCARD ALL before it is reused.  In transaction mode a link
 * goes back to the pool whenever the server reports ReadyForQuery with no
 * transaction open and every request the client sent has been answered.
 *
 * Responses are matched to requests with a queue per link: every message
 * that the server answers adds an entry saying how its answer is recognised
 * and whether it goes to the client, is dropped (the proxy's own requests)
 * or is made up by the proxy (requests the proxy answers itself).  This
 * keeps the order of answers exactly as the client expects.
 *
 * In transaction mode a client that creates session state the next link
 * would not have (a named prepared statement, SQL PREPARE, LISTEN) is pinned:
 * it keeps its link until it disconnects, as in session mode.  Settings
 * the server reports (application_name, client_encoding, DateStyle,
 * IntervalStyle, TimeZone, search_path, default_transaction_read_only) are
 * carried per client and set on a link when it changes hands.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_pool/pool_proxy.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#ifndef WIN32
#include <poll.h>
#include <pwd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <netdb.h>
#endif

#ifdef USE_OPENSSL
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#endif

#include "access/htup_details.h"
#include "access/xact.h"
#include "catalog/pg_authid.h"
#include "common/base64.h"
#include "common/cryptohash.h"
#include "common/hmac.h"
#include "common/ip.h"
#include "common/scram-common.h"
#include "lib/ilist.h"
#include "libpq-fe.h"
#include "libpq/crypt.h"
#include "libpq/hba.h"
#include "libpq/libpq-be.h"
#include "libpq/pqcomm.h"
#include "libpq/scram.h"
#include "miscadmin.h"
#include "port/pg_bswap.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "postmaster/postmaster.h"
#include "storage/ipc.h"
#include "storage/pmsignal.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"
#include "utils/syscache.h"
#include "utils/resowner.h"
#include "utils/timestamp.h"
#include "utils/varlena.h"
#include "common/pg_prng.h"

#include "pg_pool.h"

#ifdef WIN32
#define poll(fds, n, t) WSAPoll(fds, n, t)
#endif

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

/* Stop reading from one side while the other has this much unsent */
#define HIGH_WATER		(256 * 1024)
/* Largest startup packet accepted, as the server does */
#define MAX_STARTUP		10000
/* Largest message accepted from a client, as the server does */
#define MAX_MESSAGE		(1024 * 1024 * 1024)
#define MAX_LISTEN		64

/* ---------------------------------------------------------------- buffers */

typedef struct Buf
{
	char	   *data;
	size_t		start;
	size_t		end;
	size_t		cap;
} Buf;

static inline size_t
buf_len(Buf *b)
{
	return b->end - b->start;
}

static void
buf_reserve(Buf *b, size_t n)
{
	if (b->start > 0 && b->cap - b->end < n)
	{
		memmove(b->data, b->data + b->start, b->end - b->start);
		b->end -= b->start;
		b->start = 0;
	}
	if (b->cap - b->end < n)
	{
		size_t		ncap = Max(b->cap * 2, 8192);

		while (ncap - b->end < n)
			ncap *= 2;
		if (b->data == NULL)
			b->data = MemoryContextAllocHuge(TopMemoryContext, ncap);
		else
			b->data = repalloc_huge(b->data, ncap);
		b->cap = ncap;
	}
}

static void
buf_append(Buf *b, const void *data, size_t n)
{
	buf_reserve(b, n);
	memcpy(b->data + b->end, data, n);
	b->end += n;
}

static void
buf_consume(Buf *b, size_t n)
{
	b->start += n;
	if (b->start == b->end)
		b->start = b->end = 0;
}

static void
buf_free(Buf *b)
{
	if (b->data)
		pfree(b->data);
	memset(b, 0, sizeof(Buf));
}

/* Shrink a buffer that grew for one large message */
static void
buf_trim(Buf *b)
{
	if (b->start == b->end && b->cap > 1024 * 1024)
		buf_free(b);
}

static void
put_int32(StringInfo s, int32 v)
{
	uint32		n = pg_hton32((uint32) v);

	appendBinaryStringInfo(s, &n, 4);
}

static void
put_str(StringInfo s, const char *str)
{
	appendBinaryStringInfo(s, str, strlen(str) + 1);
}

static void
msg_start(StringInfo s, char type)
{
	appendStringInfoChar(s, type);
	put_int32(s, 0);
}

/* Fill in the length of the message started at offset 'at' */
static void
msg_finish(StringInfo s, int at)
{
	uint32		n = pg_hton32((uint32) (s->len - at - 1));

	memcpy(s->data + at + 1, &n, 4);
}

static inline uint32
get_uint32(const char *p)
{
	uint32		n;

	memcpy(&n, p, 4);
	return pg_ntoh32(n);
}

static inline uint16
get_uint16(const char *p)
{
	uint16		n;

	memcpy(&n, p, 2);
	return pg_ntoh16(n);
}

/* --------------------------------------------------------- reported settings */

/*
 * Settings the server reports in ParameterStatus.  The first NTRACKED can be
 * changed by a client and are carried per client in transaction mode.
 */
static const char *const report_names[] = {
	"application_name",
	"client_encoding",
	"DateStyle",
	"IntervalStyle",
	"TimeZone",
	"search_path",
	"default_transaction_read_only",
	"server_version",
	"server_encoding",
	"integer_datetimes",
	"standard_conforming_strings",
	"is_superuser",
	"session_authorization",
	"in_hot_standby",
	"scram_iterations",
};
#define NTRACKED 7
#define NREPORT lengthof(report_names)

static int
report_index(const char *name)
{
	for (int i = 0; i < (int) NREPORT; i++)
		if (pg_strcasecmp(name, report_names[i]) == 0)
			return i;
	return -1;
}

/* ------------------------------------------------------------ structures */

typedef enum ClientState
{
	CS_STARTUP,					/* reading the startup packet */
	CS_TLS,						/* TLS handshake */
	CS_SASL_INIT,				/* waiting for SASLInitialResponse */
	CS_SASL_FINAL,				/* waiting for the SCRAM client-final message */
	CS_PASSWORD,				/* waiting for a cleartext password */
	CS_LOGIN,					/* authenticated; setting up a server link */
	CS_READY,					/* logged in */
	CS_CLOSING,					/* sending what is left, then closing */
} ClientState;

typedef enum LinkState
{
	LS_CONNECTING,
	LS_IDLE,
	LS_ACTIVE,
} LinkState;

typedef enum QAction
{
	QA_FORWARD,					/* the answer goes to the client */
	QA_DROP,					/* the proxy's own request: drop the answer */
} QAction;

typedef struct QEntry
{
	char		type;			/* frontend message type */
	char		action;			/* QAction */
	bool		reset;			/* DISCARD ALL before the link is reused */
} QEntry;

typedef struct Pool Pool;
typedef struct Client Client;

typedef struct Link
{
	dlist_node	node;			/* in pool->links */
	Pool	   *pool;
	LinkState	state;
	PGconn	   *conn;
	PGcancel   *cancel;
	pgsocket	sock;
	PostgresPollingStatusType poll;
	Client	   *client;
	Buf			in;
	Buf			out;
	char		txstatus;
	char	   *params[NREPORT];
	/* response queue */
	QEntry	   *q;
	int			qhead;
	int			qtail;
	int			qcap;
	/* the server message being read */
	char		mtype;
	int64		mremain;		/* body bytes left; -1 = reading a header */
	bool		mforward;
	bool		mterminates;
	bool		merror_ext;		/* an error ending an extended request */
	TimestampTz idle_since;
	bool		resetting;		/* DISCARD ALL is running */
	bool		broken;			/* must be closed */
	bool		dead;			/* closed; freed at the end of the loop */
	int			pollidx;
} Link;

struct Pool
{
	dlist_node	node;
	char	   *key;
	char	   *database;
	char	   *user;
	char	   *options;
	dlist_head	links;
	dlist_head	waiters;
	int			nlinks;
	int			nidle;
	int			nconnecting;
	int			nwaiting;
	int			nclients;
	int			slot;			/* index in pool_shared->pools or -1 */
	bool		in_wake;		/* pool_wake is running */
	int64		served;			/* not yet added to shared memory */
	char		last_error[256];
	/* credentials lent by the last client that logged in */
	bool		have_keys;
	uint8		client_key[SCRAM_MAX_KEY_LEN];
	uint8		server_key[SCRAM_MAX_KEY_LEN];
	char	   *password;
	TimestampTz empty_since;
	char	   *defaults[NTRACKED];	/* server defaults, from the first link */
};

struct Client
{
	dlist_node	node;			/* in the client list */
	dlist_node	wait_node;		/* in pool->waiters */
	MemoryContext cxt;
	ClientState state;
	pgsocket	sock;
	SockAddr	raddr;
	bool		is_unix;
	char		peer[NI_MAXHOST + 8];
#ifdef USE_OPENSSL
	SSL		   *ssl;
	bool		ssl_want_write;
	bool		direct_tls;
	bool		alpn;
#endif
	Buf			in;
	Buf			out;
	TimestampTz since;
	char	   *user;
	char	   *database;
	char	   *want[NTRACKED];
	char	   *known[NTRACKED];
	char	   *startup_extra;	/* options for the pool key */
	int			mode;
	Pool	   *pool;
	Link	   *link;
	bool		waiting;
	int32		cancel_pid;
	int32		cancel_key;
	/* the client message being forwarded */
	int64		cremain;
	/* SCRAM */
	bool		mock;
	bool		plus;
	char		cbind_flag;
	char	   *nonce;
	char	   *client_first_bare;
	char	   *server_first;
	int			iterations;
	char	   *salt;
	uint8		stored_key[SCRAM_MAX_KEY_LEN];
	uint8		server_key[SCRAM_MAX_KEY_LEN];
	char	   *shadow;
	bool		pinned;			/* keeps its link until it disconnects */
	bool		close_after_flush;
	bool		dead;			/* closed; freed at the end of the loop */
	int			pollidx;
};

/* ------------------------------------------------------------- globals */

static MemoryContext ProxyContext;
static MemoryContext TempContext;	/* reset every loop */
static ResourceOwner ProxyOwner;	/* for crypto contexts outside transactions */
static dlist_head clients = DLIST_STATIC_INIT(clients);
static dlist_head pools = DLIST_STATIC_INIT(pools);
static int	nclients;
static int	nlinks_total;
static pgsocket listen_socks[MAX_LISTEN];
static int	nlisten;
static char *unix_socket_path;
static int	listen_port;
static char *listen_spec;
static TimestampTz listen_retry_at;
static int32 next_cancel_pid = 1;
static TimestampTz last_tick;

#ifdef USE_OPENSSL
static SSL_CTX *ssl_ctx;
static uint8 cert_hash[EVP_MAX_MD_SIZE];
static unsigned int cert_hash_len;
#endif

static void client_close(Client *c);
static void client_fatal(Client *c, const char *sqlstate, const char *fmt,...) pg_attribute_printf(3, 4);
static void client_process(Client *c);
static void link_close(Link *l, const char *why);
static void link_kill(Link *l);
static void link_release(Link *l);
static void link_process(Link *l);
static void link_attach(Link *l, Client *c);
static void pool_wake(Pool *p);
static void finish_login(Client *c);

/* --------------------------------------------------------- socket i/o */

static void
sock_close(pgsocket s)
{
	if (s != PGINVALID_SOCKET)
		closesocket(s);
}

static bool
would_block(void)
{
	return errno == EWOULDBLOCK || errno == EAGAIN || errno == EINTR;
}

/* Read from a client; returns bytes, 0 at EOF, -1 to retry later, -2 error */
static ssize_t
client_read(Client *c, char *buf, size_t len)
{
	ssize_t		n;

#ifdef USE_OPENSSL
	if (c->ssl)
	{
		int			err;

		ERR_clear_error();
		n = SSL_read(c->ssl, buf, (int) len);
		if (n > 0)
			return n;
		err = SSL_get_error(c->ssl, (int) n);
		if (err == SSL_ERROR_WANT_READ)
			return -1;
		if (err == SSL_ERROR_WANT_WRITE)
		{
			c->ssl_want_write = true;
			return -1;
		}
		if (err == SSL_ERROR_ZERO_RETURN)
			return 0;
		return -2;
	}
#endif
	n = recv(c->sock, buf, len, 0);
	if (n < 0)
		return would_block() ? -1 : -2;
	return n;
}

static ssize_t
client_write(Client *c, const char *buf, size_t len)
{
	ssize_t		n;

#ifdef USE_OPENSSL
	if (c->ssl)
	{
		int			err;

		ERR_clear_error();
		n = SSL_write(c->ssl, buf, (int) len);
		if (n > 0)
			return n;
		err = SSL_get_error(c->ssl, (int) n);
		if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE)
			return -1;
		return -2;
	}
#endif
	n = send(c->sock, buf, len, MSG_NOSIGNAL);
	if (n < 0)
		return would_block() ? -1 : -2;
	return n;
}

/* Send what is buffered for a client; false if the connection failed */
static bool
client_flush(Client *c)
{
	while (buf_len(&c->out) > 0)
	{
		ssize_t		n = client_write(c, c->out.data + c->out.start, buf_len(&c->out));

		if (n == -1)
			return true;
		if (n < 0)
			return false;
		buf_consume(&c->out, n);
	}
	buf_trim(&c->out);
	return true;
}

static bool
link_flush(Link *l)
{
	while (buf_len(&l->out) > 0)
	{
		ssize_t		n = send(l->sock, l->out.data + l->out.start, buf_len(&l->out), MSG_NOSIGNAL);

		if (n < 0)
			return would_block();
		buf_consume(&l->out, n);
	}
	buf_trim(&l->out);
	return true;
}

static void
client_send(Client *c, StringInfo s)
{
	buf_append(&c->out, s->data, s->len);
}

/* ------------------------------------------------------- client messages */

static void
send_error_fields(Client *c, const char *severity, const char *sqlstate, const char *msg)
{
	StringInfoData s;

	initStringInfo(&s);
	msg_start(&s, 'E');
	appendStringInfoChar(&s, 'S');
	put_str(&s, severity);
	appendStringInfoChar(&s, 'V');
	put_str(&s, severity);
	appendStringInfoChar(&s, 'C');
	put_str(&s, sqlstate);
	appendStringInfoChar(&s, 'M');
	put_str(&s, msg);
	appendStringInfoChar(&s, '\0');
	msg_finish(&s, 0);
	client_send(c, &s);
	pfree(s.data);
}

/* Send a FATAL error and close the client once it has been sent */
static void
client_fatal(Client *c, const char *sqlstate, const char *fmt,...)
{
	va_list		ap;
	char		msg[1024];

	va_start(ap, fmt);
	vsnprintf(msg, sizeof(msg), fmt, ap);
	va_end(ap);
	if (c->state != CS_CLOSING)
		send_error_fields(c, "FATAL", sqlstate, msg);
	c->state = CS_CLOSING;
}

static void
send_auth(Client *c, int32 code, const char *data, int len)
{
	StringInfoData s;

	initStringInfo(&s);
	msg_start(&s, 'R');
	put_int32(&s, code);
	if (data)
		appendBinaryStringInfo(&s, data, len);
	msg_finish(&s, 0);
	client_send(c, &s);
	pfree(s.data);
}

static void
send_param(Client *c, const char *name, const char *value)
{
	StringInfoData s;

	initStringInfo(&s);
	msg_start(&s, 'S');
	put_str(&s, name);
	put_str(&s, value);
	msg_finish(&s, 0);
	client_send(c, &s);
	pfree(s.data);
}

/* ------------------------------------------------------------ pools */

static void
pool_slot_assign(Pool *p)
{
	p->slot = -1;
	if (!pool_shared)
		return;
	LWLockAcquire(pool_shared->lock, LW_EXCLUSIVE);
	for (int i = 0; i < POOL_MAX_POOLS; i++)
		if (pool_shared->pools[i].name[0] == '\0')
		{
			PoolEntry  *pe = &pool_shared->pools[i];

			memset(pe, 0, sizeof(PoolEntry));
			snprintf(pe->name, POOL_MAX_NAME_LEN, "%s/%s%s", p->database, p->user,
					 p->options ? " (options)" : "");
			pe->pool_size = pool_size_guc;
			p->slot = i;
			pool_shared->num_pools = Max(pool_shared->num_pools, i + 1);
			break;
		}
	LWLockRelease(pool_shared->lock);
}

static Pool *
pool_get(const char *database, const char *user, const char *options)
{
	StringInfoData key;
	dlist_iter	it;
	Pool	   *p;
	MemoryContext old;

	initStringInfo(&key);
	appendStringInfo(&key, "%s%c%s%c%s", database, 0, user, 0, options ? options : "");
	dlist_foreach(it, &pools)
	{
		p = dlist_container(Pool, node, it.cur);
		if (memcmp(p->key, key.data, key.len + 1) == 0 &&
			strcmp(p->database, database) == 0 && strcmp(p->user, user) == 0 &&
			strcmp(p->options ? p->options : "", options ? options : "") == 0)
		{
			pfree(key.data);
			return p;
		}
	}
	old = MemoryContextSwitchTo(ProxyContext);
	p = palloc0(sizeof(Pool));
	p->key = palloc(key.len + 1);
	memcpy(p->key, key.data, key.len + 1);
	p->database = pstrdup(database);
	p->user = pstrdup(user);
	p->options = options ? pstrdup(options) : NULL;
	dlist_init(&p->links);
	dlist_init(&p->waiters);
	MemoryContextSwitchTo(old);
	pfree(key.data);
	pool_slot_assign(p);
	dlist_push_tail(&pools, &p->node);
	return p;
}

static void
pool_forget_password(Pool *p)
{
	if (p->password)
	{
		explicit_bzero(p->password, strlen(p->password));
		pfree(p->password);
		p->password = NULL;
	}
}

static void
pool_free(Pool *p)
{
	if (p->slot >= 0 && pool_shared)
	{
		LWLockAcquire(pool_shared->lock, LW_EXCLUSIVE);
		memset(&pool_shared->pools[p->slot], 0, sizeof(PoolEntry));
		LWLockRelease(pool_shared->lock);
	}
	dlist_delete(&p->node);
	pool_forget_password(p);
	for (int i = 0; i < NTRACKED; i++)
		if (p->defaults[i])
			pfree(p->defaults[i]);
	explicit_bzero(p->client_key, sizeof(p->client_key));
	explicit_bzero(p->server_key, sizeof(p->server_key));
	pfree(p->key);
	pfree(p->database);
	pfree(p->user);
	if (p->options)
		pfree(p->options);
	pfree(p);
}

/* Publish pool statistics */
static void
pool_publish(void)
{
	dlist_iter	it;

	if (!pool_shared)
		return;
	LWLockAcquire(pool_shared->lock, LW_EXCLUSIVE);
	dlist_foreach(it, &pools)
	{
		Pool	   *p = dlist_container(Pool, node, it.cur);
		PoolEntry  *pe;

		if (p->slot < 0)
			continue;
		pe = &pool_shared->pools[p->slot];
		pe->active = p->nlinks - p->nidle - p->nconnecting;
		pe->idle = p->nidle;
		pe->waiting = p->nwaiting;
		pe->clients = p->nclients;
		pe->pool_size = pool_size_guc;
		pe->total_served += p->served;
		p->served = 0;
	}
	pool_shared->clients = nclients;
	pool_shared->servers = nlinks_total;
	pool_shared->pool_port = pool_port_guc;
	pool_shared->pool_size = pool_size_guc;
	LWLockRelease(pool_shared->lock);
}

/* ------------------------------------------------------------- links */

static void
q_push(Link *l, QEntry *e)
{
	if (l->qtail == l->qcap)
	{
		if (l->qhead > 0)
		{
			memmove(l->q, l->q + l->qhead, sizeof(QEntry) * (l->qtail - l->qhead));
			l->qtail -= l->qhead;
			l->qhead = 0;
		}
		if (l->qtail == l->qcap)
		{
			l->qcap = Max(l->qcap * 2, 16);
			l->q = l->q ? repalloc(l->q, sizeof(QEntry) * l->qcap)
				: MemoryContextAlloc(ProxyContext, sizeof(QEntry) * l->qcap);
		}
	}
	l->q[l->qtail++] = *e;
}

static inline QEntry *
q_head(Link *l)
{
	return l->qhead < l->qtail ? &l->q[l->qhead] : NULL;
}

static inline bool
q_empty(Link *l)
{
	return l->qhead == l->qtail;
}

static void
q_pop(Link *l)
{
	l->qhead++;
	if (l->qhead == l->qtail)
		l->qhead = l->qtail = 0;
}

static void
link_set_param(Link *l, int i, const char *value)
{
	if (l->params[i])
		pfree(l->params[i]);
	l->params[i] = MemoryContextStrdup(ProxyContext, value);
}

/*
 * Close a link's connection and stop counting it.  The struct stays in its
 * pool's list, marked dead, until the end of the loop.
 */
static void
link_kill(Link *l)
{
	Pool	   *p = l->pool;

	if (l->dead)
		return;
	l->dead = true;
	if (l->state == LS_IDLE)
		p->nidle--;
	if (l->state == LS_CONNECTING)
		p->nconnecting--;
	p->nlinks--;
	nlinks_total--;
	if (l->client)
	{
		l->client->link = NULL;
		l->client = NULL;
	}
	if (l->cancel)
		PQfreeCancel(l->cancel);
	l->cancel = NULL;
	if (l->conn)
		PQfinish(l->conn);		/* closes the socket */
	l->conn = NULL;
	l->sock = PGINVALID_SOCKET;
	buf_free(&l->in);
	buf_free(&l->out);
	if (p->nlinks == 0 && p->nclients == 0)
		p->empty_since = GetCurrentTimestamp();
	/* a waiting client may now get a new connection */
	if (p->nwaiting > 0 && !p->in_wake)
		pool_wake(p);
}

static void
link_destroy(Link *l)
{
	dlist_delete(&l->node);
	for (int i = 0; i < (int) NREPORT; i++)
		if (l->params[i])
			pfree(l->params[i]);
	if (l->q)
		pfree(l->q);
	pfree(l);
}

/* Close a link; a client using it is told why and disconnected */
static void
link_close(Link *l, const char *why)
{
	Client	   *c = l->client;

	if (l->dead)
		return;
	if (c && c->state != CS_CLOSING)
		client_fatal(c, "08006", "pg_pool: %s", why);
	link_kill(l);
}

/* Build the libpq options string: -c name=value, escaped */
static void
append_option(StringInfo s, const char *name, const char *value)
{
	if (s->len > 0)
		appendStringInfoChar(s, ' ');
	appendStringInfoString(s, "-c ");
	for (const char *p = name; *p; p++)
	{
		if (*p == ' ' || *p == '\\')
			appendStringInfoChar(s, '\\');
		appendStringInfoChar(s, *p);
	}
	appendStringInfoChar(s, '=');
	for (const char *p = value; *p; p++)
	{
		if (*p == ' ' || *p == '\\')
			appendStringInfoChar(s, '\\');
		appendStringInfoChar(s, *p);
	}
}

static const char *
server_host(void)
{
	static char host[MAXPGPATH];

	if (pool_server_host_guc && pool_server_host_guc[0])
		return pool_server_host_guc;
#ifndef WIN32
	if (Unix_socket_directories && Unix_socket_directories[0])
	{
		char	   *dirs = pstrdup(Unix_socket_directories);
		List	   *list;

		if (SplitDirectoriesString(dirs, ',', &list) && list != NIL)
		{
			strlcpy(host, (char *) linitial(list), sizeof(host));
			list_free_deep(list);
			pfree(dirs);
			return host;
		}
		pfree(dirs);
	}
#endif
	return "127.0.0.1";
}

static void
link_start(Pool *p)
{
	const char *keys[16];
	const char *vals[16];
	int			n = 0;
	char		port[16];
	char		ck[SCRAM_MAX_KEY_LEN * 2 + 4];
	char		sk[SCRAM_MAX_KEY_LEN * 2 + 4];
	Link	   *l;

	snprintf(port, sizeof(port), "%d", PostPortNumber);
	keys[n] = "host";
	vals[n++] = server_host();
	keys[n] = "port";
	vals[n++] = port;
	keys[n] = "dbname";
	vals[n++] = p->database;
	keys[n] = "user";
	vals[n++] = p->user;
	keys[n] = "sslmode";
	vals[n++] = "disable";
	keys[n] = "gssencmode";
	vals[n++] = "disable";
	if (p->options)
	{
		keys[n] = "options";
		vals[n++] = p->options;
	}
	if (p->have_keys)
	{
		int			r1 = pg_b64_encode(p->client_key, SCRAM_SHA_256_KEY_LEN, ck, sizeof(ck) - 1);
		int			r2 = pg_b64_encode(p->server_key, SCRAM_SHA_256_KEY_LEN, sk, sizeof(sk) - 1);

		if (r1 < 0 || r2 < 0)
			elog(ERROR, "pg_pool: could not encode SCRAM keys");
		ck[r1] = '\0';
		sk[r2] = '\0';
		keys[n] = "scram_client_key";
		vals[n++] = ck;
		keys[n] = "scram_server_key";
		vals[n++] = sk;
	}
	else if (p->password)
	{
		keys[n] = "password";
		vals[n++] = p->password;
	}
	keys[n] = NULL;
	vals[n] = NULL;

	l = MemoryContextAllocZero(ProxyContext, sizeof(Link));
	l->pool = p;
	l->state = LS_CONNECTING;
	l->sock = PGINVALID_SOCKET;
	l->mremain = -1;
	l->conn = PQconnectStartParams(keys, vals, false);
	explicit_bzero(ck, sizeof(ck));
	explicit_bzero(sk, sizeof(sk));
	dlist_push_tail(&p->links, &l->node);
	p->nlinks++;
	p->nconnecting++;
	nlinks_total++;
	if (l->conn == NULL || PQstatus(l->conn) == CONNECTION_BAD)
	{
		l->broken = true;
		return;
	}
	l->poll = PGRES_POLLING_WRITING;
	l->sock = PQsocket(l->conn);
}

/* Open links for waiting clients, up to the pool size */
static void
pool_wake(Pool *p)
{
	if (p->in_wake)
		return;
	p->in_wake = true;
	while (!dlist_is_empty(&p->waiters) && p->nidle > 0)
	{
		dlist_iter	it;
		Link	   *idle = NULL;
		Client	   *c;

		dlist_foreach(it, &p->links)
		{
			Link	   *l = dlist_container(Link, node, it.cur);

			if (l->state == LS_IDLE && !l->dead)
			{
				idle = l;
				break;
			}
		}
		if (idle == NULL)
			break;
		c = dlist_container(Client, wait_node, dlist_pop_head_node(&p->waiters));
		p->nwaiting--;
		c->waiting = false;
		link_attach(idle, c);
	}
	while (p->nwaiting > p->nconnecting && p->nlinks < pool_size_guc)
		link_start(p);
	p->in_wake = false;
}

/* A link has connected: read what the server reported */
static void
link_connected(Link *l)
{
	Pool	   *p = l->pool;

	l->sock = PQsocket(l->conn);
	for (int i = 0; i < (int) NREPORT; i++)
	{
		const char *v = PQparameterStatus(l->conn, report_names[i]);

		if (v)
		{
			link_set_param(l, i, v);
			if (i < NTRACKED && p->defaults[i] == NULL)
				p->defaults[i] = MemoryContextStrdup(ProxyContext, v);
		}
	}
	l->cancel = PQgetCancel(l->conn);
	l->txstatus = 'I';
	l->state = LS_IDLE;
	l->idle_since = GetCurrentTimestamp();
	p->nconnecting--;
	p->nidle++;
	p->last_error[0] = '\0';
	pool_wake(p);
}

/* A link could not connect: fail the waiting clients if nothing else can serve them */
static void
link_connect_failed(Link *l)
{
	Pool	   *p = l->pool;
	char		msg[512];
	char	   *nl;

	{
		const char *e = l->conn ? PQerrorMessage(l->conn) : "out of memory";
		const char *f = strstr(e, "FATAL:  ");

		/* keep the server's own words when there are some */
		snprintf(msg, sizeof(msg), "%s", f ? f + 8 : e);
	}
	while ((nl = strrchr(msg, '\n')) != NULL && nl[1] == '\0')
		*nl = '\0';
	snprintf(p->last_error, sizeof(p->last_error), "%s", msg);
	elog(LOG, "pg_pool: could not connect to database \"%s\" as role \"%s\": %s",
		 p->database, p->user, msg);
	link_kill(l);
	if (p->nlinks == 0)
	{
		while (!dlist_is_empty(&p->waiters))
		{
			Client	   *c = dlist_container(Client, wait_node, dlist_pop_head_node(&p->waiters));

			p->nwaiting--;
			c->waiting = false;
			client_fatal(c, "08006", "pg_pool: could not connect to the server: %s", msg);
		}
	}
	else
		pool_wake(p);
}

/* Return a link to its pool */
static void
link_release(Link *l)
{
	Pool	   *p = l->pool;
	Client	   *c = l->client;

	if (c)
	{
		c->link = NULL;
		l->client = NULL;
	}
	l->state = LS_IDLE;
	l->idle_since = GetCurrentTimestamp();
	p->nidle++;
	p->served++;
	pool_wake(p);
}

/* Queue a query whose answers the proxy drops */
static void
link_inject_query(Link *l, const char *sql, bool reset)
{
	StringInfoData s;
	QEntry		e = {0};

	initStringInfo(&s);
	msg_start(&s, 'Q');
	put_str(&s, sql);
	msg_finish(&s, 0);
	buf_append(&l->out, s.data, s.len);
	pfree(s.data);
	e.type = 'Q';
	e.action = QA_DROP;
	e.reset = reset;
	q_push(l, &e);
}

/* Give a link to a client, first making its settings the client's */
static void
link_attach(Link *l, Client *c)
{
	StringInfoData sql;

	Assert(l->state == LS_IDLE);
	l->pool->nidle--;
	l->state = LS_ACTIVE;
	l->client = c;
	c->link = l;

	/* a new client starts from the server's defaults, not the last client's */
	if (c->state == CS_LOGIN)
		for (int i = 0; i < NTRACKED; i++)
			if (c->want[i] == NULL && l->pool->defaults[i])
				c->want[i] = MemoryContextStrdup(c->cxt, l->pool->defaults[i]);

	initStringInfo(&sql);
	for (int i = 0; i < NTRACKED; i++)
	{
		if (c->want[i] == NULL)
			continue;
		if (l->params[i] && strcmp(l->params[i], c->want[i]) == 0)
			continue;
		appendStringInfo(&sql, "SET %s = %s;", report_names[i],
						 quote_literal_cstr(c->want[i]));
	}
	if (sql.len > 0)
		link_inject_query(l, sql.data, false);
	pfree(sql.data);

	if (c->state == CS_LOGIN && q_empty(l))
		finish_login(c);
	client_process(c);
}

/* -------------------------------------------------- server message reader */

static bool
is_extended(char type)
{
	return type == 'P' || type == 'B' || type == 'D' || type == 'E' || type == 'C';
}

static bool
terminates(QEntry *e, char mtype)
{
	switch (e->type)
	{
		case 'P':
			return mtype == '1';
		case 'B':
			return mtype == '2';
		case 'C':
			return mtype == '3';
		case 'D':
			return mtype == 'T' || mtype == 'n';
		case 'E':
			return mtype == 'C' || mtype == 'I' || mtype == 's';
		default:				/* Q, F, Sync */
			return mtype == 'Z';
	}
}

/* ParameterStatus from the server */
static void
link_param_status(Link *l, const char *body, int len, bool *forward)
{
	const char *name = body;
	const char *value;
	int			i;
	Client	   *c = l->client;
	QEntry	   *h = q_head(l);

	*forward = false;
	if (memchr(body, '\0', len) == NULL)
		return;
	value = name + strlen(name) + 1;
	if (value >= body + len || memchr(value, '\0', body + len - value) == NULL)
		return;
	i = report_index(name);
	if (i >= 0)
		link_set_param(l, i, value);
	if (c == NULL)
		return;
	if (i >= 0 && i < NTRACKED)
	{
		/* the client's own SET, the proxy's SET, or a server reload */
		if (c->want[i])
			pfree(c->want[i]);
		c->want[i] = MemoryContextStrdup(c->cxt, value);
		if (c->state == CS_READY && (c->known[i] == NULL || strcmp(c->known[i], value) != 0))
		{
			if (c->known[i])
				pfree(c->known[i]);
			c->known[i] = MemoryContextStrdup(c->cxt, value);
			*forward = true;
		}
		return;
	}
	*forward = c->state == CS_READY && (h == NULL || h->action == QA_FORWARD);
}

/* A complete server message ended: pop its request if it was the last answer */
static void
link_message_done(Link *l)
{
	Client	   *c = l->client;
	QEntry	   *h;

	if (l->mterminates && (h = q_head(l)) != NULL)
	{
		bool		was_reset = h->reset;

		q_pop(l);
		if (was_reset)
			l->resetting = false;
	}
	if (l->merror_ext)
	{
		/* the server skips everything up to the next Sync */
		QEntry	   *h2;

		while ((h2 = q_head(l)) != NULL && h2->type != 'S')
			q_pop(l);
	}
	l->mremain = -1;

	if (l->mtype != 'Z')
		return;
	if (c == NULL)
	{
		/* a reset finished on a link without a client */
		if (q_empty(l) && l->state == LS_ACTIVE && l->txstatus == 'I')
			link_release(l);
		return;
	}
	if (c->state == CS_LOGIN)
	{
		if (q_empty(l))
			finish_login(c);
		return;
	}
	if (c->mode == POOL_MODE_TRANSACTION && !c->pinned && q_empty(l) &&
		l->txstatus == 'I' && c->cremain == 0 && c->state == CS_READY)
		link_release(l);
}

/* Read and route what a server sent; false if the link must be closed */
static bool
link_read(Link *l)
{
	for (;;)
	{
		ssize_t		n;

		/* don't read ahead of a client that is not keeping up */
		if (l->client && buf_len(&l->client->out) > HIGH_WATER)
			return true;
		buf_reserve(&l->in, 65536);
		n = recv(l->sock, l->in.data + l->in.end, l->in.cap - l->in.end, 0);
		if (n == 0)
			return false;
		if (n < 0)
			return would_block();
		l->in.end += n;
		link_process(l);
		if (l->broken)
			return false;
		if (l->dead)
			return true;
		if (n < 65536)
			return true;
	}
}

static void
link_process(Link *l)
{
	for (;;)
	{
		Client	   *c = l->client;
		size_t		avail;
		const char *p;

		if (l->dead || l->broken)
			return;
		avail = buf_len(&l->in);
		p = l->in.data + l->in.start;

		if (l->mremain > 0)
		{
			size_t		take = Min(avail, (size_t) l->mremain);

			if (take == 0)
				return;
			if (l->mforward && c && c->state != CS_CLOSING)
				buf_append(&c->out, p, take);
			buf_consume(&l->in, take);
			l->mremain -= take;
			if (l->mremain == 0)
				link_message_done(l);
			continue;
		}
		if (avail < 5)
			return;
		{
			char		mtype = p[0];
			uint32		mlen = get_uint32(p + 1);
			QEntry	   *h = q_head(l);
			bool		forward;
			bool		full;

			if (mlen < 4 || mlen > MAX_MESSAGE)
			{
				elog(LOG, "pg_pool: invalid message from the server");
				l->broken = true;
				return;
			}
			full = (mtype == 'Z' || mtype == 'S' || mtype == 'C' || mtype == 'E');
			if (full && avail < (size_t) mlen + 1)
			{
				buf_reserve(&l->in, mlen + 1 - avail);
				return;
			}
			l->mtype = mtype;
			l->mterminates = false;
			l->merror_ext = false;
			forward = (c != NULL && c->state != CS_CLOSING);

			switch (mtype)
			{
				case 'N':		/* notice */
				case 'A':		/* notification */
					forward = forward && c->state == CS_READY;
					break;
				case 'S':
					link_param_status(l, p + 5, mlen - 4, &forward);
					break;
				case 'E':
					if (h && is_extended(h->type))
					{
						l->mterminates = true;
						l->merror_ext = true;
					}
					if (c && c->state == CS_LOGIN)
						c->close_after_flush = true;
					break;
				case 'Z':
					if (mlen >= 5)
						l->txstatus = p[5];
					l->mterminates = (h != NULL);
					forward = forward && h && h->action == QA_FORWARD;
					break;
				default:
					if (h)
					{
						l->mterminates = terminates(h, mtype);
						forward = forward && h->action == QA_FORWARD;
					}
					if (mtype == 'C' && c && h && h->action == QA_FORWARD)
					{
						const char *tag = p + 5;

						/* session state the next link would not have */
						if (strcmp(tag, "PREPARE") == 0 || strcmp(tag, "LISTEN") == 0)
							c->pinned = true;
					}
					break;
			}
			l->mforward = forward;
			if (forward)
				buf_append(&c->out, p, 5);
			buf_consume(&l->in, 5);
			l->mremain = mlen - 4;
			if (l->mremain == 0)
				link_message_done(l);
		}
	}
}

/* ------------------------------------------------- client message routing */

/* The queue entry for a message forwarded unchanged, or false if none */
static bool
entry_for(char type, QEntry *e)
{
	memset(e, 0, sizeof(QEntry));
	e->type = type;
	e->action = QA_FORWARD;
	switch (type)
	{
		case 'Q':
		case 'F':
		case 'S':
		case 'P':
		case 'B':
		case 'D':
		case 'E':
		case 'C':
			return true;
		default:				/* Flush, CopyData, CopyDone, CopyFail */
			return false;
	}
}

static void
client_wait(Client *c)
{
	Pool	   *p = c->pool;

	if (c->waiting)
		return;
	c->waiting = true;
	c->since = GetCurrentTimestamp();
	dlist_push_tail(&p->waiters, &c->wait_node);
	p->nwaiting++;
	pool_wake(p);
}

/* Route complete or streamed client messages to the client's link */
static void
client_process(Client *c)
{
	while (c->state == CS_READY)
	{
		size_t		avail = buf_len(&c->in);
		const char *p = c->in.data + c->in.start;
		Link	   *l = c->link;

		if (c->cremain > 0)
		{
			size_t		take;

			Assert(l);
			if (buf_len(&l->out) > HIGH_WATER)
				return;
			take = Min(avail, (size_t) c->cremain);
			if (take == 0)
				return;
			buf_append(&l->out, p, take);
			buf_consume(&c->in, take);
			c->cremain -= take;
			continue;
		}
		if (avail < 5)
			return;
		{
			char		type = p[0];
			uint32		len = get_uint32(p + 1);
			QEntry		e;

			if (len < 4 || len > MAX_MESSAGE)
			{
				client_fatal(c, "08P01", "invalid message length");
				return;
			}
			if (type == 'X')
			{
				client_close(c);
				return;
			}
			if (l == NULL)
			{
				client_wait(c);
				return;
			}
			if (l->resetting)
				return;
			if (buf_len(&l->out) > HIGH_WATER)
				return;
			/* a named prepared statement lives on this link only */
			if (type == 'P' && avail > 5 && p[5] != '\0')
				c->pinned = true;
			if (entry_for(type, &e))
				q_push(l, &e);
			buf_append(&l->out, p, 5);
			buf_consume(&c->in, 5);
			c->cremain = len - 4;
		}
	}
}

/* ---------------------------------------------------------------- login */

static void
finish_login(Client *c)
{
	Link	   *l = c->link;
	StringInfoData s;
	int			at;

	for (int i = 0; i < (int) NREPORT; i++)
	{
		const char *v = l->params[i];

		if (v == NULL)
			continue;
		send_param(c, report_names[i], v);
		if (i < NTRACKED)
		{
			if (c->want[i])
				pfree(c->want[i]);
			if (c->known[i])
				pfree(c->known[i]);
			c->want[i] = MemoryContextStrdup(c->cxt, v);
			c->known[i] = MemoryContextStrdup(c->cxt, v);
		}
	}
	initStringInfo(&s);
	msg_start(&s, 'K');
	put_int32(&s, c->cancel_pid);
	put_int32(&s, c->cancel_key);
	msg_finish(&s, 0);
	at = s.len;
	msg_start(&s, 'Z');
	appendStringInfoChar(&s, 'I');
	msg_finish(&s, at);
	client_send(c, &s);
	pfree(s.data);
	c->state = CS_READY;
	if (c->mode == POOL_MODE_TRANSACTION && l->txstatus == 'I')
		link_release(l);
}

/* Authentication succeeded: get a link to finish logging in */
static void
auth_ok(Client *c)
{
	send_auth(c, 0, NULL, 0);
	c->state = CS_LOGIN;
	client_wait(c);
}

/* ---------------------------------------------------------------- catalog */

/* Look up the stored password and the pg_hba.conf method for a client */
static bool
lookup_client(Client *c, UserAuth *method, char **usermap, char **shadow, bool *expired)
{
	volatile bool ok = true;
	MemoryContext old = CurrentMemoryContext;

	*shadow = NULL;
	*usermap = NULL;
	*expired = false;
	PG_TRY();
	{
		Port	   *port;
		HeapTuple	tup;

		StartTransactionCommand();
		port = palloc0(sizeof(Port));
		port->sock = c->sock;
		port->raddr = c->raddr;
		port->database_name = c->database;
		port->user_name = c->user;
#ifdef USE_OPENSSL
		port->ssl_in_use = (c->ssl != NULL);
#endif
		hba_getauthmethod(port);
		*method = port->hba->auth_method;
		if (port->hba->usermap)
			*usermap = MemoryContextStrdup(c->cxt, port->hba->usermap);

		tup = SearchSysCache1(AUTHNAME, PointerGetDatum(c->user));
		if (HeapTupleIsValid(tup))
		{
			bool		isnull;
			Datum		d;

			d = SysCacheGetAttr(AUTHNAME, tup, Anum_pg_authid_rolpassword, &isnull);
			if (!isnull)
				*shadow = MemoryContextStrdup(c->cxt, TextDatumGetCString(d));
			d = SysCacheGetAttr(AUTHNAME, tup, Anum_pg_authid_rolvaliduntil, &isnull);
			if (!isnull && DatumGetTimestampTz(d) < GetCurrentTimestamp())
				*expired = true;
			ReleaseSysCache(tup);
		}
		CommitTransactionCommand();
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(old);
		EmitErrorReport();
		FlushErrorState();
		AbortCurrentTransaction();
		ok = false;
	}
	PG_END_TRY();
	MemoryContextSwitchTo(old);
	/* ending the transaction clears the resource owner */
	CurrentResourceOwner = ProxyOwner;
	return ok;
}

/* ------------------------------------------------------------------- SCRAM */

static bool
hmac256(const uint8 *key, int keylen, const char *a, const char *b, const char *cc, uint8 *out)
{
	pg_hmac_ctx *ctx = pg_hmac_create(PG_SHA256);
	bool		ok;

	ok = ctx != NULL && pg_hmac_init(ctx, key, keylen) >= 0 &&
		pg_hmac_update(ctx, (const uint8 *) a, strlen(a)) >= 0 &&
		pg_hmac_update(ctx, (const uint8 *) ",", 1) >= 0 &&
		pg_hmac_update(ctx, (const uint8 *) b, strlen(b)) >= 0 &&
		pg_hmac_update(ctx, (const uint8 *) ",", 1) >= 0 &&
		pg_hmac_update(ctx, (const uint8 *) cc, strlen(cc)) >= 0 &&
		pg_hmac_final(ctx, out, SCRAM_SHA_256_KEY_LEN) >= 0;
	if (ctx)
		pg_hmac_free(ctx);
	return ok;
}

static char *
b64(const uint8 *data, int len, MemoryContext cxt)
{
	int			cap = pg_b64_enc_len(len) + 1;
	char	   *out = MemoryContextAlloc(cxt, cap);
	int			n = pg_b64_encode(data, len, out, cap);

	if (n < 0)
		elog(ERROR, "pg_pool: base64 encoding failed");
	out[n] = '\0';
	return out;
}

static void
start_scram(Client *c)
{
	StringInfoData s;

	c->state = CS_SASL_INIT;
	initStringInfo(&s);
#ifdef USE_OPENSSL
	if (c->ssl && cert_hash_len > 0)
		put_str(&s, "SCRAM-SHA-256-PLUS");
#endif
	put_str(&s, "SCRAM-SHA-256");
	appendStringInfoChar(&s, '\0');
	send_auth(c, 10, s.data, s.len);
	pfree(s.data);
}

static void
auth_failed(Client *c, const char *detail)
{
	elog(LOG, "pg_pool: password authentication failed for user \"%s\" from %s%s%s",
		 c->user, c->peer, detail ? ": " : "", detail ? detail : "");
	client_fatal(c, "28P01", "password authentication failed for user \"%s\"", c->user);
}

/* Read "x=value" at *p, return value up to ',' (NUL-terminated copy) */
static char *
scram_attr(char **p, char attr)
{
	char	   *start = *p;
	char	   *comma;

	if (start[0] != attr || start[1] != '=')
		return NULL;
	start += 2;
	comma = strchr(start, ',');
	if (comma)
	{
		*comma = '\0';
		*p = comma + 1;
	}
	else
		*p = start + strlen(start);
	return start;
}

static void
scram_client_first(Client *c, const char *mech, const char *data, int len)
{
	char	   *msg = MemoryContextAlloc(c->cxt, len + 1);
	char	   *p = msg;
	char	   *cnonce;
	uint8		raw[18];
	char	   *snonce;
	StringInfoData s;

	memcpy(msg, data, len);
	msg[len] = '\0';
	c->plus = strcmp(mech, "SCRAM-SHA-256-PLUS") == 0;
	if (!c->plus && strcmp(mech, "SCRAM-SHA-256") != 0)
	{
		client_fatal(c, "28000", "client selected an invalid SASL authentication mechanism");
		return;
	}
	/* gs2 header */
	c->cbind_flag = *p;
	if (*p == 'p')
	{
		if (!c->plus || strncmp(p, "p=tls-server-end-point,", 23) != 0)
		{
			client_fatal(c, "08P01", "unsupported SCRAM channel-binding type");
			return;
		}
		p += 23;
	}
	else if (*p == 'y' || *p == 'n')
	{
		if (c->plus)
		{
			client_fatal(c, "08P01", "channel binding is required, but client does not support it");
			return;
		}
#ifdef USE_OPENSSL
		if (*p == 'y' && c->ssl && cert_hash_len > 0)
		{
			client_fatal(c, "28000", "SCRAM channel binding negotiation error");
			return;
		}
#endif
		if (p[1] != ',')
			goto malformed;
		p += 2;
	}
	else
		goto malformed;
	if (*p == 'a')
	{
		client_fatal(c, "0A000", "client uses authorization identity, but it is not supported");
		return;
	}
	if (*p != ',')
		goto malformed;
	p++;
	c->client_first_bare = MemoryContextStrdup(c->cxt, p);
	/* n=user (ignored, as the server does), r=nonce */
	if (*p == 'm')
	{
		client_fatal(c, "0A000", "client requires an unsupported SCRAM extension");
		return;
	}
	if (scram_attr(&p, 'n') == NULL || (cnonce = scram_attr(&p, 'r')) == NULL || cnonce[0] == '\0')
		goto malformed;

	if (!pg_strong_random(raw, sizeof(raw)))
	{
		client_fatal(c, "XX000", "could not generate random nonce");
		return;
	}
	snonce = b64(raw, sizeof(raw), c->cxt);
	c->nonce = MemoryContextStrdup(c->cxt, psprintf("%s%s", cnonce, snonce));
	if (c->mock)
	{
		uint8		salt[SCRAM_DEFAULT_SALT_LEN];

		if (!pg_strong_random(salt, sizeof(salt)))
		{
			client_fatal(c, "XX000", "could not generate random salt");
			return;
		}
		c->salt = b64(salt, sizeof(salt), c->cxt);
		c->iterations = SCRAM_SHA_256_DEFAULT_ITERATIONS;
	}
	initStringInfo(&s);
	appendStringInfo(&s, "r=%s,s=%s,i=%d", c->nonce, c->salt, c->iterations);
	c->server_first = MemoryContextStrdup(c->cxt, s.data);
	send_auth(c, 11, s.data, s.len);
	pfree(s.data);
	c->state = CS_SASL_FINAL;
	return;

malformed:
	client_fatal(c, "08P01", "malformed SCRAM message");
}

static void
scram_client_final(Client *c, const char *data, int len)
{
	char	   *msg = MemoryContextAlloc(c->cxt, len + 1);
	char	   *p;
	char	   *cbind;
	char	   *nonce;
	char	   *proof_b64;
	char	   *without_proof;
	char	   *pp;
	uint8		proof[SCRAM_MAX_KEY_LEN + 8];
	uint8		cb[512];
	int			cblen;
	uint8		sig[SCRAM_MAX_KEY_LEN];
	uint8		client_key[SCRAM_MAX_KEY_LEN];
	uint8		check[SCRAM_MAX_KEY_LEN];
	uint8		server_sig[SCRAM_MAX_KEY_LEN];
	const char *errstr;
	StringInfoData s;
	char		gs2[64];
	int			gs2len;

	memcpy(msg, data, len);
	msg[len] = '\0';
	pp = strstr(msg, ",p=");
	if (pp == NULL)
		goto malformed;
	without_proof = pnstrdup(msg, pp - msg);
	p = msg;
	if ((cbind = scram_attr(&p, 'c')) == NULL || (nonce = scram_attr(&p, 'r')) == NULL)
		goto malformed;
	proof_b64 = pp + 3;

	/* channel binding: the gs2 header, plus the certificate hash for -PLUS */
	if (c->cbind_flag == 'p')
		gs2len = snprintf(gs2, sizeof(gs2), "p=tls-server-end-point,,");
	else
		gs2len = snprintf(gs2, sizeof(gs2), "%c,,", c->cbind_flag);
	cblen = pg_b64_dec_len(strlen(cbind));
	if (cblen > (int) sizeof(cb))
		goto malformed;
	cblen = pg_b64_decode(cbind, strlen(cbind), cb, sizeof(cb));
	if (cblen < gs2len || memcmp(cb, gs2, gs2len) != 0)
		goto bad_binding;
#ifdef USE_OPENSSL
	if (c->cbind_flag == 'p')
	{
		if (cblen != gs2len + (int) cert_hash_len ||
			memcmp(cb + gs2len, cert_hash, cert_hash_len) != 0)
			goto bad_binding;
	}
	else
#endif
	if (cblen != gs2len)
		goto bad_binding;

	if (strcmp(nonce, c->nonce) != 0)
		goto malformed;
	if (pg_b64_dec_len(strlen(proof_b64)) > (int) sizeof(proof) ||
		pg_b64_decode(proof_b64, strlen(proof_b64), proof, sizeof(proof)) != SCRAM_SHA_256_KEY_LEN)
		goto malformed;

	if (c->mock)
	{
		auth_failed(c, c->shadow ? "the role's password is not a SCRAM secret" :
					"the role does not exist or has no password");
		return;
	}
	if (!hmac256(c->stored_key, SCRAM_SHA_256_KEY_LEN, c->client_first_bare,
				 c->server_first, without_proof, sig))
		elog(ERROR, "pg_pool: HMAC failed");
	for (int i = 0; i < SCRAM_SHA_256_KEY_LEN; i++)
		client_key[i] = proof[i] ^ sig[i];
	if (scram_H(client_key, PG_SHA256, SCRAM_SHA_256_KEY_LEN, check, &errstr) < 0)
		elog(ERROR, "pg_pool: %s", errstr);
	if (memcmp(check, c->stored_key, SCRAM_SHA_256_KEY_LEN) != 0)
	{
		auth_failed(c, NULL);
		return;
	}
	if (!hmac256(c->server_key, SCRAM_SHA_256_KEY_LEN, c->client_first_bare,
				 c->server_first, without_proof, server_sig))
		elog(ERROR, "pg_pool: HMAC failed");

	/* lend the keys to the pool, so it can open server connections */
	memcpy(c->pool->client_key, client_key, SCRAM_SHA_256_KEY_LEN);
	memcpy(c->pool->server_key, c->server_key, SCRAM_SHA_256_KEY_LEN);
	c->pool->have_keys = true;
	pool_forget_password(c->pool);
	explicit_bzero(client_key, sizeof(client_key));

	initStringInfo(&s);
	appendStringInfo(&s, "v=%s", b64(server_sig, SCRAM_SHA_256_KEY_LEN, c->cxt));
	send_auth(c, 12, s.data, s.len);
	pfree(s.data);
	auth_ok(c);
	return;

bad_binding:
	client_fatal(c, "28000", "SCRAM channel binding check failed");
	return;
malformed:
	client_fatal(c, "08P01", "malformed SCRAM message");
}

/* -------------------------------------------------------- startup packet */

static void
send_negotiate(Client *c, List *unsupported)
{
	StringInfoData s;
	ListCell   *lc;

	initStringInfo(&s);
	msg_start(&s, 'v');
	put_int32(&s, PG_PROTOCOL(3, 0));
	put_int32(&s, list_length(unsupported));
	foreach(lc, unsupported)
		put_str(&s, (char *) lfirst(lc));
	msg_finish(&s, 0);
	client_send(c, &s);
	pfree(s.data);
}

static void
handle_cancel(Client *from, const char *pkt, int len)
{
	int32		pid;
	int32		key;
	dlist_iter	it;

	if (len < 12)
		return;
	pid = (int32) get_uint32(pkt + 4);
	key = (int32) get_uint32(pkt + 8);
	dlist_foreach(it, &clients)
	{
		Client	   *c = dlist_container(Client, node, it.cur);
		char		err[256];

		if (c == from || c->cancel_pid != pid || c->cancel_key != key)
			continue;
		if (c->link && c->link->cancel && c->link->state == LS_ACTIVE)
		{
			if (!PQcancel(c->link->cancel, err, sizeof(err)))
				elog(LOG, "pg_pool: could not send a cancel request: %s", err);
		}
		break;
	}
}

static void
handle_startup(Client *c, const char *pkt, int len)
{
	uint32		proto = get_uint32(pkt);
	const char *p = pkt + 4;
	const char *end = pkt + len;
	List	   *unsupported = NIL;
	StringInfoData extra;
	UserAuth	method;
	char	   *usermap;
	char	   *shadow;
	bool		expired;
	MemoryContext old;

	if (PG_PROTOCOL_MAJOR(proto) != 3)
	{
		client_fatal(c, "0A000", "unsupported frontend protocol %u.%u: server supports 3.0 to 3.0",
					 PG_PROTOCOL_MAJOR(proto), PG_PROTOCOL_MINOR(proto));
		return;
	}
	old = MemoryContextSwitchTo(c->cxt);
	initStringInfo(&extra);
	while (p < end && *p)
	{
		const char *name = p;
		const char *value;
		int			i;

		if (memchr(p, '\0', end - p) == NULL)
			goto bad;
		value = p + strlen(p) + 1;
		if (value >= end || memchr(value, '\0', end - value) == NULL)
			goto bad;
		p = value + strlen(value) + 1;

		if (strcmp(name, "user") == 0)
			c->user = pstrdup(value);
		else if (strcmp(name, "database") == 0)
			c->database = pstrdup(value);
		else if (strcmp(name, "replication") == 0)
		{
			bool		on;

			if (!parse_bool(value, &on) || on || strcmp(value, "database") == 0)
			{
				MemoryContextSwitchTo(old);
				client_fatal(c, "0A000", "pg_pool does not accept replication connections");
				return;
			}
		}
		else if (strncmp(name, "_pq_.", 5) == 0)
			unsupported = lappend(unsupported, pstrdup(name));
		else if (strcmp(name, "options") == 0)
		{
			if (value[0])
			{
				if (extra.len > 0)
					appendStringInfoChar(&extra, ' ');
				appendStringInfoString(&extra, value);
			}
		}
		else if ((i = report_index(name)) >= 0 && i < NTRACKED)
			c->want[i] = pstrdup(value);
		else
			append_option(&extra, name, value);
	}
	MemoryContextSwitchTo(old);
	if (c->user == NULL || c->user[0] == '\0')
	{
		client_fatal(c, "28000", "no PostgreSQL user name specified in startup packet");
		return;
	}
	if (c->database == NULL || c->database[0] == '\0')
		c->database = MemoryContextStrdup(c->cxt, c->user);
	/* as with a direct connection, no application_name means an empty one */
	if (c->want[0] == NULL)
		c->want[0] = MemoryContextStrdup(c->cxt, "");
	if (PG_PROTOCOL_MINOR(proto) > 0 || unsupported != NIL)
		send_negotiate(c, unsupported);
	if (nclients > pool_max_clients_guc)
	{
		client_fatal(c, "53300", "sorry, too many clients already");
		return;
	}
	c->startup_extra = extra.len > 0 ? extra.data : NULL;
	c->mode = pool_mode_guc;
	c->pool = pool_get(c->database, c->user, c->startup_extra);
	c->pool->nclients++;

	if (!lookup_client(c, &method, &usermap, &shadow, &expired))
	{
		client_fatal(c, "XX000", "pg_pool: could not check the client's authentication");
		return;
	}
	c->shadow = shadow;
	switch (method)
	{
		case uaTrust:
			auth_ok(c);
			return;
		case uaReject:
		case uaImplicitReject:
			elog(LOG, "pg_pool: pg_hba.conf does not allow %s for user \"%s\", database \"%s\"",
				 c->peer, c->user, c->database);
			client_fatal(c, "28000", "%s for host \"%s\", user \"%s\", database \"%s\"%s",
						 method == uaReject ? "pg_hba.conf rejects connection" : "no pg_hba.conf entry",
						 c->peer, c->user, c->database,
#ifdef USE_OPENSSL
						 c->ssl ? ", SSL encryption" : ", no encryption"
#else
						 ", no encryption"
#endif
				);
			return;
		case uaPeer:
#ifndef WIN32
			if (c->is_unix)
			{
				uid_t		uid;
				gid_t		gid;
				struct passwd pwbuf;
				struct passwd *pw = NULL;
				char		buf[1024];

				if (getpeereid(c->sock, &uid, &gid) != 0 ||
					getpwuid_r(uid, &pwbuf, buf, sizeof(buf), &pw) != 0 || pw == NULL ||
					check_usermap(usermap, c->user, pw->pw_name, false) != STATUS_OK)
				{
					elog(LOG, "pg_pool: peer authentication failed for user \"%s\"", c->user);
					client_fatal(c, "28000", "Peer authentication failed for user \"%s\"", c->user);
					return;
				}
				auth_ok(c);
				return;
			}
#endif
			client_fatal(c, "28000", "Peer authentication failed for user \"%s\"", c->user);
			return;
		case uaPassword:
			c->state = CS_PASSWORD;
			send_auth(c, 3, NULL, 0);
			return;
		case uaMD5:
		case uaSCRAM:
			if (shadow && get_password_type(shadow) == PASSWORD_TYPE_MD5)
			{
				elog(LOG, "pg_pool: user \"%s\" has an MD5 password, which pg_pool cannot pass on to the server",
					 c->user);
				client_fatal(c, "28000",
							 "pg_pool needs a SCRAM-SHA-256 password for user \"%s\"; set password_encryption = 'scram-sha-256' and set the password again",
							 c->user);
				return;
			}
			c->mock = true;
			if (shadow && !expired && get_password_type(shadow) == PASSWORD_TYPE_SCRAM_SHA_256)
			{
				pg_cryptohash_type ht;
				int			keylen;

				char	   *salt = NULL;

				if (parse_scram_secret(shadow, &c->iterations, &ht, &keylen, &salt,
									   c->stored_key, c->server_key) &&
					ht == PG_SHA256 && keylen == SCRAM_SHA_256_KEY_LEN)
				{
					c->salt = MemoryContextStrdup(c->cxt, salt);
					c->mock = false;
				}
			}
			start_scram(c);
			return;
		default:
			elog(LOG, "pg_pool: pg_hba.conf method \"%s\" is not supported by pg_pool (user \"%s\")",
				 hba_authname(method), c->user);
			client_fatal(c, "28000", "pg_pool does not support the \"%s\" authentication method; use scram-sha-256, password, peer or trust in pg_hba.conf",
						 hba_authname(method));
			return;
	}

bad:
	MemoryContextSwitchTo(old);
	client_fatal(c, "08P01", "invalid startup packet layout");
}

/* --------------------------------------------------------------- TLS */

#ifdef USE_OPENSSL
static int
alpn_cb(SSL *ssl, const unsigned char **out, unsigned char *outlen,
		const unsigned char *in, unsigned int inlen, void *arg)
{
	static const unsigned char proto[] = "\x0apostgresql";
	Client	   *c = SSL_get_app_data(ssl);

	if (SSL_select_next_proto((unsigned char **) out, outlen, proto, sizeof(proto) - 1,
							  in, inlen) == OPENSSL_NPN_NEGOTIATED)
	{
		if (c)
			c->alpn = true;
		return SSL_TLSEXT_ERR_OK;
	}
	return SSL_TLSEXT_ERR_ALERT_FATAL;
}

static int
no_passphrase(char *buf, int size, int rwflag, void *u)
{
	return 0;
}

static int
tls_version(const char *v)
{
	if (v == NULL || v[0] == '\0')
		return 0;
	if (pg_strcasecmp(v, "TLSv1") == 0)
		return TLS1_VERSION;
	if (pg_strcasecmp(v, "TLSv1.1") == 0)
		return TLS1_1_VERSION;
	if (pg_strcasecmp(v, "TLSv1.2") == 0)
		return TLS1_2_VERSION;
	if (pg_strcasecmp(v, "TLSv1.3") == 0)
		return TLS1_3_VERSION;
	return 0;
}

/* (Re)load TLS from the server's ssl_* settings */
static void
tls_load(void)
{
	SSL_CTX    *ctx;
	const char *ssl_on = GetConfigOption("ssl", false, false);
	const char *cert = GetConfigOption("ssl_cert_file", false, false);
	const char *key = GetConfigOption("ssl_key_file", false, false);
	const char *ciphers = GetConfigOption("ssl_ciphers", true, false);
	const char *groups = GetConfigOption("ssl_groups", true, false);
	const char *minv = GetConfigOption("ssl_min_protocol_version", true, false);
	const char *maxv = GetConfigOption("ssl_max_protocol_version", true, false);
	X509	   *x;
	int			nid;

	if (ssl_ctx)
	{
		SSL_CTX_free(ssl_ctx);
		ssl_ctx = NULL;
	}
	cert_hash_len = 0;
	if (!pool_tls_guc || ssl_on == NULL || strcmp(ssl_on, "on") != 0)
		return;
	ctx = SSL_CTX_new(TLS_server_method());
	if (ctx == NULL)
		goto fail;
	SSL_CTX_set_default_passwd_cb(ctx, no_passphrase);
	SSL_CTX_set_options(ctx, SSL_OP_NO_COMPRESSION | SSL_OP_NO_TICKET |
						SSL_OP_NO_RENEGOTIATION | SSL_OP_CIPHER_SERVER_PREFERENCE);
	SSL_CTX_set_session_cache_mode(ctx, SSL_SESS_CACHE_OFF);
	SSL_CTX_set_mode(ctx, SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
	SSL_CTX_set_min_proto_version(ctx, Max(tls_version(minv), TLS1_2_VERSION));
	if (tls_version(maxv))
		SSL_CTX_set_max_proto_version(ctx, tls_version(maxv));
	if (SSL_CTX_use_certificate_chain_file(ctx, cert) != 1 ||
		SSL_CTX_use_PrivateKey_file(ctx, key, SSL_FILETYPE_PEM) != 1 ||
		SSL_CTX_check_private_key(ctx) != 1)
		goto fail_ctx;
	if (ciphers && ciphers[0] && SSL_CTX_set_cipher_list(ctx, ciphers) != 1)
		goto fail_ctx;
	if (groups && groups[0] && SSL_CTX_set1_groups_list(ctx, groups) != 1)
		goto fail_ctx;
	SSL_CTX_set_alpn_select_cb(ctx, alpn_cb, NULL);

	/* tls-server-end-point: hash of our certificate */
	x = SSL_CTX_get0_certificate(ctx);
	if (x && X509_get_signature_info(x, &nid, NULL, NULL, NULL))
	{
		const EVP_MD *md;

		if (nid == NID_md5 || nid == NID_sha1)
			nid = NID_sha256;
		md = EVP_get_digestbynid(nid);
		if (md == NULL || !X509_digest(x, md, cert_hash, &cert_hash_len))
			cert_hash_len = 0;
	}
	ssl_ctx = ctx;
	return;

fail_ctx:
	SSL_CTX_free(ctx);
fail:
	{
		const char *reason = ERR_reason_error_string(ERR_get_error());

		elog(WARNING, "pg_pool: TLS is not available to clients: could not load the server's TLS settings (certificate \"%s\"): %s",
			 cert, reason ? reason : "unknown error");
	}
}

static void
tls_start(Client *c)
{
	c->ssl = SSL_new(ssl_ctx);
	if (c->ssl == NULL || !SSL_set_fd(c->ssl, (int) c->sock))
	{
		client_close(c);
		return;
	}
	SSL_set_app_data(c->ssl, c);
	c->state = CS_TLS;
}

static void
tls_continue(Client *c)
{
	int			r;

	ERR_clear_error();
	r = SSL_accept(c->ssl);
	if (r == 1)
	{
		if (c->direct_tls && !c->alpn)
		{
			client_close(c);
			return;
		}
		c->state = CS_STARTUP;
		return;
	}
	switch (SSL_get_error(c->ssl, r))
	{
		case SSL_ERROR_WANT_READ:
			c->ssl_want_write = false;
			return;
		case SSL_ERROR_WANT_WRITE:
			c->ssl_want_write = true;
			return;
		default:
			elog(DEBUG1, "pg_pool: TLS handshake with %s failed", c->peer);
			client_close(c);
	}
}
#endif

/* ------------------------------------------------------ client input */

static void
client_input(Client *c)
{
	for (;;)
	{
		size_t		avail = buf_len(&c->in);
		const char *p = c->in.data + c->in.start;

		switch (c->state)
		{
			case CS_STARTUP:
				{
					uint32		len;
					uint32		code;

					if (avail < 8)
						return;
					len = get_uint32(p);
					if (len < 8 || len > MAX_STARTUP)
					{
						client_close(c);
						return;
					}
					if (avail < len)
						return;
					code = get_uint32(p + 4);
					if (code == NEGOTIATE_SSL_CODE)
					{
						buf_consume(&c->in, len);
						if (buf_len(&c->in) > 0)
						{
							client_fatal(c, "08P01", "received unencrypted data after SSL request");
							return;
						}
#ifdef USE_OPENSSL
						if (ssl_ctx && c->ssl == NULL && !c->is_unix)
						{
							buf_append(&c->out, "S", 1);
							if (!client_flush(c) || buf_len(&c->out) > 0)
							{
								client_close(c);
								return;
							}
							tls_start(c);
							if (c->state == CS_TLS)
								tls_continue(c);
							return;
						}
#endif
						buf_append(&c->out, "N", 1);
						continue;
					}
					if (code == NEGOTIATE_GSS_CODE)
					{
						buf_consume(&c->in, len);
						buf_append(&c->out, "N", 1);
						continue;
					}
					if (code == CANCEL_REQUEST_CODE)
					{
						handle_cancel(c, p + 4, len - 4);
						client_close(c);
						return;
					}
					{
						char	   *pkt = palloc(len - 4 + 1);

						memcpy(pkt, p + 4, len - 4);
						pkt[len - 4] = '\0';
						buf_consume(&c->in, len);
						handle_startup(c, pkt, len - 4);
						pfree(pkt);
					}
					if (c->state == CS_STARTUP)
						return;
					continue;
				}
			case CS_SASL_INIT:
			case CS_SASL_FINAL:
			case CS_PASSWORD:
				{
					uint32		len;
					const char *body;
					char	   *copy;

					if (avail < 5)
						return;
					len = get_uint32(p + 1);
					if (p[0] != 'p' || len < 4 || len > MAX_STARTUP)
					{
						client_fatal(c, "08P01", "expected an authentication response, got message type %d", p[0]);
						return;
					}
					if (avail < len + 1)
						return;
					/* take the message out first: logging in may run queries */
					copy = palloc(len);
					memcpy(copy, p + 5, len - 4);
					copy[len - 4] = '\0';
					explicit_bzero(c->in.data + c->in.start, len + 1);
					buf_consume(&c->in, len + 1);
					body = copy;
					if (c->state == CS_SASL_INIT)
					{
						const char *mech = body;
						int32		dlen;
						const char *nul = memchr(body, '\0', len - 4);

						if (nul == NULL || (nul + 5) > body + len - 4)
						{
							client_fatal(c, "08P01", "malformed SASL message");
							return;
						}
						dlen = (int32) get_uint32(nul + 1);
						if (dlen < 0 || nul + 5 + dlen > body + len - 4)
						{
							client_fatal(c, "08P01", "malformed SASL message");
							return;
						}
						scram_client_first(c, mech, nul + 5, dlen);
					}
					else if (c->state == CS_SASL_FINAL)
						scram_client_final(c, body, len - 4);
					else
					{
						const char *errdetail = NULL;
						char	   *pw = pnstrdup(body, len - 4);

						if (strlen(pw) != len - 5 || c->shadow == NULL ||
							plain_crypt_verify(c->user, c->shadow, pw, &errdetail) != STATUS_OK)
						{
							explicit_bzero(pw, strlen(pw));
							auth_failed(c, errdetail);
						}
						else
						{
							Pool	   *pool = c->pool;

							pool_forget_password(pool);
							pool->password = MemoryContextStrdup(ProxyContext, pw);
							pool->have_keys = false;
							explicit_bzero(pw, strlen(pw));
							auth_ok(c);
						}
						pfree(pw);
					}
					explicit_bzero(copy, len - 4);
					pfree(copy);
					if (c->state == CS_CLOSING)
						return;
					continue;
				}
			case CS_READY:
				client_process(c);
				return;
			default:
				return;
		}
	}
}

static void
client_read_ready(Client *c)
{
	for (;;)
	{
		ssize_t		n;

		if (c->state == CS_CLOSING)
			return;
#ifdef USE_OPENSSL
		if (c->state == CS_TLS)
		{
			tls_continue(c);
			if (c->state == CS_TLS || c->state == CS_CLOSING)
				return;
			continue;
		}
#endif
		/* in a session, stop reading while the server is behind */
		if (c->link && buf_len(&c->link->out) > HIGH_WATER)
			return;
		if (buf_len(&c->in) > HIGH_WATER)
			return;
#ifdef USE_OPENSSL
		/* a TLS ClientHello instead of a startup packet: direct TLS */
		if (c->state == CS_STARTUP && c->ssl == NULL && ssl_ctx && !c->is_unix &&
			buf_len(&c->in) == 0)
		{
			unsigned char first;

			n = recv(c->sock, (char *) &first, 1, MSG_PEEK);
			if (n == 0)
			{
				client_close(c);
				return;
			}
			if (n < 0)
			{
				if (!would_block())
					client_close(c);
				return;
			}
			if (first == 0x16)
			{
				tls_start(c);
				if (c->state == CS_TLS)
				{
					c->direct_tls = true;
					tls_continue(c);
				}
				return;
			}
		}
#endif
		buf_reserve(&c->in, 65536);
		n = client_read(c, c->in.data + c->in.end, c->in.cap - c->in.end);
		if (n == 0 || n == -2)
		{
			client_close(c);
			return;
		}
		if (n == -1)
			return;
		c->in.end += n;
		client_input(c);
		if (!dlist_node_is_detached(&c->node) && c->state == CS_CLOSING)
			return;
#ifdef USE_OPENSSL
		if (c->ssl && SSL_pending(c->ssl) > 0)
			continue;
#endif
		if (n < 65536)
			return;
	}
}

/* --------------------------------------------------------- client life */

/*
 * Disconnect a client.  Its link goes back to the pool when it is between
 * transactions (after DISCARD ALL in session mode) and is closed otherwise.
 * The struct is freed at the end of the loop.
 */
static void
client_close(Client *c)
{
	Link	   *l = c->link;
	Pool	   *p = c->pool;

	if (c->dead)
		return;
	if (c->waiting && p)
	{
		dlist_delete(&c->wait_node);
		p->nwaiting--;
		c->waiting = false;
	}
	if (l)
	{
		bool		reusable = (c->state == CS_READY || c->state == CS_LOGIN) &&
			l->txstatus == 'I' && q_empty(l) && c->cremain == 0 &&
			l->mremain <= 0 && !l->dead && !l->broken;

		l->client = NULL;
		c->link = NULL;
		if (!reusable)
			link_kill(l);
		else if (c->mode == POOL_MODE_SESSION || c->pinned)
		{
			link_inject_query(l, "DISCARD ALL", true);
			l->resetting = true;
		}
		else
			link_release(l);
	}
	c->dead = true;
	c->state = CS_CLOSING;
	if (p)
	{
		p->nclients--;
		if (p->nlinks == 0 && p->nclients == 0)
			p->empty_since = GetCurrentTimestamp();
	}
#ifdef USE_OPENSSL
	if (c->ssl)
	{
		(void) SSL_shutdown(c->ssl);
		SSL_free(c->ssl);
		c->ssl = NULL;
	}
#endif
	sock_close(c->sock);
	c->sock = PGINVALID_SOCKET;
	buf_free(&c->in);
	buf_free(&c->out);
	if (c->shadow)
		explicit_bzero(c->shadow, strlen(c->shadow));
	explicit_bzero(c->stored_key, sizeof(c->stored_key));
	explicit_bzero(c->server_key, sizeof(c->server_key));
	nclients--;
}

static void
client_destroy(Client *c)
{
	dlist_delete(&c->node);
	MemoryContextDelete(c->cxt);
	pfree(c);
}

static void
accept_client(pgsocket ls)
{
	SockAddr	addr;
	pgsocket	s;
	Client	   *c;
	char		host[NI_MAXHOST];

	addr.salen = sizeof(addr.addr);
	s = accept(ls, (struct sockaddr *) &addr.addr, &addr.salen);
	if (s == PGINVALID_SOCKET)
		return;
	if (!pg_set_noblock(s))
	{
		closesocket(s);
		return;
	}
	if (addr.addr.ss_family != AF_UNIX)
	{
		int			on = 1;

		(void) setsockopt(s, IPPROTO_TCP, TCP_NODELAY, (char *) &on, sizeof(on));
		(void) setsockopt(s, SOL_SOCKET, SO_KEEPALIVE, (char *) &on, sizeof(on));
	}
	c = MemoryContextAllocZero(ProxyContext, sizeof(Client));
	c->cxt = AllocSetContextCreate(ProxyContext, "pg_pool client", ALLOCSET_SMALL_SIZES);
	c->sock = s;
	c->raddr = addr;
	c->is_unix = addr.addr.ss_family == AF_UNIX;
	c->state = CS_STARTUP;
	c->since = GetCurrentTimestamp();
	c->cancel_pid = 0x40000000 | (next_cancel_pid++ & 0x3fffffff);
	if (!pg_strong_random(&c->cancel_key, sizeof(c->cancel_key)))
		c->cancel_key = (int32) pg_prng_uint32(&pg_global_prng_state);
	if (c->is_unix)
		strlcpy(c->peer, "[local]", sizeof(c->peer));
	else if (pg_getnameinfo_all(&addr.addr, addr.salen, host, sizeof(host), NULL, 0,
								NI_NUMERICHOST) == 0)
		strlcpy(c->peer, host, sizeof(c->peer));
	else
		strlcpy(c->peer, "unknown", sizeof(c->peer));
	dlist_push_tail(&clients, &c->node);
	nclients++;
}

/* ----------------------------------------------------------- listening */

static void
close_listeners(void)
{
	for (int i = 0; i < nlisten; i++)
		closesocket(listen_socks[i]);
	nlisten = 0;
	if (unix_socket_path)
	{
		unlink(unix_socket_path);
		pfree(unix_socket_path);
		unix_socket_path = NULL;
	}
}

static void
listen_on(struct addrinfo *ai, const char *what)
{
	pgsocket	s;
	int			on = 1;

	if (nlisten >= MAX_LISTEN)
		return;
	s = socket(ai->ai_family, SOCK_STREAM, 0);
	if (s == PGINVALID_SOCKET)
		return;
#ifndef WIN32
	if (ai->ai_family != AF_UNIX)
		(void) setsockopt(s, SOL_SOCKET, SO_REUSEADDR, (char *) &on, sizeof(on));
#endif
#ifdef IPV6_V6ONLY
	if (ai->ai_family == AF_INET6)
		(void) setsockopt(s, IPPROTO_IPV6, IPV6_V6ONLY, (char *) &on, sizeof(on));
#endif
	if (bind(s, ai->ai_addr, ai->ai_addrlen) < 0 || listen(s, 128) < 0 || !pg_set_noblock(s))
	{
		elog(WARNING, "pg_pool: could not listen on %s port %d: %m", what, listen_port);
		closesocket(s);
		return;
	}
	listen_socks[nlisten++] = s;
}

static void
open_listeners(void)
{
	const char *spec = (pool_listen_addresses_guc && pool_listen_addresses_guc[0])
		? pool_listen_addresses_guc : ListenAddresses;
	char	   *raw;
	List	   *list;
	ListCell   *lc;
	char		port[16];

	close_listeners();
	listen_port = pool_port_guc;
	if (listen_spec)
		pfree(listen_spec);
	listen_spec = MemoryContextStrdup(ProxyContext, spec ? spec : "");
	snprintf(port, sizeof(port), "%d", listen_port);

	raw = pstrdup(listen_spec);
	if (SplitGUCList(raw, ',', &list))
	{
		foreach(lc, list)
		{
			char	   *h = (char *) lfirst(lc);
			struct addrinfo hint = {0};
			struct addrinfo *res = NULL;

			hint.ai_family = AF_UNSPEC;
			hint.ai_flags = AI_PASSIVE;
			hint.ai_socktype = SOCK_STREAM;
			if (pg_getaddrinfo_all(strcmp(h, "*") == 0 ? NULL : h, port, &hint, &res) == 0)
			{
				for (struct addrinfo *ai = res; ai; ai = ai->ai_next)
					listen_on(ai, strcmp(h, "*") == 0 ? "all addresses" : h);
				pg_freeaddrinfo_all(hint.ai_family, res);
			}
			else
				elog(WARNING, "pg_pool: could not resolve listen address \"%s\"", h);
		}
	}
	pfree(raw);

#ifndef WIN32
	if (Unix_socket_directories && Unix_socket_directories[0])
	{
		char	   *dirs = pstrdup(Unix_socket_directories);
		List	   *dl;

		if (SplitDirectoriesString(dirs, ',', &dl) && dl != NIL)
		{
			struct sockaddr_un sa = {0};
			struct addrinfo ai = {0};
			char	   *path = psprintf("%s/.s.PGSQL.%d", (char *) linitial(dl), listen_port);

			char	   *lockpath = psprintf("%s.lock", path);
			struct stat st;

			if (stat(lockpath, &st) == 0)
				elog(WARNING, "pg_pool: not listening on \"%s\": another server uses port %d",
					 path, listen_port);
			else if (strlen(path) < sizeof(sa.sun_path))
			{
				int			before = nlisten;

				sa.sun_family = AF_UNIX;
				strlcpy(sa.sun_path, path, sizeof(sa.sun_path));
				ai.ai_family = AF_UNIX;
				ai.ai_addr = (struct sockaddr *) &sa;
				ai.ai_addrlen = sizeof(sa);
				unlink(path);
				listen_on(&ai, path);
				if (nlisten > before)
				{
					(void) chmod(path, Unix_socket_permissions);
					unix_socket_path = MemoryContextStrdup(ProxyContext, path);
				}
			}
			pfree(path);
			list_free_deep(dl);
		}
		pfree(dirs);
	}
#endif
	if (nlisten == 0)
	{
		elog(WARNING, "pg_pool: not accepting connections on port %d; retrying in 10 seconds",
			 listen_port);
		listen_retry_at = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), 10000);
	}
	else
	{
		listen_retry_at = 0;
		elog(LOG, "pg_pool: accepting connections on port %d (%s pooling, %d server connections per pool)",
			 listen_port, pool_mode_guc == POOL_MODE_TRANSACTION ? "transaction" : "session",
			 pool_size_guc);
	}
	if (pool_shared)
	{
		LWLockAcquire(pool_shared->lock, LW_EXCLUSIVE);
		pool_shared->running = nlisten > 0;
		LWLockRelease(pool_shared->lock);
	}
}

static void
proxy_exit(int code, Datum arg)
{
	close_listeners();
	if (pool_shared)
	{
		LWLockAcquire(pool_shared->lock, LW_EXCLUSIVE);
		pool_shared->running = false;
		for (int i = 0; i < POOL_MAX_POOLS; i++)
			memset(&pool_shared->pools[i], 0, sizeof(PoolEntry));
		pool_shared->num_pools = 0;
		pool_shared->clients = pool_shared->servers = 0;
		LWLockRelease(pool_shared->lock);
	}
}

/* -------------------------------------------------------------- timers */

static void
tick(void)
{
	TimestampTz now = GetCurrentTimestamp();
	dlist_mutable_iter it;

	if (!TimestampDifferenceExceeds(last_tick, now, 1000))
		return;
	last_tick = now;

	dlist_foreach_modify(it, &clients)
	{
		Client	   *c = dlist_container(Client, node, it.cur);

		if (c->dead || c->state == CS_CLOSING)
			continue;
		if (c->state < CS_LOGIN &&
			TimestampDifferenceExceeds(c->since, now, AuthenticationTimeout * 1000))
		{
			client_close(c);
			continue;
		}
		if (c->waiting && pool_wait_timeout_guc > 0 &&
			TimestampDifferenceExceeds(c->since, now, pool_wait_timeout_guc * 1000))
		{
			Pool	   *p = c->pool;

			dlist_delete(&c->wait_node);
			p->nwaiting--;
			c->waiting = false;
			if (p->last_error[0])
				client_fatal(c, "08006", "pg_pool: could not connect to the server: %s", p->last_error);
			else
				client_fatal(c, "53300", "pg_pool: no server connection became free within %d seconds (pg_pool.wait_timeout)",
							 pool_wait_timeout_guc);
		}
	}
	{
		dlist_mutable_iter pit;

		dlist_foreach_modify(pit, &pools)
		{
			Pool	   *p = dlist_container(Pool, node, pit.cur);
			dlist_mutable_iter lit;

			dlist_foreach_modify(lit, &p->links)
			{
				Link	   *l = dlist_container(Link, node, lit.cur);

				if (l->dead)
					continue;
				if (l->state == LS_IDLE && pool_idle_timeout_guc > 0 &&
					TimestampDifferenceExceeds(l->idle_since, now, pool_idle_timeout_guc * 1000))
					link_kill(l);
				else if (l->state == LS_IDLE && !l->dead && p->nlinks > pool_size_guc)
					link_kill(l);	/* the pool was made smaller */
			}
			/* forget pools nobody has used for a while */
			if (p->nlinks == 0 && p->nclients == 0 &&
				TimestampDifferenceExceeds(p->empty_since, now, 60000))
				pool_free(p);
		}
	}
	if (nlisten == 0 && listen_retry_at && now >= listen_retry_at)
		open_listeners();
	pool_publish();
}

/* ----------------------------------------------------------- the loop */

static void
reload(void)
{
	char	   *old_spec = listen_spec ? pstrdup(listen_spec) : pstrdup("");
	const char *spec;

	ConfigReloadPending = false;
	ProcessConfigFile(PGC_SIGHUP);
	if (!load_hba())
		elog(LOG, "pg_pool: pg_hba.conf was not reloaded");
	(void) load_ident();
#ifdef USE_OPENSSL
	tls_load();
#endif
	spec = (pool_listen_addresses_guc && pool_listen_addresses_guc[0])
		? pool_listen_addresses_guc : (ListenAddresses ? ListenAddresses : "");
	if (pool_port_guc != listen_port || strcmp(old_spec, spec) != 0)
		open_listeners();
	pfree(old_spec);
}

/* Free clients and links closed during this pass of the loop */
static void
sweep(void)
{
	dlist_mutable_iter it;

	dlist_foreach_modify(it, &clients)
	{
		Client	   *c = dlist_container(Client, node, it.cur);

		if (c->dead)
			client_destroy(c);
	}
	dlist_foreach_modify(it, &pools)
	{
		Pool	   *p = dlist_container(Pool, node, it.cur);
		dlist_mutable_iter lit;

		dlist_foreach_modify(lit, &p->links)
		{
			Link	   *l = dlist_container(Link, node, lit.cur);

			if (l->dead)
				link_destroy(l);
		}
	}
}

static inline short
revents_of(struct pollfd *fds, int idx)
{
	return idx >= 0 ? fds[idx].revents : 0;
}

void
pool_proxy_run(void)
{
	struct pollfd *fds = NULL;
	int			cap = 0;

	ProxyContext = AllocSetContextCreate(TopMemoryContext, "pg_pool proxy", ALLOCSET_DEFAULT_SIZES);
	TempContext = AllocSetContextCreate(ProxyContext, "pg_pool temporary", ALLOCSET_DEFAULT_SIZES);
	ProxyOwner = ResourceOwnerCreate(NULL, "pg_pool");
	CurrentResourceOwner = ProxyOwner;
	MemoryContextSwitchTo(ProxyContext);
#ifdef WIN32
	pgwin32_noblock = 1;
#endif

	/* pg_hba.conf and pg_ident.conf, read as the postmaster reads them */
	if (PostmasterContext == NULL)
		PostmasterContext = AllocSetContextCreate(TopMemoryContext, "Postmaster",
												  ALLOCSET_DEFAULT_SIZES);
	if (!load_hba())
		ereport(FATAL, (errmsg("pg_pool: could not load %s", HbaFileName)));
	(void) load_ident();
#ifdef USE_OPENSSL
	tls_load();
#endif
	before_shmem_exit(proxy_exit, 0);
	open_listeners();

	for (;;)
	{
		int			n = 0;
		int			need;
		int			timeout = 1000;
		dlist_iter	it;
		dlist_mutable_iter mit;

		MemoryContextSwitchTo(TempContext);
		MemoryContextReset(TempContext);
		CHECK_FOR_INTERRUPTS();
		if (!PostmasterIsAlive())
			proc_exit(1);
		if (ConfigReloadPending)
			reload();

		need = nlisten + nclients + nlinks_total + 1;
		if (need > cap)
		{
			cap = Max(need * 2, 64);
			if (fds)
				pfree(fds);
			fds = MemoryContextAlloc(ProxyContext, sizeof(struct pollfd) * cap);
		}
		for (int i = 0; i < nlisten; i++)
		{
			fds[n].fd = listen_socks[i];
			fds[n].events = nclients < pool_max_clients_guc + 16 ? POLLIN : 0;
			fds[n++].revents = 0;
		}
		dlist_foreach(it, &clients)
		{
			Client	   *c = dlist_container(Client, node, it.cur);
			short		ev = 0;
			bool		reading;

			c->pollidx = -1;
			if (c->dead)
				continue;
			reading = c->state != CS_CLOSING && buf_len(&c->in) <= HIGH_WATER &&
				!(c->link && buf_len(&c->link->out) > HIGH_WATER);
			if (reading)
				ev |= POLLIN;
			if (buf_len(&c->out) > 0)
				ev |= POLLOUT;
#ifdef USE_OPENSSL
			if (c->ssl && c->ssl_want_write)
				ev |= POLLOUT;
			if (c->ssl && reading && SSL_pending(c->ssl) > 0)
				timeout = 0;
#endif
			if (ev == 0)
				continue;
			c->pollidx = n;
			fds[n].fd = c->sock;
			fds[n].events = ev;
			fds[n++].revents = 0;
		}
		dlist_foreach(it, &pools)
		{
			Pool	   *p = dlist_container(Pool, node, it.cur);
			dlist_iter	lit;

			dlist_foreach(lit, &p->links)
			{
				Link	   *l = dlist_container(Link, node, lit.cur);
				short		ev = 0;

				l->pollidx = -1;
				if (l->dead)
					continue;
				if (l->broken)
				{
					timeout = 0;
					continue;
				}
				if (l->state == LS_CONNECTING)
					ev = l->poll == PGRES_POLLING_READING ? POLLIN : POLLOUT;
				else
				{
					if (!(l->client && buf_len(&l->client->out) > HIGH_WATER))
						ev |= POLLIN;
					if (buf_len(&l->out) > 0)
						ev |= POLLOUT;
				}
				if (ev == 0 || l->sock == PGINVALID_SOCKET)
					continue;
				l->pollidx = n;
				fds[n].fd = l->sock;
				fds[n].events = ev;
				fds[n++].revents = 0;
			}
		}

		if (poll(fds, n, timeout) < 0 && !would_block())
			elog(LOG, "pg_pool: poll failed: %m");

		/* new clients (polled from the next pass on) */
		for (int i = 0; i < nlisten; i++)
			if (fds[i].revents & POLLIN)
				for (int k = 0; k < 64 && nclients < pool_max_clients_guc + 16; k++)
				{
					int			before = nclients;

					accept_client(fds[i].fd);
					if (nclients == before)
						break;
					dlist_container(Client, node, dlist_tail_node(&clients))->pollidx = -1;
				}

		/* client input */
		dlist_foreach(it, &clients)
		{
			Client	   *c = dlist_container(Client, node, it.cur);
			short		rev;

			if (c->dead)
				continue;
			rev = revents_of(fds, c->pollidx);
#ifdef USE_OPENSSL
			if (c->ssl && c->state != CS_CLOSING && SSL_pending(c->ssl) > 0)
				rev |= POLLIN;
			if (c->state == CS_TLS && (rev & POLLOUT))
				rev |= POLLIN;
#endif
			if (c->state == CS_CLOSING)
			{
				if (rev & (POLLERR | POLLHUP))
					client_close(c);
				continue;
			}
			if (rev & (POLLIN | POLLERR | POLLHUP))
				client_read_ready(c);
		}

		/* server input and connection progress */
		dlist_foreach(it, &pools)
		{
			Pool	   *p = dlist_container(Pool, node, it.cur);
			dlist_iter	lit;

			dlist_foreach(lit, &p->links)
			{
				Link	   *l = dlist_container(Link, node, lit.cur);
				short		rev;

				if (l->dead)
					continue;
				if (l->broken)
				{
					if (l->state == LS_CONNECTING)
						link_connect_failed(l);
					else
						link_close(l, "the server connection was lost");
					continue;
				}
				rev = revents_of(fds, l->pollidx);
				if (rev == 0)
					continue;
				if (l->state == LS_CONNECTING)
				{
					l->poll = PQconnectPoll(l->conn);
					l->sock = PQsocket(l->conn);
					if (l->poll == PGRES_POLLING_OK)
						link_connected(l);
					else if (l->poll == PGRES_POLLING_FAILED)
						link_connect_failed(l);
					continue;
				}
				if ((rev & (POLLIN | POLLERR | POLLHUP)) && !link_read(l))
					link_close(l, "the server closed the connection");
			}
		}

		/* output, both ways, and input held back earlier */
		dlist_foreach(it, &pools)
		{
			Pool	   *p = dlist_container(Pool, node, it.cur);
			dlist_iter	lit;

			dlist_foreach(lit, &p->links)
			{
				Link	   *l = dlist_container(Link, node, lit.cur);

				if (!l->dead && !l->broken && l->state != LS_CONNECTING &&
					buf_len(&l->out) > 0 && !link_flush(l))
					link_close(l, "could not send data to the server");
			}
		}
		dlist_foreach_modify(mit, &clients)
		{
			Client	   *c = dlist_container(Client, node, mit.cur);

			if (c->dead)
				continue;
			if (c->state == CS_READY && !c->waiting && buf_len(&c->in) > 0 &&
				(c->link != NULL || buf_len(&c->in) >= 5))
				client_process(c);
			if (c->dead)
				continue;
			if (buf_len(&c->out) > 0 && !client_flush(c))
			{
				client_close(c);
				continue;
			}
			if ((c->state == CS_CLOSING || c->close_after_flush) && buf_len(&c->out) == 0)
				client_close(c);
		}
		/* what client_process queued for servers goes out on the next pass */
		sweep();
		tick();
	}
}
