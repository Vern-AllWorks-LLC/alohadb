/*-------------------------------------------------------------------------
 *
 * restapi_workers.c
 *	  Several HTTP worker processes for pg_restapi (pg_restapi.workers).
 *
 *	  Every worker opens its own listen socket on pg_restapi.port with
 *	  SO_REUSEPORT (Linux) or SO_REUSEPORT_LB (FreeBSD): the kernel spreads
 *	  new connections over the workers, and each one serves the requests of
 *	  its connections with its own database session, so SQL (including the
 *	  password hashing of sign-ins) runs in parallel.  On other platforms
 *	  the kernel either does not balance such sockets or lacks them, and
 *	  only one worker is started.
 *
 *	  What must exist once runs in worker 0 only: Realtime (channels,
 *	  presence and broadcasts are state of one process, as are the change
 *	  polling of postgres_changes and the realtime.send() queue), the
 *	  OTLP/gRPC port and the periodic jobs.  A WebSocket upgrade request
 *	  that reaches another worker is handed to worker 0 over a Unix socket
 *	  in the data directory:
 *
 *	   - a cleartext connection is passed as a file descriptor
 *	     (SCM_RIGHTS) together with the bytes already read from it (the
 *	     upgrade request and anything after it), so worker 0 serves it as
 *	     if it had accepted it itself;
 *	   - a TLS connection cannot change processes (its session lives in
 *	     OpenSSL), so the worker that accepted it keeps it and relays the
 *	     decrypted bytes both ways over the Unix connection, which worker 0
 *	     serves like a cleartext connection.
 *
 *	  This file holds the process-independent parts: how many workers to
 *	  start, the small shared state (named DSM segment) and the hand-over
 *	  socket protocol.  The event loop side is in restapi_http.c.
 *
 * Copyright (c) 2026, AlohaDB
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_workers.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <errno.h>
#ifndef WIN32
#include <unistd.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/time.h>
#endif

#include "miscadmin.h"
#include "pgstat.h"
#include "port/atomics.h"
#include "storage/dsm_registry.h"
#include "storage/lwlock.h"
#include "utils/timestamp.h"

#include "pg_restapi.h"

/* ----------------------------------------------------------------
 * How many workers
 * ---------------------------------------------------------------- */

/*
 * Number of HTTP workers to register for pg_restapi.workers = setting.
 * 0 (automatic) is the number of CPUs, at most RESTAPI_AUTO_MAX_WORKERS
 * and at most a quarter of max_worker_processes (the pool is shared with
 * parallel query, logical replication and the other extensions).  Where
 * the kernel cannot spread connections over several listen sockets the
 * answer is 1 and *why_one says why (NULL otherwise).
 */
int
restapi_workers_to_start(int setting, int max_worker_processes,
						 const char **why_one)
{
#ifndef RESTAPI_MULTI_WORKER
	(void) max_worker_processes;
	*why_one = NULL;
	if (setting != 1)
		*why_one = "this platform cannot spread connections over several listen sockets";
	return 1;
#else
	int			n = setting;

	*why_one = NULL;
	if (n <= 0)
	{
		long		ncpu = sysconf(_SC_NPROCESSORS_ONLN);

		if (ncpu < 1)
			ncpu = 1;
		n = (int) Min(ncpu, RESTAPI_AUTO_MAX_WORKERS);
		n = Min(n, max_worker_processes / 4);
	}
	return Max(1, Min(n, RESTAPI_MAX_WORKERS));
#endif
}

/* ----------------------------------------------------------------
 * Shared state of the workers
 * ---------------------------------------------------------------- */

typedef struct RestApiShared
{
	LWLock		lock;			/* serializes binding the listen sockets */
	int			tranche_id;
	int			listening;		/* workers with an open listen socket */
	pg_atomic_uint64 storage_gc_last;	/* TimestampTz of the last storage GC */
} RestApiShared;

static RestApiShared *restapi_shared = NULL;

static void
restapi_shared_init(void *ptr)
{
	RestApiShared *sh = (RestApiShared *) ptr;

	sh->tranche_id = LWLockNewTrancheId();
	LWLockInitialize(&sh->lock, sh->tranche_id);
	sh->listening = 0;
	pg_atomic_init_u64(&sh->storage_gc_last, 0);
}

static RestApiShared *
restapi_shared_attach(void)
{
	bool		found;

	if (restapi_shared == NULL)
	{
		restapi_shared = GetNamedDSMSegment("pg_restapi_workers", sizeof(RestApiShared),
											restapi_shared_init, &found);
		LWLockRegisterTranche(restapi_shared->tranche_id, "pg_restapi_workers");
	}
	return restapi_shared;
}

/*
 * Is it time for the hourly collection of unreferenced storage files, and
 * is this process the one to do it?  At most one worker claims each
 * interval (the first request after it has passed).
 */
bool
restapi_storage_gc_claim(TimestampTz now, int interval_secs)
{
	RestApiShared *sh = restapi_shared_attach();
	uint64		last = pg_atomic_read_u64(&sh->storage_gc_last);

	if (last != 0 &&
		!TimestampDifferenceExceeds((TimestampTz) last, now, interval_secs * 1000))
		return false;
	return pg_atomic_compare_exchange_u64(&sh->storage_gc_last, &last, (uint64) now);
}

#ifdef RESTAPI_MULTI_WORKER

/*
 * Binding pg_restapi.port.  With SO_REUSEPORT any process of the same user
 * could bind the port too, so a second server configured with the same
 * port would silently share the connections instead of failing.  The first
 * worker to listen (restapi_listen_lock sets *first) therefore checks that
 * the port is free with an ordinary bind before binding it shared; the
 * others join it.  The lock is held from the check until the worker's own
 * socket is bound (restapi_listen_unlock).
 */
void
restapi_listen_lock(bool *first)
{
	RestApiShared *sh = restapi_shared_attach();

	LWLockAcquire(&sh->lock, LW_EXCLUSIVE);
	*first = (sh->listening == 0);
}

void
restapi_listen_unlock(bool listening)
{
	RestApiShared *sh = restapi_shared;

	if (listening)
		sh->listening++;
	LWLockRelease(&sh->lock);
}

/* at exit, after the listen socket was closed */
void
restapi_listen_forget(void)
{
	RestApiShared *sh = restapi_shared;

	if (sh == NULL)
		return;
	LWLockAcquire(&sh->lock, LW_EXCLUSIVE);
	if (sh->listening > 0)
		sh->listening--;
	LWLockRelease(&sh->lock);
}

/* ----------------------------------------------------------------
 * Hand-over of WebSocket connections to worker 0
 * ---------------------------------------------------------------- */

/*
 * The Unix socket, relative to the data directory (the working directory
 * of every server process; mode 0700, so only the server's user reaches
 * it).  pg_stat_tmp is left out of base backups.
 */
#define HANDOFF_SOCKET		PG_STAT_TMP_DIR "/pg_restapi_handoff.sock"
#define HANDOFF_MAGIC		0x52415748	/* "RAWH" */
#define HANDOFF_VERSION		1
#define HANDOFF_FD			0x0001	/* a file descriptor is attached */
#define HANDOFF_TLS			0x0002	/* relayed TLS connection */
#define HANDOFF_MAX_DATA	(RESTAPI_MAX_HEADER_SIZE + 2 * RESTAPI_READ_BUF_SIZE + 65536)
#define HANDOFF_TIMEOUT_MS	2000

typedef struct HandoffHeader
{
	uint32		magic;
	uint16		version;
	uint16		flags;
	uint32		len;			/* bytes of the connection that follow */
} HandoffHeader;

static bool
handoff_addr(struct sockaddr_un *addr)
{
	memset(addr, 0, sizeof(*addr));
	addr->sun_family = AF_UNIX;
	if (strlen(HANDOFF_SOCKET) >= sizeof(addr->sun_path))
		return false;
	strcpy(addr->sun_path, HANDOFF_SOCKET);
	return true;
}

static void
set_timeouts(pgsocket fd)
{
	struct timeval tv;

	tv.tv_sec = HANDOFF_TIMEOUT_MS / 1000;
	tv.tv_usec = (HANDOFF_TIMEOUT_MS % 1000) * 1000;
	(void) setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
	(void) setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
}

static bool
set_blocking(pgsocket fd, bool blocking)
{
	int			flags = fcntl(fd, F_GETFL);

	if (flags < 0)
		return false;
	flags = blocking ? (flags & ~O_NONBLOCK) : (flags | O_NONBLOCK);
	return fcntl(fd, F_SETFL, flags) == 0;
}

/* Worker 0: the non-blocking listen socket for hand-overs (or invalid). */
pgsocket
restapi_handoff_listen(void)
{
	struct sockaddr_un addr;
	pgsocket	fd;

	if (!handoff_addr(&addr))
		return PGINVALID_SOCKET;
	fd = socket(AF_UNIX, SOCK_STREAM, 0);
	if (fd == PGINVALID_SOCKET)
	{
		elog(WARNING, "pg_restapi: could not create the hand-over socket: %m");
		return PGINVALID_SOCKET;
	}
	(void) unlink(HANDOFF_SOCKET);	/* left by an earlier worker 0 */
	if (bind(fd, (struct sockaddr *) &addr, sizeof(addr)) < 0 ||
		listen(fd, RESTAPI_LISTEN_BACKLOG) < 0 || !pg_set_noblock(fd))
	{
		elog(WARNING, "pg_restapi: could not listen on \"%s\": %m", HANDOFF_SOCKET);
		closesocket(fd);
		return PGINVALID_SOCKET;
	}
	(void) fcntl(fd, F_SETFD, FD_CLOEXEC);
	return fd;
}

/*
 * Another worker: hand the client connection "client" to worker 0, with the
 * len bytes already read from it.  Cleartext (tls = false): the descriptor
 * is passed; afterwards the caller closes its copy without shutting the
 * connection down.  TLS: the caller keeps the connection and relays it
 * through *relay (non-blocking).  False if worker 0 cannot be reached.
 */
bool
restapi_handoff_send(pgsocket client, bool tls, const char *data, int len,
					 pgsocket *relay)
{
	struct sockaddr_un addr;
	HandoffHeader hdr;
	struct msghdr msg;
	struct iovec iov[2];
	union
	{
		char		buf[CMSG_SPACE(sizeof(int))];
		struct cmsghdr align;
	}			cmsgbuf;
	pgsocket	fd;
	size_t		total = sizeof(hdr) + len;
	ssize_t		n;

	*relay = PGINVALID_SOCKET;
	if (len < 0 || len > HANDOFF_MAX_DATA || !handoff_addr(&addr))
		return false;
	fd = socket(AF_UNIX, SOCK_STREAM, 0);
	if (fd == PGINVALID_SOCKET)
		return false;
	(void) fcntl(fd, F_SETFD, FD_CLOEXEC);

	/* a full backlog (worker 0 stuck) must not block this worker */
	if (!pg_set_noblock(fd) ||
		connect(fd, (struct sockaddr *) &addr, sizeof(addr)) < 0 ||
		!set_blocking(fd, true))
	{
		elog(DEBUG1, "pg_restapi: could not reach worker 0 at \"%s\": %m", HANDOFF_SOCKET);
		closesocket(fd);
		return false;
	}
	set_timeouts(fd);

	memset(&hdr, 0, sizeof(hdr));
	hdr.magic = HANDOFF_MAGIC;
	hdr.version = HANDOFF_VERSION;
	hdr.flags = tls ? HANDOFF_TLS : HANDOFF_FD;
	hdr.len = (uint32) len;

	memset(&msg, 0, sizeof(msg));
	iov[0].iov_base = &hdr;
	iov[0].iov_len = sizeof(hdr);
	iov[1].iov_base = unconstify(char *, data);
	iov[1].iov_len = len;
	msg.msg_iov = iov;
	msg.msg_iovlen = len > 0 ? 2 : 1;
	if (!tls)
	{
		struct cmsghdr *cmsg;

		memset(&cmsgbuf, 0, sizeof(cmsgbuf));
		msg.msg_control = cmsgbuf.buf;
		msg.msg_controllen = sizeof(cmsgbuf.buf);
		cmsg = CMSG_FIRSTHDR(&msg);
		cmsg->cmsg_level = SOL_SOCKET;
		cmsg->cmsg_type = SCM_RIGHTS;
		cmsg->cmsg_len = CMSG_LEN(sizeof(int));
		memcpy(CMSG_DATA(cmsg), &client, sizeof(int));
	}

	n = sendmsg(fd, &msg, 0);
	/* the rest of a partial write (the descriptor went with the first part) */
	while (n > 0 && (size_t) n < total)
	{
		size_t		off = n - sizeof(hdr);	/* the header is always sent whole */
		ssize_t		m;

		if ((size_t) n < sizeof(hdr))
			break;
		m = send(fd, data + off, len - off, 0);
		if (m <= 0)
			break;
		n += m;
	}
	if (n < 0 || (size_t) n != total)
	{
		elog(DEBUG1, "pg_restapi: could not hand a connection to worker 0: %m");
		closesocket(fd);
		return false;
	}
	if (tls)
	{
		if (!pg_set_noblock(fd))
		{
			closesocket(fd);
			return false;
		}
		*relay = fd;
	}
	else
		closesocket(fd);
	return true;
}

static bool
recv_all(pgsocket fd, char *buf, size_t len)
{
	while (len > 0)
	{
		ssize_t		n = recv(fd, buf, len, 0);

		if (n < 0 && errno == EINTR)
			continue;
		if (n <= 0)
			return false;
		buf += n;
		len -= n;
	}
	return true;
}

/*
 * Worker 0: take one pending hand-over from listen_fd.  Returns the socket
 * to serve (the client's own, or the relay connection when *tls) and the
 * bytes already read (*data, palloc'd in the current context, *len), or
 * PGINVALID_SOCKET when there is none or it was malformed.  The sender
 * writes everything at once right after connecting, so the reads block
 * only for an instant (bounded by HANDOFF_TIMEOUT_MS).
 */
pgsocket
restapi_handoff_receive(pgsocket listen_fd, bool *tls, char **data, int *len)
{
	pgsocket	fd;
	pgsocket	client = PGINVALID_SOCKET;
	HandoffHeader hdr;
	struct msghdr msg;
	struct iovec iov;
	union
	{
		char		buf[CMSG_SPACE(sizeof(int))];
		struct cmsghdr align;
	}			cmsgbuf;
	struct cmsghdr *cmsg;
	ssize_t		n;
	char	   *buf = NULL;

	*data = NULL;
	*len = 0;
	*tls = false;
	fd = accept(listen_fd, NULL, NULL);
	if (fd == PGINVALID_SOCKET)
	{
		if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)
			elog(WARNING, "pg_restapi: accept() on the hand-over socket failed: %m");
		return PGINVALID_SOCKET;
	}
	(void) fcntl(fd, F_SETFD, FD_CLOEXEC);
	if (!set_blocking(fd, true))
		goto fail;
	set_timeouts(fd);

	memset(&msg, 0, sizeof(msg));
	memset(&cmsgbuf, 0, sizeof(cmsgbuf));
	iov.iov_base = &hdr;
	iov.iov_len = sizeof(hdr);
	msg.msg_iov = &iov;
	msg.msg_iovlen = 1;
	msg.msg_control = cmsgbuf.buf;
	msg.msg_controllen = sizeof(cmsgbuf.buf);
#ifdef MSG_CMSG_CLOEXEC
	n = recvmsg(fd, &msg, MSG_CMSG_CLOEXEC);
#else
	n = recvmsg(fd, &msg, 0);
#endif
	if (n <= 0)
		goto fail;
	for (cmsg = CMSG_FIRSTHDR(&msg); cmsg != NULL; cmsg = CMSG_NXTHDR(&msg, cmsg))
	{
		if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_RIGHTS &&
			cmsg->cmsg_len >= CMSG_LEN(sizeof(int)))
		{
			int			nfds = (cmsg->cmsg_len - CMSG_LEN(0)) / sizeof(int);

			for (int i = 0; i < nfds; i++)
			{
				int			f;

				memcpy(&f, CMSG_DATA(cmsg) + i * sizeof(int), sizeof(int));
				if (client == PGINVALID_SOCKET)
					client = f;
				else
					close(f);	/* never sent: only one is expected */
			}
		}
	}
	if ((size_t) n < sizeof(hdr) &&
		!recv_all(fd, (char *) &hdr + n, sizeof(hdr) - n))
		goto fail;
	if (hdr.magic != HANDOFF_MAGIC || hdr.version != HANDOFF_VERSION ||
		hdr.len > HANDOFF_MAX_DATA ||
		((hdr.flags & HANDOFF_FD) != 0) == (client == PGINVALID_SOCKET) ||
		((hdr.flags & HANDOFF_TLS) != 0) == ((hdr.flags & HANDOFF_FD) != 0))
	{
		elog(WARNING, "pg_restapi: malformed connection hand-over");
		goto fail;
	}
	buf = palloc(hdr.len + 1);
	if (!recv_all(fd, buf, hdr.len))
		goto fail;
	buf[hdr.len] = '\0';

	if (hdr.flags & HANDOFF_TLS)
	{
		if (!pg_set_noblock(fd))
			goto fail;
		*tls = true;
		client = fd;
	}
	else
	{
		closesocket(fd);
		if (!pg_set_noblock(client))
		{
			closesocket(client);
			pfree(buf);
			return PGINVALID_SOCKET;
		}
	}
	*data = buf;
	*len = (int) hdr.len;
	return client;

fail:
	if (buf)
		pfree(buf);
	if (client != PGINVALID_SOCKET)
		closesocket(client);
	closesocket(fd);
	return PGINVALID_SOCKET;
}

#endif							/* RESTAPI_MULTI_WORKER */
