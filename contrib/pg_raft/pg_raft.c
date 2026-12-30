/*-------------------------------------------------------------------------
 *
 * pg_raft.c
 *	  Raft worker and status functions for replication_mode = 'raft'.
 *
 * The postmaster starts one "raft worker" per node (core RaftWorkerMain()
 * loads this module).  The worker keeps a replication connection to every
 * other member and sends RAFT_RPC requests over it:
 *
 *	- follower: when no heartbeat arrived for a randomized election timeout
 *	  (raft_election_timeout_ms .. twice that), run a pre-vote round, and if
 *	  a majority would vote, a real election in the next term;
 *	- candidate that wins: become leader and promote this standby (to
 *	  timeline = term);
 *	- leader: send heartbeats every raft_heartbeat_interval_ms, carrying the
 *	  timeline history so followers can check their WAL is on it; step down
 *	  when a newer term shows up or when no majority answered for an
 *	  election timeout.
 *
 * The receiving side, the persistent term/vote and everything that touches
 * recovery live in core (src/backend/replication/raft/raft.c).
 *
 * Portions Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * contrib/pg_raft/pg_raft.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <signal.h>

#include "access/htup_details.h"
#include "access/xlog.h"
#include "access/xlogrecovery.h"
#include "common/pg_prng.h"
#include "funcapi.h"
#include "libpq-fe.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "postmaster/postmaster.h"
#include "replication/raft.h"
#include "replication/walreceiver.h"
#include "storage/fd.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "storage/waiteventset.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/memutils.h"
#include "utils/pg_lsn.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"
#include "utils/wait_event.h"

PG_MODULE_MAGIC_EXT(
					.name = "pg_raft",
					.version = "1.0"
);

PGDLLEXPORT void pg_raft_worker_main(Datum main_arg);

typedef enum RpcKind
{
	RPC_NONE = 0,
	RPC_PREVOTE,
	RPC_VOTE,
	RPC_HEARTBEAT,
	RPC_QUERY
} RpcKind;

typedef struct Peer
{
	int			index;			/* position in raft_members */
	int			id;
	PGconn	   *conn;
	bool		connecting;
	PostgresPollingStatusType poll;
	TimestampTz connect_started;
	TimestampTz next_connect;	/* backoff after a failure */
	RpcKind		inflight;
	uint64		inflight_term;
	TimestampTz sent_at;
	TimestampTz last_ok;		/* last successful heartbeat reply */
	bool		granted;		/* vote/pre-vote of the current round */
	/* a vote request waiting for the request in flight to finish */
	RpcKind		pending;
	uint64		pending_term;
	char		pending_req[128];
} Peer;

typedef enum Phase
{
	PHASE_IDLE = 0,
	PHASE_PREVOTE,
	PHASE_VOTE
} Phase;

static Peer peers[RAFT_MAX_NODES];
static int	npeers = 0;

static Phase phase = PHASE_IDLE;
static uint64 round_term = 0;
static TimestampTz round_deadline = 0;
static int	election_timeout_ms = 0;	/* randomized, per cycle */

static TimestampTz leader_since = 0;
static uint64 leader_term = 0;
static TimestampTz last_heartbeat_sent = 0;
static TimestampTz last_query_sent = 0;
static TimestampTz last_retain_update = 0;
static XLogRecPtr progress_lsn = InvalidXLogRecPtr;
static TimestampTz progress_at = 0;
static bool slots_ready = false;
static TimestampTz rejoin_asked_at = 0;
static pg_prng_state prng;

static void send_pending(Peer *p);

static void
pick_election_timeout(void)
{
	election_timeout_ms = raft_election_timeout_ms +
		(int) pg_prng_uint64_range(&prng, 0, raft_election_timeout_ms);
}

static void
set_peer_error(Peer *p, const char *msg)
{
	SpinLockAcquire(&RaftCtl->mutex);
	RaftCtl->peers[p->index].reachable = false;
	strlcpy(RaftCtl->peers[p->index].last_error, msg ? msg : "",
			sizeof(RaftCtl->peers[p->index].last_error));
	SpinLockRelease(&RaftCtl->mutex);
}

static void
peer_close(Peer *p, const char *why)
{
	if (p->conn)
	{
		if (why == NULL && PQerrorMessage(p->conn)[0])
			why = PQerrorMessage(p->conn);
		PQfinish(p->conn);
	}
	p->conn = NULL;
	p->connecting = false;
	p->inflight = RPC_NONE;
	p->next_connect = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), 1000);
	if (why)
	{
		char		buf[128];
		char	   *nl;

		strlcpy(buf, why, sizeof(buf));
		if ((nl = strchr(buf, '\n')) != NULL)
			*nl = '\0';
		set_peer_error(p, buf);
	}
}

static void
peer_connect(Peer *p, TimestampTz now)
{
	char	   *ci;
	char	   *connstr;

	if (now < p->next_connect)
		return;
	ci = RaftNodeConnInfo(p->id, true);
	connstr = psprintf("%s replication=true application_name=raft_rpc_%d",
					   ci, raft_node_id);
	p->conn = PQconnectStart(connstr);
	pfree(ci);
	pfree(connstr);
	if (p->conn == NULL || PQstatus(p->conn) == CONNECTION_BAD)
	{
		peer_close(p, "could not start connection");
		return;
	}
	p->connecting = true;
	p->poll = PGRES_POLLING_WRITING;
	p->connect_started = now;
}

static void
peer_poll_connect(Peer *p)
{
	p->poll = PQconnectPoll(p->conn);
	if (p->poll == PGRES_POLLING_FAILED)
		peer_close(p, NULL);
	else if (p->poll == PGRES_POLLING_OK)
	{
		p->connecting = false;
		PQsetnonblocking(p->conn, 1);
	}
}

static bool
peer_send(Peer *p, RpcKind kind, uint64 term, const char *request)
{
	char	   *sql;
	int			ok;

	if (p->conn == NULL || p->connecting || p->inflight != RPC_NONE)
		return false;
	sql = psprintf("RAFT_RPC '%s'", request);
	ok = PQsendQuery(p->conn, sql);
	pfree(sql);
	if (!ok)
	{
		peer_close(p, NULL);
		return false;
	}
	(void) PQflush(p->conn);
	p->inflight = kind;
	p->inflight_term = term;
	p->sent_at = GetCurrentTimestamp();
	return true;
}

static void
send_pending(Peer *p)
{
	if (p->pending == RPC_NONE || p->conn == NULL || p->connecting ||
		p->inflight != RPC_NONE)
		return;
	/* a request of a round that is over is not worth sending */
	if (phase == PHASE_IDLE || p->pending_term != round_term)
	{
		p->pending = RPC_NONE;
		return;
	}
	if (peer_send(p, p->pending, p->pending_term, p->pending_req))
		p->pending = RPC_NONE;
}

/* ----------------------------------------------------------------
 *		Role transitions
 * ----------------------------------------------------------------
 */

static void
become_follower(void)
{
	phase = PHASE_IDLE;
	pick_election_timeout();
	SpinLockAcquire(&RaftCtl->mutex);
	if (RaftCtl->role != RAFT_ROLE_FOLLOWER)
		RaftCtl->role = RAFT_ROLE_FOLLOWER;
	SpinLockRelease(&RaftCtl->mutex);
}

static void
request_rejoin(int source, bool clone, const char *reason)
{
	TimestampTz now = GetCurrentTimestamp();

	/* the postmaster restarts us; ask again only if that did not happen */
	if (rejoin_asked_at != 0 &&
		!TimestampDifferenceExceeds(rejoin_asked_at, now, 30000))
		return;
	rejoin_asked_at = now;
	RaftRequestRejoin(source, clone, reason);
}

/* Step down; a primary must restart as a standby to stop taking writes. */
static void
step_down(const char *reason)
{
	int			leader;

	SpinLockAcquire(&RaftCtl->mutex);
	leader = RaftCtl->leader_id == raft_node_id ? 0 : RaftCtl->leader_id;
	if (RaftCtl->leader_id == raft_node_id)
	{
		RaftCtl->leader_id = 0;
		RaftCtl->leader_gen++;
	}
	SpinLockRelease(&RaftCtl->mutex);
	ereport(LOG, (errmsg("raft: stepping down: %s", reason)));
	become_follower();
	slots_ready = false;
	if (!RecoveryInProgress())
		request_rejoin(leader, false, reason);
}

static void
become_leader(uint64 term)
{
	FILE	   *f;

	ereport(LOG,
			(errmsg("raft: elected leader in term %llu",
					(unsigned long long) term)));
	SpinLockAcquire(&RaftCtl->mutex);
	RaftCtl->role = RAFT_ROLE_LEADER;
	RaftCtl->promote_term = term;
	RaftCtl->leader_id = raft_node_id;
	RaftCtl->leader_gen++;
	RaftCtl->leader_contact = GetCurrentTimestamp();
	SpinLockRelease(&RaftCtl->mutex);
	phase = PHASE_IDLE;
	leader_term = term;
	leader_since = GetCurrentTimestamp();
	last_heartbeat_sent = 0;
	slots_ready = false;
	for (int i = 0; i < npeers; i++)
		peers[i].last_ok = 0;

	/* slots first, so that followers can attach as soon as they hear of us */
	PG_TRY();
	{
		RaftEnsureLeaderSlots();
	}
	PG_CATCH();
	{
		EmitErrorReport();
		FlushErrorState();
	}
	PG_END_TRY();

	/* stop streaming from the old leader, then promote (timeline = term) */
	WakeupRecovery();
	if (RecoveryInProgress())
	{
		f = AllocateFile(PROMOTE_SIGNAL_FILE, "w");
		if (f == NULL || FreeFile(f) != 0)
		{
			ereport(LOG,
					(errcode_for_file_access(),
					 errmsg("could not create file \"%s\": %m",
							PROMOTE_SIGNAL_FILE)));
			step_down("could not request promotion");
			return;
		}
		if (kill(PostmasterPid, SIGUSR1) != 0)
			ereport(LOG,
					(errmsg("could not signal postmaster for promotion: %m")));
	}
}

static void
start_round(Phase ph, uint64 term)
{
	TimeLineID	tli;
	XLogRecPtr	lsn;
	char	   *req;

	phase = ph;
	round_term = term;
	round_deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
												 election_timeout_ms);
	RaftGetLastLog(&tli, &lsn);
	req = psprintf("V %d %llu %d %u %X/%08X", ph == PHASE_PREVOTE ? 1 : 0,
				   (unsigned long long) term, raft_node_id, tli,
				   LSN_FORMAT_ARGS(lsn));
	for (int i = 0; i < npeers; i++)
	{
		Peer	   *p = &peers[i];

		p->granted = false;
		/* queued: sent as soon as the connection is free */
		p->pending = ph == PHASE_PREVOTE ? RPC_PREVOTE : RPC_VOTE;
		p->pending_term = term;
		strlcpy(p->pending_req, req, sizeof(p->pending_req));
		send_pending(p);
	}
	pfree(req);
	if (ph == PHASE_VOTE)
		ereport(LOG,
				(errmsg("raft: starting election for term %llu (last WAL %u/%X/%08X)",
						(unsigned long long) term, tli, LSN_FORMAT_ARGS(lsn))));
}

static int
granted_count(void)
{
	int			n = 1;			/* ourselves */

	for (int i = 0; i < npeers; i++)
		if (peers[i].granted)
			n++;
	return n;
}

static void
check_round(void)
{
	uint64		term;

	if (phase == PHASE_IDLE || granted_count() < RaftQuorum())
		return;
	if (phase == PHASE_PREVOTE)
	{
		RaftStartElection(&term);
		start_round(PHASE_VOTE, term);
		/* single-node cluster: no one else to ask */
		if (granted_count() >= RaftQuorum())
			become_leader(term);
	}
	else
	{
		SpinLockAcquire(&RaftCtl->mutex);
		term = RaftCtl->term;
		SpinLockRelease(&RaftCtl->mutex);
		if (term == round_term)
			become_leader(term);
		else
			become_follower();
	}
}

/* ----------------------------------------------------------------
 *		Replies
 * ----------------------------------------------------------------
 */

static void
handle_reply(Peer *p, const char *reply)
{
	unsigned long long term;
	int			flag;
	unsigned int tli = 0;
	unsigned int hi = 0,
				lo = 0;
	RpcKind		kind = p->inflight;
	uint64		myterm;
	RaftRole	role;

	p->inflight = RPC_NONE;
	if (kind == RPC_QUERY)
	{
		int			leader;

		if (sscanf(reply, "%llu %d", &term, &leader) == 2 && leader != 0)
		{
			RaftSetTerm(term, 0);
			RaftSetLeaderHint(leader);
		}
		return;
	}
	if (sscanf(reply, "%llu %d %u %X/%X", &term, &flag, &tli, &hi, &lo) < 2)
	{
		set_peer_error(p, "invalid reply");
		return;
	}

	SpinLockAcquire(&RaftCtl->mutex);
	myterm = RaftCtl->term;
	role = RaftCtl->role;
	RaftCtl->peers[p->index].reachable = true;
	RaftCtl->peers[p->index].last_contact = GetCurrentTimestamp();
	RaftCtl->peers[p->index].last_error[0] = '\0';
	if (kind == RPC_HEARTBEAT)
	{
		RaftCtl->peers[p->index].tli = tli;
		RaftCtl->peers[p->index].lsn = ((XLogRecPtr) hi) << 32 | lo;
	}
	SpinLockRelease(&RaftCtl->mutex);

	/* a newer term anywhere: we are behind */
	if (term > myterm)
	{
		RaftSetTerm(term, 0);
		if (role == RAFT_ROLE_LEADER)
			step_down("a newer term exists");
		else
			become_follower();
		return;
	}

	switch (kind)
	{
		case RPC_PREVOTE:
			if (phase == PHASE_PREVOTE && p->inflight_term == round_term && flag)
				p->granted = true;
			break;
		case RPC_VOTE:
			if (phase == PHASE_VOTE && p->inflight_term == round_term &&
				term == round_term && flag)
				p->granted = true;
			break;
		case RPC_HEARTBEAT:
			if (flag && role == RAFT_ROLE_LEADER)
				p->last_ok = GetCurrentTimestamp();
			break;
		case RPC_QUERY:
		case RPC_NONE:
			break;
	}
	check_round();
}

static void
peer_read(Peer *p)
{
	PGresult   *res;
	char	   *reply = NULL;
	bool		done = false;

	if (!PQconsumeInput(p->conn))
	{
		peer_close(p, NULL);
		return;
	}
	/* read the whole result before acting on it (which may send again) */
	while (!PQisBusy(p->conn))
	{
		res = PQgetResult(p->conn);
		if (res == NULL)
		{
			done = true;
			break;
		}
		if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1)
			reply = pstrdup(PQgetvalue(res, 0, 0));
		else if (PQresultStatus(res) != PGRES_TUPLES_OK)
			set_peer_error(p, PQresultErrorMessage(res));
		PQclear(res);
	}
	if (!done)
	{
		if (reply)
			pfree(reply);
		return;
	}
	if (reply && p->inflight != RPC_NONE)
		handle_reply(p, reply);
	else
		p->inflight = RPC_NONE;
	if (reply)
		pfree(reply);
}

/* ----------------------------------------------------------------
 *		Main loop
 * ----------------------------------------------------------------
 */

static void
leader_tick(TimestampTz now)
{
	int			alive = 1;
	uint64		term;
	char	   *history;
	char	   *req;

	/* our term moved on (e.g. the promotion was refused): not leader */
	SpinLockAcquire(&RaftCtl->mutex);
	term = RaftCtl->term;
	SpinLockRelease(&RaftCtl->mutex);
	if (term != leader_term)
	{
		step_down("term changed");
		return;
	}

	/* promotion finished: slots for the followers */
	if (!RecoveryInProgress() && !slots_ready)
	{
		PG_TRY();
		{
			RaftEnsureLeaderSlots();
			/* the members' slots keep their WAL now */
			RaftDropRetainSlot();
			slots_ready = true;
		}
		PG_CATCH();
		{
			EmitErrorReport();
			FlushErrorState();
		}
		PG_END_TRY();
	}

	for (int i = 0; i < npeers; i++)
		if (peers[i].last_ok != 0 &&
			!TimestampDifferenceExceeds(peers[i].last_ok, now,
										raft_election_timeout_ms))
			alive++;
	if (alive < RaftQuorum() &&
		TimestampDifferenceExceeds(leader_since, now, raft_election_timeout_ms))
	{
		step_down("no contact with a majority of the members");
		return;
	}

	if (!TimestampDifferenceExceeds(last_heartbeat_sent, now,
									raft_heartbeat_interval_ms))
		return;
	last_heartbeat_sent = now;

	SpinLockAcquire(&RaftCtl->mutex);
	term = RaftCtl->term;
	SpinLockRelease(&RaftCtl->mutex);
	/* the history only once promoted: before that it is the old one */
	history = RecoveryInProgress() ? pstrdup("-") : RaftHistoryString();
	{
		XLogRecPtr	retain = slots_ready ? RaftLeaderRetainLSN() : InvalidXLogRecPtr;
		TimeLineID	mytli;
		XLogRecPtr	mylsn;

		RaftGetLastLog(&mytli, &mylsn);
		req = psprintf("H %llu %d %X/%08X %X/%08X %s", (unsigned long long) term,
					   raft_node_id, LSN_FORMAT_ARGS(retain),
					   LSN_FORMAT_ARGS(mylsn), history);
	}
	for (int i = 0; i < npeers; i++)
		peer_send(&peers[i], RPC_HEARTBEAT, term, req);
	pfree(req);
	pfree(history);
}

static void
follower_tick(TimestampTz now)
{
	TimestampTz contact;
	uint64		term;
	int			leader;

	SpinLockAcquire(&RaftCtl->mutex);
	contact = RaftCtl->leader_contact;
	term = RaftCtl->term;
	SpinLockRelease(&RaftCtl->mutex);

	if (phase != PHASE_IDLE)
	{
		if (now >= round_deadline)
			become_follower();	/* no majority: wait for a new timeout */
		return;
	}

	/* no leader known (e.g. just restarted): ask around, once a second */
	SpinLockAcquire(&RaftCtl->mutex);
	leader = RaftCtl->leader_id;
	SpinLockRelease(&RaftCtl->mutex);
	if (leader == 0 &&
		TimestampDifferenceExceeds(last_query_sent, now, 1000))
	{
		last_query_sent = now;
		for (int i = 0; i < npeers; i++)
			peer_send(&peers[i], RPC_QUERY, term, "Q");
	}
	/* keep the WAL the members need, as the leader tells us */
	if (TimestampDifferenceExceeds(last_retain_update, now, 5000))
	{
		XLogRecPtr	retain;

		last_retain_update = now;
		SpinLockAcquire(&RaftCtl->mutex);
		retain = RaftCtl->retain_lsn;
		SpinLockRelease(&RaftCtl->mutex);
		if (XLogRecPtrIsValid(retain))
		{
			PG_TRY();
			{
				RaftUpdateRetainSlot(retain);
			}
			PG_CATCH();
			{
				EmitErrorReport();
				FlushErrorState();
			}
			PG_END_TRY();
		}
	}

	if (TimestampDifferenceExceeds(contact, now, election_timeout_ms))
	{
		pick_election_timeout();
		start_round(PHASE_PREVOTE, term + 1);
		check_round();			/* single-node cluster */
	}
}

void
pg_raft_worker_main(Datum main_arg)
{
	TimeLineID	tli;
	XLogRecPtr	lsn;
	bool		dropped_slots = false;
	MemoryContext loopcxt;

	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	pg_prng_seed(&prng, (uint64) MyProcPid ^ (uint64) GetCurrentTimestamp());

	SpinLockAcquire(&RaftCtl->mutex);
	RaftCtl->worker_procno = MyProcNumber;
	RaftCtl->worker_pid = MyProcPid;
	SpinLockRelease(&RaftCtl->mutex);

	for (int i = 0; i < RaftNumMembers(); i++)
	{
		const RaftMember *m = RaftMemberAt(i);

		if (m->id == raft_node_id)
			continue;
		memset(&peers[npeers], 0, sizeof(Peer));
		peers[npeers].index = i;
		peers[npeers].id = m->id;
		npeers++;
	}
	pick_election_timeout();

	ereport(LOG,
			(errmsg("raft worker started: node %d of %d", raft_node_id,
					RaftNumMembers())));

	loopcxt = AllocSetContextCreate(TopMemoryContext, "raft worker loop",
									ALLOCSET_DEFAULT_SIZES);
	MemoryContextSwitchTo(loopcxt);

	for (;;)
	{
		WaitEventSet *wes;
		WaitEvent	events[RAFT_MAX_NODES + 2];
		int			nev;
		TimestampTz now;
		RaftRole	role;
		bool		diverged;
		bool		stale;
		int			leader;
		uint64		term;

		MemoryContextReset(loopcxt);
		CHECK_FOR_INTERRUPTS();
		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}
		now = GetCurrentTimestamp();

		/* our term is never older than the timeline we are on */
		RaftGetLastLog(&tli, &lsn);
		SpinLockAcquire(&RaftCtl->mutex);
		term = RaftCtl->term;
		SpinLockRelease(&RaftCtl->mutex);
		if (tli > term)
			RaftSetTerm(tli, 0);

		if (!dropped_slots && RecoveryInProgress())
		{
			PG_TRY();
			{
				RaftDropNodeSlots();
			}
			PG_CATCH();
			{
				EmitErrorReport();
				FlushErrorState();
			}
			PG_END_TRY();
			dropped_slots = true;
		}

		SpinLockAcquire(&RaftCtl->mutex);
		role = RaftCtl->role;
		diverged = RaftCtl->diverged;
		stale = RaftCtl->stale_primary;
		leader = RaftCtl->leader_id;
		RaftCtl->diverged = false;
		RaftCtl->stale_primary = false;
		SpinLockRelease(&RaftCtl->mutex);

		if (stale || (role != RAFT_ROLE_LEADER && !RecoveryInProgress()))
			request_rejoin(leader == raft_node_id ? 0 : leader, false,
						   "another node is the leader");
		else if (diverged && leader != 0 && leader != raft_node_id)
			request_rejoin(leader, false,
						   "this node's WAL is not on the leader's timeline history");

		/*
		 * A follower that makes no progress while the leader is ahead and
		 * no WAL is streaming cannot catch up (its WAL is gone everywhere):
		 * copy the leader's data directory.
		 */
		if (role != RAFT_ROLE_LEADER && RecoveryInProgress() &&
			leader != 0 && leader != raft_node_id)
		{
			XLogRecPtr	leader_lsn;

			SpinLockAcquire(&RaftCtl->mutex);
			leader_lsn = RaftCtl->leader_lsn;
			SpinLockRelease(&RaftCtl->mutex);
			if (lsn != progress_lsn || WalRcvStreaming() || leader_lsn <= lsn)
			{
				progress_lsn = lsn;
				progress_at = now;
			}
			else if (TimestampDifferenceExceeds(progress_at, now, 120000))
			{
				progress_at = now;
				request_rejoin(leader, true,
							   "cannot get the WAL it needs from the leader");
			}
		}
		else
			progress_at = now;

		/* connections */
		for (int i = 0; i < npeers; i++)
		{
			Peer	   *p = &peers[i];

			if (p->conn == NULL)
				peer_connect(p, now);
			else if (p->connecting &&
					 TimestampDifferenceExceeds(p->connect_started, now, 10000))
				peer_close(p, "connection timed out");
			else if (p->inflight != RPC_NONE &&
					 TimestampDifferenceExceeds(p->sent_at, now,
												Max(raft_election_timeout_ms, 1000)))
				peer_close(p, "request timed out");
		}

		if (role == RAFT_ROLE_LEADER)
			leader_tick(now);
		else
			follower_tick(now);

		/* wait for sockets, the latch, or the next tick */
		wes = CreateWaitEventSet(CurrentResourceOwner, npeers + 2);
		AddWaitEventToSet(wes, WL_LATCH_SET, PGINVALID_SOCKET, MyLatch, NULL);
		AddWaitEventToSet(wes, WL_EXIT_ON_PM_DEATH, PGINVALID_SOCKET, NULL, NULL);
		for (int i = 0; i < npeers; i++)
		{
			Peer	   *p = &peers[i];
			uint32		ev;

			if (p->conn == NULL || PQsocket(p->conn) < 0)
				continue;
			if (p->connecting)
				ev = p->poll == PGRES_POLLING_READING ? WL_SOCKET_READABLE
					: WL_SOCKET_WRITEABLE;
			else if (p->inflight != RPC_NONE)
			{
				ev = WL_SOCKET_READABLE;
				if (PQflush(p->conn) == 1)
					ev |= WL_SOCKET_WRITEABLE;
			}
			else
				continue;
			AddWaitEventToSet(wes, ev, PQsocket(p->conn), NULL, p);
		}
		nev = WaitEventSetWait(wes, Min(raft_heartbeat_interval_ms, 100),
							   events, lengthof(events), PG_WAIT_EXTENSION);
		for (int i = 0; i < nev; i++)
		{
			Peer	   *p = (Peer *) events[i].user_data;

			if (events[i].events & WL_LATCH_SET)
				ResetLatch(MyLatch);
			if (p == NULL || p->conn == NULL)
				continue;
			if (p->connecting)
				peer_poll_connect(p);
			else if (p->inflight != RPC_NONE &&
					 (events[i].events & WL_SOCKET_READABLE))
				peer_read(p);
		}
		FreeWaitEventSet(wes);
		for (int i = 0; i < npeers; i++)
			send_pending(&peers[i]);
	}
}

/* ----------------------------------------------------------------
 *		SQL status functions
 * ----------------------------------------------------------------
 */

static const char *
role_name(RaftRole r)
{
	switch (r)
	{
		case RAFT_ROLE_LEADER:
			return "leader";
		case RAFT_ROLE_CANDIDATE:
			return "candidate";
		default:
			return "follower";
	}
}

PG_FUNCTION_INFO_V1(pg_raft_status);
Datum
pg_raft_status(PG_FUNCTION_ARGS)
{
	TupleDesc	tupdesc;
	Datum		values[8];
	bool		nulls[8] = {0};
	TimeLineID	tli;
	XLogRecPtr	lsn;
	RaftRole	role;
	uint64		term;
	int			voted;
	int			leader;

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");
	if (!RaftEnabled())
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("replication_mode is not \"raft\"")));

	RaftGetLastLog(&tli, &lsn);
	SpinLockAcquire(&RaftCtl->mutex);
	role = RaftCtl->role;
	term = RaftCtl->term;
	voted = RaftCtl->voted_for;
	leader = RaftCtl->leader_id;
	SpinLockRelease(&RaftCtl->mutex);

	values[0] = Int32GetDatum(raft_node_id);
	values[1] = CStringGetTextDatum(role_name(role));
	values[2] = Int64GetDatum((int64) term);
	if (leader)
		values[3] = Int32GetDatum(leader);
	else
		nulls[3] = true;
	if (voted)
		values[4] = Int32GetDatum(voted);
	else
		nulls[4] = true;
	values[5] = Int64GetDatum((int64) tli);
	values[6] = LSNGetDatum(lsn);
	values[7] = Int32GetDatum(RaftNumMembers());
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}

PG_FUNCTION_INFO_V1(pg_raft_members);
Datum
pg_raft_members(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	int			leader;
	RaftRole	role;

	if (!RaftEnabled())
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("replication_mode is not \"raft\"")));
	InitMaterializedSRF(fcinfo, 0);

	SpinLockAcquire(&RaftCtl->mutex);
	leader = RaftCtl->leader_id;
	role = RaftCtl->role;
	SpinLockRelease(&RaftCtl->mutex);

	for (int i = 0; i < RaftNumMembers(); i++)
	{
		const RaftMember *m = RaftMemberAt(i);
		RaftPeerStatus st;
		Datum		values[10];
		bool		nulls[10] = {0};
		bool		self = m->id == raft_node_id;

		SpinLockAcquire(&RaftCtl->mutex);
		st = RaftCtl->peers[i];
		SpinLockRelease(&RaftCtl->mutex);

		values[0] = Int32GetDatum(m->id);
		values[1] = CStringGetTextDatum(m->host);
		values[2] = Int32GetDatum(m->port);
		values[3] = BoolGetDatum(self);
		values[4] = BoolGetDatum(m->id == leader);
		if (self)
		{
			nulls[5] = nulls[6] = nulls[7] = nulls[8] = nulls[9] = true;
			values[5] = BoolGetDatum(true);
			nulls[5] = false;
		}
		else
		{
			values[5] = BoolGetDatum(st.reachable);
			if (st.last_contact)
				values[6] = TimestampTzGetDatum(st.last_contact);
			else
				nulls[6] = true;
			/* WAL positions are reported to the leader only */
			if (role == RAFT_ROLE_LEADER && st.tli != 0)
			{
				values[7] = Int64GetDatum((int64) st.tli);
				values[8] = LSNGetDatum(st.lsn);
			}
			else
				nulls[7] = nulls[8] = true;
			if (st.last_error[0])
				values[9] = CStringGetTextDatum(st.last_error);
			else
				nulls[9] = true;
		}
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	return (Datum) 0;
}
