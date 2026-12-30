/*-------------------------------------------------------------------------
 *
 * raft.c
 *	  Raft consensus for WAL streaming replication: core side.
 *
 * See replication/raft.h for the overall design.  Mapping of Raft onto
 * PostgreSQL:
 *
 *	- Log: the WAL.  A node's last log entry is its last flushed WAL position
 *	  (tli, lsn).  Every leader promotes to timeline = its term, so the
 *	  timeline of a WAL position is the term of the leader that wrote it, and
 *	  (tli, lsn) compares exactly like Raft's (lastLogTerm, lastLogIndex).
 *	  Timeline 1 (initdb) is term 0's log.
 *	- Election: the pg_raft worker runs pre-vote and vote rounds over the
 *	  RAFT_RPC replication command, handled here by RaftHandleRpc().  A voter
 *	  grants at most one vote per term (persisted in raft.state before it
 *	  answers) and only to a candidate whose log is at least as up to date as
 *	  its own; voters that heard from a leader within the election timeout
 *	  refuse to vote at all, so a reconnecting node cannot depose a healthy
 *	  leader.
 *	- Replication: every node starts as a standby; the elected node is
 *	  promoted.  Followers stream from the leader (leader_id from its
 *	  heartbeats) through a physical slot named after them.
 *	- Commit: on the leader, a commit waits until a majority of the members
 *	  (counting the leader) have flushed it: synchronous replication with
 *	  ANY (majority - 1) of the other members.
 *	- Log repair: a follower whose WAL is not on the leader's timeline
 *	  history, or a primary that learns of a newer leader, asks the
 *	  postmaster to restart it as a standby, rewinding the data directory
 *	  from the leader first.  A leader that cannot reach a majority steps down
 *	  the same way (without the rewind).
 *
 * Portions Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *		src/backend/replication/raft/raft.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <ctype.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <unistd.h>

#include "access/timeline.h"
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "access/xlogrecovery.h"
#include "common/file_perm.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/postmaster.h"
#include "replication/raft.h"
#include "replication/slot.h"
#include "replication/walreceiver.h"
#include "storage/fd.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/pmsignal.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/shmem.h"
#include "storage/subsystems.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"

#define RAFT_REJOIN_FILE	"raft.rejoin"

/* GUCs */
int			replication_mode = REPLICATION_MODE_STREAMING;
int			raft_node_id = 0;
char	   *raft_members = NULL;
char	   *raft_conninfo = NULL;
int			raft_election_timeout_ms = 5000;
int			raft_heartbeat_interval_ms = 500;

RaftShared *RaftCtl = NULL;

/* parsed raft_members (GUC "extra") */
typedef struct RaftMemberList
{
	int			n;
	RaftMember	m[RAFT_MAX_NODES];
} RaftMemberList;

static RaftMemberList *Members = NULL;

static void RaftShmemRequest(void *arg);
static void RaftShmemInit(void *arg);

const ShmemCallbacks RaftShmemCallbacks = {
	.request_fn = RaftShmemRequest,
	.init_fn = RaftShmemInit,
};

static void
RaftShmemRequest(void *arg)
{
	ShmemRequestStruct(.name = "Raft Ctl",
					   .size = sizeof(RaftShared),
					   .ptr = (void **) &RaftCtl,
		);
}

/* read raft.state: "term voted_for" */
static void
raft_load_state(uint64 *term, int *voted_for)
{
	FILE	   *f;
	unsigned long long t = 0;
	int			v = 0;

	*term = 0;
	*voted_for = 0;
	f = AllocateFile(RAFT_STATE_FILE, "r");
	if (f == NULL)
	{
		if (errno != ENOENT)
			ereport(LOG,
					(errcode_for_file_access(),
					 errmsg("could not open file \"%s\": %m", RAFT_STATE_FILE)));
		return;
	}
	if (fscanf(f, "%llu %d", &t, &v) == 2)
	{
		*term = (uint64) t;
		*voted_for = v;
	}
	else
		ereport(LOG,
				(errmsg("ignoring invalid contents of file \"%s\"", RAFT_STATE_FILE)));
	FreeFile(f);
}

static void
RaftShmemInit(void *arg)
{
	int			tranche;

	MemSet(RaftCtl, 0, sizeof(RaftShared));
	tranche = LWLockNewTrancheId("Raft");
	LWLockInitialize(&RaftCtl->lock, tranche);
	SpinLockInit(&RaftCtl->mutex);
	RaftCtl->role = RAFT_ROLE_FOLLOWER;
	RaftCtl->worker_procno = INVALID_PROC_NUMBER;
	RaftCtl->started_at = GetCurrentTimestamp();
	RaftCtl->leader_contact = RaftCtl->started_at;
	if (RaftEnabled())
		raft_load_state(&RaftCtl->term, &RaftCtl->voted_for);
}

/* ----------------------------------------------------------------
 *		Membership
 * ----------------------------------------------------------------
 */

/*
 * Parse one "[id=]host:port" item; IPv6 hosts in brackets.
 */
static bool
parse_member(const char *item, int position, RaftMember *m)
{
	const char *p = item;
	const char *host;
	const char *colon;
	size_t		hlen;
	char	   *end;
	long		v;

	m->id = position;
	if (isdigit((unsigned char) *p) && strchr(p, '=') != NULL)
	{
		v = strtol(p, &end, 10);
		if (*end != '=' || v < 1 || v > 1000)
			return false;
		m->id = (int) v;
		p = end + 1;
	}
	if (*p == '[')
	{
		host = p + 1;
		colon = strchr(host, ']');
		if (colon == NULL || colon[1] != ':')
			return false;
		hlen = colon - host;
		colon++;
	}
	else
	{
		host = p;
		colon = strrchr(p, ':');
		if (colon == NULL)
			return false;
		hlen = colon - host;
	}
	if (hlen == 0 || hlen >= RAFT_MAX_HOST_LEN)
		return false;
	memcpy(m->host, host, hlen);
	m->host[hlen] = '\0';
	if (strpbrk(m->host, " '\\\"") != NULL)
		return false;
	v = strtol(colon + 1, &end, 10);
	if (*end != '\0' || v < 1 || v > 65535)
		return false;
	m->port = (int) v;
	return true;
}

bool
RaftCheckMembersGUC(char **newval, void **extra, GucSource source)
{
	RaftMemberList *list;
	char	   *copy;
	char	   *tok;
	char	   *save;
	int			pos = 0;

	list = (RaftMemberList *) guc_malloc(LOG, sizeof(RaftMemberList));
	if (list == NULL)
		return false;
	memset(list, 0, sizeof(RaftMemberList));

	copy = pstrdup(*newval ? *newval : "");
	for (tok = strtok_r(copy, ",", &save); tok; tok = strtok_r(NULL, ",", &save))
	{
		char	   *s = tok;
		char	   *e;

		while (isspace((unsigned char) *s))
			s++;
		e = s + strlen(s);
		while (e > s && isspace((unsigned char) e[-1]))
			*--e = '\0';
		if (*s == '\0')
			continue;
		if (pos >= RAFT_MAX_NODES)
		{
			GUC_check_errdetail("At most %d members are supported.", RAFT_MAX_NODES);
			goto fail;
		}
		if (!parse_member(s, pos + 1, &list->m[pos]))
		{
			GUC_check_errdetail("Invalid member \"%s\": expected [id=]host:port.", s);
			goto fail;
		}
		for (int i = 0; i < pos; i++)
		{
			if (list->m[i].id == list->m[pos].id)
			{
				GUC_check_errdetail("Member id %d is used twice.", list->m[pos].id);
				goto fail;
			}
		}
		pos++;
	}
	list->n = pos;
	pfree(copy);
	*extra = list;
	return true;

fail:
	pfree(copy);
	guc_free(list);
	return false;
}

void
RaftAssignMembersGUC(const char *newval, void *extra)
{
	Members = (RaftMemberList *) extra;
}

int
RaftNumMembers(void)
{
	return Members ? Members->n : 0;
}

const RaftMember *
RaftMemberAt(int index)
{
	if (Members == NULL || index < 0 || index >= Members->n)
		return NULL;
	return &Members->m[index];
}

int
RaftMemberIndex(int id)
{
	for (int i = 0; i < RaftNumMembers(); i++)
		if (Members->m[i].id == id)
			return i;
	return -1;
}

const RaftMember *
RaftMemberById(int id)
{
	return RaftMemberAt(RaftMemberIndex(id));
}

int
RaftQuorum(void)
{
	return RaftNumMembers() / 2 + 1;
}

/*
 * Connection string for a member: host and port, then raft_conninfo (which
 * may override dbname or add user, sslmode, ...).  For streaming, the
 * application_name identifies us to the leader's synchronous replication.
 */
char *
RaftNodeConnInfo(int id, bool for_rewind)
{
	const RaftMember *m = RaftMemberById(id);
	StringInfoData buf;

	if (m == NULL)
		return pstrdup("");
	initStringInfo(&buf);
	appendStringInfo(&buf, "host='%s' port=%d dbname=postgres connect_timeout=5",
					 m->host, m->port);
	if (raft_conninfo && raft_conninfo[0])
		appendStringInfo(&buf, " %s", raft_conninfo);
	if (!for_rewind)
		appendStringInfo(&buf, " application_name=%s%d",
						 RAFT_NODE_NAME_PREFIX, raft_node_id);
	return buf.data;
}

/* ----------------------------------------------------------------
 *		Persistent term and vote
 * ----------------------------------------------------------------
 */

/* caller holds RaftCtl->lock exclusively */
static void
raft_save_state(uint64 term, int voted_for)
{
	char		tmp[MAXPGPATH];
	char		buf[64];
	int			fd;
	int			len;

	snprintf(tmp, sizeof(tmp), "%s.tmp", RAFT_STATE_FILE);
	len = snprintf(buf, sizeof(buf), "%llu %d\n",
				   (unsigned long long) term, voted_for);
	fd = OpenTransientFile(tmp, O_WRONLY | O_CREAT | O_TRUNC | PG_BINARY);
	if (fd < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not create file \"%s\": %m", tmp)));
	errno = 0;
	if (write(fd, buf, len) != len)
	{
		if (errno == 0)
			errno = ENOSPC;
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not write file \"%s\": %m", tmp)));
	}
	if (pg_fsync(fd) != 0)
		ereport(data_sync_elevel(ERROR),
				(errcode_for_file_access(),
				 errmsg("could not fsync file \"%s\": %m", tmp)));
	CloseTransientFile(fd);
	durable_rename(tmp, RAFT_STATE_FILE, ERROR);

	SpinLockAcquire(&RaftCtl->mutex);
	RaftCtl->term = term;
	RaftCtl->voted_for = voted_for;
	SpinLockRelease(&RaftCtl->mutex);
}

/*
 * Move to a newer term (with no vote).  No-op unless "term" is newer.
 */
void
RaftSetTerm(uint64 term, int voted_for)
{
	LWLockAcquire(&RaftCtl->lock, LW_EXCLUSIVE);
	if (term > RaftCtl->term)
		raft_save_state(term, voted_for);
	LWLockRelease(&RaftCtl->lock);
}

/*
 * Become a candidate: next term, vote for ourselves (persisted).
 */
bool
RaftStartElection(uint64 *term)
{
	uint64		t;

	LWLockAcquire(&RaftCtl->lock, LW_EXCLUSIVE);
	t = RaftCtl->term + 1;
	raft_save_state(t, raft_node_id);
	SpinLockAcquire(&RaftCtl->mutex);
	RaftCtl->role = RAFT_ROLE_CANDIDATE;
	if (RaftCtl->leader_id != 0)
	{
		RaftCtl->leader_id = 0;
		RaftCtl->leader_gen++;
	}
	SpinLockRelease(&RaftCtl->mutex);
	LWLockRelease(&RaftCtl->lock);
	*term = t;
	return true;
}

/* ----------------------------------------------------------------
 *		The WAL as a Raft log
 * ----------------------------------------------------------------
 */

int
RaftLogCompare(TimeLineID tli1, XLogRecPtr lsn1, TimeLineID tli2, XLogRecPtr lsn2)
{
	if (tli1 != tli2)
		return tli1 < tli2 ? -1 : 1;
	if (lsn1 != lsn2)
		return lsn1 < lsn2 ? -1 : 1;
	return 0;
}

void
RaftGetLastLog(TimeLineID *tli, XLogRecPtr *lsn)
{
	XLogRecPtr	rcv;
	TimeLineID	rtli = 0;

	if (!RecoveryInProgress())
	{
		*lsn = GetFlushRecPtr(tli);
		return;
	}
	*lsn = GetXLogReplayRecPtr(tli);
	rcv = GetWalRcvFlushRecPtr(NULL, &rtli);
	if (XLogRecPtrIsValid(rcv) && rtli != 0 &&
		RaftLogCompare(rtli, rcv, *tli, *lsn) > 0)
	{
		*tli = rtli;
		*lsn = rcv;
	}
}

/*
 * Our timeline history as "tli:end,...", the current timeline last with
 * end "-".  Only meaningful on a primary.
 */
char *
RaftHistoryString(void)
{
	TimeLineID	tli;
	List	   *hist;
	ListCell   *lc;
	StringInfoData buf;

	(void) GetFlushRecPtr(&tli);
	hist = readTimeLineHistory(tli);
	initStringInfo(&buf);
	/* readTimeLineHistory returns newest first */
	for (int i = list_length(hist) - 1; i >= 0; i--)
	{
		TimeLineHistoryEntry *e = list_nth(hist, i);

		if (buf.len > 0)
			appendStringInfoChar(&buf, ',');
		if (XLogRecPtrIsValid(e->end))
			appendStringInfo(&buf, "%u:%X/%08X", e->tli, LSN_FORMAT_ARGS(e->end));
		else
			appendStringInfo(&buf, "%u:-", e->tli);
	}
	(void) lc;
	list_free_deep(hist);
	return buf.data;
}

/*
 * Is (tli, lsn) off the given history?  It is on it when tli appears there
 * and lsn is not past the point where the history left that timeline.
 */
bool
RaftDivergedFrom(const char *history, TimeLineID tli, XLogRecPtr lsn)
{
	const char *p = history;

	if (tli == 0 || history == NULL || history[0] == '\0' ||
		strcmp(history, "-") == 0)
		return false;
	while (*p)
	{
		unsigned int t;
		unsigned int hi,
					lo;
		int			n = 0;

		if (sscanf(p, "%u:%n", &t, &n) != 1 || n == 0)
			return false;		/* malformed: do not act on it */
		p += n;
		if (*p == '-')
		{
			p++;
			if (t == tli)
				return false;
		}
		else
		{
			if (sscanf(p, "%X/%X%n", &hi, &lo, &n) != 2)
				return false;
			p += n;
			if (t == tli)
				return lsn > (((XLogRecPtr) hi) << 32 | lo);
		}
		if (*p == ',')
			p++;
	}
	return true;
}

/* ----------------------------------------------------------------
 *		RPC handler (RAFT_RPC replication command)
 *
 *	V <prevote> <term> <candidate> <tli> <lsn>	-> <term> <granted>
 *	H <term> <leader> <retain> <lsn> <history|-> -> <term> <ok> <tli> <lsn>
 *	Q											-> <term> <leader or 0>
 * ----------------------------------------------------------------
 */

static bool
heard_from_leader_recently(TimestampTz now)
{
	return RaftCtl->role == RAFT_ROLE_LEADER ||
		(RaftCtl->leader_id != 0 &&
		 !TimestampDifferenceExceeds(RaftCtl->leader_contact, now,
									 raft_election_timeout_ms));
}

static char *
handle_vote(const char *req)
{
	int			prevote;
	unsigned long long term;
	int			cand;
	unsigned int ctli;
	unsigned int hi,
				lo;
	XLogRecPtr	clsn;
	TimeLineID	mytli;
	XLogRecPtr	mylsn;
	bool		granted = false;
	bool		log_ok;
	uint64		cur;
	TimestampTz now = GetCurrentTimestamp();

	if (sscanf(req, "V %d %llu %d %u %X/%X", &prevote, &term, &cand, &ctli,
			   &hi, &lo) != 6 || RaftMemberById(cand) == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_PROTOCOL_VIOLATION),
				 errmsg("invalid Raft request")));
	clsn = ((XLogRecPtr) hi) << 32 | lo;

	RaftGetLastLog(&mytli, &mylsn);
	log_ok = RaftLogCompare(ctli, clsn, mytli, mylsn) >= 0;

	LWLockAcquire(&RaftCtl->lock, LW_EXCLUSIVE);
	cur = RaftCtl->term;
	if (cand == raft_node_id)
		granted = false;
	else if (heard_from_leader_recently(now))
		granted = false;		/* leader stickiness; term unchanged */
	else if (prevote)
		granted = log_ok && term > cur;
	else
	{
		if (term > cur)
		{
			raft_save_state(term, 0);
			cur = term;
			SpinLockAcquire(&RaftCtl->mutex);
			if (RaftCtl->role == RAFT_ROLE_CANDIDATE)
				RaftCtl->role = RAFT_ROLE_FOLLOWER;
			SpinLockRelease(&RaftCtl->mutex);
		}
		if (term == cur && log_ok &&
			(RaftCtl->voted_for == 0 || RaftCtl->voted_for == cand))
		{
			if (RaftCtl->voted_for != cand)
				raft_save_state(term, cand);
			granted = true;
			SpinLockAcquire(&RaftCtl->mutex);
			RaftCtl->leader_contact = now;	/* restart our election timer */
			SpinLockRelease(&RaftCtl->mutex);
		}
	}
	LWLockRelease(&RaftCtl->lock);

	if (!prevote)
		ereport(granted ? LOG : DEBUG1,
				(errmsg("raft: %s vote for node %d in term %llu",
						granted ? "granted" : "refused", cand, term)));
	return psprintf("%llu %d", (unsigned long long) cur, granted ? 1 : 0);
}

static char *
handle_heartbeat(const char *req)
{
	unsigned long long term;
	int			leader;
	int			n = 0;
	unsigned int rhi,
				rlo,
				lhi,
				llo;
	const char *history;
	uint64		cur;
	bool		ok = false;
	bool		wake = false;
	TimeLineID	mytli;
	XLogRecPtr	mylsn;
	bool		in_recovery;
	bool		diverged;

	if (sscanf(req, "H %llu %d %X/%X %X/%X %n", &term, &leader, &rhi, &rlo,
			   &lhi, &llo, &n) != 6 ||
		n == 0 ||
		RaftMemberById(leader) == NULL || leader == raft_node_id)
		ereport(ERROR,
				(errcode(ERRCODE_PROTOCOL_VIOLATION),
				 errmsg("invalid Raft request")));
	history = req + n;

	RaftGetLastLog(&mytli, &mylsn);
	in_recovery = RecoveryInProgress();
	diverged = in_recovery && RaftDivergedFrom(history, mytli, mylsn);

	LWLockAcquire(&RaftCtl->lock, LW_EXCLUSIVE);
	cur = RaftCtl->term;
	if (term >= cur)
	{
		bool		was_leader;

		if (term > cur)
		{
			raft_save_state(term, RaftCtl->voted_for == leader ? leader : 0);
			cur = term;
		}
		SpinLockAcquire(&RaftCtl->mutex);
		was_leader = RaftCtl->role == RAFT_ROLE_LEADER;
		RaftCtl->role = RAFT_ROLE_FOLLOWER;
		if (RaftCtl->leader_id != leader)
		{
			RaftCtl->leader_id = leader;
			RaftCtl->leader_gen++;
			wake = true;
		}
		RaftCtl->leader_contact = GetCurrentTimestamp();
		RaftCtl->retain_lsn = ((XLogRecPtr) rhi) << 32 | rlo;
		RaftCtl->leader_lsn = ((XLogRecPtr) lhi) << 32 | llo;
		if (was_leader || !in_recovery)
			RaftCtl->stale_primary = true;
		else if (diverged)
			RaftCtl->diverged = true;
		SpinLockRelease(&RaftCtl->mutex);
		ok = true;
	}
	LWLockRelease(&RaftCtl->lock);

	if (wake)
	{
		ereport(LOG,
				(errmsg("raft: following leader node %d in term %llu",
						leader, (unsigned long long) cur)));
		WakeupRecovery();
	}
	if (ok)
		RaftWakeWorker();
	return psprintf("%llu %d %u %X/%08X", (unsigned long long) cur, ok ? 1 : 0,
					mytli, LSN_FORMAT_ARGS(mylsn));
}

/* Q: who leads?  Lets a node that does not accept connections yet (e.g.
 * still replaying to a consistent state) find the leader to stream from. */
static char *
handle_query(void)
{
	uint64		term;
	int			leader;

	SpinLockAcquire(&RaftCtl->mutex);
	term = RaftCtl->term;
	leader = RaftCtl->role == RAFT_ROLE_LEADER ? raft_node_id : RaftCtl->leader_id;
	SpinLockRelease(&RaftCtl->mutex);
	return psprintf("%llu %d", (unsigned long long) term, leader);
}

/* worker: use the leader another member told us about (streaming only) */
void
RaftSetLeaderHint(int leader)
{
	bool		changed = false;

	if (leader == raft_node_id || RaftMemberById(leader) == NULL)
		return;
	SpinLockAcquire(&RaftCtl->mutex);
	if (RaftCtl->leader_id == 0 && RaftCtl->role != RAFT_ROLE_LEADER)
	{
		RaftCtl->leader_id = leader;
		RaftCtl->leader_gen++;
		changed = true;
	}
	SpinLockRelease(&RaftCtl->mutex);
	if (changed)
	{
		ereport(LOG,
				(errmsg("raft: node %d is the leader, as reported by another member",
						leader)));
		WakeupRecovery();
	}
}

char *
RaftHandleRpc(const char *request)
{
	if (!RaftEnabled() || RaftCtl == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("replication_mode is not \"raft\"")));
	switch (request[0])
	{
		case 'V':
			return handle_vote(request);
		case 'H':
			return handle_heartbeat(request);
		case 'Q':
			return handle_query();
		default:
			ereport(ERROR,
					(errcode(ERRCODE_PROTOCOL_VIOLATION),
					 errmsg("invalid Raft request")));
	}
	return NULL;				/* keep compiler quiet */
}

/* ----------------------------------------------------------------
 *		Recovery hooks
 * ----------------------------------------------------------------
 */

/* primary_conninfo for a follower: the leader, or "" when unknown */
char *
RaftLeaderConnInfo(void)
{
	int			leader;

	SpinLockAcquire(&RaftCtl->mutex);
	leader = RaftCtl->leader_id;
	SpinLockRelease(&RaftCtl->mutex);
	if (leader == 0 || leader == raft_node_id)
		return pstrdup("");
	return RaftNodeConnInfo(leader, false);
}

const char *
RaftSlotName(void)
{
	static char name[NAMEDATALEN];

	snprintf(name, sizeof(name), "%s%d", RAFT_NODE_NAME_PREFIX, raft_node_id);
	return name;
}

/* startup process: restart the WAL receiver when the leader changed */
void
RaftCheckLeaderChange(void)
{
	static uint64 seen_gen = 0;
	uint64		gen;

	if (RaftCtl == NULL)
		return;
	SpinLockAcquire(&RaftCtl->mutex);
	gen = RaftCtl->leader_gen;
	SpinLockRelease(&RaftCtl->mutex);
	if (gen != seen_gen)
	{
		seen_gen = gen;
		StartupRequestWalReceiverRestart();
	}
}

/*
 * Startup process, on a promote request: only the elected leader may be
 * promoted, and only to timeline = its term.
 */
bool
RaftPromotionAllowed(TimeLineID newestTLI)
{
	bool		ok;
	bool		leader;
	uint64		term;

	SpinLockAcquire(&RaftCtl->mutex);
	term = RaftCtl->promote_term;
	leader = RaftCtl->role == RAFT_ROLE_LEADER && term == RaftCtl->term;
	ok = leader && term > newestTLI && term <= PG_UINT32_MAX;
	if (ok)
		RaftCtl->promoted_tli = (TimeLineID) term;
	SpinLockRelease(&RaftCtl->mutex);
	if (ok)
		return true;
	if (leader)
	{
		/*
		 * A timeline at least as new as our term exists already, so we
		 * cannot use the term as timeline: move past it; the worker sees the
		 * term change, steps down, and a later election uses a newer term.
		 */
		ereport(LOG,
				(errmsg("raft: not promoting: timeline %u already exists, term %llu is too old",
						newestTLI, (unsigned long long) term)));
		RaftSetTerm(newestTLI, 0);
	}
	else
		ereport(LOG,
				(errmsg("ignoring promote request: with replication_mode = \"raft\" only the elected leader is promoted")));
	return false;
}

TimeLineID
RaftPromotionTLI(void)
{
	TimeLineID	tli;

	SpinLockAcquire(&RaftCtl->mutex);
	tli = RaftCtl->promoted_tli;
	SpinLockRelease(&RaftCtl->mutex);
	return tli;
}

/* ----------------------------------------------------------------
 *		Replication slots
 * ----------------------------------------------------------------
 */

/* oldest restart_lsn of the named slot, or Invalid */
static XLogRecPtr
slot_restart_lsn(const char *name)
{
	ReplicationSlot *s;
	XLogRecPtr	lsn = InvalidXLogRecPtr;

	LWLockAcquire(ReplicationSlotControlLock, LW_SHARED);
	s = SearchNamedReplicationSlot(name, false);
	if (s != NULL)
	{
		SpinLockAcquire(&s->mutex);
		lsn = s->data.restart_lsn;
		SpinLockRelease(&s->mutex);
	}
	LWLockRelease(ReplicationSlotControlLock);
	return lsn;
}

/* first WAL position still on disk here */
static XLogRecPtr
oldest_wal_lsn(void)
{
	XLogRecPtr	lsn;

	XLogSegNoOffsetToRecPtr(XLogGetLastRemovedSegno() + 1, 0, wal_segment_size,
							lsn);
	return lsn;
}

/* leader: oldest WAL any member's slot still needs */
XLogRecPtr
RaftLeaderRetainLSN(void)
{
	XLogRecPtr	min = InvalidXLogRecPtr;

	for (int i = 0; i < RaftNumMembers(); i++)
	{
		const RaftMember *m = RaftMemberAt(i);
		char		name[NAMEDATALEN];
		XLogRecPtr	lsn;

		if (m->id == raft_node_id)
			continue;
		snprintf(name, sizeof(name), "%s%d", RAFT_NODE_NAME_PREFIX, m->id);
		lsn = slot_restart_lsn(name);
		if (XLogRecPtrIsValid(lsn) && (!XLogRecPtrIsValid(min) || lsn < min))
			min = lsn;
	}
	return min;
}

/* follower: keep WAL from "lsn" on (create or move the retain slot) */
void
RaftUpdateRetainSlot(XLogRecPtr lsn)
{
	if (!XLogRecPtrIsValid(lsn))
		return;
	lsn = Max(lsn, oldest_wal_lsn());
	if (slot_restart_lsn(RAFT_RETAIN_SLOT) == lsn)
		return;
	if (SearchNamedReplicationSlot(RAFT_RETAIN_SLOT, true) == NULL)
		ReplicationSlotCreate(RAFT_RETAIN_SLOT, false, RS_PERSISTENT, false,
							  false, false, false);
	else
		ReplicationSlotAcquire(RAFT_RETAIN_SLOT, true, false);
	SpinLockAcquire(&MyReplicationSlot->mutex);
	MyReplicationSlot->data.restart_lsn = lsn;
	SpinLockRelease(&MyReplicationSlot->mutex);
	ReplicationSlotMarkDirty();
	ReplicationSlotSave();
	ReplicationSlotRelease();
	ReplicationSlotsComputeRequiredLSN();
}

void
RaftDropRetainSlot(void)
{
	if (SearchNamedReplicationSlot(RAFT_RETAIN_SLOT, true) != NULL)
		ReplicationSlotDrop(RAFT_RETAIN_SLOT, true);
}

void
RaftEnsureLeaderSlots(void)
{
	XLogRecPtr	retain = slot_restart_lsn(RAFT_RETAIN_SLOT);

	for (int i = 0; i < RaftNumMembers(); i++)
	{
		const RaftMember *m = RaftMemberAt(i);
		char		name[NAMEDATALEN];

		if (m->id == raft_node_id)
			continue;
		snprintf(name, sizeof(name), "%s%d", RAFT_NODE_NAME_PREFIX, m->id);
		if (SearchNamedReplicationSlot(name, true) != NULL)
			continue;
		ReplicationSlotCreate(name, false, RS_PERSISTENT, false, false, false,
							  false);

		/*
		 * Start from what we kept for the members as a follower, so that one
		 * that is behind can still catch up from us.
		 */
		if (XLogRecPtrIsValid(retain))
		{
			SpinLockAcquire(&MyReplicationSlot->mutex);
			MyReplicationSlot->data.restart_lsn = Max(retain, oldest_wal_lsn());
			SpinLockRelease(&MyReplicationSlot->mutex);
			ReplicationSlotsComputeRequiredLSN();
		}
		else
			ReplicationSlotReserveWal();
		ReplicationSlotMarkDirty();
		ReplicationSlotSave();
		ReplicationSlotRelease();
		ereport(LOG,
				(errmsg("raft: created replication slot \"%s\"", name)));
	}
}

/* follower: drop slots left from an earlier leadership */
void
RaftDropNodeSlots(void)
{
	for (int i = 0; i < RaftNumMembers(); i++)
	{
		const RaftMember *m = RaftMemberAt(i);
		char		name[NAMEDATALEN];
		ReplicationSlot *s;
		bool		active;

		snprintf(name, sizeof(name), "%s%d", RAFT_NODE_NAME_PREFIX, m->id);
		LWLockAcquire(ReplicationSlotControlLock, LW_SHARED);
		s = SearchNamedReplicationSlot(name, false);
		active = s != NULL && s->active_proc != INVALID_PROC_NUMBER;
		LWLockRelease(ReplicationSlotControlLock);
		if (s == NULL || active)
			continue;
		ReplicationSlotDrop(name, true);
		ereport(LOG,
				(errmsg("raft: dropped replication slot \"%s\"", name)));
	}
}

/* ----------------------------------------------------------------
 *		Synchronous replication: a majority of the members
 * ----------------------------------------------------------------
 */
SyncRepConfigData *
RaftSyncRepConfig(void)
{
	static SyncRepConfigData *config = NULL;
	static bool built = false;
	int			need;
	Size		size;
	char	   *p;
	int			n = 0;

	if (!RaftEnabled())
		return NULL;
	if (built)
		return config;
	built = true;

	need = RaftQuorum() - 1;
	if (need <= 0)
		return NULL;
	size = offsetof(SyncRepConfigData, member_names);
	for (int i = 0; i < RaftNumMembers(); i++)
		if (RaftMemberAt(i)->id != raft_node_id)
			size += NAMEDATALEN;
	config = MemoryContextAllocZero(TopMemoryContext, size);
	config->config_size = size;
	config->num_sync = need;
	config->syncrep_method = SYNC_REP_QUORUM;
	p = config->member_names;
	for (int i = 0; i < RaftNumMembers(); i++)
	{
		const RaftMember *m = RaftMemberAt(i);

		if (m->id == raft_node_id)
			continue;
		p += sprintf(p, "%s%d", RAFT_NODE_NAME_PREFIX, m->id) + 1;
		n++;
	}
	config->nmembers = n;
	return config;
}

/* ----------------------------------------------------------------
 *		Rejoin: restart as a standby, rewinding first if needed
 * ----------------------------------------------------------------
 */

/*
 * Ask the postmaster to restart the server as a standby.  "source" is the
 * node to rewind from (0: no rewind).  The request is kept in a file so that
 * it survives the shared memory reset.
 */
void
RaftRequestRejoin(int source, bool clone, const char *reason)
{
	char		tmp[MAXPGPATH];
	FILE	   *f;

	snprintf(tmp, sizeof(tmp), "%s.tmp", RAFT_REJOIN_FILE);
	f = AllocateFile(tmp, "w");
	if (f == NULL)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not create file \"%s\": %m", tmp)));
	fprintf(f, "%d %c\n%s\n", source, clone ? 'c' : 'r', reason);
	if (FreeFile(f) != 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not write file \"%s\": %m", tmp)));
	durable_rename(tmp, RAFT_REJOIN_FILE, ERROR);

	ereport(LOG,
			(errmsg("raft: restarting as a standby: %s", reason)));
	SpinLockAcquire(&RaftCtl->mutex);
	RaftCtl->rejoin_requested = true;
	RaftCtl->rejoin_source = source;
	strlcpy(RaftCtl->rejoin_reason, reason, sizeof(RaftCtl->rejoin_reason));
	SpinLockRelease(&RaftCtl->mutex);
	SendPostmasterSignal(PMSIGNAL_RAFT_REJOIN);
}

/* postmaster */
bool
RaftRejoinRequested(void)
{
	struct stat st;

	return RaftEnabled() && stat(RAFT_REJOIN_FILE, &st) == 0;
}

typedef struct SavedFile
{
	char		name[MAXPGPATH];
	char	   *data;
	size_t		len;
	mode_t		mode;
} SavedFile;

static bool
keep_across_rewind(const char *name)
{
	static const char *const internal[] = {
		"PG_VERSION", "backup_label", "backup_label.old", "tablespace_map",
		"tablespace_map.old", "backup_manifest", RAFT_REJOIN_FILE, NULL
	};

	if (name[0] == '.')
		return false;
	for (int i = 0; internal[i]; i++)
		if (strcmp(name, internal[i]) == 0)
			return false;
	return true;
}

/*
 * The rewind copies the leader's top-level files (configuration, keys) and
 * removes some of ours (postmaster.pid, which we still hold).  Save ours in
 * memory and put them back afterwards.
 */
static SavedFile *
save_top_level_files(int *nfiles)
{
	DIR		   *dir;
	struct dirent *de;
	SavedFile  *files = NULL;
	int			n = 0;
	int			cap = 0;

	dir = AllocateDir(".");
	while ((de = ReadDir(dir, ".")) != NULL)
	{
		struct stat st;
		FILE	   *f;

		if (!keep_across_rewind(de->d_name) ||
			stat(de->d_name, &st) != 0 || !S_ISREG(st.st_mode) ||
			st.st_size > 16 * 1024 * 1024)
			continue;
		if (n == cap)
		{
			cap = cap ? cap * 2 : 16;
			files = files ? repalloc(files, cap * sizeof(SavedFile))
				: palloc(cap * sizeof(SavedFile));
		}
		f = AllocateFile(de->d_name, PG_BINARY_R);
		if (f == NULL)
			continue;
		strlcpy(files[n].name, de->d_name, MAXPGPATH);
		files[n].data = palloc(st.st_size + 1);
		files[n].len = fread(files[n].data, 1, st.st_size, f);
		files[n].mode = st.st_mode & 0777;
		FreeFile(f);
		n++;
	}
	FreeDir(dir);
	*nfiles = n;
	return files;
}

static void
restore_top_level_files(SavedFile *files, int n)
{
	for (int i = 0; i < n; i++)
	{
		FILE	   *f = AllocateFile(files[i].name, PG_BINARY_W);

		if (f == NULL ||
			fwrite(files[i].data, 1, files[i].len, f) != files[i].len)
			ereport(LOG,
					(errcode_for_file_access(),
					 errmsg("could not restore file \"%s\": %m", files[i].name)));
		if (f)
			FreeFile(f);
		(void) chmod(files[i].name, files[i].mode);
		fsync_fname(files[i].name, false);
	}
	fsync_fname(".", true);
}

static void
append_shell_quoted(StringInfo buf, const char *s)
{
#ifndef WIN32
	appendStringInfoChar(buf, '\'');
	for (; *s; s++)
	{
		if (*s == '\'')
			appendStringInfoString(buf, "'\\''");
		else
			appendStringInfoChar(buf, *s);
	}
	appendStringInfoChar(buf, '\'');
#else
	appendStringInfoChar(buf, '"');
	for (; *s; s++)
	{
		if (*s == '"')
			appendStringInfoString(buf, "\\\"");
		else
			appendStringInfoChar(buf, *s);
	}
	appendStringInfoChar(buf, '"');
#endif
}

static char *
tool_command(const char *tool)
{
	char		bindir[MAXPGPATH];
	char		exe[MAXPGPATH];
	StringInfoData cmd;

	strlcpy(bindir, my_exec_path, sizeof(bindir));
	get_parent_directory(bindir);
	snprintf(exe, sizeof(exe), "%s/%s" EXE, bindir, tool);
	initStringInfo(&cmd);
	append_shell_quoted(&cmd, exe);
	return cmd.data;
}

static int
run_command(StringInfo cmd)
{
#ifdef WIN32
	/* cmd.exe strips the outer quotes of the whole command line */
	char	   *wrapped = psprintf("\"%s\"", cmd->data);

	resetStringInfo(cmd);
	appendStringInfoString(cmd, wrapped);
#endif
	fflush(NULL);
	return system(cmd->data);
}

static bool
raft_rewind(int source)
{
	StringInfoData cmd;
	int			rc;

	initStringInfo(&cmd);
	appendStringInfoString(&cmd, tool_command("pg_rewind"));
	appendStringInfoString(&cmd, " --target-pgdata=");
	append_shell_quoted(&cmd, DataDir);
	appendStringInfoString(&cmd, " --source-server=");
	append_shell_quoted(&cmd, RaftNodeConnInfo(source, true));
	ereport(LOG,
			(errmsg("raft: rewinding the data directory from node %d", source)));
	rc = run_command(&cmd);
	if (rc != 0)
	{
		ereport(LOG,
				(errmsg("raft: rewind from node %d failed (%s)",
						source, wait_result_to_str(rc))));
		return false;
	}
	ereport(LOG, (errmsg("raft: rewind finished")));
	return true;
}

/*
 * Replace the data directory with a fresh copy of the leader's (Raft's
 * snapshot install): used when a rewind is impossible, e.g. because the WAL
 * it needs is gone.  The copy goes to a subdirectory first; only once it is
 * complete is the old content removed.
 */
#define RAFT_CLONE_DIR	"raft_clone"

static bool
raft_clone(int source)
{
	StringInfoData cmd;
	int			rc;
	DIR		   *dir;
	struct dirent *de;
	bool		ok = true;

	/* tablespaces would be copied onto their (in use) locations */
	dir = AllocateDir("pg_tblspc");
	while ((de = ReadDir(dir, "pg_tblspc")) != NULL)
	{
		if (strcmp(de->d_name, ".") != 0 && strcmp(de->d_name, "..") != 0)
		{
			FreeDir(dir);
			ereport(LOG,
					(errmsg("raft: cannot copy the data directory from node %d automatically: tablespaces are in use",
							source),
					 errhint("Rebuild this node with pg_basebackup.")));
			return false;
		}
	}
	FreeDir(dir);

	(void) rmtree(RAFT_CLONE_DIR, true);
	initStringInfo(&cmd);
	appendStringInfoString(&cmd, tool_command("pg_basebackup"));
	appendStringInfoString(&cmd, " --pgdata=");
	{
		char	   *target = psprintf("%s/%s", DataDir, RAFT_CLONE_DIR);

		append_shell_quoted(&cmd, target);
	}
	appendStringInfoString(&cmd, " --checkpoint=fast --wal-method=stream --dbname=");
	append_shell_quoted(&cmd, RaftNodeConnInfo(source, true));
	ereport(LOG,
			(errmsg("raft: copying the data directory from node %d", source)));
	rc = run_command(&cmd);
	if (rc != 0)
	{
		ereport(LOG,
				(errmsg("raft: copy from node %d failed (%s)",
						source, wait_result_to_str(rc))));
		(void) rmtree(RAFT_CLONE_DIR, true);
		return false;
	}

	/* swap: remove the old content, move the copy up */
	dir = AllocateDir(".");
	while ((de = ReadDir(dir, ".")) != NULL)
	{
		struct stat st;

		if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0 ||
			strcmp(de->d_name, RAFT_CLONE_DIR) == 0)
			continue;
		if (lstat(de->d_name, &st) != 0)
			continue;
		if (S_ISDIR(st.st_mode))
			ok &= rmtree(de->d_name, true);
		else if (unlink(de->d_name) != 0)
			ok = false;
	}
	FreeDir(dir);
	dir = AllocateDir(RAFT_CLONE_DIR);
	while ((de = ReadDir(dir, RAFT_CLONE_DIR)) != NULL)
	{
		char		from[MAXPGPATH];

		if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0)
			continue;
		snprintf(from, sizeof(from), "%s/%s", RAFT_CLONE_DIR, de->d_name);
		if (rename(from, de->d_name) != 0)
		{
			ereport(LOG,
					(errcode_for_file_access(),
					 errmsg("could not rename \"%s\": %m", from)));
			ok = false;
		}
	}
	FreeDir(dir);
	(void) rmdir(RAFT_CLONE_DIR);
	if (!ok)
	{
		ereport(LOG,
				(errmsg("raft: could not replace the data directory with the copy from node %d",
						source)));
		return false;
	}
	fsync_fname(".", true);
	ereport(LOG, (errmsg("raft: data directory copied from node %d", source)));
	return true;
}

/*
 * Postmaster, after the shutdown that a rejoin request started: rewind from
 * the requested node (or copy it, if asked or if the rewind fails).  The
 * node's own top-level files (configuration, raft.state, ...) are kept.
 */
void
RaftPostmasterRejoin(void)
{
	FILE	   *f;
	int			source = 0;
	char		mode = 'r';
	SavedFile  *saved;
	int			nsaved;
	MemoryContext cxt;
	MemoryContext old;
	bool		ok;

	f = AllocateFile(RAFT_REJOIN_FILE, "r");
	if (f != NULL)
	{
		if (fscanf(f, "%d %c", &source, &mode) < 1)
			source = 0;
		FreeFile(f);
	}
	unlink(RAFT_REJOIN_FILE);
	if (source == 0 || RaftMemberById(source) == NULL)
	{
		ereport(LOG, (errmsg("raft: restarting as a standby")));
		return;
	}

	cxt = AllocSetContextCreate(TopMemoryContext, "raft rejoin",
								ALLOCSET_DEFAULT_SIZES);
	old = MemoryContextSwitchTo(cxt);

	saved = save_top_level_files(&nsaved);
	ok = mode != 'c' && raft_rewind(source);
	if (!ok)
		ok = raft_clone(source);
	restore_top_level_files(saved, nsaved);
	if (!ok)
		ereport(LOG,
				(errmsg("raft: could not resynchronize with node %d; starting as a standby anyway",
						source)));

	MemoryContextSwitchTo(old);
	MemoryContextDelete(cxt);
}

/* ----------------------------------------------------------------
 *		Worker
 * ----------------------------------------------------------------
 */
void
RaftRegisterWorker(void)
{
	BackgroundWorker bgw;

	if (!RaftEnabled())
		return;
	if (raft_node_id == 0 || RaftMemberById(raft_node_id) == NULL)
		ereport(FATAL,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("\"raft_node_id\" must be the id of one of the \"raft_members\"")));
	if (!XLogHintBitIsNeeded())
		ereport(WARNING,
				(errmsg("replication_mode = \"raft\" needs data checksums or \"wal_log_hints\" to rejoin a node automatically")));
	if (!EnableHotStandby)
		ereport(FATAL,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("replication_mode = \"raft\" requires \"hot_standby\"")));

	memset(&bgw, 0, sizeof(bgw));
	bgw.bgw_flags = BGWORKER_SHMEM_ACCESS;
	bgw.bgw_start_time = BgWorkerStart_PostmasterStart;
	bgw.bgw_restart_time = 1;
	strlcpy(bgw.bgw_library_name, "postgres", BGW_MAXLEN);
	strlcpy(bgw.bgw_function_name, "RaftWorkerMain", BGW_MAXLEN);
	strlcpy(bgw.bgw_name, "raft worker", BGW_MAXLEN);
	strlcpy(bgw.bgw_type, "raft worker", BGW_MAXLEN);
	RegisterBackgroundWorker(&bgw);
}

/* The worker needs libpq, so it lives in the pg_raft module. */
void
RaftWorkerMain(Datum main_arg)
{
	void		(*fn) (Datum);

	fn = (void (*) (Datum))
		load_external_function("pg_raft", "pg_raft_worker_main", true, NULL);
	fn(main_arg);
	proc_exit(0);
}

void
RaftWakeWorker(void)
{
	ProcNumber	p;

	if (RaftCtl == NULL)
		return;
	SpinLockAcquire(&RaftCtl->mutex);
	p = RaftCtl->worker_procno;
	SpinLockRelease(&RaftCtl->mutex);
	if (p != INVALID_PROC_NUMBER)
		SetLatch(&GetPGProcByNumber(p)->procLatch);
}
