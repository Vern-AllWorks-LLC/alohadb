/*-------------------------------------------------------------------------
 *
 * raft.h
 *	  Raft consensus for WAL streaming replication.
 *
 * With replication_mode = 'raft', the nodes listed in raft_members elect a
 * leader with the Raft protocol.  The leader is the only primary; every other
 * node is a hot standby that streams WAL from it.  The WAL is the Raft log:
 * the "term" of a WAL position is its timeline ID (a leader elected in term T
 * promotes to timeline T), and a commit is acknowledged only after a majority
 * of the nodes have flushed it (quorum synchronous replication).  A node whose
 * WAL diverged from the leader's history, or a leader that lost its majority,
 * restarts itself as a standby, rewinding its data directory first when
 * needed.
 *
 * The election and heartbeat traffic is carried by the RAFT_RPC replication
 * command; the per-node worker that sends it lives in the pg_raft module
 * (it needs libpq).  This file declares the core side: shared state, the
 * persistent term/vote, the RPC handler, and the hooks used by recovery,
 * synchronous replication and the postmaster.
 *
 * Portions Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * src/include/replication/raft.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef _RAFT_H
#define _RAFT_H

#include "access/xlogdefs.h"
#include "datatype/timestamp.h"
#include "replication/syncrep.h"
#include "storage/lwlock.h"
#include "storage/procnumber.h"
#include "storage/spin.h"
#include "utils/guc.h"

#define RAFT_MAX_NODES			9
#define RAFT_MAX_HOST_LEN		256

/* term and vote, in the data directory (not copied by base backups) */
#define RAFT_STATE_FILE			"raft.state"

/* physical replication slot (and application_name) of each node */
#define RAFT_NODE_NAME_PREFIX	"raft_node_"

/*
 * On followers: keeps the WAL that the members still need (per the leader),
 * so that whichever node is elected next can still serve it.
 */
#define RAFT_RETAIN_SLOT		"raft_retain"

typedef enum ReplicationMode
{
	REPLICATION_MODE_STREAMING = 0,
	REPLICATION_MODE_RAFT
} ReplicationMode;

typedef enum RaftRole
{
	RAFT_ROLE_FOLLOWER = 0,
	RAFT_ROLE_CANDIDATE,
	RAFT_ROLE_LEADER
} RaftRole;

typedef struct RaftMember
{
	int			id;
	char		host[RAFT_MAX_HOST_LEN];
	int			port;
} RaftMember;

/* What the worker last learned about a peer (for monitoring) */
typedef struct RaftPeerStatus
{
	TimestampTz last_contact;	/* last successful RPC reply */
	TimeLineID	tli;			/* peer's last WAL position, as reported */
	XLogRecPtr	lsn;
	bool		reachable;
	char		last_error[128];
} RaftPeerStatus;

typedef struct RaftShared
{
	/*
	 * "lock" serializes changes of term/voted_for together with the write of
	 * the state file; "mutex" protects every field for short reads/writes.
	 */
	LWLock		lock;
	slock_t		mutex;

	uint64		term;			/* persistent */
	int			voted_for;		/* persistent; 0 = none */

	RaftRole	role;
	int			leader_id;		/* 0 = unknown */
	uint64		leader_gen;		/* bumped when leader_id changes */
	TimestampTz leader_contact; /* last heartbeat from a valid leader */
	TimestampTz started_at;

	/* set by the heartbeat handler, acted on by the worker */
	bool		diverged;		/* our WAL is not on the leader's history */
	bool		stale_primary;	/* we are a primary but another node leads */

	/* oldest WAL some member still needs, from the leader's heartbeats */
	XLogRecPtr	retain_lsn;
	XLogRecPtr	leader_lsn;		/* the leader's flushed WAL, ditto */

	/* leader: the term we won and promote to (timeline = term) */
	uint64		promote_term;
	TimeLineID	promoted_tli;	/* set by the startup process */

	/* rejoin request for the postmaster */
	bool		rejoin_requested;
	int			rejoin_source;	/* node to rewind from, 0 = none */
	char		rejoin_reason[128];

	ProcNumber	worker_procno;	/* to wake the worker, or INVALID */
	pid_t		worker_pid;

	RaftPeerStatus peers[RAFT_MAX_NODES];	/* by position in raft_members */
} RaftShared;

extern PGDLLIMPORT RaftShared *RaftCtl;

/* GUCs */
extern PGDLLIMPORT int replication_mode;
extern PGDLLIMPORT int raft_node_id;
extern PGDLLIMPORT char *raft_members;
extern PGDLLIMPORT char *raft_conninfo;
extern PGDLLIMPORT int raft_election_timeout_ms;
extern PGDLLIMPORT int raft_heartbeat_interval_ms;

#define RaftEnabled() (replication_mode == REPLICATION_MODE_RAFT)

/* membership (from raft_members) */
extern int	RaftNumMembers(void);
extern const RaftMember *RaftMemberAt(int index);
extern const RaftMember *RaftMemberById(int id);
extern int	RaftMemberIndex(int id);
extern int	RaftQuorum(void);
extern char *RaftNodeConnInfo(int id, bool for_rewind);

/* persistent state */
extern void RaftSetTerm(uint64 term, int voted_for);
extern bool RaftStartElection(uint64 *term);

/* WAL position as a Raft log position */
extern void RaftGetLastLog(TimeLineID *tli, XLogRecPtr *lsn);
extern int	RaftLogCompare(TimeLineID tli1, XLogRecPtr lsn1,
						   TimeLineID tli2, XLogRecPtr lsn2);
extern char *RaftHistoryString(void);
extern bool RaftDivergedFrom(const char *history, TimeLineID tli,
							 XLogRecPtr lsn);

/* RPC handler (walsender, RAFT_RPC command) */
extern char *RaftHandleRpc(const char *request);
extern void RaftSetLeaderHint(int leader);

/* recovery hooks */
extern char *RaftLeaderConnInfo(void);
extern const char *RaftSlotName(void);
extern void RaftCheckLeaderChange(void);
extern bool RaftPromotionAllowed(TimeLineID newestTLI);
extern TimeLineID RaftPromotionTLI(void);

/* leader-side replication slots */
extern void RaftEnsureLeaderSlots(void);
extern void RaftDropNodeSlots(void);
extern XLogRecPtr RaftLeaderRetainLSN(void);
extern void RaftUpdateRetainSlot(XLogRecPtr lsn);
extern void RaftDropRetainSlot(void);

/* synchronous replication: quorum of the members */
extern SyncRepConfigData *RaftSyncRepConfig(void);

/* restart as a standby */
extern void RaftRequestRejoin(int source, bool clone, const char *reason);
extern bool RaftRejoinRequested(void);
extern void RaftPostmasterRejoin(void);

/* worker */
extern void RaftRegisterWorker(void);
pg_noreturn extern void RaftWorkerMain(Datum main_arg);
extern void RaftWakeWorker(void);

/* GUC hooks */
extern bool RaftCheckMembersGUC(char **newval, void **extra, GucSource source);
extern void RaftAssignMembersGUC(const char *newval, void *extra);

#endif							/* _RAFT_H */
