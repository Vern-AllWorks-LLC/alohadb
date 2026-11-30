/*-------------------------------------------------------------------------
 *
 * restapi_realtime_send.c
 *	  realtime.send(payload, event, topic, private): broadcast to Realtime
 *	  channels from SQL (functions, triggers), delivered by the pg_restapi
 *	  worker.
 *
 *	  Like NOTIFY, messages are transactional: they are collected in the
 *	  calling backend and only handed over when the transaction commits
 *	  (dropped on abort, including the abort of the subtransaction that
 *	  sent them).  The hand-over is a byte ring in a named DSM segment
 *	  (dsm_registry), protected by an LWLock; the writer sets the worker's
 *	  latch, so delivery needs no polling and no wal_level = logical.  When
 *	  the ring is full (worker stopped or far behind) live delivery is
 *	  dropped and counted.
 *
 *	  Each message is also inserted into realtime.messages (in the calling
 *	  transaction; the function is SECURITY DEFINER), where private channels
 *	  find it for broadcast replay; the stored row's id is the meta.id of
 *	  the live broadcast too.
 *
 * Copyright (c) 2026, AlohaDB
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_realtime_send.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xact.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/dsm_registry.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/procnumber.h"
#include "storage/ipc.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"

#include "pg_restapi.h"
#include "restapi_realtime.h"

PG_FUNCTION_INFO_V1(pg_restapi_realtime_send);

#define RT_RING_SIZE		(4 * 1024 * 1024)
#define RT_SEND_MAX			(RT_RING_SIZE / 8)

typedef struct RtRing
{
	LWLock		lock;
	int			tranche_id;
	ProcNumber	worker;			/* INVALID_PROC_NUMBER when not running */
	uint64		head;			/* next write offset (monotonic) */
	uint64		tail;			/* next read offset (monotonic) */
	uint64		dropped;
	char		data[RT_RING_SIZE];
} RtRing;

/* record: uint32 length of the rest, uint8 private, uint16 topic len,
 * uint16 event len, message id (UUID text, 36 bytes), topic, event,
 * payload (JSON text) */
#define RT_ID_LEN	36
#define RT_REC_HDR	(4 + 1 + 2 + 2 + RT_ID_LEN)

static RtRing *rt_ring = NULL;

static void
rt_ring_init(void *ptr)
{
	RtRing	   *r = (RtRing *) ptr;

	r->tranche_id = LWLockNewTrancheId();
	LWLockInitialize(&r->lock, r->tranche_id);
	r->worker = INVALID_PROC_NUMBER;
	r->head = r->tail = r->dropped = 0;
}

static RtRing *
rt_ring_attach(void)
{
	bool		found;

	if (rt_ring == NULL)
	{
		rt_ring = GetNamedDSMSegment("pg_restapi_realtime_send", sizeof(RtRing),
									 rt_ring_init, &found);
		LWLockRegisterTranche(rt_ring->tranche_id, "pg_restapi_realtime_send");
	}
	return rt_ring;
}

static void
ring_write(RtRing *r, const char *src, size_t len)
{
	size_t		off = r->head % RT_RING_SIZE;
	size_t		first = Min(len, RT_RING_SIZE - off);

	memcpy(r->data + off, src, first);
	if (first < len)
		memcpy(r->data, src + first, len - first);
	r->head += len;
}

static void
ring_read(RtRing *r, uint64 pos, char *dst, size_t len)
{
	size_t		off = pos % RT_RING_SIZE;
	size_t		first = Min(len, RT_RING_SIZE - off);

	memcpy(dst, r->data + off, first);
	if (first < len)
		memcpy(dst + first, r->data, len - first);
}

/* ----------------------------------------------------------------
 * Sender side (any backend)
 * ---------------------------------------------------------------- */

typedef struct RtPending
{
	int			level;			/* subtransaction nesting level */
	char	   *rec;			/* encoded record */
	uint32		len;
} RtPending;

static List *rt_pending = NIL;	/* in TopTransactionContext */
static bool rt_callbacks_registered = false;

static void
rt_flush_pending(void)
{
	RtRing	   *r = rt_ring;
	ListCell   *lc;
	ProcNumber	worker;

	if (r == NULL || rt_pending == NIL)
		return;
	LWLockAcquire(&r->lock, LW_EXCLUSIVE);
	foreach(lc, rt_pending)
	{
		RtPending  *p = lfirst(lc);

		if (r->worker == INVALID_PROC_NUMBER ||
			r->head - r->tail + p->len > RT_RING_SIZE)
			r->dropped++;
		else
			ring_write(r, p->rec, p->len);
	}
	worker = r->worker;
	LWLockRelease(&r->lock);
	if (worker != INVALID_PROC_NUMBER)
		SetLatch(&GetPGProcByNumber(worker)->procLatch);
}

static void
rt_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_PREPARE:
			if (rt_pending != NIL)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("cannot PREPARE a transaction that has called realtime.send()")));
			break;
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PARALLEL_COMMIT:
			rt_flush_pending();
			rt_pending = NIL;
			break;
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
		case XACT_EVENT_PREPARE:
			rt_pending = NIL;
			break;
		default:
			break;
	}
}

static void
rt_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
					SubTransactionId parentSubid, void *arg)
{
	int			level = GetCurrentTransactionNestLevel();
	ListCell   *lc;

	if (event == SUBXACT_EVENT_ABORT_SUB)
	{
		foreach(lc, rt_pending)
		{
			RtPending  *p = lfirst(lc);

			if (p->level >= level)
				rt_pending = foreach_delete_current(rt_pending, lc);
		}
	}
	else if (event == SUBXACT_EVENT_COMMIT_SUB)
	{
		foreach(lc, rt_pending)
		{
			RtPending  *p = lfirst(lc);

			if (p->level >= level)
				p->level = level - 1;
		}
	}
}

Datum
pg_restapi_realtime_send(PG_FUNCTION_ARGS)
{
	Jsonb	   *payload = NULL;
	char	   *ptext;
	char	   *event;
	char	   *topic;
	bool		is_private = PG_ARGISNULL(3) ? true : PG_GETARG_BOOL(3);
	size_t		tlen,
				elen,
				plen;
	uint32		total;
	RtPending  *p;
	MemoryContext old;
	char	   *rec;
	char		id[RT_ID_LEN + 1];

	if (PG_ARGISNULL(1) || PG_ARGISNULL(2))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("realtime.send(): event and topic must not be null")));
	if (PG_ARGISNULL(0))
		ptext = "null";
	else
	{
		payload = PG_GETARG_JSONB_P(0);
		ptext = JsonbToCString(NULL, &payload->root, VARSIZE(payload));
	}
	event = text_to_cstring(PG_GETARG_TEXT_PP(1));
	topic = text_to_cstring(PG_GETARG_TEXT_PP(2));
	tlen = strlen(topic);
	elen = strlen(event);
	plen = strlen(ptext);
	if (tlen == 0 || tlen + 9 > RT_TOPIC_MAX)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("realtime.send(): topic must have 1 to %d bytes", RT_TOPIC_MAX - 9)));
	if (elen > RT_EVENT_MAX)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("realtime.send(): event must have at most %d bytes", RT_EVENT_MAX)));
	if (RT_REC_HDR + tlen + elen + plen > RT_SEND_MAX)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("realtime.send(): message too large (at most %d bytes)", RT_SEND_MAX)));

	/* store it for replay (as the function owner: SECURITY DEFINER) */
	rt_make_uuid(id);
	{
		Oid			types[5] = {UUIDOID, TEXTOID, TEXTOID, JSONBOID, BOOLOID};
		Datum		vals[5];
		char		nulls[5] = {' ', ' ', ' ', ' ', ' '};

		vals[0] = DirectFunctionCall1(uuid_in, CStringGetDatum(id));
		vals[1] = PointerGetDatum(PG_GETARG_TEXT_PP(2));
		vals[2] = PointerGetDatum(PG_GETARG_TEXT_PP(1));
		if (PG_ARGISNULL(0))
		{
			vals[3] = (Datum) 0;
			nulls[3] = 'n';
		}
		else
			vals[3] = PointerGetDatum(payload);
		vals[4] = BoolGetDatum(is_private);
		SPI_connect();
		if (SPI_execute_with_args("INSERT INTO realtime.messages (id, topic, extension, event, payload, private) "
								  "VALUES ($1, $2, 'broadcast', $3, $4, $5)",
								  5, types, vals, nulls, false, 0) != SPI_OK_INSERT)
			elog(ERROR, "could not store the message in realtime.messages");
		SPI_finish();
	}

	(void) rt_ring_attach();
	if (!rt_callbacks_registered)
	{
		RegisterXactCallback(rt_xact_callback, NULL);
		RegisterSubXactCallback(rt_subxact_callback, NULL);
		rt_callbacks_registered = true;
	}

	old = MemoryContextSwitchTo(TopTransactionContext);
	total = RT_REC_HDR + tlen + elen + plen;
	rec = palloc(total);
	{
		uint32		rest = total - 4;
		uint16		t16 = (uint16) tlen;
		uint16		e16 = (uint16) elen;

		memcpy(rec, &rest, 4);
		rec[4] = is_private ? 1 : 0;
		memcpy(rec + 5, &t16, 2);
		memcpy(rec + 7, &e16, 2);
		memcpy(rec + 9, id, RT_ID_LEN);
		memcpy(rec + RT_REC_HDR, topic, tlen);
		memcpy(rec + RT_REC_HDR + tlen, event, elen);
		memcpy(rec + RT_REC_HDR + tlen + elen, ptext, plen);
	}
	p = palloc(sizeof(RtPending));
	p->level = GetCurrentTransactionNestLevel();
	p->rec = rec;
	p->len = total;
	rt_pending = lappend(rt_pending, p);
	MemoryContextSwitchTo(old);

	PG_RETURN_VOID();
}

/* ----------------------------------------------------------------
 * Worker side
 * ---------------------------------------------------------------- */

static void
rt_worker_detach(int code, Datum arg)
{
	if (rt_ring)
	{
		LWLockAcquire(&rt_ring->lock, LW_EXCLUSIVE);
		if (rt_ring->worker == MyProcNumber)
			rt_ring->worker = INVALID_PROC_NUMBER;
		LWLockRelease(&rt_ring->lock);
	}
}

void
rt_send_worker_attach(void)
{
	RtRing	   *r = rt_ring_attach();

	LWLockAcquire(&r->lock, LW_EXCLUSIVE);
	r->worker = MyProcNumber;
	r->tail = r->head;			/* nobody was listening for older messages */
	LWLockRelease(&r->lock);
	before_shmem_exit(rt_worker_detach, (Datum) 0);
}

void
rt_send_worker_drain(void)
{
	RtRing	   *r = rt_ring;
	uint64		head,
				tail;
	char	   *buf;
	size_t		len;
	size_t		off = 0;

	if (r == NULL)
		return;
	/* unlocked peek: head only grows; a stale value is caught next round */
	if (r->head == r->tail)
		return;

	LWLockAcquire(&r->lock, LW_EXCLUSIVE);
	head = r->head;
	tail = r->tail;
	len = head - tail;
	buf = palloc(len);
	ring_read(r, tail, buf, len);
	r->tail = head;
	LWLockRelease(&r->lock);

	while (off + RT_REC_HDR <= len)
	{
		uint32		rest;
		uint16		tl,
					el;
		bool		is_private;
		char	   *topic,
				   *event,
				   *payload;
		char		id[RT_ID_LEN + 1];
		size_t		plen;

		memcpy(&rest, buf + off, 4);
		if (off + 4 + rest > len || rest < RT_REC_HDR - 4)
			break;				/* cannot happen */
		is_private = buf[off + 4] != 0;
		memcpy(&tl, buf + off + 5, 2);
		memcpy(&el, buf + off + 7, 2);
		if ((size_t) tl + el > rest - (RT_REC_HDR - 4))
			break;
		plen = rest - (RT_REC_HDR - 4) - tl - el;
		topic = pnstrdup(buf + off + RT_REC_HDR, tl);
		event = pnstrdup(buf + off + RT_REC_HDR + tl, el);
		payload = pnstrdup(buf + off + RT_REC_HDR + tl + el, plen);
		memcpy(id, buf + off + 9, RT_ID_LEN);
		id[RT_ID_LEN] = '\0';
		rt_deliver_server_broadcast(topic, is_private, event, payload, id);
		pfree(topic);
		pfree(event);
		pfree(payload);
		off += 4 + rest;
	}
	pfree(buf);
}
