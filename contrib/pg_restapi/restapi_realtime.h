/*-------------------------------------------------------------------------
 *
 * restapi_realtime.h
 *	  Realtime WebSocket endpoint of pg_restapi:
 *	  declarations shared by restapi_ws.c (WebSocket connections),
 *	  restapi_realtime.c (Phoenix channels, broadcast, presence),
 *	  restapi_realtime_cdc.c (postgres_changes) and restapi_realtime_send.c
 *	  (realtime.send() from SQL).
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * contrib/pg_restapi/restapi_realtime.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef RESTAPI_REALTIME_H
#define RESTAPI_REALTIME_H

#include "lib/ilist.h"
#include "nodes/pg_list.h"
#include "lib/stringinfo.h"
#include "utils/timestamp.h"

#include "pg_restapi.h"

#define RT_TOPIC_MAX		1000	/* bytes of a channel topic */
#define RT_EVENT_MAX		255		/* bytes of a broadcast event name */

/* ----------------------------------------------------------------
 * GUCs (restapi_realtime.c)
 * ---------------------------------------------------------------- */
extern bool rt_enabled;
extern char *rt_publication;
extern char *rt_slot_prefix;
extern int	rt_poll_interval_ms;
extern int	rt_max_message_kb;
extern int	rt_max_buffer_kb;
extern int	rt_max_channels;
extern int	rt_heartbeat_timeout_s;
extern int	rt_max_changes_per_poll;
extern int	rt_max_record_kb;
extern int	rt_slot_idle_s;
extern int	rt_max_events_per_second;
extern int	rt_message_retention_s;
extern bool rt_compression;

#define RT_REPLAY_MAX	25		/* messages replayed per join, at most */
#define RT_COMPRESS_MIN	128		/* smaller messages are sent uncompressed */

/* ----------------------------------------------------------------
 * WebSocket connections (restapi_ws.c)
 * ---------------------------------------------------------------- */
typedef struct RestApiWs RestApiWs;

/* queue a data frame; false if the connection is closing or was dropped
 * because its write buffer is full (slow consumer) */
extern bool restapi_ws_send(RestApiWs *ws, uint8 opcode, const char *data, size_t len);
/* start the close handshake */
extern void restapi_ws_close(RestApiWs *ws, int code, const char *reason);
/* drop the connection without a close handshake */
extern void restapi_ws_kill(RestApiWs *ws, int elevel, const char *why);
extern TimestampTz restapi_ws_last_recv(RestApiWs *ws);
extern bool restapi_ws_alive(RestApiWs *ws);

/* ----------------------------------------------------------------
 * Phoenix channels (restapi_realtime.c)
 * ---------------------------------------------------------------- */
typedef struct RtClient RtClient;
typedef struct RtTopic RtTopic;

typedef struct RtChannel
{
	dlist_node	client_node;	/* in RtClient.channels */
	dlist_node	topic_node;		/* in RtTopic.channels */
	RtClient   *client;
	RtTopic    *topic_ent;
	MemoryContext cxt;
	char	   *topic;			/* wire topic, e.g. "realtime:room1" */
	const char *subtopic;		/* topic without "realtime:" */
	char	   *join_ref;
	bool		is_private;
	bool		bc_self;
	bool		bc_ack;
	bool		presence_enabled;
	/* private channels: what realtime.messages RLS allows */
	bool		can_read_broadcast;
	bool		can_read_presence;
	bool		can_write_broadcast;
	bool		can_write_presence;
	/* identity: role and JWT claims the channel acts as */
	char	   *role;
	char	   *claims;			/* JSON text, "{}" without a JWT */
	char	   *ident;			/* role + '\n' + claims (grouping key) */
	int64		token_exp;		/* "exp" claim (Unix seconds), 0 if none */
	/* presence */
	char	   *presence_key;
	char	   *presence_meta;	/* tracked meta (JSON object with phx_ref) */
	/* postgres_changes */
	List	   *pg_subs;		/* RtPgSub * */
	bool		pg_ready_sent;	/* "Subscribed to PostgreSQL" sent */
	/* broadcast replay requested at join (config.broadcast.replay) */
	bool		replication_ready;	/* config.broadcast.replication_ready */
	bool		replay;
	double		replay_since_ms;	/* Unix epoch, milliseconds */
	int			replay_limit;
	List	   *replay_msgs;	/* broadcast payloads (JSON text) to push */
} RtChannel;

extern void rt_channel_push(RtChannel *ch, const char *event, const char *payload);
extern void rt_channel_system(RtChannel *ch, const char *extension,
							  const char *status, const char *message);
extern long rt_now_unix(void);

/* called by restapi_ws.c */
extern RtClient *rt_client_open(RestApiWs *ws, const char *query);
extern bool rt_client_message(RtClient *c, char *data, size_t len, bool binary);
extern void rt_client_closed(RtClient *c);

/* broadcast from realtime.send() (restapi_realtime_send.c -> worker) */
extern void rt_deliver_server_broadcast(const char *topic, bool is_private,
										const char *event, const char *payload,
										const char *id);
/* random version 4 UUID as text (37 bytes with the terminator) */
extern void rt_make_uuid(char *out);

/* ----------------------------------------------------------------
 * postgres_changes (restapi_realtime_cdc.c)
 * ---------------------------------------------------------------- */
#define RT_EV_INSERT	0x01
#define RT_EV_UPDATE	0x02
#define RT_EV_DELETE	0x04
#define RT_EV_TRUNCATE	0x08

typedef struct RtPgSub
{
	dlist_node	node;			/* in the global subscription list */
	RtChannel  *ch;
	uint32		id;
	int			events;			/* RT_EV_* mask */
	char	   *schema;			/* NULL = any */
	char	   *table;			/* NULL = any */
	char	   *filter_sql;		/* compiled filter (alias = table name), or NULL */
	List	   *filter_cols;	/* column names used by the filter */
	List	   *select_cols;	/* "select": columns to send, NIL = all */
} RtPgSub;

/* validate one postgres_changes config entry as the channel's role
 * (needs a transaction and SPI); returns NULL or an error message */
extern char *rt_cdc_prepare_sub(RtChannel *ch, RtPgSub *sub, const char *event,
								const char *schema, const char *table,
								const char *filter, List *select_cols);
extern void rt_cdc_add_sub(RtPgSub *sub);
extern void rt_cdc_remove_sub(RtPgSub *sub);
extern void rt_cdc_channel_joined(RtChannel *ch);
extern long rt_cdc_tick(void);
extern bool rt_cdc_available(const char **why);

/* ----------------------------------------------------------------
 * realtime.send() queue (restapi_realtime_send.c)
 * ---------------------------------------------------------------- */
extern void rt_send_worker_attach(void);
extern void rt_send_worker_drain(void);

/* ----------------------------------------------------------------
 * Broadcast replay and stored messages (restapi_realtime_replay.c)
 * ---------------------------------------------------------------- */
/* inside the join transaction: fill ch->replay_msgs (as the channel's role) */
extern void rt_replay_fetch(RtChannel *ch);
/* store a client broadcast sent with "persist"; NULL or an error message,
 * *id receives the stored message id */
extern char *rt_store_client_message(RtChannel *ch, const char *event,
									 const char *payload, int64 ttl_s, char *id);
/* periodic retention cleanup (called about once a second) */
extern void rt_messages_housekeeping(TimestampTz now);

/* ----------------------------------------------------------------
 * helpers
 * ---------------------------------------------------------------- */
/* run fn(arg) in its own transaction with SPI; false (logged) on error */
extern bool rt_run_in_xact(void (*fn) (void *arg), void *arg, const char *what);
extern void rt_set_identity(const char *role, const char *claims);
/* run probe(arg) in a subtransaction that is always rolled back */
extern bool rt_subxact_probe(void (*probe) (void *arg), void *arg, char **errmsg);
extern bool rt_channel_alive(RtChannel *ch);

#endif							/* RESTAPI_REALTIME_H */
