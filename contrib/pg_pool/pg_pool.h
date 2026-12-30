/*-------------------------------------------------------------------------
 *
 * pg_pool.h
 *	  Shared declarations for the pg_pool extension.
 *
 *	  pg_pool runs a connection proxy in a background worker.  Clients
 *	  connect to pg_pool.port and authenticate against the server's own
 *	  pg_hba.conf and role passwords; their queries run on a small number
 *	  of server connections that are shared per database and role, either
 *	  for a whole session or for one transaction at a time.
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * contrib/pg_pool/pg_pool.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef ALOHADB_POOL_H
#define ALOHADB_POOL_H

#include "postgres.h"
#include "fmgr.h"
#include "storage/lwlock.h"

/* Pools shown by pool_status() */
#define POOL_MAX_POOLS		64

/* Maximum length (including NUL) of a pool name, "database/role" */
#define POOL_MAX_NAME_LEN	128

/* Pool modes */
#define POOL_MODE_SESSION		0
#define POOL_MODE_TRANSACTION	1

/*
 * Per-pool statistics in shared memory.  The proxy owns every field except
 * total_served, which pool_reset() may also clear; the proxy adds to it.
 */
typedef struct PoolEntry
{
	char		name[POOL_MAX_NAME_LEN];	/* empty when the slot is free */
	int			active;			/* server connections serving a client */
	int			idle;			/* server connections waiting in the pool */
	int			waiting;		/* clients waiting for a server connection */
	int			clients;		/* clients connected to this pool */
	int64		total_served;	/* transactions (or sessions) served */
	int			pool_size;
} PoolEntry;

typedef struct PoolSharedState
{
	LWLock	   *lock;
	int			num_pools;		/* slots in use are below this index */
	PoolEntry	pools[POOL_MAX_POOLS];
	int			pool_port;
	int			pool_size;
	bool		running;		/* the proxy is accepting connections */
	int			clients;		/* client connections, all pools */
	int			servers;		/* server connections, all pools */
} PoolSharedState;

/* Settings (pg_pool.c) */
extern int	pool_port_guc;
extern int	pool_size_guc;
extern int	pool_mode_guc;
extern int	pool_max_clients_guc;
extern int	pool_idle_timeout_guc;
extern int	pool_wait_timeout_guc;
extern bool pool_tls_guc;
extern char *pool_listen_addresses_guc;
extern char *pool_server_host_guc;

extern PoolSharedState *pool_shared;

/* The proxy (pool_proxy.c) */
extern void pool_proxy_run(void);

/* Background worker entry point (exported for postmaster) */
extern PGDLLEXPORT void pool_main(Datum main_arg);

/* SQL-callable functions */
extern Datum pool_status(PG_FUNCTION_ARGS);
extern Datum pool_reset(PG_FUNCTION_ARGS);
extern Datum pool_settings(PG_FUNCTION_ARGS);

#endif							/* ALOHADB_POOL_H */
