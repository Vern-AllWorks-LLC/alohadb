/*-------------------------------------------------------------------------
 *
 * pg_pool.c
 *	  Settings, shared memory, background worker and SQL functions of the
 *	  pg_pool extension.  The proxy itself is in pool_proxy.c.
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_pool/pg_pool.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "funcapi.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/tuplestore.h"

#include "pg_pool.h"

PG_MODULE_MAGIC_EXT(
					.name = "pg_pool",
					.version = "1.2"
);

PG_FUNCTION_INFO_V1(pool_status);
PG_FUNCTION_INFO_V1(pool_reset);
PG_FUNCTION_INFO_V1(pool_settings);

/* ---------------------------------------------------------------- settings */

int			pool_port_guc = 6432;
int			pool_size_guc = 20;
int			pool_mode_guc = POOL_MODE_TRANSACTION;
int			pool_max_clients_guc = 1000;
int			pool_idle_timeout_guc = 600;
int			pool_wait_timeout_guc = 120;
bool		pool_tls_guc = true;
char	   *pool_listen_addresses_guc = NULL;
char	   *pool_server_host_guc = NULL;

static const struct config_enum_entry pool_mode_options[] = {
	{"session", POOL_MODE_SESSION, false},
	{"transaction", POOL_MODE_TRANSACTION, false},
	{NULL, 0, false}
};

PoolSharedState *pool_shared = NULL;

static shmem_request_hook_type prev_shmem_request_hook = NULL;
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;

static void
pool_shmem_request(void)
{
	if (prev_shmem_request_hook)
		prev_shmem_request_hook();
	RequestAddinShmemSpace(MAXALIGN(sizeof(PoolSharedState)));
	RequestNamedLWLockTranche("pg_pool", 1);
}

static void
pool_shmem_startup(void)
{
	bool		found;

	if (prev_shmem_startup_hook)
		prev_shmem_startup_hook();

	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	pool_shared = ShmemInitStruct("pg_pool", sizeof(PoolSharedState), &found);
	if (!found)
	{
		memset(pool_shared, 0, sizeof(PoolSharedState));
		pool_shared->lock = &(GetNamedLWLockTranche("pg_pool"))->lock;
		pool_shared->pool_port = pool_port_guc;
		pool_shared->pool_size = pool_size_guc;
	}
	LWLockRelease(AddinShmemInitLock);
}

/* ------------------------------------------------------- background worker */

void
pool_main(Datum main_arg)
{
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	/* shared catalogs only: role passwords and pg_hba.conf role checks */
	BackgroundWorkerInitializeConnection(NULL, NULL, 0);

	pool_proxy_run();
}

void
_PG_init(void)
{
	BackgroundWorker worker;

	if (!process_shared_preload_libraries_in_progress)
		return;

	DefineCustomIntVariable("pg_pool.port",
							"TCP port the connection pooler listens on.",
							"A Unix socket for the same port number is created in the first of unix_socket_directories.",
							&pool_port_guc,
							6432, 1, 65535,
							PGC_SIGHUP, 0,
							NULL, NULL, NULL);
	DefineCustomStringVariable("pg_pool.listen_addresses",
							   "Addresses the connection pooler listens on.",
							   "Empty means the same as listen_addresses.",
							   &pool_listen_addresses_guc,
							   "",
							   PGC_SIGHUP, GUC_LIST_INPUT,
							   NULL, NULL, NULL);
	DefineCustomIntVariable("pg_pool.size",
							"Maximum number of server connections per pool (database and role).",
							NULL,
							&pool_size_guc,
							20, 1, 10000,
							PGC_SIGHUP, 0,
							NULL, NULL, NULL);
	DefineCustomEnumVariable("pg_pool.mode",
							 "When a client gives its server connection back: after each transaction or at disconnect.",
							 NULL,
							 &pool_mode_guc,
							 POOL_MODE_TRANSACTION,
							 pool_mode_options,
							 PGC_SIGHUP, 0,
							 NULL, NULL, NULL);
	DefineCustomIntVariable("pg_pool.max_client_connections",
							"Maximum number of client connections to the pooler.",
							NULL,
							&pool_max_clients_guc,
							1000, 1, 100000,
							PGC_SIGHUP, 0,
							NULL, NULL, NULL);
	DefineCustomIntVariable("pg_pool.idle_timeout",
							"Close server connections that have been idle in the pool this long.",
							"0 keeps them open.",
							&pool_idle_timeout_guc,
							600, 0, INT_MAX / 1000,
							PGC_SIGHUP, GUC_UNIT_S,
							NULL, NULL, NULL);
	DefineCustomIntVariable("pg_pool.wait_timeout",
							"Disconnect clients that have waited this long for a server connection.",
							"0 waits forever.",
							&pool_wait_timeout_guc,
							120, 0, INT_MAX / 1000,
							PGC_SIGHUP, GUC_UNIT_S,
							NULL, NULL, NULL);
	DefineCustomBoolVariable("pg_pool.tls",
							 "Offer TLS to clients, with the server's certificate, when ssl is on.",
							 NULL,
							 &pool_tls_guc,
							 true,
							 PGC_SIGHUP, 0,
							 NULL, NULL, NULL);
	DefineCustomStringVariable("pg_pool.server_host",
							   "Host or socket directory the pooler uses to reach the server.",
							   "Empty means the first of unix_socket_directories, or 127.0.0.1 without one.",
							   &pool_server_host_guc,
							   "",
							   PGC_SIGHUP, 0,
							   NULL, NULL, NULL);
	MarkGUCPrefixReserved("pg_pool");

	prev_shmem_request_hook = shmem_request_hook;
	shmem_request_hook = pool_shmem_request;
	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = pool_shmem_startup;

	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
	worker.bgw_restart_time = 5;
	snprintf(worker.bgw_library_name, MAXPGPATH, "pg_pool");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "pool_main");
	snprintf(worker.bgw_name, BGW_MAXLEN, "pg_pool connection pooler");
	snprintf(worker.bgw_type, BGW_MAXLEN, "pg_pool");
	if (!IsBinaryUpgrade)
		RegisterBackgroundWorker(&worker);
}

/* ------------------------------------------------------------ SQL functions */

static void
require_shared(void)
{
	if (!pool_shared)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pg_pool must be loaded via shared_preload_libraries")));
}

/* One row per pool: database/role, connections, waiting clients, served */
Datum
pool_status(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;

	require_shared();
	InitMaterializedSRF(fcinfo, 0);

	LWLockAcquire(pool_shared->lock, LW_SHARED);
	for (int i = 0; i < pool_shared->num_pools; i++)
	{
		Datum		values[7];
		bool		nulls[7] = {false};
		PoolEntry  *pe = &pool_shared->pools[i];

		if (pe->name[0] == '\0')
			continue;
		values[0] = CStringGetTextDatum(pe->name);
		values[1] = Int32GetDatum(pe->active);
		values[2] = Int32GetDatum(pe->idle);
		values[3] = Int32GetDatum(pe->waiting);
		values[4] = Int64GetDatum(pe->total_served);
		values[5] = Int32GetDatum(pe->pool_size);
		values[6] = Int32GetDatum(pe->clients);
		/* a 1.1 definition, without the clients column, ignores values[6] */
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	LWLockRelease(pool_shared->lock);

	PG_RETURN_NULL();
}

/* Reset the served count of one pool, or of all pools when NULL */
Datum
pool_reset(PG_FUNCTION_ARGS)
{
	char	   *target = PG_ARGISNULL(0) ? NULL : text_to_cstring(PG_GETARG_TEXT_PP(0));
	bool		found = false;

	require_shared();
	LWLockAcquire(pool_shared->lock, LW_EXCLUSIVE);
	for (int i = 0; i < pool_shared->num_pools; i++)
	{
		PoolEntry  *pe = &pool_shared->pools[i];

		if (pe->name[0] == '\0')
			continue;
		if (target == NULL || strcmp(pe->name, target) == 0)
		{
			pe->total_served = 0;
			found = true;
		}
	}
	LWLockRelease(pool_shared->lock);
	if (target && !found)
		ereport(WARNING, (errmsg("pg_pool: pool \"%s\" not found", target)));
	PG_RETURN_VOID();
}

static void
put_setting(ReturnSetInfo *rsinfo, const char *name, const char *value)
{
	Datum		values[2];
	bool		nulls[2] = {false};

	values[0] = CStringGetTextDatum(name);
	values[1] = CStringGetTextDatum(value);
	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
}

Datum
pool_settings(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	char		buf[64];
	bool		running;
	int			npools = 0;
	int			clients;
	int			servers;

	require_shared();
	InitMaterializedSRF(fcinfo, 0);

	LWLockAcquire(pool_shared->lock, LW_SHARED);
	running = pool_shared->running;
	for (int i = 0; i < pool_shared->num_pools; i++)
		if (pool_shared->pools[i].name[0] != '\0')
			npools++;
	clients = pool_shared->clients;
	servers = pool_shared->servers;
	LWLockRelease(pool_shared->lock);

	snprintf(buf, sizeof(buf), "%d", pool_port_guc);
	put_setting(rsinfo, "pool_port", buf);
	snprintf(buf, sizeof(buf), "%d", pool_size_guc);
	put_setting(rsinfo, "pool_size", buf);
	put_setting(rsinfo, "pool_mode", pool_mode_guc == POOL_MODE_SESSION ? "session" : "transaction");
	put_setting(rsinfo, "running", running ? "true" : "false");
	snprintf(buf, sizeof(buf), "%d", npools);
	put_setting(rsinfo, "num_pools", buf);
	snprintf(buf, sizeof(buf), "%d", clients);
	put_setting(rsinfo, "client_connections", buf);
	snprintf(buf, sizeof(buf), "%d", servers);
	put_setting(rsinfo, "server_connections", buf);

	PG_RETURN_NULL();
}
