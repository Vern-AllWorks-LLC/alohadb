/*-------------------------------------------------------------------------
 *
 * alohadb_version.h
 *	  Map AlohaDB server version numbers to the PostgreSQL release they
 *	  are based on.
 *
 * AlohaDB numbers its releases on its own (20.x, 21.x, ...), and
 * server_version_num / PG_VERSION follow that numbering.  Client tools
 * that pick catalog queries by server version (pg_dump, pg_upgrade, psql)
 * must compare against the PostgreSQL version underneath, or a server
 * based on PostgreSQL 18 looks newer than PostgreSQL 19.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * src/include/common/alohadb_version.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef ALOHADB_VERSION_H
#define ALOHADB_VERSION_H

/*
 * alohadb_upstream_version_num
 *		Return the PostgreSQL version number (e.g. 180007) for a server
 *		version number.  Numbers below 200000 are PostgreSQL's own and are
 *		returned unchanged.  The minor part is kept, so that comparisons
 *		within one AlohaDB major version still work.
 *
 * When AlohaDB moves to a new PostgreSQL major version, add a line here.
 */
static inline int
alohadb_upstream_version_num(int version_num)
{
	if (version_num < 200000)
		return version_num;		/* PostgreSQL */
	if (version_num < 220000)
		return 180000 + version_num % 10000;	/* AlohaDB 20, 21: PG 18 */
	return 190000 + version_num % 10000;	/* AlohaDB 22: PG 19 */
}

#endif							/* ALOHADB_VERSION_H */
