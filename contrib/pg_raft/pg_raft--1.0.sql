/* contrib/pg_raft/pg_raft--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION pg_raft" to load this file. \quit

CREATE FUNCTION pg_raft_status(
    OUT node_id int,
    OUT role text,
    OUT term bigint,
    OUT leader_id int,
    OUT voted_for int,
    OUT timeline bigint,
    OUT wal_lsn pg_lsn,
    OUT members int)
RETURNS record
AS 'MODULE_PATHNAME', 'pg_raft_status'
LANGUAGE C STRICT VOLATILE PARALLEL SAFE;

COMMENT ON FUNCTION pg_raft_status() IS
  'This node''s Raft role, term, leader and last WAL position';

CREATE FUNCTION pg_raft_members(
    OUT node_id int,
    OUT host text,
    OUT port int,
    OUT is_self boolean,
    OUT is_leader boolean,
    OUT reachable boolean,
    OUT last_contact timestamptz,
    OUT timeline bigint,
    OUT wal_lsn pg_lsn,
    OUT last_error text)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_raft_members'
LANGUAGE C STRICT VOLATILE PARALLEL SAFE;

COMMENT ON FUNCTION pg_raft_members() IS
  'The Raft members as this node sees them (WAL positions on the leader only)';

CREATE VIEW pg_raft_members AS SELECT * FROM pg_raft_members();
