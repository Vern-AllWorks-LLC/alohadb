/* contrib/pg_queue/pg_queue--1.0--1.1.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_queue UPDATE TO '1.1'" to load this file. \quit

-- queue_receive now also returns delivered messages whose visibility
-- timeout ran out without an ack (redelivery), so index both states.
DROP INDEX IF EXISTS pg_queue_messages_queue_name_visible_after_idx;
CREATE INDEX pg_queue_messages_receivable_idx
    ON pg_queue_messages (queue_name, visible_after)
    WHERE status IN ('ready', 'delivered');

-- Messages older than a queue's retention_period are deleted by
-- queue_receive (up to 1000 per call) and by this function.
CREATE FUNCTION queue_purge_expired(queue_name text DEFAULT NULL)
RETURNS bigint
AS 'MODULE_PATHNAME', 'queue_purge_expired'
LANGUAGE C VOLATILE;

COMMENT ON FUNCTION queue_purge_expired(text) IS
'Delete messages older than the retention_period of the named queue (all queues when NULL); returns the number deleted';
