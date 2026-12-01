/* contrib/pg_schema_change/pg_schema_change--1.0--1.1.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_schema_change UPDATE TO '1.1'" to load this file. \quit

-- 1.1: neutral function description (same text as a fresh install).
COMMENT ON FUNCTION online_alter_table(text) IS
    'Perform DDL online using a copy-and-swap technique';
