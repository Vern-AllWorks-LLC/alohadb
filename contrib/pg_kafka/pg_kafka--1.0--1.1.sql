/* contrib/pg_kafka/pg_kafka--1.0--1.1.sql */

\echo Use "ALTER EXTENSION pg_kafka UPDATE TO '1.1'" to load this file. \quit

-- Extra client settings.  Kafka: client configuration properties such as
-- security.protocol, sasl.mechanism, sasl.username, sasl.password,
-- ssl.ca.location.  Kinesis: endpoint, access_key_id, secret_access_key,
-- session_token (these override the pg_objectstore credential named by
-- credential_label).
ALTER TABLE pg_kafka_consumers
    ADD COLUMN properties jsonb NOT NULL DEFAULT '{}'
        CHECK (jsonb_typeof(properties) = 'object');

ALTER TABLE pg_kafka_consumers
    ADD CONSTRAINT pg_kafka_consumers_type_check
        CHECK (consumer_type IN ('kafka', 'kinesis')),
    ADD CONSTRAINT pg_kafka_consumers_offset_reset_check
        CHECK (offset_reset IN ('earliest', 'latest')),
    ADD CONSTRAINT pg_kafka_consumers_iterator_check
        CHECK (shard_iterator_type IN ('LATEST', 'TRIM_HORIZON')),
    ADD CONSTRAINT pg_kafka_consumers_batch_check
        CHECK (poll_batch_size BETWEEN 1 AND 10000);

-- payload holds JSON messages as jsonb and other text as a JSON string;
-- payload_raw holds messages that are not valid UTF-8 (payload is NULL).
-- msg_sequence is the Kinesis sequence number (too large for bigint).
ALTER TABLE pg_kafka_messages
    ADD COLUMN payload_raw   bytea,
    ADD COLUMN msg_sequence  text,
    ADD COLUMN msg_timestamp timestamptz;

-- Dropping a consumer removes its messages, statistics and shard state.
ALTER TABLE pg_kafka_messages
    DROP CONSTRAINT pg_kafka_messages_consumer_id_fkey,
    ADD CONSTRAINT pg_kafka_messages_consumer_id_fkey
        FOREIGN KEY (consumer_id) REFERENCES pg_kafka_consumers ON DELETE CASCADE;
ALTER TABLE pg_kafka_stats
    DROP CONSTRAINT pg_kafka_stats_consumer_id_fkey,
    ADD CONSTRAINT pg_kafka_stats_consumer_id_fkey
        FOREIGN KEY (consumer_id) REFERENCES pg_kafka_consumers ON DELETE CASCADE;

-- Kinesis progress per shard, so a restart resumes after the last stored
-- record.
CREATE TABLE pg_kafka_kinesis_shards (
    consumer_id         bigint  NOT NULL REFERENCES pg_kafka_consumers ON DELETE CASCADE,
    shard_id            text    NOT NULL,
    parent_shard_id     text,
    adjacent_parent_shard_id text,
    last_sequence       text,
    finished            boolean NOT NULL DEFAULT false,
    updated_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_id, shard_id)
);

-- Converts a message body: JSON -> jsonb, other UTF-8 text -> JSON string,
-- anything else -> NULL (kept in payload_raw).
CREATE FUNCTION kafka_payload_to_jsonb(bytea)
RETURNS jsonb
AS 'MODULE_PATHNAME', 'kafka_payload_to_jsonb'
LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

CREATE FUNCTION kafka_consumer_set_properties(
    p_consumer_name text,
    p_properties    jsonb
)
RETURNS void
LANGUAGE plpgsql VOLATILE STRICT
AS $$
BEGIN
    UPDATE pg_kafka_consumers SET properties = p_properties
    WHERE  consumer_name = p_consumer_name;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'kafka_consumer_set_properties: consumer "%" not found', p_consumer_name;
    END IF;
END;
$$;

CREATE FUNCTION kafka_consumer_drop(p_consumer_name text)
RETURNS void
LANGUAGE plpgsql VOLATILE STRICT
AS $$
BEGIN
    DELETE FROM pg_kafka_consumers WHERE consumer_name = p_consumer_name;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'kafka_consumer_drop: consumer "%" not found', p_consumer_name;
    END IF;
END;
$$;

-- Returns the new columns too (Kinesis sequence numbers, binary payloads,
-- record timestamps).
DROP FUNCTION kafka_messages_poll(text, int);
CREATE FUNCTION kafka_messages_poll(
    p_consumer_name text,
    p_limit         int DEFAULT 1000
)
RETURNS TABLE(
    msg_id          bigint,
    topic_partition text,
    msg_offset      bigint,
    msg_sequence    text,
    msg_key         text,
    payload         jsonb,
    payload_raw     bytea,
    headers         jsonb,
    msg_timestamp   timestamptz,
    received_at     timestamptz
)
LANGUAGE sql VOLATILE STRICT
AS $$
    WITH msgs AS (
        SELECT m.msg_id, m.topic_partition, m.msg_offset, m.msg_sequence,
               m.msg_key, m.payload, m.payload_raw, m.headers,
               m.msg_timestamp, m.received_at
        FROM   pg_kafka_messages m
        JOIN   pg_kafka_consumers c ON c.consumer_id = m.consumer_id
        WHERE  c.consumer_name = p_consumer_name
          AND  m.processed = false
        ORDER BY m.msg_id
        LIMIT  p_limit
        FOR UPDATE OF m SKIP LOCKED
    ),
    mark AS (
        UPDATE pg_kafka_messages SET processed = true
        WHERE  msg_id IN (SELECT msg_id FROM msgs)
    )
    SELECT msg_id, topic_partition, msg_offset, msg_sequence, msg_key,
           payload, payload_raw, headers, msg_timestamp, received_at
    FROM   msgs
    ORDER BY msg_id;
$$;

CREATE OR REPLACE FUNCTION kafka_consumer_stop(p_consumer_name text)
RETURNS void
LANGUAGE plpgsql VOLATILE STRICT
AS $$
BEGIN
    UPDATE pg_kafka_consumers SET enabled = false
    WHERE  consumer_name = p_consumer_name;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'kafka_consumer_stop: consumer "%" not found', p_consumer_name;
    END IF;
END;
$$;

-- The background worker connects wherever a consumer row says, as the
-- bootstrap superuser: only superusers (or roles they grant) may define
-- consumers.
REVOKE ALL ON FUNCTION kafka_consumer_create(text, text, text, text, text, int) FROM PUBLIC;
REVOKE ALL ON FUNCTION kinesis_stream_create(text, text, text, text, text, int) FROM PUBLIC;
REVOKE ALL ON FUNCTION kafka_consumer_set_properties(text, jsonb) FROM PUBLIC;
REVOKE ALL ON FUNCTION kafka_consumer_start(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION kafka_consumer_stop(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION kafka_consumer_drop(text) FROM PUBLIC;
