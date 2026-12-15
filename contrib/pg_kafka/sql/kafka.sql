-- pg_kafka regression test: consumer definitions, message storage and
-- payload conversion.  No broker or stream is needed (consumers stay
-- disabled, and the background worker is not loaded).

CREATE EXTENSION pg_kafka;

SELECT extversion FROM pg_extension WHERE extname = 'pg_kafka';

-- Consumer definitions
SELECT kafka_consumer_create('orders', '127.0.0.1:9092', 'orders', NULL, 'earliest', 100) > 0 AS created;
SELECT kinesis_stream_create('events', 'arn:aws:kinesis:us-east-1:123456789012:stream/events',
                             'us-east-1', NULL, 'TRIM_HORIZON', 50) > 0 AS created;

SELECT consumer_name, consumer_type, consumer_group, offset_reset, enabled
FROM pg_kafka_consumers ORDER BY consumer_name;

-- Settings are checked
\set VERBOSITY terse
SELECT kafka_consumer_create('bad', '127.0.0.1:9092', 'x', NULL, 'middle');
SELECT kinesis_stream_create('bad', 'events', 'us-east-1', NULL, 'AT_TIMESTAMP');
SELECT kafka_consumer_set_properties('orders', '["not", "an", "object"]');
SELECT kafka_consumer_set_properties('nosuch', '{}');
SELECT kafka_consumer_set_properties('orders',
    '{"security.protocol": "SASL_SSL", "sasl.mechanism": "SCRAM-SHA-512"}');
\set VERBOSITY default
SELECT properties FROM pg_kafka_consumers WHERE consumer_name = 'orders';

-- Start and stop
SELECT kafka_consumer_start('orders');
SELECT consumer_name, enabled FROM kafka_consumer_status('orders');
SELECT kafka_consumer_stop('orders');
SELECT kafka_consumer_stop('nosuch');
SELECT consumer_name, consumer_type, enabled, messages_consumed, pending_messages
FROM kafka_consumer_status() ORDER BY consumer_name;

-- Payload conversion: JSON, other text, binary
SELECT kafka_payload_to_jsonb(convert_to('{"id": 1, "items": [1, 2]}', 'UTF8')) AS json,
       kafka_payload_to_jsonb(convert_to('plain text', 'UTF8')) AS text,
       kafka_payload_to_jsonb(convert_to('42', 'UTF8')) AS number,
       kafka_payload_to_jsonb('\xff00fe'::bytea) IS NULL AS binary_is_null,
       kafka_payload_to_jsonb(''::bytea) AS empty;

-- Stored messages, polling and purging
INSERT INTO pg_kafka_messages (consumer_id, topic_partition, msg_offset, msg_key, payload, headers)
SELECT consumer_id, 'orders:0', 100 + g, 'k' || g,
       jsonb_build_object('n', g), '{"source": "test"}'
FROM pg_kafka_consumers, generate_series(1, 3) g
WHERE consumer_name = 'orders';
INSERT INTO pg_kafka_messages (consumer_id, topic_partition, msg_sequence, payload_raw)
SELECT consumer_id, 'shardId-000000000000',
       '49590338271490256608559692538361571095921575989136588898', '\x00ff'
FROM pg_kafka_consumers WHERE consumer_name = 'events';

SELECT msg_offset, msg_key, payload, headers FROM kafka_messages_poll('orders', 2);
SELECT msg_offset FROM kafka_messages_poll('orders', 10);
SELECT count(*) FROM kafka_messages_poll('orders', 10);
SELECT topic_partition, msg_sequence, payload, payload_raw FROM kafka_messages_poll('events');

UPDATE pg_kafka_messages SET received_at = now() - interval '8 days';
SELECT kafka_messages_purge('orders');
SELECT kafka_messages_purge('events', '1 day');
SELECT count(*) FROM pg_kafka_messages;

-- Kinesis shard progress table
INSERT INTO pg_kafka_kinesis_shards (consumer_id, shard_id)
SELECT consumer_id, 'shardId-000000000000' FROM pg_kafka_consumers WHERE consumer_name = 'events';

-- Dropping a consumer removes its messages, statistics and shard progress
INSERT INTO pg_kafka_messages (consumer_id, payload)
SELECT consumer_id, '{}' FROM pg_kafka_consumers WHERE consumer_name = 'events';
SELECT kafka_consumer_drop('events');
SELECT kafka_consumer_drop('events');
SELECT (SELECT count(*) FROM pg_kafka_messages) AS messages,
       (SELECT count(*) FROM pg_kafka_stats) AS stats,
       (SELECT count(*) FROM pg_kafka_kinesis_shards) AS shards;

-- Only superusers (or roles they grant) may define consumers
CREATE ROLE kafka_user;
SET ROLE kafka_user;
SELECT kafka_consumer_create('x', 'evil.example:9092', 'x');
SELECT kafka_consumer_start('orders');
RESET ROLE;
DROP ROLE kafka_user;

DROP EXTENSION pg_kafka;

-- Upgrade from 1.0 keeps existing consumers
CREATE EXTENSION pg_kafka VERSION '1.0';
SELECT kafka_consumer_create('legacy', 'b:9092', 't') > 0 AS created;
ALTER EXTENSION pg_kafka UPDATE;
SELECT consumer_name, properties FROM pg_kafka_consumers;
SELECT kafka_consumer_drop('legacy');
DROP EXTENSION pg_kafka;
