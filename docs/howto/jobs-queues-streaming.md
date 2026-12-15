# Scheduled jobs, queues and change streams

Run SQL on a cron schedule with `pg_cronjobs`, pass work between sessions with the `pg_queue` message queue, and stream row changes out of the database with the `pg_cdc_arrow` logical decoding plugin.

It also covers reading Kafka topics and Kinesis streams into tables with `pg_kafka`, and multi-step jobs with dependencies with `pg_pipeline`.

## What you need

- AlohaDB 22.2 unpacked in `/opt/alohadb` with a data directory in `/opt/alohadb/data` (this guide uses a database called `app` on port 5432).
- A superuser connection. You can create the jobs, queues and slots as a superuser and then hand out narrower rights.
- A server restart for `shared_preload_libraries`, which `pg_cronjobs` needs. `pg_queue` needs no server changes. `pg_cdc_arrow` needs `wal_level` set to `replica` (the default) or `logical`.
- Python 3 with the `pyarrow` package (`pip install pyarrow`) if you want to read the change stream with the script in Step 6. Any other Arrow library works too.

None of these features needs network access or a licence.

## Step 1 — Load the scheduler

Add the following to `/opt/alohadb/data/postgresql.conf`:

```ini
shared_preload_libraries = 'pg_cronjobs'   # append to an existing list with a comma
pg_cronjobs.database = 'app'               # the database whose job table the worker reads (restart)
pg_cronjobs.check_interval = 60            # seconds between checks (10-3600)
```

Restart the server, because `shared_preload_libraries` only takes effect at server start:

```sh
/opt/alohadb/bin/pg_ctl -D /opt/alohadb/data restart
```

The log should show the worker starting:

```text
LOG:  pg_cronjobs: background worker started, check interval = 60 s, database = "app"
```

The scheduler connects to `pg_cronjobs.database` to read the job table. If that database does not exist yet, the worker logs `FATAL:  database "app" does not exist` and tries again every 60 seconds. Create the database and it will start on its own. You can change `pg_cronjobs.check_interval` later with a reload (`SELECT pg_reload_conf();`); a change of `pg_cronjobs.database` needs a restart.

## Step 2 — Schedule jobs with pg_cronjobs

Install the extension in the database named in `pg_cronjobs.database`. The worker only reads `public.pg_cronjobs_jobs` in that one database. If you install the extension in another database, nothing scheduled there will run. A job can still run in another database (see "Who the jobs run as").

```sql
CREATE EXTENSION pg_cronjobs;
CREATE TABLE heartbeat (at timestamptz DEFAULT now());

SELECT cron_schedule('* * * * *', 'INSERT INTO heartbeat DEFAULT VALUES');      -- returns the job id
SELECT cron_schedule_named('cleanup', '0 3 * * *',
       $$DELETE FROM heartbeat WHERE at < now() - interval '1 day'$$);          -- upsert by name
SELECT * FROM cron_job_status();
```

```text
 jobid | jobname | schedule  |              command                 | active | last_run | last_status |        next_run
-------+---------+-----------+--------------------------------------+--------+----------+-------------+------------------------
     1 |         | * * * * * | INSERT INTO heartbeat DEFAULT VALUES | t      |          |             | 2026-12-14 08:11:00+02
     2 | cleanup | 0 3 * * * | DELETE FROM heartbeat WHERE at < ... | t      |          |             | 2026-12-15 03:00:00+02
```

If you call `cron_schedule_named()` again with the same name, it replaces that job's schedule and command and keeps its job id.

### Schedule syntax

A schedule has five fields: minute (0-59), hour (0-23), day of month (1-31), month (1-12) and day of week. Each field accepts the following forms:

| Form | Example | Meaning |
|---|---|---|
| `*` | `* * * * *` | every minute |
| `N` | `30 2 1 * *` | 02:30 on the 1st of every month |
| `N-M` | `0 8-18 * * *` | on the hour from 08:00 to 18:00 |
| `*/S` | `*/15 * * * *` | every 15 minutes (:00, :15, :30, :45) |
| `N-M/S` | `0 8-18/2 * * *` | 08:00, 10:00, ... 18:00 |
| `A,B,C` | `5,35 * * * *` | at :05 and :35 |

Day of week uses 0-7, where both 0 and 7 mean Sunday, 1 is Monday and 6 is Saturday:

| Schedule | Runs |
|---|---|
| `0 7 * * 1-5` | 07:00 Monday to Friday |
| `0 10 * * 0,6` | 10:00 on Saturday and Sunday |
| `0 9 * * 7` | 09:00 on Sunday |

```sql
SELECT cron_schedule_named('weekday_report', '0 7 * * 1-5', 'INSERT INTO heartbeat DEFAULT VALUES');
SELECT jobname, schedule, next_run FROM cron_job_status() WHERE jobname = 'weekday_report';
```

```text
    jobname     |  schedule   |        next_run
----------------+-------------+------------------------
 weekday_report | 0 7 * * 1-5 | 2026-12-15 07:00:00+02
```

Times use the server's `TimeZone` setting. When several jobs are due in the same minute, they all run in that check, one after the other, each in its own background worker and transaction. Each job uses one of the `max_worker_processes` slots while it runs; if none is free, the run is recorded as failed with `could not start a background worker for the job (increase max_worker_processes)`.

The scheduler rejects shorthands such as `@daily`, named months or days (`JAN`, `MON`) and out-of-range values: `ERROR:  invalid cron expression: "@daily"`.

### Job history, pausing and removing jobs

Each run adds a row to `pg_cronjobs_job_run_details`. A failed job is logged with its error message, and the other jobs still run:

```sql
SELECT runid, jobid, status, return_message, start_time, end_time
FROM pg_cronjobs_job_run_details ORDER BY runid DESC LIMIT 5;
```

```text
 runid | jobid |  status   |    return_message     |          start_time
-------+-------+-----------+-----------------------+-------------------------------
     3 |     4 | failed    | division by zero      | 2026-12-14 08:12:03.305131+02
     2 |     1 | succeeded | OK: 1 row(s) affected | 2026-12-14 08:12:03.304233+02
```

The history is never trimmed automatically. You can schedule the cleanup as a job itself:

```sql
SELECT cron_schedule_named('cron_history_cleanup', '0 4 * * *',
  $$DELETE FROM pg_cronjobs_job_run_details WHERE start_time < now() - interval '30 days'$$);
```

To pause and remove jobs:

```sql
UPDATE pg_cronjobs_jobs SET active = false WHERE jobname = 'cleanup';   -- pause
SELECT cron_unschedule_named('cleanup');                               -- remove by name
SELECT cron_unschedule(1);                                             -- remove by id
```

### Who the jobs run as

Each job runs as the role in its `username` column, in the database in its `database` column. Both default to the role that scheduled the job and the database it was scheduled in (`pg_cronjobs.database`). The scheduler starts a short-lived background worker for each due job, and that worker logs in as the job's role, so the command has exactly that role's privileges. The role needs `LOGIN` and `CONNECT` on the database:

```text
LOG:  pg_cronjobs: executing job 2 as role "web" in database "app": INSERT INTO heartbeat DEFAULT VALUES
```

A superuser can schedule a job for another role, or move it to another database:

```sql
INSERT INTO pg_cronjobs_jobs (schedule, command, username)
VALUES ('*/5 * * * *', 'SELECT refresh_report()', 'web');          -- runs as web
UPDATE pg_cronjobs_jobs SET database = 'billing' WHERE jobname = 'cleanup';
```

By default only superusers can write `pg_cronjobs_jobs`. To let another role schedule its own jobs, grant it the table and its sequence:

```sql
GRANT SELECT, INSERT, UPDATE, DELETE ON pg_cronjobs_jobs TO web;
GRANT USAGE ON SEQUENCE pg_cronjobs_jobs_jobid_seq TO web;
```

A trigger then lets `web` create, change and remove only jobs that run as `web`. A job for another role fails with `ERROR:  only superusers can schedule jobs that run as another role`, and changing another role's job with `ERROR:  permission denied for cron job 1`. `SELECT` on the table shows every role's jobs, including their commands.

In 22.0 every job ran as the bootstrap superuser in `pg_cronjobs.database`, whatever these columns said. `ALTER EXTENSION pg_cronjobs UPDATE` (1.0 to 1.1) fills in an empty `username` with the bootstrap superuser and an empty `database` with the current database, so those jobs keep running as before. A job whose `username` already named a role (the default was the role that scheduled it) now runs as that role. After the update, check the jobs with `SELECT jobid, jobname, username, database FROM pg_cronjobs_jobs;`.

## Step 3 — Create a queue and process messages with pg_queue

`pg_queue` is a plain SQL extension, so it needs no preload and no restart:

```sql
CREATE EXTENSION pg_queue;
SELECT queue_create('jobs', '30 seconds', '7 days');   -- name, visibility timeout, retention
SELECT queue_send('jobs', '{"task":"resize","id":1}');                    -- returns msg_id
SELECT queue_send('jobs', '{"task":"resize","id":2}', '{"trace":"abc"}'); -- with headers
SELECT queue_send_batch('jobs', ARRAY['{"id":3}','{"id":4}']::jsonb[]);   -- returns count
```

### Workers: receive, ack, nack

`queue_receive()` claims up to `batch_size` messages with `FOR UPDATE SKIP LOCKED`: ready messages, and delivered messages whose visibility timeout has run out. Several workers can therefore call it at the same time without getting the same message. A claimed message is marked `delivered`. Its `delivery_count` goes up by one, and it stays hidden for the visibility timeout. The third argument sets the timeout for this call; if you leave it out, the queue's default applies.

```sql
SELECT * FROM queue_receive('jobs', 2);
```

```text
 msg_id |            body             |     headers      | delivery_count
--------+-----------------------------+------------------+----------------
      1 | {"id": 1, "task": "resize"} |                  |              1
      2 | {"id": 2, "task": "resize"} | {"trace": "abc"} |              1
```

```sql
SELECT queue_ack('jobs', 1);    -- done: status 'acknowledged'
SELECT queue_nack('jobs', 2);   -- failed: back to 'ready' at once, delivered again next receive
SELECT * FROM queue_stats('jobs');
```

`queue_ack()` and `queue_nack()` return `false` if the message id does not belong to that queue.

**Retry after a timeout.** A message that was received but never acked or nacked (for example, because the worker crashed) is handed out again by the next `queue_receive()` after its visibility timeout runs out, and its `delivery_count` goes up by one:

```sql
SELECT queue_create('short', '1 second');
SELECT queue_send('short', '{"id":1}');
SELECT msg_id, delivery_count FROM queue_receive('short');   -- 1 | 1
SELECT pg_sleep(1.2);                                         -- no ack
SELECT msg_id, delivery_count FROM queue_receive('short');   -- 1 | 2
```

To cap retries, check `delivery_count` in your worker. For example, ack a message and record it elsewhere once its count reaches 5.

**Retention.** Messages older than the queue's `retention_period` (counted from when they were sent) are deleted, whatever their status, also if they were never acked. `queue_receive()` does this for its queue, up to 1000 messages per call. For queues that are not read regularly, schedule `queue_purge_expired()`, which returns the number of deleted messages:

```sql
SELECT cron_schedule_named('queue_retention', '15 * * * *', 'SELECT queue_purge_expired()');   -- all queues
SELECT queue_purge_expired('jobs');                                                         -- one queue
```

In databases that created `pg_queue` 1.0 with 22.0, run `ALTER EXTENSION pg_queue UPDATE;` to get `queue_purge_expired()` and the index for redelivery. The 22.0 version of this guide used two helper jobs, which are no longer needed: remove `queue_redeliver` with `SELECT cron_unschedule_named('queue_redeliver');`, and replace `queue_retention` by scheduling it as above (same name, so it replaces the old command).

### Consumer groups: independent readers with offsets

Consumer groups give each subscriber its own read position over the same messages, without changing message status. Message ids are increasing numbers, and a group's offset is the last id it has finished.

```sql
SELECT queue_create('events');
SELECT queue_send('events', jsonb_build_object('n', g)) FROM generate_series(1, 5) g;
SELECT queue_subscribe('billing', 'events');           -- starts at offset 0: sees every message
SELECT queue_subscribe('audit',   'events');
SELECT msg_id, body FROM queue_poll('billing', 'events', 3);
SELECT queue_commit_offset('billing', 'events', 7);    -- billing is done up to msg_id 7
SELECT msg_id, body FROM queue_poll('billing', 'events', 10);   -- only ids > 7
SELECT * FROM pg_queue_consumers;
```

```text
 consumer_group | queue_name | last_offset
----------------+------------+-------------
 audit          | events     |           0
 billing        | events     |           7
```

`queue_poll()` does not lock anything. If two sessions poll for the same group at the same time, both get the same messages, so run one reader per group. Message ids are shared by all queues, which means the ids within one queue have gaps.

## Step 4 — Create a change stream with pg_cdc_arrow

`pg_cdc_arrow` is a logical decoding output plugin. It needs a replication slot, and it does not need to be preloaded. With the default `wal_level = replica`, AlohaDB (like its PostgreSQL 19 base) turns on logical WAL by itself while a logical slot exists, so no restart is needed. `SHOW effective_wal_level;` changes from `replica` to `logical` when you create the slot. Only `wal_level = minimal` has to be changed, and that change needs a restart.

```sql
SHOW wal_level;                         -- replica or logical (not minimal)
CREATE EXTENSION pg_cdc_arrow;          -- optional: records the plugin as installed
CREATE TABLE orders (id int PRIMARY KEY, customer text, amount float8,
                     paid bool, at timestamptz, note jsonb);
ALTER TABLE orders REPLICA IDENTITY FULL;   -- deletes then carry the whole old row
SELECT * FROM pg_create_logical_replication_slot('orders_cdc', 'pg_cdc_arrow');
```

Before you rely on the stream, know what it contains:

- **The slot decodes every table in the database**, including the tables written by `pg_cronjobs` and `pg_queue`, unless you pass the `tables` option when you read it (Step 5).
- **Every message is a standard Arrow IPC stream** of rows from one table: a schema, one record batch and the end-of-stream marker. Any Arrow IPC stream reader can open each message on its own.
- **Each row carries its change.** The first four columns are `_op` (`insert`, `update` or `delete`), `_table` (`schema.table`), `_lsn` (the change's WAL position as an int64; `'0/0'::pg_lsn + _lsn` turns it back into an LSN) and `_xid` (the transaction id). The table's columns follow. An INSERT and an UPDATE send the new row. A DELETE sends the old row: with the default replica identity, that is only the key columns with every other column NULL; with `REPLICA IDENTITY FULL`, it is the whole row.
- **Both interfaces work:** the SQL functions in Step 5, and streaming over the replication protocol, for example with `pg_recvlogical`.
- A slot holds back WAL until its changes are consumed. Drop slots you no longer read: `SELECT pg_drop_replication_slot('orders_cdc');`.

## Step 5 — Read changes from the slot

`pg_logical_slot_get_binary_changes()` returns one `bytea` message per batch and moves the slot forward. `pg_logical_slot_peek_binary_changes()` returns the same messages without consuming them. A batch holds the rows of one table from one transaction. The plugin takes these options, as name/value pairs after the first three arguments:

| Option | Default | Meaning |
|---|---|---|
| `batch_size` | `1000` | maximum number of rows per message |
| `tables` | all tables | comma-separated tables to decode, as `schema.table` or `table` (any schema); changes of other tables are skipped, and `get` consumes them all the same |
| `format` | `arrow` | `arrow` (standard Arrow IPC with the change columns) or `legacy` (the 22.0 framing, without them) |

```sql
INSERT INTO orders VALUES (1,'kai',9.5,true,'2026-12-14 10:00+00','{"a":1}'),
                          (2,'lea',NULL,false,'2026-12-14 11:00+00',NULL);
UPDATE orders SET amount = 12.25 WHERE id = 2;
SELECT lsn, xid, length(data)
FROM pg_logical_slot_peek_binary_changes('orders_cdc', NULL, NULL,
                                         'batch_size', '500', 'tables', 'public.orders');
```

```text
    lsn     | xid | length
------------+-----+--------
 0/01BEBC10 | 678 |   1736
 0/01BEBCC0 | 679 |   1640
```

To consume the stream from a shell, write one hex-encoded message per line:

```sh
psql -p 5432 -d app -At \
  -c "SELECT encode(data, 'hex') FROM pg_logical_slot_get_binary_changes('orders_cdc', NULL, NULL, 'tables', 'public.orders')" \
  >> /var/spool/cdc/orders.hex
```

Each call returns only the changes committed since the previous call. Schedule it, or loop with a short sleep.

To receive changes continuously instead, stream them with `pg_recvlogical` (the server needs `max_wal_senders` above 0 and a `replication` entry in `pg_hba.conf` for the user). It writes each message followed by a newline byte:

```sh
pg_recvlogical -p 5432 -d app --slot orders_cdc --start -o tables=public.orders -f /var/spool/cdc/orders.arrows
```

## Step 6 — Read the messages with an Arrow library

Each message is a complete Arrow IPC stream, so a general-purpose Arrow library reads it. With Python and `pyarrow`, `cdc_arrow_read.py` reads the hex file from Step 5:

```python
#!/usr/bin/env python3
"""Print pg_cdc_arrow changes. Usage: cdc_arrow_read.py FILE (one hex message per line)"""
import sys
import pyarrow.ipc

for line in open(sys.argv[1]):
    if line.strip():
        table = pyarrow.ipc.open_stream(bytes.fromhex(line.strip())).read_all()
        for row in table.to_pylist():
            print(row)
```

```sh
python3 cdc_arrow_read.py /var/spool/cdc/orders.hex
```

```text
{'_op': 'insert', '_table': 'public.orders', '_lsn': 29276736, '_xid': 678, 'id': 1, 'customer': 'kai', 'amount': 9.5, 'paid': True, 'at': datetime.datetime(2026, 12, 14, 10, 0, tzinfo=zoneinfo.ZoneInfo(key='UTC')), 'note': '{"a": 1}'}
{'_op': 'insert', '_table': 'public.orders', '_lsn': 29277008, '_xid': 678, 'id': 2, 'customer': 'lea', 'amount': None, 'paid': False, 'at': datetime.datetime(2026, 12, 14, 11, 0, tzinfo=zoneinfo.ZoneInfo(key='UTC')), 'note': None}
{'_op': 'update', '_table': 'public.orders', '_lsn': 29277200, '_xid': 679, 'id': 2, 'customer': 'lea', 'amount': 12.25, 'paid': False, 'at': datetime.datetime(2026, 12, 14, 11, 0, tzinfo=zoneinfo.ZoneInfo(key='UTC')), 'note': None}
```

In the `pg_recvlogical` output file the streams follow each other, each with a newline byte after it. Read them in a loop:

```python
import pyarrow as pa, pyarrow.ipc

data = pa.py_buffer(open("/var/spool/cdc/orders.arrows", "rb").read())
pos = 0
while pos < data.size:
    src = pa.BufferReader(data[pos:])
    table = pyarrow.ipc.open_stream(src).read_all()
    pos += src.tell() + 1                      # skip the newline after each stream
    for row in table.to_pylist():
        print(row)
```

Column types: `bool`, `int4` (int32), `int8` (int64), `float4`, `float8` and `bytea` (binary) map directly; `timestamp` and `timestamptz` become microsecond timestamps (`timestamptz` in UTC); `vector` becomes a fixed-size list of float32; every other type (`text`, `jsonb`, `numeric`, `int2`, `date` and so on) is sent as UTF-8 text in its output format.

**Consumers written for 22.0.** The 22.0 output was an AlohaDB-specific framing that Arrow libraries could not read, and the 22.0 version of this guide had a hand-written decoder for it. Switch such consumers to an Arrow reader as above, or read the slot with `'format', 'legacy'` to get the old framing (without the change columns) until you have.

## Read a Kafka topic or Kinesis stream into a table (pg_kafka)

1. Load the worker and point it at the database that will hold the consumers, then restart:

   ```
   shared_preload_libraries = 'pg_cronjobs,pg_kafka'
   pg_kafka.database = 'app'
   ```

2. As a superuser, in that database, define a consumer and start it:

   ```sql
   CREATE EXTENSION pg_kafka;
   SELECT kafka_consumer_create('orders', 'broker1:9092,broker2:9092', 'orders',
                                p_offset_reset => 'earliest', p_batch_size => 500);
   -- only if the brokers need TLS or a password:
   SELECT kafka_consumer_set_properties('orders',
     '{"security.protocol": "SASL_SSL", "sasl.mechanism": "SCRAM-SHA-512",
       "sasl.username": "alohadb", "sasl.password": "...", "ssl.ca.location": "/etc/pki/kafka-ca.pem"}');
   SELECT kafka_consumer_start('orders');
   ```

   The consumer joins the group `alohadb_orders` (or the `consumer_group` you pass). With no committed offset it starts at `offset_reset`. The server log shows `pg_kafka: consumer "orders" (kafka) enabled`.

   For a Kinesis stream, give the stream ARN (or name), the region and credentials:

   ```sql
   SELECT kinesis_stream_create('clicks', 'arn:aws:kinesis:us-east-1:123456789012:stream/clicks',
                                'us-east-1', NULL, 'TRIM_HORIZON');
   SELECT kafka_consumer_set_properties('clicks',
     '{"access_key_id": "...", "secret_access_key": "..."}');
   SELECT kafka_consumer_start('clicks');
   ```

   Instead of keys in the consumer, you can name a `pg_objectstore` credential (with `access_key_id` and `secret_access_key`) as the fourth argument of `kinesis_stream_create()`. Add `"endpoint": "https://..."` to the properties for a non-default endpoint. Progress per shard is kept in `pg_kafka_kinesis_shards`.

3. Process the records. `kafka_messages_poll()` returns unprocessed records and marks them processed, so run it in the same transaction as your processing:

   ```sql
   BEGIN;
   INSERT INTO orders_raw (order_id, body)
   SELECT (payload->>'id')::bigint, payload FROM kafka_messages_poll('orders', 1000);
   COMMIT;
   ```

   Each row has `topic_partition` (`topic:partition`, or the Kinesis shard ID), `msg_offset` (Kafka) or `msg_sequence` (Kinesis), `msg_key`, `payload` (JSON as `jsonb`, other text as a JSON string), `payload_raw` (binary records), `headers` (Kafka headers as a JSON object) and `msg_timestamp`.

4. Remove processed records regularly: `SELECT cron_schedule('0 * * * *', $$SELECT kafka_messages_purge('orders', '1 day')$$);`

Delivery is at least once. A record is in the table before the consumer moves past it, so after a crash or a failed insert the same record can arrive again; make processing idempotent (for example with the offset or sequence number as a unique key). If storing fails, for example because a trigger on `pg_kafka_messages` raises an error, the consumer records the error in `kafka_consumer_status()` and retries after 1 s, 2 s, 4 s and so on up to 60 s. `kafka_consumer_stop()` stops a consumer; `kafka_consumer_drop()` removes it with its records and progress.

## Run multi-step jobs with dependencies (pg_pipeline)

1. Load the worker and restart:

   ```
   shared_preload_libraries = 'pg_cronjobs,pg_pipeline'
   pg_pipeline.database = 'app'
   pg_pipeline.max_parallel = 4      # tasks running at the same time
   ```

   Each running task uses one background worker slot, so `max_worker_processes` must leave room for them.

2. Define the pipeline as the role the tasks should run as (it needs `LOGIN`, and access to the `pg_pipeline_*` tables if it is not a superuser):

   ```sql
   CREATE EXTENSION pg_pipeline;
   SELECT pipeline_create('nightly', 'Load and aggregate orders');
   SELECT pipeline_task_add('nightly', 'extract_a', 'sql', 'CALL extract_orders(''eu'')');
   SELECT pipeline_task_add('nightly', 'extract_b', 'sql', 'CALL extract_orders(''us'')');
   SELECT pipeline_task_add('nightly', 'aggregate', 'sql', 'CALL build_facts()',
                            p_max_retries => 2, p_retry_delay_s => 300, p_timeout_s => 3600);
   SELECT pipeline_task_add('nightly', 'alert', 'function',
                            p_task_function => 'notify_team(''nightly aggregate failed'')');
   SELECT pipeline_task_depend('nightly', 'aggregate', 'extract_a');
   SELECT pipeline_task_depend('nightly', 'aggregate', 'extract_b');
   SELECT pipeline_task_depend('nightly', 'alert', 'aggregate', 'failure');
   ```

   `extract_a` and `extract_b` run in parallel; `aggregate` waits for both to succeed; `alert` runs only if `aggregate` fails (after its retries). A `python` task runs a script registered with `pg_python`: `pipeline_task_add('nightly', 'score', 'python', p_task_script => 'score_customers')`.

3. Run it now, or on a schedule with `pg_cronjobs`:

   ```sql
   SELECT pipeline_run('nightly');
   SELECT cron_schedule('0 2 * * *', $$SELECT pipeline_run('nightly')$$);
   ```

4. Follow it: `SELECT * FROM pipeline_status(<run_id>);` shows each task's status (`pending`, `ready`, `running`, `succeeded`, `failed`, `skipped`, `cancelled`), attempt and error. `pipeline_history('nightly')` lists runs. `pipeline_cancel(<run_id>)` stops running tasks and skips the rest.

A task that fails is retried after `retry_delay_s` until it has run `max_retries + 1` times. Tasks waiting for it to succeed are then skipped, and the run ends `failed` with the task's error in `pg_pipeline_runs.error_message`. Tasks still running when the server stops are retried (or failed, if they have no retries left) when it starts again.

## Check that it works

1. Scheduler: `SELECT jobid, jobname, last_run, last_status, next_run FROM cron_job_status();` shows a `last_run` within the last minute for a `* * * * *` job, `pg_cronjobs_job_run_details` grows, and the log shows `executing job N as role "..." in database "..."`.
2. Queue: `SELECT * FROM queue_stats('jobs');` changes as you receive and ack messages. A message you receive without acking comes back from `queue_receive()` after its visibility timeout, with a higher `delivery_count`.
3. Change stream: after an `INSERT`, `SELECT count(*) FROM pg_logical_slot_peek_binary_changes('orders_cdc', NULL, NULL);` is greater than 0, and the reader prints the row with `_op` = `insert`.
4. Kafka or Kinesis: `SELECT consumer_name, messages_consumed, last_consumed_at, last_error FROM kafka_consumer_status();` shows `messages_consumed` growing and no `last_error` after you produce a record.
5. Pipeline: `SELECT task_name, task_status, attempt, error_message FROM pipeline_status(pipeline_run('nightly'));` right after starting shows the first tasks `ready`; a few seconds later `pipeline_history('nightly', 1)` shows the run `running` or `succeeded`.
