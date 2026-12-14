# Scheduled jobs, queues and change streams

Run SQL on a cron schedule with `pg_cronjobs`, pass work between sessions with the `pg_queue` message queue, and stream row changes out of the database with the `pg_cdc_arrow` logical decoding plugin.

This guide also covers the current state of `pg_kafka` and `pg_pipeline`: what works in 22.0, and what not to turn on yet.

## What you need

- AlohaDB 22.0 unpacked in `/opt/alohadb` with a data directory in `/opt/alohadb/data` (this guide uses a database called `app` on port 5432).
- A superuser connection. You can create the jobs, queues and slots as a superuser and then hand out narrower rights.
- A server restart for `shared_preload_libraries`, which `pg_cronjobs` needs. `pg_queue` needs no server changes. `pg_cdc_arrow` needs `wal_level` set to `replica` (the default) or `logical`.
- Python 3 if you want to use the stream decoder in Step 6. It uses only the standard library.

None of these features needs network access or a licence.

## Step 1 — Load the scheduler

Add the following to `/opt/alohadb/data/postgresql.conf`:

```ini
shared_preload_libraries = 'pg_cronjobs'   # append to an existing list with a comma
pg_cronjobs.database = 'app'               # the database whose job table the worker reads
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

The worker connects to `pg_cronjobs.database` as the bootstrap superuser. If that database does not exist yet, the worker logs `FATAL:  database "app" does not exist` and tries again every 60 seconds. Create the database and it will start on its own. You can change `pg_cronjobs.database` and `pg_cronjobs.check_interval` later with a reload (`SELECT pg_reload_conf();`).

## Step 2 — Schedule jobs with pg_cronjobs

Install the extension in the database named in `pg_cronjobs.database`. The worker only reads `public.pg_cronjobs_jobs` in that one database. If you install the extension in another database, nothing scheduled there will run.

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

Times use the server's `TimeZone` setting. When several jobs are due in the same minute, they all run in that check, each in its own transaction.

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

Every job runs as the bootstrap superuser in `pg_cronjobs.database`. This is true whoever scheduled the job, and whatever the `username` and `database` columns of `pg_cronjobs_jobs` say. Keep `pg_cronjobs_jobs` writable by superusers only. Do not grant `INSERT` on it, or `EXECUTE` on `cron_schedule*()` together with table rights, to other roles. If you do, those roles can run any SQL as a superuser.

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

`queue_receive()` claims up to `batch_size` ready messages with `FOR UPDATE SKIP LOCKED`. Several workers can therefore call it at the same time without getting the same message. A claimed message is marked `delivered`. Its `delivery_count` goes up by one, and it stays hidden for the visibility timeout. The third argument sets the timeout for this call; if you leave it out, the queue's default applies.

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

**Retry after a timeout needs a helper job in 22.0.** A message that was received but never acked or nacked (for example, because the worker crashed) stays `delivered` after its visibility timeout runs out. `queue_receive()` does not hand it out again. Retention is not enforced automatically either. Two `pg_cronjobs` jobs handle both:

```sql
SELECT cron_schedule_named('queue_redeliver', '* * * * *',
  $$UPDATE pg_queue_messages SET status = 'ready', updated_at = now()
     WHERE status = 'delivered' AND visible_after <= now()$$);
SELECT cron_schedule_named('queue_retention', '15 * * * *',
  $$DELETE FROM pg_queue_messages m USING pg_queue_queues q
     WHERE m.queue_name = q.name AND m.status = 'acknowledged'
       AND m.updated_at < now() - q.retention_period$$);
```

To cap retries, check `delivery_count` in your worker. For example, ack a message and record it elsewhere once its count reaches 5.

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

`pg_cdc_arrow` is a logical decoding output plugin. It needs a replication slot, and it does not need to be preloaded. With the default `wal_level = replica`, AlohaDB 22.0 (like its PostgreSQL 19 base) turns on logical WAL by itself while a logical slot exists, so no restart is needed. `SHOW effective_wal_level;` changes from `replica` to `logical` when you create the slot. Only `wal_level = minimal` has to be changed, and that change needs a restart.

```sql
SHOW wal_level;                         -- replica or logical (not minimal)
CREATE EXTENSION pg_cdc_arrow;          -- optional: records the plugin as installed
CREATE TABLE orders (id int PRIMARY KEY, customer text, amount float8,
                     paid bool, at timestamptz, note jsonb);
ALTER TABLE orders REPLICA IDENTITY FULL;   -- deletes then carry the whole old row
SELECT * FROM pg_create_logical_replication_slot('orders_cdc', 'pg_cdc_arrow');
```

Before you rely on the stream, know what it contains:

- **The slot decodes every table in the database**, including the tables written by `pg_cronjobs` and `pg_queue`.
- **Messages carry neither the table name nor the operation.** An INSERT and an UPDATE both send the new row. A DELETE sends the old row: with the default replica identity, that is only the key columns with every other column NULL; with `REPLICA IDENTITY FULL`, it is the whole row. Use a dedicated database, or columns your consumer can recognise, if you need to tell tables or operations apart.
- **Only the SQL interface works.** Streaming over the replication protocol, for example with `pg_recvlogical`, fails in 22.0 with `pg_recvlogical: error: unrecognized streaming header`.
- A slot holds back WAL until its changes are consumed. Drop slots you no longer read: `SELECT pg_drop_replication_slot('orders_cdc');`.

## Step 5 — Read changes from the slot

`pg_logical_slot_get_binary_changes()` returns one `bytea` message per batch and moves the slot forward. `pg_logical_slot_peek_binary_changes()` returns the same messages without consuming them. The plugin has one option, `batch_size`, the maximum number of rows per message (default 1000):

```sql
INSERT INTO orders VALUES (1,'kai',9.5,true,'2026-12-14 10:00+00','{"a":1}'),
                          (2,'lea',NULL,false,'2026-12-14 11:00+00',NULL);
UPDATE orders SET amount = 12.25 WHERE id = 2;
SELECT lsn, xid, length(data)
FROM pg_logical_slot_peek_binary_changes('orders_cdc', NULL, NULL, 'batch_size', '500');
```

```text
    lsn     | xid | length
------------+-----+--------
 0/01CF9350 | 726 |    480
 0/01CF93E8 | 727 |    440
```

To consume the stream from a shell, write one hex-encoded message per line:

```sh
psql -p 5432 -d app -At \
  -c "SELECT encode(data, 'hex') FROM pg_logical_slot_get_binary_changes('orders_cdc', NULL, NULL)" \
  >> /var/spool/cdc/orders.hex
```

Each call returns only the changes committed since the previous call. Schedule it, or loop with a short sleep.

## Step 6 — Decode the messages

The messages use pg_cdc_arrow's own simplified Arrow IPC framing. Their metadata does not use the standard Arrow IPC message encoding, so general-purpose Arrow IPC readers cannot open them; decode them as described here. All integers are little-endian. Each message starts with `0xFFFFFFFF`, then an int32 metadata length, then the metadata. Record batches are followed by a body.

- **Schema metadata:** int32 `1`, int32 column count, then for each column: int32 name length, the name, int32 type tag, int32 parameter (vector dimension, otherwise 0) and one nullable byte. The metadata is zero-padded to 8 bytes. A schema message comes before the first batch of every transaction.
- **Batch metadata:** int32 `2`, int64 row count, int32 column count, then for each column: int32 null count, int32 type tag, and int64 lengths of the validity, offsets and data buffers. The metadata is padded to 8 bytes.
- **Body:** for each column, the validity bitmap (bit set means not null, least significant bit first), then the offsets (int32, for text and binary only), then the data. Each buffer is padded to 8 bytes.
- **Types:** `int4` is tag 3 (int32), `int8` 4 (int64), `float4` 5, `float8` 6, `bool` 2 (bit-packed), `text`/`jsonb`/other types 7 (UTF-8 text in output format), `bytea` 8, `timestamp`/`timestamptz` 10 (int64 microseconds since 1970-01-01 UTC), `vector` 16 (float32 list).

The decoder below, `cdc_arrow_decode.py`, reads the hex file from Step 5:

```python
#!/usr/bin/env python3
"""Decode pg_cdc_arrow messages. Usage: cdc_arrow_decode.py FILE (one hex message per line)"""
import datetime, struct, sys

TAGS = {2: "bool", 3: "int32", 4: "int64", 5: "float32", 6: "float64",
        7: "utf8", 8: "binary", 10: "timestamp_us", 16: "float32_list"}
EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
FIXED = {"int32": ("<i", 4), "int64": ("<q", 8), "float32": ("<f", 4), "float64": ("<d", 8)}

def pad8(n):
    return (n + 7) & ~7

def decode(buf, schema):
    pos = 0
    while pos < len(buf):
        marker, mlen = struct.unpack_from("<Ii", buf, pos)
        assert marker == 0xFFFFFFFF, "bad continuation marker"
        meta = buf[pos + 8:pos + 8 + mlen]
        pos += 8 + mlen
        kind, = struct.unpack_from("<i", meta, 0)
        if kind == 1:                                   # schema
            n, = struct.unpack_from("<i", meta, 4)
            p, schema[:] = 8, []
            for _ in range(n):
                ln, = struct.unpack_from("<i", meta, p); p += 4
                name = meta[p:p + ln].decode(); p += ln
                tag, param = struct.unpack_from("<ii", meta, p); p += 9
                schema.append((name, TAGS.get(tag, tag), param))
        elif kind == 2:                                 # record batch
            nrows, ncols = struct.unpack_from("<qi", meta, 4)
            cols = [struct.unpack_from("<iiqqq", meta, 16 + 32 * i) for i in range(ncols)]
            rows = [dict() for _ in range(nrows)]
            for (name, typ, param), (_n, _t, vlen, olen, dlen) in zip(schema, cols):
                valid = buf[pos:pos + vlen]; pos += pad8(vlen)
                offs = buf[pos:pos + olen]; pos += pad8(olen)
                data = buf[pos:pos + dlen]; pos += pad8(dlen)
                for r in range(nrows):
                    if not valid[r // 8] >> (r % 8) & 1:
                        rows[r][name] = None
                    elif typ in ("utf8", "binary"):
                        a, b = struct.unpack_from("<ii", offs, 4 * r)
                        rows[r][name] = data[a:b].decode() if typ == "utf8" else data[a:b]
                    elif typ == "bool":
                        rows[r][name] = bool(data[r // 8] >> (r % 8) & 1)
                    elif typ == "timestamp_us":
                        us, = struct.unpack_from("<q", data, 8 * r)
                        rows[r][name] = EPOCH + datetime.timedelta(microseconds=us)
                    elif typ == "float32_list":
                        rows[r][name] = list(struct.unpack_from("<%df" % param, data, 4 * param * r))
                    else:
                        fmt, size = FIXED[typ]
                        rows[r][name], = struct.unpack_from(fmt, data, size * r)
            yield from rows

if __name__ == "__main__":
    schema = []
    for line in open(sys.argv[1]):
        if line.strip():
            for row in decode(bytes.fromhex(line.strip()), schema):
                print(row)
```

```sh
python3 cdc_arrow_decode.py /var/spool/cdc/orders.hex
```

```text
{'id': 1, 'customer': 'kai', 'amount': 9.5, 'paid': True, 'at': datetime.datetime(2026, 12, 14, 10, 0, tzinfo=datetime.timezone.utc), 'note': '{"a": 1}'}
{'id': 2, 'customer': 'lea', 'amount': None, 'paid': False, 'at': datetime.datetime(2026, 12, 14, 11, 0, tzinfo=datetime.timezone.utc), 'note': None}
{'id': 2, 'customer': 'lea', 'amount': 12.25, 'paid': False, 'at': datetime.datetime(2026, 12, 14, 11, 0, tzinfo=datetime.timezone.utc), 'note': None}
```

## pg_kafka and pg_pipeline: preview, not functional in 22.0

**pg_kafka.** The SQL API installs and works: `kafka_consumer_create(name, broker_list, topic, consumer_group, offset_reset, batch_size)`, `kafka_consumer_start/stop()`, `kafka_consumer_status()`, `kafka_messages_poll()` and `kafka_messages_purge()`. The consumer background worker does not work in 22.0, however:

- It queries columns the extension's tables do not have, so it exits with `ERROR:  column "brokers" does not exist` about once a minute after `CREATE EXTENSION pg_kafka`.
- The prebuilt packages are built without a Kafka-protocol client library, so no messages are fetched in any case.
- `kinesis_stream_create()` consumers are not polled.

Do not add `pg_kafka` to `shared_preload_libraries` in 22.0. To feed broker messages into the database, run an external consumer that calls `queue_send()` or inserts rows directly. Nothing in this section was tested against a real broker.

**pg_pipeline.** You can define pipelines, tasks and dependencies with `pipeline_create()`, `pipeline_task_add()`, `pipeline_task_depend()` and `pipeline_run()`, and inspect them with `pipeline_status()`, `pipeline_list()` and `pipeline_history()`. The background worker (`shared_preload_libraries = 'pg_pipeline'`, with `pg_pipeline.database`, `pg_pipeline.check_interval` and `pg_pipeline.max_parallel`) starts, but in 22.0 it does not find the extension's tables. Runs therefore stay `pending` and their first tasks stay `ready`. Until this is fixed, chain dependent steps in one `pg_cronjobs` job (for example, a `DO` block or a procedure that runs the steps in order).

## Check that it works

1. Scheduler: `SELECT jobid, jobname, last_run, last_status, next_run FROM cron_job_status();` shows a `last_run` within the last minute for a `* * * * *` job, and `pg_cronjobs_job_run_details` grows.
2. Queue: `SELECT * FROM queue_stats('jobs');` changes as you receive and ack messages. A message you receive without acking is `ready` again within a minute of its timeout (with the `queue_redeliver` job).
3. Change stream: after an `INSERT`, `SELECT count(*) FROM pg_logical_slot_peek_binary_changes('orders_cdc', NULL, NULL);` is greater than 0, and the decoder prints the row.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `FATAL:  database "app" does not exist` from a background worker | `pg_cronjobs.database` names a missing database. Create it; the worker retries every 60 s. |
| Jobs never run, `cron_job_status()` shows them | The extension is installed in a database other than `pg_cronjobs.database`, or `pg_cronjobs` is not in `shared_preload_libraries` (look for the "background worker started" line in the log). |
| `ERROR:  invalid cron expression: "..."` | Five numeric fields only; no `@daily` or names; day of week 0-7. |
| `ERROR:  permission denied for table pg_cronjobs_jobs` | Only superusers should schedule jobs (see "Who the jobs run as"). |
| `ERROR:  insert or update on table "pg_queue_messages" violates foreign key constraint` | The queue does not exist: run `queue_create()` first. |
| `ERROR:  pg_queue: consumer group "x" is not subscribed to queue "y"` | Call `queue_subscribe('x', 'y')`. |
| Received messages never come back | Add the `queue_redeliver` job from Step 3. |
| `ERROR:  replication slots can only be used if "wal_level" >= "replica"` | Set `wal_level = replica` (and `max_wal_senders` above 0) and restart. |
| `pg_recvlogical: error: unrecognized streaming header` | Use the SQL functions in Step 5; the replication protocol does not work with this plugin in 22.0. |
| `ERROR:  option "x" = "y" is unknown` | The only plugin option is `batch_size`. |

## Reference

| Setting | Default | Takes effect | Meaning |
|---|---|---|---|
| `shared_preload_libraries` | empty | restart | must include `pg_cronjobs` for scheduled jobs |
| `pg_cronjobs.database` | `postgres` | reload | database whose `public.pg_cronjobs_jobs` the worker runs |
| `pg_cronjobs.check_interval` | `60` (s) | reload | how often the worker checks for due jobs (10-3600) |
| `wal_level` | `replica` | restart | `replica` or `logical` for `pg_cdc_arrow`; with `replica`, `effective_wal_level` becomes `logical` while a logical slot exists |
| `pg_kafka.database`, `pg_kafka.poll_interval_ms` | `postgres`, `1000` | reload | pg_kafka worker (not usable in 22.0) |
| `pg_pipeline.database`, `pg_pipeline.check_interval`, `pg_pipeline.max_parallel` | `postgres`, `5` (s), `4` | reload | pg_pipeline worker (does not run tasks in 22.0) |

Functions and objects used:

- **pg_cronjobs:** `cron_schedule(schedule, command) → int`, `cron_schedule_named(job_name, schedule, command) → int`, `cron_unschedule(job_id) → bool`, `cron_unschedule_named(job_name) → bool`, `cron_job_status()`, tables `pg_cronjobs_jobs` and `pg_cronjobs_job_run_details`.
- **pg_queue:** `queue_create(name, visibility_timeout = '30 seconds', retention_period = '7 days')`, `queue_drop(name)`, `queue_send(queue, body jsonb, headers jsonb = NULL) → bigint`, `queue_send_batch(queue, jsonb[]) → bigint`, `queue_receive(queue, batch_size = 1, visibility_timeout = NULL)`, `queue_ack(queue, msg_id) → bool`, `queue_nack(queue, msg_id) → bool`, `queue_purge(queue) → bigint`, `queue_stats(queue)`, `queue_subscribe(group, queue)`, `queue_poll(group, queue, batch_size = 1)`, `queue_commit_offset(group, queue, offset)`.
- **pg_cdc_arrow:** output plugin name `pg_cdc_arrow`, option `batch_size` (default 1000). Use the core functions `pg_create_logical_replication_slot()`, `pg_logical_slot_get_binary_changes()`, `pg_logical_slot_peek_binary_changes()` and `pg_drop_replication_slot()`.
