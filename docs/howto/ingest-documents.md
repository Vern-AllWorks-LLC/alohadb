# Ingest files and extract data into tables

Have an LLM read invoices, forms and reports (PDF, Word, Excel, PowerPoint, legacy Office, images, text) and insert their data into your own tables with `pg_docextract`, and load structured files (CSV, JSON Lines, Parquet) directly with `pg_parquetio`.

## What you need

- AlohaDB 22.1 unpacked in `/opt/alohadb`, with a data directory in `/opt/alohadb/data` and a database `app`.
- **AlohaDB Pro** with a licence that includes the feature `docextract`. `pg_docextract` is part of the licensed add-on: get the package at https://vernallworks.com/pro.php and a licence key from Vern AllWorks (info@vernallworks.com).
- An LLM endpoint configured in `pg_nl2sql` (endpoint, API key, model). Follow Steps 1 to 3 of [Connect AlohaDB to an LLM](connect-an-llm.md) first.
- PL/Python (`plpython3u`): the prebuilt AlohaDB packages include it with their own Python runtime.
- On the database server: `pdftotext` (poppler) for PDF text, and LibreOffice for `.doc`, `.xls`, `.ppt`, `.rtf`, `.odt`, `.ods` and `.odp` files. PDFs and images can also go to the model as files (Anthropic endpoints), which needs neither.
- A superuser for the setup steps (`/opt/alohadb/bin/psql -p 5432 -d app`). The structured-file part (Step 11) needs only the public `pg_parquetio` extension.

Every extraction makes one LLM call per document (or per chunk of a long one), sends the document's content to the endpoint, and costs money.

## Step 1 — Install the converters

Debian or Ubuntu:

```sh
sudo apt-get install --no-install-recommends poppler-utils \
     libreoffice-writer-nogui libreoffice-calc-nogui libreoffice-impress-nogui
```

RHEL, Rocky, Alma or Fedora:

```sh
sudo dnf install poppler-utils libreoffice-writer libreoffice-calc libreoffice-impress
```

Check that the server's operating-system user finds them:

```sh
which pdftotext soffice
```

`pg_docextract` looks for `soffice` or `libreoffice` and `pdftotext` on the server's `PATH` and in the usual install locations (`/usr/local/bin`, `/opt/libreoffice*/program`). If yours are elsewhere, set the paths in Step 2.

## Step 2 — Create the extension and choose an archive directory

After a successful extraction, the document is copied to an archive directory as `YYYY-MM-DD/<file name>`. This keeps documents out of the database and its backups. The default is a `docextract-archive` directory next to the data directory, here `/opt/alohadb/docextract-archive` (the server user must be allowed to create it). To put it somewhere else, create a directory the server user can write to and add it to `/opt/alohadb/data/postgresql.conf`:

```ini
docextract.archive_dir = '/srv/docextract-archive'
#docextract.soffice_path = '/opt/libreoffice/program/soffice'   # only if not found automatically
#docextract.pdftotext_path = '/usr/bin/pdftotext'
#docextract.model = 'claude-sonnet-5-5'      # extraction model; empty = pg_nl2sql.model
```

These take effect on reload: `SELECT pg_reload_conf();`. Then, in the database:

```sql
CREATE EXTENSION pg_docextract CASCADE;     -- also creates pg_nl2sql and plpython3u
SELECT docextract_license() ->> 'status';   -- valid
```

## Step 3 — Create the target tables

The JSON schema that the model fills in is generated from ordinary tables. It uses their column types, `NOT NULL`, enum values, and table and column comments, so good comments give better results. A child table with a foreign key to a parent in the same list is nested under the parent, and its foreign key columns are filled in from the inserted parent row. Identity, serial and generated columns are left to the database.

```sql
CREATE TABLE invoices (
    id           int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    invoice_no   text NOT NULL UNIQUE,
    invoice_date date NOT NULL,
    vendor       text NOT NULL,
    currency     char(3) NOT NULL,
    total        numeric(12,2) NOT NULL,
    po_number    text,
    source_file  text);
COMMENT ON TABLE invoices IS 'Supplier invoices';
COMMENT ON COLUMN invoices.currency IS 'ISO 4217 code, e.g. USD';

CREATE TABLE invoice_lines (
    invoice_id  int NOT NULL REFERENCES invoices (id),
    description text NOT NULL,
    qty         numeric NOT NULL,
    unit_price  numeric(12,2) NOT NULL,
    amount      numeric(12,2) NOT NULL);
COMMENT ON TABLE invoice_lines IS 'One row per invoice line item';
```

Nullable columns are optional: the model is told to use null when the document does not give a value, instead of guessing.

## Step 4 — Check what the model will see

The examples read files from the server's file system with `pg_read_binary_file()`, which needs a superuser or a member of `pg_read_server_files`. The files must also be readable by the server's operating-system user. Step 8 shows how clients send files instead.

The text sent to the model:

```sql
SELECT docextract_text(pg_read_binary_file('/data/in/INV-1001.docx'), 'INV-1001.docx');
```

```sh
 Harbor Office Supply
 INVOICE
 Invoice number: INV-1001
 Date: 2026-11-03
 Bill to: Vern AllWorks LLC
 Item | Qty | Unit price (USD) | Amount
 A4 paper, box of 5 reams | 4 | 32.50 | 130.00
 ...
```

The format comes from the file name extension. PDFs are split into `## Page N` sections, spreadsheets into `## Sheet: <name>`, and presentations into `## Slide N`. The schema the model fills in:

```sql
SELECT jsonb_pretty(docextract_schema('{invoices,invoice_lines}', skip => '{source_file}'));
```

## Step 5 — Try a dry run

`dry_run => true` calls the model and returns what it extracted, without inserting or archiving anything. The call is billed like any other.

```sql
SELECT jsonb_pretty(docextract_into('{invoices,invoice_lines}',
         pg_read_binary_file('/data/in/INV-1001.docx'), 'INV-1001.docx', dry_run => true));
```

```json
{
    "rows": {},
    "chunks": 1,
    "method": "text",
    "run_id": 1,
    "extracted": {
        "invoices": [
            {
                "total": 458.98,
                "vendor": "Harbor Office Supply",
                "currency": "USD",
                "po_number": null,
                "invoice_no": "INV-1001",
                "invoice_date": "2026-11-03",
                "invoice_lines": [
                    {"qty": 4, "amount": 130.00, "unit_price": 32.50, "description": "A4 paper, box of 5 reams"},
                    {"qty": 2, "amount": 179.98, "unit_price": 89.99, "description": "Toner cartridge"},
                    {"qty": 1, "amount": 149.00, "unit_price": 149.00, "description": "USB-C dock"}
                ]
            }
        ]
    },
    "archived_path": null
}
```

If a value comes out wrong, add guidance with `instructions => 'amounts are in thousands'` or improve the column comments.

## Step 6 — Extract and insert

```sql
SELECT docextract_into('{invoices,invoice_lines}', pg_read_binary_file('/data/in/INV-1001.docx'),
                       'INV-1001.docx', source_column => 'source_file');
```

```json
{"rows": {"invoices": 1, "invoice_lines": 3}, "chunks": 1, "method": "text", "run_id": 2,
 "archived_path": "/srv/docextract-archive/2026-12-14/INV-1001.docx"}
```

`source_column` names a column that receives the file name, so you can find a document's rows later. All rows of one document are inserted in one go: if the table rejects a value (a malformed date, a duplicate key), the call raises the error and nothing from that document is inserted.

**Methods.** `method => 'auto'` (the default) sends PDFs of up to 30 MB and images (PNG, JPEG, GIF, WebP) to the model as files when the endpoint uses the Anthropic shape, and everything else as text. `'text'` always converts to text (PDFs through `pdftotext`). `'native'` always sends the file (PDF and images only). The `method` field of the result shows what was used.

**Archive.** Files in the archive are never overwritten. The same document again reuses its archived file, and a different document with the same name is stored as `name (2).pdf`. If the archive cannot be written, the extraction still succeeds with a warning. `SET docextract.archive = off;` turns archiving off for a session. The file is written when `docextract_into` finishes, so if the calling transaction rolls back, the archived copy stays.

## Step 7 — Process documents in the background

Queue documents and return at once; a worker does the LLM calls later. Jobs run as the role that queued them.

```sql
SELECT docextract_enqueue('{invoices,invoice_lines}', pg_read_binary_file('/data/in/INV-1004.xlsx'),
                          'INV-1004.xlsx', source_column => 'source_file');      -- returns the job id
SELECT job_id, status, result -> 'rows' AS rows, error
  FROM docextract_process_queue(max_items => 10, max_attempts => 3);
```

```sh
 job_id | status  |                  rows                  | error
--------+---------+----------------------------------------+-------
      1 | done    | {"invoices": 1, "invoice_lines": 1}    |
```

Each job runs in its own subtransaction. Concurrent workers skip each other's jobs. A failed job goes back to `pending` and is retried after 2, 4, 8 ... minutes, and is marked `failed` after `max_attempts`. When a job is done and its document is archived, the document's bytes are removed from `docextract_jobs`.

To run the queue every minute, use `pg_cronjobs`. It needs a restart, because its worker is loaded at server start:

```ini
shared_preload_libraries = 'pg_cronjobs'      # add to the existing list, if any
pg_cronjobs.database = 'app'
```

```sql
CREATE EXTENSION pg_cronjobs;
SELECT cron_schedule_named('docextract_queue', '* * * * *',
                           'SELECT count(*) FROM docextract_process_queue(max_items => 20)');
SELECT jobname, last_run, last_status FROM cron_job_status();
```

A scheduled command runs as the role that scheduled it, in the database it was scheduled in. Scheduled by a superuser, as here, this one job processes the documents queued by every role (each document job still runs as the role that queued it).

Job status and housekeeping:

```sql
SELECT status, attempts, error, archived_path FROM docextract_job(1);
SELECT docextract_purge_jobs(older_than => '30 days', include_failed => false);   -- returns the number removed
```

## Step 8 — Send files from clients

**From psql on a client machine**, without server file access, encode the file locally:

```sql
\set doc `base64 -w0 INV-1005.pptx`
SELECT docextract_into_base64('{invoices,invoice_lines}', :'doc', 'INV-1005.pptx', source_column => 'source_file');
```

**Over HTTP**, with the `pg_restapi` function-call API (`pg_restapi.rpc_schemas` must include the schema of the extension, here `public`). Give the API key's role the functions and `INSERT` on the tables:

```sql
CREATE ROLE dx_app NOLOGIN;
SELECT docextract_grant('dx_app');
GRANT SELECT, INSERT ON invoices, invoice_lines TO dx_app;
SELECT pg_restapi_create_key('extractor', 'dx_app', '90 days');     -- shown once
```

```sh
printf '{"tables": ["invoices", "invoice_lines"], "filename": "INV-1005.pptx", "data_base64": "%s"}' \
  "$(base64 -w0 INV-1005.pptx)" > request.json
curl -s -X POST http://localhost:8432/rpc/docextract_into_base64 \
  -H "Authorization: Bearer $API_KEY" -H 'Content-Type: application/json' --data @request.json
```

```json
{"rows": {"invoices": 1}, "chunks": 1, "method": "text", "run_id": 11, "archived_path": "/srv/docextract-archive/2026-12-14/INV-1005.pptx"}
```

Request bodies are limited by `pg_restapi.max_body_size` (default 16 MB; base64 adds a third to the file size). `POST /rpc/docextract_enqueue_base64` (same arguments, returns the job id) and `POST /rpc/docextract_job` with `{"job_id": 3}` give the background version.

**From file storage.** If users upload files through the storage API (`pg_storage`, see the [REST API guide](rest-api.md)) with `pg_restapi.storage_backend = 'database'`, the bytes are in `storage.object_blobs`. A superuser job can queue new uploads:

```sql
SELECT docextract_enqueue('{invoices,invoice_lines}', b.data, storage.filename(o.name), source_column => 'source_file')
  FROM storage.objects o
  JOIN storage.object_blobs b ON b.object_id = o.id AND b.version = o.version
 WHERE o.bucket_id = 'inbox' AND o.name = '2026/INV-1002.pdf';
```

## Step 9 — Long documents

Documents whose text is longer than `docextract.max_chunk_chars` (default 120000 characters) are split at page, sheet and slide boundaries (then at paragraphs). Each part is one LLM call ("This is part 2 of 3 ..."), and the results are merged. A row repeated at a boundary is stored once. The result's `chunks` shows how many calls were made:

```sql
SET docextract.max_chunk_chars = 60000;     -- smaller parts, for models with a small context
SET docextract.max_tokens = 32000;          -- output cap per call (default 16000)
```

A PDF sent as a file (`native`) is never split. The request is limited by `pg_nl2sql.max_request_size` (default 64 MB). The file is sent base64-encoded, a third larger than the file, so the default fits PDFs up to about 45 MB. For larger PDFs a superuser can raise the setting (up to 512 MB, if your endpoint accepts that much), or use `method => 'text'`.

## Step 10 — Check runs and re-process a document

Every call leaves a row in `docextract_runs` (each role sees only its own):

```sql
SELECT id, filename, method, chunks, rows, status, archived_path FROM docextract_runs ORDER BY id DESC LIMIT 5;
```

```sh
 id |   filename    | method | chunks |                rows                 | status  |                 archived_path
----+---------------+--------+--------+-------------------------------------+---------+------------------------------------------------
  2 | INV-1001.docx | text   |      1 | {"invoices": 1, "invoice_lines": 3} | done    | /srv/docextract-archive/2026-12-14/INV-1001.docx
  1 | INV-1001.docx | text   |      1 | {}                                  | dry run |
```

A call that fails is rolled back with its run row; queued jobs keep the error in `docextract_jobs.error`. To re-process a document, for example after improving the column comments, delete its rows and extract it again from the archive in one transaction:

```sql
SELECT archived_path FROM docextract_runs WHERE filename = 'INV-1004.xlsx' AND status = 'done'
 ORDER BY id DESC LIMIT 1 \gset
BEGIN;
DELETE FROM invoice_lines WHERE invoice_id IN (SELECT id FROM invoices WHERE source_file = 'INV-1004.xlsx');
DELETE FROM invoices WHERE source_file = 'INV-1004.xlsx';
SELECT docextract_into('{invoices,invoice_lines}', pg_read_binary_file(:'archived_path'), 'INV-1004.xlsx',
                       source_column => 'source_file');
COMMIT;
```

To retry a failed queued job right away: `UPDATE docextract_jobs SET status = 'pending', attempts = 0, not_before = now() WHERE id = 2;`.

## Step 11 — Structured files without an LLM

CSV, JSON Lines and Parquet files need no model: read them with `pg_parquetio` and insert with SQL. The files must be in a directory listed in `pg_parquetio.allowed_paths` (superuser setting, default `/tmp`; reload):

```ini
pg_parquetio.allowed_paths = '/data/in'
```

```sql
CREATE EXTENSION pg_parquetio;
CREATE TABLE bank_lines (booked date, description text, amount numeric(12,2));
INSERT INTO bank_lines
SELECT (r ->> 'date')::date, r ->> 'description', (r ->> 'amount')::numeric
  FROM read_csv('/data/in/statement.csv', ',', true) r;           -- one jsonb per row
SELECT * FROM read_json('/data/in/stock.jsonl');                   -- JSON Lines: one object per line
SELECT * FROM read_parquet_typed('/data/in/bank.parquet')
         AS t(booked date, description text, amount numeric(12,2));
```

The `pg_parquetio` section of the AlohaDB README covers Parquet foreign tables, S3 and HTTP sources, and writing Parquet.

## Check that it works

```sql
SELECT docextract_license() ->> 'status';                                     -- valid
SELECT docextract_into('{invoices}', convert_to('Invoice T-1 from Test Ltd, 2026-12-01, total 10.00 USD', 'UTF8'),
                       'test.txt', dry_run => true) -> 'extracted';
SELECT count(*) FROM docextract_jobs WHERE status = 'pending';
```

## Troubleshooting

| Message | Cause and fix |
|---|---|
| `this function requires an AlohaDB Pro licence (feature "docextract")` | Put the licence file in the data directory (see [Connect AlohaDB to an LLM](connect-an-llm.md)). |
| `pg_nl2sql.endpoint is not configured` | Configure the LLM endpoint first. |
| `permission denied for function docextract_into` | Nothing is granted to `PUBLIC`: `SELECT docextract_grant('role');` plus `INSERT` on the tables. |
| `unsupported file type ".zip"` (`HINT: Supported: docx, xlsx, ...`) | Not a supported format; images need `method => 'native'` and an Anthropic endpoint. |
| `duplicate key value violates unique constraint "invoices_invoice_no_key"` | The document was already extracted; nothing was inserted. Re-process as in Step 10. |
| `invalid input syntax for type date: "20 Nov"` | The model returned a value the column rejects; add `instructions` or a column comment. |
| `WARNING: could not archive "n.txt": ...` with `HINT: Check docextract.archive_dir` | The archive directory is missing or not writable by the server user; the rows were inserted anyway. |
| `LLM request of N bytes exceeds pg_nl2sql.max_request_size (65536 kB)` | A large PDF was sent as a file: raise `pg_nl2sql.max_request_size` (superuser) or use `method => 'text'`. |
| `method native is for PDF and image files` | Use `auto` or `text` for other formats. |
| Queue error `invalid input syntax for type json` | The model's reply was not JSON (for example an endpoint without structured output). Check the endpoint and model. |
| `file path "/etc/passwd" is not in allowed directories` | Add the directory to `pg_parquetio.allowed_paths`. |

If `docextract.soffice_path` or `docextract.pdftotext_path` points to a program that does not exist, the usual locations are searched instead, so check `which soffice pdftotext` as the server user when conversions behave unexpectedly.

## Reference

### Settings

| Name | Default | When it takes effect | Meaning |
|---|---|---|---|
| `docextract.archive_dir` | empty: `docextract-archive` next to the data directory | reload | archive for processed documents |
| `docextract.soffice_path` | empty: found automatically | reload | LibreOffice program |
| `docextract.pdftotext_path` | empty: found automatically | reload | `pdftotext` program |
| `docextract.archive` | `on` | any session | archive documents after extraction |
| `docextract.max_chunk_chars` | `120000` | any session | longest text sent in one call |
| `docextract.max_tokens` | `16000` | any session | output cap per call |
| `docextract.model` | empty: `pg_nl2sql.model` | any session | extraction model |
| `pg_parquetio.allowed_paths` | `/tmp` | reload (superuser) | directories `pg_parquetio` may read and write |

### Functions

| Function | Purpose |
|---|---|
| `docextract_into(tables, data, filename, instructions, method, source_column, dry_run, model)` | extract and insert; returns `run_id`, `method`, `chunks`, `rows`, `archived_path` (and `extracted` for a dry run) |
| `docextract_into_base64(tables, data_base64, filename, ...)` | the same with base64 text (HTTP API, SDKs) |
| `docextract_enqueue(tables, data, filename, instructions, method, source_column, model)`, `docextract_enqueue_base64(...)` | queue a document; returns the job id |
| `docextract_process_queue(max_items DEFAULT 10, max_attempts DEFAULT 3)` | process due jobs |
| `docextract_job(job_id)` | status of one of your jobs |
| `docextract_purge_jobs(older_than DEFAULT '30 days', include_failed DEFAULT false)` | delete old finished jobs |
| `docextract_text(data, filename)` | the text sent to the model |
| `docextract_schema(tables, skip)` | the generated JSON schema |
| `docextract_grant(role)` | grant the `pg_docextract` and `pg_nl2sql` functions and the run/job tables to a role |
| `docextract_license()` | licence status |
| `read_csv(path, delimiter, has_header)`, `read_json(path)`, `read_parquet_typed(path) AS t(...)` | `pg_parquetio` readers |

Tables: `docextract_runs` (one row per call) and `docextract_jobs` (the queue), both with row-level security by role.

### Related guides

- [Connect AlohaDB to an LLM](connect-an-llm.md): endpoint, API key, `pg_llm_complete()`.
- [REST API](rest-api.md): API keys, `/rpc` and file storage.
- [Retrieval-augmented generation](rag.md): embed the text of documents for search.
