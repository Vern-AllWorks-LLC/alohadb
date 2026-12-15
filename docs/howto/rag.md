# Retrieval-augmented generation (RAG) in AlohaDB

Store documents, split them into chunks in SQL, keep their embeddings up to date automatically, retrieve the best chunks with vector and keyword search, and have an LLM answer from them.

## What you need

- AlohaDB 22.1 unpacked in `/opt/alohadb`, data directory `/opt/alohadb/data`, a database `app` and a superuser connection (`psql -p 5432 -d app`).
- An **embeddings service** the database server can reach over `http://` or `https://` that answers the OpenAI-compatible `POST /v1/embeddings` shape (`{"model", "input"}` in, `{"data": [{"embedding": [...]}]}` out). `pg_http` checks `https://` certificates against the system CA bundle.
- For the generation step in SQL (Step 7): **AlohaDB Pro**, the licensed add-on that contains `pg_nl2sql` and its `pg_llm_complete()` function (licence key from Vern AllWorks, info@vernallworks.com; packages at https://vernallworks.com/pro.php), with the LLM endpoint configured as in [Connect AlohaDB to an LLM](connect-an-llm.md). Without Pro, everything up to retrieval works, and your application makes the LLM call (Step 7 shows how).
- Optional: `pg_cronjobs` in `shared_preload_libraries` to embed new and changed chunks in the background (needs a restart).

Everything except `pg_llm_complete()` is in the public AlohaDB build. The `vector` type, the `hnsw` and `ivfflat` index methods and the `<->` (L2), `<=>` (cosine), `<#>` (negative inner product) and `<+>` (L1) operators are part of the core server: no `CREATE EXTENSION` is needed for them.

## Step 1 — Create the tables

One row per document, one row per chunk. The chunk table carries a generated `tsvector` for keyword search.

```sql
CREATE EXTENSION pg_http;
CREATE EXTENSION pg_embeddings;

CREATE TABLE documents (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    title      text NOT NULL,
    source_url text,
    lang       text NOT NULL DEFAULT 'en',
    body       text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE chunks (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    document_id bigint NOT NULL REFERENCES documents (id) ON DELETE CASCADE,
    chunk_no    int    NOT NULL,
    content     text   NOT NULL,
    tsv         tsvector GENERATED ALWAYS AS (to_tsvector('english', content)) STORED,
    UNIQUE (document_id, chunk_no)
);
CREATE INDEX ON chunks USING gin (tsv);
```

`pg_embeddings` needs a single-column primary key (or unique index) on the table it tracks; `chunks.id` is that key.

## Step 2 — Chunk documents in SQL

`rag_split()` splits a text at blank lines and packs paragraphs into chunks of at most `max_chars` characters, repeating the last `overlap_paras` paragraphs of a chunk at the start of the next one when they fit. A single paragraph longer than `max_chars` stays one chunk.

```sql
CREATE FUNCTION rag_split(body text, max_chars int DEFAULT 1200, overlap_paras int DEFAULT 1)
RETURNS TABLE (chunk_no int, content text)
LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    paras text[] := ARRAY(SELECT btrim(p) FROM regexp_split_to_table(body, E'\\n\\s*\\n') AS p
                          WHERE btrim(p) <> '');
    cur   text[] := '{}';
    n     int := 0;
    i     int;
BEGIN
    FOR i IN 1 .. coalesce(array_length(paras, 1), 0) LOOP
        IF cardinality(cur) > 0
           AND length(array_to_string(cur || paras[i], E'\n\n')) > max_chars THEN
            n := n + 1;
            chunk_no := n; content := array_to_string(cur, E'\n\n');
            RETURN NEXT;
            cur := cur[greatest(cardinality(cur) - overlap_paras + 1, 1):cardinality(cur)];
            WHILE cardinality(cur) > 0
                  AND length(array_to_string(cur || paras[i], E'\n\n')) > max_chars LOOP
                cur := cur[2:];
            END LOOP;
        END IF;
        cur := cur || paras[i];
    END LOOP;
    IF cardinality(cur) > 0 THEN
        n := n + 1;
        chunk_no := n; content := array_to_string(cur, E'\n\n');
        RETURN NEXT;
    END IF;
END;
$$;
```

A trigger keeps the chunks in step with the documents. It updates chunks in place by `(document_id, chunk_no)` and only when their text changed, so editing one paragraph re-embeds only the chunks that contain it:

```sql
CREATE FUNCTION rag_rechunk() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO chunks (document_id, chunk_no, content)
    SELECT NEW.id, s.chunk_no, s.content FROM rag_split(NEW.body) s
    ON CONFLICT (document_id, chunk_no)
       DO UPDATE SET content = EXCLUDED.content
       WHERE chunks.content IS DISTINCT FROM EXCLUDED.content;
    DELETE FROM chunks c
     WHERE c.document_id = NEW.id
       AND c.chunk_no > (SELECT coalesce(max(s.chunk_no), 0) FROM rag_split(NEW.body) s);
    RETURN NULL;
END;
$$;

CREATE TRIGGER documents_rechunk
    AFTER INSERT OR UPDATE OF body ON documents
    FOR EACH ROW EXECUTE FUNCTION rag_rechunk();
```

Deleting a document deletes its chunks (`ON DELETE CASCADE`), and `pg_embeddings` then drops their vectors.

## Step 3 — Connect the embedding model

`pg_embeddings` calls any SQL function `fn(text) RETURNS vector` (or `fn(text[]) RETURNS vector[]` for batches). This one posts to the embeddings service with `pg_http`. The URL, model and API key live in a table only superusers can read, and the function is `SECURITY DEFINER`, so application roles can embed queries without seeing the key. `SET pg_http.enabled = on` turns on outbound HTTP for this function only; `pg_http` stays off everywhere else.

```sql
CREATE SCHEMA rag_private;
REVOKE ALL ON SCHEMA rag_private FROM PUBLIC;
CREATE TABLE rag_private.settings (key text PRIMARY KEY, value text NOT NULL);
INSERT INTO rag_private.settings VALUES
    ('embed_url',   'http://127.0.0.1:8080/v1/embeddings'),   -- or an https:// URL
    ('embed_model', 'my-embedder'),
    ('embed_key',   'YOUR_EMBEDDINGS_API_KEY');

CREATE FUNCTION rag_embed(input text) RETURNS vector
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER
SET search_path = pg_catalog, public
SET pg_http.enabled = on
AS $$
DECLARE
    cfg  jsonb := (SELECT jsonb_object_agg(key, value) FROM rag_private.settings);
    r    record;
BEGIN
    SELECT * INTO r FROM http_post(
        cfg->>'embed_url',
        jsonb_build_object('model', cfg->>'embed_model', 'input', input)::text,
        jsonb_build_object('Content-Type', 'application/json',
                           'Authorization', 'Bearer ' || (cfg->>'embed_key')),
        30000);
    IF r.status <> 200 THEN
        RAISE EXCEPTION 'embeddings endpoint returned HTTP %: %', r.status, left(r.body, 200);
    END IF;
    RETURN (r.body::jsonb #>> '{data,0,embedding}')::vector;
END;
$$;
REVOKE ALL ON FUNCTION rag_embed(text) FROM PUBLIC;

SELECT vector_dims(rag_embed('hello world')) AS dims;
```

```sh
 dims
------
  384
```

Run the `INSERT` from a script file rather than typing the key at the `psql` prompt, so it stays out of your shell and psql history. Note the dimension: the rest of this guide uses `384`; use your model's number everywhere it appears.

## Step 4 — Let pg_embeddings maintain the embeddings

Register the model (name, version, dimensions, metric, embed function) and track the `chunks` table:

```sql
SELECT embedding_model_register('docs-embed', 'v1', 384, 'cosine', 'rag_embed(text)');
SELECT embedding_track('chunks', 'id', 'content', 'docs-embed', 'v1');
```

`embedding_track()` creates the store table `chunks_embeddings` (`key`, `model_id`, `embedding`, `content_hash`, `status`, ...), a partial HNSW index for this model (`chunks_embeddings_m1_hnsw_idx`, `vector_cosine_ops`; pass `index_method => 'ivfflat'` or `'none'` as the sixth argument to change that) and triggers on `chunks`. From now on every insert, update or delete of a chunk queues it. The vectors are computed by `embedding_process()`, outside the writing transaction:

```sql
INSERT INTO documents (title, body) VALUES
('Password reset', E'To reset your password, open Settings and choose Security.\n\nClick "Reset password" and follow the link we e-mail you. The link expires after 30 minutes.\n\nIf you do not receive the e-mail, check your spam folder or contact support.'),
('Billing', E'Invoices are issued on the first day of each month.\n\nYou can download every invoice as PDF from the Billing page.\n\nRefunds are processed within 5 business days.'),
('Two-factor authentication', E'Two-factor authentication adds a one-time code to your sign-in.\n\nEnable it under Settings, Security, Two-factor. Keep your recovery codes in a safe place: they are the only way back in if you lose your phone.');

SELECT embedding_process(500);              -- embeds up to 500 queued chunks: returns 3
```

When a document changes, its changed chunks become `stale` and are queued again; unchanged chunks (same content hash) are not re-embedded:

```sql
UPDATE documents SET body = replace(body, '30 minutes', '2 hours') WHERE id = 1;
SELECT * FROM embedding_status('chunks');
```

```sh
     model     | active | status | count
---------------+--------+--------+-------
 docs-embed@v1 | t      | queued |     1
 docs-embed@v1 | t      | ready  |     2
 docs-embed@v1 | t      | stale  |     1
```

A stale vector stays searchable until `embedding_process()` replaces it. Run the processing in the background with `pg_cronjobs`. In `postgresql.conf` (restart needed):

```ini
shared_preload_libraries = 'pg_cronjobs'     # add to the existing list, comma-separated
pg_cronjobs.database = 'app'
```

```sql
CREATE EXTENSION pg_cronjobs;
SELECT cron_schedule_named('embed-chunks', '* * * * *', 'SELECT embedding_process(500)');
```

The job runs as the role that scheduled it. Several `embedding_process()` calls can run at once (they skip each other's rows); each call is one transaction, so keep the batch moderate when the embeddings service is slow. A chunk whose embedding fails keeps `attempts` and `last_error` in `embedding_queue` and is retried on the next run; after 5 failures it shows as `failed` in `embedding_status()`.

## Step 5 — Retrieve

**Vector search.** `embedding_search_text()` embeds the question with the active model and returns the nearest chunks (`key` is the chunk id as text, `distance` is the cosine distance):

```sql
SELECT s.key, s.distance, c.content
  FROM embedding_search_text('chunks', 'how do I reset my password', 3) s
  JOIN chunks c ON c.id = s.key::bigint;
```

`embedding_search('chunks', query_vector, k)` does the same for a vector you already have.

**Hybrid search.** `embedding_hybrid_search()` runs a vector search and a full-text search (`websearch_to_tsquery` + `ts_rank_cd`) in one statement and fuses the two rankings with Reciprocal Rank Fusion (`score = 1/(rrf_k + vector_rank) + 1/(rrf_k + text_rank)`). `text_column => 'tsv'` uses the stored `tsvector`; `filter` is a SQL condition on the chunk row applied to both lists:

```sql
SELECT * FROM embedding_hybrid_search('chunks', rag_embed('reset password e-mail'),
                                      'reset password e-mail', 3,
                                      text_column => 'tsv',
                                      filter => $$document_id IN (SELECT id FROM documents WHERE lang = 'en')$$);
```

```sh
 key |        score         | vector_rank | text_rank
-----+----------------------+-------------+-----------
 1   |  0.03278688524590164 |           1 |         1
 2   | 0.016129032258064516 |           2 |
 3   | 0.015873015873015872 |           3 |
```

The filter is pasted into the query and runs with the caller's privileges and row-level security. Never build it from end-user input.

**BM25 instead of `ts_rank_cd`.** `pg_embeddings` ranks keywords with PostgreSQL's `ts_rank_cd`. To rank them with BM25 from `pg_ftsearch`, fuse the lists yourself. `search_bm25()` scores one document at a time with fixed corpus statistics (average length 256, constant IDF), so it mostly rewards term frequency against document length:

```sql
CREATE EXTENSION pg_ftsearch;

CREATE FUNCTION rag_hybrid_bm25(question text, k int DEFAULT 5)
RETURNS TABLE (chunk_id bigint, score float8, vector_rank bigint, keyword_rank bigint)
LANGUAGE sql STABLE
AS $$
WITH q AS MATERIALIZED (
    SELECT rag_embed(question) AS v, websearch_to_tsquery('english', question) AS tq),
vec AS (
    SELECT s.key::bigint AS id, row_number() OVER (ORDER BY s.distance, s.key) AS r
      FROM embedding_search('chunks', (SELECT v FROM q), 40) s),
kw AS (
    SELECT c.id, row_number() OVER (ORDER BY search_bm25(c.tsv, q.tq) DESC, c.id) AS r
      FROM chunks c, q
     WHERE c.tsv @@ q.tq
     ORDER BY search_bm25(c.tsv, q.tq) DESC, c.id
     LIMIT 40)
SELECT coalesce(vec.id, kw.id),
       coalesce(1.0 / (60 + vec.r), 0) + coalesce(1.0 / (60 + kw.r), 0),
       vec.r, kw.r
  FROM vec FULL JOIN kw ON kw.id = vec.id
 ORDER BY 2 DESC, 1
 LIMIT k
$$;
```

`embedding_search()` supplies the 40 nearest chunks of the active model through the HNSW index; the keyword list adds the 40 best BM25 matches.

## Step 6 — Tune the vector index

`embedding_track()` builds the HNSW index with the defaults (`m = 16`, `ef_construction = 64`). To build it with other options, replace it; keep the same expression and `WHERE` clause so the search functions can use it:

```sql
SET maintenance_work_mem = '1GB';             -- the build is much faster when the graph fits
DROP INDEX chunks_embeddings_m1_hnsw_idx;
CREATE INDEX chunks_embeddings_m1_hnsw_idx ON chunks_embeddings
    USING hnsw ((embedding::vector(384)) vector_cosine_ops)
    WITH (m = 24, ef_construction = 128)
    WHERE model_id = 1;
```

| Index option (`WITH`) | Default | Effect |
|---|---|---|
| `m` (hnsw) | 16 (2-100) | links per node: higher means better recall, bigger index, slower build |
| `ef_construction` (hnsw) | 64 (4-1000) | candidate list while building: higher means a better graph, slower build |
| `lists` (ivfflat) | 100 (1-32768) | number of clusters: about rows / 1000 up to 1M rows, sqrt(rows) above |

At query time, `hnsw.ef_search` (default 40) is the main recall/speed knob: keep it at least `k`, and raise it until recall stops improving. For IVFFlat, `ivfflat.probes` (default 1) is the number of clusters searched; about sqrt(`lists`) is a good start. When a `WHERE` filter removes many candidates, set `hnsw.iterative_scan = relaxed_order` (or `ivfflat.iterative_scan`) so the scan continues until it has `k` rows, bounded by `hnsw.max_scan_tuples` / `ivfflat.max_probes`. See the Reference for all settings.

Set them per session, per role (`ALTER ROLE app_rag SET hnsw.ef_search = 100`) or in `postgresql.conf` with a reload. The operator classes are `vector_cosine_ops`, `vector_l2_ops`, `vector_ip_ops` (hnsw and ivfflat) and `vector_l1_ops` (hnsw only). Both index methods handle up to 2000 dimensions.

An IVFFlat index learns its clusters from the rows present when it is built: create it (or `REINDEX` it) after the data is loaded, not on an empty table. HNSW has no such step and is the better default.

To check that a query uses the index, run it with `EXPLAIN` on a realistic amount of data (with only a few rows the planner prefers a plain sort): the plan must show `Index Scan using chunks_embeddings_m1_hnsw_idx` with `Order By: ((embedding)::vector(384) <=> ...)`. The `embedding_search*()` and `embedding_hybrid_search()` functions use it. In your own queries, write the query vector as a value computed once, such as `(SELECT v FROM q)` from a `MATERIALIZED` CTE: ordering by a volatile call such as `rag_embed(...)` directly makes the planner skip the index.

### Later: change the embedding model

Register the new version, embed everything with it next to the old one, then switch searches over. Searches keep using v1 until the promote:

```sql
SELECT embedding_model_register('docs-embed', 'v2', 384, 'cosine', 'rag_embed(text)');
SELECT embedding_reembed('chunks', 'docs-embed', 'v1', 'docs-embed', 'v2');   -- queues every chunk
SELECT embedding_process(500);                                               -- repeat until nothing is queued
SELECT embedding_promote('chunks', 'docs-embed', 'v2');                      -- searches now use v2
SELECT embedding_untrack('chunks', 'docs-embed', 'v1');                      -- drop v1 vectors and index
```

The new model gets a new `model_id` and its own index (`chunks_embeddings_m2_hnsw_idx`): recreate a custom index from Step 6 for it (`model_id = 2`, the new dimension).

## Step 7 — Generate the answer

`rag_context()` turns the best chunks into numbered sources. It is the part both variants below share:

```sql
CREATE FUNCTION rag_context(question text, k int DEFAULT 5)
RETURNS text
LANGUAGE sql STABLE
AS $$
SELECT string_agg(format(E'[%s] %s\n%s', n, title, content), E'\n\n' ORDER BY n)
  FROM (SELECT d.title, c.content, row_number() OVER (ORDER BY h.score DESC) AS n
          FROM embedding_hybrid_search('chunks', rag_embed(question), question, k,
                                       text_column => 'tsv') h
          JOIN chunks c    ON c.id = h.key::bigint
          JOIN documents d ON d.id = c.document_id) hits
$$;
```

**In SQL, with AlohaDB Pro.** `pg_llm_complete(prompt, system, max_tokens, model, json_schema, effort)` sends one request to the endpoint configured in `pg_nl2sql.endpoint` and returns the reply text (setup: [Connect AlohaDB to an LLM](connect-an-llm.md); in short, a superuser sets `pg_nl2sql.endpoint` and `pg_nl2sql.api_key` and reloads, and `pg_nl2sql.model` defaults to `claude-opus-5-5`):

```sql
CREATE EXTENSION pg_nl2sql;

CREATE FUNCTION rag_answer(question text, k int DEFAULT 5)
RETURNS text
LANGUAGE sql VOLATILE
AS $$
SELECT pg_llm_complete(
    prompt => format(E'Sources:\n\n%s\n\nQuestion: %s', rag_context(question, k), question),
    system => 'Answer the question using only the numbered sources. Cite sources as [n]. '
              'If the sources do not contain the answer, say that you do not know.',
    max_tokens => 1024)
$$;

SELECT rag_answer('How long is the password reset link valid?');
```

The model receives the numbered sources and the question, and answers with something like "The link expires after 2 hours [1]."

A refusal or a reply cut off at `max_tokens` raises an error rather than returning partial text, and `statement_timeout` cancels a slow call.

**In the application, without Pro.** Fetch the sources from the database and call the LLM from your code. With Python, `psycopg` and an endpoint that speaks the Anthropic Messages API:

```python
import json, os, urllib.request
import psycopg

question = "How long is the password reset link valid?"
with psycopg.connect("dbname=app user=app_rag") as conn:
    sources = conn.execute("SELECT rag_context(%s, 5)", (question,)).fetchone()[0]

req = urllib.request.Request(
    "https://api.anthropic.com/v1/messages",
    data=json.dumps({
        "model": "claude-opus-5-5",
        "max_tokens": 1024,
        "system": "Answer the question using only the numbered sources. Cite sources as [n]. "
                  "If the sources do not contain the answer, say that you do not know.",
        "messages": [{"role": "user",
                      "content": f"Sources:\n\n{sources}\n\nQuestion: {question}"}],
    }).encode(),
    headers={"Content-Type": "application/json",
             "x-api-key": os.environ["ANTHROPIC_API_KEY"],
             "anthropic-version": "2026-10-21"})
with urllib.request.urlopen(req, timeout=120) as r:
    reply = json.load(r)
if reply["stop_reason"] != "end_turn":
    raise RuntimeError(f"no complete answer: {reply['stop_reason']}")
print("".join(b["text"] for b in reply["content"] if b["type"] == "text"))
```

## Step 8 — Give the application role access

The application needs the tables, the store table (for searches) and the two functions; `embedding_process()` keeps running as the owner through `pg_cronjobs`:

```sql
CREATE ROLE app_rag LOGIN;
GRANT SELECT, INSERT, UPDATE, DELETE ON documents, chunks TO app_rag;
GRANT SELECT ON chunks_embeddings TO app_rag;
GRANT EXECUTE ON FUNCTION rag_embed(text) TO app_rag;
GRANT EXECUTE ON FUNCTION pg_llm_complete TO app_rag;     -- only with AlohaDB Pro, for rag_answer()
```

Writes by `app_rag` to `documents` queue their chunks like any other write.

## Check that it works

As `app_rag`, add a document, process the queue as the owner (or wait a minute for the cron job), and search for it:

```sql
SET ROLE app_rag;
INSERT INTO documents (title, body)
VALUES ('API keys', E'Create an API key under Settings, Developer.\n\nKeys are shown once; store them in a secret manager.');
RESET ROLE;
SELECT embedding_process(500);
SELECT * FROM embedding_status('chunks');
SET ROLE app_rag;
SELECT c.document_id, h.vector_rank, h.text_rank
  FROM embedding_hybrid_search('chunks', rag_embed('create api key'), 'create api key', 1,
                               text_column => 'tsv') h
  JOIN chunks c ON c.id = h.key::bigint;
```

```sh
     model     | active | status | count
---------------+--------+--------+-------
 docs-embed@v1 | t      | ready  |     4

 document_id | vector_rank | text_rank
-------------+-------------+-----------
           4 |           1 |         1
```

`status` must be `ready` for every chunk, and the new document must come first in both rankings. With AlohaDB Pro, `SELECT rag_answer('Where do I create an API key?');` returns an answer that cites `[1]`.

## Troubleshooting

| Message | Cause and fix |
|---|---|
| `ERROR: HTTP functions are disabled` | `pg_http.enabled` is off. Call the embed function (which sets it), or set `pg_http.enabled = on` in `postgresql.conf` and reload. |
| `ERROR: HTTPS request failed: SSL certificate problem: ...` | The service's certificate does not verify against the server's system CA bundle (for example a self-signed certificate). Use a certificate from a CA the server trusts, or add your CA to the system bundle. |
| `ERROR: HTTPS is not supported: this build has no libcurl` | AlohaDB was built from source without libcurl. Use the prebuilt packages, rebuild with libcurl, or use an `http://` endpoint. |
| `last_error` = `could not connect to "127.0.0.1:8080"` in `embedding_queue` | The embeddings service is down or the URL in `rag_private.settings` is wrong. Fix it; the next `embedding_process()` retries (up to 5 attempts, then `failed`). |
| `ERROR: query vector has 3 dimensions but model docs-embed@v1 requires 384` | The query vector comes from a different model, or the registered `dims` is wrong. Register a new version with the right dimension. |
| `ERROR: key column "id" of nokey must have a single-column unique index or primary key` | Add a primary key to the table before `embedding_track()`. |
| `ERROR: permission denied for table chunks_embeddings` | Grant `SELECT` on the store table to the searching role. |
| `ERROR: permission denied for function rag_embed` / `pg_llm_complete` | Grant `EXECUTE` (Step 8). |
| Retrieval returns fewer than `k` rows with a filter | Set `hnsw.iterative_scan = relaxed_order` (or raise `hnsw.ef_search`). |

## Reference

### Settings

| Name | Default | When it takes effect | Meaning |
|---|---|---|---|
| `hnsw.ef_search` | 40 | immediately (`SET`) | HNSW candidate list per query |
| `hnsw.iterative_scan` | `off` | immediately | `off`, `relaxed_order`, `strict_order` |
| `hnsw.max_scan_tuples` | 20000 | immediately | rows visited by an iterative scan, at most |
| `hnsw.scan_mem_multiplier` | 1 | immediately | iterative scan memory, times `work_mem` |
| `ivfflat.probes` | 1 | immediately | IVFFlat lists searched per query |
| `ivfflat.iterative_scan` | `off` | immediately | `off`, `relaxed_order` |
| `ivfflat.max_probes` | 32768 | immediately | probes for iterative scans, at most |
| `pg_http.enabled` | `off` | superuser `SET`, function `SET` or reload | allow outbound HTTP from `pg_http` |
| `pg_http.max_timeout_ms` | 30000 | superuser `SET` or reload | upper limit for any request's timeout |
| `pg_cronjobs.database` | `postgres` | restart | database the cron worker runs jobs in |
| `pg_nl2sql.endpoint`, `pg_nl2sql.api_key`, `pg_nl2sql.model` | -, -, `claude-opus-5-5` | reload (model: `SET`) | LLM endpoint for `pg_llm_complete()` (AlohaDB Pro) |

### Functions

| Function | Purpose |
|---|---|
| `embedding_model_register(name, version, dims, metric, embed_fn, metadata)` | register a model; metric `cosine`, `l2`, `ip` or `l1` |
| `embedding_track(source, key_column, content_expr, model, version, index_method)` | create the store table, ANN index and triggers; queue every row |
| `embedding_process(max_rows, source)` | embed queued rows; returns the number written |
| `embedding_status(source)` | counts per model and status (`ready`, `stale`, `queued`, `failed`) |
| `embedding_search(source, query, k, model, version)`, `embedding_search_text(source, query_text, k, ...)` | nearest rows (`key`, `distance`) |
| `embedding_hybrid_search(source, query_vec, query_text, k, filter, text_column, rrf_k, ts_config)` | vector + full-text, fused with RRF (`rrf_k` default 60) |
| `embedding_reembed(...)`, `embedding_promote(...)`, `embedding_untrack(...)`, `embedding_model_retire(...)` | model upgrades |
| `search_bm25(tsvector, tsquery, k1, b)` | BM25 score (`pg_ftsearch`) |
| `pg_llm_complete(prompt, system, max_tokens, model, json_schema, effort)` | one LLM call (AlohaDB Pro, `pg_nl2sql`) |
