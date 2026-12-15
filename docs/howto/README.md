# AlohaDB how-to guides

Step-by-step setup for the AlohaDB 22 features that need more than a database connection: server settings, preloaded libraries, background workers, HTTP services, LLM endpoints and licence files. Each guide was checked step by step on AlohaDB 22.0 and updated for the fixes in 22.1. The same guides are published at <https://vernallworks.com/docs-alohadb-howto.php>. The reference for every extension is in the [main README](../../README.md).

## AI and LLMs

- [Connect AlohaDB to an LLM](connect-an-llm.md): LLM endpoint, API key, `pg_llm_complete()`, natural language to SQL, embeddings (AlohaDB Pro).
- [Ingest files and extract data into tables](ingest-documents.md): PDF, Office and other documents into your tables with an LLM, plus CSV, JSON and Parquet files (AlohaDB Pro).
- [Retrieval-augmented generation (RAG)](rag.md): chunking, embeddings, vector and hybrid search, answers with sources.
- [Agent memory store](agent-memory.md): long-term memory for AI agents, tenants, recall, agent traces (AlohaDB Pro).

## Caching, connections and APIs

- [Use AlohaDB as a key-value cache](kv-cache.md): `pg_cache`, `pg_kv`, rate limiting and sessions.
- [Connection pooling and scale-to-zero](pooling-and-scale-to-zero.md): the `pg_pool` connection pooler, application-side pooling, `pg_scale`.
- [Serve a REST API, authentication, file storage and realtime](rest-api.md): `pg_restapi`, `pg_auth`, `pg_storage`, WebSocket subscriptions, SDKs.
- [JavaScript edge functions](edge-functions.md): `pg_js` functions served over HTTP and the `alohadb functions` CLI.

## Data pipelines and storage

- [Scheduled jobs, queues and change streams](jobs-queues-streaming.md): `pg_cronjobs`, `pg_queue`, `pg_cdc_arrow` (standard Arrow IPC).
- [Object storage, Parquet files and storage tiering](object-storage-and-tiering.md): Parquet, CSV and JSON from files, HTTP and S3, `pg_objectstore`, `pg_tiering`.

## Operations and security

- [High availability with streaming replication](replication.md): standbys, commit quorum, failover by hand or automatic with Raft.
- [TLS, audit logging and secrets](security-tls-audit-vault.md): post-quantum TLS, `pg_postquantum`, `pg_audit`, `pg_vault`, xxHash3 checksums.
