# AlohaDB container image and local stack

| File | Purpose |
|---|---|
| `Dockerfile` | Multi-stage build of AlohaDB from this source tree, slim runtime image |
| `docker-entrypoint.sh` | Initializes the data directory, applies settings from the environment, runs the server |
| `compose.yaml` | Local development stack: database + HTTP API (REST, auth, storage, realtime, functions) |
| `../.github/workflows/docker.yml` | CI: build and smoke-test on pull requests; on `v*` tags push to `ghcr.io/vern-allworks-llc/alohadb` |
| `../.github/scripts/docker_smoke.sh` | The smoke test (also runs locally: `bash .github/scripts/docker_smoke.sh <image>`; `CONTAINER=podman` for Podman) |

## Image

```
docker build -f docker/Dockerfile -t alohadb .                 # from the repository root
podman build --format docker -f docker/Dockerfile -t alohadb . # Podman: docker format keeps the health check
docker run -d --name alohadb -e ALOHADB_PASSWORD=secret -p 5432:5432 -v alohadb-data:/var/lib/alohadb/data alohadb
psql postgresql://postgres:secret@localhost:5432/postgres
```

Released images: `ghcr.io/vern-allworks-llc/alohadb:<version>` (for example `21.10.0`), `:<major>.<minor>` and `:latest`, for linux/amd64 and linux/arm64.

**Build.** The first stage (Debian `trixie-slim`) installs the build dependencies, fetches the Xue CPython 3.15 runtime used by the release packages (pinned version and SHA-256, per architecture) and builds with meson and ninja using the release options: OpenSSL, libxml2, libcurl, ICU, LZ4, Zstandard, zlib, readline, PL/Python, and the image codecs of the Storage API (libpng, libjpeg-turbo, libwebp). All of `contrib/` is built, so every AlohaDB extension is in the image. Build arguments: `DEBIAN_RELEASE` (default `trixie`), `XUE_VERSION` and its checksums. The build takes a while (the whole server and all extensions); the CI workflow caches layers.

**Runtime.** The second stage holds `/usr/local/alohadb` (binaries, libraries, extensions, the Python runtime in `/usr/local/alohadb/python`) and only the runtime libraries. The server runs as the unprivileged user `alohadb` (uid/gid 999), never as root.

| | |
|---|---|
| Data volume | `/var/lib/alohadb/data` (the cluster is in `pgdata/`, Storage API files in `storage/`, the generated keys in `api-keys.env`) |
| Ports | `5432` SQL, `8432` HTTP API (when enabled) |
| Health check | `pg_isready` on the local socket, every 5 s |
| Init scripts | `*.sql`, `*.sql.gz` and `*.sh` in `/docker-entrypoint-initdb.d`, run once after the first initialization, in the application database (`.sh` scripts get `ALOHADB_SOCKET` for `psql -h`) |
| Stop signal | `SIGINT` (fast shutdown) |

A bind mount must be writable by uid 999 (`chown 999:999 dir`); named volumes are set up automatically.

### Environment

Database (read on first start, when the data directory is created):

| Variable | Default | |
|---|---|---|
| `ALOHADB_PASSWORD` / `ALOHADB_PASSWORD_FILE` | (required) | Superuser password. `_FILE` reads it from a file (container secrets). |
| `ALOHADB_USER` | `postgres` | Superuser name |
| `ALOHADB_DB` | the user name | Application database, created on first start |
| `ALOHADB_HOST_AUTH_METHOD` | `scram-sha-256` | Authentication for TCP connections. `trust` allows starting without a password (development only). |
| `ALOHADB_INITDB_ARGS` | | Extra `initdb` arguments, such as `--locale-provider=icu --icu-locale=en` |

`POSTGRES_PASSWORD`, `POSTGRES_USER` and `POSTGRES_DB` are accepted as fallbacks, so existing tooling for PostgreSQL images works.

Settings (applied at every start; written to `pgdata/alohadb.container.conf`, which `postgresql.conf` includes; `ALTER SYSTEM` settings still take precedence):

| Variable | Default | |
|---|---|---|
| `ALOHADB_RESTAPI` | `off` | Enable the HTTP API (`pg_restapi`): `/rest/v1`, `/rpc`, `/functions/v1` |
| `ALOHADB_AUTH` | `off` | Also `/auth/v1` (`pg_auth`; implies `ALOHADB_RESTAPI`) |
| `ALOHADB_STORAGE` | `off` | Also `/storage/v1` (`pg_storage`; implies `ALOHADB_RESTAPI`) |
| `ALOHADB_REALTIME` | `off` | Realtime `postgres_changes` (`wal_level = logical`; implies `ALOHADB_RESTAPI`). Without it the realtime endpoint is turned off. |
| `ALOHADB_JWT_SECRET` / `_FILE` | generated | HS256 secret (32+ characters) for the API's tokens. When unset, a random one is generated and kept in `jwt-secret` in the volume. |
| `ALOHADB_API_PORT` | `8432` | HTTP port inside the container |
| `ALOHADB_FUNCTIONS_SCHEMA` | `functions` | Schema served at `/functions/v1/<name>` (created, `USAGE` for the API roles); empty disables it |
| `ALOHADB_PUBLIC_API_GRANTS` | `off` | Grant `anon`, `authenticated` and `service_role` access to the tables and sequences of `public`, now and by default for new ones, so they are reachable through `/rest/v1` (row-level security still applies: enable it on tables with private data) |
| `ALOHADB_STORAGE_BACKEND` | `file` | `file` (in the volume), `database` or `s3` (configure the `pg_restapi.storage_s3_*` settings with `ALTER SYSTEM`) |
| `ALOHADB_AUTH_AUTOCONFIRM` | `off` | Sign-ups need no e-mail confirmation |
| `ALOHADB_SITE_URL` | `http://localhost:3000` | Default redirect target of auth e-mails and OAuth |
| `ALOHADB_API_EXTERNAL_URL` | `http://localhost:<port>` | Public URL of the HTTP API |
| `ALOHADB_SHARED_PRELOAD_LIBRARIES` | | More libraries to preload, such as `pg_cronjobs, pg_stat_statements` |

When the API is enabled, the entrypoint creates the roles `anon`, `authenticated` and `service_role` (and `pg_auth`'s `auth_admin`), installs the extensions in the application database, sets `pg_restapi.default_role = 'anon'`, and signs an anon key and a service_role key (10 years). The keys are printed in the log and written to `/var/lib/alohadb/data/api-keys.env` (mode 0600):

```
docker exec alohadb cat /var/lib/alohadb/data/api-keys.env
```

This setup runs on the first start and again whenever these variables or the JWT secret change (the keys are then signed again). Turning a component off later does not drop its extension.

Everything else is configured as on any AlohaDB server: `ALTER SYSTEM SET ...` (see the main README for the `pg_restapi`, `pg_auth` and storage settings), or a custom `postgresql.conf` passed with `-c config_file=...`. Arguments after the image name are passed to `postgres`, for example `docker run ... alohadb -c max_connections=200`.

### Example: API server

```
docker run -d --name alohadb -p 5432:5432 -p 8432:8432 -v alohadb-data:/var/lib/alohadb/data \
  -e ALOHADB_PASSWORD=secret -e ALOHADB_DB=app \
  -e ALOHADB_AUTH=on -e ALOHADB_STORAGE=on -e ALOHADB_REALTIME=on \
  -e ALOHADB_JWT_SECRET="$(openssl rand -hex 32)" \
  -e ALOHADB_API_EXTERNAL_URL=https://api.example.com -e ALOHADB_SITE_URL=https://app.example.com \
  ghcr.io/vern-allworks-llc/alohadb:latest
```

Standard JavaScript and Python clients for this REST/Auth/Storage/Realtime API connect with `createClient('http://localhost:8432', ANON_KEY)`. For production, terminate TLS in the server (`ALTER SYSTEM SET pg_restapi.ssl = on` with a certificate in the volume, see the main README) or in a proxy, and set up SMTP for auth e-mails (`auth.configure('smtp_url', ...)`).

## Local development stack

```
docker compose -f docker/compose.yaml up -d          # or: podman compose -f docker/compose.yaml up -d
docker compose -f docker/compose.yaml exec db cat /var/lib/alohadb/data/api-keys.env
docker compose -f docker/compose.yaml down           # keeps the data; "down -v" deletes it
```

Or with the Python CLI (`pip install "alohadb[cli]"`), from your project directory:

```
alohadb start      # writes .alohadb/compose.yaml (released image) and starts it; prints URLs and keys
alohadb status
alohadb stop       # --remove-data also deletes the volume
```

`alohadb start --file docker/compose.yaml` uses the stack in this directory, which builds the image from source on first use (`docker compose -f docker/compose.yaml build` rebuilds it).

| Host port | Service | Override |
|---|---|---|
| `54320` | SQL: `postgresql://postgres:postgres@localhost:54320/postgres` | `ALOHADB_DB_PORT` |
| `8432` | HTTP API: `http://localhost:8432` | `ALOHADB_API_PORT` |

HTTP endpoints on port 8432:

| Path | |
|---|---|
| `/rest/v1/<table>` | Table REST API (`client.from()`), `/rest/v1/rpc/<function>` |
| `/auth/v1/...` | Authentication (`client.auth.*`); sign-ups are confirmed automatically in this stack |
| `/storage/v1/...` | File storage (`client.storage.*`), files in the volume |
| `/realtime/v1/websocket` | Realtime: `postgres_changes` (add tables to the realtime publication, see the main README), broadcast, presence |
| `/functions/v1/<name>` | Functions: `functions.<name>(request jsonb)` in SQL, PL/pgSQL or Python |
| `/rpc/<function>`, `/api/...` | Function-call API and API keys (`clients/`) |

The stack uses a fixed development password (`postgres`) and JWT secret: the keys are signed with it on first start, so they stay valid across restarts. Never expose this stack beyond localhost; set `ALOHADB_PASSWORD` and `ALOHADB_JWT_SECRET` (in the environment or a `.env` file next to the compose file) for anything else. Other variables: `ALOHADB_IMAGE` (image to run), `ALOHADB_SITE_URL`.

Typical workflow with migrations: change the local database freely (SQL, a GUI), then `alohadb db diff --db postgresql://postgres:postgres@localhost:54320/postgres --name add_todos` writes the differences as a migration, and `alohadb db push --db-url <production URL>` deploys it (see `clients/python/README.md`).
