"""alohadb CLI: local stack commands (compose mocked), schema diff, db push.

The database tests need a server on which the connecting role may create
databases: set ALOHADB_TEST_PG to its connection string (for example
"host=/tmp port=5432 dbname=postgres").  They are skipped otherwise.
"""
import os
import re
import subprocess
import uuid
from pathlib import Path
from typing import Any, List

import pytest

from alohadb import cli, schemadiff

PG = os.environ.get("ALOHADB_TEST_PG")
needs_pg = pytest.mark.skipif(not PG, reason="set ALOHADB_TEST_PG to a server where the role can create databases")
REPO = Path(__file__).resolve().parents[3]


# ---------------------------------------------------------------- local stack

class FakeCompose:
    """Records compose invocations and answers like a running stack."""

    def __init__(self, running: bool = True) -> None:
        self.calls: List[List[str]] = []
        self.running = running

    def __call__(self, cmd: List[str], **kw: Any) -> subprocess.CompletedProcess:
        self.calls.append(cmd)
        out, rc = "", 0
        if "exec" in cmd:
            if not self.running:
                rc = 1
            else:
                out = ("USER=postgres\nPASSWORD=pw\nDB=postgres\n# keys\n"
                       "ALOHADB_ANON_KEY=anon.jwt\nALOHADB_SERVICE_ROLE_KEY=service.jwt\n")
        elif "port" in cmd:
            out = "0.0.0.0:54320\n" if cmd[-1] == "5432" else "0.0.0.0:8432\n"
        return subprocess.CompletedProcess(cmd, rc, out, "")


def test_compose_detection(monkeypatch):
    monkeypatch.delenv("ALOHADB_COMPOSE", raising=False)
    which = {"podman": "/usr/bin/podman"}
    monkeypatch.setattr(cli.shutil, "which", lambda name: which.get(name))
    monkeypatch.setattr(cli.subprocess, "run",
                        lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0 if cmd[0] == "podman" else 1))
    assert cli._compose_command() == ["podman", "compose"]
    which["docker"] = "/usr/bin/docker"
    monkeypatch.setattr(cli.subprocess, "run", lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0))
    assert cli._compose_command() == ["docker", "compose"]
    monkeypatch.setenv("ALOHADB_COMPOSE", "podman-compose --verbose")
    assert cli._compose_command() == ["podman-compose", "--verbose"]
    monkeypatch.delenv("ALOHADB_COMPOSE")
    monkeypatch.setattr(cli.shutil, "which", lambda name: None)
    with pytest.raises(cli.CliError, match="no compose tool"):
        cli._compose_command()


def test_start_writes_compose_file_and_prints_keys(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ALOHADB_COMPOSE", "docker compose")
    fake = FakeCompose()
    monkeypatch.setattr(cli.subprocess, "run", fake)
    assert cli.main(["start"]) == 0
    assert (tmp_path / ".alohadb" / "compose.yaml").exists()
    assert fake.calls[0] == ["docker", "compose", "-f", ".alohadb/compose.yaml", "up", "-d"]
    out = capsys.readouterr().out
    assert "postgresql://postgres:pw@localhost:54320/postgres" in out
    assert "http://localhost:8432/rest/v1" in out
    assert "anon key:          anon.jwt" in out
    # a second start keeps the (possibly edited) file
    (tmp_path / ".alohadb" / "compose.yaml").write_text("# mine\n")
    assert cli.main(["start", "--project-name", "x"]) == 0
    assert (tmp_path / ".alohadb" / "compose.yaml").read_text() == "# mine\n"
    assert fake.calls[-4][:6] == ["docker", "compose", "-f", ".alohadb/compose.yaml", "-p", "x"]


def test_stop_and_status(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ALOHADB_COMPOSE", "podman compose")
    fake = FakeCompose(running=False)
    monkeypatch.setattr(cli.subprocess, "run", fake)
    assert cli.main(["status"]) == 2        # no stack here yet
    assert "not found" in capsys.readouterr().err
    (tmp_path / ".alohadb").mkdir()
    (tmp_path / ".alohadb" / "compose.yaml").write_text("services: {}\n")
    assert cli.main(["status"]) == 1
    assert "not running" in capsys.readouterr().out
    fake.running = True
    assert cli.main(["status"]) == 0
    assert "service_role key:  service.jwt" in capsys.readouterr().out
    assert cli.main(["stop"]) == 0
    assert fake.calls[-1][-1] == "down"
    assert cli.main(["stop", "--remove-data"]) == 0
    assert fake.calls[-1][-2:] == ["down", "-v"]


def test_start_times_out(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ALOHADB_COMPOSE", "docker compose")
    monkeypatch.setattr(cli.subprocess, "run", FakeCompose(running=False))
    monkeypatch.setattr(cli.time, "sleep", lambda s: None)
    assert cli.main(["start", "--timeout", "0"]) == 2
    assert "did not become ready" in capsys.readouterr().err


def test_packaged_compose_file_matches_repository():
    """The template written by 'alohadb start' is docker/compose.yaml without the build section."""
    repo = REPO / "docker" / "compose.yaml"
    if not repo.exists():
        pytest.skip("not in the source tree")
    src = repo.read_text()
    src = re.sub(r"\n *# build-begin\n.*?# build-end\n", "\n", src, flags=re.S)
    pkg = (Path(cli.__file__).parent / "compose.yaml").read_text()
    assert pkg[pkg.index("services:"):] == src[src.index("services:"):]


# ---------------------------------------------------------------- diff (no server)

def _empty() -> dict:
    return {k: {} for k in ("schemas", "extensions", "enums", "sequences", "tables", "constraints", "indexes",
                            "views", "functions", "triggers", "policies", "grants", "publications", "pubnames")}


def _table(oid: int, **cols: dict) -> dict:
    columns = {}
    for i, (n, c) in enumerate(cols.items(), 1):
        columns[n] = {"num": i, "type": "integer", "notnull": False, "default": None, "identity": "",
                      "generated": "", "collation": None, **c}
    return {"oid": oid, "kind": "r", "persistence": "p", "rls": False, "force_rls": False, "am": "heap",
            "options": [], "parent": None, "bound": None, "partkey": None, "columns": columns}


def test_diff_columns_and_order():
    old, new = _empty(), _empty()
    old["tables"]["public.t"] = _table(1, id={"notnull": True}, gone={}, note={"type": "text"})
    new["tables"]["public.t"] = _table(9, id={"notnull": True, "identity": "d"}, note={"type": "varchar(20)",
                                       "default": "'x'::character varying", "notnull": True}, added={})
    new["tables"]["public.u"] = _table(10, id={"notnull": True})
    new["tables"]["public.u"]["rls"] = True
    new["constraints"][("public.u", "u_t_fk")] = {"type": "f", "def": "FOREIGN KEY (id) REFERENCES public.t(id)"}
    new["constraints"][("public.u", "u_pkey")] = {"type": "p", "def": "PRIMARY KEY (id)"}
    new["policies"][("public.u", "own")] = {"permissive": True, "cmd": "r", "roles": "authenticated",
                                            "using": "(id = 1)", "check": None}
    new["grants"][("TABLE", "public.u", "anon", "SELECT")] = False
    old["grants"][("TABLE", "public.t", "anon", "SELECT")] = False
    sql = schemadiff.diff(old, new)
    text = "\n".join(sql)
    assert "ALTER TABLE public.t DROP COLUMN gone;" in text
    assert "ALTER TABLE public.t ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY;" in sql
    assert "ALTER TABLE public.t ALTER COLUMN note TYPE varchar(20) USING note::varchar(20);" in sql
    assert "ALTER TABLE public.t ALTER COLUMN note SET DEFAULT 'x'::character varying;" in sql
    assert "ALTER TABLE public.t ALTER COLUMN note SET NOT NULL;" in sql
    assert "ALTER TABLE public.t ADD COLUMN added integer;" in sql
    assert "ALTER TABLE public.u ENABLE ROW LEVEL SECURITY;" in sql
    assert "CREATE POLICY own ON public.u AS PERMISSIVE FOR SELECT TO authenticated USING ((id = 1));" in sql
    assert "GRANT SELECT ON TABLE public.u TO anon;" in sql
    assert "REVOKE SELECT ON TABLE public.t FROM anon;" in sql
    # primary key before the foreign key, both after the table
    create = sql.index(next(s for s in sql if s.startswith("CREATE TABLE public.u")))
    pk = sql.index("ALTER TABLE public.u ADD CONSTRAINT u_pkey PRIMARY KEY (id);")
    fk = sql.index("ALTER TABLE public.u ADD CONSTRAINT u_t_fk FOREIGN KEY (id) REFERENCES public.t(id);")
    assert create < pk < fk
    assert schemadiff.diff(new, new) == []


def test_diff_objects_ignore_oids_and_enum_values():
    old, new = _empty(), _empty()
    old["views"]["public.v"] = {"oid": 1, "kind": "v", "def": "SELECT 1", "options": []}
    new["views"]["public.v"] = {"oid": 7, "kind": "v", "def": "SELECT 1", "options": []}
    old["functions"]["public.f()"] = {"oid": 1, "kind": "f", "def": "CREATE OR REPLACE FUNCTION public.f() ...",
                                      "result": "integer"}
    new["functions"]["public.f()"] = dict(old["functions"]["public.f()"], oid=5)
    old["enums"]["public.mood"] = ["sad", "happy"]
    new["enums"]["public.mood"] = ["sad", "ok", "happy"]
    assert schemadiff.diff(old, new) == ["ALTER TYPE public.mood ADD VALUE IF NOT EXISTS 'ok' AFTER 'sad';"]
    new["functions"]["public.f()"]["result"] = "bigint"
    sql = schemadiff.diff(old, new)
    assert sql[0] == "DROP FUNCTION IF EXISTS public.f();"
    assert "REVOKE EXECUTE ON FUNCTION public.f() FROM PUBLIC;" in sql


# ---------------------------------------------------------------- against a server

@pytest.fixture
def pg():
    if not PG:
        pytest.skip("set ALOHADB_TEST_PG")
    import psycopg
    from psycopg.conninfo import make_conninfo
    admin = psycopg.connect(PG, autocommit=True)
    admin.execute("DO $$BEGIN CREATE ROLE alohadb_clitest_role NOLOGIN; "
                  "EXCEPTION WHEN duplicate_object THEN NULL; END$$")
    made: List[str] = []

    def new_db() -> str:
        name = f"alohadb_clitest_{uuid.uuid4().hex[:8]}"
        admin.execute(f'CREATE DATABASE "{name}"')
        made.append(name)
        return make_conninfo(PG, dbname=name)

    yield new_db
    for name in made:
        admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
    admin.execute("DROP ROLE IF EXISTS alohadb_clitest_role")
    leftovers = admin.execute("SELECT datname FROM pg_database WHERE datname LIKE 'alohadb_shadow_%'").fetchall()
    admin.close()
    assert leftovers == [], "db diff left a shadow database behind"


BASE = """
CREATE TYPE mood AS ENUM ('sad', 'happy');
CREATE TABLE lists (id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, name text NOT NULL);
CREATE TABLE old_stuff (id serial PRIMARY KEY);
CREATE FUNCTION add1(i int) RETURNS int LANGUAGE sql AS $$ SELECT i + 1 $$;
CREATE PUBLICATION clitest_pub;
"""

LIVE_CHANGES = """
ALTER TYPE mood ADD VALUE 'ok' AFTER 'sad';
DROP TABLE old_stuff;
DROP FUNCTION add1(int);
CREATE SCHEMA app;
CREATE EXTENSION pgcrypto SCHEMA app;
CREATE SEQUENCE app.ticket_seq START 100;
CREATE TABLE "Todos" (
    id serial PRIMARY KEY,
    list_id bigint NOT NULL REFERENCES lists (id) ON DELETE CASCADE,
    title text NOT NULL CHECK (title <> ''),
    "order" int DEFAULT 0,
    feeling mood DEFAULT 'sad',
    owner uuid,
    title_len int GENERATED ALWAYS AS (length(title)) STORED,
    UNIQUE (list_id, title)
);
ALTER TABLE lists ADD COLUMN created timestamptz NOT NULL DEFAULT now();
ALTER TABLE lists ALTER COLUMN name TYPE varchar(200);
CREATE INDEX todos_owner_idx ON "Todos" (owner) WHERE owner IS NOT NULL;
CREATE TABLE events (at date NOT NULL, what text) PARTITION BY RANGE (at);
CREATE TABLE events_2026 PARTITION OF events FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
CREATE INDEX events_at_idx ON events (at);
CREATE VIEW open_todos WITH (security_invoker = true) AS SELECT id, title FROM "Todos" WHERE "order" >= 0;
CREATE VIEW open_count AS SELECT count(*) AS n FROM open_todos;
CREATE MATERIALIZED VIEW list_sizes AS SELECT list_id, count(*) AS n FROM "Todos" GROUP BY list_id;
CREATE FUNCTION todos_for(l bigint) RETURNS SETOF "Todos" LANGUAGE sql STABLE AS $$ SELECT * FROM "Todos" WHERE list_id = l $$;
REVOKE EXECUTE ON FUNCTION todos_for(bigint) FROM PUBLIC;
CREATE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW."order" := coalesce(NEW."order", 0); RETURN NEW; END $$;
CREATE TRIGGER todos_touch BEFORE INSERT OR UPDATE ON "Todos" FOR EACH ROW EXECUTE FUNCTION touch();
CREATE PROCEDURE cleanup() LANGUAGE sql AS $$ DELETE FROM "Todos" WHERE "order" < 0 $$;
ALTER TABLE "Todos" ENABLE ROW LEVEL SECURITY;
CREATE POLICY "owner reads" ON "Todos" FOR SELECT TO PUBLIC USING (owner IS NULL);
CREATE POLICY owner_writes ON "Todos" AS RESTRICTIVE FOR UPDATE TO alohadb_clitest_role, PUBLIC USING (true) WITH CHECK ("order" >= 0);
GRANT SELECT, INSERT ON "Todos" TO PUBLIC;
GRANT USAGE ON SCHEMA app TO PUBLIC;
GRANT SELECT ON open_todos TO alohadb_clitest_role WITH GRANT OPTION;
ALTER PUBLICATION clitest_pub ADD TABLE lists;
"""


def _run_cli(*argv: str) -> int:
    return cli.main(list(argv))


@needs_pg
def test_db_diff_round_trip(pg, tmp_path, capsys):
    migrations = tmp_path / "migrations"
    migrations.mkdir()
    (migrations / "20260101000000_base.sql").write_text(BASE)
    import psycopg
    live = pg()
    with psycopg.connect(live, autocommit=True) as c:
        c.execute(BASE)
        c.execute(LIVE_CHANGES)

    assert _run_cli("--db", live, "db", "diff", "--dir", str(migrations), "--schema", "public", "--schema", "app",
                    "--name", "live changes") == 0
    out = capsys.readouterr()
    path = Path(out.out.strip())
    assert path.parent == migrations and path.name.endswith("_live_changes.sql")
    sql = path.read_text()
    for expected in ('CREATE TABLE public."Todos"', "CREATE SCHEMA IF NOT EXISTS app;", "CREATE EXTENSION IF NOT EXISTS pgcrypto SCHEMA app CASCADE;",
                     'GRANT INSERT, SELECT ON TABLE public."Todos" TO PUBLIC;',
                     "ALTER TYPE public.mood ADD VALUE IF NOT EXISTS 'ok' AFTER 'sad';",
                     "DROP TABLE IF EXISTS public.old_stuff;", "DROP FUNCTION IF EXISTS public.add1(i integer);",
                     "REVOKE EXECUTE ON FUNCTION public.todos_for(l bigint) FROM PUBLIC;",
                     'CREATE POLICY "owner reads"', "ALTER PUBLICATION clitest_pub ADD TABLE public.lists;"):
        assert expected in sql, expected
    assert "events_2026" in sql and "PARTITION OF public.events" in sql

    # The migrations, including the new one, reproduce the live schema:
    # a second diff against a fresh database finds nothing.
    target = pg()
    assert _run_cli("db", "push", "--db-url", target, "--dir", str(migrations), "--dry-run") == 0
    out = capsys.readouterr().out
    assert "would apply 20260101000000_base" in out and "_live_changes to " in out
    with psycopg.connect(target) as c:      # --dry-run changed nothing
        assert c.execute("SELECT to_regclass('alohadb_migrations.schema_migrations')").fetchone()[0] is None
    assert _run_cli("db", "push", "--db-url", target, "--dir", str(migrations)) == 0
    assert "applied" in capsys.readouterr().out
    assert _run_cli("--db", target, "db", "diff", "--dir", str(migrations), "--schema", "public", "--schema", "app",
                    "--stdout") == 0
    out = capsys.readouterr()
    assert out.out == ""
    assert "no schema differences" in out.err
    assert _run_cli("--db", live, "db", "diff", "--dir", str(migrations), "--schema", "public", "--schema", "app",
                    "--stdout") == 0
    assert capsys.readouterr().out == ""
    assert _run_cli("db", "push", "--db-url", target, "--dir", str(migrations)) == 0
    assert "nothing to apply" in capsys.readouterr().out


@needs_pg
def test_db_diff_reverse_drops(pg, tmp_path, capsys):
    """Objects the migrations create but the database no longer has are dropped."""
    migrations = tmp_path / "m"
    migrations.mkdir()
    (migrations / "20260101000000_base.sql").write_text(BASE + LIVE_CHANGES)
    live = pg()
    assert _run_cli("--db", live, "db", "diff", "--dir", str(migrations), "--schema", "public", "--schema", "app",
                    "--stdout") == 0
    sql = capsys.readouterr().out
    assert 'DROP TABLE IF EXISTS public."Todos";' in sql
    assert "DROP VIEW IF EXISTS public.open_count;" in sql
    assert sql.index("DROP VIEW IF EXISTS public.open_count;") < sql.index("DROP VIEW IF EXISTS public.open_todos;")
    assert "DROP SCHEMA IF EXISTS app;" in sql
    # applying the drops to a copy of the migrations' state yields an empty database
    target = pg()
    assert _run_cli("db", "push", "--db-url", target, "--dir", str(migrations)) == 0
    import psycopg
    with psycopg.connect(target, autocommit=True) as c:
        with c.transaction():
            c.execute(sql)
    capsys.readouterr()
    assert _run_cli("--db", target, "db", "diff", "--dir", str(tmp_path / "none"), "--schema", "public",
                    "--schema", "app", "--stdout") == 0
    assert capsys.readouterr().out == ""


@needs_pg
def test_db_push_refuses_edited_migrations(pg, tmp_path, capsys):
    migrations = tmp_path / "m"
    migrations.mkdir()
    f = migrations / "20260101000000_one.sql"
    f.write_text("CREATE TABLE one (id int);")
    target = pg()
    assert _run_cli("db", "push", "--db-url", target, "--dir", str(migrations)) == 0
    f.write_text("CREATE TABLE one (id bigint);")
    assert _run_cli("db", "push", "--db-url", target, "--dir", str(migrations)) == 2
    assert "were edited" in capsys.readouterr().err
    (migrations / "20260102000000_bad.sql").write_text("CREATE TABLE one (id int);")
    f.write_text("CREATE TABLE one (id int);")
    assert _run_cli("db", "push", "--db-url", target, "--dir", str(migrations)) == 2
    assert "failed and was rolled back" in capsys.readouterr().err


# ---------------------------------------------------------------- edge functions

def test_functions_new_writes_template(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    assert cli.main(["functions", "new", "hello-world"]) == 0
    path = tmp_path / "functions" / "hello-world" / "index.js"
    assert capsys.readouterr().out.strip() == str(Path("functions") / "hello-world" / "index.js")
    src = path.read_text()
    assert "export default" in src and "/functions/v1/hello-world" in src
    assert cli.main(["functions", "new", "hello-world"]) == 2
    assert "already exists" in capsys.readouterr().err
    assert cli.main(["functions", "new", "bad/name"]) == 2
    assert "invalid function name" in capsys.readouterr().err


def test_function_sql_quoting():
    sql = cli.function_sql("my-fn", "export default () => new Response('$js$ inside');\n")
    assert sql.startswith("CREATE OR REPLACE FUNCTION functions.my_fn(request jsonb)\nRETURNS jsonb LANGUAGE js\nAS $js1$\n")
    assert sql.endswith("$js1$")
    assert "$js$ inside" in sql
    assert cli.function_sql("Up", "x", "My Schema").startswith('CREATE OR REPLACE FUNCTION "My Schema"."Up"(')
    with pytest.raises(cli.CliError):
        cli.function_sql("a;drop", "x")


def test_functions_deploy_needs_sources(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    assert cli.main(["--db", "host=/nonexistent", "functions", "deploy"]) == 2
    assert "no functions directory" in capsys.readouterr().err
    (tmp_path / "functions").mkdir()
    assert cli.main(["--db", "host=/nonexistent", "functions", "deploy"]) == 2
    assert "no functions in functions" in capsys.readouterr().err
    assert cli.main(["--db", "host=/nonexistent", "functions", "deploy", "missing"]) == 2
    assert "not found" in capsys.readouterr().err


@needs_pg
def test_functions_deploy_list_invoke_delete(pg, tmp_path, monkeypatch, capsys):
    import json
    import psycopg

    dsn = pg()
    with psycopg.connect(dsn, autocommit=True) as c:
        try:
            c.execute("CREATE EXTENSION pg_js")
        except psycopg.Error:
            pytest.skip("pg_js is not available on the test server")
    monkeypatch.chdir(tmp_path)
    assert cli.main(["functions", "new", "hello-world"]) == 0
    fdir = tmp_path / "functions"
    (fdir / "echo").mkdir()
    (fdir / "echo" / "index.js").write_text(
        "export default async (req, env, ctx) => new Response(req.method + ' ' + new URL(req.url).pathname + ' ' +"
        " await req.text(), { status: 202, headers: { 'x-a': '1' } });\n")
    capsys.readouterr()
    assert cli.main(["--db", dsn, "functions", "deploy", "--grant", "alohadb_clitest_role"]) == 0
    out = capsys.readouterr().out
    assert "deployed echo -> functions.echo(request jsonb)" in out
    assert "deployed hello-world -> functions.hello_world(request jsonb)" in out

    assert cli.main(["--db", dsn, "functions", "list"]) == 0
    listed = capsys.readouterr().out
    assert "echo" in listed and "hello_world" in listed and " js " in listed

    assert cli.main(["--db", dsn, "functions", "invoke", "hello-world", "--data", '{"name": "Ada"}']) == 0
    env = json.loads(capsys.readouterr().out)
    assert env["status"] == 200 and env["body"] == {"message": "Hello Ada!", "user": None}
    assert env["headers"]["content-type"] == "application/json"
    assert cli.main(["--db", dsn, "functions", "invoke", "echo", "--method", "PUT", "--path", "/x",
                     "--data", "plain"]) == 0
    env = json.loads(capsys.readouterr().out)
    assert env["status"] == 202 and env["body"] == "PUT /functions/v1/echo/x plain" and env["headers"]["x-a"] == "1"

    with psycopg.connect(dsn, autocommit=True) as c:
        assert c.execute("SELECT has_function_privilege('alohadb_clitest_role', 'functions.echo(jsonb)', 'EXECUTE')"
                         ).fetchone()[0]
        # --grant: only the listed roles, not PUBLIC
        assert not c.execute("SELECT bool_or(a.grantee = 0) FROM pg_proc p, aclexplode(p.proacl) a"
                             " WHERE p.oid = 'functions.echo(jsonb)'::regprocedure"
                             " AND a.privilege_type = 'EXECUTE'").fetchone()[0]

    # a syntax error is reported and the previous version stays
    (fdir / "echo" / "index.js").write_text("export default () => {\n")
    assert cli.main(["--db", dsn, "functions", "deploy", "echo"]) == 1
    assert "SyntaxError" in capsys.readouterr().err
    assert cli.main(["--db", dsn, "functions", "invoke", "echo"]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == 202

    assert cli.main(["--db", dsn, "functions", "delete", "echo"]) == 0
    capsys.readouterr()
    assert cli.main(["--db", dsn, "functions", "list"]) == 0
    assert "echo" not in capsys.readouterr().out
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("DROP SCHEMA functions CASCADE")
