"""alohadb command-line tool: migrations, schema diff, TypeScript types, API keys, local stack.

    alohadb migration new <name>              create migrations/<timestamp>_<name>.sql
    alohadb migration up [--dry-run]          apply pending migrations, in order
    alohadb migration status                  applied / pending / changed
    alohadb migration repair <version> --status applied|reverted
    alohadb gen types typescript [--schema public ...] [--out database.types.ts]
    alohadb gen keys [--years 10]             sign anon and service_role keys
    alohadb start | stop [--remove-data] | status
                                              local development stack (docker or podman compose)
    alohadb db diff [--schema public ...] [--shadow-db URL] [--name NAME] [--stdout]
                                              write a migration with what the database has
                                              and the migrations do not
    alohadb db push [--db-url URL] [--dry-run]
                                              apply pending migrations to a database
    alohadb functions new <name>              create functions/<name>/index.js
    alohadb functions deploy [<name> ...]     create or replace the JavaScript edge functions
                                              (all of functions/*/index.js by default)
    alohadb functions list                    list the functions served at /functions/v1
    alohadb functions invoke <name> [--data JSON] [--method M] [--path P]
                                              call a function through SQL, without HTTP
    alohadb functions delete <name>           drop a function

The database connection comes from --db, ALOHADB_DB_URL or DATABASE_URL
(a libpq connection string or postgresql:// URL).  Needs the "cli" extra:
pip install "alohadb[cli]" (psycopg 3).

Migrations are plain SQL files named <version>_<name>.sql (version =
14-digit UTC timestamp).  Each runs in its own transaction and is recorded
with a SHA-256 checksum in alohadb_migrations.schema_migrations; a file
whose checksum changed after it was applied is reported and blocks "up".
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import os
import re
import secrets
import shlex
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

MIGRATION_RE = re.compile(r"^(\d{14})_([A-Za-z0-9_\-]+)\.sql$")
TRACKING_DDL = """
CREATE SCHEMA IF NOT EXISTS alohadb_migrations;
CREATE TABLE IF NOT EXISTS alohadb_migrations.schema_migrations (
    version    text PRIMARY KEY,
    name       text NOT NULL,
    checksum   text NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now(),
    applied_by text NOT NULL DEFAULT current_user
);
"""


class CliError(Exception):
    pass


def _connect(db: Optional[str]) -> Any:
    try:
        import psycopg  # type: ignore[import-not-found]
    except ImportError as e:  # pragma: no cover - depends on the environment
        raise CliError('this command needs psycopg: pip install "alohadb[cli]"') from e
    try:
        return psycopg.connect(_dsn(db), autocommit=True)
    except psycopg.OperationalError as e:
        raise CliError(f"cannot connect: {e}".rstrip()) from e


# ---------------------------------------------------------------- migrations

def _files(directory: Path) -> List[Tuple[str, str, Path]]:
    if not directory.is_dir():
        return []
    out = []
    for p in sorted(directory.iterdir()):
        m = MIGRATION_RE.match(p.name)
        if m:
            out.append((m.group(1), m.group(2), p))
    return out


def _checksum(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _applied(conn: Any, create: bool = True) -> Dict[str, Tuple[str, str]]:
    if create:
        conn.execute(TRACKING_DDL)
    elif conn.execute("SELECT to_regclass('alohadb_migrations.schema_migrations')").fetchone()[0] is None:
        return {}
    rows = conn.execute("SELECT version, name, checksum FROM alohadb_migrations.schema_migrations").fetchall()
    return {r[0]: (r[1], r[2]) for r in rows}


def migration_new(args: argparse.Namespace) -> int:
    name = re.sub(r"[^A-Za-z0-9_\-]+", "_", args.name).strip("_")
    if not name:
        raise CliError("migration name must contain letters or digits")
    directory = Path(args.dir)
    directory.mkdir(parents=True, exist_ok=True)
    version = _dt.datetime.now(_dt.timezone.utc).strftime("%Y%m%d%H%M%S")
    path = directory / f"{version}_{name}.sql"
    if path.exists():
        raise CliError(f"{path} already exists")
    path.write_text(f"-- {name}\n")
    print(path)
    return 0


def migration_status(args: argparse.Namespace) -> int:
    conn = _connect(args.db)
    applied = _applied(conn)
    files = _files(Path(args.dir))
    seen = set()
    rc = 0
    for version, name, path in files:
        seen.add(version)
        if version not in applied:
            state = "pending"
        elif applied[version][1] != _checksum(path):
            state = "CHANGED after it was applied"
            rc = 1
        else:
            state = "applied"
        print(f"{version}  {name:40s}  {state}")
    for version, (name, _) in sorted(applied.items()):
        if version not in seen:
            print(f"{version}  {name:40s}  applied, file missing")
    return rc


def _apply_pending(conn: Any, directory: Path, dry_run: bool, target: str = "") -> int:
    """Apply the migrations in directory that conn has not recorded, in order."""
    applied = _applied(conn, create=not dry_run)
    files = _files(directory)
    changed = [v for v, _, p in files if v in applied and applied[v][1] != _checksum(p)]
    if changed:
        raise CliError("applied migrations were edited: " + ", ".join(changed)
                       + " (restore them, or record the new state with 'migration repair')")
    known = {v for v, _, _ in files}
    for version in sorted(set(applied) - known):
        print(f"warning: {version}_{applied[version][0]} is applied{target} but has no file in {directory}",
              file=sys.stderr)
    pending = [(v, n, p) for v, n, p in files if v not in applied]
    if not pending:
        print(f"nothing to apply{target}")
        return 0
    for version, name, path in pending:
        if dry_run:
            print(f"would apply {version}_{name}{target}")
            continue
        try:
            with conn.transaction():
                conn.execute(path.read_text())
                conn.execute("INSERT INTO alohadb_migrations.schema_migrations (version, name, checksum) "
                             "VALUES (%s, %s, %s)", (version, name, _checksum(path)))
        except Exception as e:
            if type(e).__module__.startswith("psycopg"):
                raise CliError(f"{version}_{name} failed and was rolled back: {e}") from e
            raise
        print(f"applied {version}_{name}{target}")
    return 0


def migration_up(args: argparse.Namespace) -> int:
    return _apply_pending(_connect(args.db), Path(args.dir), args.dry_run)


def migration_repair(args: argparse.Namespace) -> int:
    conn = _connect(args.db)
    _applied(conn)
    if args.status == "reverted":
        n = conn.execute("DELETE FROM alohadb_migrations.schema_migrations WHERE version = %s",
                         (args.version,)).rowcount
        print(f"marked {args.version} as not applied ({n} row)")
        return 0
    match = [(v, n, p) for v, n, p in _files(Path(args.dir)) if v == args.version]
    if not match:
        raise CliError(f"no migration file for version {args.version}")
    v, n, p = match[0]
    conn.execute("INSERT INTO alohadb_migrations.schema_migrations (version, name, checksum) "
                 "VALUES (%s, %s, %s) ON CONFLICT (version) DO UPDATE SET checksum = EXCLUDED.checksum, "
                 "name = EXCLUDED.name", (v, n, _checksum(p)))
    print(f"marked {v} as applied (checksum recorded)")
    return 0


# ---------------------------------------------------------------- types

TS_SCALARS = {
    "smallint": "number", "integer": "number", "bigint": "number", "real": "number",
    "double precision": "number", "numeric": "number", "oid": "number", "money": "string",
    "boolean": "boolean",
    "json": "Json", "jsonb": "Json",
    "void": "undefined", "record": "Record<string, unknown>",
}

_TYPES_SQL = r"""
WITH s AS (SELECT unnest(%(schemas)s::text[]) AS nspname)
SELECT 'col' AS kind, n.nspname, c.relname, c.relkind::text, a.attname, a.attnum,
       pg_catalog.format_type(a.atttypid, NULL) AS typ, t.typtype::text, tn.nspname AS typschema,
       (t.typcategory = 'A') AS is_array, et.typname AS elemname, et.typtype::text AS elemtype, etn.nspname AS elemschema,
       NOT a.attnotnull AS nullable, (a.atthasdef OR a.attidentity <> '') AS has_default,
       a.attgenerated <> '' AS generated, a.attidentity = 'a' AS identity_always,
       NULL::text AS extra
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace JOIN s ON s.nspname = n.nspname
  JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
  JOIN pg_catalog.pg_type t ON t.oid = a.atttypid JOIN pg_catalog.pg_namespace tn ON tn.oid = t.typnamespace
  LEFT JOIN pg_catalog.pg_type et ON et.oid = t.typelem AND t.typcategory = 'A'
  LEFT JOIN pg_catalog.pg_namespace etn ON etn.oid = et.typnamespace
 WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f')
UNION ALL
SELECT 'enum', n.nspname, t.typname, NULL, e.enumlabel, e.enumsortorder::int, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
       NULL, NULL, NULL, NULL, NULL
  FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace JOIN s ON s.nspname = n.nspname
  JOIN pg_catalog.pg_enum e ON e.enumtypid = t.oid
UNION ALL
SELECT 'fk', n.nspname, c.relname, NULL, con.conname, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
       pg_catalog.json_build_object(
         'columns', (SELECT json_agg(a.attname ORDER BY k.ord) FROM unnest(con.conkey) WITH ORDINALITY k(attnum, ord)
                       JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum),
         'referencedRelation', rc.relname,
         'referencedColumns', (SELECT json_agg(a.attname ORDER BY k.ord) FROM unnest(con.confkey) WITH ORDINALITY k(attnum, ord)
                       JOIN pg_catalog.pg_attribute a ON a.attrelid = con.confrelid AND a.attnum = k.attnum),
         'isOneToOne', EXISTS (SELECT 1 FROM pg_catalog.pg_index i WHERE i.indrelid = con.conrelid AND i.indisunique
                                AND (SELECT array_agg(x ORDER BY x) FROM unnest(i.indkey::int2[]) x)
                                  = (SELECT array_agg(x ORDER BY x) FROM unnest(con.conkey) x)))::text
  FROM pg_catalog.pg_constraint con JOIN pg_catalog.pg_class c ON c.oid = con.conrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace JOIN s ON s.nspname = n.nspname
  JOIN pg_catalog.pg_class rc ON rc.oid = con.confrelid
 WHERE con.contype = 'f'
UNION ALL
SELECT 'fn', n.nspname, p.proname, NULL, NULL, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
       pg_catalog.json_build_object(
         'args', (SELECT coalesce(json_agg(json_build_object('name', x.name, 'type', pg_catalog.format_type(x.typ, NULL),
                                   'typtype', t.typtype, 'optional', x.ord > p.pronargs - p.pronargdefaults) ORDER BY x.ord), '[]')
                    FROM ROWS FROM (unnest(p.proargtypes::oid[]),
                                    unnest(coalesce(p.proargnames[1:p.pronargs], array_fill(''::text, ARRAY[p.pronargs]))))
                         WITH ORDINALITY x(typ, name, ord)
                    JOIN pg_catalog.pg_type t ON t.oid = x.typ),
         'returns', pg_catalog.format_type(p.prorettype, NULL), 'rettyptype', rt.typtype, 'retset', p.proretset,
         'out', (SELECT json_agg(json_build_object('name', x.name, 'type', pg_catalog.format_type(x.typ, NULL)) ORDER BY x.ord)
                   FROM ROWS FROM (unnest(p.proallargtypes), unnest(p.proargmodes), unnest(p.proargnames))
                        WITH ORDINALITY x(typ, mode, name, ord) WHERE x.mode IN ('o', 't', 'b')),
         'reltable', (SELECT rc.relname FROM pg_catalog.pg_class rc WHERE rc.reltype = p.prorettype))::text
  FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace JOIN s ON s.nspname = n.nspname
  JOIN pg_catalog.pg_type rt ON rt.oid = p.prorettype
 WHERE p.prokind = 'f' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.objid = p.oid AND d.deptype = 'e')
ORDER BY 1, 2, 3, 6
"""


def _ident(name: str) -> str:
    return name if re.match(r"^[A-Za-z_$][A-Za-z0-9_$]*$", name) else repr(name).replace("'", '"')


def _ts_type(typ: str, typtype: Optional[str], typschema: Optional[str], is_array: bool,
             elemname: Optional[str], elemtype: Optional[str], elemschema: Optional[str]) -> str:
    if is_array:
        inner = _ts_type(typ[:-2] if typ.endswith("[]") else (elemname or "unknown"), elemtype, elemschema,
                         False, None, None, None)
        return f"{inner}[]" if re.match(r"^[A-Za-z_\"\[\]]+$", inner) else f"({inner})[]"
    if typtype == "e" and typschema:
        name = typ.split(".")[-1].strip('"')
        return f'Database["{typschema}"]["Enums"]["{name}"]'
    return TS_SCALARS.get(typ, "unknown" if typtype == "c" else "string")


def gen_types(args: argparse.Namespace) -> int:
    conn = _connect(args.db)
    import json
    schemas = args.schema or ["public"]
    rows = conn.execute(_TYPES_SQL, {"schemas": schemas}).fetchall()
    rels: Dict[Tuple[str, str], Dict[str, Any]] = {}
    enums: Dict[Tuple[str, str], List[str]] = {}
    fks: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    fns: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for r in rows:
        kind, nsp, rel = r[0], r[1], r[2]
        if kind == "col":
            entry = rels.setdefault((nsp, rel), {"relkind": r[3], "cols": []})
            entry["cols"].append({
                "name": r[4], "ts": _ts_type(r[6], r[7], r[8], r[9], r[10], r[11], r[12]),
                "nullable": r[13], "has_default": r[14], "generated": r[15], "identity_always": r[16]})
        elif kind == "enum":
            enums.setdefault((nsp, rel), []).append(r[4])
        elif kind == "fk":
            d = json.loads(r[17])
            d["foreignKeyName"] = r[4]
            fks.setdefault((nsp, rel), []).append(d)
        elif kind == "fn":
            fns.setdefault((nsp, rel), []).append(json.loads(r[17]))

    out: List[str] = [
        "// Generated by `alohadb gen types typescript` - do not edit.",
        "export type Json = string | number | boolean | null | { [key: string]: Json | undefined } | Json[]",
        "",
        "export type Database = {",
    ]
    for nsp in schemas:
        out.append(f"  {_ident(nsp)}: {{")
        for section, kinds in (("Tables", ("r", "p", "f")), ("Views", ("v", "m"))):
            out.append(f"    {section}: {{")
            for (s, rel), e in sorted(rels.items()):
                if s != nsp or e["relkind"] not in kinds:
                    continue
                out.append(f"      {_ident(rel)}: {{")
                out.append("        Row: {")
                for c in e["cols"]:
                    out.append(f"          {_ident(c['name'])}: {c['ts']}{' | null' if c['nullable'] else ''}")
                out.append("        }")
                if section == "Tables":
                    for part in ("Insert", "Update"):
                        out.append(f"        {part}: {{")
                        for c in e["cols"]:
                            if c["generated"] or c["identity_always"]:
                                out.append(f"          {_ident(c['name'])}?: never")
                                continue
                            optional = part == "Update" or c["nullable"] or c["has_default"]
                            out.append(f"          {_ident(c['name'])}{'?' if optional else ''}: "
                                       f"{c['ts']}{' | null' if c['nullable'] else ''}")
                        out.append("        }")
                rel_list = fks.get((s, rel), [])
                if rel_list:
                    out.append("        Relationships: [")
                    for fk in rel_list:
                        out.append("          {")
                        out.append(f"            foreignKeyName: {json.dumps(fk['foreignKeyName'])}")
                        out.append(f"            columns: {json.dumps(fk['columns'])}")
                        out.append(f"            isOneToOne: {'true' if fk['isOneToOne'] else 'false'}")
                        out.append(f"            referencedRelation: {json.dumps(fk['referencedRelation'])}")
                        out.append(f"            referencedColumns: {json.dumps(fk['referencedColumns'])}")
                        out.append("          },")
                    out.append("        ]")
                else:
                    out.append("        Relationships: []")
                out.append("      }")
            out.append("    }")
        out.append("    Functions: {")
        for (s, name), overloads in sorted(fns.items()):
            if s != nsp:
                continue
            out.append(f"      {_ident(name)}: " + (" | ".join(_fn_type(f, nsp) for f in overloads)))
        out.append("    }")
        out.append("    Enums: {")
        for (s, name), labels in sorted(enums.items()):
            if s == nsp:
                out.append(f"      {_ident(name)}: " + " | ".join(json.dumps(x) for x in labels))
        out.append("    }")
        out.append("    CompositeTypes: {}")
        out.append("  }")
    out.append("}")
    out += [
        "",
        "type PublicSchema = Database[Extract<keyof Database, \"public\">]",
        "export type Tables<T extends keyof PublicSchema[\"Tables\"]> = PublicSchema[\"Tables\"][T][\"Row\"]",
        "export type TablesInsert<T extends keyof PublicSchema[\"Tables\"]> = PublicSchema[\"Tables\"][T][\"Insert\"]",
        "export type TablesUpdate<T extends keyof PublicSchema[\"Tables\"]> = PublicSchema[\"Tables\"][T][\"Update\"]",
        "export type Enums<T extends keyof PublicSchema[\"Enums\"]> = PublicSchema[\"Enums\"][T]",
        "",
    ] if "public" in schemas else [""]
    text = "\n".join(out)
    if args.out:
        Path(args.out).write_text(text)
        print(args.out)
    else:
        sys.stdout.write(text)
    return 0


def _fn_type(f: Dict[str, Any], nsp: str) -> str:
    def scalar(t: str, typtype: Optional[str] = None) -> str:
        if t.endswith("[]"):
            return scalar(t[:-2]) + "[]"
        return TS_SCALARS.get(t, "unknown" if typtype == "c" else "string")
    args = [a for a in f["args"] if a["name"]]
    if args:
        arg_ts = "{ " + "; ".join(f"{_ident(a['name'])}{'?' if a['optional'] else ''}: {scalar(a['type'], a['typtype'])}"
                                  for a in args) + " }"
    elif f["args"]:
        arg_ts = "Record<string, unknown>"
    else:
        arg_ts = "Record<PropertyKey, never>"
    if f.get("out"):
        ret = "{ " + "; ".join(f"{_ident(o['name'] or 'value')}: {scalar(o['type'])}" for o in f["out"]) + " }"
    elif f.get("reltable"):
        ret = f'Database["{nsp}"]["Tables"]["{f["reltable"]}"]["Row"]'
    else:
        ret = scalar(f["returns"], f.get("rettyptype"))
    if f["retset"]:
        ret = f"{ret}[]"
    return f"{{ Args: {arg_ts}; Returns: {ret} }}"


# ---------------------------------------------------------------- keys

def gen_keys(args: argparse.Namespace) -> int:
    conn = _connect(args.db)
    exp = int((_dt.datetime.now(_dt.timezone.utc) + _dt.timedelta(days=365 * args.years)).timestamp())
    for role in ("anon", "service_role"):
        tok = conn.execute("SELECT pg_restapi_jwt_sign(json_build_object('role', %s::text, 'iss', 'alohadb', "
                           "'iat', extract(epoch FROM now())::bigint, 'exp', %s::bigint)::jsonb)",
                           (role, exp)).fetchone()[0]
        print(f"{role}: {tok}")
    print("(service_role bypasses row-level security: keep it on the server side)", file=sys.stderr)
    return 0


# ---------------------------------------------------------------- local stack

STACK_FILE = Path(".alohadb") / "compose.yaml"
STACK_SERVICE = "db"
DATA_DIR = "/var/lib/alohadb/data"


def _compose_command() -> List[str]:
    """docker compose or podman compose, whichever works (ALOHADB_COMPOSE overrides)."""
    override = os.environ.get("ALOHADB_COMPOSE")
    if override:
        return shlex.split(override)
    for engine in ("docker", "podman"):
        if shutil.which(engine) and subprocess.run([engine, "compose", "version"], stdout=subprocess.DEVNULL,
                                                   stderr=subprocess.DEVNULL).returncode == 0:
            return [engine, "compose"]
    for tool in ("docker-compose", "podman-compose"):
        if shutil.which(tool):
            return [tool]
    raise CliError("no compose tool found: install Docker (docker compose) or Podman with a compose "
                   "provider (podman compose), or set ALOHADB_COMPOSE to the command to use")


def _stack(args: argparse.Namespace, create: bool = False) -> List[str]:
    path = Path(args.file) if args.file else STACK_FILE
    if not path.exists():
        if not create or args.file:
            raise CliError(f"{path} not found: run 'alohadb start' first, or pass --file")
        from importlib import resources
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(resources.files("alohadb").joinpath("compose.yaml").read_text())
        print(f"wrote {path}", flush=True)
    cmd = _compose_command() + ["-f", str(path)]
    if args.project_name:
        cmd += ["-p", args.project_name]
    return cmd


def _run(cmd: List[str], **kw: Any) -> "subprocess.CompletedProcess[str]":
    try:
        return subprocess.run(cmd, text=True, **kw)
    except FileNotFoundError as e:
        raise CliError(f"cannot run {cmd[0]}: {e}") from e


def _stack_info(compose: List[str]) -> Optional[Dict[str, str]]:
    """Connection details from the running stack, or None when it is not running."""
    r = _run(compose + ["exec", "-T", STACK_SERVICE, "sh", "-c",
                        'pg_isready -q -h /tmp || exit 3; echo "USER=${ALOHADB_USER:-postgres}"; '
                        'echo "PASSWORD=$ALOHADB_PASSWORD"; echo "DB=${ALOHADB_DB:-${ALOHADB_USER:-postgres}}"; '
                        f'cat {DATA_DIR}/api-keys.env 2>/dev/null; true'],
             stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    if r.returncode != 0:
        return None
    info: Dict[str, str] = {}
    for line in r.stdout.splitlines():
        if "=" in line and not line.startswith("#"):
            k, v = line.split("=", 1)
            info[k.strip()] = v.strip()
    for port, key in (("5432", "SQL_PORT"), ("8432", "API_PORT")):
        p = _run(compose + ["port", STACK_SERVICE, port], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        if p.returncode == 0 and p.stdout.strip():
            info[key] = p.stdout.strip().splitlines()[0].rsplit(":", 1)[-1]
    return info


def _print_stack(info: Dict[str, str]) -> None:
    from urllib.parse import quote
    user, password = quote(info.get("USER", "postgres"), safe=""), quote(info.get("PASSWORD", ""), safe="")
    cred = f"{user}:{password}" if password else user
    if "SQL_PORT" in info:
        print(f"Database URL:  postgresql://{cred}@localhost:{info['SQL_PORT']}/{quote(info.get('DB', 'postgres'))}")
    if "API_PORT" in info:
        api = f"http://localhost:{info['API_PORT']}"
        print(f"API URL:       {api}")
        print(f"  REST {api}/rest/v1   Auth {api}/auth/v1   Storage {api}/storage/v1")
        print(f"  Realtime ws://localhost:{info['API_PORT']}/realtime/v1/websocket   Functions {api}/functions/v1")
    if "ALOHADB_ANON_KEY" in info:
        print(f"anon key:          {info['ALOHADB_ANON_KEY']}")
        print(f"service_role key:  {info['ALOHADB_SERVICE_ROLE_KEY']}")


def stack_start(args: argparse.Namespace) -> int:
    compose = _stack(args, create=True)
    if _run(compose + ["up", "-d"]).returncode != 0:
        raise CliError("starting the stack failed (see the output above)")
    deadline = time.monotonic() + args.timeout
    while True:
        info = _stack_info(compose)
        if info is not None:
            break
        if time.monotonic() > deadline:
            raise CliError(f"the database did not become ready within {args.timeout} s "
                           f"(see: {' '.join(compose)} logs {STACK_SERVICE})")
        time.sleep(1)
    print("AlohaDB is running.")
    _print_stack(info)
    return 0


def stack_stop(args: argparse.Namespace) -> int:
    compose = _stack(args)
    cmd = compose + ["down"] + (["-v"] if args.remove_data else [])
    if _run(cmd).returncode != 0:
        raise CliError("stopping the stack failed (see the output above)")
    print("stopped" + (" and removed the data volume" if args.remove_data else " (data kept; --remove-data deletes it)"))
    return 0


def stack_status(args: argparse.Namespace) -> int:
    compose = _stack(args)
    _run(compose + ["ps"])
    info = _stack_info(compose)
    if info is None:
        print("AlohaDB is not running (alohadb start)")
        return 1
    _print_stack(info)
    return 0


# ---------------------------------------------------------------- db diff / push

def _dsn(db: Optional[str]) -> str:
    dsn = db or os.environ.get("ALOHADB_DB_URL") or os.environ.get("DATABASE_URL")
    if not dsn:
        raise CliError("no database: pass --db or set ALOHADB_DB_URL / DATABASE_URL")
    return dsn


def _describe(conn: Any) -> str:
    i = conn.info
    host = i.host if not i.host.startswith("/") else f"socket {i.host}"
    return f"{i.dbname} on {host}:{i.port}"


def db_diff(args: argparse.Namespace) -> int:
    from . import schemadiff
    import psycopg  # type: ignore[import-not-found]
    from psycopg.conninfo import make_conninfo  # type: ignore[import-not-found]

    live = _connect(args.db)
    schemas = args.schema or ["public"]
    directory = Path(args.dir)
    admin_dsn = args.shadow_db or _dsn(args.db)
    name = f"alohadb_shadow_{secrets.token_hex(6)}"
    try:
        admin = psycopg.connect(admin_dsn, autocommit=True)
        admin.execute(f'CREATE DATABASE "{name}" TEMPLATE template0')
    except psycopg.Error as e:
        raise CliError(f"cannot create the shadow database: {e}".rstrip()
                       + " (the role needs CREATEDB; or pass --shadow-db with another server)") from e
    try:
        shadow = psycopg.connect(make_conninfo(admin_dsn, dbname=name), autocommit=True)
        try:
            print(f"applying {directory} to a shadow database ({_describe(shadow)})", file=sys.stderr)
            stdout, sys.stdout = sys.stdout, sys.stderr
            try:
                _apply_pending(shadow, directory, False, target=" to the shadow database")
            finally:
                sys.stdout = stdout
            before = schemadiff.snapshot(shadow, schemas)
        finally:
            shadow.close()
        after = schemadiff.snapshot(live, schemas)
    finally:
        admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        admin.close()

    statements = schemadiff.diff(before, after)
    if not statements:
        print(f"no schema differences between {_describe(live)} and {directory} (schemas: {', '.join(schemas)})",
              file=sys.stderr)
        return 0
    text = "\n".join([
        f"-- Generated by 'alohadb db diff': {_describe(live)} compared with {directory}",
        f"-- (schemas: {', '.join(schemas)}).  Review before applying.",
        *("-- " + n for n in schemadiff.unsupported_notes()),
        "SET LOCAL check_function_bodies = off;",
        "",
        *statements,
        "",
    ])
    if args.stdout:
        sys.stdout.write(text)
        return 0
    label = re.sub(r"[^A-Za-z0-9_\-]+", "_", args.name).strip("_") or "schema_diff"
    directory.mkdir(parents=True, exist_ok=True)
    version = _dt.datetime.now(_dt.timezone.utc).strftime("%Y%m%d%H%M%S")
    path = directory / f"{version}_{label}.sql"
    if path.exists():
        raise CliError(f"{path} already exists")
    path.write_text(text)
    print(path)
    print(f"{len(statements)} statement(s); review the file, then apply it with 'alohadb db push'", file=sys.stderr)
    return 0


def db_push(args: argparse.Namespace) -> int:
    conn = _connect(args.db_url or args.db)
    return _apply_pending(conn, Path(args.dir), args.dry_run, target=f" to {_describe(conn)}")


# ---------------------------------------------------------------- edge functions

FUNCTION_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_\-]*$")

FUNCTION_TEMPLATE = """\
// {name}: an edge function, served at /functions/v1/{name}
// (deploy with: alohadb functions deploy {name})
//
// The handler gets a web-platform Request, the env object (env.get(name)
// reads a secret from pg_js_env) and a context with the caller's JWT
// claims and role.  sql`...` and db.query() run SQL as the caller.
export default {{
  async fetch(req, env, ctx) {{
    const {{ name = 'world' }} = req.method === 'POST' ? await req.json() : {{}};
    return Response.json({{ message: `Hello ${{name}}!`, user: ctx.claims.sub ?? null }});
  }},
}};
"""


def _qi(name: str) -> str:
    """A SQL identifier, quoted unless it is a plain lower-case name."""
    if re.match(r"^[a-z_][a-z0-9_]*$", name):
        return name
    return '"' + name.replace('"', '""') + '"'


def _function_ident(name: str) -> str:
    """The SQL name of a function: the URL name with dashes as underscores."""
    if not FUNCTION_NAME_RE.match(name) or len(name) > 63:
        raise CliError(f"invalid function name {name!r}: letters, digits, '_' and '-' only, "
                       "starting with a letter or '_'")
    return name.replace("-", "_")


def _dollar_quote(body: str) -> str:
    """A dollar-quote tag that does not occur in body."""
    tag = "$js$"
    n = 0
    while tag in body:
        n += 1
        tag = f"$js{n}$"
    return tag


def function_sql(name: str, source: str, schema: str = "functions") -> str:
    """CREATE OR REPLACE FUNCTION for an edge function's source."""
    q = _dollar_quote(source)
    return (f"CREATE OR REPLACE FUNCTION {_qi(schema)}.{_qi(_function_ident(name))}(request jsonb)\n"
            f"RETURNS jsonb LANGUAGE js\nAS {q}\n{source}{'' if source.endswith(chr(10)) else chr(10)}{q}")


def functions_new(args: argparse.Namespace) -> int:
    _function_ident(args.name)
    path = Path(args.dir) / args.name / "index.js"
    if path.exists():
        raise CliError(f"{path} already exists")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(FUNCTION_TEMPLATE.format(name=args.name))
    print(path)
    return 0


def _function_dirs(directory: Path, names: Sequence[str]) -> List[Tuple[str, Path]]:
    if names:
        out = []
        for n in names:
            _function_ident(n)
            p = directory / n / "index.js"
            if not p.is_file():
                raise CliError(f"{p} not found")
            out.append((n, p))
        return out
    if not directory.is_dir():
        raise CliError(f"no {directory} directory (create a function with 'alohadb functions new <name>')")
    out = [(d.name, d / "index.js") for d in sorted(directory.iterdir())
           if d.is_dir() and (d / "index.js").is_file() and FUNCTION_NAME_RE.match(d.name)]
    if not out:
        raise CliError(f"no functions in {directory} (expected {directory}/<name>/index.js)")
    return out


def functions_deploy(args: argparse.Namespace) -> int:
    import psycopg  # type: ignore[import-not-found]

    targets = _function_dirs(Path(args.dir), args.names)
    conn = _connect(args.db)
    if conn.execute("SELECT 1 FROM pg_language WHERE lanname = 'js'").fetchone() is None:
        try:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pg_js")
        except psycopg.Error as e:
            raise CliError(f"the JavaScript language is not installed and could not be: {e}".rstrip()
                           + " (a superuser can run: CREATE EXTENSION pg_js)") from e
    conn.execute(f"CREATE SCHEMA IF NOT EXISTS {_qi(args.schema)}")
    failed = 0
    for name, path in targets:
        sql = function_sql(name, path.read_text(), args.schema)
        try:
            with conn.transaction():
                conn.execute(sql)
                if args.grant:
                    # only the listed roles may call it (PostgreSQL grants
                    # EXECUTE on new functions to PUBLIC by default)
                    conn.execute(f"REVOKE EXECUTE ON FUNCTION {_qi(args.schema)}."
                                 f"{_qi(_function_ident(name))}(jsonb) FROM PUBLIC")
                for role in args.grant or []:
                    conn.execute(f"GRANT USAGE ON SCHEMA {_qi(args.schema)} TO {_qi(role)}")
                    conn.execute(f"GRANT EXECUTE ON FUNCTION {_qi(args.schema)}."
                                 f"{_qi(_function_ident(name))}(jsonb) TO {_qi(role)}")
        except psycopg.Error as e:
            failed += 1
            diag = e.diag
            ctx = f"\n{diag.context}" if getattr(diag, "context", None) else ""
            print(f"{name}: {diag.message_primary or e}{ctx}", file=sys.stderr)
            continue
        print(f"deployed {name} -> {args.schema}.{_function_ident(name)}(request jsonb), "
              f"served at /functions/v1/{name}")
    try:
        served = conn.execute("SELECT current_setting('pg_restapi.functions_schema', true)").fetchone()[0]
    except psycopg.Error:
        served = None
    if served is not None and served != args.schema:
        print(f"note: pg_restapi.functions_schema is {served!r}, not {args.schema!r}; set it to serve these "
              "functions over HTTP", file=sys.stderr)
    return 1 if failed else 0


def functions_list(args: argparse.Namespace) -> int:
    conn = _connect(args.db)
    rows = conn.execute(
        "SELECT p.proname, l.lanname, pg_catalog.format_type(p.prorettype, NULL), length(p.prosrc) "
        "FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
        "JOIN pg_catalog.pg_language l ON l.oid = p.prolang "
        "WHERE n.nspname = %s AND p.prokind = 'f' AND p.proargtypes = '3802'::pg_catalog.oidvector "
        "ORDER BY 1", (args.schema,)).fetchall()
    if not rows:
        print(f"no functions in schema {args.schema}", file=sys.stderr)
        return 0
    for proname, lang, ret, size in rows:
        print(f"{proname:32s} /functions/v1/{proname:32s} {lang:10s} returns {ret:10s} {size} bytes")
    return 0


def functions_invoke(args: argparse.Namespace) -> int:
    import json

    conn = _connect(args.db)
    body: Any = None
    if args.data is not None:
        try:
            body = json.loads(args.data)
        except ValueError:
            body = args.data
    method = args.method or ("POST" if args.data is not None else "GET")
    path = args.path if args.path.startswith("/") else "/" + args.path
    request = {"method": method, "path": path, "query": {},
               "url": f"http://localhost/functions/v1/{args.name}{'' if path == '/' else path}",
               "headers": {"content-type": "application/json"} if isinstance(body, (dict, list)) else
                          ({"content-type": "text/plain"} if body is not None else {}),
               "body": body, "claims": {}, "role": None}
    row = conn.execute(f"SELECT {_qi(args.schema)}.{_qi(_function_ident(args.name))}(%s::jsonb)::text",
                       (json.dumps(request),)).fetchone()
    print(row[0] if row[0] is not None else "null")
    return 0


def functions_delete(args: argparse.Namespace) -> int:
    conn = _connect(args.db)
    conn.execute(f"DROP FUNCTION {_qi(args.schema)}.{_qi(_function_ident(args.name))}(jsonb)")
    print(f"dropped {args.schema}.{_function_ident(args.name)}(jsonb)")
    return 0


# ---------------------------------------------------------------- main

def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="alohadb", description="AlohaDB command-line tool")
    ap.add_argument("--db", help="connection string (default: ALOHADB_DB_URL or DATABASE_URL)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    mig = sub.add_parser("migration", help="SQL migrations").add_subparsers(dest="mcmd", required=True)
    for name, fn, helptext in (("new", migration_new, "create a migration file"),
                               ("up", migration_up, "apply pending migrations"),
                               ("status", migration_status, "show applied / pending migrations"),
                               ("repair", migration_repair, "mark a migration applied or reverted")):
        p = mig.add_parser(name, help=helptext)
        p.add_argument("--dir", default="migrations", help="migrations directory (default: migrations)")
        p.set_defaults(func=fn)
        if name == "new":
            p.add_argument("name")
        if name == "up":
            p.add_argument("--dry-run", action="store_true")
        if name == "repair":
            p.add_argument("version")
            p.add_argument("--status", choices=["applied", "reverted"], required=True)

    gen = sub.add_parser("gen", help="generate types or keys").add_subparsers(dest="gcmd", required=True)
    t = gen.add_parser("types", help="generate types").add_subparsers(dest="lang", required=True)
    ts = t.add_parser("typescript", help="TypeScript Database type (usable with createClient<Database>)")
    ts.add_argument("--schema", action="append", help="schema to include (repeatable; default public)")
    ts.add_argument("--out", help="write to this file instead of stdout")
    ts.set_defaults(func=gen_types)
    k = gen.add_parser("keys", help="sign anon and service_role API keys (needs a superuser connection)")
    k.add_argument("--years", type=int, default=10)
    k.set_defaults(func=gen_keys)

    for name, fn, helptext in (("start", stack_start, "start the local development stack (database + HTTP API)"),
                               ("stop", stack_stop, "stop the local development stack"),
                               ("status", stack_status, "show the local stack's URLs and keys")):
        p = sub.add_parser(name, help=helptext)
        p.add_argument("--file", help=f"compose file (default: {STACK_FILE}, written by 'start' when missing)")
        p.add_argument("--project-name", help="compose project name (default: from the compose file)")
        p.set_defaults(func=fn)
        if name == "start":
            p.add_argument("--timeout", type=int, default=300, help="seconds to wait for the database (default 300)")
        if name == "stop":
            p.add_argument("--remove-data", action="store_true", help="also delete the data volume")

    dbp = sub.add_parser("db", help="compare and deploy database schemas").add_subparsers(dest="dcmd", required=True)
    d = dbp.add_parser("diff", help="write a migration with the differences between a database and the migrations")
    d.add_argument("--dir", default="migrations", help="migrations directory (default: migrations)")
    d.add_argument("--schema", action="append", help="schema to compare (repeatable; default public)")
    d.add_argument("--shadow-db", help="server (connection string) on which to create the temporary shadow "
                                       "database (default: the --db server)")
    d.add_argument("--name", default="schema_diff", help="migration name (default: schema_diff)")
    d.add_argument("--stdout", action="store_true", help="print the SQL instead of writing a migration")
    d.set_defaults(func=db_diff)
    pu = dbp.add_parser("push", help="apply pending migrations to a database")
    pu.add_argument("--db-url", help="target database (default: --db, ALOHADB_DB_URL or DATABASE_URL)")
    pu.add_argument("--dir", default="migrations", help="migrations directory (default: migrations)")
    pu.add_argument("--dry-run", action="store_true", help="list the migrations that would be applied")
    pu.set_defaults(func=db_push)

    fns = sub.add_parser("functions", help="JavaScript edge functions (/functions/v1/<name>)") \
        .add_subparsers(dest="fcmd", required=True)
    for name, fn, helptext in (("new", functions_new, "create functions/<name>/index.js from a template"),
                               ("deploy", functions_deploy, "create or replace functions from functions/<name>/index.js"),
                               ("list", functions_list, "list the functions in the functions schema"),
                               ("invoke", functions_invoke, "call a function through SQL (no HTTP server needed)"),
                               ("delete", functions_delete, "drop a function")):
        p = fns.add_parser(name, help=helptext)
        p.add_argument("--dir", default="functions", help="functions directory (default: functions)")
        p.add_argument("--schema", default="functions",
                       help="schema of the functions; pg_restapi.functions_schema (default: functions)")
        p.set_defaults(func=fn)
        if name in ("new", "invoke", "delete"):
            p.add_argument("name")
        if name == "deploy":
            p.add_argument("names", nargs="*", help="functions to deploy (default: all)")
            p.add_argument("--grant", action="append", metavar="ROLE",
                           help="only this role may call the function: revokes EXECUTE from PUBLIC, grants USAGE on "
                                "the schema and EXECUTE on the function (repeatable)")
        if name == "invoke":
            p.add_argument("--data", help="request body (JSON, or text)")
            p.add_argument("--method", help="HTTP method (default: POST with --data, else GET)")
            p.add_argument("--path", default="/", help="sub-path after the function name (default: /)")
    return ap


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return int(args.func(args) or 0)
    except CliError as e:
        print(f"alohadb: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
