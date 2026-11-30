"""alohadb command-line tool: migrations, TypeScript type generation, API keys.

    alohadb migration new <name>              create migrations/<timestamp>_<name>.sql
    alohadb migration up [--dry-run]          apply pending migrations, in order
    alohadb migration status                  applied / pending / changed
    alohadb migration repair <version> --status applied|reverted
    alohadb gen types typescript [--schema public ...] [--out database.types.ts]
    alohadb gen keys [--years 10]             sign anon and service_role keys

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
import sys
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
    dsn = db or os.environ.get("ALOHADB_DB_URL") or os.environ.get("DATABASE_URL")
    if not dsn:
        raise CliError("no database: pass --db or set ALOHADB_DB_URL / DATABASE_URL")
    return psycopg.connect(dsn, autocommit=True)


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


def _applied(conn: Any) -> Dict[str, Tuple[str, str]]:
    conn.execute(TRACKING_DDL)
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


def migration_up(args: argparse.Namespace) -> int:
    conn = _connect(args.db)
    applied = _applied(conn)
    files = _files(Path(args.dir))
    changed = [v for v, _, p in files if v in applied and applied[v][1] != _checksum(p)]
    if changed:
        raise CliError("applied migrations were edited: " + ", ".join(changed)
                       + " (restore them, or record the new state with 'migration repair')")
    pending = [(v, n, p) for v, n, p in files if v not in applied]
    if not pending:
        print("nothing to apply")
        return 0
    for version, name, path in pending:
        if args.dry_run:
            print(f"would apply {version}_{name}")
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
        print(f"applied {version}_{name}")
    return 0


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
