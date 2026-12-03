"""Catalog-based schema diff, used by ``alohadb db diff``.

``snapshot(conn, schemas)`` reads the objects of some schemas from the system
catalogs into plain dictionaries; ``diff(old, new)`` returns the SQL
statements that turn a database looking like ``old`` into one looking like
``new``.  Definitions come from the server's own deparsers (pg_get_indexdef,
pg_get_constraintdef, pg_get_viewdef, pg_get_functiondef, ...), read with
``search_path = pg_catalog`` so every name in them is schema-qualified.

Covered: schemas, extensions (in the whole database), enum types, sequences, tables (columns with
type, collation, NOT NULL, default, identity and generated expressions;
partitioning, access method, storage parameters, row-level security flags),
constraints, indexes, views and materialized views, functions and
procedures, triggers, row-level security policies, privileges on schemas,
tables, views, sequences and functions, and the tables of publications that
the migrations create (publications themselves are not compared).

Not covered (see docs): column-level privileges, default privileges, owners,
comments, domains, composite and range types, aggregates, operators, casts,
collations, rules, event triggers, foreign servers, table inheritance
outside partitioning, statistics objects, security labels, sequence values,
renames (a renamed object shows up as a drop plus a create) and data.
Objects that belong to an extension are left out (the extension is diffed).
"""
from __future__ import annotations

from typing import Any, Dict, List, Sequence, Tuple

Snapshot = Dict[str, Dict[Any, Any]]

_NOT_EXT = """NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
                  WHERE d.classid = '{cat}'::pg_catalog.regclass AND d.objid = {oid} AND d.deptype = 'e')"""

_QUERIES: Dict[str, str] = {
    "schemas": """
SELECT pg_catalog.quote_ident(n.nspname) FROM pg_catalog.pg_namespace n WHERE n.nspname = ANY(%(s)s)""",

    "extensions": """
SELECT pg_catalog.quote_ident(e.extname), pg_catalog.quote_ident(n.nspname), e.oid::int8
  FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace
 WHERE e.extname <> 'plpgsql'""",

    "enums": """
SELECT pg_catalog.format('%%I.%%I', n.nspname, t.typname),
       pg_catalog.array_agg(e.enumlabel ORDER BY e.enumsortorder)
  FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
  JOIN pg_catalog.pg_enum e ON e.enumtypid = t.oid
 WHERE n.nspname = ANY(%(s)s) AND """ + _NOT_EXT.format(cat="pg_type", oid="t.oid") + """
 GROUP BY 1""",

    "sequences": """
SELECT pg_catalog.format('%%I.%%I', n.nspname, c.relname),
       pg_catalog.format_type(s.seqtypid, NULL), s.seqstart, s.seqincrement, s.seqmin, s.seqmax,
       s.seqcache, s.seqcycle,
       (SELECT pg_catalog.format('%%I.%%I.%%I', tn.nspname, tc.relname, a.attname)
          FROM pg_catalog.pg_depend d JOIN pg_catalog.pg_class tc ON tc.oid = d.refobjid
          JOIN pg_catalog.pg_namespace tn ON tn.oid = tc.relnamespace
          JOIN pg_catalog.pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
         WHERE d.classid = 'pg_class'::pg_catalog.regclass AND d.objid = c.oid AND d.deptype = 'a'
           AND d.refclassid = 'pg_class'::pg_catalog.regclass)
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  JOIN pg_catalog.pg_sequence s ON s.seqrelid = c.oid
 WHERE c.relkind = 'S' AND n.nspname = ANY(%(s)s)
   AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = 'pg_class'::pg_catalog.regclass
                    AND d.objid = c.oid AND d.deptype = 'i')
   AND """ + _NOT_EXT.format(cat="pg_class", oid="c.oid"),

    "tables": """
SELECT pg_catalog.format('%%I.%%I', n.nspname, c.relname), c.oid::int8, c.relkind::text, c.relpersistence::text,
       c.relrowsecurity, c.relforcerowsecurity, am.amname, c.reloptions,
       (SELECT pg_catalog.format('%%I.%%I', pn.nspname, pc.relname) FROM pg_catalog.pg_inherits i
          JOIN pg_catalog.pg_class pc ON pc.oid = i.inhparent JOIN pg_catalog.pg_namespace pn ON pn.oid = pc.relnamespace
         WHERE c.relispartition AND i.inhrelid = c.oid),
       CASE WHEN c.relispartition THEN pg_catalog.pg_get_expr(c.relpartbound, c.oid) END,
       CASE WHEN c.relkind = 'p' THEN pg_catalog.pg_get_partkeydef(c.oid) END
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_catalog.pg_am am ON am.oid = c.relam
 WHERE c.relkind IN ('r', 'p') AND n.nspname = ANY(%(s)s) AND """ + _NOT_EXT.format(cat="pg_class", oid="c.oid"),

    "columns": """
SELECT pg_catalog.format('%%I.%%I', n.nspname, c.relname), pg_catalog.quote_ident(a.attname), a.attnum,
       pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull,
       pg_catalog.pg_get_expr(ad.adbin, ad.adrelid), a.attidentity::text, a.attgenerated::text,
       CASE WHEN a.attcollation <> t.typcollation THEN
         (SELECT pg_catalog.format('%%I.%%I', cn.nspname, co.collname) FROM pg_catalog.pg_collation co
            JOIN pg_catalog.pg_namespace cn ON cn.oid = co.collnamespace WHERE co.oid = a.attcollation) END
  FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
  LEFT JOIN pg_catalog.pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
 WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition AND a.attnum > 0 AND NOT a.attisdropped
   AND n.nspname = ANY(%(s)s) AND """ + _NOT_EXT.format(cat="pg_class", oid="c.oid") + """
 ORDER BY 1, a.attnum""",

    "constraints": """
SELECT pg_catalog.format('%%I.%%I', n.nspname, c.relname), pg_catalog.quote_ident(con.conname), con.contype::text,
       pg_catalog.pg_get_constraintdef(con.oid, true)
  FROM pg_catalog.pg_constraint con JOIN pg_catalog.pg_class c ON c.oid = con.conrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE con.contype IN ('p', 'u', 'f', 'c', 'x') AND con.conislocal AND con.conparentid = 0
   AND n.nspname = ANY(%(s)s) AND """ + _NOT_EXT.format(cat="pg_class", oid="c.oid"),

    "indexes": """
SELECT pg_catalog.format('%%I.%%I', n.nspname, ic.relname), pg_catalog.pg_get_indexdef(i.indexrelid),
       pg_catalog.format('%%I.%%I', n.nspname, c.relname)
  FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
  JOIN pg_catalog.pg_class c ON c.oid = i.indrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = ANY(%(s)s) AND c.relkind IN ('r', 'p', 'm')
   AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint con WHERE con.conindid = i.indexrelid
                    AND con.conrelid = i.indrelid AND con.contype IN ('p', 'u', 'x'))
   AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits h WHERE h.inhrelid = i.indexrelid)
   AND """ + _NOT_EXT.format(cat="pg_class", oid="c.oid"),

    "views": """
SELECT pg_catalog.format('%%I.%%I', n.nspname, c.relname), c.oid::int8, c.relkind::text,
       pg_catalog.pg_get_viewdef(c.oid, true), c.reloptions
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE c.relkind IN ('v', 'm') AND n.nspname = ANY(%(s)s) AND """ + _NOT_EXT.format(cat="pg_class", oid="c.oid"),

    "functions": """
SELECT pg_catalog.format('%%I.%%I(%%s)', n.nspname, p.proname, pg_catalog.pg_get_function_identity_arguments(p.oid)),
       p.oid::int8, p.prokind::text, pg_catalog.pg_get_functiondef(p.oid), pg_catalog.pg_get_function_result(p.oid)
  FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
 WHERE p.prokind IN ('f', 'p') AND n.nspname = ANY(%(s)s) AND """ + _NOT_EXT.format(cat="pg_proc", oid="p.oid"),

    "triggers": """
SELECT pg_catalog.format('%%I.%%I', n.nspname, c.relname), pg_catalog.quote_ident(t.tgname), pg_catalog.pg_get_triggerdef(t.oid, true)
  FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE NOT t.tgisinternal AND t.tgparentid = 0 AND n.nspname = ANY(%(s)s)
   AND """ + _NOT_EXT.format(cat="pg_class", oid="c.oid"),

    "policies": """
SELECT pg_catalog.format('%%I.%%I', n.nspname, c.relname), pg_catalog.quote_ident(pol.polname), pol.polpermissive, pol.polcmd::text,
       (SELECT pg_catalog.string_agg(CASE WHEN x.r = 0 THEN 'PUBLIC' ELSE pg_catalog.quote_ident(pg_catalog.pg_get_userbyid(x.r)) END,
                                     ', ' ORDER BY x.r <> 0, pg_catalog.pg_get_userbyid(x.r))
          FROM pg_catalog.unnest(pol.polroles) x(r)),
       pg_catalog.pg_get_expr(pol.polqual, pol.polrelid), pg_catalog.pg_get_expr(pol.polwithcheck, pol.polrelid)
  FROM pg_catalog.pg_policy pol JOIN pg_catalog.pg_class c ON c.oid = pol.polrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = ANY(%(s)s) AND """ + _NOT_EXT.format(cat="pg_class", oid="c.oid"),

    "grants": """
WITH g AS (
  SELECT 'SCHEMA' AS kind, pg_catalog.quote_ident(n.nspname) AS obj, a.grantee, a.privilege_type, a.is_grantable,
         n.nspowner AS owner
    FROM pg_catalog.pg_namespace n, pg_catalog.aclexplode(COALESCE(n.nspacl, pg_catalog.acldefault('n'::"char", n.nspowner))) a
   WHERE n.nspname = ANY(%(s)s)
  UNION ALL
  SELECT CASE WHEN c.relkind = 'S' THEN 'SEQUENCE' ELSE 'TABLE' END, pg_catalog.format('%%I.%%I', n.nspname, c.relname),
         a.grantee, a.privilege_type, a.is_grantable, c.relowner
    FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace,
         pg_catalog.aclexplode(COALESCE(c.relacl, pg_catalog.acldefault(CASE WHEN c.relkind = 'S' THEN 's' ELSE 'r' END::"char",
                                                                          c.relowner))) a
   WHERE c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f') AND n.nspname = ANY(%(s)s)
     AND """ + _NOT_EXT.format(cat="pg_class", oid="c.oid") + """
  UNION ALL
  SELECT CASE WHEN p.prokind = 'p' THEN 'PROCEDURE' ELSE 'FUNCTION' END,
         pg_catalog.format('%%I.%%I(%%s)', n.nspname, p.proname, pg_catalog.pg_get_function_identity_arguments(p.oid)),
         a.grantee, a.privilege_type, a.is_grantable, p.proowner
    FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace,
         pg_catalog.aclexplode(COALESCE(p.proacl, pg_catalog.acldefault('f'::"char", p.proowner))) a
   WHERE p.prokind IN ('f', 'p') AND n.nspname = ANY(%(s)s) AND """ + _NOT_EXT.format(cat="pg_proc", oid="p.oid") + """
)
SELECT kind, obj, CASE WHEN grantee = 0 THEN 'PUBLIC' ELSE pg_catalog.quote_ident(pg_catalog.pg_get_userbyid(grantee)) END,
       privilege_type, is_grantable
  FROM g WHERE grantee <> owner""",

    "pubnames": """
SELECT pg_catalog.quote_ident(p.pubname) FROM pg_catalog.pg_publication p WHERE NOT p.puballtables""",

    "publications": """
SELECT pg_catalog.quote_ident(p.pubname), pg_catalog.format('%%I.%%I', pt.schemaname, pt.tablename)
  FROM pg_catalog.pg_publication p JOIN pg_catalog.pg_publication_tables pt ON pt.pubname = p.pubname
 WHERE NOT p.puballtables AND pt.schemaname = ANY(%(s)s)""",
}


def snapshot(conn: Any, schemas: Sequence[str]) -> Snapshot:
    """Read the objects of ``schemas`` from the catalogs of ``conn`` (psycopg 3)."""
    conn.execute("SET search_path = pg_catalog")
    params = {"s": list(schemas)}

    def rows(kind: str) -> List[Tuple[Any, ...]]:
        return [tuple(r) for r in conn.execute(_QUERIES[kind], params).fetchall()]

    snap: Snapshot = {
        "schemas": {r[0]: True for r in rows("schemas")},
        "extensions": {r[0]: {"schema": r[1], "oid": r[2]} for r in rows("extensions")},
        "enums": {r[0]: list(r[1]) for r in rows("enums")},
        "sequences": {r[0]: {"type": r[1], "start": r[2], "increment": r[3], "min": r[4], "max": r[5],
                             "cache": r[6], "cycle": r[7], "owned_by": r[8]} for r in rows("sequences")},
        "tables": {}, "constraints": {}, "indexes": {}, "views": {}, "functions": {},
        "triggers": {}, "policies": {}, "grants": {}, "publications": {},
        "pubnames": {r[0]: True for r in rows("pubnames")},
    }
    for r in rows("tables"):
        snap["tables"][r[0]] = {"oid": r[1], "kind": r[2], "persistence": r[3], "rls": r[4], "force_rls": r[5],
                                "am": r[6], "options": sorted(r[7] or []), "parent": r[8], "bound": r[9],
                                "partkey": r[10], "columns": {}}
    for r in rows("columns"):
        t = snap["tables"].get(r[0])
        if t is not None:
            t["columns"][r[1]] = {"num": r[2], "type": r[3], "notnull": r[4], "default": r[5],
                                  "identity": r[6], "generated": r[7], "collation": r[8]}
    for r in rows("constraints"):
        snap["constraints"][(r[0], r[1])] = {"type": r[2], "def": r[3]}
    for r in rows("indexes"):
        snap["indexes"][r[0]] = {"def": r[1], "table": r[2]}
    for r in rows("views"):
        snap["views"][r[0]] = {"oid": r[1], "kind": r[2], "def": r[3].strip().rstrip(";"),
                               "options": sorted(r[4] or [])}
    for r in rows("functions"):
        snap["functions"][r[0]] = {"oid": r[1], "kind": r[2], "def": r[3].strip(), "result": r[4]}
    for r in rows("triggers"):
        snap["triggers"][(r[0], r[1])] = r[2]
    for r in rows("policies"):
        snap["policies"][(r[0], r[1])] = {"permissive": r[2], "cmd": r[3], "roles": r[4],
                                          "using": r[5], "check": r[6]}
    for r in rows("grants"):
        snap["grants"][(r[0], r[1], r[2], r[3])] = r[4]
    for r in rows("publications"):
        snap["publications"][(r[0], r[1])] = True
    conn.execute("RESET search_path")
    return snap


# ---------------------------------------------------------------- SQL text

def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _column_sql(name: str, c: Dict[str, Any]) -> str:
    out = f"{name} {c['type']}"
    if c.get("collation"):
        out += f" COLLATE {c['collation']}"
    if c.get("generated"):
        out += f" GENERATED ALWAYS AS ({c['default']}) {'VIRTUAL' if c['generated'] == 'v' else 'STORED'}"
    elif c.get("identity"):
        out += f" GENERATED {'ALWAYS' if c['identity'] == 'a' else 'BY DEFAULT'} AS IDENTITY"
    elif c.get("default") is not None:
        out += f" DEFAULT {c['default']}"
    if c.get("notnull"):
        out += " NOT NULL"
    return out


def _create_table(name: str, t: Dict[str, Any]) -> str:
    unlogged = "UNLOGGED " if t["persistence"] == "u" else ""
    if t.get("parent"):
        sql = f"CREATE {unlogged}TABLE {name} PARTITION OF {t['parent']} {t['bound']}"
    else:
        cols = sorted(t["columns"].items(), key=lambda kv: kv[1]["num"])
        body = ",\n".join(f"    {_column_sql(n, c)}" for n, c in cols)
        sql = f"CREATE {unlogged}TABLE {name} (\n{body}\n)"
    if t.get("partkey"):
        sql += f" PARTITION BY {t['partkey']}"
    if t.get("am") and t["am"] != "heap" and t["kind"] == "r":
        sql += f" USING {t['am']}"
    if t.get("options"):
        sql += f" WITH ({', '.join(t['options'])})"
    return sql + ";"


def _sequence_sql(verb: str, name: str, s: Dict[str, Any]) -> str:
    return (f"{verb} SEQUENCE {name} AS {s['type']} INCREMENT BY {s['increment']} MINVALUE {s['min']} "
            f"MAXVALUE {s['max']} START WITH {s['start']} CACHE {s['cache']}{'' if s['cycle'] else ' NO'} CYCLE;")


def _policy_sql(key: Tuple[str, str], p: Dict[str, Any]) -> str:
    table, name = key
    cmd = {"r": "SELECT", "a": "INSERT", "w": "UPDATE", "d": "DELETE", "*": "ALL"}[p["cmd"]]
    sql = (f"CREATE POLICY {name} ON {table} AS {'PERMISSIVE' if p['permissive'] else 'RESTRICTIVE'} "
           f"FOR {cmd} TO {p['roles']}")
    if p.get("using") is not None:
        sql += f" USING ({p['using']})"
    if p.get("check") is not None:
        sql += f" WITH CHECK ({p['check']})"
    return sql + ";"


# ---------------------------------------------------------------- diff

def diff(old: Snapshot, new: Snapshot) -> List[str]:
    """SQL statements that change a database matching ``old`` into ``new``."""
    drops: List[str] = []
    creates: List[str] = []

    def added(kind: str) -> List[Any]:
        return [k for k in new[kind] if k not in old[kind]]

    def removed(kind: str) -> List[Any]:
        return [k for k in old[kind] if k not in new[kind]]

    def changed(kind: str) -> List[Any]:
        return [k for k in new[kind] if k in old[kind] and not _same(old[kind][k], new[kind][k])]

    tables_dropped = set(removed("tables"))
    views_redo = set(removed("views")) | set(changed("views"))
    funcs_redo = set(removed("functions")) | {k for k in changed("functions")
                                              if old["functions"][k]["result"] != new["functions"][k]["result"]
                                              or old["functions"][k]["kind"] != new["functions"][k]["kind"]}

    # -- drops, dependents first
    for key in sorted(removed("publications")):
        if key[1] not in tables_dropped and key[0] in new["pubnames"]:
            drops.append(f"ALTER PUBLICATION {key[0]} DROP TABLE {key[1]};")
    for key in sorted(removed("policies")) + sorted(changed("policies")):
        if key[0] not in tables_dropped:
            drops.append(f"DROP POLICY IF EXISTS {key[1]} ON {key[0]};")
    # triggers and foreign keys go first even on tables that are dropped: they
    # tie the table to functions and other tables that may be dropped before it
    for key in sorted(removed("triggers")) + sorted(changed("triggers")):
        drops.append(f"DROP TRIGGER IF EXISTS {key[1]} ON {key[0]};")
    for name in sorted(views_redo, key=lambda n: -old["views"][n]["oid"]):
        kind = "MATERIALIZED VIEW" if old["views"][name]["kind"] == "m" else "VIEW"
        drops.append(f"DROP {kind} IF EXISTS {name};")
    con_redo = set(removed("constraints")) | set(changed("constraints"))
    for key in sorted(con_redo, key=lambda k: (old["constraints"][k]["type"] != "f", k)):
        if key[0] not in tables_dropped or old["constraints"][key]["type"] == "f":
            drops.append(f"ALTER TABLE {key[0]} DROP CONSTRAINT IF EXISTS {key[1]};")
    for name in sorted(removed("indexes")) + sorted(changed("indexes")):
        if old["indexes"][name]["table"] not in tables_dropped:
            drops.append(f"DROP INDEX IF EXISTS {name};")
    for name in sorted(funcs_redo, key=lambda n: -old["functions"][n]["oid"]):
        kind = "PROCEDURE" if old["functions"][name]["kind"] == "p" else "FUNCTION"
        drops.append(f"DROP {kind} IF EXISTS {name};")
    for name in sorted(tables_dropped, key=lambda n: -old["tables"][n]["oid"]):
        drops.append(f"DROP TABLE IF EXISTS {name};  -- WARNING: deletes the table's data")
    for name in sorted(removed("sequences")):
        drops.append(f"DROP SEQUENCE IF EXISTS {name};")
    for name in sorted(removed("enums")):
        drops.append(f"DROP TYPE IF EXISTS {name};")
    for name in sorted(removed("extensions"), key=lambda n: -old["extensions"][n]["oid"]):
        drops.append(f"DROP EXTENSION IF EXISTS {name};")
    for name in sorted(removed("schemas")):
        drops.append(f"DROP SCHEMA IF EXISTS {name};")

    # -- creates and changes, dependencies first
    for name in sorted(added("schemas")):
        creates.append(f"CREATE SCHEMA IF NOT EXISTS {name};")
    for name in sorted(added("extensions"), key=lambda n: new["extensions"][n]["oid"]):
        # extensions are compared in the whole database: the objects of the
        # compared schemas may use them (auth.uid() in a policy, ...).  The
        # schema is named when it is one of the compared schemas; otherwise
        # the extension's own default applies (and is created if needed).
        schema = new["extensions"][name]["schema"]
        where = f" SCHEMA {schema}" if schema in new["schemas"] else ""
        creates.append(f"CREATE EXTENSION IF NOT EXISTS {name}{where} CASCADE;")
    for name in sorted(changed("extensions")):
        creates.append(f"ALTER EXTENSION {name} SET SCHEMA {new['extensions'][name]['schema']};")
    for name in sorted(added("enums")):
        creates.append(f"CREATE TYPE {name} AS ENUM ({', '.join(_lit(v) for v in new['enums'][name])});")
    for name in sorted(changed("enums")):
        before, after = old["enums"][name], new["enums"][name]
        if [v for v in after if v in before] != before:
            creates.append(f"-- {name}: enum labels were removed or reordered ({before} -> {after}); "
                           "this needs a new type and a column conversion, not generated")
            continue
        for i, v in enumerate(after):
            if v not in before:
                where = f" AFTER {_lit(after[i - 1])}" if i > 0 else f" BEFORE {_lit(after[i + 1])}"
                creates.append(f"ALTER TYPE {name} ADD VALUE IF NOT EXISTS {_lit(v)}{where};")
    for name in sorted(added("sequences")):
        creates.append(_sequence_sql("CREATE", name, new["sequences"][name]))
    for name in sorted(changed("sequences")):
        o, n = old["sequences"][name], new["sequences"][name]
        if {k: v for k, v in o.items() if k != "owned_by"} != {k: v for k, v in n.items() if k != "owned_by"}:
            creates.append(_sequence_sql("ALTER", name, n))

    new_tables = sorted(added("tables"), key=lambda n: (new["tables"][n].get("parent") is not None,
                                                         new["tables"][n]["oid"]))
    for name in new_tables:
        creates.append(_create_table(name, new["tables"][name]))
        t = new["tables"][name]
        if t["rls"]:
            creates.append(f"ALTER TABLE {name} ENABLE ROW LEVEL SECURITY;")
        if t["force_rls"]:
            creates.append(f"ALTER TABLE {name} FORCE ROW LEVEL SECURITY;")
    for name in sorted(k for k in new["tables"] if k in old["tables"]):
        creates += _alter_table(name, old["tables"][name], new["tables"][name])

    for name in sorted(new["sequences"]):
        owner = new["sequences"][name]["owned_by"]
        if owner and (name not in old["sequences"] or old["sequences"][name]["owned_by"] != owner):
            creates.append(f"ALTER SEQUENCE {name} OWNED BY {owner};")
        elif not owner and name in old["sequences"] and old["sequences"][name]["owned_by"]:
            creates.append(f"ALTER SEQUENCE {name} OWNED BY NONE;")

    for name in sorted(new["functions"], key=lambda n: new["functions"][n]["oid"]):
        if name in funcs_redo or name not in old["functions"]:
            creates.append(new["functions"][name]["def"] + ";")
            kind = "PROCEDURE" if new["functions"][name]["kind"] == "p" else "FUNCTION"
            if (kind, name, "PUBLIC", "EXECUTE") not in new["grants"]:
                # a new function is executable by PUBLIC until revoked
                creates.append(f"REVOKE EXECUTE ON {kind} {name} FROM PUBLIC;")
        elif not _same(old["functions"][name], new["functions"][name]):
            creates.append(new["functions"][name]["def"] + ";")

    con_new = [k for k in new["constraints"] if k not in old["constraints"] or k in con_redo]
    for key in sorted(con_new, key=lambda k: (new["constraints"][k]["type"] == "f", k)):
        creates.append(f"ALTER TABLE {key[0]} ADD CONSTRAINT {key[1]} {new['constraints'][key]['def']};")
    for name in sorted(added("indexes")) + sorted(changed("indexes")):
        creates.append(new["indexes"][name]["def"] + ";")
    for name in sorted(new["views"], key=lambda n: new["views"][n]["oid"]):
        if name in old["views"] and name not in views_redo:
            continue
        v = new["views"][name]
        opts = f" WITH ({', '.join(v['options'])})" if v["options"] else ""
        kind = "MATERIALIZED VIEW" if v["kind"] == "m" else "VIEW"
        creates.append(f"CREATE {kind} {name}{opts} AS\n{v['def']};")
    for key in sorted(added("triggers")) + sorted(changed("triggers")):
        creates.append(new["triggers"][key] + ";")
    for key in sorted(added("policies")) + sorted(changed("policies")):
        creates.append(_policy_sql(key, new["policies"][key]))

    grants: Dict[Tuple[str, str, str, str], List[str]] = {}
    for key in sorted(new["grants"]):
        kind, obj, grantee, priv = key
        if old["grants"].get(key) == new["grants"][key] and obj not in views_redo and obj not in funcs_redo:
            continue
        if grantee == "PUBLIC" and priv == "EXECUTE" and key not in old["grants"]:
            continue    # functions are created executable by PUBLIC
        if key in old["grants"] and old["grants"][key] and not new["grants"][key]:
            verb = "REVOKE GRANT OPTION FOR"
        else:
            verb = "GRANT WITH GRANT OPTION" if new["grants"][key] else "GRANT"
        grants.setdefault((verb, kind, obj, grantee), []).append(priv)
    for key in sorted(k for k in old["grants"] if k not in new["grants"]):
        kind, obj, grantee, priv = key
        if not _gone(kind, obj, old, new, views_redo, funcs_redo):
            grants.setdefault(("REVOKE", kind, obj, grantee), []).append(priv)
    for (verb, kind, obj, grantee), privs in sorted(grants.items(), key=lambda kv: (kv[0][1], kv[0][2], kv[0][3],
                                                                                   kv[0][0])):
        p = ", ".join(sorted(privs))
        if verb == "GRANT WITH GRANT OPTION":
            creates.append(f"GRANT {p} ON {kind} {obj} TO {grantee} WITH GRANT OPTION;")
        elif verb == "GRANT":
            creates.append(f"GRANT {p} ON {kind} {obj} TO {grantee};")
        else:
            creates.append(f"{verb} {p} ON {kind} {obj} FROM {grantee};")
    for key in sorted(added("publications")):
        if key[0] in old["pubnames"]:
            creates.append(f"ALTER PUBLICATION {key[0]} ADD TABLE {key[1]};")
        else:
            # publications themselves are not compared; this one may come
            # with an extension created above (the realtime publication)
            pub = key[0][1:-1].replace('""', '"') if key[0].startswith('"') else key[0]
            creates.append(f"DO $$BEGIN\n"
                           f"  IF EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = {_lit(pub)}) THEN\n"
                           f"    ALTER PUBLICATION {key[0]} ADD TABLE {key[1]};\n"
                           f"  ELSE\n"
                           f"    RAISE WARNING 'publication % does not exist: table % not added', "
                           f"{_lit(pub)}, {_lit(key[1])};\n"
                           f"  END IF;\nEND$$;")

    return drops + creates


def _same(a: Any, b: Any) -> bool:
    """Equal definitions; object ids (used only for ordering) are ignored."""
    if isinstance(a, dict) and isinstance(b, dict):
        return {k: v for k, v in a.items() if k != "oid"} == {k: v for k, v in b.items() if k != "oid"}
    return bool(a == b)


def _gone(kind: str, obj: str, old: Snapshot, new: Snapshot, views: set, funcs: set) -> bool:
    """An object that no longer exists, or was dropped and created again (fresh privileges)."""
    if kind == "SCHEMA":
        return obj not in new["schemas"]
    if kind == "SEQUENCE":
        return obj not in new["sequences"]
    if kind in ("FUNCTION", "PROCEDURE"):
        return obj not in new["functions"] or obj in funcs
    return (obj not in new["tables"] and obj not in new["views"]) or obj in views


def _alter_table(name: str, o: Dict[str, Any], n: Dict[str, Any]) -> List[str]:
    out: List[str] = []
    if (o["kind"], o["parent"], o["bound"], o["partkey"], o["am"]) != (n["kind"], n["parent"], n["bound"],
                                                                        n["partkey"], n["am"]):
        out.append(f"-- {name}: partitioning or access method changed; not generated (recreate the table)")
    if o["persistence"] != n["persistence"]:
        out.append(f"ALTER TABLE {name} SET {'UNLOGGED' if n['persistence'] == 'u' else 'LOGGED'};")
    if o["options"] != n["options"]:
        gone = [x.split("=", 1)[0] for x in o["options"]
                if x.split("=", 1)[0] not in {y.split("=", 1)[0] for y in n["options"]}]
        if gone:
            out.append(f"ALTER TABLE {name} RESET ({', '.join(gone)});")
        if n["options"]:
            out.append(f"ALTER TABLE {name} SET ({', '.join(n['options'])});")
    if o["rls"] != n["rls"]:
        out.append(f"ALTER TABLE {name} {'ENABLE' if n['rls'] else 'DISABLE'} ROW LEVEL SECURITY;")
    if o["force_rls"] != n["force_rls"]:
        out.append(f"ALTER TABLE {name} {'' if n['force_rls'] else 'NO '}FORCE ROW LEVEL SECURITY;")
    oc, nc = o["columns"], n["columns"]
    for col in sorted(oc, key=lambda c: oc[c]["num"]):
        if col not in nc:
            out.append(f"ALTER TABLE {name} DROP COLUMN {col};  -- WARNING: deletes the column's data")
    for col in sorted(nc, key=lambda c: nc[c]["num"]):
        c = nc[col]
        if col not in oc:
            out.append(f"ALTER TABLE {name} ADD COLUMN {_column_sql(col, c)};")
            continue
        p = oc[col]
        q = col
        if (p["generated"], p["identity"]) != (c["generated"], c["identity"]) or \
                (c["generated"] and p["default"] != c["default"]):
            if p["identity"] and not c["identity"] and not c["generated"] and not p["generated"]:
                out.append(f"ALTER TABLE {name} ALTER COLUMN {q} DROP IDENTITY;")
            elif c["identity"] and not p["identity"] and not p["generated"] and not c["generated"]:
                if p["default"] is not None:
                    out.append(f"ALTER TABLE {name} ALTER COLUMN {q} DROP DEFAULT;")
                kind = "ALWAYS" if c["identity"] == "a" else "BY DEFAULT"
                out.append(f"ALTER TABLE {name} ALTER COLUMN {q} ADD GENERATED {kind} AS IDENTITY;")
            elif p["identity"] and c["identity"]:
                kind = "ALWAYS" if c["identity"] == "a" else "BY DEFAULT"
                out.append(f"ALTER TABLE {name} ALTER COLUMN {q} SET GENERATED {kind};")
            else:
                out.append(f"-- {name}.{q}: generated column expression changed; not generated "
                           f"(drop and add the column: {_column_sql(col, c)})")
        if p["type"] != c["type"] or p["collation"] != c["collation"]:
            coll = f" COLLATE {c['collation']}" if c["collation"] else ""
            out.append(f"ALTER TABLE {name} ALTER COLUMN {q} TYPE {c['type']}{coll} USING {q}::{c['type']};")
        if not c["generated"] and not c["identity"] and not p["identity"] and p["default"] != c["default"]:
            if c["default"] is None:
                out.append(f"ALTER TABLE {name} ALTER COLUMN {q} DROP DEFAULT;")
            else:
                out.append(f"ALTER TABLE {name} ALTER COLUMN {q} SET DEFAULT {c['default']};")
        if p["notnull"] != c["notnull"]:
            out.append(f"ALTER TABLE {name} ALTER COLUMN {q} {'SET' if c['notnull'] else 'DROP'} NOT NULL;")
    return out


def unsupported_notes() -> List[str]:
    return [
        "Not compared: column-level privileges, default privileges, owners, comments, domains,",
        "composite and range types, aggregates, operators, casts, collations, rules, event",
        "triggers, foreign servers, inheritance outside partitioning, statistics objects and",
        "renames (shown as a drop plus a create).  Review before applying.",
    ]
