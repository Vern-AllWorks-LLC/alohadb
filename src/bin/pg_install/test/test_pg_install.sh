#!/bin/bash
# End-to-end test of pg_install, extension_abi_compat and the conflict list.
#
#   test_pg_install.sh BINDIR WORKDIR [PG19_PG_CONFIG]
#
# Creates a throwaway cluster in WORKDIR (listening on 127.0.0.1:$TEST_PORT,
# default 55950) and changes the installation that BINDIR belongs to: run it
# against a scratch installation only.  Everything it installs is deleted
# again and removed built-ins are restored.  PG18_PG_CONFIG, if given, is a
# stock PostgreSQL 19 pg_config used to build a PostgreSQL 19 library for the
# extension_abi_compat tests.  The C test extension is built with PGXS, so
# make and a C compiler must be available (set SKIP_BUILD=1 to skip it).
set -u
B=$1 W=$2 PG19=${3:-}
HERE=$(cd "$(dirname "$0")" && pwd)
PORT=${TEST_PORT:-55950}
export PGHOST=127.0.0.1 PGPORT=$PORT PGDATABASE=postgres
PGUSER=${PGUSER:-$(id -un)}
export PGUSER
pass=0 fail=0

ok() { pass=$((pass + 1)); echo "ok - $1"; }
bad() { fail=$((fail + 1)); echo "FAIL - $1"; }
show() { sed 's/^/    /' <<<"$1"; }
expect_ok() {
  local desc=$1 out; shift
  if out=$("$@" 2>&1); then ok "$desc"; else bad "$desc"; show "$out"; fi
}
expect_fail() {
  local desc=$1 pat=$2 out; shift 2
  if out=$("$@" 2>&1); then bad "$desc (succeeded)"; show "$out"
  elif grep -qi -- "$pat" <<<"$out"; then ok "$desc"
  else bad "$desc (wrong error)"; show "$out"; fi
}
expect_eq() {
  if [ "$2" = "$3" ]; then ok "$1"; else bad "$1"; show "expected: $3"; show "got:      $2"; fi
}
sql() { (set -o pipefail; "$B/psql" -X -At -q -v ON_ERROR_STOP=1 -c "$1" 2>&1 | sed '/^NOTICE:/d'); }
PI() { "$B/pg_install" "$@"; }

SHARE=$("$B/pg_config" --sharedir)
LIB=$("$B/pg_config" --pkglibdir)
MAJOR=$("$B/pg_config" --version | sed 's/^[^0-9]*\([0-9]*\).*/\1/')
DLSUFFIX=.so
case "$(uname -s)" in
  Darwin) DLSUFFIX=.dylib ;;
  MINGW* | MSYS* | CYGWIN*) DLSUFFIX=.dll ;;
esac

rm -rf "$W"
mkdir -p "$W/pkgs"
"$B/initdb" -D "$W/data" -A trust -U "$PGUSER" >"$W/initdb.log" 2>&1 || { cat "$W/initdb.log"; exit 1; }
SERVER_OPTS="-p $PORT -c listen_addresses=127.0.0.1 -c unix_socket_directories="
"$B/pg_ctl" -D "$W/data" -l "$W/server.log" -w -o "$SERVER_OPTS" start >/dev/null ||
  { cat "$W/server.log"; exit 1; }
restart() { "$B/pg_ctl" -D "$W/data" -l "$W/server.log" -w -m fast -o "$SERVER_OPTS" restart >/dev/null; }
cleanup() {
  for p in pi_sql pi_req pi_hello http pi_hello19; do
    PI --delete -y "$p" >/dev/null 2>&1
  done
  PI --restore pg_http >/dev/null 2>&1
  PI --restore pg_trgm >/dev/null 2>&1
  "$B/pg_ctl" -D "$W/data" -m fast stop >/dev/null 2>&1
}
trap cleanup EXIT

# --- packaging and installing a SQL-only extension
expect_ok "pack a SQL-only extension" PI --pack "$HERE/pi_sql" -o "$W/pkgs/pi_sql.zip"
out=$(PI --info "$W/pkgs/pi_sql.zip" 2>&1)
grep -q "platforms:    any" <<<"$out" && grep -q "extensions:   pi_sql" <<<"$out" &&
  ok "--info shows the package" || { bad "--info shows the package"; show "$out"; }
expect_ok "dry run installs nothing" PI -n "$W/pkgs/pi_sql.zip"
[ ! -e "$SHARE/extension/pi_sql.control" ] && ok "dry run left no files" || bad "dry run left no files"
expect_ok "install the SQL-only package" PI "$W/pkgs/pi_sql.zip"
expect_eq "the SQL-only extension works" "$(sql 'CREATE EXTENSION pi_sql; SELECT pi_sql_answer()')" 42
expect_fail "reinstalling the same version needs --force" "already installed" PI "$W/pkgs/pi_sql.zip"
expect_ok "reinstall with --force" PI -f "$W/pkgs/pi_sql.zip"

# --- dependencies and in-use checks
expect_ok "pack and install an extension that requires pi_sql" \
  "$BASH" -c "\"$B/pg_install\" --pack \"$HERE/pi_req\" -o \"$W/pkgs/pi_req.zip\" && \"$B/pg_install\" \"$W/pkgs/pi_req.zip\""
expect_fail "an extension in use cannot be removed" "is in use" PI --remove pi_sql
sql "DROP EXTENSION pi_sql" >/dev/null
expect_fail "an extension another one requires cannot be removed" "requires" PI --remove pi_sql
expect_ok "remove both together" PI --remove -y pi_req pi_sql
[ ! -e "$SHARE/extension/pi_sql.control" ] && [ -e "$SHARE/pg_install/removed/pi_sql/receipt" ] &&
  ok "removed files are set aside" || bad "removed files are set aside"
expect_fail "a removed extension cannot be created" "not available\|could not open" sql "CREATE EXTENSION pi_sql"
out=$(PI --list 2>&1)
grep -q "^pi_sql .*removed" <<<"$out" && ok "--list shows removed extensions" || { bad "--list shows removed extensions"; show "$out"; }
expect_ok "restore" PI --restore pi_sql pi_req
expect_eq "a restored extension works" "$(sql 'CREATE EXTENSION pi_req CASCADE; SELECT pi_req_answer()')" 43
out=$(PI --list --unused 2>&1)
! grep -q "^pi_sql " <<<"$out" && grep -q "^pg_trgm " <<<"$out" &&
  ok "--list --unused lists only unused extensions" || { bad "--list --unused lists only unused extensions"; show "$out"; }
sql "DROP EXTENSION pi_req, pi_sql" >/dev/null
expect_fail "--delete asks for confirmation" "use --yes" PI --delete pi_req </dev/null
expect_ok "delete permanently" PI --delete -y pi_req pi_sql
[ ! -e "$SHARE/extension/pi_sql.control" ] && [ ! -e "$SHARE/pg_install/packages/pi_sql.receipt" ] &&
  ok "deleted files are gone" || bad "deleted files are gone"
out=$(PI --remove --all-unused -n 2>&1)
grep -q "pg_trgm" <<<"$out" && ! grep -q "plpgsql" <<<"$out" &&
  ok "--all-unused picks unused extensions only" || { bad "--all-unused picks unused extensions only"; show "$out"; }

sql "ALTER SYSTEM SET shared_preload_libraries = 'pg_stat_statements'" >/dev/null && restart
expect_fail "an extension whose library is preloaded cannot be removed" "preloaded" PI --remove pg_stat_statements
sql "ALTER SYSTEM RESET shared_preload_libraries" >/dev/null && restart
sql "ALTER ROLE CURRENT_USER SET session_preload_libraries = 'pg_stat_statements'" >/dev/null
expect_fail "a library preloaded for a role keeps its extension" "preloaded" PI --remove pg_stat_statements
sql "ALTER ROLE CURRENT_USER RESET session_preload_libraries" >/dev/null
sql "CREATE DATABASE closed" >/dev/null && sql "ALTER DATABASE closed WITH ALLOW_CONNECTIONS false" >/dev/null
expect_fail "databases that cannot be checked block removal" "do not allow connections" PI --remove pg_trgm
expect_ok "--force skips them" PI --remove --force pg_trgm
expect_ok "and restore" PI --restore pg_trgm
sql "DROP DATABASE closed" >/dev/null

# --- built-ins that share a library are one unit
printf "default_version = '1.0'\nmodule_pathname = '\$libdir/pi_grp_lib'\n" > "$SHARE/extension/pi_grp_a.control"
printf "default_version = '1.0'\nmodule_pathname = '\$libdir/pi_grp_lib'\n" > "$SHARE/extension/pi_grp_b.control"
echo "SELECT 1;" > "$SHARE/extension/pi_grp_a--1.0.sql"
echo "SELECT 1;" > "$SHARE/extension/pi_grp_b--1.0.sql"
echo "not really a library" > "$LIB/pi_grp_lib$DLSUFFIX"
out=$(PI --list 2>&1)
grep -q "extensions: pi_grp_a, pi_grp_b" <<<"$out" && ok "--list groups built-ins sharing a library" ||
  { bad "--list groups built-ins sharing a library"; show "$(grep pi_grp <<<"$out")"; }
expect_ok "removing one removes the group" PI --remove pi_grp_b
[ ! -e "$SHARE/extension/pi_grp_a.control" ] && [ ! -e "$LIB/pi_grp_lib$DLSUFFIX" ] &&
  ok "with its library" || bad "with its library"
expect_ok "restoring brings the whole group back" PI --restore pi_grp_a
[ -e "$SHARE/extension/pi_grp_b.control" ] && [ -e "$LIB/pi_grp_lib$DLSUFFIX" ] &&
  ok "library included" || bad "library included"
rm -f "$SHARE/extension/pi_grp_"* "$LIB/pi_grp_lib$DLSUFFIX"

# --- a removed built-in that an upgrade brought back can be removed again
expect_ok "remove pg_trgm" PI --remove pg_trgm
cp "$SHARE/pg_install/removed/pg_trgm/files/share/extension/"* "$SHARE/extension/"
cp "$SHARE/pg_install/removed/pg_trgm/files/lib/"* "$LIB/"
expect_ok "removing it again replaces the older removed copy" PI --remove pg_trgm
expect_ok "restore it" PI --restore pg_trgm

# --- upgrades
mkdir -p "$W/multi1/extension" "$W/multi2/extension"
cp "$HERE/pi_sql/extension/"* "$HERE/pi_req/extension/"* "$W/multi1/extension/"
cp "$HERE/pi_sql/extension/"* "$W/multi2/extension/"
expect_ok "pack a two-extension package" PI --pack "$W/multi1" --name pi_multi --package-version 1.0 -o "$W/pkgs/multi1.zip"
expect_ok "and a version without pi_req" PI --pack "$W/multi2" --name pi_multi --package-version 2.0 -o "$W/pkgs/multi2.zip"
expect_ok "install version 1" PI "$W/pkgs/multi1.zip"
sql "CREATE EXTENSION pi_req CASCADE" >/dev/null
expect_fail "an upgrade cannot drop an extension in use" "no longer contains extension \"pi_req\"" PI "$W/pkgs/multi2.zip"
sql "DROP EXTENSION pi_req, pi_sql" >/dev/null
expect_ok "once unused it can" PI "$W/pkgs/multi2.zip"
[ ! -e "$SHARE/extension/pi_req.control" ] && [ -e "$SHARE/extension/pi_sql.control" ] &&
  ok "the upgrade dropped the old extension's files" || bad "the upgrade dropped the old extension's files"
expect_ok "delete the package" PI --delete -y pi_multi

# --- conflict list (pg_http is not built on every platform)
HAVE_PG_HTTP=0
[ -e "$SHARE/extension/pg_http.control" ] && HAVE_PG_HTTP=1
if [ $HAVE_PG_HTTP = 1 ]; then
expect_ok "pack a stand-in for an external http extension" PI --pack "$HERE/fake_http" -o "$W/pkgs/http.zip"
expect_fail "a package conflicting with a built-in is refused" "conflicts with the built-in extension \"pg_http\"" PI "$W/pkgs/http.zip"
cp "$HERE/fake_http/extension/"* "$SHARE/extension/"
expect_fail "the server refuses CREATE EXTENSION of a conflicting extension" \
  "conflicts with the built-in extension \"pg_http\"" sql "CREATE EXTENSION http"
rm -f "$SHARE/extension/http.control" "$SHARE/extension/http--1.6.sql"
fi
expect_ok "pack a stand-in for an external vector extension" PI --pack "$HERE/fake_vector" -o "$W/pkgs/vector.zip"
expect_fail "a package conflicting with the core server is refused" "conflicts with the AlohaDB core server" PI "$W/pkgs/vector.zip"
cp "$HERE/fake_vector/extension/"* "$SHARE/extension/"
expect_fail "the server refuses CREATE EXTENSION vector" "conflicts with the AlohaDB core server" sql "CREATE EXTENSION vector"
rm -f "$SHARE/extension/vector.control" "$SHARE/extension/vector--0.8.1.sql"
if [ $HAVE_PG_HTTP = 1 ]; then
expect_ok "remove the built-in pg_http" PI --remove pg_http
expect_ok "then the conflicting package installs" PI "$W/pkgs/http.zip"
expect_eq "and works" "$(sql 'CREATE EXTENSION http; SELECT http_version()')" "fake http"
expect_fail "the built-in cannot come back while the other is installed" "conflicts with the installed extension" PI --restore pg_http
sql "DROP EXTENSION http" >/dev/null
expect_ok "delete the package" PI --delete -y http
expect_ok "restore the built-in" PI --restore pg_http
expect_eq "the built-in works again" "$(sql 'CREATE EXTENSION pg_http; SELECT count(*) > 0 FROM pg_proc WHERE proname = '"'"'http_get'"'"'; DROP EXTENSION pg_http')" t
else
  echo "# pg_http is not built here: skipping the tests that need a removable conflicting built-in"
fi

# --- bad packages
PY3=$(command -v python3 || command -v python || true)
if [ -n "$PY3" ]; then
PLATFORM=$(PI --help | sed -n 's/.*platform of a flat lib\/ (default \(.*\))/\1/p')
ABI="alohadb-$MAJOR"
"$PY3" - "$W/pkgs" "$PLATFORM" "$DLSUFFIX" "$ABI" <<'PY' && ok "made malicious packages" || bad "made malicious packages"
import sys, zipfile, hashlib, json
d = sys.argv[1]
def pkg(name, files, manifest_files=None):
    with zipfile.ZipFile(f"{d}/{name}.zip", "w") as z:
        mf = {p: hashlib.sha256(b).hexdigest() for p, b in (manifest_files or files).items()}
        z.writestr("manifest.json", json.dumps({"format": 1, "name": name, "version": "1.0",
                                                "abi": sys.argv[4], "files": mf}))
        for p, b in files.items():
            z.writestr(p, b)
ctl = b"default_version = '1.0'\n"
pkg("evil", {"extension/evil.control": ctl, "extension/../../evil.sql": b"x"})
pkg("squat", {"extension/squat.control": ctl, "extension/plpgsql--1.0--1.1.sql": b"x"})
elf = b"\x7fELF\x02\x01\x01" + b"\0" * 9 + b"\x03\0" + bytes([62 if sys.argv[2].endswith("aarch64") or sys.argv[2].endswith("arm64") else 183, 0]) + b"\0" * 64
pkg("wrongcpu", {"extension/wrongcpu.control": ctl, "lib/" + sys.argv[2] + "/wrongcpu" + sys.argv[3]: elf})
pkg("tampered", {"extension/tampered.control": ctl}, {"extension/tampered.control": b"other"})
pkg("unlisted", {"extension/unlisted.control": ctl, "extension/extra.sql": b"x"},
    {"extension/unlisted.control": ctl})
PY
expect_fail "paths leaving the installation are refused" "invalid path" PI "$W/pkgs/evil.zip"
expect_fail "checksum mismatches are refused" "checksum mismatch" PI "$W/pkgs/tampered.zip"
expect_fail "files missing from the manifest are refused" "does not list" PI "$W/pkgs/unlisted.zip"
expect_fail "files of other extensions are refused" "not a control or script file of its own" PI "$W/pkgs/squat.zip"
case "$DLSUFFIX" in .so) expect_fail "libraries for another CPU are refused" "is built for" PI "$W/pkgs/wrongcpu.zip" ;; esac
fi
expect_fail "a non-zip file is refused" "not a zip archive" PI "$HERE/pi_sql/extension/pi_sql.control"

# --- C extension built against this installation, and PostgreSQL 19 libraries
if [ "${SKIP_BUILD:-}" != 1 ]; then
  rm -rf "$W/src" && cp -r "$HERE/pi_hello" "$W/src"
  expect_ok "--build a C extension" PI --build "$W/src" -o "$W/pkgs/pi_hello.zip"
  expect_ok "install it" PI "$W/pkgs/pi_hello.zip"
  expect_eq "the C extension works" \
    "$(sql "CREATE EXTENSION pi_hello; SELECT pi_hello('world'), (pi_pair(7)).b, pi_first(pi_pair(5)), pi_first(ROW(9, 'x'))")" \
    "hello, world (built for $MAJOR)|pair|5|9"
  expect_fail "a library in use keeps its extension" "is in use" PI --remove pi_hello
  # a conflicting library in shared_preload_libraries must not stop the server
  if [ $HAVE_PG_HTTP = 1 ]; then
  cp "$LIB/pi_hello$DLSUFFIX" "$LIB/http$DLSUFFIX"
  sql "ALTER SYSTEM SET shared_preload_libraries = 'http'" >/dev/null
  if restart; then ok "a conflicting preload library does not stop the server"; else bad "a conflicting preload library does not stop the server"; fi
  grep -q 'library ".*http.*" conflicts with the built-in extension "pg_http"' "$W/server.log" &&
    ok "it is reported in the log" || bad "it is reported in the log"
  sql "ALTER SYSTEM RESET shared_preload_libraries" >/dev/null && restart
  rm -f "$LIB/http$DLSUFFIX"
  fi
  sql "DROP EXTENSION pi_hello" >/dev/null
  expect_ok "remove the C extension" PI --remove pi_hello
  [ ! -e "$LIB/pi_hello$DLSUFFIX" ] && ok "its library was set aside" || bad "its library was set aside"
  expect_ok "delete the removed copy" PI --delete -y pi_hello

  if [ -n "$PG19" ]; then
    rm -rf "$W/src18" && cp -r "$HERE/pi_hello" "$W/src18"
    expect_ok "--build against PostgreSQL 19" PI --build "$W/src18" --pg-config "$PG19" --name pi_hello19 -o "$W/pkgs/pi_hello19.zip"
    expect_eq "the package is a PostgreSQL 19 one" "$(PI --info "$W/pkgs/pi_hello19.zip" | sed -n 's/^abi: *//p')" postgresql-19
    expect_fail "PostgreSQL 19 packages need extension_abi_compat" "extension_abi_compat = 'pg19'" PI "$W/pkgs/pi_hello19.zip"
    sql "ALTER SYSTEM SET extension_abi_compat = 'pg19'" >/dev/null && sql "SELECT pg_reload_conf()" >/dev/null
    sleep 1
    expect_ok "with extension_abi_compat = pg19 it installs" PI "$W/pkgs/pi_hello19.zip"
    expect_eq "the PostgreSQL 19 library works" \
      "$(sql "CREATE EXTENSION pi_hello; SELECT pi_hello('pg19'), (pi_pair(7)).b, pi_first(pi_pair(5)), pi_first(ROW(9, 'x'))")" \
      "hello, pg19 (built for 19)|pair|5|9"
    sql "ALTER SYSTEM RESET extension_abi_compat" >/dev/null && sql "SELECT pg_reload_conf()" >/dev/null
    sleep 1
    expect_fail "without the setting the server refuses the library" "extension_abi_compat = 'pg19'" \
      "$B/psql" -X -At -v ON_ERROR_STOP=1 -c "LOAD 'pi_hello'"
    sql "DROP EXTENSION pi_hello" >/dev/null
    expect_ok "delete the PostgreSQL 19 package" PI --delete -y pi_hello19
  fi
fi

echo "pg_install tests: $pass passed, $fail failed"
[ "$fail" = 0 ]
