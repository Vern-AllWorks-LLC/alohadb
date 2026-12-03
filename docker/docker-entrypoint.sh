#!/bin/bash
# AlohaDB container entrypoint.
#
# On the first start it initializes $PGDATA (initdb), sets the superuser
# password, creates the application database and runs the scripts in
# /docker-entrypoint-initdb.d.  On every start it writes the settings that
# come from the environment to $PGDATA/alohadb.container.conf and, when the
# HTTP API settings changed, installs the API extensions (pg_restapi,
# pg_auth, pg_storage) and signs the anon and service_role keys.  Then it
# runs the server in the foreground.  See docker/README.md for the variables.
set -Eeuo pipefail

log() { echo "alohadb-entrypoint: $*" >&2; }
die() { log "error: $*"; exit 1; }

# A setting from VAR or from the file named by VAR_FILE (container secrets).
file_env() {
	local var=$1 def=${2:-} file_var="${1}_FILE"
	if [ -n "${!var:-}" ] && [ -n "${!file_var:-}" ]; then
		die "both $var and $file_var are set"
	fi
	local val=$def
	if [ -n "${!var:-}" ]; then
		val=${!var}
	elif [ -n "${!file_var:-}" ]; then
		val=$(< "${!file_var}")
	fi
	export "$var"="$val"
	unset "$file_var"
}

is_on() {
	case "${1,,}" in
		1|on|true|yes|y) return 0 ;;
		0|off|false|no|n|'') return 1 ;;
		*) die "expected on or off, got '$1'" ;;
	esac
}

# a value as a single-quoted SQL / postgresql.conf literal
quote() { printf "'%s'" "${1//\'/\'\'}"; }

if [ "${1:0:1}" = '-' ]; then
	set -- postgres "$@"
fi
if [ "$1" != postgres ]; then
	exec "$@"
fi
if [ "$(id -u)" = 0 ]; then
	die "the server does not run as root: start the container as the image's user (alohadb, uid 999)"
fi

: "${PGDATA:=/var/lib/alohadb/data/pgdata}"
DATA_ROOT=$(dirname "$PGDATA")
SOCK=/tmp/alohadb-setup

# PostgreSQL-style names are accepted as fallbacks for existing tooling.
file_env POSTGRES_PASSWORD
file_env ALOHADB_PASSWORD "$POSTGRES_PASSWORD"
: "${ALOHADB_USER:=${POSTGRES_USER:-postgres}}"
: "${ALOHADB_DB:=${POSTGRES_DB:-$ALOHADB_USER}}"
: "${ALOHADB_HOST_AUTH_METHOD:=scram-sha-256}"
: "${ALOHADB_INITDB_ARGS:=}"
: "${ALOHADB_SHARED_PRELOAD_LIBRARIES:=}"

: "${ALOHADB_RESTAPI:=off}"
: "${ALOHADB_AUTH:=off}"
: "${ALOHADB_STORAGE:=off}"
: "${ALOHADB_REALTIME:=off}"
: "${ALOHADB_API_PORT:=8432}"
: "${ALOHADB_FUNCTIONS_SCHEMA:=functions}"
: "${ALOHADB_PUBLIC_API_GRANTS:=off}"
: "${ALOHADB_STORAGE_BACKEND:=file}"
: "${ALOHADB_AUTH_AUTOCONFIRM:=off}"
: "${ALOHADB_SITE_URL:=http://localhost:3000}"
: "${ALOHADB_API_EXTERNAL_URL:=http://localhost:${ALOHADB_API_PORT}}"
file_env ALOHADB_JWT_SECRET

api=off
for v in ALOHADB_AUTH ALOHADB_STORAGE ALOHADB_REALTIME; do
	if is_on "${!v}"; then api=on; fi
done
if is_on "$ALOHADB_RESTAPI"; then api=on; fi

# ---------------------------------------------------------------- data directory

if ! mkdir -p "$PGDATA" 2>/dev/null || [ ! -w "$PGDATA" ]; then
	die "$PGDATA is not writable by uid $(id -u): mount a volume owned by that user (or a named volume) at $DATA_ROOT"
fi
chmod 0700 "$PGDATA"

psql_setup() {
	psql -X -q -v ON_ERROR_STOP=1 -h "$SOCK" -U "$ALOHADB_USER" "$@"
}

temp_start() {
	mkdir -p "$SOCK"
	pg_ctl -D "$PGDATA" -w -t 120 -l "$DATA_ROOT/setup.log" \
		-o "-c listen_addresses='' -c unix_socket_directories='$SOCK'" start >/dev/null \
		|| { cat "$DATA_ROOT/setup.log" >&2; die "the server did not start"; }
}

temp_stop() {
	pg_ctl -D "$PGDATA" -m fast -w stop >/dev/null
	cat "$DATA_ROOT/setup.log" >&2 2>/dev/null || true
	rm -f "$DATA_ROOT/setup.log"
}

first_start=no
if [ ! -s "$PGDATA/PG_VERSION" ]; then
	first_start=yes
	if [ -z "$ALOHADB_PASSWORD" ] && [ "$ALOHADB_HOST_AUTH_METHOD" != trust ]; then
		die "set ALOHADB_PASSWORD (or ALOHADB_PASSWORD_FILE) for the superuser '$ALOHADB_USER'; ALOHADB_HOST_AUTH_METHOD=trust allows connections without one (development only)"
	fi
	if [ "$ALOHADB_HOST_AUTH_METHOD" = trust ]; then
		log "warning: ALOHADB_HOST_AUTH_METHOD=trust: anyone who can reach port 5432 can connect as any user"
	fi
	log "initializing $PGDATA"
	pwfile=$(mktemp)
	printf '%s\n' "${ALOHADB_PASSWORD:-unused}" > "$pwfile"
	# shellcheck disable=SC2086
	initdb -D "$PGDATA" --username="$ALOHADB_USER" --pwfile="$pwfile" \
		--encoding=UTF8 --auth-local=trust --auth-host="$ALOHADB_HOST_AUTH_METHOD" \
		$ALOHADB_INITDB_ARGS >/dev/null
	rm -f "$pwfile"
	{
		echo
		echo "# container: connections from other hosts"
		echo "host all all all $ALOHADB_HOST_AUTH_METHOD"
	} >> "$PGDATA/pg_hba.conf"
	{
		echo
		echo "# Written at each container start from the environment (docker-entrypoint.sh)."
		echo "include_if_exists = 'alohadb.container.conf'"
	} >> "$PGDATA/postgresql.conf"
fi

# ---------------------------------------------------------------- settings

if [ "$api" = on ]; then
	if [ -z "$ALOHADB_JWT_SECRET" ]; then
		if [ ! -s "$DATA_ROOT/jwt-secret" ]; then
			(umask 077; openssl rand -hex 32 > "$DATA_ROOT/jwt-secret")
			log "ALOHADB_JWT_SECRET is not set: generated one in $DATA_ROOT/jwt-secret"
		fi
		ALOHADB_JWT_SECRET=$(< "$DATA_ROOT/jwt-secret")
	fi
	if [ "${#ALOHADB_JWT_SECRET}" -lt 32 ]; then
		die "ALOHADB_JWT_SECRET must have at least 32 characters"
	fi
fi

preload=()
if [ "$api" = on ]; then
	preload+=(pg_restapi)
	if is_on "$ALOHADB_AUTH"; then preload+=(pg_auth); fi
fi
IFS=', ' read -r -a extra <<< "$ALOHADB_SHARED_PRELOAD_LIBRARIES"
for l in "${extra[@]}"; do
	[ -n "$l" ] && [[ " ${preload[*]} " != *" $l "* ]] && preload+=("$l")
done

conf="$PGDATA/alohadb.container.conf"
{
	echo "# Generated by docker-entrypoint.sh at each start; edit the container's environment instead."
	echo "# Settings made with ALTER SYSTEM (postgresql.auto.conf) take precedence."
	echo "listen_addresses = '*'"
	if [ "${#preload[@]}" -gt 0 ]; then
		echo "shared_preload_libraries = $(quote "$(IFS=,; echo "${preload[*]}" | sed 's/,/, /g')")"
	fi
	if [ "$api" = on ]; then
		echo "pg_restapi.port = $ALOHADB_API_PORT"
		echo "pg_restapi.listen_address = '*'"
		echo "pg_restapi.database = $(quote "$ALOHADB_DB")"
		echo "pg_restapi.jwt_secret = $(quote "$ALOHADB_JWT_SECRET")"
		echo "pg_restapi.default_role = 'anon'"
		if [ -n "$ALOHADB_FUNCTIONS_SCHEMA" ]; then
			echo "pg_restapi.functions_schema = $(quote "$ALOHADB_FUNCTIONS_SCHEMA")"
		fi
		if is_on "$ALOHADB_REALTIME"; then
			echo "wal_level = logical"
		else
			echo "pg_restapi.realtime = off"
		fi
		if is_on "$ALOHADB_STORAGE"; then
			case "$ALOHADB_STORAGE_BACKEND" in
				file)
					mkdir -p "$DATA_ROOT/storage"
					echo "pg_restapi.storage_path = $(quote "$DATA_ROOT/storage")" ;;
				database|s3)
					echo "pg_restapi.storage_backend = '$ALOHADB_STORAGE_BACKEND'" ;;
				*) die "ALOHADB_STORAGE_BACKEND must be file, database or s3" ;;
			esac
		fi
		if is_on "$ALOHADB_AUTH"; then
			echo "pg_auth.database = $(quote "$ALOHADB_DB")"
		fi
	fi
} > "$conf"
chmod 0600 "$conf"

# ---------------------------------------------------------------- setup in the database

setup_sql() {
	local ident
	ident=$(printf '"%s"' "${ALOHADB_FUNCTIONS_SCHEMA//\"/\"\"}")
	cat <<-EOSQL
	DO \$\$BEGIN CREATE ROLE anon NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
	DO \$\$BEGIN CREATE ROLE authenticated NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
	DO \$\$BEGIN CREATE ROLE service_role NOLOGIN BYPASSRLS; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
	CREATE EXTENSION IF NOT EXISTS pgcrypto;
	CREATE EXTENSION IF NOT EXISTS pg_restapi;
	EOSQL
	if is_on "$ALOHADB_AUTH"; then
		cat <<-EOSQL
		CREATE EXTENSION IF NOT EXISTS pg_auth CASCADE;
		SELECT auth.configure('site_url', $(quote "$ALOHADB_SITE_URL"));
		SELECT auth.configure('api_external_url', $(quote "$ALOHADB_API_EXTERNAL_URL"));
		SELECT auth.configure('mailer_autoconfirm', $(quote "$(is_on "$ALOHADB_AUTH_AUTOCONFIRM" && echo true || echo false)"));
		EOSQL
	fi
	if is_on "$ALOHADB_STORAGE"; then
		echo "CREATE EXTENSION IF NOT EXISTS pg_storage;"
	fi
	if [ -n "$ALOHADB_FUNCTIONS_SCHEMA" ]; then
		cat <<-EOSQL
		CREATE SCHEMA IF NOT EXISTS $ident;
		GRANT USAGE ON SCHEMA $ident TO anon, authenticated, service_role;
		EOSQL
	fi
	if is_on "$ALOHADB_PUBLIC_API_GRANTS"; then
		cat <<-EOSQL
		GRANT USAGE ON SCHEMA public TO anon, authenticated, service_role;
		GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO anon, authenticated, service_role;
		GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO anon, authenticated, service_role;
		ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO anon, authenticated, service_role;
		ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO anon, authenticated, service_role;
		EOSQL
	fi
}

sign_keys() {
	local fn="pg_restapi_jwt_sign(jsonb_build_object('role', r, 'iss', 'alohadb', 'iat', extract(epoch FROM now())::bigint,
	          'exp', extract(epoch FROM now() + interval '10 years')::bigint))"
	if is_on "$ALOHADB_AUTH"; then fn="auth.sign_api_key(r)"; fi
	psql_setup -d "$ALOHADB_DB" -At -c \
		"SELECT upper(r) || '_KEY=' || $fn FROM unnest(ARRAY['anon', 'service_role']) r"
}

stamp_file="$PGDATA/alohadb.container.setup"
stamp=""
if [ "$api" = on ]; then
	stamp=$( { setup_sql; echo "$ALOHADB_DB"; printf '%s' "$ALOHADB_JWT_SECRET" | sha256sum; } | sha256sum | cut -d' ' -f1)
fi
old_stamp=$(cat "$stamp_file" 2>/dev/null || true)

if [ "$first_start" = yes ] || [ "$stamp" != "$old_stamp" ]; then
	temp_start
	trap 'temp_stop' EXIT
	if [ "$first_start" = yes ] && [ "$ALOHADB_DB" != postgres ]; then
		psql_setup -d postgres -c "CREATE DATABASE $(printf '"%s"' "${ALOHADB_DB//\"/\"\"}")"
	fi
	if [ "$api" = on ]; then
		log "installing the HTTP API extensions in database $ALOHADB_DB"
		setup_sql | psql_setup -d "$ALOHADB_DB" -f -
		keys=$(sign_keys)
		(umask 077; {
			echo "# API keys for the HTTP API on port $ALOHADB_API_PORT (signed with ALOHADB_JWT_SECRET)."
			echo "# ANON_KEY is the public client key; SERVICE_ROLE_KEY bypasses row-level security."
			echo "$keys" | sed 's/^/ALOHADB_/'
		} > "$DATA_ROOT/api-keys.env")
		log "API keys written to $DATA_ROOT/api-keys.env:"
		sed -n 's/^ALOHADB_/  /p' "$DATA_ROOT/api-keys.env" >&2
	fi
	if [ "$first_start" = yes ]; then
		for f in /docker-entrypoint-initdb.d/*; do
			[ -e "$f" ] || continue
			case "$f" in
				*.sh)     log "running $f"; ALOHADB_SOCKET="$SOCK" bash "$f" ;;
				*.sql)    log "running $f"; psql_setup -d "$ALOHADB_DB" -f "$f" ;;
				*.sql.gz) log "running $f"; gunzip -c "$f" | psql_setup -d "$ALOHADB_DB" -f - ;;
				*)        log "ignoring $f" ;;
			esac
		done
	fi
	echo "$stamp" > "$stamp_file"
	trap - EXIT
	temp_stop
	log "setup complete"
fi

exec "$@"
