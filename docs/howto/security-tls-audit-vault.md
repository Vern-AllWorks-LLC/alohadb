# TLS with post-quantum key exchange, audit logging and secrets

Encrypt client connections with hybrid post-quantum TLS, encrypt stored data with ML-KEM, keep credentials in an encrypted vault, write an encrypted audit trail and protect data pages with xxHash3 checksums.

## What you need

- AlohaDB 22.1 unpacked in `/opt/alohadb`, data directory `/opt/alohadb/data`, a database `app`. The release packages bundle OpenSSL 3.5 or later, which the post-quantum parts need.
- Permission to edit `postgresql.conf` and restart the server (`pg_audit` is loaded at server start).
- A TLS certificate and key in PEM format, or `openssl` to make a self-signed pair for testing.
- For decrypting audit logs outside the database (optional): Python 3 with `pip install cryptography`.

Run commands from `/opt/alohadb` as the operating-system user that owns the data directory.

## Step 1 — Turn on TLS

For a test, make a self-signed certificate in the data directory (in production, use one issued by your CA):

```sh
cd /opt/alohadb/data
openssl req -new -x509 -days 365 -nodes -text -out server.crt -keyout server.key \
    -subj "/CN=localhost" -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"
chmod 600 server.key
```

Add to `/opt/alohadb/data/postgresql.conf`:

```ini
ssl = on
# ssl_cert_file = 'server.crt'                    # defaults, relative to the data directory
# ssl_key_file = 'server.key'
# ssl_groups = 'X25519MLKEM768:X25519:prime256v1'  # default: hybrid post-quantum first
```

Require TLS for network clients: in `/opt/alohadb/data/pg_hba.conf` change the `host all all ...` lines to `hostssl`:

```ini
hostssl all             all             127.0.0.1/32            scram-sha-256
hostssl all             all             ::1/128                 scram-sha-256
```

Apply with a reload: `bin/psql -p 5432 -d app -c "SELECT pg_reload_conf()"`. Clients connect with certificate checking:

```sh
bin/psql "host=localhost port=5432 dbname=app sslmode=verify-full sslrootcert=/opt/alohadb/data/server.crt"
```

## Step 2 — Check the negotiated key exchange

The default `ssl_groups` offers `X25519MLKEM768` (X25519 combined with ML-KEM-768) first, so clients whose TLS library supports it (OpenSSL 3.5 or later) get a key exchange that recorded traffic cannot be broken with a future quantum computer. Ask the server which group a client gets:

```sh
echo | openssl s_client -starttls postgres -connect localhost:5432 -brief 2>&1 | grep -E 'Protocol|group'
```

```sh
Protocol version: TLSv1.3
Negotiated TLS1.3 group: X25519MLKEM768
```

Inside a session, `pg_stat_ssl` shows the protocol and cipher (not the group):

```sql
SELECT ssl, version, cipher, bits FROM pg_stat_ssl WHERE pid = pg_backend_pid();
```

```sh
 ssl | version |         cipher         | bits
-----+---------+------------------------+------
 t   | TLSv1.3 | TLS_AES_256_GCM_SHA384 |  256
```

To refuse clients without post-quantum support, set `ssl_groups = 'X25519MLKEM768'` and reload. Such clients then fail the handshake, and the server logs `could not accept SSL connection: no suitable key share`.

## Step 3 — Encrypt columns with ML-KEM (`pg_postquantum`)

`pg_postquantum` is a trusted extension: a database owner can install it.

```sql
CREATE EXTENSION pg_postquantum;
SELECT pq_available();                                   -- t

CREATE TABLE pq_keys AS SELECT * FROM pq_kem_keypair();  -- X25519-ML-KEM-768
CREATE TABLE cards (id int, secret bytea);
INSERT INTO cards SELECT 1, pq_encrypt('4111 1111 1111 1111', public_key) FROM pq_keys;
SELECT pq_decrypt_text(secret, private_key) FROM cards, pq_keys;
```

```sh
   pq_decrypt_text
---------------------
 4111 1111 1111 1111
```

Signatures with ML-DSA:

```sql
CREATE TABLE sig_keys AS SELECT * FROM pq_sign_keypair('ML-DSA-65');
CREATE TABLE signed AS
  SELECT 'invoice 42: 100 EUR'::text AS doc,
         pq_sign(convert_to('invoice 42: 100 EUR', 'UTF8'), private_key) AS sig
  FROM sig_keys;
SELECT pq_verify(convert_to(doc, 'UTF8'), sig, public_key) FROM signed, sig_keys;            -- t
SELECT pq_verify(convert_to('invoice 42: 900 EUR', 'UTF8'), sig, public_key) FROM signed, sig_keys;  -- f
```

Keeping a private key in a plain table is only for the demonstration. Decrypt in the application, or keep the key in `pg_vault` (Step 4).

## Step 4 — Keep secrets in `pg_vault`

`pg_vault` stores secrets encrypted with AES-256 (OpenPGP symmetric encryption from `pgcrypto`) under a server-wide passphrase, `pg_vault.passphrase`.

1. Create a passphrase file and a configuration file that sets it, both readable only by the server user, and include the latter from `postgresql.conf`. Avoid `ALTER SYSTEM` for it: the server log and the audit log (Step 5) hide the value, but it stays in your `psql` history.

   ```sh
   cd /opt/alohadb
   (umask 077; openssl rand -base64 32 | tr -d '\n' > vault.pass
    echo "pg_vault.passphrase = '$(cat vault.pass)'" > data/vault.conf)
   echo "include 'vault.conf'" >> data/postgresql.conf
   ```

   Also add `pg_vault` to `shared_preload_libraries` in `postgresql.conf` (Step 5 adds `pg_audit` to the same line):

   ```ini
   shared_preload_libraries = 'pg_vault'      # add to any existing entries
   ```

   Then restart:

   ```sh
   bin/pg_ctl -D /opt/alohadb/data -l /opt/alohadb/data/server.log restart
   ```

   Only superusers and members of `pg_read_all_settings` may read the passphrase; other roles get `permission denied to examine "pg_vault.passphrase"`, also in sessions that have not loaded the `pg_vault` library yet.

   Back up `vault.pass` separately from the database: without it, the secrets cannot be decrypted. A reload applies a changed file. The server log then shows only `parameter "pg_vault.passphrase" changed`, never the value.

2. Create the extension (it installs `pgcrypto` and a role `vault_admin`) and store a secret:

   ```sql
   CREATE EXTENSION pg_vault CASCADE;
   SELECT pg_vault_store('payments_api_key', '<api key>', 'Payments API key');
   SELECT pg_vault_fetch('payments_api_key');
   SELECT * FROM pg_vault_list();          -- names and dates, never values
   ```

   Store the post-quantum private key from Step 3 the same way and use it straight from the vault:

   ```sql
   SELECT pg_vault_store('cards_private_key', encode(private_key, 'base64'), 'key for cards.secret') FROM pq_keys;
   SELECT id, pq_decrypt_text(secret, decode(pg_vault_fetch('cards_private_key'), 'base64')) FROM cards;
   ```

3. Let an application role read secrets by granting it `vault_admin`; other roles get `ERROR:  permission denied for table pg_vault_secrets`. Every store, fetch, delete and rotation is recorded in `pg_vault_audit`:

   ```sql
   GRANT vault_admin TO app_svc;
   SELECT operation, key_name, performed_by, performed_at FROM pg_vault_audit ORDER BY id;
   ```

4. Rotate the passphrase: write the new one into `vault.conf`, re-encrypt every secret, then reload. Read both passphrases from files so they stay out of your history. The server does not log statements that call `pg_vault_store()` or `pg_vault_rotate_key()`, also when they fail (`statement: <hidden: the statement contains a secret>`), so the passphrases do not reach the server log:

   ```sh
   cd /opt/alohadb
   (umask 077; openssl rand -base64 32 | tr -d '\n' > vault.pass.new
    echo "pg_vault.passphrase = '$(cat vault.pass.new)'" > data/vault.conf)
   ```

   ```sql
   \set old_pass `cat /opt/alohadb/vault.pass`
   \set new_pass `cat /opt/alohadb/vault.pass.new`
   SELECT pg_vault_rotate_key(:'old_pass', :'new_pass');   -- number of secrets re-encrypted
   ```

   Reload (`SELECT pg_reload_conf();`), check `pg_vault_fetch`, then `mv vault.pass.new vault.pass`. Between the rotation and the reload, `pg_vault_fetch` fails with `Wrong key or corrupt data`. A wrong old passphrase fails the whole rotation with the same error and changes nothing.

## Step 5 — Write an encrypted audit log (`pg_audit`)

`pg_audit` writes one line per audited statement into a daily file `audit-YYYY-MM-DD.log` (plain) or `audit-YYYY-MM-DD.enc.log` (encrypted with AES-256-GCM, one `ENC:<base64>` line per entry).

1. Create the directory and a 256-bit key (64 hex characters). Keep a copy of the key where your auditors can reach it; without it the log cannot be read.

   ```sh
   cd /opt/alohadb
   mkdir -m 700 audit
   (umask 077; openssl rand -hex 32 > audit.key
    echo "pg_audit.encryption_key = '$(cat audit.key)'" > data/audit_key.conf)
   ```

2. Edit `postgresql.conf` and restart:

   ```ini
   shared_preload_libraries = 'pg_vault, pg_audit'
   pg_audit.enabled = on
   pg_audit.log_directory = '/opt/alohadb/audit'
   pg_audit.log_format = json                 # or csv (default)
   #pg_audit.databases = '*'                  # or a list: 'app, billing'
   #pg_audit.operations = 'insert,update,delete,merge,truncate,copy_from,create_role,alter_role,drop_role,grant,alter_system'
   #pg_audit.log_query_text = on
   include 'audit_key.conf'
   ```

   A later key change takes effect with a reload; as with the vault passphrase, the server log shows only that the setting changed, not the key.

3. Create the SQL functions and check the status:

   ```sql
   CREATE EXTENSION pg_audit;
   SELECT enabled, log_format, encryption_active FROM audit_log_status();
   ```

   ```sh
    enabled | log_format | encryption_active
   ---------+------------+-------------------
    t       | json       | t
   ```

   The key must be empty or exactly 64 hex digits. An invalid value in a configuration file is ignored with `WARNING:  invalid value for parameter "pg_audit.encryption_key"` in the server log (the value itself is not logged). The key then stays empty, `encryption_active` shows `f`, and entries go unencrypted to `audit-*.log`, so check `encryption_active` after every key change. `ALTER SYSTEM SET pg_audit.encryption_key` refuses an invalid value with `The key must be 64 hexadecimal digits (256 bits), e.g. from "openssl rand -hex 32".`

What is recorded: `INSERT`, `UPDATE`, `DELETE` and `MERGE` statements (with the table and row count; also those run inside functions), `TRUNCATE`, `COPY ... FROM` (operations `truncate` and `copy_from`), and the role, `GRANT`/`REVOKE`, database and `ALTER SYSTEM` statements listed in `pg_audit.operations` (`grant_role`, `create_database`, `alter_database`, `drop_database` are not in the default list). Each entry has the time, database, user, client, operation, table, rows, query text, transaction id and process id. The query text is that of the one statement, also when the client sent several in one string. A statement is recorded when it finishes, also if its transaction later rolls back. `SELECT` and `COPY ... TO` are not recorded.

Secrets are removed before an entry is written: passwords in role statements become `'***'`, and in statements that set a secret setting (such as `pg_vault.passphrase` or `pg_audit.encryption_key`) or call `pg_vault_store()`, `pg_vault_rotate_key()` or `audit_decrypt_log()`, every quoted literal becomes `'***'`. The files therefore hold no passwords, encrypted or not.

### Read and verify the log

A superuser can decrypt in SQL. `audit_decrypt_log(line, key, redact)` checks each line's GCM tag, so a modified line or a wrong key fails with `decryption failed — invalid key or corrupted data`; `redact` (default `true`) also masks passwords when reading, for entries written by releases before 22.1. Statements that call `audit_decrypt_log()` are not written to the server log, so the key stays out of it:

```sql
\set audit_key `cat /opt/alohadb/audit.key`
SELECT audit_decrypt_log(line, :'audit_key') AS entry
FROM regexp_split_to_table(pg_read_file('/opt/alohadb/audit/audit-2026-12-14.enc.log'), E'\n') AS line
WHERE line LIKE 'ENC:%';
```

```sh
{"ts":"2026-12-14T08:12:25.947+02:00","db":"app","user":"postgres","client":"[local]","op":"INSERT","table":"public.orders","rows":1,"query":"insert into orders values (3, 30)","xid":687,"pid":150251}
{"ts":"2026-12-14T08:12:25.952+02:00","db":"app","user":"postgres","client":"[local]","op":"ALTER_ROLE","table":"","rows":0,"query":"ALTER ROLE auditor PASSWORD '***'","xid":688,"pid":150251}
```

Auditors can also decrypt and verify outside the database, without access to it. Each line is `ENC:` + base64 of a 12-byte nonce, the ciphertext and a 16-byte tag:

```python
#!/usr/bin/env python3
"""decrypt_audit.py KEYFILE LOGFILE...  (KEYFILE: the 64 hex characters)"""
import base64, sys
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.exceptions import InvalidTag

aes = AESGCM(bytes.fromhex(open(sys.argv[1]).read().strip()))
bad = 0
for path in sys.argv[2:]:
    for n, line in enumerate(open(path), 1):
        if not line.startswith("ENC:"):
            continue
        blob = base64.b64decode(line[4:].strip())
        try:
            print(aes.decrypt(blob[:12], blob[12:], None).decode())
        except InvalidTag:
            bad += 1
            print(f"{path}:{n}: authentication failed (wrong key or modified line)", file=sys.stderr)
sys.exit(1 if bad else 0)
```

```sh
python3 decrypt_audit.py /opt/alohadb/audit.key /opt/alohadb/audit/*.enc.log
```

It prints the entries as written (passwords already masked since 22.1), and exits with 1 if any line fails. The tag protects each line on its own: removed lines are not detected, so ship the files to write-once storage as well.

## Step 6 — Protect data pages with xxHash3 checksums

New clusters have FNV-1a page checksums (`initdb` default). `pg_checksums` switches a stopped cluster to xxHash3:

```sh
bin/pg_ctl -D /opt/alohadb/data stop
bin/pg_checksums -D /opt/alohadb/data --upgrade-algorithm --algorithm=xxhash3 -P
bin/pg_controldata -D /opt/alohadb/data | grep checksum
bin/pg_ctl -D /opt/alohadb/data -l /opt/alohadb/data/server.log start
```

```sh
Checksums upgraded to algorithm "xxhash3" in cluster
Data page checksum version:           2
```

Version `1` is FNV-1a, `2` is xxHash3. For a cluster created with `--no-data-checksums`, use `--enable --algorithm=xxhash3` instead. The time needed grows with the data size, as every page is rewritten. Checks work the same for both algorithms: `bin/pg_checksums -D /opt/alohadb/data --check` (server stopped) reports `Bad checksums:`, and the server refuses a damaged page with `ERROR:  invalid page in block 0 of relation "base/16384/16519"`.

## Check that it works

- `openssl s_client -starttls postgres ...` shows `Negotiated TLS1.3 group: X25519MLKEM768`.
- `bin/psql "... sslmode=disable"` from the network fails with `no pg_hba.conf entry for host "::1", user "postgres", database "app", no encryption`.
- `SELECT pq_available();` returns `t`; `pg_vault_fetch('payments_api_key')` returns the secret and adds a `FETCH` row to `pg_vault_audit`.
- After an `INSERT`, a new `ENC:` line appears in `/opt/alohadb/audit/audit-<today>.enc.log` and decrypts with your key.
- `pg_controldata` shows `Data page checksum version: 2` and `SHOW data_checksums` returns `on`.

## Troubleshooting

- `could not set group names specified in ssl_groups: No valid groups found` and `SSL configuration was not reloaded`: a name in `ssl_groups` is misspelled or unknown to the OpenSSL in use; one bad name rejects the whole list. The previous TLS configuration stays active.
- `could not accept SSL connection: no suitable key share`: the client offers none of the groups in `ssl_groups` (for example, an older client while `ssl_groups = 'X25519MLKEM768'`).
- `root certificate file "..." does not exist`: the `sslrootcert` path is wrong; with `sslmode=verify-full` the client must have the CA (here: `server.crt`).
- `pq_decrypt: wrong key or corrupted data`: wrong private key or a modified envelope. `private key for ML-DSA-65 must be 4032 bytes, not 2432`: a KEM key was passed to a signature function.
- `pg_vault.passphrase is not set`: `vault.conf` is not included, or the configuration was not reloaded. `Wrong key or corrupt data` from `pg_vault_fetch`: the active passphrase is not the one the secrets were encrypted with (for example, between a rotation and the reload).
- `statement: <hidden: the statement contains a secret>` in the server log: expected for statements that name a secret setting or call `pg_vault_store()`, `pg_vault_rotate_key()` or `audit_decrypt_log()`. The match is on the text, so a statement that only mentions such a name (for example in a comment) is hidden too.
- `permission denied for table pg_vault_secrets`: the role is not a member of `vault_admin`.
- No audit file appears: check `pg_audit` is in `shared_preload_libraries` (`audit_log_status()` shows the active settings), the directory is writable by the server user, and the operation is in `pg_audit.operations`. Write problems are reported as `pg_audit: could not open "..."` warnings.
- `encryption_active` is `f` although a key is configured, and the server log has `invalid value for parameter "pg_audit.encryption_key"` (`DETAIL:  The key must be 64 hexadecimal digits ...`): the key is not 64 hex digits. Fix `audit_key.conf` and reload.
- `key must be a 64-character hex string (256-bit)`: the key passed to `audit_decrypt_log` is not 64 hex characters.
- `permission denied to examine "pg_vault.passphrase"`: expected for roles that are not superusers or members of `pg_read_all_settings`.
- `option --algorithm can only be used with --enable or --upgrade-algorithm`: `--check` detects the algorithm by itself. `cluster must be shut down`: stop the server first.

## Reference

| Setting | Default | Takes effect | Meaning |
|---|---|---|---|
| `ssl` | `off` | reload | accept TLS connections |
| `ssl_groups` | `X25519MLKEM768:X25519:prime256v1` | reload | key exchange groups, preferred first (classical groups only with OpenSSL older than 3.5) |
| `pg_vault.passphrase` | `''` | superuser `SET`, or config file + reload | passphrase for the vault's AES-256 encryption; readable only by superusers and `pg_read_all_settings` once `pg_vault` is loaded |
| `pg_audit.enabled` | `off` | reload | write audit entries (library must be in `shared_preload_libraries`, restart) |
| `pg_audit.log_directory` | `/var/log/alohadb/audit` | reload | directory for the daily files |
| `pg_audit.log_format` | `csv` | reload | `csv` or `json` |
| `pg_audit.databases` | `*` | reload | databases to audit, comma-separated, `*` = all |
| `pg_audit.operations` | `insert,update,delete,merge,truncate,copy_from,create_role,alter_role,drop_role,grant,alter_system` | reload | also `grant_role`, `create_database`, `alter_database`, `drop_database` |
| `pg_audit.log_query_text` | `on` | reload | include the statement text |
| `pg_audit.encryption_key` | `''` | reload | empty (plaintext) or 64 hex digits (AES-256-GCM key); invalid values are rejected; superusers only |

Functions:

- `pg_postquantum`: `pq_available()`, `pq_kem_keypair(algorithm DEFAULT 'X25519-ML-KEM-768')`, `pq_kem_encapsulate(public_key, algorithm)`, `pq_kem_decapsulate(private_key, ciphertext, algorithm)`, `pq_encrypt(data bytea|text, public_key)`, `pq_decrypt(data, private_key)`, `pq_decrypt_text(data, private_key)`, `pq_sign_keypair(algorithm DEFAULT 'ML-DSA-65')`, `pq_sign(message, private_key, algorithm)`, `pq_verify(message, signature, public_key, algorithm)`, `pq_public_key(private_key, algorithm)`. KEM algorithms: `X25519-ML-KEM-768`, `ML-KEM-512`, `ML-KEM-768`, `ML-KEM-1024`; signatures: `ML-DSA-44`, `ML-DSA-65`, `ML-DSA-87`.
- `pg_vault`: `pg_vault_store(key, value, description DEFAULT NULL)`, `pg_vault_fetch(key)` (NULL if missing), `pg_vault_delete(key)`, `pg_vault_list()`, `pg_vault_rotate_key(old_passphrase, new_passphrase)`; tables `pg_vault_secrets`, `pg_vault_audit`; role `vault_admin`.
- `pg_audit`: `audit_log_status()`, `audit_decrypt_log(line, key, redact DEFAULT true)`.
- Programs: `bin/pg_checksums` (`--check`, `--enable`, `--disable`, `--algorithm=fnv|xxhash3`, `--upgrade-algorithm`), `bin/pg_controldata`.
