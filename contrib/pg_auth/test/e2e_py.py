"""Smaller end-to-end check of pg_auth with the py client (run after e2e.mjs,
which installs and configures pg_auth; see run.sh)."""
import base64
import json
import os
import subprocess
import uuid

from supabase import create_client
from supabase_auth.errors import AuthApiError

BASE = os.environ.get("AUTH_BASE", "http://127.0.0.1:18891")


def sql(q):
    return subprocess.run(["psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-c", q],
                          check=True, capture_output=True, text=True).stdout.strip()


def claims(token):
    p = token.split(".")[1]
    return json.loads(base64.urlsafe_b64decode(p + "=" * (-len(p) % 4)))


anon = sql("SELECT auth.sign_api_key('anon')")
service = sql("SELECT auth.sign_api_key('service_role')")
admin = create_client(BASE, service)
email = f"py-{uuid.uuid4().hex[:8]}@example.test"
password = "python-pass-1"

created = admin.auth.admin.create_user({"email": email, "password": password, "email_confirm": True,
                                        "user_metadata": {"lang": "py"}})
assert created.user.email == email

client = create_client(BASE, anon)
try:
    client.auth.sign_in_with_password({"email": email, "password": "wrong"})
    raise AssertionError("wrong password accepted")
except AuthApiError as e:
    assert e.status == 400 and e.code == "invalid_credentials", (e.status, e.code)

res = client.auth.sign_in_with_password({"email": email, "password": password})
assert res.session.access_token and res.user.id == created.user.id
c = claims(res.session.access_token)
assert c["sub"] == created.user.id and c["role"] == "authenticated" and c["aal"] == "aal1"

assert client.auth.get_user().user.email == email
upd = client.auth.update_user({"data": {"lang": "python", "x": 1}})
assert upd.user.user_metadata == {"lang": "python", "x": 1}, upd.user.user_metadata

old_refresh = res.session.refresh_token
ref = client.auth.refresh_session()
assert ref.session.refresh_token != old_refresh

users = admin.auth.admin.list_users(page=1, per_page=1000)
assert any(u.email == email for u in users)

anon_user = create_client(BASE, anon).auth.sign_in_anonymously()
assert anon_user.user.is_anonymous

client.auth.sign_out()
assert client.auth.get_session() is None
admin.auth.admin.delete_user(created.user.id)
print("py client: ok")
