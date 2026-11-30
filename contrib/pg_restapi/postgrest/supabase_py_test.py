"""End-to-end check of pg_restapi's /rest/v1 with the official supabase-py
client (postgrest-py), unmodified.  Run by test_postgrest_http.sh after
postgrest/setup.sql.

    python supabase_py_test.py <base-url> <anon-jwt> <alice-jwt> <service-jwt>
"""
import sys

from supabase import create_client
from supabase.lib.client_options import SyncClientOptions

url, anon_key, alice_key, service_key = sys.argv[1:5]
opts = SyncClientOptions(auto_refresh_token=False, persist_session=False)
anon = create_client(url, anon_key, opts)
alice = create_client(url, alice_key, opts)
service = create_client(url, service_key, opts)

passed = failed = 0


def test(name, fn):
    global passed, failed
    try:
        fn()
        passed += 1
        print(f"ok   - {name}")
    except Exception as e:  # noqa: BLE001 - report every failure
        failed += 1
        print(f"FAIL - {name}: {type(e).__name__}: {e}")


def select_embed():
    r = anon.table("cities").select("name, countries(name)").eq("id", 1).execute()
    assert r.data == [{"name": "Paris", "countries": {"name": "France"}}], r.data


def filters_order_range():
    r = (anon.table("cities").select("name", count="exact")
         .in_("country_id", [1, 2]).gt("population", 600000)
         .order("population", desc=True).range(0, 1).execute())
    assert [x["name"] for x in r.data] == ["Tokyo", "Osaka"], r.data
    assert r.count == 3, r.count


def or_and_not():
    r = (anon.table("cities").select("id").or_("id.eq.1,and(country_id.eq.2,population.lt.5000000)")
         .not_.is_("population", "null").order("id").execute())
    assert [x["id"] for x in r.data] == [1, 4], r.data


def single():
    r = anon.table("cities").select("id, name").eq("id", 2).single().execute()
    assert r.data == {"id": 2, "name": "Lyon"}, r.data


def single_error():
    try:
        anon.table("cities").select("id").single().execute()
    except Exception as e:  # postgrest.exceptions.APIError
        assert getattr(e, "code", None) == "PGRST116", e
        return
    raise AssertionError("no error")


def insert_upsert_update_delete():
    r = service.table("countries").insert({"id": 60, "name": "Sixty"}).execute()
    assert r.data == [{"id": 60, "name": "Sixty", "code": None}], r.data
    r = service.table("countries").upsert({"id": 60, "name": "Sixty!"}).execute()
    assert r.data[0]["name"] == "Sixty!", r.data
    r = service.table("countries").update({"code": "SX"}).eq("id", 60).execute()
    assert r.data[0]["code"] == "SX", r.data
    r = service.table("countries").delete().eq("id", 60).execute()
    assert len(r.data) == 1, r.data


def rpc():
    assert anon.rpc("add_them", {"a": 40, "b": 2}).execute().data == 42
    r = anon.rpc("stats", {"n": 4}).gte("i", 3).execute()
    assert r.data == [{"i": 3, "sq": 9}, {"i": 4, "sq": 16}], r.data


def rls():
    r = alice.table("todos").select("task").order("id").execute()
    assert [x["task"] for x in r.data] == ["alice task 1", "alice task 2"], r.data


def schema():
    r = anon.schema("api").table("items").select("label").eq("id", 2).execute()
    assert r.data == [{"label": "api two"}], r.data


def error_shape():
    try:
        anon.table("nope").select("*").execute()
    except Exception as e:
        assert getattr(e, "code", None) == "PGRST205", e
        return
    raise AssertionError("no error")


for name, fn in [("select with embed", select_embed),
                 ("filters, order, range, count", filters_order_range),
                 ("or / and / not", or_and_not),
                 ("single()", single),
                 ("single() error PGRST116", single_error),
                 ("insert / upsert / update / delete", insert_upsert_update_delete),
                 ("rpc scalar and set-returning", rpc),
                 ("RLS with JWT sub", rls),
                 ("schema()", schema),
                 ("error shape", error_shape)]:
    test(name, fn)

print(f"supabase-py: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
