import json
from typing import Any, Callable, Dict, List

import httpx
import pytest


class FakeServer:
    """A scripted pg_restapi: records requests, answers from a handler or a queue."""

    def __init__(self) -> None:
        self.requests: List[httpx.Request] = []
        self.handlers: Dict[str, Callable[[Dict[str, Any]], Any]] = {}
        self.queue: List[httpx.Response] = []

    def on(self, function: str, result: Any = None, *, status: int = 200,
           fn: Callable[[Dict[str, Any]], Any] = None) -> None:
        if fn is None:
            def fn(_args: Dict[str, Any], _r=result, _s=status) -> Any:
                return httpx.Response(_s, json=_r)
        self.handlers[function] = fn

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.queue:
            return self.queue.pop(0)
        path = request.url.path
        if path == "/rpc" and request.method == "GET":
            return self.handlers.get("__list__", lambda a: httpx.Response(200, json=[]))({})
        if path.startswith("/rpc/"):
            fname = path[len("/rpc/"):]
            args = json.loads(request.content or b"{}")
            h = self.handlers.get(fname)
            if h is None:
                return httpx.Response(404, json={"error": f"function {fname} not found", "sqlstate": "42883"})
            out = h(args)
            return out if isinstance(out, httpx.Response) else httpx.Response(200, json=out)
        h = self.handlers.get("__other__")
        if h:
            return h({"request": request})
        return httpx.Response(404, text="not found")

    def args(self, i: int = -1) -> Dict[str, Any]:
        return json.loads(self.requests[i].content)

    def calls(self, function: str) -> List[Dict[str, Any]]:
        return [json.loads(r.content) for r in self.requests if r.url.path == f"/rpc/{function}"]


@pytest.fixture
def server() -> FakeServer:
    return FakeServer()


@pytest.fixture
def db(server: FakeServer):
    from alohadb import AlohaDB
    c = AlohaDB("http://db.test:8432/", "ak_test", transport=httpx.MockTransport(server), backoff=0, retries=2)
    yield c
    c.close()


@pytest.fixture
async def adb(server: FakeServer):
    from alohadb import AsyncAlohaDB
    c = AsyncAlohaDB("http://db.test:8432", "ak_test", transport=httpx.MockTransport(server), backoff=0,
                     retries=2)
    yield c
    await c.aclose()
