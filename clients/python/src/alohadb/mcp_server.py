"""MCP server exposing AlohaDB agent memory and graphs as tools.

Run ``alohadb-mcp`` (stdio, for Claude Code / Claude Desktop and other MCP
clients) or ``alohadb-mcp --transport streamable-http --port 8765``.

Configuration (environment):

  ALOHADB_URL         pg_restapi base URL, e.g. http://db-host:8432 (required)
  ALOHADB_API_KEY     API key (ak_...) of a tenant-bound role (required in practice)
  ALOHADB_USER_ID     default memory scope: user (recommended)
  ALOHADB_AGENT_ID    default memory scope: agent
  ALOHADB_SESSION_ID  default memory scope: session
  ALOHADB_TENANT_ID   default tenant (normally implied by the API key)
  ALOHADB_GRAPH       default graph for graph_query (optional)
  ALOHADB_MCP_ALLOW_FILES  1/0: let add_document read local files (default: on for
                      stdio, off for streamable-http, where clients are remote)

Requires the ``mcp`` extra: ``pip install 'alohadb[mcp]'`` (MCP Python SDK 2.x).
"""

import argparse
import json
import logging
import os
import sys
from typing import Annotated, Any, Dict, List, Literal, Optional

try:
    from mcp.server.mcpserver import MCPServer
    from mcp.server.mcpserver.exceptions import ToolError
    from mcp_types import ToolAnnotations
except ImportError as e:  # pragma: no cover
    raise ImportError("alohadb-mcp needs the MCP Python SDK 2.x: pip install 'alohadb[mcp]'") from e

from pydantic import BaseModel, Field

from . import __version__
from .client import AsyncAlohaDB
from .errors import AlohaDBError

INSTRUCTIONS = """\
AlohaDB long-term memory for this user. Memories persist across conversations.
- Before answering anything that may depend on the user's preferences, history, projects or
  earlier conversations, call get_context (a ready-to-use text block) or recall (scored items).
- When the user states a durable fact or preference ("I moved to Berlin", "call me Sam",
  "I prefer short answers"), call remember with one self-contained sentence.
- At the end of a substantial conversation, call ingest_conversation with the messages so
  facts are extracted in the background (deduplicated, with superseded facts versioned).
- To correct a memory use update_memory (keeps history); to delete use forget.
Never store secrets such as passwords or API keys."""


class Message(BaseModel):
    role: Annotated[str, Field(description="Who said it: 'user' or 'assistant' (or 'system', 'tool').")]
    content: Annotated[str, Field(description="The message text.")]


class MemoryHit(BaseModel):
    id: int
    kind: str
    content: str
    score: float
    semantic: Optional[float] = None
    keyword: Optional[float] = None
    graph: Optional[float] = None
    recency: Optional[float] = None
    importance: Optional[float] = None
    valid_from: Optional[str] = None
    metadata: Dict[str, Any] = {}


class MemoryVersionOut(BaseModel):
    version: int
    memory_id: int
    kind: str
    content: str
    importance: Optional[float] = None
    valid_from: Optional[str] = None
    valid_to: Optional[str] = None
    superseded_by: Optional[int] = None
    forgotten_at: Optional[str] = None
    is_current: bool


class ActionOut(BaseModel):
    action: str
    memory_id: Optional[int] = None
    previous_id: Optional[int] = None
    kind: Optional[str] = None
    content: Optional[str] = None
    reason: Optional[str] = None


class IngestResult(BaseModel):
    queued: bool = Field(description="True when the conversation was queued for background extraction.")
    queue_id: Optional[int] = None
    actions: List[ActionOut] = []


class DocumentOut(BaseModel):
    document: str
    title: Optional[str] = None
    chunks: int
    queue_ids: List[int] = []
    actions: List[ActionOut] = []


def _ts(v: Any) -> Optional[str]:
    return None if v is None else (v.isoformat() if hasattr(v, "isoformat") else str(v))


def _err(e: AlohaDBError) -> ToolError:
    return ToolError(f"AlohaDB error: {e}")


READ_ONLY = ToolAnnotations(read_only_hint=True, destructive_hint=False, open_world_hint=False)
WRITE = ToolAnnotations(read_only_hint=False, destructive_hint=False, open_world_hint=False)
DESTRUCTIVE = ToolAnnotations(read_only_hint=False, destructive_hint=True, open_world_hint=False)


def create_server(client: Optional[AsyncAlohaDB] = None, *, default_graph: Optional[str] = None,
                  allow_files: bool = True, name: str = "alohadb") -> MCPServer:
    """Build the MCP server.

    ``client`` defaults to one configured from the environment.  With
    ``allow_files=False`` the add_document tool refuses local paths (use it
    when the clients are remote).
    """
    db = client or AsyncAlohaDB(
        os.environ.get("ALOHADB_URL"), os.environ.get("ALOHADB_API_KEY"),
        tenant_id=os.environ.get("ALOHADB_TENANT_ID") or None,
        user_id=os.environ.get("ALOHADB_USER_ID") or None,
        agent_id=os.environ.get("ALOHADB_AGENT_ID") or None,
        session_id=os.environ.get("ALOHADB_SESSION_ID") or None)
    graph_default = default_graph if default_graph is not None else (os.environ.get("ALOHADB_GRAPH") or None)
    mem = db.memory
    # httpx logs every request at INFO; keep the MCP server's stderr readable
    logging.getLogger("httpx").setLevel(logging.WARNING)
    server = MCPServer(name=name, title="AlohaDB memory", version=__version__, instructions=INSTRUCTIONS)

    @server.tool(annotations=WRITE)
    async def remember(
        content: Annotated[str, Field(description="One self-contained fact or preference, e.g. "
                                                  "'Sam prefers vegetarian restaurants'. Resolve pronouns.")],
        kind: Annotated[str, Field(description="Category: fact, preference, event, instruction, ... ")] = "fact",
        importance: Annotated[float, Field(ge=0, le=1, description="0..1; 0.5 normal, 0.8+ for key facts")] = 0.5,
        entities: Annotated[Optional[List[str]], Field(description="Names of people, places, projects "
                                                                   "mentioned (links the memory graph)")] = None,
        metadata: Annotated[Optional[Dict[str, Any]], Field(description="Optional JSON metadata")] = None,
    ) -> Dict[str, Any]:
        """Store a long-term memory about the user or their world.

        Identical content is deduplicated (the existing id is returned). Use update_memory instead
        when the fact replaces an existing memory. Returns {"id": memory id}."""
        try:
            mid = await mem.remember(content, kind=kind, importance=importance, entities=entities,
                                     metadata=metadata)
        except AlohaDBError as e:
            raise _err(e) from e
        return {"id": mid}

    @server.tool(annotations=READ_ONLY)
    async def recall(
        query: Annotated[str, Field(description="What to look for, in natural language")],
        k: Annotated[int, Field(ge=1, le=50, description="Maximum number of memories")] = 8,
        kinds: Annotated[Optional[List[str]], Field(description="Only these kinds, e.g. ['preference']")] = None,
    ) -> List[MemoryHit]:
        """Search long-term memory: hybrid ranking over meaning, keywords, related entities, recency and
        importance. Returns memories best first with their ids (needed for update_memory / forget) and
        per-signal scores."""
        try:
            hits = await mem.recall(query, k=k, kinds=kinds)
        except AlohaDBError as e:
            raise _err(e) from e
        return [MemoryHit(id=h.id, kind=h.kind, content=h.content, score=h.score, semantic=h.semantic,
                          keyword=h.keyword, graph=h.graph, recency=h.recency, importance=h.importance,
                          valid_from=_ts(h.valid_from), metadata=h.metadata or {}) for h in hits]

    @server.tool(annotations=READ_ONLY)
    async def get_context(
        query: Annotated[str, Field(description="The user's current request or topic")],
        token_budget: Annotated[int, Field(ge=50, le=8000, description="Approximate size limit")] = 800,
    ) -> str:
        """Get the memories relevant to a request as one compact text block to use as background
        before answering. Returns an empty string when nothing relevant is stored."""
        try:
            text = await mem.context(query, token_budget=token_budget)
        except AlohaDBError as e:
            raise _err(e) from e
        return text or ""

    @server.tool(annotations=WRITE)
    async def ingest_conversation(
        messages: Annotated[List[Message], Field(description="The conversation, oldest first")],
        now: Annotated[bool, Field(description="false (default): queue for background extraction; "
                                               "true: extract immediately and return the actions")] = False,
        instructions: Annotated[Optional[str], Field(description="Optional guidance for the extractor, "
                                                                 "e.g. 'only remember travel plans'")] = None,
    ) -> IngestResult:
        """Save what was learned in a conversation. An extractor turns the messages into memories,
        updates outdated ones and records relations between entities. Queued by default (cheap,
        returns at once); now=true runs the extraction synchronously."""
        msgs = [m.model_dump() for m in messages]
        try:
            if now:
                acts = await mem.ingest(messages=msgs, instructions=instructions, source={"via": "mcp"})
                return IngestResult(queued=False, actions=[ActionOut(**{k: getattr(a, k) for k in (
                    "action", "memory_id", "previous_id", "kind", "content", "reason")}) for a in acts])
            qid = await mem.enqueue(messages=msgs, instructions=instructions, source={"via": "mcp"})
        except AlohaDBError as e:
            raise _err(e) from e
        return IngestResult(queued=True, queue_id=qid)

    @server.tool(annotations=DESTRUCTIVE)
    async def forget(
        memory_id: Annotated[int, Field(description="Memory id from recall")],
        hard: Annotated[bool, Field(description="true deletes every version permanently; default false "
                                                "closes the memory but keeps its history")] = False,
    ) -> Dict[str, Any]:
        """Forget a memory that is wrong or that the user asked to delete. Returns {"forgotten": bool}
        (false if the id does not exist or was already forgotten)."""
        try:
            ok = await mem.forget(memory_id, hard=hard)
        except AlohaDBError as e:
            raise _err(e) from e
        return {"forgotten": ok}

    @server.tool(annotations=WRITE)
    async def update_memory(
        memory_id: Annotated[int, Field(description="Memory id from recall")],
        content: Annotated[str, Field(description="The corrected, complete statement")],
        importance: Annotated[Optional[float], Field(ge=0, le=1, description="New importance")] = None,
        kind: Annotated[Optional[str], Field(description="New kind")] = None,
    ) -> Dict[str, Any]:
        """Replace a memory with corrected content. The old version is kept in its history (see
        memory_history). Returns {"id": new memory id}."""
        try:
            nid = await mem.update(memory_id, content, importance=importance, kind=kind)
        except AlohaDBError as e:
            raise _err(e) from e
        return {"id": nid}

    @server.tool(annotations=READ_ONLY)
    async def memory_history(
        memory_id: Annotated[int, Field(description="Any id in the memory's history")],
    ) -> List[MemoryVersionOut]:
        """List every version of a memory (superseded, forgotten and current), oldest first."""
        try:
            rows = await mem.history(memory_id)
        except AlohaDBError as e:
            raise _err(e) from e
        return [MemoryVersionOut(version=r.version, memory_id=r.memory_id, kind=r.kind, content=r.content,
                                 importance=r.importance, valid_from=_ts(r.valid_from), valid_to=_ts(r.valid_to),
                                 superseded_by=r.superseded_by, forgotten_at=_ts(r.forgotten_at),
                                 is_current=r.is_current) for r in rows]

    @server.tool(annotations=WRITE)
    async def link_entities(
        source: Annotated[str, Field(description="Entity name, e.g. 'Ada Lovelace'")],
        relation: Annotated[str, Field(description="Relation in snake_case, e.g. 'works_at', 'manages'")],
        target: Annotated[str, Field(description="Entity name, e.g. 'Initech'")],
        weight: Annotated[float, Field(gt=0, le=10, description="Strength, default 1")] = 1.0,
        end: Annotated[bool, Field(description="true ends an existing relation instead "
                                               "(e.g. someone left a company)")] = False,
    ) -> Dict[str, Any]:
        """Record (or end) a relation between two named entities in the memory graph. Related entities
        make recall find memories about connected people, places and projects. Ending a relation
        keeps its history."""
        try:
            if end:
                return {"ended": await mem.unlink(source, relation, target)}
            return {"relation_id": await mem.link(source, relation, target, weight=weight)}
        except AlohaDBError as e:
            raise _err(e) from e

    @server.tool(annotations=WRITE)
    async def add_document(
        text: Annotated[Optional[str], Field(description="Document text (plain, Markdown or HTML)")] = None,
        url: Annotated[Optional[str], Field(description="Or: an http(s) URL of a text/HTML page")] = None,
        path: Annotated[Optional[str], Field(description="Or: a local file path on the MCP server's machine")]
        = None,
        title: Annotated[Optional[str], Field(description="Document title")] = None,
        instructions: Annotated[Optional[str], Field(description="Optional guidance for the extractor")] = None,
    ) -> DocumentOut:
        """Add a document to long-term memory: it is split into overlapping chunks and each chunk is
        queued for memory extraction (with the document, chunk number, title and URL as provenance).
        Give exactly one of text, url or path. PDF and other binary files are not supported."""
        try:
            if path is not None and not allow_files:
                raise ToolError("reading local files is disabled on this server; pass text or url")
            res = await mem.add_document(text, url=url, path=path, title=title, instructions=instructions)
        except AlohaDBError as e:
            raise _err(e) from e
        except (ValueError, OSError) as e:
            raise ToolError(str(e)) from e
        return DocumentOut(document=res.document, title=res.title, chunks=res.chunks, queue_ids=res.queue_ids)

    @server.tool(annotations=READ_ONLY)
    async def graph_query(
        query: Annotated[str, Field(description="Read-only OpenCypher, e.g. "
                                                "\"MATCH (a:Person)-[:KNOWS]->(b) WHERE a.name = $name "
                                                "RETURN b.name AS friend\"")],
        graph: Annotated[Optional[str], Field(description="Graph name (pg_graph)"
                                              + (f"; default '{graph_default}'" if graph_default else ""))]
        = None,
        params: Annotated[Optional[Dict[str, Any]], Field(description="Values for $parameters")] = None,
        as_of: Annotated[Optional[str], Field(description="ISO timestamp: query temporal edges as of then")]
        = None,
    ) -> List[Dict[str, Any]]:
        """Run a read-only OpenCypher query (MATCH / OPTIONAL MATCH / WHERE / WITH / UNWIND / RETURN,
        shortestPath) over a property graph. Returns one object per row keyed by the RETURN aliases.
        Writes (CREATE, MERGE, SET, DELETE) are rejected."""
        g = graph or graph_default
        if not g:
            raise ToolError("graph is required (no default graph configured)")
        try:
            return await db.graph.cypher(g, query, params, as_of=as_of)
        except AlohaDBError as e:
            raise _err(e) from e

    @server.resource("alohadb://memory/queue", name="ingest-queue", mime_type="application/json",
                     description="Ingest queue status (pending / done / failed items) for this tenant")
    async def queue_status() -> str:
        try:
            st = await mem.queue_stats()
        except AlohaDBError as e:
            return json.dumps({"error": str(e)})
        return json.dumps({"pending": st.pending, "done": st.done, "failed": st.failed,
                           "statuses": [{"status": s.status, "items": s.items, "oldest": _ts(s.oldest),
                                         "newest": _ts(s.newest)} for s in st.statuses]})

    @server.prompt(title="Answer with memory")
    async def answer_with_memory(
        question: Annotated[str, Field(description="The user's question")],
    ) -> str:
        """Answer a question using what AlohaDB remembers about the user."""
        try:
            ctx = await mem.context(question, token_budget=800)
        except AlohaDBError as e:
            ctx = f"(memory unavailable: {e})"
        background = ctx or "(nothing relevant remembered)"
        return (f"Relevant long-term memories:\n{background}\n\n"
                f"Using these where they help (they may be outdated; prefer what the user says now), "
                f"answer:\n{question}")

    return server


def main(argv: Optional[List[str]] = None) -> None:
    p = argparse.ArgumentParser(prog="alohadb-mcp", description="AlohaDB memory MCP server")
    p.add_argument("--transport", choices=["stdio", "streamable-http"],
                   default=os.environ.get("ALOHADB_MCP_TRANSPORT", "stdio"))
    p.add_argument("--host", default="127.0.0.1", help="streamable-http bind address")
    p.add_argument("--port", type=int, default=8765, help="streamable-http port")
    p.add_argument("--version", action="version", version=f"alohadb-mcp {__version__}")
    a = p.parse_args(argv)
    if not os.environ.get("ALOHADB_URL"):
        print("alohadb-mcp: set ALOHADB_URL (and ALOHADB_API_KEY)", file=sys.stderr)
        raise SystemExit(2)
    allow = os.environ.get("ALOHADB_MCP_ALLOW_FILES")
    allow_files = (a.transport == "stdio") if allow in (None, "") else allow.lower() in ("1", "true", "yes", "on")
    server = create_server(allow_files=allow_files)
    transport: Literal["stdio", "streamable-http"] = a.transport
    if transport == "stdio":
        server.run("stdio")
    else:
        server.run("streamable-http", host=a.host, port=a.port)


if __name__ == "__main__":  # pragma: no cover
    main()
