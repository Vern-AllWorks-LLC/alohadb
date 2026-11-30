"""Document loading, chunking and add_document (mocked transport)."""

import httpx
import pytest

from alohadb import UnsupportedDocument, html_to_text, split_text
from alohadb.documents import document_from_text

HTML = """<!DOCTYPE html><html><head><title>Team  Handbook</title><style>p{color:red}</style>
<script>var x = "<p>not text</p>";</script></head>
<body><nav>Home | About</nav><h1>Welcome</h1><p>Ada leads the <b>Apollo</b> project.</p>
<p>Meetings are on&nbsp;Tuesdays &amp; Thursdays.</p><ul><li>one</li><li>two</li></ul>
<pre>code   block
  keeps spacing</pre></body></html>"""


def test_html_to_text():
    text, title = html_to_text(HTML)
    assert title == "Team Handbook"
    assert "var x" not in text and "color:red" not in text
    assert "# Welcome" in text
    assert "Ada leads the Apollo project." in text
    assert "Meetings are on Tuesdays & Thursdays." in text
    assert "- one\n- two" in text
    assert "code   block\nkeeps spacing" in text
    assert "\n\n\n" not in text


def test_markdown_title_and_hash_id():
    d = document_from_text("# Release notes\n\nSome text.")
    assert d.title == "Release notes" and d.document.startswith("sha1:")
    assert document_from_text("# Release notes\n\nSome text.").document == d.document


def _paragraphs(n, size=150):
    return [f"Paragraph {i}. " + ("word " * (size // 5)).strip() for i in range(n)]


def test_split_text_bounds_and_coverage():
    pars = _paragraphs(40)
    text = "\n\n".join(pars)
    chunks = split_text(text, chunk_chars=1000, overlap_chars=200)
    assert len(chunks) > 1
    assert all(len(c) <= 1000 for c in chunks)
    joined = "\n\n".join(chunks)
    for p in pars:
        assert p in joined
    # overlap: each chunk after the first starts with the previous chunk's last paragraph
    for a, b in zip(chunks, chunks[1:]):
        assert b.split("\n\n")[0] == a.split("\n\n")[-1]


def test_split_text_no_overlap():
    chunks = split_text("\n\n".join(_paragraphs(20)), chunk_chars=500, overlap_chars=0)
    seen = [p for c in chunks for p in c.split("\n\n")]
    assert len(seen) == 20


def test_split_long_paragraph_on_sentences():
    long = " ".join(f"Sentence number {i} is here." for i in range(200))
    chunks = split_text(long, chunk_chars=300, overlap_chars=0)
    assert all(len(c) <= 300 for c in chunks)
    assert all(c.endswith(".") for c in chunks)
    assert "".join(c.replace(" ", "") for c in chunks) == long.replace(" ", "")


def test_split_unbreakable():
    chunks = split_text("x" * 1000, chunk_chars=300)
    assert all(len(c) <= 300 for c in chunks) and sum(map(len, chunks)) == 1000


def test_split_small_and_empty():
    assert split_text("just one line") == ["just one line"]
    assert split_text("   \n\n  ") == []
    with pytest.raises(ValueError):
        split_text("x", chunk_chars=10)


def test_add_document_text_enqueues_chunks(server):
    from alohadb import AlohaDB
    db = AlohaDB("http://db.test", "k", transport=httpx.MockTransport(server), user_id="u1")
    ids = iter(range(100, 200))
    server.on("agentmem_enqueue", fn=lambda a: next(ids))
    text = "# Handbook\n\n" + "\n\n".join(_paragraphs(30))
    res = db.memory.add_document(text, chunk_chars=1200, instructions="facts about the team",
                                 metadata={"team": "apollo"})
    calls = server.calls("agentmem_enqueue")
    assert res.chunks == len(calls) > 1 and res.queue_ids == list(range(100, 100 + len(calls)))
    assert res.title == "Handbook" and res.document.startswith("sha1:")
    first = calls[0]
    assert first["user_id"] == "u1" and first["instructions"] == "facts about the team"
    assert first["input"].startswith("Document: Handbook\n\n")
    assert first["source"] == {"team": "apollo", "document": res.document, "chunk": 0, "chunks": len(calls),
                               "title": "Handbook"}
    assert [c["source"]["chunk"] for c in calls] == list(range(len(calls)))


def test_add_document_now_runs_ingest(server):
    from alohadb import AlohaDB
    db = AlohaDB("http://db.test", "k", transport=httpx.MockTransport(server))
    server.on("agentmem_ingest", [{"action": "add", "memory_id": 1, "previous_id": None, "kind": "fact",
                                   "content": "c", "importance": 0.5, "reason": "r"}])
    res = db.memory.add_document("short doc", enqueue=False, title="T", document="doc-1")
    assert res.queue_ids == [] and len(res.actions) == 1 and res.document == "doc-1"
    assert server.calls("agentmem_ingest")[0]["source"] == {"document": "doc-1", "chunk": 0, "chunks": 1,
                                                            "title": "T"}


def test_add_document_url_without_api_key_leak(server):
    from alohadb import AlohaDB
    db = AlohaDB("http://db.test", "ak_secret", transport=httpx.MockTransport(server))
    server.on("agentmem_enqueue", 1)
    server.on("__other__", fn=lambda a: httpx.Response(200, headers={"content-type": "text/html; charset=utf-8"},
                                                       content=HTML.encode()))
    res = db.memory.add_document(url="https://docs.example/handbook.html")
    fetch = [r for r in server.requests if r.url.host == "docs.example"][0]
    assert "authorization" not in fetch.headers
    assert res.title == "Team Handbook"
    src = server.calls("agentmem_enqueue")[0]["source"]
    assert src["url"] == "https://docs.example/handbook.html" and src["document"] == src["url"]


def test_add_document_url_rejects_pdf(server):
    from alohadb import AlohaDB
    db = AlohaDB("http://db.test", "k", transport=httpx.MockTransport(server))
    server.on("__other__", fn=lambda a: httpx.Response(200, headers={"content-type": "application/pdf"},
                                                       content=b"%PDF-1.7"))
    with pytest.raises(UnsupportedDocument, match="PDF"):
        db.memory.add_document(url="https://docs.example/x.pdf")


def test_add_document_path(server, tmp_path):
    from alohadb import AlohaDB
    db = AlohaDB("http://db.test", "k", transport=httpx.MockTransport(server))
    server.on("agentmem_enqueue", 1)
    p = tmp_path / "notes.md"
    p.write_text("Para one.\n\nPara two.", encoding="utf-8")
    res = db.memory.add_document(path=str(p))
    assert res.title == "notes.md" and res.document == str(p)
    assert server.calls("agentmem_enqueue")[0]["input"] == "Document: notes.md\n\nPara one.\n\nPara two."
    pdf = tmp_path / "x.pdf"
    pdf.write_bytes(b"%PDF-1.4 ...")
    with pytest.raises(UnsupportedDocument):
        db.memory.add_document(path=str(pdf))


def test_add_document_needs_one_source(db):
    with pytest.raises(ValueError):
        db.memory.add_document()
    with pytest.raises(ValueError):
        db.memory.add_document("x", url="http://y")


async def test_async_add_document(adb, server):
    server.on("agentmem_enqueue", 9)
    server.on("__other__", fn=lambda a: httpx.Response(200, headers={"content-type": "text/plain"},
                                                       content=b"Hello.\n\nWorld."))
    res = await adb.memory.add_document(url="https://docs.example/a.txt", title="A")
    assert res.queue_ids == [9] and server.calls("agentmem_enqueue")[0]["input"] == "Document: A\n\nHello.\n\nWorld."
