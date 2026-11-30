"""Document loading and chunking for ``memory.add_document()``.

Dependency-free: plain text, Markdown (kept as text) and HTML (tags
stripped with the standard library's ``html.parser``).  Binary formats such
as PDF or DOCX are not supported; extract their text first and pass it as
``text=``.
"""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass
from html.parser import HTMLParser
from typing import List, Optional

__all__ = ["LoadedDocument", "html_to_text", "looks_like_html", "split_text", "document_from_text",
           "document_from_file", "decode_fetched", "UnsupportedDocument"]

TEXT_EXTENSIONS = {".txt", ".text", ".md", ".markdown", ".mdx", ".rst", ".csv", ".tsv", ".json",
                   ".yaml", ".yml", ".xml", ".log", ".org", ".adoc", ".tex", ".ini", ".toml"}
HTML_EXTENSIONS = {".html", ".htm", ".xhtml"}
BINARY_HINT = ("PDF, DOCX and other binary formats are not supported (the SDK has no dependencies "
               "for them); extract the text yourself and pass text=...")


class UnsupportedDocument(ValueError):
    """The document is not text, Markdown or HTML."""


@dataclass
class LoadedDocument:
    text: str
    title: Optional[str]
    document: str          # stable identifier: path, URL or content hash
    url: Optional[str]     # URL or file path the text came from


# ---------------------------------------------------------------- HTML

_BLOCK = {"p", "div", "section", "article", "header", "footer", "main", "aside", "nav", "ul",
          "ol", "table", "blockquote", "pre", "h1", "h2", "h3", "h4", "h5", "h6", "hr",
          "dl", "figure", "figcaption", "form", "address", "details", "summary"}
_LINE = {"li", "tr", "dt", "dd", "br"}     # one line each
_SKIP = {"script", "style", "noscript", "template", "svg", "head", "iframe", "object"}


class _TextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: List[str] = []
        self.title: Optional[str] = None
        self._skip = 0
        self._in_title = False
        self._title_parts: List[str] = []
        self._pre = 0

    def handle_starttag(self, tag: str, attrs: list) -> None:
        if tag == "title":
            self._in_title = True
        if tag in _SKIP:
            self._skip += 1
        elif tag in _LINE:
            self.parts.append("\n- " if tag == "li" else "\n")
        elif tag in ("td", "th"):
            self.parts.append(" | ")
        elif tag in _BLOCK:
            self.parts.append("\n\n")
            if tag == "pre":
                self._pre += 1
            if tag in ("h1", "h2", "h3", "h4", "h5", "h6"):
                self.parts.append("#" * int(tag[1]) + " ")

    def handle_startendtag(self, tag: str, attrs: list) -> None:
        if tag in ("br", "hr"):
            self.parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if tag == "title":
            self._in_title = False
            t = " ".join("".join(self._title_parts).split())
            if t and not self.title:
                self.title = t
        if tag in _SKIP:
            self._skip = max(0, self._skip - 1)
        elif tag in _BLOCK:
            if tag == "pre":
                self._pre = max(0, self._pre - 1)
            self.parts.append("\n\n")

    def handle_data(self, data: str) -> None:
        if self._in_title:
            self._title_parts.append(data)
        if self._skip:
            return
        self.parts.append(data if self._pre else re.sub(r"\s+", " ", data))


def html_to_text(html: str) -> "tuple[str, Optional[str]]":
    """Strip tags; returns (text, <title> or None).

    Block elements become paragraph breaks, list items "- " lines, headings
    Markdown "#" lines; script/style/head content is dropped.  Whitespace is
    collapsed outside <pre> (where only leading indentation is lost).
    """
    p = _TextExtractor()
    p.feed(html)
    p.close()
    text = "".join(p.parts)
    lines = [ln.strip() for ln in text.split("\n")]
    text = re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip()
    return text, p.title


def looks_like_html(text: str) -> bool:
    head = text.lstrip()[:1000].lower()
    return head.startswith("<!doctype html") or "<html" in head or (
        head.startswith("<") and bool(re.search(r"<(body|p|div|h1|article)\b", head)))


# ---------------------------------------------------------------- chunking

_SENTENCE = re.compile(r"(?<=[.!?])\s+")


def _split_long(par: str, limit: int) -> List[str]:
    """Split one paragraph longer than limit at sentence ends, then at spaces, then hard."""
    out: List[str] = []
    cur = ""
    for sent in _SENTENCE.split(par):
        while len(sent) > limit:
            cut = sent.rfind(" ", 0, limit)
            cut = cut if cut > limit // 2 else limit
            if cur:
                out.append(cur)
                cur = ""
            out.append(sent[:cut].strip())
            sent = sent[cut:].strip()
        if not sent:
            continue
        if cur and len(cur) + 1 + len(sent) > limit:
            out.append(cur)
            cur = sent
        else:
            cur = f"{cur} {sent}" if cur else sent
    if cur:
        out.append(cur)
    return out


def split_text(text: str, chunk_chars: int = 2000, overlap_chars: int = 200) -> List[str]:
    """Split text into chunks of at most ``chunk_chars`` on paragraph boundaries.

    Consecutive chunks overlap by whole trailing paragraphs of the previous
    chunk, up to ``overlap_chars`` characters, so a fact that straddles a
    boundary is seen in context.  Paragraphs longer than ``chunk_chars`` are
    split at sentence ends.
    """
    if chunk_chars < 100:
        raise ValueError("chunk_chars must be at least 100")
    overlap_chars = max(0, min(overlap_chars, chunk_chars // 2))
    pars: List[str] = []
    for p in re.split(r"\n\s*\n", text.replace("\r\n", "\n")):
        p = p.strip()
        if not p:
            continue
        pars.extend(_split_long(p, chunk_chars) if len(p) > chunk_chars else [p])

    chunks: List[str] = []
    cur: List[str] = []
    size = 0
    fresh = 0  # paragraphs in cur that are not overlap from the previous chunk
    for p in pars:
        add = len(p) + (2 if cur else 0)
        if cur and size + add > chunk_chars and fresh:
            chunks.append("\n\n".join(cur))
            # carry trailing paragraphs as overlap
            carry: List[str] = []
            csize = 0
            for q in reversed(cur):
                if csize + len(q) + 2 > overlap_chars or len(carry) + 1 >= len(cur):
                    break
                carry.insert(0, q)
                csize += len(q) + 2
            while carry and csize + len(p) + 2 > chunk_chars:
                csize -= len(carry.pop(0)) + 2
            cur, size, fresh = carry, max(0, csize - 2), 0
            add = len(p) + (2 if cur else 0)
        cur.append(p)
        size += add
        fresh += 1
    if cur and fresh:
        chunks.append("\n\n".join(cur))
    return chunks


# ---------------------------------------------------------------- loading


def _hash_id(text: str) -> str:
    return "sha1:" + hashlib.sha1(text.encode("utf-8")).hexdigest()[:16]


def document_from_text(text: str, *, title: Optional[str] = None, document: Optional[str] = None,
                       html: Optional[bool] = None, url: Optional[str] = None) -> LoadedDocument:
    """Normalize a text/Markdown/HTML string."""
    if html or (html is None and looks_like_html(text)):
        text, html_title = html_to_text(text)
        title = title or html_title
    if title is None:
        m = re.match(r"\s*#\s+(.+)", text)          # Markdown heading
        if m:
            title = m.group(1).strip()
    return LoadedDocument(text=text, title=title, document=document or url or _hash_id(text), url=url)


def document_from_file(path: str, *, title: Optional[str] = None, document: Optional[str] = None,
                       encoding: str = "utf-8") -> LoadedDocument:
    """Read a local text, Markdown or HTML file."""
    ext = os.path.splitext(path)[1].lower()
    with open(path, "rb") as f:
        data = f.read()
    if data[:5] == b"%PDF-" or data[:4] == b"PK\x03\x04" or ext in (".pdf", ".docx", ".doc", ".odt", ".rtf"):
        raise UnsupportedDocument(f"{path}: {BINARY_HINT}")
    if b"\x00" in data[:4096]:
        raise UnsupportedDocument(f"{path}: looks like a binary file; {BINARY_HINT}")
    text = data.decode(encoding, errors="replace")
    html = True if ext in HTML_EXTENSIONS else (False if ext in TEXT_EXTENSIONS else None)
    doc = document_from_text(text, title=title, document=document or os.path.abspath(path), html=html,
                             url=os.path.abspath(path))
    if doc.title is None:
        doc.title = os.path.basename(path)
    return doc


def decode_fetched(url: str, content: bytes, content_type: str, *, title: Optional[str] = None,
                   document: Optional[str] = None) -> LoadedDocument:
    """Turn a fetched URL body into a LoadedDocument (text/*, HTML, JSON, XML only)."""
    ctype = (content_type or "").split(";")[0].strip().lower()
    charset = "utf-8"
    m = re.search(r"charset=([\w-]+)", content_type or "", re.I)
    if m:
        charset = m.group(1)
    textual = (not ctype or ctype.startswith("text/") or ctype in (
        "application/xhtml+xml", "application/json", "application/xml", "application/x-yaml",
        "application/yaml", "application/markdown"))
    if not textual or content[:5] == b"%PDF-":
        raise UnsupportedDocument(f"{url}: content type {ctype or 'unknown'} is not text; {BINARY_HINT}")
    try:
        text = content.decode(charset, errors="replace")
    except LookupError:
        text = content.decode("utf-8", errors="replace")
    html = True if ctype in ("text/html", "application/xhtml+xml") else (False if ctype else None)
    return document_from_text(text, title=title, document=document or url, html=html, url=url)
