/**
 * Document loading and chunking for memory.addDocument().
 *
 * Dependency-free: plain text, Markdown (kept as text) and HTML (tags
 * stripped).  PDF, DOCX and other binary formats are not supported: extract
 * their text first and pass it as `text`.
 */

export const BINARY_HINT =
  "PDF, DOCX and other binary formats are not supported (the SDK has no dependencies for them); " +
  "extract the text yourself and pass text";

export class UnsupportedDocument extends Error {
  constructor(message: string) {
    super(message);
    this.name = "UnsupportedDocument";
  }
}

export interface LoadedDocument {
  text: string;
  title: string | null;
  /** stable identifier: path, URL or content hash */
  document: string;
  /** URL or file path the text came from */
  url: string | null;
}

// ---------------------------------------------------------------- HTML

const ENTITIES: Record<string, string> = {
  amp: "&", lt: "<", gt: ">", quot: '"', apos: "'", nbsp: " ", ndash: "–", mdash: "—", hellip: "…",
  lsquo: "‘", rsquo: "’", ldquo: "“", rdquo: "”", copy: "©", reg: "®", trade: "™", middot: "·", bull: "•",
  eacute: "é", egrave: "è", agrave: "à", uuml: "ü", ouml: "ö", auml: "ä", szlig: "ß", euro: "€",
};

export function decodeEntities(s: string): string {
  return s.replace(/&(#x[0-9a-f]+|#\d+|[a-z]+);/gi, (m, e: string) => {
    if (e[0] === "#") {
      const code = e[1] === "x" || e[1] === "X" ? parseInt(e.slice(2), 16) : parseInt(e.slice(1), 10);
      return Number.isFinite(code) && code > 0 && code < 0x110000 ? String.fromCodePoint(code) : m;
    }
    return ENTITIES[e.toLowerCase()] ?? m;
  });
}

const BLOCK = "p|div|section|article|header|footer|main|aside|nav|ul|ol|table|blockquote|pre|hr|dl|figure|figcaption|form|address|details|summary";

/** Strip tags; returns the text and the <title>.  Block elements become paragraph breaks. */
export function htmlToText(html: string): { text: string; title: string | null } {
  const tm = /<title[^>]*>([\s\S]*?)<\/title>/i.exec(html);
  const title = tm ? decodeEntities(tm[1]!).replace(/\s+/g, " ").trim() || null : null;
  let s = html
    .replace(/<!--[\s\S]*?-->/g, "")
    .replace(/<(script|style|noscript|template|svg|head|iframe|object)\b[\s\S]*?<\/\1\s*>/gi, "");
  // keep <pre> whitespace: protect its newlines
  s = s.replace(/<pre\b[^>]*>([\s\S]*?)<\/pre\s*>/gi, (_m, body: string) =>
    "\n\n" + body.replace(/\n/g, "\u0000") + "\n\n");
  s = s
    .replace(/<h([1-6])\b[^>]*>/gi, (_m, n: string) => "\n\n" + "#".repeat(Number(n)) + " ")
    .replace(/<\/h[1-6]\s*>/gi, "\n\n")
    .replace(/<li\b[^>]*>/gi, "\n- ")
    .replace(/<(br|tr|dt|dd)\b[^>]*\/?>/gi, "\n")
    .replace(/<(td|th)\b[^>]*>/gi, " | ")
    .replace(new RegExp(`</?(${BLOCK})\\b[^>]*>`, "gi"), "\n\n")
    .replace(/<[^>]+>/g, "");
  s = s.replace(/[ \t\r\f\v]+/g, " ");
  s = decodeEntities(s).replace(/\u0000/g, "\n");
  const lines = s.split("\n").map((l) => l.trim());
  const text = lines.join("\n").replace(/\n{3,}/g, "\n\n").trim();
  return { text, title };
}

export function looksLikeHtml(text: string): boolean {
  const head = text.trimStart().slice(0, 1000).toLowerCase();
  return head.startsWith("<!doctype html") || head.includes("<html") ||
    (head.startsWith("<") && /<(body|p|div|h1|article)\b/.test(head));
}

// ---------------------------------------------------------------- chunking

function splitLong(par: string, limit: number): string[] {
  const out: string[] = [];
  let cur = "";
  for (let sent of par.split(/(?<=[.!?])\s+/)) {
    while (sent.length > limit) {
      let cut = sent.lastIndexOf(" ", limit);
      if (cut <= limit / 2) cut = limit;
      if (cur) { out.push(cur); cur = ""; }
      out.push(sent.slice(0, cut).trim());
      sent = sent.slice(cut).trim();
    }
    if (!sent) continue;
    if (cur && cur.length + 1 + sent.length > limit) { out.push(cur); cur = sent; }
    else cur = cur ? `${cur} ${sent}` : sent;
  }
  if (cur) out.push(cur);
  return out;
}

/**
 * Split text into chunks of at most `chunkChars` on paragraph boundaries.
 * Consecutive chunks overlap by whole trailing paragraphs (up to
 * `overlapChars`); paragraphs longer than `chunkChars` are split at sentence ends.
 */
export function splitText(text: string, chunkChars = 2000, overlapChars = 200): string[] {
  if (chunkChars < 100) throw new RangeError("chunkChars must be at least 100");
  overlapChars = Math.max(0, Math.min(overlapChars, Math.floor(chunkChars / 2)));
  const pars: string[] = [];
  for (const raw of text.replace(/\r\n/g, "\n").split(/\n\s*\n/)) {
    const p = raw.trim();
    if (!p) continue;
    if (p.length > chunkChars) pars.push(...splitLong(p, chunkChars));
    else pars.push(p);
  }
  const chunks: string[] = [];
  let cur: string[] = [];
  let size = 0;
  let fresh = 0;
  for (const p of pars) {
    let add = p.length + (cur.length ? 2 : 0);
    if (cur.length && size + add > chunkChars && fresh) {
      chunks.push(cur.join("\n\n"));
      const carry: string[] = [];
      let csize = 0;
      for (let i = cur.length - 1; i >= 0; i--) {
        const q = cur[i]!;
        if (csize + q.length + 2 > overlapChars || carry.length + 1 >= cur.length) break;
        carry.unshift(q);
        csize += q.length + 2;
      }
      while (carry.length && csize + p.length + 2 > chunkChars) csize -= carry.shift()!.length + 2;
      cur = carry;
      size = Math.max(0, csize - 2);
      fresh = 0;
      add = p.length + (cur.length ? 2 : 0);
    }
    cur.push(p);
    size += add;
    fresh++;
  }
  if (cur.length && fresh) chunks.push(cur.join("\n\n"));
  return chunks;
}

// ---------------------------------------------------------------- loading

async function hashId(text: string): Promise<string> {
  const data = new TextEncoder().encode(text);
  const digest = await globalThis.crypto.subtle.digest("SHA-1", data);
  const hex = Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
  return "sha1:" + hex.slice(0, 16);
}

export async function documentFromText(
  text: string,
  opts: { title?: string | null; document?: string | null; html?: boolean | null; url?: string | null } = {},
): Promise<LoadedDocument> {
  let title = opts.title ?? null;
  if (opts.html || (opts.html == null && looksLikeHtml(text))) {
    const r = htmlToText(text);
    text = r.text;
    title = title ?? r.title;
  }
  if (title == null) {
    const m = /^\s*#\s+(.+)/.exec(text);
    if (m) title = m[1]!.trim();
  }
  return { text, title, document: opts.document ?? opts.url ?? (await hashId(text)), url: opts.url ?? null };
}

const TEXT_EXT = new Set([".txt", ".text", ".md", ".markdown", ".mdx", ".rst", ".csv", ".tsv", ".json", ".yaml",
  ".yml", ".xml", ".log", ".org", ".adoc", ".tex", ".ini", ".toml"]);
const HTML_EXT = new Set([".html", ".htm", ".xhtml"]);

/** Read a local text, Markdown or HTML file (Node only). */
export async function documentFromFile(
  path: string,
  opts: { title?: string | null; document?: string | null } = {},
): Promise<LoadedDocument> {
  const fs = await import("node:fs/promises");
  const nodePath = await import("node:path");
  const abs = nodePath.resolve(path);
  const data = new Uint8Array(await fs.readFile(abs));
  const ext = nodePath.extname(abs).toLowerCase();
  const head = new TextDecoder("latin1").decode(data.slice(0, 5));
  if (head === "%PDF-" || head.startsWith("PK\u0003\u0004") || [".pdf", ".docx", ".doc", ".odt", ".rtf"].includes(ext)) {
    throw new UnsupportedDocument(`${path}: ${BINARY_HINT}`);
  }
  if (data.slice(0, 4096).includes(0)) throw new UnsupportedDocument(`${path}: looks like a binary file; ${BINARY_HINT}`);
  const text = new TextDecoder("utf-8").decode(data);
  const html = HTML_EXT.has(ext) ? true : TEXT_EXT.has(ext) ? false : null;
  const doc = await documentFromText(text, { title: opts.title, document: opts.document ?? abs, html, url: abs });
  if (doc.title == null) doc.title = nodePath.basename(abs);
  return doc;
}

const TEXTUAL = new Set(["application/xhtml+xml", "application/json", "application/xml", "application/x-yaml",
  "application/yaml", "application/markdown"]);

/** Turn a fetched URL body into a LoadedDocument (text/*, HTML, JSON, XML only). */
export async function decodeFetched(
  url: string,
  body: Uint8Array,
  contentType: string,
  opts: { title?: string | null; document?: string | null } = {},
): Promise<LoadedDocument> {
  const ctype = (contentType || "").split(";")[0]!.trim().toLowerCase();
  const cs = /charset=([\w-]+)/i.exec(contentType || "");
  const head = new TextDecoder("latin1").decode(body.slice(0, 5));
  const textual = !ctype || ctype.startsWith("text/") || TEXTUAL.has(ctype);
  if (!textual || head === "%PDF-") {
    throw new UnsupportedDocument(`${url}: content type ${ctype || "unknown"} is not text; ${BINARY_HINT}`);
  }
  let text: string;
  try {
    text = new TextDecoder(cs ? cs[1] : "utf-8").decode(body);
  } catch {
    text = new TextDecoder("utf-8").decode(body);
  }
  const html = ctype === "text/html" || ctype === "application/xhtml+xml" ? true : ctype ? false : null;
  return documentFromText(text, { title: opts.title, document: opts.document ?? url, html, url });
}
