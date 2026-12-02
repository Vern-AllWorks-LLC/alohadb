#!/usr/bin/env python3
"""Long-term conversational memory benchmark for pg_agentmem.

Loads multi-session chat histories from a public long-memory QA dataset
into pg_agentmem (one user per conversation / per question haystack), then
asks every question through agentmem_recall() and scores the retrieved
memories against the dataset's evidence labels.

Modes
  retrieval  (default, no LLM, no cost) recall@k / hit@k of the evidence
             turns and evidence sessions, recall latency, ingest throughput.
  e2e        additionally answers each question with an LLM from the
             recalled memories and has an LLM judge grade the answer.  Uses
             pg_llm_complete() (pg_nl2sql), i.e. the endpoint, key and model
             configured in the database (pg_nl2sql.*).  COSTS MONEY.

Datasets (see README.md for sources and licences)
  locomo        the 10-conversation long-conversation QA set (JSON file)
  longmemeval   the long-term memory QA set (longmemeval_s / _m / _oracle
                JSON; read as a stream, so --limit N only reads the first N
                questions of a large file or URL)

Ingest paths
  extractor  agentmem_ingest() per session with a deterministic extractor
             (bench_turn_extractor) that keeps every turn as one memory:
             exercises the ingest path without an LLM.
  remember   agentmem_remember() per turn.
  llm        agentmem_ingest() with the default LLM extractor (pg_nl2sql;
             COSTS MONEY; memories are then facts, not turns, so turn-level
             recall is measured by content overlap and is approximate).

Embedders
  none   no vectors: keyword + graph + recency + importance signals only.
  hash   bench_hash_embed(): deterministic feature-hashing of stemmed
         lexemes into 512 dimensions (no model, no cost).  A lexical
         baseline, NOT a semantic embedding model.
  http   an HTTP embeddings endpoint in the common POST /v1/embeddings
         format (--embed-url, --embed-model, key in $BENCH_EMBED_KEY), e.g.
         a local embedding server; vectors are computed client-side
         (ingest=remember only).

Needs psycopg 3 (pip install "psycopg[binary]").
"""
import argparse
import datetime as dt
import json
import os
import re
import statistics
import sys
import time
import urllib.request

import psycopg

# --------------------------------------------------------------------------
# dataset readers: yield conversations
#   {"id", "sessions": [{"id", "date", "turns": [{"id", "text"}]}],
#    "questions": [{"id", "question", "answer", "category", "date",
#                   "evidence_turns": set, "evidence_sessions": set}]}
# --------------------------------------------------------------------------

def open_stream(src):
    if re.match(r'^https?://', src):
        req = urllib.request.Request(src, headers={'User-Agent': 'agentmem-bench'})
        return urllib.request.urlopen(req, timeout=120)
    return open(src, 'rb')


def iter_json_array(src, chunk=1 << 20):
    """Yield the elements of a top-level JSON array without reading it all."""
    dec = json.JSONDecoder()
    buf, pos, started, raw = '', 0, False, b''
    with open_stream(src) as f:
        while True:
            data = f.read(chunk)
            raw += data
            try:
                text, raw = raw.decode('utf-8'), b''
            except UnicodeDecodeError as e:         # a multi-byte character was split
                text, raw = raw[:e.start].decode('utf-8'), raw[e.start:]
            buf, pos = buf[pos:] + text, 0
            while True:
                while pos < len(buf) and buf[pos] in ' \t\r\n,':
                    pos += 1
                if pos >= len(buf):
                    break
                if not started:
                    if buf[pos] != '[':
                        raise ValueError('expected a JSON array')
                    started, pos = True, pos + 1
                    continue
                if buf[pos] == ']':
                    return
                try:
                    obj, pos = dec.raw_decode(buf, pos)
                except json.JSONDecodeError:
                    break                           # incomplete element: read more
                yield obj
            if not data:
                raise ValueError('truncated JSON array')


def parse_locomo_date(s):
    # "1:56 pm on 8 May, 2023"
    try:
        return dt.datetime.strptime(s.strip(), '%I:%M %p on %d %B, %Y').replace(tzinfo=dt.timezone.utc)
    except (ValueError, AttributeError):
        return None


def read_locomo(path, limit, include_adversarial):
    with open_stream(path) as f:
        data = json.load(f)
    for conv in data[:limit or None]:
        c = conv['conversation']
        sessions = []
        n = 1
        while f'session_{n}' in c:
            turns = []
            for t in c[f'session_{n}']:
                text = f"{t['speaker']}: {t.get('text', '')}"
                if t.get('blip_caption'):
                    text += f" [shares an image: {t['blip_caption']}]"
                turns.append({'id': t['dia_id'], 'text': text})
            sessions.append({'id': f'D{n}', 'date': parse_locomo_date(c.get(f'session_{n}_date_time')),
                             'turns': turns})
            n += 1
        questions = []
        for i, q in enumerate(conv['qa']):
            cat = q.get('category')
            if cat == 5 and not include_adversarial:
                continue
            ev = set()
            for e in q.get('evidence', []):
                for m in re.finditer(r'D(\d+):(\d+)', str(e)):
                    ev.add(f'D{m.group(1)}:{m.group(2)}')
            if not ev:
                continue
            questions.append({'id': f"{conv['sample_id']}-q{i}", 'question': q['question'],
                              'answer': str(q.get('answer', q.get('adversarial_answer', ''))),
                              'category': f'cat{cat}', 'date': None,
                              'evidence_turns': ev,
                              'evidence_sessions': {e.split(':')[0] for e in ev}})
        yield {'id': conv['sample_id'], 'sessions': sessions, 'questions': questions}


def parse_lme_date(s):
    # "2023/05/20 (Sat) 02:21"
    try:
        return dt.datetime.strptime(re.sub(r'\s*\(\w+\)\s*', ' ', s).strip(),
                                    '%Y/%m/%d %H:%M').replace(tzinfo=dt.timezone.utc)
    except (ValueError, AttributeError):
        return None


def read_longmemeval(path, limit, include_abstention):
    n = 0
    for q in iter_json_array(path):
        if q['question_id'].endswith('_abs') and not include_abstention:
            continue
        sessions, ev_turns = [], set()
        for sid, date, sess in zip(q['haystack_session_ids'], q['haystack_dates'], q['haystack_sessions']):
            turns = []
            for i, t in enumerate(sess):
                tid = f'{sid}:{i}'
                turns.append({'id': tid, 'text': f"{t['role']}: {t['content']}"})
                if t.get('has_answer'):
                    ev_turns.add(tid)
            sessions.append({'id': sid, 'date': parse_lme_date(date), 'turns': turns})
        ev_sessions = set(q.get('answer_session_ids') or [])
        if not ev_sessions:
            continue
        yield {'id': q['question_id'], 'sessions': sessions,
               'questions': [{'id': q['question_id'], 'question': q['question'], 'answer': str(q['answer']),
                              'category': q.get('question_type', ''), 'date': parse_lme_date(q.get('question_date')),
                              'evidence_turns': ev_turns, 'evidence_sessions': ev_sessions}]}
        n += 1
        if limit and n >= limit:
            return

# --------------------------------------------------------------------------
# database setup
# --------------------------------------------------------------------------

SETUP_SQL = r"""
CREATE EXTENSION IF NOT EXISTS pg_agentmem CASCADE;
CREATE SCHEMA IF NOT EXISTS bench;

-- Deterministic extractor for agentmem_ingest(): every non-empty input line
-- becomes one 'add' action (one memory per conversation turn).  Proper nouns
-- (capitalized words that do not start a sentence) become entities, which
-- feeds the graph signal without an NLP model.  The speaker is not an
-- entity: nearly every question names one, so it would match half the turns.
CREATE OR REPLACE FUNCTION bench.bench_turn_extractor(input text, context jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE AS $f$
  SELECT jsonb_build_object(
    'memories', COALESCE(jsonb_agg(jsonb_build_object(
        'action', 'add', 'id', 0, 'content', l, 'kind', 'turn', 'importance', 0.5,
        'entities', (SELECT COALESCE(jsonb_agg(DISTINCT jsonb_build_object('name', e, 'kind', 'name')), '[]')
                       FROM (SELECT m[1] AS e FROM regexp_matches(l, '[a-z,;] ([A-Z][a-z]{2,})', 'g') AS m) x),
        'reason', 'turn') ORDER BY n), '[]'),
    'relations', '[]'::jsonb)
  FROM regexp_split_to_table(input, E'\n') WITH ORDINALITY AS t(l, n)
  WHERE btrim(l) <> '' $f$;

-- No-cost lexical "embedding": feature hashing of the english-stemmed
-- lexemes (stop words removed), log term frequency, signed buckets,
-- L2-normalized, 512 dimensions.  Not a semantic model.
CREATE OR REPLACE FUNCTION bench.bench_hash_embed(t text)
RETURNS vector LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $f$
  WITH lx AS (
    SELECT lexeme, 1 + ln(cardinality(positions)) AS w
      FROM unnest(to_tsvector('english', coalesce(t, '')))
  ), b AS (
    SELECT (abs(hashtext(lexeme)) % 512) AS i,
           sum(CASE WHEN hashtext('s' || lexeme) & 1 = 0 THEN w ELSE -w END) AS v
      FROM lx GROUP BY 1
  ), n AS (SELECT sqrt(sum(v * v)) AS norm FROM b)
  SELECT (SELECT array_agg(CASE WHEN n.norm > 0 THEN coalesce(b.v, 0) / n.norm
                                WHEN g.i = 0 THEN 1 ELSE 0 END ORDER BY g.i)::real[]
            FROM generate_series(0, 511) g(i) LEFT JOIN b ON b.i = g.i)::vector
    FROM n $f$;
"""


def setup_db(conn, args):
    with conn.cursor() as cur:
        cur.execute(SETUP_SQL)
        if args.reset:
            cur.execute("TRUNCATE agentmem_memories, agentmem_entities CASCADE")
        if args.embedder == 'hash':
            cur.execute("CREATE EXTENSION IF NOT EXISTS pg_embeddings CASCADE")
            cur.execute("SELECT 1 FROM embedding_model WHERE name = 'bench_hash' AND version = 'v1'")
            if cur.fetchone() is None:
                cur.execute("SELECT embedding_model_register('bench_hash', 'v1', 512, 'cosine', "
                            "'bench.bench_hash_embed(text)')")
            cur.execute("SELECT agentmem_configure(embedding_model => 'bench_hash@v1')")
        else:
            cur.execute("SELECT agentmem_configure(embedding_model => '')")
        if args.ingest == 'extractor':
            cur.execute("SELECT agentmem_configure(extractor => 'bench.bench_turn_extractor')")
        elif args.ingest == 'llm':
            cur.execute("SELECT agentmem_configure(extractor => '')")
    conn.commit()

# --------------------------------------------------------------------------
# client-side embeddings (http)
# --------------------------------------------------------------------------

def http_embed(args, texts):
    body = json.dumps({'model': args.embed_model, 'input': texts}).encode()
    req = urllib.request.Request(args.embed_url, data=body, headers={
        'Content-Type': 'application/json',
        **({'Authorization': 'Bearer ' + os.environ['BENCH_EMBED_KEY']} if os.environ.get('BENCH_EMBED_KEY') else {})})
    with urllib.request.urlopen(req, timeout=120) as r:
        out = json.load(r)
    return ['[' + ','.join(map(str, d['embedding'])) + ']' for d in sorted(out['data'], key=lambda d: d['index'])]

# --------------------------------------------------------------------------
# ingest
# --------------------------------------------------------------------------

def one_line(s):
    return re.sub(r'\s+', ' ', s).strip()


def ingest_conversation(conn, args, conv, mem2turns):
    """Load one conversation; fill mem2turns[memory_id] -> set of turn ids."""
    user = conv['id']
    nturns = 0
    with conn.cursor() as cur:
        for s in conv['sessions']:
            turns = [(t['id'], one_line(t['text'])) for t in s['turns']]
            turns = [(i, x) for i, x in turns if x]
            if not turns:
                continue
            src = json.dumps({'session': s['id']})
            if args.ingest in ('extractor', 'llm'):
                for off in range(0, len(turns), 200):           # ingest applies <= 200 actions per call
                    part = turns[off:off + 200]
                    cur.execute("SELECT action, memory_id, content FROM agentmem_ingest("
                                "input => %s, tenant_id => %s, user_id => %s, session_id => %s, "
                                "source => %s::jsonb, observed_at => %s, k_existing => %s)",
                                ('\n'.join(x for _, x in part), args.tenant, user, s['id'], src,
                                 s['date'], args.k_existing))
                    rows = [r for r in cur.fetchall() if r[1] is not None and r[0] not in ('link', 'unlink')]
                    if args.ingest == 'extractor':
                        if len(rows) != len(part):
                            raise RuntimeError(f'ingest returned {len(rows)} rows for {len(part)} turns')
                        for (tid, _), (_, mid, _) in zip(part, rows):
                            mem2turns.setdefault(mid, set()).add(tid)
                    else:   # llm facts: attribute a memory to the turns sharing most words with it
                        for _, mid, content in rows:
                            mem2turns.setdefault(mid, set()).update(best_turns(content, part))
            else:
                vecs = [None] * len(turns)
                if args.embedder == 'http':
                    vecs = []
                    for off in range(0, len(turns), 64):
                        vecs += http_embed(args, [x for _, x in turns[off:off + 64]])
                for (tid, x), v in zip(turns, vecs):
                    cur.execute("SELECT agentmem_remember(tenant_id => %s, user_id => %s, session_id => %s, "
                                "content => %s, kind => 'turn', source => %s::jsonb, observed_at => %s, "
                                "embedding => %s::vector)",
                                (args.tenant, user, s['id'], x, src, s['date'], v))
                    mem2turns.setdefault(cur.fetchone()[0], set()).add(tid)
            nturns += len(turns)
            conn.commit()
    return nturns


def words(s):
    return set(re.findall(r'[a-z0-9]{3,}', s.lower()))


def best_turns(content, part):
    w = words(content)
    scored = sorted(((len(w & words(x)), tid) for tid, x in part), reverse=True)
    return {tid for sc, tid in scored[:1] if sc > 0}

# --------------------------------------------------------------------------
# recall + scoring
# --------------------------------------------------------------------------

PRESETS = {
    'hybrid':   None,                                                   # agentmem_default_weights()
    'keyword':  {'semantic': 0, 'graph': 0, 'recency': 0, 'importance': 0},
    'semantic': {'keyword': 0, 'graph': 0, 'recency': 0, 'importance': 0},
    'no_graph': {'graph': 0},
    'no_recency': {'recency': 0, 'importance': 0},
}


def recall(conn, args, conv, q, weights, qvec):
    t0 = time.perf_counter()
    with conn.cursor() as cur:
        cur.execute("SELECT id, content, valid_from FROM agentmem_recall(tenant_id => %s, user_id => %s, query => %s, "
                    "query_embedding => %s::vector, k => %s, as_of => COALESCE(%s, now()), "
                    "weights => %s::jsonb, read_only => true)",
                    (args.tenant, conv['id'], q['question'], qvec, max(args.k), q['date'],
                     json.dumps(weights) if weights else None))
        rows = cur.fetchall()
    conn.rollback()
    return rows, (time.perf_counter() - t0) * 1000


def score(rows, mem2turns, q, ks):
    out = {}
    for k in ks:
        turns = set()
        for mid, _, _ in rows[:k]:
            turns |= mem2turns.get(mid, set())
        sess = {t.rsplit(':', 1)[0] for t in turns}
        et, es = q['evidence_turns'], q['evidence_sessions']
        if et:
            out[f'turn_recall@{k}'] = len(et & turns) / len(et)
            out[f'turn_hit@{k}'] = float(bool(et & turns))
        out[f'session_recall@{k}'] = len(es & sess) / len(es)
        out[f'session_hit@{k}'] = float(bool(es & sess))
    return out

# --------------------------------------------------------------------------
# end-to-end (LLM answerer + judge) -- costs money, off by default
# --------------------------------------------------------------------------

ANSWER_SYSTEM = ("You answer questions about a user's past conversations using only the memories given. "
                 "Each memory has the date it was said. Answer briefly. If the memories do not contain "
                 "the answer, say you don't know.")
JUDGE_SYSTEM = ("You grade answers. Given a question, the gold answer and a candidate answer, decide "
                "whether the candidate is correct: it must convey the same information as the gold answer "
                "(paraphrases, equivalent dates and extra harmless detail are fine).")
JUDGE_SCHEMA = {"type": "object", "properties": {"correct": {"type": "boolean"}},
                "required": ["correct"], "additionalProperties": False}


def e2e(conn, args, q, rows):
    ctx = '\n'.join(f"[{vf:%Y-%m-%d}] {c}" for _, c, vf in rows[:args.answer_k])
    prompt = (f"Memories:\n{ctx}\n\n" + (f"Today is {q['date']:%Y-%m-%d}.\n" if q['date'] else '')
              + f"Question: {q['question']}\nAnswer:")
    with conn.cursor() as cur:
        cur.execute("SELECT pg_llm_complete(%s, system => %s, max_tokens => 300, model => %s)",
                    (prompt, ANSWER_SYSTEM, args.llm_model))
        ans = cur.fetchone()[0]
        cur.execute("SELECT pg_llm_complete(%s, system => %s, max_tokens => 100, model => %s, json_schema => %s::jsonb)",
                    (f"Question: {q['question']}\nGold answer: {q['answer']}\nCandidate answer: {ans}",
                     JUDGE_SYSTEM, args.judge_model or args.llm_model, json.dumps(JUDGE_SCHEMA)))
        verdict = json.loads(cur.fetchone()[0])
    conn.commit()
    return ans, bool(verdict.get('correct'))

# --------------------------------------------------------------------------


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p / 100 * (len(xs) - 1))))] if xs else float('nan')


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--dsn', default=os.environ.get('BENCH_DSN', 'dbname=postgres'))
    ap.add_argument('--dataset', choices=['locomo', 'longmemeval'], required=True)
    ap.add_argument('--data', required=True, help='dataset JSON file or URL')
    ap.add_argument('--limit', type=int, default=0, help='conversations (locomo) / questions (longmemeval); 0 = all')
    ap.add_argument('--include-adversarial', action='store_true', help='locomo: keep category 5 questions')
    ap.add_argument('--include-abstention', action='store_true', help='longmemeval: keep *_abs questions')
    ap.add_argument('--ingest', choices=['extractor', 'remember', 'llm'], default='extractor')
    ap.add_argument('--embedder', choices=['none', 'hash', 'http'], default='hash')
    ap.add_argument('--embed-url', default='http://127.0.0.1:8080/v1/embeddings')
    ap.add_argument('--embed-model', default='')
    ap.add_argument('--k', type=lambda s: [int(x) for x in s.split(',')], default=[5, 10, 20])
    ap.add_argument('--k-existing', type=int, default=0, help='agentmem_ingest k_existing (extractor ignores it)')
    ap.add_argument('--presets', default='hybrid', help='comma list of weight presets: ' + ','.join(PRESETS))
    ap.add_argument('--tenant', default='bench')
    ap.add_argument('--reset', action='store_true', help='TRUNCATE the memory tables first')
    ap.add_argument('--skip-ingest', action='store_true', help='reuse memories loaded by an earlier run (same db)')
    ap.add_argument('--mode', choices=['retrieval', 'e2e'], default='retrieval')
    ap.add_argument('--llm-model', default=None, help='e2e: answer model (default: pg_nl2sql.model)')
    ap.add_argument('--judge-model', default=None)
    ap.add_argument('--answer-k', type=int, default=10, help='e2e: memories given to the answerer')
    ap.add_argument('--out', help='write the JSON result here')
    args = ap.parse_args()
    if args.embedder == 'http' and args.ingest != 'remember':
        ap.error('--embedder http needs --ingest remember (vectors are computed client-side)')
    if args.skip_ingest and args.reset:
        ap.error('--skip-ingest and --reset exclude each other')

    reader = (read_locomo(args.data, args.limit, args.include_adversarial) if args.dataset == 'locomo'
              else read_longmemeval(args.data, args.limit, args.include_abstention))
    conn = psycopg.connect(args.dsn)
    setup_db(conn, args)
    presets = [p.strip() for p in args.presets.split(',')]

    mapfile = (args.out or 'agentmem_bench') + '.memmap.json'
    convs, mem2turns = [], {}
    if args.skip_ingest:
        mem2turns = {int(k): set(v) for k, v in json.load(open(mapfile)).items()}
    ingest_s, nturns = 0.0, 0
    for conv in reader:
        convs.append(conv)
        if not args.skip_ingest:
            t0 = time.perf_counter()
            nturns += ingest_conversation(conn, args, conv, mem2turns)
            ingest_s += time.perf_counter() - t0
            print(f"ingested {conv['id']}: {sum(len(s['turns']) for s in conv['sessions'])} turns, "
                  f"{len(conv['questions'])} questions", file=sys.stderr)
    if not args.skip_ingest and args.out:
        json.dump({k: sorted(v) for k, v in mem2turns.items()}, open(mapfile, 'w'))

    with conn.cursor() as cur:
        cur.execute("ANALYZE agentmem_memories")
        cur.execute("SELECT count(*), pg_total_relation_size('agentmem_memories') FROM agentmem_memories")
        nmem, memsize = cur.fetchone()
    conn.commit()

    result = {'dataset': args.dataset, 'data': args.data, 'limit': args.limit, 'ingest': args.ingest,
              'embedder': args.embedder, 'k': args.k, 'conversations': len(convs),
              'questions': sum(len(c['questions']) for c in convs), 'turns_ingested': nturns,
              'memories': nmem, 'memory_table_bytes': memsize,
              'ingest_seconds': round(ingest_s, 2),
              'ingest_turns_per_s': round(nturns / ingest_s, 1) if ingest_s else None,
              'presets': {}}
    for preset in presets:
        weights = PRESETS[preset]
        per_q, lat, by_cat, judged = [], [], {}, []
        for conv in convs:
            for q in conv['questions']:
                qvec = http_embed(args, [q['question']])[0] if args.embedder == 'http' else None
                rows, ms = recall(conn, args, conv, q, weights, qvec)
                lat.append(ms)
                sc = score(rows, mem2turns, q, args.k)
                per_q.append(sc)
                by_cat.setdefault(q['category'], []).append(sc)
                if args.mode == 'e2e':
                    ans, ok = e2e(conn, args, q, rows)
                    judged.append(ok)
                    sc['correct'] = float(ok)

        def avg(lst):
            keys = sorted({k for d in lst for k in d})
            return {k: round(statistics.mean(d[k] for d in lst if k in d), 4) for k in keys}
        result['presets'][preset] = {
            'weights': weights, 'overall': avg(per_q),
            'by_category': {c: dict(n=len(v), **avg(v)) for c, v in sorted(by_cat.items())},
            'recall_ms_p50': round(pct(lat, 50), 2), 'recall_ms_p95': round(pct(lat, 95), 2),
            'accuracy': round(statistics.mean(judged), 4) if judged else None}
        print(f"[{preset}] {json.dumps(result['presets'][preset]['overall'])} "
              f"p50={result['presets'][preset]['recall_ms_p50']}ms", file=sys.stderr)
    conn.close()
    text = json.dumps(result, indent=2)
    if args.out:
        with open(args.out, 'w') as f:
            f.write(text + '\n')
    print(text)


if __name__ == '__main__':
    main()
