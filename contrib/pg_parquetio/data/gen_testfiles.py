#!/usr/bin/env python3
"""Generate the Parquet test files of pg_parquetio's typed-reader tests.

    gen_testfiles.py <output-dir>

Standard library only (written from the Apache Parquet format specification).
The files exercise what write_parquet() does not produce: dictionary, RLE,
DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY and
BYTE_STREAM_SPLIT encodings, data page v2, GZIP / ZSTD (needs the zstd
command) / LZ4 / Snappy pages, logical types (DECIMAL, TIME, TIMESTAMP units,
INT96, UUID, JSON, ENUM, FLOAT16, INTERVAL, unsigned integers), nested lists,
structs and maps, and statistics edge cases (NaN, truncated and legacy
min/max, unknown column orders, all-NULL row groups).

The output is deterministic; the committed files were produced with it.
"""
import os
import struct
import subprocess
import sys
import zlib

# ---------------------------------------------------------------- Thrift


def uvarint(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def zz(n):
    return (n << 1) ^ (n >> 63)


CT = {'bool': 1, 'byte': 3, 'i16': 4, 'i32': 5, 'i64': 6, 'double': 7,
      'bin': 8, 'list': 9, 'struct': 12}


def t_value(kind, v):
    if kind in ('i32', 'i64', 'i16'):
        return uvarint(zz(v) & ((1 << 64) - 1))
    if kind == 'byte':
        return bytes([v & 0xFF])
    if kind == 'bin':
        if isinstance(v, str):
            v = v.encode()
        return uvarint(len(v)) + v
    if kind == 'struct':
        return t_struct(v)
    if kind == 'list':
        ek, items = v
        n = len(items)
        out = bytearray()
        ect = CT[ek]
        out.append(((n if n < 15 else 15) << 4) | ect)
        if n >= 15:
            out += uvarint(n)
        for it in items:
            if ek == 'bool':
                out.append(1 if it else 2)
            else:
                out += t_value(ek, it)
        return bytes(out)
    raise ValueError(kind)


def t_struct(fields):
    """fields: list of (fid, kind, value); None values are skipped."""
    out = bytearray()
    last = 0
    for fid, kind, v in sorted((f for f in fields if f[2] is not None), key=lambda f: f[0]):
        if kind == 'bool':
            ct = 1 if v else 2
        else:
            ct = CT[kind]
        d = fid - last
        if 0 < d <= 15:
            out.append((d << 4) | ct)
        else:
            out.append(ct)
            out += uvarint(zz(fid))
        last = fid
        if kind != 'bool':
            out += t_value(kind, v)
    out.append(0)
    return bytes(out)


# ---------------------------------------------------------------- codecs

def snappy_literal(data):
    """A valid Snappy block made of literals only."""
    out = bytearray(uvarint(len(data)))
    pos = 0
    while pos < len(data):
        chunk = data[pos:pos + 65536]
        n = len(chunk) - 1
        if n < 60:
            out.append(n << 2)
        elif n < 256:
            out += bytes([60 << 2, n])
        else:
            out += bytes([61 << 2, n & 0xFF, n >> 8])
        out += chunk
        pos += len(chunk)
    return bytes(out)


def lz4_literal(data):
    """A valid LZ4 block holding a single literal-only sequence."""
    n = len(data)
    out = bytearray()
    if n < 15:
        out.append(n << 4)
    else:
        out.append(0xF0)
        n -= 15
        while n >= 255:
            out.append(255)
            n -= 255
        out.append(n)
    return bytes(out) + data


def compress(codec, data):
    if codec == 0:
        return data
    if codec == 1:
        return snappy_literal(data)
    if codec == 2:
        c = zlib.compressobj(6, zlib.DEFLATED, 31)
        return c.compress(data) + c.flush()
    if codec == 5:          # framed LZ4: BE uncompressed len, BE compressed len, block
        blk = lz4_literal(data)
        return struct.pack('>II', len(data), len(blk)) + blk
    if codec == 6:
        return subprocess.run(['zstd', '-q', '-c', '-3'], input=data,
                              stdout=subprocess.PIPE, check=True).stdout
    if codec == 7:
        return lz4_literal(data)
    raise ValueError(codec)


# ---------------------------------------------------------------- encodings

def bit_width(v):
    return v.bit_length()


def pack_bits(values, bw):
    acc = 0
    nbits = 0
    out = bytearray()
    for v in values:
        acc |= (v & ((1 << bw) - 1)) << nbits
        nbits += bw
        while nbits >= 8:
            out.append(acc & 0xFF)
            acc >>= 8
            nbits -= 8
    if nbits:
        out.append(acc & 0xFF)
    return bytes(out)


def rle_hybrid(values, bw):
    """RLE runs for repeats of 8 or more, bit-packed groups otherwise."""
    out = bytearray()
    i = 0
    n = len(values)
    pending = []

    def flush_packed():
        nonlocal pending
        while pending:
            grp = pending[:8 * 63]
            pending = pending[len(grp):]
            ng = (len(grp) + 7) // 8
            padded = grp + [0] * (ng * 8 - len(grp))
            out.extend(uvarint((ng << 1) | 1))
            out.extend(pack_bits(padded, bw))

    while i < n:
        j = i
        while j < n and values[j] == values[i]:
            j += 1
        run = j - i
        # bit-packed groups must hold multiples of 8 values except at the end
        if run >= 8 and len(pending) % 8 == 0:
            flush_packed()
            out.extend(uvarint(run << 1))
            out.extend(values[i].to_bytes((bw + 7) // 8, 'little') if bw else b'')
            i = j
        else:
            pending.append(values[i])
            i += 1
    flush_packed()
    return bytes(out)


def delta_binary_packed(values, bits=64):
    block, nmb = 128, 4
    mbsize = block // nmb
    mask = (1 << bits) - 1
    out = bytearray(uvarint(block) + uvarint(nmb) + uvarint(len(values)))
    if not values:
        out += uvarint(0)
        return bytes(out)

    def signed(v):
        v &= mask
        return v - (1 << bits) if v >> (bits - 1) else v
    out += uvarint(zz(values[0]) & ((1 << 64) - 1))
    deltas = [signed(values[k] - values[k - 1]) for k in range(1, len(values))]
    for b0 in range(0, len(deltas), block):
        blk = deltas[b0:b0 + block]
        mn = min(blk)
        out += uvarint(zz(mn) & ((1 << 64) - 1))
        rel = [(d - mn) & mask for d in blk]
        widths = []
        bodies = []
        for m in range(nmb):
            mb = rel[m * mbsize:(m + 1) * mbsize]
            if not mb:
                widths.append(0)
                bodies.append(b'')
                continue
            w = max(bit_width(v) for v in mb)
            widths.append(w)
            bodies.append(pack_bits(mb + [0] * (mbsize - len(mb)), w) if w else b'')
        out += bytes(widths)
        for b in bodies:
            out += b
    return bytes(out)


def plain(ptype, values, type_length=None):
    out = bytearray()
    if ptype == 'BOOLEAN':
        return pack_bits([1 if v else 0 for v in values], 1)
    for v in values:
        if ptype == 'INT32':
            out += struct.pack('<i', v if v < 2**31 else v - 2**32)
        elif ptype == 'INT64':
            out += struct.pack('<q', v if v < 2**63 else v - 2**64)
        elif ptype == 'INT96':
            out += v
        elif ptype == 'FLOAT':
            out += struct.pack('<f', v)
        elif ptype == 'DOUBLE':
            out += struct.pack('<d', v)
        elif ptype == 'BYTE_ARRAY':
            b = v.encode() if isinstance(v, str) else v
            out += struct.pack('<I', len(b)) + b
        elif ptype == 'FIXED_LEN_BYTE_ARRAY':
            assert len(v) == type_length
            out += v
    return bytes(out)


def encode_values(ptype, enc, values, type_length=None):
    if enc == 'PLAIN':
        return plain(ptype, values, type_length)
    if enc == 'RLE':        # booleans
        body = rle_hybrid([1 if v else 0 for v in values], 1)
        return struct.pack('<I', len(body)) + body
    if enc == 'DELTA_BINARY_PACKED':
        return delta_binary_packed(values, 32 if ptype == 'INT32' else 64)
    if enc == 'DELTA_LENGTH_BYTE_ARRAY':
        bs = [v.encode() if isinstance(v, str) else v for v in values]
        return delta_binary_packed([len(b) for b in bs], 32) + b''.join(bs)
    if enc == 'DELTA_BYTE_ARRAY':
        bs = [v.encode() if isinstance(v, str) else v for v in values]
        pre, suf = [], []
        prev = b''
        for b in bs:
            k = 0
            while k < min(len(b), len(prev)) and b[k] == prev[k]:
                k += 1
            pre.append(k)
            suf.append(b[k:])
            prev = b
        return (delta_binary_packed(pre, 32) + delta_binary_packed([len(s) for s in suf], 32)
                + b''.join(suf))
    if enc == 'BYTE_STREAM_SPLIT':
        raw = plain(ptype, values, type_length)
        k = {'FLOAT': 4, 'INT32': 4, 'DOUBLE': 8, 'INT64': 8}.get(ptype, type_length)
        n = len(values)
        return bytes(raw[i * k + j] for j in range(k) for i in range(n))
    raise ValueError(enc)


ENC = {'PLAIN': 0, 'PLAIN_DICTIONARY': 2, 'RLE': 3, 'DELTA_BINARY_PACKED': 5,
       'DELTA_LENGTH_BYTE_ARRAY': 6, 'DELTA_BYTE_ARRAY': 7, 'RLE_DICTIONARY': 8,
       'BYTE_STREAM_SPLIT': 9}
PT = {'BOOLEAN': 0, 'INT32': 1, 'INT64': 2, 'INT96': 3, 'FLOAT': 4, 'DOUBLE': 5,
      'BYTE_ARRAY': 6, 'FIXED_LEN_BYTE_ARRAY': 7}
REP = {'required': 0, 'optional': 1, 'repeated': 2}

# ---------------------------------------------------------------- schema


class Node:
    def __init__(self, name, rep='optional', ptype=None, children=None, type_length=None,
                 converted=None, logical=None, scale=None, precision=None,
                 encoding='PLAIN', dictionary=False, page_v2=False, page_rows=None,
                 stats=True, stats_override=None):
        self.name, self.rep, self.ptype = name, rep, ptype
        self.children = children or []
        self.type_length, self.converted, self.logical = type_length, converted, logical
        self.scale, self.precision = scale, precision
        self.encoding, self.dictionary, self.page_v2 = encoding, dictionary, page_v2
        self.page_rows, self.stats, self.stats_override = page_rows, stats, stats_override

    def elements(self):
        yield self
        for c in self.children:
            yield from c.elements()

    def leaves(self):
        if not self.children and self.ptype:
            yield self
        for c in self.children:
            yield from c.leaves()


def annotate(node, d=0, r=0, path=()):
    if node.rep == 'optional':
        d += 1
    elif node.rep == 'repeated':
        d += 1
        r += 1
    node.dl, node.rl, node.path = d, r, path + (node.name,)
    for c in node.children:
        annotate(c, d, r, node.path)


def shred_field(node, value, r, d, out):
    if node.rep == 'repeated':
        items = value or []
        if not items:
            for lf in node.leaves():
                out[id(lf)].append((r, d, None))
        for i, it in enumerate(items):
            shred_value(node, it, r if i == 0 else node.rl, node.dl, out)
    elif node.rep == 'optional':
        if value is None:
            for lf in node.leaves():
                out[id(lf)].append((r, d, None))
        else:
            shred_value(node, value, r, node.dl, out)
    else:
        shred_value(node, value, r, d, out)


def shred_value(node, value, r, d, out):
    # python lists for LIST / MAP groups: wrap them in the repeated child
    if node.children and isinstance(value, list):
        rep_child = node.children[0]
        if node.converted == 3:
            value = {rep_child.name: [{rep_child.children[0].name: x} for x in value]}
        else:
            value = {rep_child.name: value}
    if not node.children:
        out[id(node)].append((r, d, value))
        return
    for c in node.children:
        shred_field(c, None if value is None else value.get(c.name), r, d, out)


def schema_element(n, is_root=False):
    """SchemaElement fields of a node."""
    f = [(4, 'bin', n.name)]
    if not is_root:
        f.append((3, 'i32', REP[n.rep]))
    if n.children:
        f.append((5, 'i32', len(n.children)))
    else:
        f.append((1, 'i32', PT[n.ptype]))
        if n.type_length:
            f.append((2, 'i32', n.type_length))
    if n.converted is not None:
        f.append((6, 'i32', n.converted))
    if n.scale is not None:
        f.append((7, 'i32', n.scale))
        f.append((8, 'i32', n.precision))
    if n.logical is not None:
        f.append((10, 'struct', n.logical))
    return f


# logical type helpers (LogicalType union)
def LT(member, inner=None):
    return [(member, 'struct', inner or [])]


STRING = LT(1)
MAP = LT(2)
LIST = LT(3)
ENUM = LT(4)
DATE = LT(6)
JSON = LT(12)
UUID = LT(14)
FLOAT16 = LT(15)


def DECIMAL(p, s):
    return LT(5, [(1, 'i32', s), (2, 'i32', p)])


def UNIT(u):
    return [({'ms': 1, 'us': 2, 'ns': 3}[u], 'struct', [])]


def TIME(u, utc=False):
    return LT(7, [(1, 'bool', utc), (2, 'struct', UNIT(u))])


def TIMESTAMP(u, utc):
    return LT(8, [(1, 'bool', utc), (2, 'struct', UNIT(u))])


def INT(bits, signed):
    return LT(10, [(1, 'byte', bits), (2, 'bool', signed)])


# ---------------------------------------------------------------- writer

def sort_key(leaf, v):
    """Parquet type-defined order of a value."""
    if leaf.ptype in ('BYTE_ARRAY', 'FIXED_LEN_BYTE_ARRAY'):
        if (leaf.logical and leaf.logical[0][0] == 5) or leaf.converted == 5:
            return int.from_bytes(v, 'big', signed=True)
        return v.encode() if isinstance(v, str) else v
    return v


def stat_bytes(leaf, v):
    if leaf.ptype in ('BYTE_ARRAY',):
        return v.encode() if isinstance(v, str) else v
    if leaf.ptype == 'FIXED_LEN_BYTE_ARRAY':
        return v
    return plain(leaf.ptype, [v], leaf.type_length)


def write_file(path, schema_children, rows, codec=0, row_group_rows=None,
               column_orders=True, kv=None):
    root = Node('schema', rep='required', children=schema_children)
    for c in root.children:
        annotate(c)
    leaves = list(root.leaves())
    elements = list(root.elements())
    rgsize = row_group_rows or max(len(rows), 1)
    body = bytearray(b'PAR1')
    rg_meta = []
    for rg0 in range(0, max(len(rows), 1), rgsize):
        rgrows = rows[rg0:rg0 + rgsize]
        out = {id(lf): [] for lf in leaves}
        for row in rgrows:
            for c in root.children:
                shred_field(c, row.get(c.name), 0, 0, out)
        chunks = []
        for lf in leaves:
            entries = out[id(lf)]
            start = len(body)
            dict_off = None
            encs = set()
            dvals = None
            nonnull = [v for (r, d, v) in entries if d == lf.dl]
            if lf.dictionary:
                dvals = []
                index = {}
                for v in nonnull:
                    k = v if not isinstance(v, (bytes, bytearray)) else bytes(v)
                    if k not in index:
                        index[k] = len(dvals)
                        dvals.append(v)
                raw = plain(lf.ptype, dvals, lf.type_length)
                comp = compress(codec, raw)
                hdr = t_struct([(1, 'i32', 2), (2, 'i32', len(raw)), (3, 'i32', len(comp)),
                                (7, 'struct', [(1, 'i32', len(dvals)), (2, 'i32', 0)])])
                dict_off = len(body)
                body += hdr + comp
                encs.add(0)
            data_off = len(body)
            # pages: split entries at row boundaries
            pr = lf.page_rows or len(rgrows) or 1
            pages = []
            cur = []
            nrows_in = 0
            for e in entries:
                if e[0] == 0:
                    if nrows_in == pr:
                        pages.append(cur)
                        cur = []
                        nrows_in = 0
                    nrows_in += 1
                cur.append(e)
            if cur or not pages:
                pages.append(cur)
            for pg in pages:
                reps = [e[0] for e in pg]
                defs = [e[1] for e in pg]
                vals = [e[2] for e in pg if e[1] == lf.dl]
                if lf.dictionary:
                    idx = [index[v if not isinstance(v, (bytes, bytearray)) else bytes(v)]
                           for v in vals]
                    bw = max(bit_width(max(idx)) if idx else 0, 1)
                    venc = 'RLE_DICTIONARY' if lf.page_v2 else 'PLAIN_DICTIONARY'
                    vbytes = bytes([bw]) + rle_hybrid(idx, bw)
                else:
                    venc = lf.encoding
                    vbytes = encode_values(lf.ptype, venc, vals, lf.type_length)
                encs.add(ENC[venc])
                rl = rle_hybrid(reps, bit_width(lf.rl)) if lf.rl else b''
                dl = rle_hybrid(defs, bit_width(lf.dl)) if lf.dl else b''
                encs.add(3)
                if lf.page_v2:
                    comp = compress(codec, vbytes)
                    nrows = sum(1 for r in reps if r == 0)
                    hdr = t_struct([(1, 'i32', 3), (2, 'i32', len(rl) + len(dl) + len(vbytes)),
                                    (3, 'i32', len(rl) + len(dl) + len(comp)),
                                    (8, 'struct', [(1, 'i32', len(pg)),
                                                   (2, 'i32', len(pg) - len(vals)),
                                                   (3, 'i32', nrows), (4, 'i32', ENC[venc]),
                                                   (5, 'i32', len(dl)), (6, 'i32', len(rl)),
                                                   (7, 'bool', codec != 0)])])
                    body += hdr + rl + dl + comp
                else:
                    raw = ((struct.pack('<I', len(rl)) + rl) if lf.rl else b'') + \
                          ((struct.pack('<I', len(dl)) + dl) if lf.dl else b'') + vbytes
                    comp = compress(codec, raw)
                    hdr = t_struct([(1, 'i32', 0), (2, 'i32', len(raw)), (3, 'i32', len(comp)),
                                    (5, 'struct', [(1, 'i32', len(pg)), (2, 'i32', ENC[venc]),
                                                   (3, 'i32', 3), (4, 'i32', 3)])])
                    body += hdr + comp
            size = len(body) - start
            stats = None
            if lf.stats_override is not None:
                stats = lf.stats_override(rg0 // rgsize, nonnull, len(entries) - len(nonnull))
            elif lf.stats and lf.rl == 0:
                nulls = len(entries) - len(nonnull)
                cand = [v for v in nonnull if not (isinstance(v, float) and v != v)]
                st = [(3, 'i64', nulls)]
                if cand:
                    mn = min(cand, key=lambda v: sort_key(lf, v))
                    mx = max(cand, key=lambda v: sort_key(lf, v))
                    st += [(5, 'bin', stat_bytes(lf, mx)), (6, 'bin', stat_bytes(lf, mn))]
                stats = st
            cmeta = [(1, 'i32', PT[lf.ptype]), (2, 'list', ('i32', sorted(encs))),
                     (3, 'list', ('bin', list(lf.path))), (4, 'i32', codec),
                     (5, 'i64', len(entries)), (6, 'i64', size), (7, 'i64', size),
                     (9, 'i64', data_off), (11, 'i64', dict_off),
                     (12, 'struct', stats)]
            chunks.append([(2, 'i64', start), (3, 'struct', cmeta)])
        rg_meta.append([(1, 'list', ('struct', chunks)), (2, 'i64', 0), (3, 'i64', len(rgrows))])
        if not rows:
            break
    if column_orders is True:
        column_orders = 1
    footer = t_struct([
        (1, 'i32', 2),
        (2, 'list', ('struct', [schema_element(e, i == 0) for i, e in enumerate(elements)])),
        (3, 'i64', len(rows)),
        (4, 'list', ('struct', rg_meta)),
        (5, 'list', ('struct', [[(1, 'bin', k), (2, 'bin', v)] for k, v in kv.items()])
         if kv else None),
        (6, 'bin', 'pg_parquetio test generator'),
        (7, 'list', ('struct', [[(column_orders, 'struct', [])] for _ in leaves])
         if column_orders else None)])
    body += footer + struct.pack('<I', len(footer)) + b'PAR1'
    with open(path, 'wb') as f:
        f.write(body)


# ---------------------------------------------------------------- files

def f_encodings(d, codec, name):
    n = 300
    rows = []
    for i in range(n):
        rows.append({
            'id': i,
            'i32_dict': None if i % 7 == 0 else (i % 5) * 1000,
            'i64_delta': (i * i * 1000003 - 50000000) if i % 11 else -(2**62) + i,
            'i32_delta': (-1) ** i * i * 100000 + 7,
            's_dict': None if i % 9 == 0 else ['alpha', 'beta', 'gamma', 'déjà vu'][i % 4],
            's_dlba': 'v' * (i % 13) + str(i),
            's_dba': 'prefix/common/' + str(i // 10) + '/' + str(i),
            'f_bss': i / 4.0,
            'd_bss': None if i % 10 == 3 else -i * 1.25,
            'b_rle': None if i % 17 == 0 else (i // 20) % 2 == 0,
            'i64_bss': i * 3 - 100,
        })
    schema = [
        Node('id', 'required', 'INT32', encoding='PLAIN', page_rows=64),
        Node('i32_dict', ptype='INT32', dictionary=True, page_v2=True, page_rows=100),
        Node('i64_delta', ptype='INT64', encoding='DELTA_BINARY_PACKED', page_rows=128),
        Node('i32_delta', ptype='INT32', encoding='DELTA_BINARY_PACKED', page_v2=True),
        Node('s_dict', ptype='BYTE_ARRAY', logical=STRING, dictionary=True, page_rows=70),
        Node('s_dlba', ptype='BYTE_ARRAY', logical=STRING, encoding='DELTA_LENGTH_BYTE_ARRAY',
             page_v2=True, page_rows=90),
        Node('s_dba', ptype='BYTE_ARRAY', converted=0, encoding='DELTA_BYTE_ARRAY'),
        Node('f_bss', ptype='FLOAT', encoding='BYTE_STREAM_SPLIT'),
        Node('d_bss', ptype='DOUBLE', encoding='BYTE_STREAM_SPLIT', page_v2=True),
        Node('b_rle', ptype='BOOLEAN', encoding='RLE', page_v2=True, page_rows=50),
        Node('i64_bss', 'required', 'INT64', encoding='BYTE_STREAM_SPLIT'),
    ]
    write_file(os.path.join(d, name), schema, rows, codec=codec, row_group_rows=150)


def int96(days_since_epoch, nanos):
    return struct.pack('<qi', nanos, 2440588 + days_since_epoch)


def be(v, n):
    return v.to_bytes(n, 'big', signed=True)


def f_logical(d):
    vals = [
        # id, dec9_2(int32), dec18_4(int64), dec38_10 (FLBA 16), dec25_5 (BA)
        (1, 12345, 123456789012345678, 10**37 + 5, -(10**24) - 1),
        (2, -99, -1, -(10**30), 0),
        (3, 0, 5, 1, 123),
    ]
    rows = []
    for (i, a, b, c, e) in vals:
        rows.append({
            'id': i, 'dec9_2': a, 'dec18_4': b, 'dec38_10': be(c, 16), 'dec25_5': be(e, 11),
            'd': [0, -1, 20000][i - 1],
            'tm_ms': [0, 3600000 + 123, 86399999][i - 1],
            'tm_us': [1, 43200000000, 86399999999][i - 1],
            'tm_ns': [999, 1000, 86399999999999][i - 1],
            'ts_ms_utc': [0, -1, 1700000000123][i - 1],
            'ts_us_local': [1, -86400000000 - 1, 1700000000123456][i - 1],
            'ts_ns_utc': [1500, -1500, 1700000000123456789][i - 1],
            'ts_legacy': [0, 1000, -1000][i - 1],
            'ts96': int96([0, -1, 19000][i - 1], [0, 1500, 3600 * 10**9 + 7000][i - 1]),
            'u': bytes(range(i, i + 16)),
            'j': ['{"a": [1, 2, {"b": null}]}', '[]', '"x"'][i - 1],
            'en': ['RED', 'GREEN', 'BLUE'][i - 1],
            'h': [b'\x00\x3c', b'\x00\xc0', b'\x00\x7c'][i - 1],      # 1.0, -2.0, inf
            'iv': struct.pack('<III', [1, 0, 14][i - 1], [2, 30, 0][i - 1], [3000, 0, 1][i - 1]),
            'u8': [0, 255, 128][i - 1],
            'u16': [65535, 1, 0][i - 1],
            'u32': [4294967295, 2147483648, 7][i - 1],
            'u64': [18446744073709551615, 9223372036854775808, 0][i - 1],
            'i8': [-128, 127, 0][i - 1],
            'raw': [b'\x00\xff', b'', b'abc'][i - 1],
            'fixed': [b'ab', b'\x00\x01', b'zz'][i - 1],
        })
    rows.append({'id': 4})          # all NULL
    schema = [
        Node('id', 'required', 'INT32'),
        Node('dec9_2', ptype='INT32', logical=DECIMAL(9, 2)),
        Node('dec18_4', ptype='INT64', converted=5, scale=4, precision=18),
        Node('dec38_10', ptype='FIXED_LEN_BYTE_ARRAY', type_length=16, logical=DECIMAL(38, 10)),
        Node('dec25_5', ptype='BYTE_ARRAY', logical=DECIMAL(25, 5)),
        Node('d', ptype='INT32', logical=DATE),
        Node('tm_ms', ptype='INT32', logical=TIME('ms')),
        Node('tm_us', ptype='INT64', logical=TIME('us')),
        Node('tm_ns', ptype='INT64', logical=TIME('ns')),
        Node('ts_ms_utc', ptype='INT64', logical=TIMESTAMP('ms', True)),
        Node('ts_us_local', ptype='INT64', logical=TIMESTAMP('us', False)),
        Node('ts_ns_utc', ptype='INT64', logical=TIMESTAMP('ns', True)),
        Node('ts_legacy', ptype='INT64', converted=9),
        Node('ts96', ptype='INT96'),
        Node('u', ptype='FIXED_LEN_BYTE_ARRAY', type_length=16, logical=UUID),
        Node('j', ptype='BYTE_ARRAY', logical=JSON),
        Node('en', ptype='BYTE_ARRAY', logical=ENUM),
        Node('h', ptype='FIXED_LEN_BYTE_ARRAY', type_length=2, logical=FLOAT16),
        Node('iv', ptype='FIXED_LEN_BYTE_ARRAY', type_length=12, converted=21),
        Node('u8', ptype='INT32', logical=INT(8, False)),
        Node('u16', ptype='INT32', converted=12),
        Node('u32', ptype='INT32', logical=INT(32, False)),
        Node('u64', ptype='INT64', logical=INT(64, False)),
        Node('i8', ptype='INT32', converted=15),
        Node('raw', ptype='BYTE_ARRAY'),
        Node('fixed', ptype='FIXED_LEN_BYTE_ARRAY', type_length=2),
    ]
    write_file(os.path.join(d, 'logical.parquet'), schema, rows, codec=2)


def f_nested(d, codec, name):
    rows = [
        {'id': 1, 'ints': [1, 2, 3], 'legacy': [10, 20], 'st': {'a': 1, 'b': 'x'},
         'pts': [{'x': 1, 'tags': ['p', 'q']}, {'x': 2, 'tags': []}],
         'm': [{'key': 'k1', 'value': 1}, {'key': 'k2', 'value': None}],
         'mat': [[1, 2], [], None, [3]], 'strs': ['a', None, 'c']},
        {'id': 2, 'ints': [], 'legacy': [], 'st': None, 'pts': [], 'm': [],
         'mat': [], 'strs': []},
        {'id': 3, 'ints': None, 'legacy': [7], 'st': {'a': None, 'b': None}, 'pts': None,
         'm': None, 'mat': None, 'strs': None},
        {'id': 4, 'ints': [None, 5], 'legacy': [], 'st': {'a': 4, 'b': 'y'},
         'pts': [{'x': None, 'tags': None}], 'm': [{'key': 'z', 'value': 26}],
         'mat': [[None]], 'strs': ['déjà']},
    ]
    for i in range(5, 41):
        rows.append({'id': i, 'ints': list(range(i % 4)), 'legacy': [i], 'st': {'a': i, 'b': 'r'},
                     'pts': [], 'm': [], 'mat': [], 'strs': ['s' * (i % 3)]})

    def LISTOF(name, elem, rep='optional', **kw):
        return Node(name, rep, children=[Node('list', 'repeated', children=[elem])],
                    logical=LIST, converted=3, **kw)
    schema = [
        Node('id', 'required', 'INT32'),
        LISTOF('ints', Node('element', 'optional', 'INT32', page_rows=10)),
        Node('legacy', 'repeated', 'INT32'),
        Node('st', 'optional', children=[Node('a', ptype='INT64'),
                                         Node('b', ptype='BYTE_ARRAY', logical=STRING)]),
        LISTOF('pts', Node('element', 'optional', children=[
            Node('x', ptype='INT32'),
            LISTOF('tags', Node('element', 'optional', 'BYTE_ARRAY', logical=STRING))])),
        Node('m', 'optional', logical=MAP, converted=1, children=[
            Node('key_value', 'repeated', children=[
                Node('key', 'required', 'BYTE_ARRAY', logical=STRING),
                Node('value', 'optional', 'INT32')])]),
        LISTOF('mat', LISTOF('element', Node('element', 'optional', 'INT64'))),
        LISTOF('strs', Node('element', 'optional', 'BYTE_ARRAY', logical=STRING,
                            dictionary=True, page_rows=7)),
    ]
    write_file(os.path.join(d, name), schema, rows, codec=codec, row_group_rows=25)


def f_stats(d):
    """Row groups of 10 rows whose statistics test the skipping logic."""
    rows = []
    for i in range(40):
        g = i // 10
        rows.append({
            'id': i,
            # group 1 holds NaN, which the statistics do not cover
            'dbl': float('nan') if (g == 1 and i % 2) else float(i),
            # truncated string statistics (lower/upper bounds, not values)
            's': ['apple', 'apricot', 'banana', 'cherry'][g] + str(i % 10),
            # legacy statistics with a wrong (signed) order: must be ignored
            'legacy_s': ['a', 'é', 'z', 'b'][g] + str(i),
            # unsigned 32-bit integers above 2^31
            'u': 4000000000 + i if g == 2 else i,
            # group 3 is all NULL
            'n': None if g == 3 else i,
            # no statistics at all
            'nostat': i * 2,
            'dec': i * 125,
            'flag': g % 2 == 0,
        })

    def trunc_stats(rg, vals, nulls):
        mn = min(v.encode() for v in vals)
        mx = max(v.encode() for v in vals)
        mn = mn[:3]                                 # truncated min: a prefix
        mx = mx[:3][:-1] + bytes([mx[2] + 1])       # truncated max: rounded up
        return [(3, 'i64', nulls), (5, 'bin', mx), (6, 'bin', mn),
                (7, 'bool', False), (8, 'bool', False)]

    def legacy_wrong(rg, vals, nulls):
        # signed byte order makes 'é' (0xC3...) the minimum; legacy fields only
        return [(1, 'bin', b'zzz'), (2, 'bin', b'zzz'), (3, 'i64', nulls)]

    schema = [
        Node('id', 'required', 'INT32'),
        Node('dbl', 'required', 'DOUBLE'),
        Node('s', 'required', 'BYTE_ARRAY', logical=STRING, stats_override=trunc_stats),
        Node('legacy_s', 'required', 'BYTE_ARRAY', logical=STRING, stats_override=legacy_wrong),
        Node('u', 'required', 'INT32', logical=INT(32, False)),
        Node('n', 'optional', 'INT64'),
        Node('nostat', 'required', 'INT64', stats=False),
        Node('dec', 'required', 'INT32', logical=DECIMAL(9, 2)),
        Node('flag', 'required', 'BOOLEAN'),
    ]
    write_file(os.path.join(d, 'stats.parquet'), schema, rows, codec=0, row_group_rows=10)
    # same data, column order unknown for every column: statistics unusable
    schema2 = [Node('id', 'required', 'INT32', stats_override=lambda rg, v, n: [
        (3, 'i64', 0), (5, 'bin', plain('INT32', [-1])), (6, 'bin', plain('INT32', [-1]))])]
    write_file(os.path.join(d, 'unknown_order.parquet'), schema2, [{'id': i} for i in range(5)],
               column_orders=9)


def main():
    d = sys.argv[1]
    os.makedirs(d, exist_ok=True)
    f_encodings(d, 6, 'encodings_zstd.parquet')
    f_encodings(d, 5, 'encodings_lz4.parquet')
    f_logical(d)
    f_nested(d, 1, 'nested_snappy.parquet')
    f_nested(d, 7, 'nested_lz4raw.parquet')
    f_stats(d)


if __name__ == '__main__':
    main()
