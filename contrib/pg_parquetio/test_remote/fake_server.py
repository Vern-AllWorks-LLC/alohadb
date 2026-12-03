#!/usr/bin/env python3
"""Local fake for pg_parquetio's remote-read tests (standard library only).

    fake_server.py <port> <root-dir> [--access-key K --secret-key S]

Serves files below root-dir in two flavours:

  * plain HTTP:  GET/HEAD /http/<path>  with Range support (bytes=a-b, a-,
    -n), ETag and Last-Modified;
  * S3-compatible, path style:  GET/HEAD /<bucket>/<key> and
    GET /<bucket>?list-type=2&prefix=... (ListObjectsV2, paginated by
    max-keys, default 2 to exercise continuation tokens).  The bucket is a
    top-level directory of root-dir.  With --access-key/--secret-key every
    S3 request must carry a valid AWS Signature Version 4 Authorization
    header (checked here independently of the client), otherwise 403
    SignatureDoesNotMatch / AccessDenied.

Test hooks:
  GET /__stats             JSON {"requests": n, "bytes": n, "ranges": [...]}
  GET /__reset             zero the counters
  GET /__mode?m=<mode>     norange (ignore Range headers), hang (sleep 60 s
                           before answering), redirect (302 everything),
                           normal
"""
import datetime
import email.utils
import hashlib
import hmac
import json
import os
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from xml.sax.saxutils import escape

PORT = int(sys.argv[1])
ROOT = os.path.abspath(sys.argv[2])
AK = SK = None
if '--access-key' in sys.argv:
    AK = sys.argv[sys.argv.index('--access-key') + 1]
    SK = sys.argv[sys.argv.index('--secret-key') + 1]

lock = threading.Lock()
stats = {'requests': 0, 'bytes': 0, 'ranges': [], 'methods': []}
mode = {'m': 'normal'}


def uri_encode(s, keep_slash):
    safe = '-_.~' + ('/' if keep_slash else '')
    return urllib.parse.quote(s, safe=safe)


def check_sigv4(h):
    """Verify the request's SigV4 signature; returns an error code or None."""
    auth = h.headers.get('Authorization', '')
    if not auth.startswith('AWS4-HMAC-SHA256 '):
        return 'AccessDenied'
    parts = dict(p.strip().split('=', 1) for p in auth[len('AWS4-HMAC-SHA256 '):].split(','))
    cred = parts['Credential'].split('/')
    ak, date, region, service = cred[0], cred[1], cred[2], cred[3]
    if ak != AK:
        return 'InvalidAccessKeyId'
    signed = parts['SignedHeaders'].split(';')
    u = urllib.parse.urlsplit(h.path)
    q = urllib.parse.parse_qsl(u.query, keep_blank_values=True)
    cq = '&'.join(f'{uri_encode(k, False)}={uri_encode(v, False)}' for k, v in sorted(q))
    # the path arrives percent-encoded; canonical form re-encodes the decoded path
    cpath = uri_encode(urllib.parse.unquote(u.path), True)
    ch = ''.join(f'{n}:{h.headers.get(n, "").strip()}\n' for n in signed)
    creq = '\n'.join([h.command, cpath, cq, ch, ';'.join(signed),
                      h.headers.get('x-amz-content-sha256', '')])
    amzdate = h.headers.get('x-amz-date', '')
    sts = '\n'.join(['AWS4-HMAC-SHA256', amzdate, f'{date}/{region}/{service}/aws4_request',
                     hashlib.sha256(creq.encode()).hexdigest()])

    def sign(k, m):
        return hmac.new(k, m.encode(), hashlib.sha256).digest()
    k = sign(('AWS4' + SK).encode(), date)
    k = sign(k, region)
    k = sign(k, service)
    k = sign(k, 'aws4_request')
    if hmac.compare_digest(hmac.new(k, sts.encode(), hashlib.sha256).hexdigest(),
                           parts['Signature']):
        return None
    return 'SignatureDoesNotMatch'


class H(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *a):
        pass

    def send_body(self, code, body, ctype='application/octet-stream', extra=None):
        self.send_response(code)
        self.send_header('Content-Type', ctype)
        self.send_header('Content-Length', str(len(body)))
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(body)
            with lock:
                stats['bytes'] += len(body)

    def s3_error(self, code, status):
        body = (f'<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code>'
                f'<Message>{code}</Message></Error>').encode()
        self.send_body(status, body, 'application/xml')

    def serve_file(self, path):
        if not os.path.isfile(path):
            return self.s3_error('NoSuchKey', 404)
        st = os.stat(path)
        size = st.st_size
        etag = '"%x-%x"' % (st.st_mtime_ns, size)
        lm = email.utils.formatdate(st.st_mtime, usegmt=True)
        rng = self.headers.get('Range')
        with lock:
            stats['ranges'].append(rng)
        if self.command == 'HEAD':
            return self.send_body(200, b'', extra={'ETag': etag, 'Last-Modified': lm,
                                                   'Content-Length-Override': str(size)})
        with open(path, 'rb') as f:
            data = f.read()
        if rng and mode['m'] != 'norange':
            spec = rng.split('=', 1)[1]
            a, b = spec.split('-')
            if a == '':
                start = max(size - int(b), 0)
                end = size - 1
            else:
                start = int(a)
                end = min(int(b), size - 1) if b else size - 1
            return self.send_body(206, data[start:end + 1],
                                  extra={'Content-Range': f'bytes {start}-{end}/{size}',
                                         'ETag': etag, 'Last-Modified': lm})
        return self.send_body(200, data, extra={'ETag': etag, 'Last-Modified': lm})

    def handle_any(self):
        u = urllib.parse.urlsplit(self.path)
        with lock:
            if not u.path.startswith('/__'):
                stats['requests'] += 1
                stats['methods'].append(self.command)
        if u.path == '/__stats':
            return self.send_body(200, json.dumps(stats).encode(), 'application/json')
        if u.path == '/__reset':
            with lock:
                stats.update(requests=0, bytes=0, ranges=[], methods=[])
            return self.send_body(200, b'ok')
        if u.path == '/__mode':
            mode['m'] = urllib.parse.parse_qs(u.query)['m'][0]
            return self.send_body(200, b'ok')
        if mode['m'] == 'hang':
            time.sleep(60)
        if mode['m'] == 'redirect':
            return self.send_body(302, b'', extra={'Location': 'http://169.254.169.254/'})
        path = urllib.parse.unquote(u.path)
        if path.startswith('/http/'):
            return self.serve_file(os.path.join(ROOT, path[len('/http/'):]))
        # S3
        if AK is not None:
            err = check_sigv4(self)
            if err:
                return self.s3_error(err, 403)
        parts = path.lstrip('/').split('/', 1)
        bucket = parts[0]
        bdir = os.path.join(ROOT, bucket)
        if not os.path.isdir(bdir):
            return self.s3_error('NoSuchBucket', 404)
        if len(parts) == 1 or parts[1] == '':
            q = dict(urllib.parse.parse_qsl(u.query))
            prefix = q.get('prefix', '')
            keys = []
            for dp, _, fs in os.walk(bdir):
                for f in fs:
                    k = os.path.relpath(os.path.join(dp, f), bdir).replace(os.sep, '/')
                    if k.startswith(prefix):
                        keys.append(k)
            keys.sort()
            start = int(q.get('continuation-token', '0'))
            maxk = int(q.get('max-keys', '2'))
            page = keys[start:start + maxk]
            trunc = start + maxk < len(keys)
            xml = ['<?xml version="1.0" encoding="UTF-8"?><ListBucketResult>',
                   f'<Name>{bucket}</Name><Prefix>{escape(prefix)}</Prefix>',
                   f'<IsTruncated>{"true" if trunc else "false"}</IsTruncated>']
            for k in page:
                xml.append(f'<Contents><Key>{escape(k)}</Key><Size>'
                           f'{os.path.getsize(os.path.join(bdir, k))}</Size></Contents>')
            if trunc:
                xml.append(f'<NextContinuationToken>{start + maxk}</NextContinuationToken>')
            xml.append('</ListBucketResult>')
            return self.send_body(200, ''.join(xml).encode(), 'application/xml')
        return self.serve_file(os.path.join(bdir, parts[1]))

    do_GET = handle_any
    do_HEAD = handle_any

    def send_header(self, k, v):
        # HEAD answers carry the object's size as Content-Length
        if k == 'Content-Length-Override':
            k = 'Content-Length'
        elif k == 'Content-Length' and self.command == 'HEAD' and v == '0':
            return
        super().send_header(k, v)


class Server(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        pass                    # clients abort transfers on purpose


Server(('127.0.0.1', PORT), H).serve_forever()
