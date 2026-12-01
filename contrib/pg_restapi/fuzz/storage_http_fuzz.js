// Black-box fuzzer for the /storage/v1 routes of a running pg_restapi:
// random methods, paths (percent-encoding, dot segments, odd bytes), query
// strings, Range / Upload-* / x-metadata headers, JSON and multipart
// bodies.  Fails on any 5xx answer or a dropped connection.
//
//   API_URL=http://127.0.0.1:PORT API_TOKEN=<jwt> node storage_http_fuzz.js <iterations> [seed]
'use strict';
const http = require('http');

const base = new URL(process.env.API_URL);
const token = process.env.API_TOKEN;
const iters = parseInt(process.argv[2] || '2000', 10);
let seed = parseInt(process.argv[3] || '1', 10) >>> 0 || 1;
function rnd(n) { seed ^= seed << 13; seed >>>= 0; seed ^= seed >>> 17; seed ^= seed << 5; seed >>>= 0; return seed % n; }
const pick = (a) => a[rnd(a.length)];

const segs = ['bucket', 'object', 'list', 'list-v2', 'move', 'copy', 'sign', 'upload', 'info', 'public',
  'authenticated', 'render', 'image', 'empty', 'resumable', 'fz', 'fz2', 'a', 'b.txt', '..', '.', '',
  '%2e%2e', '%2F', '%00', '%zz', '%', 'ü', '%C3%BC', 'x'.repeat(300), '\\', '?', '#', ';', ' '];
const methods = ['GET', 'HEAD', 'POST', 'PUT', 'DELETE', 'PATCH', 'OPTIONS'];
const bodies = [null, '', '{}', 'file content', 'file content', '{"bucketId":"fz","sourceKey":"b.txt","destinationKey":"dir/b.txt"}',
  '{"expiresIn":60}', '{"expiresIn":60,"paths":["b.txt","a"]}', '{"prefix":"dir","search":"b"}', '{"prefixes":["b.txt","dir/b.txt"]}', '[]', 'null', '{"id":"fz"}', '{"id":"fz2","public":true,"file_size_limit":"1KB","allowed_mime_types":["text/*"]}',
  '{"prefixes":["a","../b",1]}', '{"prefixes":[]}', '{"expiresIn":-1}', '{"expiresIn":60,"paths":["a",null]}',
  '{"bucketId":"fz","sourceKey":"a","destinationKey":"b"}', '{"bucketId":"fz","sourceKey":"../a","destinationKey":"b"}',
  '{"prefix":"a","limit":1e9,"offset":-1,"sortBy":{"column":"x;drop","order":"up"}}', '{"limit":"x"}',
  '{"cursor":"99999999999"}', '{"file_size_limit":"12QB"}', '{"public":"maybe"}', '\u0000', '{"a":', 'x'.repeat(5000)];

function multipart() {
  const b = 'b' + rnd(1e6);
  const parts = [];
  for (let i = rnd(4); i > 0; i--) {
    const fn = rnd(2) ? '; filename="f.bin"' : '';
    parts.push(`--${b}\r\nContent-Disposition: form-data; name="${pick(['', 'cacheControl', 'metadata', 'contentType', 'x'])}"${fn}\r\n` +
      (rnd(2) ? `Content-Type: ${pick(['text/plain', 'bad', '', 'a/b; x=y'])}\r\n` : '') + `\r\n${pick(['3600', '{"k":1}', '{', 'data', '\u0000'])}\r\n`);
  }
  let body = parts.join('') + (rnd(4) ? `--${b}--\r\n` : '');
  if (rnd(3) === 0) body = body.slice(0, rnd(body.length + 1));
  return { body, ctype: `multipart/form-data; boundary=${rnd(5) ? b : '"' + b}` };
}

function request(method, path, headers, body) {
  return new Promise((resolve) => {
    const req = http.request({ host: base.hostname, port: base.port, method, path, headers }, (res) => {
      res.resume();
      res.on('end', () => resolve(res.statusCode));
    });
    req.on('error', (e) => resolve('error ' + e.code));
    req.setTimeout(30000, () => { req.destroy(); resolve('timeout'); });
    if (body !== null && body !== undefined) req.write(body);
    req.end();
  });
}

async function main() {
  const counts = {};
  let bad = 0;
  for (let i = 0; i < iters; i++) {
    const method = pick(methods);
    let path = '/storage/v1';
    if (rnd(10) < 7) {
      // a real route with a random object name
      let name = '';
      for (let n = 1 + rnd(3); n > 0; n--) name += (name ? '/' : '') + (rnd(3) ? pick(['a', 'b.txt', 'dir', 'x y', 'ü']) : pick(segs));
      path += pick(['/object/fz/', '/object/authenticated/fz/', '/object/public/fz2/', '/object/info/fz/', '/object/sign/fz/',
        '/object/upload/sign/fz/', '/object/list/fz', '/object/list-v2/fz', '/object/fz', '/bucket/fz', '/bucket/fz2/empty',
        '/bucket', '/object/move', '/object/copy', '/upload/resumable', '/upload/resumable/00000000-0000-4000-8000-000000000000',
        '/render/image/public/fz/']) + (rnd(2) ? name : '');
    } else
      for (let n = 1 + rnd(5); n > 0; n--) path += '/' + pick(segs);
    path = path.replace(/[^\x21-\x7e]|#/g, (c) => encodeURIComponent(c));
    if (rnd(3) === 0) path += '?' + pick(['token=a.b.c', 'token=', 'download', 'download=x%22y', 'width=10', 'limit=-1&offset=x',
      'sortColumn=id;drop', 'search=%25', '&&=', 'versionId=1']);
    const headers = {};
    if (rnd(5)) headers.Authorization = `Bearer ${token}`;
    if (rnd(4) === 0) headers.Range = pick(['bytes=0-0', 'bytes=-0', 'bytes=5-1', 'bytes=0-99999999999999999999', 'bytes=1-2,3-4', 'items=1-2', 'bytes=-']);
    if (rnd(4) === 0) headers['x-upsert'] = pick(['true', 'false', 'TRUE', '1']);
    if (rnd(5) === 0) headers['x-metadata'] = pick(['e30=', '!!!', 'bnVsbA==', 'AA==']);
    if (rnd(5) === 0) headers['Tus-Resumable'] = pick(['1.0.0', '0.2']);
    if (rnd(5) === 0) headers['Upload-Length'] = pick(['10', '-1', 'x', '999999999999']);
    if (rnd(5) === 0) headers['Upload-Offset'] = pick(['0', '1', '-5']);
    if (rnd(5) === 0) headers['Upload-Metadata'] = pick(['bucketName Zno=,objectName YQ==', 'bucketName', ',,,', 'objectName Li4vYQ==']);
    if (rnd(5) === 0) headers['If-None-Match'] = pick(['*', '"x"']);
    let body = pick(bodies);
    if (rnd(4) === 0) { const m = multipart(); body = m.body; headers['Content-Type'] = m.ctype; }
    else if (body !== null) headers['Content-Type'] = pick(['application/json', 'text/plain', 'application/offset+octet-stream', 'x', '']);
    if (headers['Content-Type'] === '') delete headers['Content-Type'];
    const status = await request(method, path, headers, body);
    counts[status] = (counts[status] || 0) + 1;
    if (typeof status !== 'number' || status >= 500 && status !== 501 && status !== 503) {
      bad++;
      console.log(`FAIL ${status}: ${method} ${path} ${JSON.stringify(headers)} ${JSON.stringify(body && body.slice(0, 200))}`);
      if (bad > 20) break;
    }
  }
  console.log('status counts', JSON.stringify(counts));
  process.exit(bad ? 1 : 0);
}
main();
