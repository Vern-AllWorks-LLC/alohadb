// S3-specific checks of the Storage API's s3 byte backend, run by
// test_storage_s3.sh after the storage suite (test_storage_http.js).
//   node test_storage_s3.js main    multipart objects, ranges, copy, move, bulk remove
//   node test_storage_s3.js down    S3 unreachable or hanging: 503 within the timeout
'use strict';
const { createClient } = require('@supabase/supabase-js');
const crypto = require('crypto');

const URL_ = process.env.API_URL;
let failed = 0;
let passed = 0;
function check(name, cond, extra) {
  if (cond) { passed++; console.log(`ok   - ${name}`); }
  else { failed++; console.log(`FAIL - ${name}${extra !== undefined ? ': ' + JSON.stringify(extra) : ''}`); }
}
const sha = (buf) => crypto.createHash('sha256').update(buf).digest('hex');
const svc = createClient(URL_, process.env.API_SERVICE, {
  auth: { persistSession: false, autoRefreshToken: false, detectSessionInUrl: false },
}).storage;
const authz = { Authorization: `Bearer ${process.env.API_SERVICE}`, apikey: process.env.API_SERVICE };
async function bytes(blob) { return Buffer.from(await blob.arrayBuffer()); }

async function main() {
  let r;
  let res;
  r = await svc.createBucket('s3only');
  check('createBucket s3only', !r.error || r.error.status === 409, r.error);
  // part size is 5MB: this is a 3-part multipart upload
  const big = crypto.randomBytes(12 * 1024 * 1024 + 123);
  r = await svc.from('s3only').upload('mp.bin', big, { contentType: 'application/octet-stream', upsert: true });
  check('upload 12MB (S3 multipart upload)', !r.error, r.error);
  r = await svc.from('s3only').download('mp.bin');
  check('download multipart object: sha256 round trip', !r.error && sha(await bytes(r.data)) === sha(big), r.error);
  const P = 5 * 1024 * 1024;
  res = await fetch(`${URL_}/storage/v1/object/s3only/mp.bin`, { headers: { ...authz, Range: `bytes=${P - 10}-${P + 9}` } });
  let body = Buffer.from(await res.arrayBuffer());
  check('Range across a part boundary -> 206', res.status === 206 && body.equals(big.subarray(P - 10, P + 10)) &&
    res.headers.get('content-range') === `bytes ${P - 10}-${P + 9}/${big.length}`, [res.status, res.headers.get('content-range')]);
  res = await fetch(`${URL_}/storage/v1/object/s3only/mp.bin`, { headers: { ...authz, Range: 'bytes=-100' } });
  body = Buffer.from(await res.arrayBuffer());
  check('suffix Range on S3', res.status === 206 && body.equals(big.subarray(big.length - 100)), res.status);
  res = await fetch(`${URL_}/storage/v1/object/s3only/mp.bin`, { headers: { ...authz, Range: `bytes=${big.length}-` } });
  check('unsatisfiable Range on S3 -> 416', res.status === 416, res.status);
  res = await fetch(`${URL_}/storage/v1/object/s3only/mp.bin`, { method: 'HEAD', headers: authz });
  check('HEAD on S3: Content-Length', res.status === 200 && res.headers.get('content-length') === String(big.length), res.status);
  r = await svc.from('s3only').copy('mp.bin', 'mp-copy.bin');
  check('copy (S3 CopyObject)', !r.error, r.error);
  r = await svc.from('s3only').download('mp-copy.bin');
  check('copied object: sha256 round trip', !r.error && sha(await bytes(r.data)) === sha(big), r.error);
  r = await svc.from('s3only').move('mp-copy.bin', 'dir/mp-moved.bin');
  r = await svc.from('s3only').download('dir/mp-moved.bin');
  check('moved object readable (bytes stay under the object id)', !r.error && sha(await bytes(r.data)) === sha(big), r.error);
  r = await svc.from('s3only').upload('up.bin', Buffer.from('first'), { upsert: true });
  r = await svc.from('s3only').upload('up.bin', Buffer.from('replaced'), { upsert: true });
  r = await svc.from('s3only').download('up.bin');
  check('upsert replaces the S3 object', !r.error && (await r.data.text()) === 'replaced', r.error);
  const names = [];
  for (let i = 0; i < 25; i++) {
    names.push(`bulk/${i}.txt`);
    await svc.from('s3only').upload(`bulk/${i}.txt`, `n${i}`);
  }
  r = await svc.from('s3only').remove(names);
  check('bulk remove 25 objects (S3 DeleteObjects)', !r.error && r.data.length === 25, r.error || r.data.length);
  r = await svc.from('s3only').download('bulk/3.txt');
  check('bulk-removed object gone', r.error && r.error.status === 404, r.error);
  r = await svc.from('s3only').upload('keep.txt', 'kept', { upsert: true });
  check('small object for the outage tests', !r.error, r.error);
}

async function down() {
  const t0 = Date.now();
  let r = await svc.from('s3only').upload('during-outage.txt', 'x');
  const dt = Date.now() - t0;
  check(`upload while S3 is ${process.env.S3_STATE} -> 503`, r.error && r.error.status === 503 && r.error.statusCode === '503', r.error);
  check(`... answered within the timeout (${dt} ms)`, dt < Number(process.env.S3_MAX_MS), dt);
  r = await svc.from('s3only').download('keep.txt');
  check(`download while S3 is ${process.env.S3_STATE} -> 503`, r.error && r.error.status === 503, r.error);
  r = await svc.from('s3only').list();
  check('listing (metadata only) still works', !r.error && r.data.some((o) => o.name === 'keep.txt'), r.error);
  r = await svc.from('s3only').exists('during-outage.txt');
  check('failed upload left no row', r.data === false, r);
}

(process.argv[2] === 'down' ? down() : main()).then(() => {
  console.log(`# storage s3 ${process.argv[2] || 'main'}: ${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
}).catch((e) => { console.error(e); process.exit(2); });
