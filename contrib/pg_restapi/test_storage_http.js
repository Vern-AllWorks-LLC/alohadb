// End-to-end test of /storage/v1 with an unmodified JavaScript client library.
// Run by test_storage_http.sh (which sets up roles, policies and tokens).
'use strict';
const { createClient } = require('@supabase/supabase-js');
const crypto = require('crypto');
const http = require('http');
const https = require('https');

const URL_ = process.env.API_URL;
const A = process.env.USER_A;
const B = process.env.USER_B;
let failed = 0;
let passed = 0;

function check(name, cond, extra) {
  if (cond) { passed++; console.log(`ok   - ${name}`); }
  else { failed++; console.log(`FAIL - ${name}${extra !== undefined ? ': ' + JSON.stringify(extra) : ''}`); }
}
const sha = (buf) => crypto.createHash('sha256').update(buf).digest('hex');
const client = (token) => createClient(URL_, process.env.API_ANON, {
  auth: { persistSession: false, autoRefreshToken: false, detectSessionInUrl: false },
  global: token ? { headers: { Authorization: `Bearer ${token}` } } : {},
});
async function blobBytes(blob) { return Buffer.from(await blob.arrayBuffer()); }
// raw HTTP request (no URL normalisation, unlike fetch)
function raw(method, path, headers = {}, body = null) {
  return new Promise((resolve, reject) => {
    const u = new URL(URL_);
    const req = (u.protocol === 'https:' ? https : http).request({ host: u.hostname, port: u.port, method, path, headers }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) }));
    });
    req.on('error', reject);
    if (body) req.write(body);
    req.end();
  });
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function main() {
  const svc = client(process.env.API_SERVICE).storage;
  const anon = client(null).storage;
  const ua = client(process.env.API_USER_A).storage;
  const ub = client(process.env.API_USER_B).storage;
  let r;

  // ---------------- buckets
  r = await svc.createBucket('private');
  check('createBucket private', !r.error && r.data.name === 'private', r.error);
  r = await svc.createBucket('pub', { public: true });
  check('createBucket public', !r.error, r.error);
  r = await svc.createBucket('limited', { public: false, fileSizeLimit: '1KB', allowedMimeTypes: ['text/*'] });
  check('createBucket with limits', !r.error, r.error);
  r = await svc.createBucket('scratch');
  check('createBucket scratch', !r.error, r.error);
  r = await svc.createBucket('private');
  check('createBucket duplicate -> 409', r.error && r.error.status === 409, r.error);
  r = await svc.createBucket('bad/name');
  check('createBucket invalid name -> 400', r.error && r.error.status === 400, r.error);
  r = await svc.createBucket('list');
  check('createBucket reserved name -> 400', r.error && r.error.status === 400, r.error);
  r = await anon.createBucket('anon-bucket');
  check('anon createBucket refused by RLS (403)', r.error && r.error.status === 403, r.error);
  r = await svc.listBuckets();
  check('listBuckets', !r.error && ['limited', 'private', 'pub', 'scratch'].every((b) => r.data.some((x) => x.id === b)), r.error || r.data);
  r = await svc.listBuckets({ limit: 2, offset: 1, sortColumn: 'name', sortOrder: 'asc' });
  check('listBuckets limit/offset/sort', !r.error && r.data.length === 2 && r.data[0].id === 'private', r.error || r.data.map((b) => b.id));
  r = await svc.listBuckets({ search: 'riv' });
  check('listBuckets search', !r.error && r.data.length === 1 && r.data[0].id === 'private', r.error || r.data);
  r = await anon.listBuckets();
  check('anon listBuckets (policy allows)', !r.error && r.data.length === 4, r.error || r.data);
  r = await svc.getBucket('pub');
  check('getBucket', !r.error && r.data.public === true && r.data.name === 'pub' && r.data.created_at, r.error || r.data);
  r = await svc.getBucket('nope');
  check('getBucket missing -> 404', r.error && r.error.status === 404, r.error);
  r = await svc.updateBucket('limited', { public: false, fileSizeLimit: 2048, allowedMimeTypes: ['text/*', 'image/png'] });
  check('updateBucket', !r.error && r.data.message, r.error);
  r = await svc.getBucket('limited');
  check('updateBucket applied', !r.error && r.data.file_size_limit === 2048 &&
    JSON.stringify(r.data.allowed_mime_types) === '["text/*","image/png"]', r.data);
  r = await svc.updateBucket('limited', { public: false, fileSizeLimit: '30MB' });
  check('updateBucket over server limit -> 413', r.error && r.error.status === 413, r.error);

  // ---------------- uploads
  r = await ua.from('private').upload(`${A}/hello.txt`, 'hello world');
  check('upload string', !r.error && r.data.path === `${A}/hello.txt` && r.data.fullPath === `private/${A}/hello.txt` && r.data.id, r.error || r.data);
  const bin = crypto.randomBytes(200 * 1024);
  r = await ua.from('private').upload(`${A}/blob.bin`, new Blob([bin], { type: 'application/octet-stream' }));
  check('upload Blob (multipart/form-data)', !r.error, r.error);
  const bin2 = crypto.randomBytes(1024 * 1024 + 17);
  r = await ua.from('private').upload(`${A}/raw.bin`, bin2, { contentType: 'application/x-test', cacheControl: '60', metadata: { k: 'v' } });
  check('upload Buffer (raw body, contentType, cacheControl, metadata)', !r.error, r.error);
  r = await ua.from('private').download(`${A}/blob.bin`);
  check('download Blob upload: sha256 round trip', !r.error && sha(await blobBytes(r.data)) === sha(bin), r.error);
  r = await ua.from('private').download(`${A}/raw.bin`);
  const rawBytes = r.data ? await blobBytes(r.data) : null;
  check('download raw upload: sha256 round trip', !r.error && sha(rawBytes) === sha(bin2), r.error);
  check('download content type kept', r.data && r.data.type === 'application/x-test', r.data && r.data.type);
  r = await ua.from('private').upload(`${A}/hello.txt`, 'again');
  check('upload duplicate -> 409', r.error && r.error.status === 409 && r.error.statusCode === '409', r.error);
  r = await ua.from('private').upload(`${A}/hello.txt`, 'hello upsert', { upsert: true });
  check('upload upsert', !r.error, r.error);
  r = await ua.from('private').download(`${A}/hello.txt`);
  check('upsert replaced content', !r.error && (await r.data.text()) === 'hello upsert', r.error);
  r = await ua.from('private').update(`${A}/hello.txt`, 'hello updated', { contentType: 'text/plain' });
  check('update', !r.error, r.error);
  r = await ua.from('private').download(`${A}/hello.txt`);
  check('update replaced content', !r.error && (await r.data.text()) === 'hello updated', r.error);
  r = await ua.from('private').update(`${A}/missing.txt`, 'x');
  check('update missing -> 404', r.error && r.error.status === 404, r.error);
  r = await ua.from('private').upload(`${B}/intrusion.txt`, 'x');
  check("upload into another user's folder refused by RLS (403)", r.error && r.error.status === 403, r.error);
  r = await ua.from('nobucket').upload(`${A}/x.txt`, 'x');
  check('upload to missing bucket -> 404', r.error && r.error.status === 404, r.error);
  r = await client(process.env.API_EXPIRED).storage.from('private').download(`${A}/hello.txt`);
  check('expired JWT -> 401', r.error && r.error.status === 401, r.error);
  r = await client(process.env.API_SUPER).storage.listBuckets();
  check('superuser role refused (403)', r.error && r.error.status === 403, r.error);

  // ---------------- isolation between users
  r = await ub.from('private').download(`${A}/hello.txt`);
  check("other user cannot download (404)", r.error && r.error.status === 404, r.error);
  r = await ub.from('private').list(A);
  check("other user's listing is empty", !r.error && r.data.length === 0, r.error || r.data);
  r = await ub.from('private').info(`${A}/hello.txt`);
  check("other user cannot read info", r.error && r.error.status === 404, r.error);
  r = await ub.from('private').exists(`${A}/hello.txt`);
  check("exists() is false for other user", r.data === false, r);
  r = await ub.from('private').createSignedUrl(`${A}/hello.txt`, 60);
  check("other user cannot sign (404)", r.error && r.error.status === 404, r.error);
  r = await ub.from('private').remove([`${A}/hello.txt`]);
  check("other user's remove deletes nothing", !r.error && r.data.length === 0, r.error || r.data);
  r = await ub.from('private').move(`${A}/hello.txt`, `${B}/stolen.txt`);
  check("other user cannot move", r.error && r.error.status === 404, r.error);
  r = await ub.from('private').copy(`${A}/hello.txt`, `${B}/stolen.txt`);
  check("other user cannot copy", r.error && r.error.status === 404, r.error);

  // ---------------- info / exists / list
  r = await ua.from('private').info(`${A}/raw.bin`);
  check('info', !r.error && r.data.size === bin2.length && r.data.contentType === 'application/x-test' &&
    r.data.cacheControl === 'max-age=60' && r.data.etag && r.data.bucketId === 'private' && r.data.metadata.k === 'v', r.error || r.data);
  r = await ua.from('private').exists(`${A}/raw.bin`);
  check('exists() true', r.data === true, r);
  r = await ua.from('private').exists(`${A}/nope.bin`);
  check('exists() false', r.data === false, r);
  await ua.from('private').upload(`${A}/sub/deep.txt`, 'deep');
  r = await ua.from('private').list(A);
  const names = r.data ? r.data.map((e) => e.name) : [];
  check('list folder', !r.error && JSON.stringify(names) === JSON.stringify(['blob.bin', 'hello.txt', 'raw.bin', 'sub']), names);
  check('list: folders have null id, files metadata', r.data && r.data.find((e) => e.name === 'sub').id === null &&
    r.data.find((e) => e.name === 'raw.bin').metadata.size === bin2.length, r.data);
  r = await ua.from('private').list(A, { limit: 2, offset: 1, sortBy: { column: 'name', order: 'desc' } });
  check('list limit/offset/sortBy', !r.error && JSON.stringify(r.data.map((e) => e.name)) === '["raw.bin","hello.txt"]', r.error || r.data);
  r = await ua.from('private').list(A, { search: 'BIN' });
  check('list search', !r.error && r.data.length === 2, r.error || r.data);
  r = await ua.from('private').list();
  check('list root shows the user folder', !r.error && r.data.length === 1 && r.data[0].name === A, r.error || r.data);
  if (typeof ua.from('private').listV2 === 'function') {
    r = await ua.from('private').listV2({ prefix: `${A}/`, with_delimiter: true, limit: 2 });
    check('listV2 with delimiter', !r.error && r.data.hasNext === true && r.data.objects.length + r.data.folders.length === 2, r.error || r.data);
    const r2 = await ua.from('private').listV2({ prefix: `${A}/`, with_delimiter: true, limit: 2, cursor: r.data && r.data.nextCursor });
    check('listV2 cursor', !r2.error && r2.data.hasNext === false && r2.data.objects.length + r2.data.folders.length === 2, r2.error || r2.data);
  }

  // ---------------- move / copy
  r = await ua.from('private').move(`${A}/hello.txt`, `${A}/moved.txt`);
  check('move', !r.error && r.data.message, r.error);
  r = await ua.from('private').download(`${A}/hello.txt`);
  check('move: old name gone', r.error && r.error.status === 404, r.error);
  r = await ua.from('private').download(`${A}/moved.txt`);
  check('move: new name has the content', !r.error && (await r.data.text()) === 'hello updated', r.error);
  r = await ua.from('private').move(`${A}/moved.txt`, `${B}/moved.txt`);
  check("move into another user's folder refused (403)", r.error && r.error.status === 403, r.error);
  r = await ua.from('private').copy(`${A}/raw.bin`, `${A}/copy.bin`);
  check('copy', !r.error && r.data.path === `private/${A}/copy.bin`, r.error || r.data);
  r = await ua.from('private').download(`${A}/copy.bin`);
  check('copy: same bytes', !r.error && sha(await blobBytes(r.data)) === sha(bin2), r.error);
  r = await ua.from('private').copy(`${A}/raw.bin`, `${A}/copy.bin`);
  check('copy onto existing -> 409', r.error && r.error.status === 409, r.error);
  r = await svc.from('private').copy(`${A}/raw.bin`, `copied/raw.bin`, { destinationBucket: 'scratch' });
  check('copy to another bucket', !r.error && r.data.path === 'scratch/copied/raw.bin', r.error || r.data);
  r = await svc.from('scratch').move('copied/raw.bin', 'moved/raw.bin', { destinationBucket: 'limited' });
  check("move to a bucket whose limits refuse the object -> 413/415", r.error && [413, 415].includes(r.error.status), r.error);
  r = await svc.from('scratch').move('copied/raw.bin', 'moved/raw.bin', { destinationBucket: 'private' });
  check('move to another bucket', !r.error, r.error);
  r = await svc.from('private').download('moved/raw.bin');
  check('moved across buckets: same bytes', !r.error && sha(await blobBytes(r.data)) === sha(bin2), r.error);

  // ---------------- signed URLs
  r = await ua.from('private').createSignedUrl(`${A}/raw.bin`, 60);
  check('createSignedUrl', !r.error && r.data.signedUrl.includes('/storage/v1/object/sign/private/'), r.error || r.data);
  let res = await fetch(r.data.signedUrl);
  check('signed URL download without credentials', res.status === 200 && sha(Buffer.from(await res.arrayBuffer())) === sha(bin2), res.status);
  const signed = r.data.signedUrl;
  res = await fetch(signed.replace(/token=([^.]*)\.([^.]*)\.(.)/, (m, h, p, c) => `token=${h}.${p}.${c === 'A' ? 'B' : 'A'}`));
  check('tampered signature -> 400', res.status === 400, res.status);
  {
    const u = new URL(signed);
    const [h, p, s] = u.searchParams.get('token').split('.');
    const claims = JSON.parse(Buffer.from(p, 'base64url').toString());
    claims.url = `private/${B}/other.bin`;
    const forged = `${h}.${Buffer.from(JSON.stringify(claims)).toString('base64url')}.${s}`;
    res = await fetch(`${URL_}/storage/v1/object/sign/private/${B}/other.bin?token=${forged}`);
    check('token claims edited -> 400', res.status === 400, res.status);
    res = await fetch(`${URL_}/storage/v1/object/sign/private/${A}/blob.bin?token=${u.searchParams.get('token')}`);
    check('token for another object -> 400', res.status === 400, res.status);
    res = await fetch(`${URL_}/storage/v1/object/sign/private/${A}/raw.bin?token=${process.env.API_USER_A}`);
    check('login JWT is not a signed-URL token -> 400', res.status === 400, res.status);
  }
  r = await ua.from('private').createSignedUrl(`${A}/raw.bin`, 60, { download: 'report.bin' });
  res = await fetch(r.data.signedUrl);
  check('signed URL download=name -> attachment', res.status === 200 &&
    (res.headers.get('content-disposition') || '').startsWith('attachment; filename="report.bin"'), res.headers.get('content-disposition'));
  r = await ua.from('private').createSignedUrl(`${A}/raw.bin`, 1);
  await sleep(2100);
  res = await fetch(r.data.signedUrl);
  check('expired signed URL -> 400', res.status === 400, res.status);
  r = await ua.from('private').createSignedUrls([`${A}/raw.bin`, `${A}/nope.bin`], 60);
  check('createSignedUrls', !r.error && r.data.length === 2 && r.data[0].signedUrl && r.data[0].error === null &&
    r.data[1].signedUrl === null && r.data[1].error, r.error || r.data);
  res = await fetch(r.data[0].signedUrl);
  check('createSignedUrls URL works', res.status === 200, res.status);
  r = await ua.from('private').createSignedUrl(`${A}/raw.bin`, 60, { transform: { width: 100 } });
  check('transform option -> signed render URL', !r.error && r.data.signedUrl.includes('/render/image/sign/'), r.error || r.data);

  // ---------------- signed upload URLs
  r = await ua.from('private').createSignedUploadUrl(`${A}/signed-upload.txt`);
  check('createSignedUploadUrl', !r.error && r.data.token && r.data.signedUrl.includes('/object/upload/sign/private/'), r.error || r.data);
  const upTok = r.data && r.data.token;
  r = await anon.from('private').uploadToSignedUrl(`${A}/signed-upload.txt`, upTok, Buffer.from('signed upload body'));
  check('uploadToSignedUrl (anon client)', !r.error && r.data.fullPath === `private/${A}/signed-upload.txt`, r.error || r.data);
  r = await ua.from('private').download(`${A}/signed-upload.txt`);
  check('signed upload content', !r.error && (await r.data.text()) === 'signed upload body', r.error);
  r = await anon.from('private').uploadToSignedUrl(`${A}/other-name.txt`, upTok, Buffer.from('x'));
  check('signed upload token for another path -> 400', r.error && r.error.status === 400, r.error);
  r = await anon.from('private').uploadToSignedUrl(`${A}/signed-upload.txt`, upTok, Buffer.from('again'));
  check('signed upload again without upsert -> 409', r.error && r.error.status === 409, r.error);
  r = await ub.from('private').createSignedUploadUrl(`${A}/b-was-here.txt`);
  check('createSignedUploadUrl refused by RLS (403)', r.error && r.error.status === 403, r.error);
  r = await ua.from('private').createSignedUploadUrl(`${A}/raw.bin`);
  check('createSignedUploadUrl on existing object -> 409', r.error && r.error.status === 409, r.error);
  r = await ua.from('private').createSignedUploadUrl(`${A}/raw.bin`, { upsert: true });
  check('createSignedUploadUrl upsert', !r.error, r.error);
  r = await anon.from('private').uploadToSignedUrl(`${A}/raw.bin`, r.data.token, new Blob([bin]));
  check('uploadToSignedUrl upsert (multipart)', !r.error, r.error);
  r = await ua.from('private').download(`${A}/raw.bin`);
  check('signed upsert replaced bytes', !r.error && sha(await blobBytes(r.data)) === sha(bin), r.error);
  // upsert by signed URL needs UPDATE on the existing object (no UPDATE policy on 'pub')
  r = await ua.from('pub').upload(`${A}/no-update.txt`, 'original');
  check('upload to pub (INSERT only)', !r.error, r.error);
  r = await ua.from('pub').createSignedUploadUrl(`${A}/no-update.txt`, { upsert: true });
  check('createSignedUploadUrl upsert without UPDATE right -> 403', r.error && r.error.status === 403, r.error || r.data);
  r = await ua.from('pub').createSignedUploadUrl(`${A}/new-upsert.txt`, { upsert: true });
  check('createSignedUploadUrl upsert of a new object still works', !r.error, r.error);
  r = await svc.from('pub').download(`${A}/no-update.txt`);
  check('object without UPDATE right unchanged', !r.error && (await r.data.text()) === 'original', r.error);
  r = await svc.from('pub').remove([`${A}/no-update.txt`]);
  check('cleanup', !r.error && r.data.length === 1, r.error || r.data);

  // ---------------- range, HEAD, conditional requests
  const authz = { Authorization: `Bearer ${process.env.API_USER_A}`, apikey: process.env.API_ANON };
  const objUrl = `${URL_}/storage/v1/object/private/${A}/blob.bin`;
  res = await fetch(objUrl, { headers: { ...authz, Range: 'bytes=10-19' } });
  let body = Buffer.from(await res.arrayBuffer());
  check('Range bytes=10-19 -> 206', res.status === 206 && body.equals(bin.subarray(10, 20)) &&
    res.headers.get('content-range') === `bytes 10-19/${bin.length}`, [res.status, res.headers.get('content-range')]);
  res = await fetch(objUrl, { headers: { ...authz, Range: 'bytes=-5' } });
  body = Buffer.from(await res.arrayBuffer());
  check('Range suffix bytes=-5', res.status === 206 && body.equals(bin.subarray(bin.length - 5)), res.status);
  res = await fetch(objUrl, { headers: { ...authz, Range: `bytes=${bin.length - 3}-` } });
  body = Buffer.from(await res.arrayBuffer());
  check('Range open-ended', res.status === 206 && body.equals(bin.subarray(bin.length - 3)), res.status);
  res = await fetch(objUrl, { headers: { ...authz, Range: `bytes=${bin.length}-` } });
  check('Range unsatisfiable -> 416', res.status === 416 && res.headers.get('content-range') === `bytes */${bin.length}`, res.status);
  res = await fetch(`${URL_}/storage/v1/object/authenticated/private/${A}/blob.bin`, { headers: authz });
  check('/object/authenticated/ download', res.status === 200 && sha(Buffer.from(await res.arrayBuffer())) === sha(bin), res.status);
  res = await fetch(objUrl, { method: 'HEAD', headers: authz });
  check('HEAD: length, no body', res.status === 200 && res.headers.get('content-length') === String(bin.length) &&
    (await res.arrayBuffer()).byteLength === 0, [res.status, res.headers.get('content-length')]);
  const etag = res.headers.get('etag');
  res = await fetch(objUrl, { headers: { ...authz, 'If-None-Match': etag } });
  check('If-None-Match -> 304', res.status === 304, res.status);
  check('served with nosniff and CSP sandbox', res.headers.get('x-content-type-options') === 'nosniff' &&
    (res.headers.get('content-security-policy') || '').includes('sandbox'), [...res.headers]);
  r = await ua.from('private').download(`${A}/blob.bin`, { transform: { width: 10 } });
  check('download with transform of a non-image -> 415', r.error && r.error.status === 415, r.error);

  // ---------------- public bucket
  r = await ua.from('pub').upload(`${A}/pic.png`, Buffer.from([0x89, 0x50, 0x4e, 0x47, 1, 2, 3]), { contentType: 'image/png' });
  check('upload to public bucket', !r.error, r.error);
  const pubUrl = anon.from('pub').getPublicUrl(`${A}/pic.png`).data.publicUrl;
  res = await fetch(pubUrl);
  check('public URL without credentials', res.status === 200 && res.headers.get('content-type') === 'image/png', res.status);
  res = await fetch(anon.from('pub').getPublicUrl(`${A}/pic.png`, { download: true }).data.publicUrl);
  check('public URL download=', (res.headers.get('content-disposition') || '').startsWith('attachment; filename="pic.png"'), res.headers.get('content-disposition'));
  res = await fetch(anon.from('private').getPublicUrl(`${A}/raw.bin`).data.publicUrl);
  check('public URL of a private bucket -> 404', res.status === 404, res.status);
  res = await fetch(anon.from('pub').getPublicUrl(`${A}/pic.png`, { transform: { width: 10 } }).data.publicUrl);
  check('public render/image of a non-image -> 415', res.status === 415, res.status);
  r = await anon.from('pub').list(A);
  check('anon lists the public bucket (policy)', !r.error && r.data.length === 1, r.error || r.data);
  res = await fetch(`${URL_}/storage/v1/object/info/public/pub/${A}/pic.png`);
  check('public info without credentials', res.status === 200 && (await res.json()).size === 7, res.status);

  // ---------------- bucket limits
  r = await ua.from('limited').upload(`${A}/big.txt`, 'x'.repeat(3000), { contentType: 'text/plain' });
  check('bucket file_size_limit -> 413', r.error && r.error.status === 413, r.error);
  r = await ua.from('limited').upload(`${A}/doc.pdf`, 'x', { contentType: 'application/pdf' });
  check('bucket allowed_mime_types -> 415', r.error && r.error.status === 415, r.error);
  r = await ua.from('limited').upload(`${A}/ok.txt`, 'small', { contentType: 'text/plain;charset=UTF-8' });
  check('allowed type within limit', !r.error, r.error);
  r = await ua.from('limited').upload(`${A}/ok.png`, new Blob([Buffer.from('png')], { type: 'image/png' }));
  check('allowed type (multipart)', !r.error, r.error);

  // ---------------- large objects near the limit (20MB)
  const big = crypto.randomBytes(20 * 1024 * 1024 - 4096);
  r = await svc.from('scratch').upload('big.bin', big, { contentType: 'application/octet-stream' });
  check('upload ~20MB raw (above max_body_size 8MB)', !r.error, r.error);
  r = await svc.from('scratch').download('big.bin');
  check('download ~20MB: sha256 round trip', !r.error && sha(await blobBytes(r.data)) === sha(big), r.error);
  r = await svc.from('scratch').upload('big2.bin', new Blob([big]), { upsert: true });
  check('upload ~20MB multipart', !r.error, r.error);
  r = await svc.from('scratch').upload('toobig.bin', Buffer.concat([big, crypto.randomBytes(8192)]));
  check('upload over the limit -> 413', r.error && r.error.status === 413, r.error);
  r = await svc.from('scratch').remove(['big.bin', 'big2.bin']);
  check('remove large objects', !r.error && r.data.length === 2, r.error || r.data);

  // ---------------- resumable (TUS) upload (every backend)
  {
    const tusData = crypto.randomBytes(3 * 1024 * 1024 + 5);
    const b64 = (s) => Buffer.from(s).toString('base64');
    const h = { ...authz, 'Tus-Resumable': '1.0.0' };
    const hB = { Authorization: `Bearer ${process.env.API_USER_B}`, 'Tus-Resumable': '1.0.0' };
    const octet = { 'Content-Type': 'application/offset+octet-stream' };
    const meta = (bucket, name, extra = '') => `bucketName ${b64(bucket)},objectName ${b64(name)}${extra}`;
    const tusPost = (headers) => fetch(`${URL_}/storage/v1/upload/resumable`, { method: 'POST', headers });
    const tusPatch = (path, headers, body) => fetch(`${URL_}${path}`, { method: 'PATCH', headers: { ...headers, ...octet }, body });
    const locPath = (res) => (res.headers.get('location') ? new URL(res.headers.get('location')).pathname : '/none');

    res = await tusPost({ ...h, 'Upload-Length': String(tusData.length),
      'Upload-Metadata': meta('private', `${A}/tus.bin`, `,contentType ${b64('application/x-tus')},cacheControl ${b64('120')}`) });
    const loc = res.headers.get('location');
    check('TUS create -> 201 + Location', res.status === 201 && loc && loc.includes('/storage/v1/upload/resumable/'), [res.status, loc, await res.text()]);
    const ext = (res.headers.get('tus-extension') || '').split(',');
    check('Tus-Extension advertises creation-defer-length and concatenation',
      ['creation', 'creation-defer-length', 'termination', 'concatenation'].every((e) => ext.includes(e)), ext);
    const path = loc ? new URL(loc).pathname : '/none';
    const chunk = 2 * 1024 * 1024;
    res = await tusPatch(path, { ...h, 'Upload-Offset': '0' }, tusData.subarray(0, chunk));
    check('TUS PATCH chunk 1 -> 204', res.status === 204 && res.headers.get('upload-offset') === String(chunk), res.status);
    res = await fetch(`${URL_}${path}`, { method: 'HEAD', headers: h });
    check('TUS HEAD offset', res.status === 200 && res.headers.get('upload-offset') === String(chunk) &&
      res.headers.get('upload-length') === String(tusData.length), res.status);
    res = await tusPatch(path, { ...h, 'Upload-Offset': '5' }, Buffer.from('x'));
    check('TUS wrong offset -> 409', res.status === 409, res.status);
    res = await fetch(`${URL_}${path}`, { method: 'HEAD', headers: hB });
    check("TUS upload invisible to another user", res.status === 404, res.status);
    res = await tusPatch(path, { ...h, 'Upload-Offset': String(chunk), 'Upload-Length': '99' }, tusData.subarray(chunk));
    check('TUS PATCH may not change Upload-Length -> 400', res.status === 400, res.status);
    res = await tusPatch(path, { ...h, 'Upload-Offset': String(chunk) }, tusData.subarray(chunk));
    check('TUS last chunk -> 204', res.status === 204 && res.headers.get('upload-offset') === String(tusData.length), res.status);
    r = await ua.from('private').download(`${A}/tus.bin`);
    check('TUS object: sha256 round trip + type', !r.error && sha(await blobBytes(r.data)) === sha(tusData) && r.data.type === 'application/x-tus', r.error);
    res = await tusPost({ ...hB, 'Upload-Length': '10', 'Upload-Metadata': meta('private', `${A}/tus-intrusion.bin`) });
    check('TUS create refused by RLS (403)', res.status === 403, res.status);
    res = await tusPost({ ...h, 'Upload-Length': '10', 'Upload-Metadata': meta('private', `${A}/tus-cancel.bin`) });
    const loc2 = locPath(res);
    res = await tusPatch(loc2, { ...h, 'Upload-Offset': '0' }, Buffer.from('12345'));
    check('TUS partial chunk before terminate', res.status === 204, res.status);
    res = await fetch(`${URL_}${loc2}`, { method: 'DELETE', headers: h });
    check('TUS terminate -> 204', res.status === 204, res.status);
    res = await fetch(`${URL_}${loc2}`, { method: 'HEAD', headers: h });
    check('TUS terminated upload gone', res.status === 404, res.status);
    res = await tusPost({ ...h, 'Upload-Length': '0', 'Upload-Metadata': meta('private', `${A}/tus-empty.bin`) });
    r = await ua.from('private').download(`${A}/tus-empty.bin`);
    check('TUS empty upload is complete at creation', res.status === 201 && !r.error && (await blobBytes(r.data)).length === 0, [res.status, r.error]);
    res = await tusPost({ ...h, 'Upload-Length': String(21 * 1024 * 1024), 'Upload-Metadata': meta('scratch', 'tus-huge.bin') });
    check('TUS create over the limit -> 413', res.status === 413, res.status);

    // ---- creation-defer-length
    const dData = crypto.randomBytes(1024 * 1024 + 77);
    res = await tusPost({ ...h, 'Upload-Defer-Length': '1', 'Upload-Metadata': meta('private', `${A}/tus-deferred.bin`) });
    const dPath = locPath(res);
    check('TUS Upload-Defer-Length create -> 201', res.status === 201, res.status);
    res = await fetch(`${URL_}${dPath}`, { method: 'HEAD', headers: h });
    check('TUS HEAD of deferred upload: Upload-Defer-Length, no Upload-Length', res.status === 200 &&
      res.headers.get('upload-defer-length') === '1' && res.headers.get('upload-length') === null, [res.status, res.headers.get('upload-length')]);
    res = await tusPatch(dPath, { ...h, 'Upload-Offset': '0' }, dData.subarray(0, 1000));
    check('TUS deferred PATCH without length -> 204', res.status === 204 && res.headers.get('upload-offset') === '1000', res.status);
    r = await ua.from('private').exists(`${A}/tus-deferred.bin`);
    check('TUS deferred upload not an object before its length is known', r.data === false, r);
    res = await tusPatch(dPath, { ...h, 'Upload-Offset': '1000', 'Upload-Length': '999' }, Buffer.alloc(0));
    check('TUS Upload-Length below the offset -> 400', res.status === 400, res.status);
    res = await tusPatch(dPath, { ...h, 'Upload-Offset': '1000', 'Upload-Length': String(dData.length) }, dData.subarray(1000));
    check('TUS deferred last PATCH with Upload-Length -> 204', res.status === 204 && res.headers.get('upload-offset') === String(dData.length), res.status);
    r = await ua.from('private').download(`${A}/tus-deferred.bin`);
    check('TUS deferred object: sha256 round trip', !r.error && sha(await blobBytes(r.data)) === sha(dData), r.error);
    res = await tusPost({ ...h, 'Upload-Defer-Length': '1', 'Upload-Length': '5', 'Upload-Metadata': meta('private', `${A}/x.bin`) });
    check('TUS Upload-Length and Upload-Defer-Length together -> 400', res.status === 400, res.status);
    res = await tusPost({ ...h, 'Upload-Defer-Length': '2', 'Upload-Metadata': meta('private', `${A}/x.bin`) });
    check('TUS Upload-Defer-Length other than 1 -> 400', res.status === 400, res.status);
    res = await tusPost({ ...h, 'Upload-Metadata': meta('private', `${A}/x.bin`) });
    check('TUS without Upload-Length -> 400', res.status === 400, res.status);
    res = await tusPost({ ...h, 'Upload-Defer-Length': '1', 'Upload-Metadata': meta('limited', `${A}/deferred.txt`, `,contentType ${b64('text/plain')}`) });
    const lPath = locPath(res);
    res = await tusPatch(lPath, { ...h, 'Upload-Offset': '0' }, Buffer.alloc(2000, 'a'));
    check('TUS deferred chunk within the bucket limit', res.status === 204, res.status);
    res = await tusPatch(lPath, { ...h, 'Upload-Offset': '2000' }, Buffer.alloc(100, 'a'));
    check('TUS deferred upload past the bucket limit -> 413', res.status === 413, res.status);
    res = await tusPatch(lPath, { ...h, 'Upload-Offset': '2000', 'Upload-Length': '4096' }, Buffer.alloc(0));
    check('TUS deferred Upload-Length over the bucket limit -> 413', res.status === 413, res.status);
    await fetch(`${URL_}${lPath}`, { method: 'DELETE', headers: h });

    // ---- concatenation (parallel uploads)
    const p1 = crypto.randomBytes(6 * 1024 * 1024 + 3);
    const p2 = crypto.randomBytes(1000);
    const p3 = crypto.randomBytes(5 * 1024 * 1024 + 1);
    const partial = async (data, headers = h, chunkSize = 4 * 1024 * 1024) => {
      const res1 = await tusPost({ ...headers, 'Upload-Concat': 'partial', 'Upload-Length': String(data.length) });
      const p = locPath(res1);
      for (let off = 0; off < data.length; off += chunkSize) {
        const res2 = await tusPatch(p, { ...headers, 'Upload-Offset': String(off) }, data.subarray(off, off + chunkSize));
        if (res2.status !== 204) return { status: res2.status, path: p };
      }
      return { status: res1.status, path: p, url: res1.headers.get('location') };
    };
    const q1 = await partial(p1);
    const q2 = await partial(p2);
    const q3 = await partial(p3, h, 1024 * 1024);
    check('TUS partial uploads -> 201', q1.status === 201 && q2.status === 201 && q3.status === 201, [q1.status, q2.status, q3.status]);
    res = await fetch(`${URL_}${q2.path}`, { method: 'HEAD', headers: h });
    check('TUS HEAD of a partial upload: Upload-Concat: partial', res.status === 200 &&
      res.headers.get('upload-concat') === 'partial' && res.headers.get('upload-offset') === String(p2.length), res.status);
    r = await ua.from('private').list(A);
    check('TUS partial uploads are not objects', !r.error && !r.data.some((o) => o.name.startsWith('tus-concat')), r.error);
    const qx = await tusPost({ ...h, 'Upload-Concat': 'partial', 'Upload-Length': '100' });
    const qxPath = locPath(qx);
    const final = (headers, urls, name, extra = {}) => tusPost({ ...headers, ...extra, 'Upload-Concat': `final;${urls.join(' ')}`,
      'Upload-Metadata': meta('private', name, `,contentType ${b64('application/x-concat')}`) });
    res = await final(h, [q1.url, qxPath], `${A}/tus-concat-bad.bin`);
    check('TUS final with an unfinished partial -> 400', res.status === 400, res.status);
    res = await final(h, [q1.url], `${A}/tus-concat-bad.bin`, { 'Upload-Length': String(p1.length) });
    check('TUS final with Upload-Length -> 400', res.status === 400, res.status);
    res = await final(h, ['/storage/v1/upload/resumable/not-a-uuid'], `${A}/tus-concat-bad.bin`);
    check('TUS final with a bad URL -> 400', res.status === 400, res.status);
    res = await final(hB, [q2.url], `${B}/tus-concat-steal.bin`);
    check("TUS final with another user's partial -> 404", res.status === 404, res.status);
    const qb = await partial(Buffer.from('from B'), hB);
    res = await final(hB, [qb.url], `${A}/tus-concat-intrusion.bin`);
    check('TUS final refused by RLS (403)', res.status === 403, res.status);
    res = await fetch(`${URL_}${qb.path}`, { method: 'HEAD', headers: hB });
    check('TUS partial kept after a refused final', res.status === 200, res.status);
    const qs = await partial(Buffer.alloc(1500, 'a'));
    res = await tusPost({ ...h, 'Upload-Concat': `final;${qs.url} ${qs.url}`, 'Upload-Metadata': meta('limited', `${A}/concat.txt`, `,contentType ${b64('text/plain')}`) });
    check('TUS final over the bucket limit -> 413', res.status === 413, res.status);
    res = await final(h, [q1.url, q2.path, q3.url], `${A}/tus-concat.bin`);
    check('TUS final concatenation -> 201', res.status === 201 && res.headers.get('location'), [res.status, await res.text()]);
    r = await ua.from('private').download(`${A}/tus-concat.bin`);
    check('TUS concatenated object: sha256 round trip + type', !r.error &&
      sha(await blobBytes(r.data)) === sha(Buffer.concat([p1, p2, p3])) && r.data.type === 'application/x-concat', r.error);
    res = await fetch(`${URL_}${q1.path}`, { method: 'HEAD', headers: h });
    check('TUS partial uploads gone after concatenation', res.status === 404, res.status);
    res = await final(h, [q2.url], `${A}/tus-concat-again.bin`);
    check('TUS consumed partial cannot be used again -> 404', res.status === 404, res.status);
    const qd = await tusPost({ ...h, 'Upload-Concat': 'partial', 'Upload-Defer-Length': '1' });
    const qdPath = locPath(qd);
    res = await tusPatch(qdPath, { ...h, 'Upload-Offset': '0', 'Upload-Length': '3' }, Buffer.from('xyz'));
    res = await final(h, [qdPath, qdPath], `${A}/tus-concat-small.bin`);
    r = await ua.from('private').download(`${A}/tus-concat-small.bin`);
    check('TUS deferred-length partial, listed twice', res.status === 201 && !r.error && (await r.data.text()) === 'xyzxyz', [res.status, r.error]);
    for (const p of [qxPath, qs.path]) await fetch(`${URL_}${p}`, { method: 'DELETE', headers: h });
    res = await tusPost({ ...h, 'Upload-Concat': 'partial', 'Upload-Length': String(15 * 1024 * 1024) });
    const big1 = locPath(res);
    res = await tusPost({ ...h, 'Upload-Concat': 'partial', 'Upload-Length': String(15 * 1024 * 1024) });
    check('TUS partial uploads without a bucket: at most one object size together (413)', res.status === 413, res.status);
    res = await tusPost({ ...h, 'Upload-Concat': 'partial', 'Upload-Defer-Length': '1' });
    const big2 = locPath(res);
    res = await tusPatch(big2, { ...h, 'Upload-Offset': '0' }, Buffer.alloc(6 * 1024 * 1024));
    check('... also for deferred-length partial uploads (413)', res.status === 413, res.status);
    for (const p of [big1, big2]) await fetch(`${URL_}${p}`, { method: 'DELETE', headers: h });
    await fetch(`${URL_}${qb.path}`, { method: 'DELETE', headers: hB });
    r = await ua.from('private').remove([`${A}/tus-concat.bin`, `${A}/tus-concat-small.bin`, `${A}/tus-deferred.bin`, `${A}/tus-empty.bin`]);
    check('remove TUS objects', !r.error && r.data.length === 4, r.error || r.data);

    // ---- the official tus-js-client, if it is on NODE_PATH (npm install tus-js-client)
    let tus = null;
    try { tus = require('tus-js-client'); } catch (e) { console.log('# tus-js-client not found: its checks are skipped'); }
    if (tus) {
      const runTus = (data, opts) => new Promise((resolve) => {
        new tus.Upload(data, {
          endpoint: `${URL_}/storage/v1/upload/resumable`, headers: { ...authz, 'x-upsert': 'true' },
          chunkSize: 6 * 1024 * 1024, retryDelays: [], ...opts,
          onError: (e) => resolve(String(e)), onSuccess: () => resolve(null),
        }).start();
      });
      const td = crypto.randomBytes(9 * 1024 * 1024 + 11);
      const md = (name) => ({ bucketName: 'private', objectName: `${A}/${name}`, contentType: 'application/x-tusjs' });
      for (const [what, name, opts] of [['6MB chunks', 'tusjs.bin', {}],
        ['parallelUploads: 3 (concatenation)', 'tusjs-parallel.bin', { parallelUploads: 3 }],
        ['uploadLengthDeferred', 'tusjs-deferred.bin', { uploadLengthDeferred: true }]]) {
        const err = await runTus(td, { metadata: md(name), ...opts });
        r = await ua.from('private').download(`${A}/${name}`);
        check(`tus-js-client ${what}: sha256 round trip`, err === null && !r.error && sha(await blobBytes(r.data)) === sha(td), err || r.error);
      }
      r = await ua.from('private').remove([`${A}/tusjs.bin`, `${A}/tusjs-parallel.bin`, `${A}/tusjs-deferred.bin`]);
      check('remove tus-js-client objects', !r.error && r.data.length === 3, r.error || r.data);
    }
  }

  // ---------------- path safety (raw requests: fetch would normalise them)
  const auth = { Authorization: `Bearer ${process.env.API_SERVICE}`, 'Content-Type': 'text/plain' };
  for (const p of [`private/${A}/../${B}/x.txt`, `private/${A}/%2e%2e/${B}/x.txt`, `private/${A}/..%2f${B}/x.txt`,
    `private/${A}/a%00b.txt`, `private/${A}/a\\b.txt`, `private/${A}//x.txt`, `private/./x.txt`, `..%2fprivate/x.txt`,
    `%2e%2e/x.txt`, `private/${A}/%zz.txt`]) {
    const res2 = await raw('POST', `/storage/v1/object/${p}`, auth, 'x');
    check(`rejects unsafe path ${p}`, res2.status === 400, [res2.status, res2.body.toString()]);
  }
  {
    const longName = 'n'.repeat(1100);
    const res2 = await raw('POST', `/storage/v1/object/private/${longName}`, auth, 'x');
    check('rejects names over 1024 bytes', res2.status === 400, res2.status);
    const okName = `${A}/` + 'l'.repeat(900);
    const res3 = await raw('POST', `/storage/v1/object/private/${okName}`, auth, 'x');
    check('accepts long (900 byte) names', res3.status === 200, [res3.status, res3.body.toString()]);
  }
  r = await ua.from('private').upload(`${A}/ünïcödé file (1).txt`, 'unicode');
  check('unicode/space names', !r.error, r.error);
  r = await ua.from('private').download(`${A}/ünïcödé file (1).txt`);
  check('unicode/space names download', !r.error && (await r.data.text()) === 'unicode', r.error);

  // ---------------- remove / empty / delete buckets
  r = await ua.from('private').remove([`${A}/copy.bin`, `${A}/moved.txt`, `${A}/nope.txt`]);
  check('remove (2 of 3 exist)', !r.error && r.data.length === 2 && r.data.every((o) => o.name && o.id), r.error || r.data);
  r = await ua.from('private').download(`${A}/copy.bin`);
  check('removed object gone', r.error && r.error.status === 404, r.error);
  r = await svc.deleteBucket('private');
  check('deleteBucket non-empty -> 409', r.error && r.error.status === 409, r.error);
  r = await svc.emptyBucket('limited');
  check('emptyBucket', !r.error && r.data.message, r.error);
  r = await svc.deleteBucket('limited');
  check('deleteBucket', !r.error && r.data.message, r.error);
  r = await svc.getBucket('limited');
  check('deleted bucket gone', r.error && r.error.status === 404, r.error);
  r = await ua.deleteBucket('pub');
  check('deleteBucket refused for user', r.error && (r.error.status === 403 || r.error.status === 409), r.error);

  console.log(`# storage e2e: ${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
}

main().catch((e) => { console.error(e); process.exit(2); });
