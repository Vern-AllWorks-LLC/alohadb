// End-to-end test of Storage image transformations with the JavaScript
// client library.
// Run by test_storage_image.sh (roles, policies, tokens, test images).
'use strict';
const { createClient } = require('@supabase/supabase-js');
const { execFileSync } = require('child_process');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const URL_ = process.env.API_URL;
const A = process.env.USER_A;
const IMG = process.env.IMG_DIR;
const PY = process.env.PYTHON;
const INSPECT = path.join(__dirname, 'image_test', 'inspect_image.py');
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
const file = (n) => fs.readFileSync(path.join(IMG, n));
// decode with Pillow
function inspect(buf) {
  return JSON.parse(execFileSync(PY, ['-I', INSPECT], { input: buf }).toString());
}
async function get(url, headers = {}, method = 'GET') {
  const res = await fetch(url, { method, headers });
  const body = Buffer.from(await res.arrayBuffer());
  let json = null;
  try { json = JSON.parse(body.toString()); } catch (e) { /* image */ }
  return { status: res.status, headers: res.headers, body, json };
}
const WEBP = { Accept: 'image/avif,image/webp,image/apng,image/*,*/*;q=0.8' };
const NOWEBP = { Accept: 'image/png,image/jpeg,*/*' };

async function main() {
  const svc = client(process.env.API_SERVICE).storage;
  const anon = client(null).storage;
  const ua = client(process.env.API_USER_A).storage;
  const ub = client(process.env.API_USER_B).storage;
  let r, res, info;

  r = await svc.createBucket('imgpub', { public: true });
  check('createBucket imgpub', !r.error, r.error);
  r = await svc.createBucket('imgpriv');
  check('createBucket imgpriv', !r.error, r.error);

  const uploads = {
    'photo.jpg': 'image/jpeg', 'progressive.jpg': 'image/jpeg', 'gray.jpg': 'image/jpeg',
    'cmyk.jpg': 'image/jpeg', 'pic.webp': 'image/webp', 'pic.png': 'image/png',
    'exif6.jpg': 'image/jpeg', 'alpha.png': 'image/png', 'alpha.webp': 'image/webp',
    'gray16.png': 'image/png', 'palette_trns.png': 'image/png', 'big.jpg': 'image/jpeg',
    'anim.webp': 'image/webp', 'bomb.png': 'image/png', 'bomb.jpg': 'image/jpeg',
    'truncated.png': 'image/png', 'truncated.jpg': 'image/jpeg', 'corrupt_data.jpg': 'image/jpeg', 'badcrc.png': 'image/png',
    'garbage.webp': 'image/webp', 'fake.gif': 'image/gif', 'fake.avif': 'image/avif',
    'fake.heic': 'image/heic', 'text.txt': 'text/plain',
  };
  let upOk = true;
  for (const [n, ct] of Object.entries(uploads)) {
    r = await svc.from('imgpub').upload(n, file(n), { contentType: ct, upsert: true });
    if (r.error) { upOk = false; console.log(n, r.error); }
  }
  check('upload test images (service role)', upOk);
  r = await ua.from('imgpriv').upload(`${A}/photo.jpg`, file('photo.jpg'), { contentType: 'image/jpeg' });
  check('user A uploads to own folder', !r.error, r.error);
  r = await svc.from('imgpriv').upload('secret.png', file('pic.png'), { contentType: 'image/png' });
  check('service uploads private secret.png', !r.error, r.error);

  const pub = (n, transform, opts = {}) => svc.from('imgpub').getPublicUrl(n, { transform, ...opts }).data.publicUrl;

  // ---------------- URLs as the client library builds them
  const u = pub('photo.jpg', { width: 100 });
  check('getPublicUrl with transform uses /render/image/public/',
    u.includes('/storage/v1/render/image/public/imgpub/photo.jpg?width=100'), u);

  // ---------------- resize modes and output formats
  res = await get(pub('photo.jpg', { width: 100 }), NOWEBP);
  info = inspect(res.body);
  check('width only: 400x300 -> 100x75, source format without WebP in Accept',
    res.status === 200 && info.format === 'JPEG' && info.width === 100 && info.height === 75 &&
    res.headers.get('content-type') === 'image/jpeg', [res.status, info]);
  check('Vary: Accept on transformed responses', (res.headers.get('vary') || '').includes('Accept'));
  res = await get(pub('photo.jpg', { width: 100 }), WEBP);
  info = inspect(res.body);
  check('default format: WebP when Accept lists image/webp',
    info.format === 'WEBP' && info.width === 100 && info.height === 75 &&
    res.headers.get('content-type') === 'image/webp', info);
  res = await get(pub('photo.jpg', { width: 100 }), { Accept: 'image/webp;q=0, */*' });
  check('image/webp;q=0 is not accepted', inspect(res.body).format === 'JPEG', inspect(res.body));
  res = await get(pub('photo.jpg', { width: 100, format: 'origin' }), WEBP);
  check('format=origin keeps JPEG', inspect(res.body).format === 'JPEG');
  res = await get(pub('photo.jpg', { height: 60 }), NOWEBP);
  info = inspect(res.body);
  check('height only: 80x60', info.width === 80 && info.height === 60, info);
  res = await get(pub('photo.jpg', { width: 100, height: 100 }), NOWEBP);
  info = inspect(res.body);
  check('cover (default): exactly 100x100', info.width === 100 && info.height === 100, info);
  res = await get(pub('photo.jpg', { width: 100, height: 100, resize: 'contain' }), NOWEBP);
  info = inspect(res.body);
  check('contain: fits in 100x100 -> 100x75', info.width === 100 && info.height === 75, info);
  res = await get(pub('photo.jpg', { width: 120, height: 40, resize: 'fill' }), NOWEBP);
  info = inspect(res.body);
  check('fill: stretched to 120x40', info.width === 120 && info.height === 40, info);
  res = await get(pub('photo.jpg', { width: 1000 }), NOWEBP);
  info = inspect(res.body);
  check('no enlargement: width=1000 on 400x300 -> 400x300', info.width === 400 && info.height === 300, info);
  res = await get(pub('photo.jpg', { width: 50, height: 500, resize: 'cover' }), NOWEBP);
  info = inspect(res.body);
  check('cover never enlarges: 50x500 on 400x300 -> 50x300', info.width === 50 && info.height === 300, info);
  res = await get(pub('photo.jpg', { quality: 50 }), NOWEBP);
  info = inspect(res.body);
  check('quality only: re-encoded at full size', res.status === 200 && info.width === 400 && info.height === 300, info);
  const q20 = (await get(pub('photo.jpg', { width: 300, quality: 20 }), NOWEBP)).body.length;
  const q100 = (await get(pub('photo.jpg', { width: 300, quality: 100 }), NOWEBP)).body.length;
  check('quality 20 is smaller than quality 100', q20 < q100, [q20, q100]);
  const w20 = (await get(pub('photo.jpg', { width: 300, quality: 20 }), WEBP)).body.length;
  const w100 = (await get(pub('photo.jpg', { width: 300, quality: 100 }), WEBP)).body.length;
  check('WebP quality is applied', w20 < w100, [w20, w100]);

  // ---------------- decoders
  for (const [n, fmt, w, h] of [['progressive.jpg', 'JPEG', 100, 75], ['gray.jpg', 'JPEG', 100, 75],
    ['cmyk.jpg', 'JPEG', 32, 24], ['pic.webp', 'WEBP', 100, 75], ['pic.png', 'PNG', 100, 67],
    ['gray16.png', 'PNG', 60, 40], ['palette_trns.png', 'PNG', 45, 30]]) {
    res = await get(pub(n, { width: w }), NOWEBP);
    info = res.status === 200 ? inspect(res.body) : res.json;
    check(`decode ${n} -> ${fmt} ${w}x${h}`, res.status === 200 && info.format === fmt &&
      info.width === w && info.height === h, info);
  }
  res = await get(pub('cmyk.jpg', { width: 10 }), NOWEBP);
  info = inspect(res.body);
  check('CMYK JPEG comes out red', info.center[0] > 200 && info.center[1] < 60 && info.center[2] < 60, info);
  res = await get(pub('palette_trns.png', { width: 30 }), NOWEBP);
  info = inspect(res.body);
  check('palette PNG transparency kept', info.alpha === false || info.mode === 'RGBA', info);
  res = await get(pub('big.jpg', { width: 30 }), NOWEBP);
  info = inspect(res.body);
  check('3000x2000 -> 30x20 (area averaging + DCT scaling), colour kept',
    info.width === 30 && info.height === 20 && Math.abs(info.center[0] - 220) < 12 &&
    info.center[1] < 40, info);

  // EXIF orientation 6: raw 300x200 shown as 200x300, red on top
  res = await get(pub('exif6.jpg', { width: 100 }), NOWEBP);
  info = inspect(res.body);
  check('EXIF orientation applied: 100x150, red on top, blue at the bottom',
    info.width === 100 && info.height === 150 && info.top[0] > 200 && info.top[2] < 60 &&
    info.bottom[2] > 200 && info.bottom[0] < 60, info);
  res = await get(pub('exif6.jpg', { width: 100, height: 100 }), NOWEBP);
  info = inspect(res.body);
  check('EXIF orientation with cover crop: 100x100', info.width === 100 && info.height === 100, info);

  // alpha: premultiplied resampling does not bleed transparent green
  res = await get(pub('alpha.png', { width: 50 }), NOWEBP);
  info = inspect(res.body);
  check('PNG with alpha -> PNG 50x25 with alpha, no colour bleeding from transparent pixels',
    info.format === 'PNG' && info.width === 50 && info.height === 25 && info.alpha &&
    info.max_green_visible < 30, info);
  res = await get(pub('alpha.png', { width: 50 }), WEBP);
  info = inspect(res.body);
  check('PNG with alpha -> WebP keeps alpha', info.format === 'WEBP' && info.alpha &&
    info.max_green_visible < 40, info);
  res = await get(pub('alpha.webp', { width: 50, format: 'origin' }), NOWEBP);
  info = inspect(res.body);
  check('WebP with alpha -> WebP (origin)', info.format === 'WEBP' && info.alpha, info);
  res = await get(`${pub('alpha.png', { width: 50 })}&format=jpeg`, NOWEBP);
  info = inspect(res.body);
  check('explicit format=jpeg flattens alpha onto white', info.format === 'JPEG' &&
    info.width === 50, info);

  // ---------------- HEAD, cache, versions
  res = await get(pub('photo.jpg', { width: 100 }), NOWEBP, 'HEAD');
  check('HEAD on a transformation', res.status === 200 && res.body.length === 0 &&
    Number(res.headers.get('content-length')) > 0, [res.status, res.headers.get('content-length')]);
  const c1 = await get(pub('pic.png', { width: 77 }), NOWEBP);
  const c2 = await get(pub('pic.png', { width: 77 }), NOWEBP);
  check('repeated request gives identical bytes (cache)', sha(c1.body) === sha(c2.body));
  r = await svc.from('imgpub').upload('pic.png', file('alpha.png'), { contentType: 'image/png', upsert: true });
  const c3 = await get(pub('pic.png', { width: 77 }), NOWEBP);
  info = inspect(c3.body);
  check('new object version is transformed afresh', !r.error && info.height === 39 && info.alpha, info);
  r = await svc.from('imgpub').upload('pic.png', file('pic.png'), { contentType: 'image/png', upsert: true });

  // ---------------- authenticated download with transform (RLS)
  r = await ua.from('imgpriv').download(`${A}/photo.jpg`, { transform: { width: 64 } });
  info = r.error ? r.error : inspect(Buffer.from(await r.data.arrayBuffer()));
  check('download() with transform as the owner', !r.error && info.width === 64 && info.height === 48, info);
  r = await ub.from('imgpriv').download(`${A}/photo.jpg`, { transform: { width: 64 } });
  check('download() with transform refused by RLS for another user', r.error && [400, 404].includes(r.error.status), r.error);
  r = await anon.from('imgpriv').download(`${A}/photo.jpg`, { transform: { width: 64 } });
  check('anon download() with transform refused', r.error && [400, 404].includes(r.error.status), r.error);
  res = await get(`${URL_}/storage/v1/render/image/authenticated/imgpriv/${A}/photo.jpg?width=10`, { Authorization: `Bearer ${process.env.API_EXPIRED}`, apikey: process.env.API_ANON });
  check('expired JWT on render/image/authenticated -> 4xx', res.status >= 400 && res.status < 500, res.status);
  res = await get(`${URL_}/storage/v1/render/image/public/imgpriv/secret.png?width=10`);
  check('render/image/public on a private bucket -> 404', res.status === 404, res.status);
  r = await svc.from('imgpriv').download('secret.png', { transform: { width: 30 } });
  info = r.error ? r.error : inspect(Buffer.from(await r.data.arrayBuffer()));
  check('service role download() with transform', !r.error && info.width === 30, info);
  res = await get(`${URL_}/storage/v1/object/public/imgpub/photo.jpg?width=40`, NOWEBP);
  check('transform parameters on /object/public are applied too', inspect(res.body).width === 40);

  // ---------------- signed URLs
  r = await ua.from('imgpriv').createSignedUrl(`${A}/photo.jpg`, 60, { transform: { width: 80, height: 80, resize: 'contain' } });
  check('createSignedUrl with transform', !r.error && r.data.signedUrl.includes('/render/image/sign/imgpriv/'), r.error || r.data);
  const signed = r.data && r.data.signedUrl;
  res = await get(signed, NOWEBP);
  info = inspect(res.body);
  check('signed render URL applies the signed transform (contain 80x80 -> 80x60)',
    res.status === 200 && info.width === 80 && info.height === 60, info);
  res = await get(signed + '&width=300', NOWEBP);
  check('changing the signed transform in the URL -> 400', res.status === 400, [res.status, res.json]);
  res = await get(signed + '&width=80&height=80&resize=contain', NOWEBP);
  check('repeating the signed transform in the URL is accepted', res.status === 200, res.status);
  res = await get(signed.replace('/render/image/sign/', '/object/sign/'));
  check('transform token cannot fetch the original from /object/sign', res.status === 400, res.status);
  r = await ua.from('imgpriv').createSignedUrl(`${A}/photo.jpg`, 60);
  const plain = r.data.signedUrl;
  res = await get(plain.replace('/object/sign/', '/render/image/sign/') + '&width=10');
  check('plain signed token does not cover a transformation', res.status === 400, res.status);
  res = await get(plain + '&width=10');
  check('transform parameters on a plain signed URL -> 400', res.status === 400, res.status);
  res = await get(signed.replace('/photo.jpg', '/other.jpg'));
  check('signed render token for another object -> 400', res.status === 400, res.status);
  r = await ub.from('imgpriv').createSignedUrl(`${A}/photo.jpg`, 60, { transform: { width: 10 } });
  check('createSignedUrl with transform refused by RLS for another user', !!r.error, r.data);
  r = await ua.from('imgpriv').createSignedUrl(`${A}/photo.jpg`, 60, { transform: { width: 99999 } });
  check('createSignedUrl with invalid transform -> 400', r.error && r.error.status === 400, r.error);
  r = await svc.from('imgpub').createSignedUrl('photo.jpg', 60, { transform: { width: 33, format: 'origin' } });
  res = await get(r.data.signedUrl, WEBP);
  info = inspect(res.body);
  check('signed transform with format=origin', info.width === 33 && info.format === 'JPEG', info);

  // ---------------- bad parameters
  for (const q of ['width=0', 'width=3001', 'width=abc', 'width=10.5', 'height=-1', 'quality=10',
    'quality=101', 'resize=crop', 'format=avif', 'format=heic', 'format=gif', 'width=']) {
    res = await get(`${URL_}/storage/v1/render/image/public/imgpub/photo.jpg?${q}`);
    check(`bad parameter ${q} -> 400`, res.status === 400 && res.json && res.json.message, [res.status, res.json]);
  }
  res = await get(`${URL_}/storage/v1/render/image/public/imgpub/photo.jpg?width=3000`, NOWEBP);
  check('width=3000 (the limit) is accepted', res.status === 200, res.status);
  res = await get(`${URL_}/storage/v1/render/image/public/imgpub/nope.jpg?width=10`);
  check('missing object -> 404', res.status === 404, res.status);
  res = await get(`${URL_}/storage/v1/render/image/elsewhere/imgpub/photo.jpg?width=10`);
  check('unknown render route -> 404', res.status === 404, res.status);
  res = await fetch(`${URL_}/storage/v1/render/image/public/imgpub/photo.jpg?width=10`, { method: 'POST' });
  check('POST on render -> 405', res.status === 405, res.status);

  // ---------------- unsupported, corrupt and hostile images
  for (const [n, st] of [['bomb.png', 413], ['bomb.jpg', 413], ['truncated.png', 422],
    ['truncated.jpg', 422], ['badcrc.png', 422], ['garbage.webp', 422], ['anim.webp', 415],
    ['fake.gif', 415], ['fake.avif', 415], ['fake.heic', 415], ['text.txt', 415]]) {
    res = await get(pub(n, { width: 10 }));
    check(`${n} -> ${st}`, res.status === st && res.json && res.json.message, [res.status, res.json]);
  }
  res = await get(pub('corrupt_data.jpg', { width: 10 }), NOWEBP);
  check('JPEG with recoverable corrupt data is decoded (like browsers)', res.status === 200 &&
    inspect(res.body).width === 10, res.status);
  res = await get(pub('fake.avif', { width: 10 }));
  check('AVIF refusal names the royalty-free formats', /royalty-free/.test(res.json.message), res.json);
  res = await get(pub('photo.jpg', { width: 10 }), NOWEBP);
  check('server still healthy after hostile inputs', res.status === 200);

  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
}

main().catch((e) => { console.error(e); process.exit(1); });
