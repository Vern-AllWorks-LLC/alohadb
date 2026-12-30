/*-------------------------------------------------------------------------
 *
 * pg_js_prelude.js
 *	  Web-platform APIs for pg_js, written against the public WHATWG / W3C
 *	  specifications (Fetch, URL, Encoding, Console, Web Crypto, HTML timers).
 *
 *	  Evaluated once per JavaScript context as a function of `native`, the
 *	  object of C helpers defined in pg_js_native.c.  Defines the globals and
 *	  returns an object of internal helpers that only the C side holds.
 *
 *	  Not supported: streams (bodies are buffered), Blob URLs, FormData
 *	  multipart bodies, IDNA host names (use the ASCII/punycode form).
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_js/pg_js_prelude.js
 *
 *-------------------------------------------------------------------------
 */
(function (native) {
'use strict';

const G = globalThis;
const kState = Symbol('state');

function define(obj, name, value) {
	Object.defineProperty(obj, name, { value, writable: true, configurable: true, enumerable: false });
}

function toBytes(v) {
	if (v instanceof Uint8Array)
		return v;
	if (v instanceof ArrayBuffer)
		return new Uint8Array(v);
	if (ArrayBuffer.isView(v))
		return new Uint8Array(v.buffer, v.byteOffset, v.byteLength);
	return null;
}

function copyBytes(v) {
	const b = toBytes(v);
	return b ? new Uint8Array(b) : null;
}

/* ---------------------------------------------------------------
 * Encoding: TextEncoder / TextDecoder (UTF-8 only)
 * --------------------------------------------------------------- */
class TextEncoder {
	get encoding() { return 'utf-8'; }
	encode(input = '') { return native.utf8Encode(String(input)); }
	encodeInto(src, dest) {
		const b = native.utf8Encode(String(src));
		let n = Math.min(b.length, dest.length);
		/* do not split a UTF-8 sequence */
		while (n > 0 && n < b.length && (b[n] & 0xc0) === 0x80)
			n--;
		dest.set(b.subarray(0, n));
		const read = native.utf8Decode(b.subarray(0, n), false, true).length;
		return { read, written: n };
	}
}

class TextDecoder {
	constructor(label = 'utf-8', options = {}) {
		const l = String(label).trim().toLowerCase();
		if (l !== 'utf-8' && l !== 'utf8' && l !== 'unicode-1-1-utf-8')
			throw new RangeError(`TextDecoder: unsupported encoding "${label}" (only utf-8)`);
		this[kState] = { fatal: !!options.fatal, ignoreBOM: !!options.ignoreBOM };
	}
	get encoding() { return 'utf-8'; }
	get fatal() { return this[kState].fatal; }
	get ignoreBOM() { return this[kState].ignoreBOM; }
	decode(input, options) {
		if (input === undefined || input === null)
			return '';
		const b = toBytes(input);
		if (!b)
			throw new TypeError('TextDecoder.decode: argument must be a BufferSource');
		return native.utf8Decode(b, this[kState].fatal, this[kState].ignoreBOM);
	}
}

/* ---------------------------------------------------------------
 * Console -> server log
 * --------------------------------------------------------------- */
function inspect(v, depth, seen) {
	if (typeof v === 'string')
		return depth === 0 ? v : JSON.stringify(v);
	if (typeof v === 'bigint')
		return v + 'n';
	if (typeof v === 'symbol')
		return v.toString();
	if (typeof v === 'function')
		return `[Function: ${v.name || 'anonymous'}]`;
	if (v === null || typeof v !== 'object')
		return String(v);
	if (seen.has(v))
		return '[Circular]';
	if (v instanceof Error)
		return v.stack ? `${v.name}: ${v.message}\n${v.stack}`.trimEnd() : `${v.name}: ${v.message}`;
	if (v instanceof Date)
		return isNaN(v) ? 'Invalid Date' : v.toISOString();
	if (v instanceof RegExp)
		return String(v);
	if (depth > 4)
		return Array.isArray(v) ? '[Array]' : '[Object]';
	seen.add(v);
	try {
		if (Array.isArray(v))
			return '[ ' + v.map((x) => inspect(x, depth + 1, seen)).join(', ') + ' ]';
		if (ArrayBuffer.isView(v) && !(v instanceof DataView))
			return `${v.constructor.name}(${v.length}) [ ${Array.prototype.slice.call(v, 0, 64).join(', ')}${v.length > 64 ? ', ...' : ''} ]`;
		if (v instanceof Map)
			return `Map(${v.size}) { ` + [...v].map(([k, x]) => `${inspect(k, depth + 1, seen)} => ${inspect(x, depth + 1, seen)}`).join(', ') + ' }';
		if (v instanceof Set)
			return `Set(${v.size}) { ` + [...v].map((x) => inspect(x, depth + 1, seen)).join(', ') + ' }';
		if (typeof v.toString === 'function' && v.toString !== Object.prototype.toString &&
			(v instanceof URL || v instanceof URLSearchParams))
			return `${v.constructor.name} ${JSON.stringify(v.toString())}`;
		const keys = Object.keys(v);
		const name = v.constructor && v.constructor !== Object && v.constructor.name ? v.constructor.name + ' ' : '';
		if (keys.length === 0)
			return name + '{}';
		return name + '{ ' + keys.map((k) => `${/^[A-Za-z_$][\w$]*$/.test(k) ? k : JSON.stringify(k)}: ${inspect(v[k], depth + 1, seen)}`).join(', ') + ' }';
	} finally {
		seen.delete(v);
	}
}

function format(args) {
	let out = '';
	let i = 0;
	if (typeof args[0] === 'string' && args.length > 1) {
		out = args[0].replace(/%[sdifoOjc%]/g, (m) => {
			if (m === '%%')
				return '%';
			if (i + 1 >= args.length)
				return m;
			const a = args[++i];
			switch (m) {
				case '%s': return typeof a === 'string' ? a : inspect(a, 1, new Set());
				case '%d': case '%i': return typeof a === 'bigint' ? a + 'n' : String(m === '%i' ? Math.trunc(Number(a)) : Number(a));
				case '%f': return String(Number(a));
				case '%j': try { return JSON.stringify(a); } catch (e) { return '[Circular]'; }
				case '%c': return '';
				default: return inspect(a, 1, new Set());
			}
		});
		i++;
	}
	for (; i < args.length; i++)
		out += (out.length || i > 0 ? ' ' : '') + inspect(args[i], 0, new Set());
	return out;
}

const counters = new Map();
const timersLabel = new Map();
const console = {
	log: (...a) => native.log(0, format(a)),
	info: (...a) => native.log(0, format(a)),
	debug: (...a) => native.log(-1, format(a)),
	trace: (...a) => native.log(-1, format(a) + '\n' + (new Error().stack || '')),
	warn: (...a) => native.log(1, format(a)),
	error: (...a) => native.log(2, format(a)),
	assert: (cond, ...a) => { if (!cond) native.log(2, 'Assertion failed' + (a.length ? ': ' + format(a) : '')); },
	dir: (v) => native.log(0, inspect(v, 1, new Set())),
	table: (v) => native.log(0, inspect(v, 1, new Set())),
	count: (label = 'default') => { const n = (counters.get(label) || 0) + 1; counters.set(label, n); native.log(0, `${label}: ${n}`); },
	countReset: (label = 'default') => counters.delete(label),
	time: (label = 'default') => timersLabel.set(label, performance.now()),
	timeLog: (label = 'default', ...a) => native.log(0, `${label}: ${(performance.now() - (timersLabel.get(label) ?? performance.now())).toFixed(3)}ms` + (a.length ? ' ' + format(a) : '')),
	timeEnd: (label = 'default') => { console.timeLog(label); timersLabel.delete(label); },
	group: (...a) => { if (a.length) native.log(0, format(a)); },
	groupCollapsed: (...a) => { if (a.length) native.log(0, format(a)); },
	groupEnd: () => {},
};

/* ---------------------------------------------------------------
 * Timers (run while the runtime waits for a pending promise)
 * --------------------------------------------------------------- */
const timers = new Map();
let nextTimer = 1;

function addTimer(fn, ms, args, repeat) {
	if (typeof fn !== 'function')
		throw new TypeError('timer callback must be a function');
	ms = Math.max(0, Number(ms) || 0);
	const id = nextTimer++;
	timers.set(id, { fn, args, at: Date.now() + ms, every: repeat ? Math.max(1, ms) : 0, seq: id });
	return id;
}

function runTimers() {
	let best = null;
	let bestId = 0;
	for (const [id, t] of timers)
		if (best === null || t.at < best.at || (t.at === best.at && t.seq < best.seq)) {
			best = t;
			bestId = id;
		}
	if (best === null)
		return -1;
	const wait = best.at - Date.now();
	if (wait > 0)
		return wait;
	if (best.every) {
		best.at = Date.now() + best.every;
		best.seq = nextTimer++;
	} else
		timers.delete(bestId);
	try {
		best.fn(...best.args);
	} catch (e) {
		console.error('Uncaught (in timer)', e);
	}
	return 0;
}

/* ---------------------------------------------------------------
 * Base64 helpers
 * --------------------------------------------------------------- */
function b64encode(bytes) { return native.b64encode(bytes); }

/* ---------------------------------------------------------------
 * URLSearchParams
 * --------------------------------------------------------------- */
const hexdig = '0123456789ABCDEF';

function pctEncodeBytes(bytes, keep) {
	let s = '';
	for (const c of bytes) {
		if (keep(c))
			s += String.fromCharCode(c);
		else
			s += '%' + hexdig[c >> 4] + hexdig[c & 15];
	}
	return s;
}

function pctDecodeBytes(s) {
	const b = native.utf8Encode(s);
	const out = new Uint8Array(b.length);
	let n = 0;
	for (let i = 0; i < b.length; i++) {
		const c = b[i];
		if (c === 0x25 && i + 2 < b.length && isHex(b[i + 1]) && isHex(b[i + 2])) {
			out[n++] = parseInt(String.fromCharCode(b[i + 1], b[i + 2]), 16);
			i += 2;
		} else
			out[n++] = c;
	}
	return out.subarray(0, n);
}

function isHex(c) {
	return (c >= 0x30 && c <= 0x39) || (c >= 0x41 && c <= 0x46) || (c >= 0x61 && c <= 0x66);
}

function pctDecode(s) { return s.indexOf('%') < 0 ? s : native.utf8Decode(pctDecodeBytes(s), false, true); }

/* application/x-www-form-urlencoded byte serializer */
function formEncode(s) {
	const b = native.utf8Encode(String(s));
	let out = '';
	for (const c of b) {
		if (c === 0x20)
			out += '+';
		else if ((c >= 0x30 && c <= 0x39) || (c >= 0x41 && c <= 0x5a) || (c >= 0x61 && c <= 0x7a) ||
				 c === 0x2a || c === 0x2d || c === 0x2e || c === 0x5f)
			out += String.fromCharCode(c);
		else
			out += '%' + hexdig[c >> 4] + hexdig[c & 15];
	}
	return out;
}

function formParse(s) {
	const list = [];
	for (const part of s.split('&')) {
		if (part === '')
			continue;
		const eq = part.indexOf('=');
		const name = eq < 0 ? part : part.slice(0, eq);
		const value = eq < 0 ? '' : part.slice(eq + 1);
		list.push([pctDecode(name.replace(/\+/g, ' ')), pctDecode(value.replace(/\+/g, ' '))]);
	}
	return list;
}

function usv(s) { return String(s).toWellFormed ? String(s).toWellFormed() : String(s); }

class URLSearchParams {
	constructor(init = '') {
		this[kState] = { list: [], url: null };
		const list = this[kState].list;
		if (init instanceof URLSearchParams)
			for (const [k, v] of init[kState].list)
				list.push([k, v]);
		else if (init !== null && typeof init === 'object') {
			if (typeof init[Symbol.iterator] === 'function') {
				for (const pair of init) {
					const p = [...pair];
					if (p.length !== 2)
						throw new TypeError('URLSearchParams: each pair must have exactly two items');
					list.push([usv(p[0]), usv(p[1])]);
				}
			} else
				for (const k of Object.keys(init))
					list.push([usv(k), usv(init[k])]);
		} else {
			let s = usv(init);
			if (s.startsWith('?'))
				s = s.slice(1);
			list.push(...formParse(s));
		}
	}
	_update() {
		const u = this[kState].url;
		if (u) {
			const q = this.toString();
			u[kState].query = q === '' ? null : q;
		}
	}
	get size() { return this[kState].list.length; }
	append(name, value) { this[kState].list.push([usv(name), usv(value)]); this._update(); }
	delete(name, value) {
		name = usv(name);
		this[kState].list = this[kState].list.filter(([k, v]) => !(k === name && (value === undefined || v === usv(value))));
		this._update();
	}
	get(name) { name = usv(name); const p = this[kState].list.find(([k]) => k === name); return p ? p[1] : null; }
	getAll(name) { name = usv(name); return this[kState].list.filter(([k]) => k === name).map(([, v]) => v); }
	has(name, value) { name = usv(name); return this[kState].list.some(([k, v]) => k === name && (value === undefined || v === usv(value))); }
	set(name, value) {
		name = usv(name);
		value = usv(value);
		const list = this[kState].list;
		const i = list.findIndex(([k]) => k === name);
		if (i < 0)
			list.push([name, value]);
		else {
			list[i][1] = value;
			this[kState].list = list.filter(([k], j) => j <= i || k !== name);
		}
		this._update();
	}
	sort() {
		this[kState].list = this[kState].list
			.map((p, i) => [p, i])
			.sort((a, b) => (a[0][0] < b[0][0] ? -1 : a[0][0] > b[0][0] ? 1 : a[1] - b[1]))
			.map(([p]) => p);
		this._update();
	}
	forEach(cb, thisArg) { for (const [k, v] of this[kState].list) cb.call(thisArg, v, k, this); }
	*entries() { for (const [k, v] of this[kState].list) yield [k, v]; }
	*keys() { for (const [k] of this[kState].list) yield k; }
	*values() { for (const [, v] of this[kState].list) yield v; }
	[Symbol.iterator]() { return this.entries(); }
	toString() { return this[kState].list.map(([k, v]) => formEncode(k) + '=' + formEncode(v)).join('&'); }
	get [Symbol.toStringTag]() { return 'URLSearchParams'; }
}
Object.defineProperty(URLSearchParams.prototype, '_update', { enumerable: false });

/* ---------------------------------------------------------------
 * URL (WHATWG URL Standard; special and non-special schemes, no IDNA)
 * --------------------------------------------------------------- */
const specialPorts = { 'ftp:': '21', 'file:': null, 'http:': '80', 'https:': '443', 'ws:': '80', 'wss:': '443' };

function isSpecial(scheme) { return Object.prototype.hasOwnProperty.call(specialPorts, scheme); }

const C0 = (c) => c < 0x20 || c > 0x7e;
const fragmentKeep = (c) => !(C0(c) || c === 0x20 || c === 0x22 || c === 0x3c || c === 0x3e || c === 0x60);
const queryKeep = (c) => !(C0(c) || c === 0x20 || c === 0x22 || c === 0x23 || c === 0x3c || c === 0x3e);
const specialQueryKeep = (c) => queryKeep(c) && c !== 0x27;
const pathKeep = (c) => queryKeep(c) && c !== 0x3f && c !== 0x60 && c !== 0x7b && c !== 0x7d;
const userinfoKeep = (c) => pathKeep(c) && !(c === 0x2f || c === 0x3a || c === 0x3b || c === 0x3d || c === 0x40 ||
											 (c >= 0x5b && c <= 0x5e) || c === 0x7c);
const opaqueKeep = (c) => !C0(c);

/* per encode set: a table of the ASCII bytes kept as they are */
const keepTables = new Map();

function enc(s, keep) {
	let t = keepTables.get(keep);
	if (t === undefined) {
		t = new Uint8Array(128);
		for (let c = 0; c < 128; c++)
			t[c] = keep(c) ? 1 : 0;
		keepTables.set(keep, t);
	}
	/* fast path: nothing to escape */
	for (let i = 0; i < s.length; i++) {
		const c = s.charCodeAt(i);
		if (c >= 0x80 || t[c] === 0)
			return pctEncodeBytes(native.utf8Encode(s), (b) => b < 0x80 && t[b] === 1);
	}
	return s;
}

function parseHost(input, special) {
	if (input.startsWith('[')) {
		if (!input.endsWith(']') || !/^\[[0-9A-Fa-f:.]+\]$/.test(input))
			throw new TypeError('Invalid URL: bad IPv6 address');
		return input.toLowerCase();
	}
	if (!special) {
		if (/[\x00\t\n\r #/:<>?@[\\\]^|]/.test(input))
			throw new TypeError('Invalid URL: forbidden host code point');
		return enc(input, (c) => !C0(c));
	}
	const host = pctDecode(input).toLowerCase();
	if (host === '')
		throw new TypeError('Invalid URL: empty host');
	if (/[^\x21-\x7e]/.test(host))
		throw new TypeError('Invalid URL: non-ASCII host names are not supported (use the punycode form)');
	if (/[\x00-\x20#%/:<>?@[\\\]^|\x7f]/.test(host))
		throw new TypeError('Invalid URL: forbidden host code point');
	/* IPv4 in decimal, octal or hex parts is normalized to dotted decimal */
	const parts = host.split('.');
	if (parts[parts.length - 1] === '' && parts.length > 1)
		parts.pop();
	const last = parts[parts.length - 1];
	if (/^(0x[0-9a-f]*|\d+)$/.test(last)) {
		const nums = parts.map((p) => {
			if (/^0x[0-9a-f]*$/.test(p)) return p.length === 2 ? 0 : parseInt(p.slice(2), 16);
			if (/^0[0-7]+$/.test(p)) return parseInt(p.slice(1), 8);
			if (/^\d+$/.test(p)) return parseInt(p, 10);
			return NaN;
		});
		if (nums.some((n) => isNaN(n)) || parts.length > 4)
			throw new TypeError('Invalid URL: bad IPv4 address');
		let v = nums[nums.length - 1];
		if (nums.slice(0, -1).some((n) => n > 255) || v >= 256 ** (5 - nums.length))
			throw new TypeError('Invalid URL: bad IPv4 address');
		for (let i = 0; i < nums.length - 1; i++)
			v += nums[i] * 256 ** (3 - i);
		return [v >>> 24, (v >>> 16) & 255, (v >>> 8) & 255, v & 255].join('.');
	}
	return host;
}

function normalizePath(segments, special) {
	const out = [];
	for (let i = 0; i < segments.length; i++) {
		const seg = segments[i];
		const low = seg.toLowerCase();
		const isLast = i === segments.length - 1;
		if (low === '..' || low === '.%2e' || low === '%2e.' || low === '%2e%2e') {
			out.pop();
			if (isLast)
				out.push('');
		} else if (low === '.' || low === '%2e') {
			if (isLast)
				out.push('');
		} else
			out.push(enc(seg, pathKeep));
	}
	return out;
}

function parseURL(input, base) {
	input = String(input).replace(/^[\x00-\x20]+|[\x00-\x20]+$/g, '').replace(/[\t\n\r]/g, '');
	const r = { scheme: '', username: '', password: '', host: null, port: '', path: [], opaque: null, query: null, fragment: null };
	let rest = input;
	const hashAt = rest.indexOf('#');
	if (hashAt >= 0) {
		r.fragment = enc(rest.slice(hashAt + 1), fragmentKeep);
		rest = rest.slice(0, hashAt);
	}
	const m = /^([A-Za-z][A-Za-z0-9+.-]*):/.exec(rest);
	if (m) {
		r.scheme = m[1].toLowerCase() + ':';
		rest = rest.slice(m[0].length);
		const special = isSpecial(r.scheme);
		if (special && base && base.scheme === r.scheme && !/^[/\\]/.test(rest))
			return relative(r, rest, base);
		if (special) {
			rest = rest.replace(/^[/\\]*/, '');
			return authority(r, rest, true);
		}
		if (rest.startsWith('//'))
			return authority(r, rest.slice(2), false);
		if (rest.startsWith('/'))
			return pathQuery(r, rest, false);
		/* opaque path (mailto:, data:, urn:, ...) */
		const q = rest.indexOf('?');
		r.opaque = enc(q >= 0 ? rest.slice(0, q) : rest, opaqueKeep);
		if (q >= 0)
			r.query = enc(rest.slice(q + 1), queryKeep);
		return r;
	}
	if (!base)
		throw new TypeError(`Invalid URL: ${JSON.stringify(input)}`);
	if (base.opaque !== null) {
		if (hashAt === 0 && rest === '') {
			Object.assign(r, base, { fragment: r.fragment });
			return r;
		}
		throw new TypeError(`Invalid URL: ${JSON.stringify(input)}`);
	}
	r.scheme = base.scheme;
	return relative(r, rest, base);
}

function relative(r, rest, base) {
	const special = isSpecial(r.scheme);
	const slashRe = special ? /^[/\\]{2}/ : /^\/\//;
	if (slashRe.test(rest))
		return authority(r, rest.slice(2), special);
	r.username = base.username;
	r.password = base.password;
	r.host = base.host;
	r.port = base.port;
	if (rest === '') {
		r.path = base.path.slice();
		r.query = base.query;
		return r;
	}
	if (rest[0] === '/' || (special && rest[0] === '\\'))
		return pathQuery(r, rest, special);
	if (rest[0] === '?') {
		r.path = base.path.slice();
		r.query = enc(rest.slice(1), special ? specialQueryKeep : queryKeep);
		return r;
	}
	const dir = base.path.slice(0, -1);
	return pathQuery(r, '/' + dir.join('/') + (dir.length ? '/' : '') + rest, special);
}

function authority(r, rest, special) {
	let end = rest.search(special ? /[/\\?]/ : /[/?]/);
	if (end < 0)
		end = rest.length;
	let auth = rest.slice(0, end);
	rest = rest.slice(end);
	const at = auth.lastIndexOf('@');
	if (at >= 0) {
		const ui = auth.slice(0, at);
		auth = auth.slice(at + 1);
		const colon = ui.indexOf(':');
		r.username = enc(colon >= 0 ? ui.slice(0, colon) : ui, userinfoKeep);
		r.password = colon >= 0 ? enc(ui.slice(colon + 1), userinfoKeep) : '';
	}
	const pm = /^(\[[^\]]*\]|[^:]*)(?::(.*))?$/.exec(auth);
	const hostPart = pm[1];
	if (pm[2] !== undefined && pm[2] !== '') {
		if (!/^\d+$/.test(pm[2]) || Number(pm[2]) > 65535)
			throw new TypeError('Invalid URL: bad port');
		const p = String(Number(pm[2]));
		r.port = specialPorts[r.scheme] === p ? '' : p;
	}
	if (hostPart === '' && special && r.scheme !== 'file:')
		throw new TypeError('Invalid URL: missing host');
	r.host = hostPart === '' ? '' : parseHost(hostPart, special);
	return pathQuery(r, rest, special);
}

function pathQuery(r, rest, special) {
	const q = rest.indexOf('?');
	let path = q >= 0 ? rest.slice(0, q) : rest;
	if (q >= 0)
		r.query = enc(rest.slice(q + 1), special ? specialQueryKeep : queryKeep);
	if (special)
		path = path.replace(/\\/g, '/');
	if (path === '')
		r.path = special ? [''] : [];
	else
		r.path = normalizePath(path.replace(/^\//, '').split('/'), special);
	return r;
}

function serializePath(r) {
	if (r.opaque !== null)
		return r.opaque;
	if (r.host === null && r.path.length > 1 && r.path[0] === '')
		return '/.' + '/' + r.path.join('/');
	return r.path.length ? '/' + r.path.join('/') : '';
}

function serialize(r, noFragment) {
	let s = r.scheme;
	if (r.host !== null) {
		s += '//';
		if (r.username !== '' || r.password !== '')
			s += r.username + (r.password !== '' ? ':' + r.password : '') + '@';
		s += r.host + (r.port !== '' ? ':' + r.port : '');
	}
	s += serializePath(r);
	if (r.query !== null)
		s += '?' + r.query;
	if (!noFragment && r.fragment !== null)
		s += '#' + r.fragment;
	return s;
}

class URL {
	constructor(url, base) {
		let b = null;
		if (base !== undefined)
			b = base instanceof URL ? base[kState] : parseURL(String(base), null);
		this[kState] = parseURL(url instanceof URL ? url.href : String(url), b);
		this[kState].params = null;
	}
	static canParse(url, base) { try { new URL(url, base); return true; } catch (e) { return false; } }
	static parse(url, base) { try { return new URL(url, base); } catch (e) { return null; } }
	_set(fn) {
		const s = this[kState];
		const params = s.params;
		Object.assign(s, fn(s));
		s.params = params;
		if (params)
			params[kState].list = s.query ? formParse(s.query) : [];
	}
	get href() { return serialize(this[kState]); }
	set href(v) { this._set(() => parseURL(String(v), null)); }
	get origin() {
		const s = this[kState];
		if (s.scheme === 'blob:') {
			try { return new URL(serializePath(s)).origin; } catch (e) { return 'null'; }
		}
		if (!isSpecial(s.scheme) || s.scheme === 'file:')
			return 'null';
		return s.scheme + '//' + s.host + (s.port !== '' ? ':' + s.port : '');
	}
	get protocol() { return this[kState].scheme; }
	set protocol(v) {
		const scheme = String(v).replace(/:.*$/, '').toLowerCase() + ':';
		if (!/^[a-z][a-z0-9+.-]*:$/.test(scheme) || isSpecial(scheme) !== isSpecial(this[kState].scheme))
			return;
		this._set((s) => {
			const port = s.port === '' && specialPorts[s.scheme] ? specialPorts[s.scheme] : s.port;
			return { scheme, port: specialPorts[scheme] === port ? '' : port };
		});
	}
	get username() { return this[kState].username; }
	set username(v) { if (this[kState].host) this[kState].username = enc(String(v), userinfoKeep); }
	get password() { return this[kState].password; }
	set password(v) { if (this[kState].host) this[kState].password = enc(String(v), userinfoKeep); }
	get host() { const s = this[kState]; return s.host === null ? '' : s.host + (s.port !== '' ? ':' + s.port : ''); }
	set host(v) {
		const s = this[kState];
		if (s.opaque !== null) return;
		try {
			const t = parseURL(s.scheme + '//' + String(v) + '/', null);
			this._set(() => ({ host: t.host, port: t.port }));
		} catch (e) { /* ignored, per spec */ }
	}
	get hostname() { return this[kState].host ?? ''; }
	set hostname(v) {
		const s = this[kState];
		if (s.opaque !== null) return;
		try {
			const t = parseURL(s.scheme + '//' + String(v).replace(/:.*$/, '') + '/', null);
			this._set(() => ({ host: t.host }));
		} catch (e) { /* ignored */ }
	}
	get port() { return this[kState].port; }
	set port(v) {
		const s = this[kState];
		if (s.host === null || s.host === '' || s.scheme === 'file:') return;
		const p = String(v).match(/^\d*/)[0];
		if (p === '') { s.port = ''; return; }
		if (Number(p) > 65535) return;
		s.port = specialPorts[s.scheme] === String(Number(p)) ? '' : String(Number(p));
	}
	get pathname() { return serializePath(this[kState]); }
	set pathname(v) {
		const s = this[kState];
		if (s.opaque !== null) return;
		const special = isSpecial(s.scheme);
		let p = String(v);
		if (special) p = p.replace(/\\/g, '/');
		if (!p.startsWith('/')) p = '/' + p;
		s.path = normalizePath(p.slice(1).split('/'), special);
	}
	get search() { const q = this[kState].query; return q === null || q === '' ? '' : '?' + q; }
	set search(v) {
		let q = String(v);
		if (q.startsWith('?')) q = q.slice(1);
		this._set((s) => ({ query: q === '' ? null : enc(q, isSpecial(s.scheme) ? specialQueryKeep : queryKeep) }));
	}
	get searchParams() {
		const s = this[kState];
		if (!s.params) {
			s.params = new URLSearchParams(s.query ?? '');
			s.params[kState].url = this;
		}
		return s.params;
	}
	get hash() { const f = this[kState].fragment; return f === null || f === '' ? '' : '#' + f; }
	set hash(v) {
		let f = String(v);
		if (f.startsWith('#')) f = f.slice(1);
		this[kState].fragment = f === '' ? null : enc(f, fragmentKeep);
	}
	toString() { return this.href; }
	toJSON() { return this.href; }
	get [Symbol.toStringTag]() { return 'URL'; }
}
Object.defineProperty(URL.prototype, '_set', { enumerable: false });

/* ---------------------------------------------------------------
 * Headers
 * --------------------------------------------------------------- */
const tokenRe = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;

function checkName(name) {
	name = String(name);
	if (!tokenRe.test(name))
		throw new TypeError(`Invalid header name: ${JSON.stringify(name)}`);
	return name.toLowerCase();
}

function checkValue(value) {
	value = String(value).replace(/^[\t\n\r ]+|[\t\n\r ]+$/g, '');
	if (/[\0\r\n]/.test(value))
		throw new TypeError('Invalid header value');
	return value;
}

class Headers {
	constructor(init) {
		this[kState] = { list: [], guard: 'none' };
		if (init === undefined || init === null)
			return;
		if (init instanceof Headers) {
			for (const [k, v] of init[kState].list)
				this[kState].list.push([k, v]);
		} else if (typeof init === 'object' && typeof init[Symbol.iterator] === 'function') {
			for (const pair of init) {
				const p = [...pair];
				if (p.length !== 2)
					throw new TypeError('Headers: each header must be a [name, value] pair');
				this.append(p[0], p[1]);
			}
		} else if (typeof init === 'object') {
			for (const k of Object.keys(init))
				this.append(k, init[k]);
		} else
			throw new TypeError('Headers: invalid init');
	}
	_check() {
		if (this[kState].guard === 'immutable')
			throw new TypeError('Headers are immutable');
	}
	append(name, value) {
		this._check();
		this[kState].list.push([checkName(name), checkValue(value)]);
	}
	delete(name) {
		this._check();
		name = checkName(name);
		this[kState].list = this[kState].list.filter(([k]) => k !== name);
	}
	get(name) {
		name = checkName(name);
		const vals = this[kState].list.filter(([k]) => k === name).map(([, v]) => v);
		return vals.length ? vals.join(', ') : null;
	}
	getSetCookie() { return this[kState].list.filter(([k]) => k === 'set-cookie').map(([, v]) => v); }
	has(name) { name = checkName(name); return this[kState].list.some(([k]) => k === name); }
	set(name, value) {
		this._check();
		name = checkName(name);
		value = checkValue(value);
		const list = this[kState].list;
		const i = list.findIndex(([k]) => k === name);
		if (i < 0)
			list.push([name, value]);
		else {
			list[i] = [name, value];
			this[kState].list = list.filter(([k], j) => j <= i || k !== name);
		}
	}
	_sorted() {
		const names = [...new Set(this[kState].list.map(([k]) => k))].sort();
		const out = [];
		for (const n of names) {
			if (n === 'set-cookie')
				for (const v of this.getSetCookie())
					out.push([n, v]);
			else
				out.push([n, this.get(n)]);
		}
		return out;
	}
	forEach(cb, thisArg) { for (const [k, v] of this._sorted()) cb.call(thisArg, v, k, this); }
	*entries() { yield* this._sorted(); }
	*keys() { for (const [k] of this._sorted()) yield k; }
	*values() { for (const [, v] of this._sorted()) yield v; }
	[Symbol.iterator]() { return this.entries(); }
	get [Symbol.toStringTag]() { return 'Headers'; }
}
for (const m of ['_check', '_sorted'])
	Object.defineProperty(Headers.prototype, m, { enumerable: false });

/* ---------------------------------------------------------------
 * Blob (in-memory) and AbortController
 * --------------------------------------------------------------- */
class Blob {
	constructor(parts = [], options = {}) {
		const chunks = [];
		let n = 0;
		for (const p of parts) {
			const b = p instanceof Blob ? p[kState].bytes : (toBytes(p) || native.utf8Encode(String(p)));
			chunks.push(b);
			n += b.length;
		}
		const bytes = new Uint8Array(n);
		let o = 0;
		for (const c of chunks) {
			bytes.set(c, o);
			o += c.length;
		}
		this[kState] = { bytes, type: options.type ? String(options.type).toLowerCase() : '' };
	}
	get size() { return this[kState].bytes.length; }
	get type() { return this[kState].type; }
	slice(start = 0, end = this.size, type = '') {
		const b = new Blob([], { type });
		b[kState].bytes = this[kState].bytes.slice(start, end);
		return b;
	}
	async text() { return native.utf8Decode(this[kState].bytes, false, false); }
	async arrayBuffer() { return this[kState].bytes.slice().buffer; }
	async bytes() { return this[kState].bytes.slice(); }
	get [Symbol.toStringTag]() { return 'Blob'; }
}

class File extends Blob {
	constructor(parts, name, options = {}) {
		super(parts, options);
		this[kState].name = String(name);
		this[kState].lastModified = options.lastModified ?? Date.now();
	}
	get name() { return this[kState].name; }
	get lastModified() { return this[kState].lastModified; }
}

class AbortSignal {
	constructor() { this[kState] = { aborted: false, reason: undefined, listeners: [] }; this.onabort = null; }
	get aborted() { return this[kState].aborted; }
	get reason() { return this[kState].reason; }
	throwIfAborted() { if (this.aborted) throw this.reason; }
	addEventListener(type, fn) { if (type === 'abort') this[kState].listeners.push(fn); }
	removeEventListener(type, fn) { this[kState].listeners = this[kState].listeners.filter((f) => f !== fn); }
	static abort(reason) { const c = new AbortController(); c.abort(reason); return c.signal; }
	static timeout(ms) {
		const c = new AbortController();
		addTimer(() => c.abort(new DOMException('The operation timed out.', 'TimeoutError')), ms, [], false);
		return c.signal;
	}
}

class AbortController {
	constructor() { this[kState] = new AbortSignal(); }
	get signal() { return this[kState]; }
	abort(reason = new DOMException('This operation was aborted', 'AbortError')) {
		const s = this[kState];
		if (s[kState].aborted)
			return;
		s[kState].aborted = true;
		s[kState].reason = reason;
		const ev = { type: 'abort', target: s };
		if (typeof s.onabort === 'function')
			s.onabort(ev);
		for (const fn of s[kState].listeners)
			fn.call(s, ev);
	}
}

/* ---------------------------------------------------------------
 * Body (shared by Request and Response)
 * --------------------------------------------------------------- */
function extractBody(body) {
	if (body === undefined || body === null)
		return { bytes: null, type: null };
	if (typeof body === 'string')
		return { bytes: native.utf8Encode(body), type: 'text/plain;charset=UTF-8' };
	if (body instanceof URLSearchParams)
		return { bytes: native.utf8Encode(body.toString()), type: 'application/x-www-form-urlencoded;charset=UTF-8' };
	if (body instanceof Blob)
		return { bytes: body[kState].bytes.slice(), type: body.type || null };
	const b = copyBytes(body);
	if (b)
		return { bytes: b, type: null };
	if (typeof FormData !== 'undefined' && body instanceof FormData)
		return { bytes: native.utf8Encode(new URLSearchParams([...body].map(([k, v]) => [k, String(v)])).toString()),
				 type: 'application/x-www-form-urlencoded;charset=UTF-8' };
	if (typeof body === 'object' && typeof body.getReader === 'function')
		throw new TypeError('ReadableStream bodies are not supported; pass a string or bytes');
	return { bytes: native.utf8Encode(String(body)), type: 'text/plain;charset=UTF-8' };
}

class FormData {
	constructor() { this[kState] = []; }
	append(k, v) { this[kState].push([String(k), v instanceof Blob ? v : String(v)]); }
	set(k, v) { this.delete(k); this.append(k, v); }
	delete(k) { this[kState] = this[kState].filter(([n]) => n !== String(k)); }
	get(k) { const p = this[kState].find(([n]) => n === String(k)); return p ? p[1] : null; }
	getAll(k) { return this[kState].filter(([n]) => n === String(k)).map(([, v]) => v); }
	has(k) { return this[kState].some(([n]) => n === String(k)); }
	*entries() { yield* this[kState]; }
	*keys() { for (const [k] of this[kState]) yield k; }
	*values() { for (const [, v] of this[kState]) yield v; }
	forEach(cb, thisArg) { for (const [k, v] of this[kState]) cb.call(thisArg, v, k, this); }
	[Symbol.iterator]() { return this.entries(); }
}

const BodyMixin = {
	get bodyUsed() { return this[kState].used; },
	get body() {
		const st = this[kState];
		if (st.bytes === null)
			return null;
		const self = this;
		let done = false;
		return {
			locked: false,
			getReader() {
				return {
					read() {
						if (done)
							return Promise.resolve({ value: undefined, done: true });
						done = true;
						return Promise.resolve({ value: self._consume(), done: false });
					},
					releaseLock() {},
					cancel() { done = true; return Promise.resolve(); },
				};
			},
			async *[Symbol.asyncIterator]() { if (!done) { done = true; yield self._consume(); } },
		};
	},
	_consume() {
		const st = this[kState];
		if (st.used)
			throw new TypeError('Body has already been used');
		st.used = true;
		return st.bytes === null ? new Uint8Array(0) : st.bytes;
	},
	async arrayBuffer() { const b = this._consume(); return b.buffer.byteLength === b.length ? b.buffer : b.slice().buffer; },
	async bytes() { return this._consume(); },
	async text() { return native.utf8Decode(this._consume(), false, false); },
	async json() { return JSON.parse(native.utf8Decode(this._consume(), false, false)); },
	async blob() { return new Blob([this._consume()], { type: this.headers.get('content-type') || '' }); },
	async formData() {
		const ct = (this.headers.get('content-type') || '').toLowerCase();
		if (!ct.startsWith('application/x-www-form-urlencoded'))
			throw new TypeError('formData(): only application/x-www-form-urlencoded bodies are supported');
		const fd = new FormData();
		for (const [k, v] of formParse(native.utf8Decode(this._consume(), false, false)))
			fd.append(k, v);
		return fd;
	},
};

function mixBody(cls) {
	for (const k of Object.getOwnPropertyNames(BodyMixin)) {
		const d = Object.getOwnPropertyDescriptor(BodyMixin, k);
		d.enumerable = false;
		Object.defineProperty(cls.prototype, k, d);
	}
}

/* ---------------------------------------------------------------
 * Request
 * --------------------------------------------------------------- */
const normalMethods = ['DELETE', 'GET', 'HEAD', 'OPTIONS', 'POST', 'PUT', 'PATCH'];

class Request {
	constructor(input, init = {}) {
		let src = null;
		let url;
		if (input instanceof Request) {
			src = input;
			url = input.url;
		} else
			url = new URL(String(input), G.location ? G.location.href : undefined).href;
		let method = init.method !== undefined ? String(init.method) : src ? src.method : 'GET';
		if (!tokenRe.test(method))
			throw new TypeError(`Invalid method: ${method}`);
		if (normalMethods.includes(method.toUpperCase()))
			method = method.toUpperCase();
		if (['CONNECT', 'TRACE', 'TRACK'].includes(method.toUpperCase()))
			throw new TypeError(`Forbidden method: ${method}`);
		const headers = new Headers(init.headers !== undefined ? init.headers : src ? src.headers : undefined);
		let bytes = null;
		if (init.body !== undefined && init.body !== null) {
			if (method === 'GET' || method === 'HEAD')
				throw new TypeError('Request with GET/HEAD method cannot have a body');
			const b = extractBody(init.body);
			bytes = b.bytes;
			if (b.type && !headers.has('content-type'))
				headers.set('content-type', b.type);
		} else if (src && init.body === undefined) {
			bytes = src[kState].bytes;
			if (bytes !== null)
				src._consume();
		}
		this[kState] = {
			url, method, headers, bytes, used: false,
			redirect: init.redirect || (src ? src.redirect : 'follow'),
			signal: init.signal || (src ? src.signal : new AbortSignal()),
		};
	}
	get url() { return this[kState].url; }
	get method() { return this[kState].method; }
	get headers() { return this[kState].headers; }
	get redirect() { return this[kState].redirect; }
	get signal() { return this[kState].signal; }
	get cache() { return 'default'; }
	get credentials() { return 'same-origin'; }
	get mode() { return 'cors'; }
	get destination() { return ''; }
	get referrer() { return 'about:client'; }
	get integrity() { return ''; }
	get keepalive() { return false; }
	clone() {
		if (this[kState].used)
			throw new TypeError('Body has already been used');
		const r = new Request(this.url, { method: this.method, headers: this.headers, redirect: this.redirect, signal: this.signal });
		r[kState].bytes = this[kState].bytes;
		return r;
	}
	get [Symbol.toStringTag]() { return 'Request'; }
}
mixBody(Request);

/* ---------------------------------------------------------------
 * Response
 * --------------------------------------------------------------- */
const nullBodyStatus = [101, 103, 204, 205, 304];
const redirectStatus = [301, 302, 303, 307, 308];

class Response {
	constructor(body = null, init = {}) {
		const status = init.status === undefined ? 200 : Number(init.status);
		if (!Number.isInteger(status) || status < 200 || status > 599)
			throw new RangeError(`Response status must be an integer between 200 and 599, got ${init.status}`);
		const statusText = init.statusText === undefined ? '' : String(init.statusText);
		if (/[^\t\x20-\x7e\x80-\xff]/.test(statusText))
			throw new TypeError('Invalid statusText');
		const headers = new Headers(init.headers);
		let bytes = null;
		if (body !== null && body !== undefined) {
			if (nullBodyStatus.includes(status))
				throw new TypeError(`Response with status ${status} cannot have a body`);
			const b = extractBody(body);
			bytes = b.bytes;
			if (b.type && !headers.has('content-type'))
				headers.set('content-type', b.type);
		}
		this[kState] = { status, statusText, headers, bytes, used: false, type: 'default', url: '', redirected: false };
	}
	static json(data, init = {}) {
		const text = JSON.stringify(data);
		if (text === undefined)
			throw new TypeError('Response.json: value is not JSON-serializable');
		const headers = new Headers(init.headers);
		if (!headers.has('content-type'))
			headers.set('content-type', 'application/json');
		return new Response(text, { ...init, headers });
	}
	static redirect(url, status = 302) {
		if (!redirectStatus.includes(status))
			throw new RangeError(`Invalid redirect status ${status}`);
		const r = new Response(null, { status });
		r.headers.set('location', new URL(String(url), G.location ? G.location.href : undefined).href);
		r.headers[kState].guard = 'immutable';
		return r;
	}
	static error() {
		const r = new Response(null, { status: 200 });
		r[kState].status = 0;
		r[kState].type = 'error';
		r.headers[kState].guard = 'immutable';
		return r;
	}
	get status() { return this[kState].status; }
	get statusText() { return this[kState].statusText; }
	get ok() { return this[kState].status >= 200 && this[kState].status <= 299; }
	get headers() { return this[kState].headers; }
	get type() { return this[kState].type; }
	get url() { return this[kState].url; }
	get redirected() { return this[kState].redirected; }
	clone() {
		if (this[kState].used)
			throw new TypeError('Body has already been used');
		const r = new Response(null, { status: 200 });
		Object.assign(r[kState], this[kState], { headers: new Headers(this.headers) });
		return r;
	}
	get [Symbol.toStringTag]() { return 'Response'; }
}
mixBody(Response);

/* ---------------------------------------------------------------
 * fetch() -- outbound HTTP through the server's HTTP client; the
 * allowed hosts, timeout and size limit are server settings
 * (pg_js.fetch_allowed_hosts, pg_js.fetch_timeout, pg_js.fetch_max_bytes).
 * --------------------------------------------------------------- */
function fetch(input, init = undefined) {
	return new Promise((resolve, reject) => {
		const req = new Request(input, init);
		if (req.signal.aborted)
			throw req.signal.reason;
		const scheme = new URL(req.url).protocol;
		if (scheme !== 'http:' && scheme !== 'https:')
			throw new TypeError(`fetch: unsupported URL scheme "${scheme}"`);
		const body = req[kState].bytes;
		if (body !== null)
			req._consume();
		let r;
		try {
			r = native.fetch(req.method, req.url, [...req.headers], body, req.redirect,
							 init && init.timeout !== undefined ? Number(init.timeout) : 0);
		} catch (e) {
			const err = new TypeError('fetch failed: ' + (e && e.message ? e.message : String(e)));
			err.cause = e;
			throw err;
		}
		const resp = new Response(null, { status: 200 });
		const st = resp[kState];
		st.status = r.status;
		st.statusText = r.statusText;
		st.headers = new Headers(r.headers);
		st.headers[kState].guard = 'immutable';
		st.bytes = nullBodyStatus.includes(r.status) || req.method === 'HEAD' ? null : r.body;
		st.url = r.url;
		st.redirected = r.redirected;
		st.type = 'basic';
		resolve(resp);
	});
}

/* ---------------------------------------------------------------
 * Web Crypto (subset): getRandomValues, randomUUID, subtle.digest,
 * HMAC importKey/sign/verify
 * --------------------------------------------------------------- */
function hashName(alg) {
	const n = (typeof alg === 'string' ? alg : alg && alg.name || '').toUpperCase().replace(/^SHA(\d)/, 'SHA-$1');
	if (!['SHA-1', 'SHA-256', 'SHA-384', 'SHA-512'].includes(n))
		throw new DOMException(`Unrecognized algorithm name: ${typeof alg === 'string' ? alg : alg && alg.name}`, 'NotSupportedError');
	return n;
}

class CryptoKey {
	get type() { return 'secret'; }
	get extractable() { return this[kState].extractable; }
	get algorithm() { return { name: 'HMAC', hash: { name: this[kState].hash }, length: this[kState].key.length * 8 }; }
	get usages() { return this[kState].usages.slice(); }
	get [Symbol.toStringTag]() { return 'CryptoKey'; }
}

const subtle = {
	async digest(alg, data) {
		const b = toBytes(data);
		if (!b)
			throw new TypeError('digest: data must be a BufferSource');
		return native.digest(hashName(alg), b);
	},
	async importKey(format, keyData, alg, extractable, usages) {
		if (format !== 'raw')
			throw new DOMException(`importKey: format "${format}" is not supported (only "raw")`, 'NotSupportedError');
		const name = (typeof alg === 'string' ? alg : alg && alg.name || '').toUpperCase();
		if (name !== 'HMAC')
			throw new DOMException(`importKey: algorithm "${name}" is not supported (only HMAC)`, 'NotSupportedError');
		const b = copyBytes(keyData);
		if (!b)
			throw new TypeError('importKey: keyData must be a BufferSource');
		const k = Object.create(CryptoKey.prototype);
		k[kState] = { key: b, hash: hashName(alg.hash), extractable: !!extractable, usages: [...(usages || [])] };
		return k;
	},
	async exportKey(format, key) {
		if (format !== 'raw' || !key[kState].extractable)
			throw new DOMException('exportKey: key is not extractable as raw', 'InvalidAccessError');
		return key[kState].key.slice().buffer;
	},
	async sign(alg, key, data) {
		if (!(key instanceof CryptoKey) || !key[kState].usages.includes('sign'))
			throw new DOMException('sign: key does not allow signing', 'InvalidAccessError');
		const b = toBytes(data);
		if (!b)
			throw new TypeError('sign: data must be a BufferSource');
		return native.hmac(key[kState].hash, key[kState].key, b);
	},
	async verify(alg, key, signature, data) {
		if (!(key instanceof CryptoKey) || !key[kState].usages.includes('verify'))
			throw new DOMException('verify: key does not allow verification', 'InvalidAccessError');
		const mac = new Uint8Array(native.hmac(key[kState].hash, key[kState].key, toBytes(data)));
		const sig = toBytes(signature);
		if (!sig || sig.length !== mac.length)
			return false;
		let d = 0;
		for (let i = 0; i < mac.length; i++)
			d |= mac[i] ^ sig[i];
		return d === 0;
	},
};

const crypto = {
	getRandomValues(arr) {
		if (!ArrayBuffer.isView(arr) || arr instanceof Float32Array || arr instanceof Float64Array || arr instanceof DataView)
			throw new TypeError('getRandomValues: argument must be an integer TypedArray');
		if (arr.byteLength > 65536)
			throw new DOMException('getRandomValues: at most 65536 bytes', 'QuotaExceededError');
		native.randomFill(new Uint8Array(arr.buffer, arr.byteOffset, arr.byteLength));
		return arr;
	},
	randomUUID() {
		const b = new Uint8Array(16);
		native.randomFill(b);
		b[6] = (b[6] & 0x0f) | 0x40;
		b[8] = (b[8] & 0x3f) | 0x80;
		const h = [...b].map((x) => x.toString(16).padStart(2, '0')).join('');
		return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
	},
	subtle,
};

/* ---------------------------------------------------------------
 * structuredClone (plain data, Date, RegExp, Map, Set, ArrayBuffer,
 * typed arrays, Error)
 * --------------------------------------------------------------- */
function structuredClone(value) {
	const seen = new Map();
	function clone(v) {
		if (v === null || typeof v !== 'object') {
			if (typeof v === 'function' || typeof v === 'symbol')
				throw new DOMException(`${String(v)} could not be cloned.`, 'DataCloneError');
			return v;
		}
		if (seen.has(v))
			return seen.get(v);
		let out;
		if (v instanceof Date)
			out = new Date(v.getTime());
		else if (v instanceof RegExp)
			out = new RegExp(v.source, v.flags);
		else if (v instanceof ArrayBuffer)
			out = v.slice(0);
		else if (ArrayBuffer.isView(v))
			out = new v.constructor(v.buffer.slice(v.byteOffset, v.byteOffset + v.byteLength));
		else if (v instanceof Map) {
			out = new Map();
			seen.set(v, out);
			for (const [k, x] of v)
				out.set(clone(k), clone(x));
			return out;
		} else if (v instanceof Set) {
			out = new Set();
			seen.set(v, out);
			for (const x of v)
				out.add(clone(x));
			return out;
		} else if (v instanceof Error) {
			out = new (G[v.name] || Error)(v.message);
			out.stack = v.stack;
		} else if (Array.isArray(v)) {
			out = [];
			seen.set(v, out);
			for (let i = 0; i < v.length; i++)
				out[i] = clone(v[i]);
			return out;
		} else {
			const proto = Object.getPrototypeOf(v);
			if (proto !== Object.prototype && proto !== null)
				throw new DOMException('object could not be cloned.', 'DataCloneError');
			out = {};
			seen.set(v, out);
			for (const k of Object.keys(v))
				out[k] = clone(v[k]);
			return out;
		}
		seen.set(v, out);
		return out;
	}
	return clone(value);
}

/* ---------------------------------------------------------------
 * Environment / secrets and SQL access
 * --------------------------------------------------------------- */
const envMethods = {
	get(name) { return native.envGet(String(name)); },
	has(name) { return native.envGet(String(name)) !== undefined; },
	toObject() { throw new TypeError('env.toObject() is not supported; read each secret with env.get(name)'); },
};
const env = new Proxy(envMethods, {
	get(target, prop) {
		if (typeof prop === 'symbol' || Object.prototype.hasOwnProperty.call(target, prop))
			return target[prop];
		return native.envGet(String(prop));
	},
	set() { return false; },
	defineProperty() { return false; },
	deleteProperty() { return false; },
});

function query(text, params = []) {
	if (!Array.isArray(params))
		throw new TypeError('db.query(text, params): params must be an array');
	return native.query(String(text), params);
}

function sql(strings, ...values) {
	if (!Array.isArray(strings) || !Array.isArray(strings.raw))
		throw new TypeError('sql must be used as a tagged template: sql`select ...`');
	let text = strings[0];
	for (let i = 0; i < values.length; i++)
		text += '$' + (i + 1) + strings[i + 1];
	const r = native.query(text, values);
	const rows = r.rows;
	define(rows, 'count', r.rowCount);
	define(rows, 'command', r.command);
	return rows;
}
define(sql, 'unsafe', (text, params = []) => query(text, params).rows);

const db = { query, sql };

/* ---------------------------------------------------------------
 * Globals
 * --------------------------------------------------------------- */
const globals = {
	TextEncoder, TextDecoder, URL, URLSearchParams, Headers, Request, Response, Blob, File, FormData,
	AbortController, AbortSignal, CryptoKey, fetch, crypto, console, structuredClone, env, sql, db,
	setTimeout: (fn, ms, ...args) => addTimer(fn, ms, args, false),
	setInterval: (fn, ms, ...args) => addTimer(fn, ms, args, true),
	clearTimeout: (id) => { timers.delete(id); },
	clearInterval: (id) => { timers.delete(id); },
};
for (const k of Object.keys(globals))
	define(G, k, globals[k]);
define(G, 'self', G);

/* ctx.waitUntil() promises of the current call */
const waitList = [];

/* internal helpers for the C side */
return {
	waitAll() { return Promise.allSettled(waitList.splice(0)); },
	runTimers,
	clearTimers() { timers.clear(); },
	makeRequest(j) {
		const fallback = () => 'http://localhost' + (j.path || '/') + (j.rawQuery ? '?' + j.rawQuery :
			(j.query && typeof j.query === 'object' && Object.keys(j.query).length ? '?' + new URLSearchParams(j.query) : ''));
		const method = j.method || 'GET';
		const headers = new Headers();
		if (j.headers && typeof j.headers === 'object')
			for (const k of Object.keys(j.headers))
				if (j.headers[k] !== null && j.headers[k] !== undefined)
					try { headers.append(k, j.headers[k]); } catch (e) { /* drop invalid */ }
		let body = null;
		if (method !== 'GET' && method !== 'HEAD') {
			if (typeof j.bodyBase64 === 'string')
				body = native.b64decode(j.bodyBase64);
			else if (typeof j.body === 'string')
				body = j.body;
			else if (j.body !== null && j.body !== undefined)
				body = JSON.stringify(j.body);
		}
		const init = { method, headers, body };
		if (typeof j.url === 'string')
			try { return new Request(j.url, init); } catch (e) { /* not a URL: rebuild it */ }
		return new Request(fallback(), init);
	},
	makeContext(j) {
		const pending = waitList;
		return {
			claims: j && j.claims && typeof j.claims === 'object' ? j.claims : {},
			role: j && typeof j.role === 'string' ? j.role : null,
			waitUntil(p) { pending.push(Promise.resolve(p).catch((e) => console.error('waitUntil rejected:', e))); },
			passThroughOnException() {},
		};
	},
	isResponse(v) { return v instanceof Response; },
	responseParts(r) {
		const st = r[kState];
		if (st.type === 'error')
			throw new TypeError('the function returned Response.error()');
		if (st.used)
			throw new TypeError('the returned Response body has already been used');
		return { status: st.status, statusText: st.statusText,
				 headers: st.headers[kState].list.map(([k, v]) => [k, v]), body: st.bytes };
	},
	/* a Response as {status, headers, body} for SQL callers */
	responseEnvelope(p, parseJson) {
		const headers = {};
		for (const [k, v] of p.headers)
			headers[k] = k in headers ? headers[k] + ', ' + v : v;
		const out = { status: p.status, headers, body: null };
		if (p.body !== null) {
			try {
				out.body = native.utf8Decode(p.body, true, true);
				if (parseJson && /\bjson\b/i.test(headers['content-type'] || ''))
					try { out.body = JSON.parse(out.body); } catch (e) { /* keep the text */ }
			} catch (e) {
				out.body = native.b64encode(p.body);
				out.bodyEncoding = 'base64';
			}
		}
		return out;
	},
	responseText(p) { return p.body === null ? null : native.utf8Decode(p.body, false, true); },
	toArray(v) {
		if (v === null || v === undefined)
			return [];
		if (typeof v === 'object' && typeof v[Symbol.iterator] === 'function')
			return Array.from(v);
		throw new TypeError('a set-returning function must return an array or an iterable');
	},
	b64encode,
};
})
