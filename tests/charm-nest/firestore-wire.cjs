/* GZIPWIRE (10 Dec 2026): _firestoreWire.js against the REAL Firestore library (@google-cloud/firestore 6.8, google-gax 3.6, node-fetch 2.7: what firebase-admin 11 runs), its REST
   transport talking to a local HTTPS server that answers as Firestore's REST endpoint does (gzip when asked; the JSON arrays of batchGet / runQuery / runAggregationQuery):
     1. a whole live sheet (fixtures/rg-sheet1-window.json, ~70 KB of data) reads back exactly, the request asked for gzip, and what arrived is a fraction of gRPC's size;
     2. a query with select, count(), an update (with CHANGEFEED's `_u` stamp, _writeStamp.js, on the same library) and a transaction all work over REST;
     3. connections are kept alive between reads, and one idle longer than IDLE_MS is not reused (a frozen instance's connection may be dead); a slow answer is never cut;
     4. a read whose connection is reset is asked again and succeeds; a commit whose connection is reset is NOT sent again here;
     5. the meter gets the bytes received ("wkb") and the requests ("rpc");
     6. FIRESTORE_REST=off, or a function that does not ask for it, keeps gRPC: nothing is installed.
     7. WIREWHOLE (11 Dec 2026, the Nest and the Library came up empty): answers sent in chunks, as Google sends them (no content-length), are all read however many are asked at once (139:
        one per sheet, far past the agent's connections); an answer cut short is never taken for a whole one: a read is asked again, a commit is not, and neither ever hangs; a canceled
        request ends as an AbortError.
   Skipped (exit 0) when the library is not installed: set FIRESTORE_SDK_DIR to a folder holding node_modules/@google-cloud/firestore. Offline: localhost only. */
'use strict';
const assert = require('node:assert/strict');
const path = require('node:path');
const https = require('node:https');
const zlib = require('node:zlib');
const dirs = [process.env.FIRESTORE_SDK_DIR, path.join(__dirname, '../..')].filter(Boolean);
let SDK = null, SDKDIR = null;
for (const d of dirs) { try { SDK = require(require.resolve('@google-cloud/firestore', { paths: [d] })); SDKDIR = d; break; } catch (_) { /* next */ } }
if (!SDK) { console.log('firestore-wire: skipped (no @google-cloud/firestore; set FIRESTORE_SDK_DIR)'); process.exit(0); }

const KEY = `-----BEGIN PRIVATE KEY-----
MIIEwAIBADANBgkqhkiG9w0BAQEFAASCBKowggSmAgEAAoIBAQDi4pAyo8983Dwt
TaQgULsqVQg9ppmUzXrw2w5Ol3Y1dZuuKV4ZManKxFJjhPypw/GK0vOYxCYPoGAw
FNRL0t7X86WpvvXuSh8iVBCcSe6rGnOyV8Tv9/YHGA+StNKE/fG7nm7xM1XxCUDk
SiNsQr2xzjxvGZlfuVfNzbAH9un1xfcqDZgrchzCvOu0WRqVbMS/JGc5mDJjNuYj
4/THrhYyIwkOz+LIVZ95fr3YLe7LndEy9k1koCVnM4B2pCkDoKFJAlXAlWFpnmyi
dPa59jk7QXwkkk6T1YDIAcsyvhq8FPD9DMLB0yzs1JEGASuG0buEZDv/uqDiGUN0
LqMJRzhxAgMBAAECggEBANd2zfYpdvxeso9bcoh14qk7A454ztVvpldh0N52HH58
aBInmwNWFKdJdeyo+MHIIXTzDP+BF5wzc+V1gn9XjOWMr0Da5vcbUSHqr7OcypmX
j1RI4e/6jZ0DDpcGPf6qo4zH0xgg5nb3kLa8aZOAdmGLN/1SVEOB4o7BzXBi3qDV
TCe8/tpyM153Zc8PXtOGbAL4U1or/wAlQR+YgXs8waWuasmfhdHPTSyotole1qtM
o09CslTLEuv8oM9krJn93Fr7NCPi/1GcdRHxtmyDnunCtwGU8YK26fBx0GAoLHHf
vzFx2fw+lV5dOTBNzpWoQZCswsJNX+5wYJ2GMapigTkCgYEA9Vt6b7y5S3LudP8j
sV/tEC6OXuUzDxFJQ3B5RCTqRcmkE+Mrn3EqliDYgaTn5qOIy5l1JsN+XlcsuXDi
ppVxpOW3BQx1BVJeBNHe3/blMJFguubtndvogZG+atoNTxLFcIPGJhI46coaboLu
TM7DsqjDxf/YUQQzRdb7ZdTTcDcCgYEA7Ln2dzQSLKoD1gSdMmAyiNoMFM6ksOOX
9a+mip0x0KUbwKkgjy7nMEpmy7o5MK3+5fo5J4Udb2ewk7jXIw7aZlVT0zZa74HG
+tQjDFioIc5nsu8H/vZDqyG25cOCXvsnsp4TqvNFdP4TXo0D86QgdxKR9cCjZRVq
7SUhmtYcOJcCgYEAj8uqKRxZGF/mYwk42PaYUDiI1hLL5tPBtVWQrKBZ8Mapc8Ja
yZogVFYxrWGBS8miHXj1kN9YC2BZ5ODE5M6HCRZcOgg/+Pt6AKcjUO05C0rYfxFi
R3cff/hzudnLnQEqV7PTCHL7igEZlpUDpl4zkVyZSEyWcXzds9u4AMlHlecCgYEA
ysEsfES5HFAyIOiqyy7hmZ1Io7mqDWeiC+h6OFcTB6Wi84zoOjruAMp46R2DRlKA
8/Exasv0viqNbrjuazSZkvSaa1ku4dzB1KxFqJl2yB3Fa9iXfKToqHaj9H9T9o4f
HjmOlujuIJpNdLpLHC8DL3lUUqzARh/mCV+4PKoOWdkCgYEA6in3ETri2+eVXK2v
OQ9Vbw67rAVTF7Oayx/VgrEKAjHwIK5P+AcPxTKLjptWWis2guVOFOmF3NR3uI1l
CboO+XT7vl5qwUBtWj8AzemAMstucm3WNs+ZWhUTcAlcMLg6NDjgsUY2MXXfE++C
GISAZL//y+ie1ZvMA1KQMGBIKPc=
-----END PRIVATE KEY-----`;
const CERT = `-----BEGIN CERTIFICATE-----
MIICyTCCAbGgAwIBAgIJAK8JYlKjFMnyMA0GCSqGSIb3DQEBCwUAMBQxEjAQBgNV
BAMMCWxvY2FsaG9zdDAeFw0yNjEyMTAxNzI2MzBaFw0zNjEyMDcxNzI2MzBaMBQx
EjAQBgNVBAMMCWxvY2FsaG9zdDCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoC
ggEBAOLikDKjz3zcPC1NpCBQuypVCD2mmZTNevDbDk6XdjV1m64pXhkxqcrEUmOE
/KnD8YrS85jEJg+gYDAU1EvS3tfzpam+9e5KHyJUEJxJ7qsac7JXxO/39gcYD5K0
0oT98buebvEzVfEJQORKI2xCvbHOPG8ZmV+5V83NsAf26fXF9yoNmCtyHMK867RZ
GpVsxL8kZzmYMmM25iPj9MeuFjIjCQ7P4shVn3l+vdgt7sud0TL2TWSgJWczgHak
KQOgoUkCVcCVYWmebKJ09rn2OTtBfCSSTpPVgMgByzK+GrwU8P0MwsHTLOzUkQYB
K4bRu4RkO/+6oOIZQ3QuowlHOHECAwEAAaMeMBwwGgYDVR0RBBMwEYIJbG9jYWxo
b3N0hwR/AAABMA0GCSqGSIb3DQEBCwUAA4IBAQAXwxkxneIprFGy6cm0UVDEJBfU
lef0x+xv6f5YZgsv/QkM4fYOkDYsoedTM81xOhT1yeqCtG53KWGAAbv2uB6CCmgr
ZxGDuE88z5xIO/+BUj7fsSD4ck9cZxIc17uuCSt1PllqQVezxY7rTfg+iQALuKwc
6jF5e6YHcN06ogAcU1rFcU9s2aaheXRHBIaSEW7E5moxjwcvrfXtDB4DFVoOTiVd
6ErwkbNTNRrCBe8OJeJo3ABW0KTKCqrhfwi8vkBTPcoWhldRZpWQTvgGWPMpWTZP
1FJZw0cVczioMHSy1ssuaOw9VfI6WTA79wqpCL7LGLjgWS/qQdMNdZu298G9
-----END CERTIFICATE-----`;

/* ─── Firestore's REST values ─── */
const enc = v => {
  if (v === null || v === undefined) return { nullValue: null };
  if (typeof v === 'boolean') return { booleanValue: v };
  if (typeof v === 'number') return Number.isSafeInteger(v) ? { integerValue: String(v) } : { doubleValue: v };
  if (typeof v === 'string') return { stringValue: v };
  if (Array.isArray(v)) return { arrayValue: v.length ? { values: v.map(enc) } : {} };
  const fields = {}; for (const [k, x] of Object.entries(v)) fields[k] = enc(x); return { mapValue: { fields } };
};
const dec = v => {
  if ('nullValue' in v) return null; if ('booleanValue' in v) return v.booleanValue; if ('integerValue' in v) return Number(v.integerValue);
  if ('doubleValue' in v) return Number(v.doubleValue); if ('stringValue' in v) return v.stringValue; if ('timestampValue' in v) return { ts: v.timestampValue };
  if ('arrayValue' in v) return (v.arrayValue.values || []).map(dec);
  if ('mapValue' in v) { const o = {}; for (const [k, x] of Object.entries(v.mapValue.fields || {})) o[k] = dec(x); return o; }
  throw new Error('value ' + JSON.stringify(v));
};
let clockUs = 1800000000 * 1e6;
const nowTs = () => { clockUs += 1000; const s = Math.floor(clockUs / 1e6), us = clockUs % 1e6; return new Date(s * 1000).toISOString().replace(/\.\d+Z$/, '.' + String(us).padStart(6, '0') + 'Z'); };

/* ─── the local Firestore (one database: projects/wire-test/databases/(default)) ─── */
const ROOT = 'projects/wire-test/databases/(default)/documents';
const store = new Map();   // name → { fields, createTime, updateTime }
const seen = [];           // { rpc, gzip, bytes, conn }
let conns = 0, resetNext = null, txn = 0, chunked = false, cutNext = null;   // (chunked: answers without a content-length, in pieces; cutNext: this rpc's next answer stops half way)
const put = (coll, id, data) => { const t = nowTs(); store.set(`${ROOT}/${coll}/${id}`, { fields: enc(data).mapValue.fields, createTime: t, updateTime: t }); };
const docOut = (name, mask) => {
  const d = store.get(name); let fields = d.fields;
  if (mask && mask.fieldPaths) { fields = {}; for (const f of mask.fieldPaths) { const top = f.split('.')[0]; if (d.fields[top]) fields[top] = d.fields[top]; } }
  return { name, fields, createTime: d.createTime, updateTime: d.updateTime };
};
const matches = (d, where) => {
  if (!where) return true;
  if (where.compositeFilter) return where.compositeFilter.filters.every(f => matches(d, f));
  const f = where.fieldFilter; assert.ok(f.op === 'EQUAL' || f.op === 5, 'only == here');
  const have = d.fields[f.field.fieldPath]; return !!have && JSON.stringify(dec(have)) === JSON.stringify(dec(f.value));
};
const queryDocs = sq => [...store.keys()].filter(n => n.startsWith(`${ROOT}/${sq.from[0].collectionId}/`) && n.split('/').length === ROOT.split('/').length + 2).sort().filter(n => matches(store.get(n), sq.where));
function commit(body) {
  const t = nowTs(), results = [];
  for (const w of body.writes || []) {
    if (w.delete) { store.delete(w.delete); results.push({ updateTime: t }); continue; }
    const name = w.update.name, old = store.get(name), fields = w.updateMask ? Object.assign({}, old ? old.fields : {}) : {};
    if (w.updateMask) for (const p of w.updateMask.fieldPaths) { if (w.update.fields && w.update.fields[p]) fields[p] = w.update.fields[p]; else delete fields[p]; }
    else Object.assign(fields, w.update.fields || {});
    for (const tr of w.updateTransforms || []) { assert.ok(tr.setToServerValue === 'REQUEST_TIME' || tr.setToServerValue === 1, 'transform ' + JSON.stringify(tr)); fields[tr.fieldPath] = { timestampValue: t }; }
    store.set(name, { fields, createTime: old ? old.createTime : t, updateTime: t }); results.push({ updateTime: t });
  }
  return { writeResults: results, commitTime: t };
}
const server = https.createServer({ key: KEY, cert: CERT }, (req, res) => {
  if (req.url === '/slow') { setTimeout(() => { res.writeHead(200); res.end('late'); }, 600); return; }
  let raw = ''; req.on('data', c => { raw += c; }); req.on('end', () => {
    const rpc = (req.url.match(/:(\w+)(\?|$)/) || [])[1] || req.url, body = raw ? JSON.parse(raw) : {}, gz = /gzip/.test(req.headers['accept-encoding'] || '');
    const entry = { rpc, gzip: gz, bytes: 0, conn: req.socket.__id, body }; seen.push(entry);
    if (resetNext === rpc) { resetNext = null; entry.reset = true; req.socket.destroy(); return; }
    let out;
    const tx = body.newTransaction ? Buffer.from('tx' + (++txn)).toString('base64') : null;
    if (rpc === 'batchGet') out = body.documents.map((n, i) => Object.assign(store.has(n) ? { found: docOut(n, body.mask) } : { missing: n }, { readTime: nowTs() }, i === 0 && tx ? { transaction: tx } : {}));
    else if (rpc === 'runQuery') { const ns = queryDocs(body.structuredQuery), sel = body.structuredQuery.select; out = ns.length ? ns.map((n, i) => Object.assign({ document: docOut(n, sel ? { fieldPaths: (sel.fields || []).map(f => f.fieldPath) } : null), readTime: nowTs() }, i === 0 && tx ? { transaction: tx } : {})) : [Object.assign({ readTime: nowTs() }, tx ? { transaction: tx } : {})]; }
    else if (rpc === 'runAggregationQuery') { const a = body.structuredAggregationQuery, n = queryDocs(a.structuredQuery).length, af = {}; for (const g of a.aggregations) af[g.alias] = { integerValue: String(n) }; out = [{ result: { aggregateFields: af }, readTime: nowTs() }]; }
    else if (rpc === 'commit') out = commit(body);
    else if (rpc === 'beginTransaction') out = { transaction: Buffer.from('tx' + (++txn)).toString('base64') };
    else if (rpc === 'rollback') out = {};
    else { res.writeHead(404); res.end('{}'); return; }
    let buf = Buffer.from(JSON.stringify(out)); const head = { 'content-type': 'application/json; charset=UTF-8' };
    if (gz) { buf = zlib.gzipSync(buf); head['content-encoding'] = 'gzip'; }
    entry.bytes = buf.length;
    if (!chunked) { head['content-length'] = buf.length; res.writeHead(200, head); res.end(buf); return; }
    res.writeHead(200, head);
    const half = Math.max(1, buf.length >> 1); res.write(buf.subarray(0, half));
    if (cutNext === rpc) { cutNext = null; entry.cut = true; setTimeout(() => req.socket.destroy(), 20); return; }
    setImmediate(() => { res.write(buf.subarray(half)); setImmediate(() => res.end()); });
  });
});
server.on('secureConnection', s => { s.__id = ++conns; });

(async () => {
  await new Promise(r => server.listen(0, '127.0.0.1', r));
  const PORT = server.address().port;
  delete global.__writeStamp; delete global.__firestoreWire; delete global.__firestoreRest;
  require('../../netlify/functions/_writeStamp.js').install(SDK);
  const Wire = require('../../netlify/functions/_firestoreWire.js');
  const metered = { wkb: 0, rpc: 0 }; global.__readMeter = { wire: (kb, n) => { metered.wkb += kb; metered.rpc += n; } };
  const auth = { getRequestHeaders: async () => ({ Authorization: 'Bearer test' }) };
  const mk = () => new SDK.Firestore({ projectId: 'wire-test', host: 'localhost:' + PORT, ssl: true, auth, ignoreUndefinedProperties: true });

  // 6 first: off by default, and off by the environment
  let G = Wire.install({ firestore: () => { throw new Error('not reached'); } });
  assert.equal(G.on, false); assert.match(G.why, /does not ask/);
  Wire._reset(); process.env.FIRESTORE_REST = 'off'; global.__firestoreRest = true;
  G = Wire.install({ firestore: () => { throw new Error('not reached'); } }, { sdkPaths: [SDKDIR] });
  assert.equal(G.on, false); assert.equal(G.why, 'FIRESTORE_REST=off');
  assert.equal(Wire.gaxFetchModule([SDKDIR]).default.__wire, undefined, 'nothing patched');
  delete process.env.FIRESTORE_REST; Wire._reset();

  let clock = Date.now();
  const fs = mk();
  G = Wire.install({}, { firestore: fs, sdkPaths: [SDKDIR], host: /^https:\/\/localhost:\d+\//, agentOptions: { ca: CERT }, now: () => clock });
  assert.equal(G.on, true, G.why);
  assert.equal(Wire.gaxFetchModule([SDKDIR]).default.__wire, true, "google-gax's node-fetch is the wrapped one");

  // 1. a whole live sheet, gzipped on the wire
  const sheet = require('./fixtures/rg-sheet1-window.json').sheet;
  put('Charm_Nest_Sheets', 's1', sheet);
  for (const i of [1, 2, 3]) put('Charm_Nest_Sets', 'set' + i, { runId: 'r1', cleanup: { removedPoolIds: ['p' + i] }, big: 'x'.repeat(500) });
  put('Charm_Nest_Sets', 'other', { runId: 'r2' });
  const b0 = G.bytes;
  const [snap] = await fs.getAll(fs.collection('Charm_Nest_Sheets').doc('s1'));
  assert.deepEqual(snap.data(), sheet, 'the sheet reads back exactly');
  const got = seen[seen.length - 1];
  assert.equal(got.rpc, 'batchGet'); assert.equal(got.gzip, true, 'the request accepted gzip');
  const json = JSON.stringify(sheet).length, wire = G.bytes - b0;
  assert.ok(wire < json * 0.3, `the sheet came in ${wire} B for ${json} B of data`);
  console.log(`  sheet: ${json} B of data (gRPC sends ~${Math.round(json * 1.07)} B), ${wire} B arrived over REST+gzip: ${(json * 1.07 / wire).toFixed(1)}x less`);

  // 2. select query, count, update with the CHANGEFEED stamp, transaction
  const q = await fs.collection('Charm_Nest_Sets').where('runId', '==', 'r1').select('cleanup').get();
  assert.deepEqual(q.docs.map(d => d.id), ['set1', 'set2', 'set3']);
  assert.deepEqual(q.docs[0].data(), { cleanup: { removedPoolIds: ['p1'] } }, 'select: only cleanup');
  assert.ok(q.readTime && q.readTime.seconds > 0, 'a query has its read time (the change feed needs it)');
  const n = (await fs.collection('Charm_Nest_Sets').where('runId', '==', 'r1').count().get()).data().count;
  assert.equal(n, 3, 'count() over REST');
  await fs.collection('Charm_Nest_Sheets').doc('s1').update({ status: 'wire' });
  const cm = seen.filter(s => s.rpc === 'commit').pop();
  assert.ok((cm.body.writes[0].updateTransforms || []).some(t => t.fieldPath === '_u'), 'the commit carries the _u stamp');
  const back = (await fs.collection('Charm_Nest_Sheets').doc('s1').get());
  assert.equal(back.get('status'), 'wire'); assert.equal(back.data()._u, undefined, '_u hidden from data()'); assert.ok(back.get('_u'), '_u readable for the feed');
  assert.ok(back.updateTime.seconds > 0 && back.updateTime.nanoseconds % 1000 === 0, 'update time (microseconds) as gRPC gives it');
  const tref = fs.collection('Charm_Nest_Sets').doc('set1');
  await fs.runTransaction(async tx => { const d = await tx.get(tref); tx.set(tref, { n: (d.get('n') || 0) + 1 }, { merge: true }); });
  assert.equal((await tref.get()).get('n'), 1, 'a transaction over REST');
  assert.ok(seen.some(s => s.rpc === 'beginTransaction' || (s.rpc === 'batchGet' && s.body.newTransaction)), 'the transaction began');

  // 3. kept alive while busy; a connection idle past IDLE_MS is not reused
  const busyConns = new Set(seen.map(s => s.conn)).size;
  assert.ok(busyConns <= 2, `${seen.length} requests on ${busyConns} connection(s)`);
  const c0 = conns, f0 = G.fresh;
  await new Promise(r => setTimeout(r, 100));   // (the last answer's connection goes back to the free list a moment after the answer)
  clock += Wire.IDLE_MS + 1000;
  await fs.collection('Charm_Nest_Sheets').doc('s1').get();
  assert.equal(conns, c0 + 1, 'a new connection after the idle time'); assert.ok(G.fresh > f0);

  // 4. a read whose connection is reset is asked again; a commit is not
  resetNext = 'batchGet'; const r0 = G.retries, s0 = seen.length;
  const again = await fs.collection('Charm_Nest_Sheets').doc('s1').get();
  assert.equal(again.get('status'), 'wire', 'the read succeeded'); assert.equal(G.retries, r0 + 1, 'once again');
  assert.deepEqual(seen.slice(s0).map(s => s.rpc + (s.reset ? '!' : '')), ['batchGet!', 'batchGet']);
  resetNext = 'commit'; const s1 = seen.length;
  await assert.rejects(fs.collection('Charm_Nest_Sheets').doc('s1').update({ status: 'twice?' }), /ECONNRESET|socket hang up|reset/i);
  assert.deepEqual(seen.slice(s1).map(s => s.rpc + (s.reset ? '!' : '')), ['commit!'], 'the write was not sent again');
  assert.equal(dec(store.get(`${ROOT}/Charm_Nest_Sheets/s1`).fields.status), 'wire');

  // 3b. a request silent for longer than the idle time is not cut off (only a FREE connection is closed for idling)
  const slowAgent = new Wire.WireAgent({ idleMs: 200, agentOptions: { ca: CERT } });
  const late = await new Promise((ok, no) => https.get({ host: 'localhost', port: PORT, path: '/slow', agent: slowAgent }, r => { let t = ''; r.on('data', c => { t += c; }); r.on('end', () => ok(t)); }).on('error', no));
  assert.equal(late, 'late', 'a slow answer arrives'); slowAgent.destroy();

  // 7. WIREWHOLE: answers in chunks
  chunked = true;
  const within = (p, what) => Promise.race([p, new Promise((_, no) => setTimeout(() => no(new Error('hung: ' + what)), 8000).unref())]);
  for (let i = 0; i < 139; i++) put('Charm_Nest_Sheets', 'm' + i, Object.assign({}, sheet, { n: i }));
  for (let round = 0; round < 3; round++) {
    const many = await within(Promise.allSettled(Array.from({ length: 139 }, (_, i) => fs.collection('Charm_Nest_Sheets').doc('m' + i).get())), '139 reads at once');
    const bad = many.filter(x => x.status === 'rejected');
    assert.equal(bad.length, 0, bad.length + ' of 139 reads at once failed: ' + (bad[0] && bad[0].reason && bad[0].reason.message));
    many.forEach((x, i) => assert.deepEqual(x.value.data(), Object.assign({}, sheet, { n: i }), 'sheet m' + i + ' reads back exactly'));
  }
  const qs = await within(Promise.all(Array.from({ length: 80 }, () => fs.collection('Charm_Nest_Sets').where('runId', '==', 'r1').get())), '80 queries at once');
  assert.ok(qs.every(x => x.size === 3), 'every query whole');
  const ws = await within(Promise.all(Array.from({ length: 80 }, (_, i) => fs.collection('Charm_Nest_Sets').doc('w' + i).set({ i }))), '80 writes at once');
  assert.equal(ws.length, 80); assert.equal(seen.filter(s => s.rpc === 'commit' && /\/w\d+$/.test(((s.body.writes || [])[0] || {}).update && s.body.writes[0].update.name || '')).length, 80, 'each write sent exactly once');
  // (cut short: a read is asked again and is whole; a commit is told as failed, sent once)
  for (const [rpc, ask] of [['batchGet', () => fs.collection('Charm_Nest_Sheets').doc('m7').get().then(d => assert.deepEqual(d.data(), Object.assign({}, sheet, { n: 7 })))], ['runQuery', () => fs.collection('Charm_Nest_Sets').where('runId', '==', 'r1').get().then(x => assert.equal(x.size, 3))]]) {
    cutNext = rpc; const at = seen.length, rr = G.retries;
    await within(ask(), rpc + ' cut short');
    assert.deepEqual(seen.slice(at).map(s => s.rpc + (s.cut ? '!' : '')), [rpc + '!', rpc], rpc + ' cut short is asked again'); assert.equal(G.retries, rr + 1);
  }
  cutNext = 'commit'; const s7 = seen.length;
  await within(assert.rejects(fs.collection('Charm_Nest_Sheets').doc('m7').update({ status: 'cut' }), 'a commit whose answer was cut short is told as failed'), 'commit cut short');
  await new Promise(r => setTimeout(r, 300));
  assert.deepEqual(seen.slice(s7).map(s => s.rpc + (s.cut ? '!' : '')), ['commit!'], 'the commit was not sent again');
  // (canceled: an AbortError, at once, and not asked again)
  const nfm = Wire.gaxFetchModule([SDKDIR]), ac = new AbortController(), g7 = G.retries;
  const gone = nfm.default('https://localhost:' + PORT + '/slow', { method: 'GET', signal: ac.signal }); setTimeout(() => ac.abort(), 50);
  await within(assert.rejects(gone, e => e.name === 'AbortError'), 'a canceled request'); assert.equal(G.retries, g7);
  chunked = false;

  // 5. the meter
  await new Promise(r => setTimeout(r, 50));
  assert.equal(metered.rpc, G.rpc, 'every request counted'); assert.ok(metered.wkb >= Math.floor(G.bytes / 1024) - 1 && metered.wkb > 10, `KB counted ${metered.wkb} of ${Math.round(G.bytes / 1024)}`);
  console.log(`  ${G.rpc} requests, ${conns} connections, ${G.retries} read asked again, ${Math.round(G.bytes / 1024)} KB received in all`);

  await fs.terminate().catch(() => {}); if (G.agent) G.agent.destroy(); server.close();
  console.log('firestore-wire: all passed');
  process.exit(0);
})().catch(e => { console.error('firestore-wire: FAILED', e); process.exit(1); });
