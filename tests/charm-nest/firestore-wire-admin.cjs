/* GZIPWIRE (10 Dec 2026): netlify/functions/firebaseAdmin.js itself, loaded as a function loads it, with the REAL Firestore library (firebase-admin replaced by a stand-in that
   hands out the library's own namespace and one Firestore instance; no network, no credentials):
     1. a function whose entry sets global.__firestoreRest gets the REST transport (preferRest on the instance, google-gax's node-fetch wrapped) before any Firestore call;
     2. a function that does not set it keeps gRPC: nothing installed (run in a child process: one install per process);
     3. the read meter's wire counts go to "<fn>|wire|firestore|wkb" and "|rpc", and are not added to the hour's read total `n`.
   Skipped (exit 0) without the library: set FIRESTORE_SDK_DIR to a folder holding node_modules/@google-cloud/firestore. */
'use strict';
const assert = require('node:assert/strict');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const dirs = [process.env.FIRESTORE_SDK_DIR, path.join(__dirname, '../..')].filter(Boolean);
let SDK = null, SDKDIR = null;
for (const d of dirs) { try { SDK = require(require.resolve('@google-cloud/firestore', { paths: [d] })); SDKDIR = d; break; } catch (_) { /* next */ } }
if (!SDK) { console.log('firestore-wire-admin: skipped (no @google-cloud/firestore; set FIRESTORE_SDK_DIR)'); process.exit(0); }
const fnDir = path.join(__dirname, '../../netlify/functions');
const mode = process.argv[2] || 'main';

function loadAdmin(asked) {
  process.env.FIREBASE_PRIVATE_KEY = 'test-key'; process.env.CORS_SET = '1'; process.env.AWS_LAMBDA_FUNCTION_NAME = 'wiretest';
  delete process.env.FIRESTORE_REST; delete process.env.READ_METER; delete process.env.WRITE_STAMP;
  // (the library's own folder on the module path, as node_modules is beside a deployed function)
  process.env.NODE_PATH = path.join(SDKDIR, 'node_modules'); require('node:module').Module._initPaths();
  const meterWrites = [];
  const fs = new SDK.Firestore({ projectId: 'wire-admin', host: 'localhost:1', ssl: true, auth: { getRequestHeaders: async () => ({}) } });
  const coll = fs.collection.bind(fs);
  fs.collection = name => name === 'Ops_Read_Meter' ? { doc: id => ({ set: async (d, o) => { meterWrites.push({ id, d, o }); } }) } : coll(name);
  const firestore = Object.assign(() => fs, SDK);
  const fakeAdmin = { apps: [], initializeApp() { this.apps.push({}); }, credential: { cert: () => ({}) }, firestore };
  const real = require('node:module')._load;
  require('node:module')._load = function (req, parent, isMain) { if (req === 'firebase-admin') return fakeAdmin; return real.apply(this, arguments); };
  if (asked) global.__firestoreRest = true;
  const admin = require(path.join(fnDir, 'firebaseAdmin.js'));
  return { admin, fs, meterWrites };
}

if (mode === 'notasked') {
  const { fs } = loadAdmin(false);
  const W = global.__firestoreWire || {};
  assert.equal(W.on, false); assert.match(W.why, /does not ask/);
  assert.notEqual(fs._settings.preferRest, true, 'gRPC kept');
  const nf = require('../../netlify/functions/_firestoreWire.js').gaxFetchModule([SDKDIR]);
  assert.equal(nf.default.__wire, undefined, 'nothing wrapped');
  console.log('notasked ok'); process.exit(0);
}

(async () => {
  // 2 (child process: a function that does not ask)
  const out = execFileSync(process.execPath, [__filename, 'notasked'], { env: process.env, encoding: 'utf8' });
  assert.match(out, /notasked ok/);

  // 1
  const logs = []; const log0 = console.log; console.log = (...a) => { logs.push(a.join(' ')); };
  const { fs, meterWrites } = loadAdmin(true);
  console.log = log0;
  const W = global.__firestoreWire;
  assert.equal(W.on, true, W.why);
  assert.equal(fs._settings.preferRest, true, 'preferRest set on the instance before any call');
  assert.ok(logs.some(l => /Firestore transport: REST \+ gzip/.test(l)), 'the cold start says so in the function log');
  const nf = require('../../netlify/functions/_firestoreWire.js').gaxFetchModule([SDKDIR]);
  assert.equal(nf.default.__wire, true, "google-gax's node-fetch wrapped");

  // 3: wire counts, then one metered read a minute after the last flush: the flush writes them all, and the hour's read total leaves the wire counts out
  const M = global.__readMeter;
  assert.equal(typeof M.wire, 'function');
  M.wire(12, 0); M.wire(0, 3); M.wire(5, 1);
  assert.equal(M.counts.get('wiretest|wire|firestore|wkb'), 17); assert.equal(M.counts.get('wiretest|wire|firestore|rpc'), 4);
  fs.getAll = async ref => [{ id: ref.id, ref, exists: true, data: () => ({ a: 1 }) }];   // (this instance's answer, no network; DocumentReference.get asks it)
  M.last = 0; M.setTag('t');
  await fs.collection('Charm_Nest_Sheets').doc('a').get();   // (the meter's wrapped get counts it, and flushes)
  await new Promise(r => setTimeout(r, 20));
  assert.equal(meterWrites.length, 1, 'one flush');
  const { c, n } = meterWrites[0].d, val = x => x && typeof x.operand === 'number' ? x.operand : NaN;
  assert.equal(val(c['wiretest|wire|firestore|wkb']), 17); assert.equal(val(c['wiretest|wire|firestore|rpc']), 4);
  assert.equal(val(c['wiretest|t|Charm_Nest_Sheets']), 1, 'the read');
  const notWire = Object.entries(c).filter(([k]) => !/\|(wkb|rpc)$/.test(k)).reduce((a, [, v]) => a + val(v), 0);
  assert.equal(val(n), notWire, 'n leaves the wire counts out');
  console.log('  meter flush:', JSON.stringify(Object.fromEntries(Object.entries(c).map(([k, v]) => [k, val(v)]))), 'n =', val(n));
  console.log('firestore-wire-admin: all passed');
  process.exit(0);
})().catch(e => { console.error('firestore-wire-admin: FAILED', e); process.exit(1); });
