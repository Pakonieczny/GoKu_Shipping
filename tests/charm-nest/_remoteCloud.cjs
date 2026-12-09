// The offline cloud of _cloudFakes.cjs, shared across processes, for cloud-run-e2e.cjs (CLOUDRUN): the test process holds the one in-memory Firestore and
// Storage and serves them over HTTP on 127.0.0.1 (serve); a process of the Cloud Run server (cloud-run/charm-nest/server.cjs, its workers) is given them
// by preloading this file (node --require, E2E_RPC set): firebase-admin and ./firebaseAdmin become a client of that store. NOTHING here reaches the network:
//   · node-fetch and globalThis.fetch reach 127.0.0.1 / localhost only (anything else throws, logged "E2E TRIPWIRE");
//   · _etsyMailEtsy is a stub that throws "Etsy must not be called" on any call (logged "E2E TRIPWIRE etsy"); the Etsy switch's store reads the shared cloud and throws on any write;
//   · with E2E_STEPS (the driver's step names), _charmNestSteps is the test's stub steps: each step one unit that adds { step, fn, pid, at } to E2E_Log and waits E2E_UNIT_MS.
// A transaction runs in the client and is committed in the test process all-or-nothing, after every document and query it read is checked unchanged
// (else it runs again, as Firestore's optimistic transactions do).
'use strict';
const http = require('http'), Module = require('module');

/* ── values on the wire ── */
const isObj = v => v && typeof v === 'object';
function encodeWith(isTs) {
  const enc = v => {
    if (v === undefined) return undefined;
    if (!isObj(v)) return v;
    if (Buffer.isBuffer(v)) return { $buf: v.toString('base64') };
    if (v instanceof Date) return { $date: v.getTime() };
    if (isTs(v)) return { $ts: v.toMillis() };
    if (v instanceof FV) return { $fv: v.k, n: v.n, v: v.v ? v.v.map(enc) : undefined };
    if (Array.isArray(v)) return v.map(enc);
    const out = {}; for (const [k, x] of Object.entries(v)) if (x !== undefined) out[k] = enc(x); return out;
  };
  return enc;
}
function decodeWith(mkTs, mkFv) {
  const dec = v => {
    if (!isObj(v)) return v;
    if (Array.isArray(v)) return v.map(dec);
    if ('$ts' in v) return mkTs(v.$ts);
    if ('$date' in v) return new Date(v.$date);
    if ('$buf' in v) return Buffer.from(v.$buf, 'base64');
    if ('$fv' in v) return mkFv(v.$fv, v.n, v.v ? v.v.map(dec) : undefined);
    const out = {}; for (const [k, x] of Object.entries(v)) out[k] = dec(x); return out;
  };
  return dec;
}
class FV { constructor(k, n, v) { this.k = k; if (n !== undefined) this.n = n; if (v !== undefined) this.v = v; } }

/* ═══ the test process: serve the fake cloud ═══ */
function serve(F, o = {}) {
  const enc = encodeWith(v => v instanceof F.Timestamp);
  const dec = decodeWith(ms => new F.Timestamp(ms), (k, n, v) => (k === 'ts' ? F.FieldValue.serverTimestamp() : k === 'inc' ? F.FieldValue.increment(n) : k === 'del' ? F.FieldValue.delete() : k === 'union' ? F.FieldValue.arrayUnion(...v) : F.FieldValue.arrayRemove(...v)));
  const sigOf = s => JSON.stringify(s && s.exists ? enc(s.data()) : null);
  const wire = s => ({ id: s.id, path: s.ref.path, exists: s.exists, data: s.exists ? enc(s.data()) : null, updateTime: s.updateTime || null, sig: sigOf(s) });
  const queryOf = (coll, q) => {
    let x = F.db.collection(coll);
    for (const [f, op, v] of q.filters || []) x = x.where(f, op, dec(v));
    for (const [f, dir] of q.order || []) x = x.orderBy(f, dir);
    if (q.lim) x = x.limit(q.lim);
    if (q.fields) x = x.select(...q.fields);
    if (q.after) x = x.startAfter(...dec(q.after));
    return x;
  };
  const qsig = s => JSON.stringify(s.docs.map(d => [d.ref.path, enc(d.data())]));
  const CONFLICT = new Error('E2E conflict');
  const calls = { n: 0, byOp: {} };
  const ops = {
    async get({ path }) { return wire(await F.db.doc(path).get()); },
    async getAll({ paths, fields }) { const refs = paths.map(p => F.db.doc(p)); return (await F.db.getAll(...refs, ...(fields ? [{ fieldMask: fields }] : []))).map(wire); },
    async set({ path, data, opts }) { await F.db.doc(path).set(dec(data), opts || undefined); return true; },
    async update({ path, data }) { await F.db.doc(path).update(dec(data)); return true; },
    async create({ path, data }) { await F.db.doc(path).create(dec(data)); return true; },
    async delete({ path }) { await F.db.doc(path).delete(); return true; },
    async query({ coll, q }) { const s = await queryOf(coll, q).get(); return { docs: s.docs.map(wire), sig: qsig(s) }; },
    async listDocuments({ coll }) { return (await F.db.collection(coll).listDocuments()).map(r => r.path); },
    async batch({ writes }) { const b = F.db.batch(); for (const [k, p, d, opt] of writes) { const r = F.db.doc(p); if (k === 'delete') b.delete(r); else if (k === 'set') b.set(r, dec(d), opt || undefined); else b[k](r, dec(d)); } await b.commit(); return true; },
    async commit({ reads, queries, writes }) {
      try {
        await F.db.runTransaction(async tx => {
          for (const r of reads) if (sigOf(await tx.get(F.db.doc(r.path))) !== r.sig) throw CONFLICT;
          for (const q of queries) if (qsig(await tx.get(queryOf(q.coll, q.q))) !== q.sig) throw CONFLICT;
          for (const [k, p, d, opt] of writes) { const r = F.db.doc(p); if (k === 'delete') tx.delete(r); else if (k === 'set') tx.set(r, dec(d), opt || undefined); else tx[k](r, dec(d)); }
        });
        return { ok: true };
      } catch (e) { if (e === CONFLICT) return { conflict: true }; throw e; }
    },
    async file({ p, m, a }) {
      const f = F.bucket.file(p);
      if (m === 'save') { await f.save(Buffer.from(a[0], 'base64'), a[1] || {}); return true; }
      if (m === 'download') return (await f.download())[0].toString('base64');
      if (m === 'copy') { await f.copy(a[0]); return true; }
      return (await f[m](...(a || [])));
    },
    async files() { return (await F.bucket.getFiles())[0].map(f => f.name); },
    async etsyStop() { const d = F.store.get('EtsyApi_Config/stop'); return d ? enc(d) : null; }
  };
  const server = http.createServer((req, res) => {
    const ch = []; req.on('data', c => ch.push(c));
    req.on('end', async () => {
      let out;
      try { const { op, args } = JSON.parse(Buffer.concat(ch).toString('utf8')); calls.n++; calls.byOp[op] = (calls.byOp[op] || 0) + 1; if (!ops[op]) throw new Error('no such op ' + op); out = { result: await ops[op](args || {}) }; }
      catch (e) { out = { error: { message: String((e && e.message) || e), code: e && e.code } }; }
      const body = JSON.stringify(out); res.writeHead(200, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) }); res.end(body);
    });
  });
  server.keepAliveTimeout = 60000;
  return new Promise(resolve => server.listen(o.port || 0, '127.0.0.1', () => resolve({ server, port: server.address().port, calls, close: () => new Promise(r => { server.closeAllConnections && server.closeAllConnections(); server.close(() => r()); }) })));
}

/* ═══ a process of the Cloud Run server: the client ═══ */
function client(base) {
  const u = new URL(base), agent = new http.Agent({ keepAlive: true, maxSockets: 16 });
  class Timestamp { constructor(ms) { this._ms = +ms; } toMillis() { return this._ms; } toDate() { return new Date(this._ms); } get seconds() { return Math.floor(this._ms / 1000); } get nanoseconds() { return (this._ms % 1000) * 1e6; } valueOf() { return this._ms; } isEqual(o) { return !!o && typeof o.toMillis === 'function' && o.toMillis() === this._ms; } static fromMillis(ms) { return new Timestamp(ms); } static now() { return new Timestamp(Date.now()); } static fromDate(d) { return new Timestamp(d.getTime()); } }
  const enc = encodeWith(v => v instanceof Timestamp), dec = decodeWith(ms => new Timestamp(ms), (k, n, v) => new FV(k, n, v));
  const call = (op, args) => new Promise((resolve, reject) => {
    const body = JSON.stringify({ op, args });
    const req = http.request({ hostname: u.hostname, port: u.port, path: '/rpc', method: 'POST', agent, headers: { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) } }, res => {
      const ch = []; res.on('data', c => ch.push(c));
      res.on('end', () => { let o; try { o = JSON.parse(Buffer.concat(ch).toString('utf8')); } catch (e) { return reject(e); } if (o.error) return reject(Object.assign(new Error(o.error.message), { code: o.error.code })); resolve(o.result); });
    });
    req.on('error', reject); req.end(body);
  });
  const collOf = p => p.slice(0, p.lastIndexOf('/'));
  const snapOf = w => ({ id: w.id, exists: w.exists, ref: docRef(w.path), data: () => (w.exists ? dec(w.data) : undefined), get: f => (w.exists ? dec(String(f).split('.').reduce((x, k) => (x == null ? undefined : x[k]), w.data)) : undefined), createTime: null, updateTime: w.updateTime || null });
  const qsnapOf = r => { const docs = r.docs.map(snapOf); return { size: docs.length, empty: !docs.length, docs, forEach: f => docs.forEach(f) }; };
  function docRef(p) {
    return {
      id: p.slice(p.lastIndexOf('/') + 1), path: p, get parent() { return query(collOf(p)); }, collection: sub => query(p + '/' + sub),
      async get() { return snapOf(await call('get', { path: p })); },
      async set(d, o) { await call('set', { path: p, data: enc(d), opts: o || null }); },
      async update(d) { await call('update', { path: p, data: enc(d) }); },
      async create(d) { await call('create', { path: p, data: enc(d) }); },
      async delete() { await call('delete', { path: p }); },
      isEqual: r => !!r && r.path === p
    };
  }
  const fname = f => (isObj(f) && f._id ? '__name__' : f);
  function query(coll, q = { filters: [], order: [], lim: 0, after: null, fields: null }) {
    const next = patch => query(coll, Object.assign({}, q, patch));
    const api = {
      path: coll, id: coll.split('/').pop(), _isQuery: true, _q: q,
      doc: id => docRef(coll + '/' + (id || 'auto' + Math.random().toString(36).slice(2, 12))),
      where: (f, op, v) => next({ filters: q.filters.concat([[fname(f), op, enc(v)]]) }),
      orderBy: (f, dir) => next({ order: q.order.concat([[fname(f), dir || 'asc']]) }),
      limit: n => next({ lim: n }), select: (...fs) => next({ fields: fs }), startAfter: (...v) => next({ after: enc(v) }),
      count: () => ({ get: async () => { const s = await api.get(); return { data: () => ({ count: s.size }) }; } }),
      async get() { return qsnapOf(await call('query', { coll, q })); },
      async listDocuments() { return (await call('listDocuments', { coll })).map(docRef); },
      async add(d) { const r = api.doc(); await r.set(d); return r; }
    };
    return api;
  }
  const maskOf = args => { const last = args[args.length - 1]; const o = last && typeof last.get !== 'function' && !last.path ? args.pop() : null; return o && o.fieldMask ? o.fieldMask : null; };
  const writer = () => { const writes = []; const w = { writes, set(r, d, o) { writes.push(['set', r.path, enc(d), o || null]); return w; }, update(r, d) { writes.push(['update', r.path, enc(d)]); return w; }, delete(r) { writes.push(['delete', r.path]); return w; }, create(r, d) { writes.push(['create', r.path, enc(d)]); return w; } }; return w; };
  const db = {
    collection: c => query(c), doc: p => docRef(p), collectionGroup: () => { throw new Error('collectionGroup is not in the fake'); },
    async getAll(...args) { const fields = maskOf(args); return (await call('getAll', { paths: args.map(r => r.path), fields })).map(snapOf); },
    batch() { const w = writer(); w.commit = async () => { await call('batch', { writes: w.writes }); }; return w; },
    async runTransaction(fn) {
      for (let attempt = 0; attempt < 12; attempt++) {
        const reads = [], queries = [], w = writer();
        const tx = Object.assign(w, {
          async get(r) { if (r && r._isQuery) { const res = await call('query', { coll: r.path, q: r._q }); queries.push({ coll: r.path, q: r._q, sig: res.sig }); return qsnapOf(res); } const s = await call('get', { path: r.path }); reads.push({ path: r.path, sig: s.sig }); return snapOf(s); },
          async getAll(...args) { const fields = maskOf(args); const list = await call('getAll', { paths: args.map(r => r.path), fields: null }); for (const s of list) reads.push({ path: s.path, sig: s.sig }); return list.map(s => (fields && s.exists ? snapOf(Object.assign({}, s, { data: Object.fromEntries(Object.entries(s.data).filter(([k]) => fields.includes(k))) })) : snapOf(s))); }
        });
        const out = await fn(tx);
        const r = await call('commit', { reads, queries, writes: w.writes });
        if (r && r.conflict) continue;
        return out;
      }
      throw new Error('ABORTED: too much contention');
    }
  };
  const file = p => ({
    name: p,
    async save(buf, o) { await call('file', { p, m: 'save', a: [(Buffer.isBuffer(buf) ? buf : Buffer.from(String(buf))).toString('base64'), o || {}] }); },
    async download() { return [Buffer.from(await call('file', { p, m: 'download' }), 'base64')]; },
    async exists() { return call('file', { p, m: 'exists' }); },
    async delete() { return call('file', { p, m: 'delete' }); },
    async getMetadata() { return call('file', { p, m: 'getMetadata' }); },
    async setMetadata(m) { return call('file', { p, m: 'setMetadata', a: [m] }); },
    async copy(dst) { return call('file', { p, m: 'copy', a: [typeof dst === 'string' ? dst : dst.name] }); },
    async getSignedUrl(o) { return call('file', { p, m: 'getSignedUrl', a: [o] }); }
  });
  const bucket = { name: 'test-bucket', file, async getFiles() { return [(await call('files')).map(file)]; } };
  const FieldValue = { serverTimestamp: () => new FV('ts'), increment: n => new FV('inc', n), delete: () => new FV('del'), arrayUnion: (...v) => new FV('union', undefined, v), arrayRemove: (...v) => new FV('remove', undefined, v) };
  const admin = { firestore: Object.assign(() => db, { FieldValue, FieldPath: { documentId: () => ({ _id: true }) }, Timestamp }), storage: () => ({ bucket: () => bucket }), apps: [{}], initializeApp: () => ({}), credential: { cert: () => ({}) } };
  return { admin, db, call };
}

/* ── the local-only fetch, and the stub steps (both sides use them) ── */
const local = u => { try { const h = new URL(String((u && u.url) || u)).hostname; return h === '127.0.0.1' || h === 'localhost'; } catch (_) { return false; } };
function guard(fetchImpl, who) {
  const g = (u, i) => { if (!local(u)) { console.error(`E2E TRIPWIRE ${who}: no network outside 127.0.0.1: ${String((u && u.url) || u).slice(0, 200)}`); return Promise.reject(new Error('E2E: no network outside 127.0.0.1')); } return fetchImpl(u, i); };
  return Object.assign(g, fetchImpl);
}
function stubSteps(names, addLog, fn) {
  const ms = Number(process.env.E2E_UNIT_MS) || 0, steps = {};
  for (const s of names) steps[s] = [async () => { await addLog({ step: s, fn, pid: process.pid, at: Date.now() }); if (ms) await new Promise(r => setTimeout(r, ms)); }];
  return { steps, passItems: [], shadow: undefined, named: {}, loaded: [] };
}

/* ═══ the preload (node --require this file, with E2E_RPC set) ═══ */
if (process.env.E2E_RPC && !global.__e2eRemote) {
  global.__e2eRemote = true;
  const C = client(process.env.E2E_RPC), realLoad = Module._load;
  const steps = process.env.E2E_STEPS ? stubSteps(process.env.E2E_STEPS.split(','), d => C.db.collection('E2E_Log').add(d), 'cloud:' + (process.env.CHARM_NEST_WORKER_FN || 'server')) : null;
  const etsy = new Proxy({ SHOP_ID: 'test-shop' }, { get(t, k) { if (k in t) return t[k]; if (typeof k !== 'string' || k === 'then') return undefined; return async () => { console.error('E2E TRIPWIRE etsy: ' + k); throw new Error('Etsy must not be called (e2e)'); }; } });
  const stopStore = { async get() { const d = await C.call('etsyStop', {}); return d; }, async set() { console.error('E2E TRIPWIRE etsy-stop write'); throw new Error('the Etsy switch must not be written (e2e)'); } };
  let guarded = null;
  if (typeof globalThis.fetch === 'function' && !globalThis.__e2eNativeFetch) globalThis.__e2eNativeFetch = globalThis.fetch;
  if (typeof globalThis.fetch === 'function') globalThis.fetch = guard(globalThis.fetch.bind(globalThis), 'global fetch');
  Module._load = function (req, parent, ...rest) {
    if (req === 'firebase-admin' || req === './firebaseAdmin' || /[\\/]firebaseAdmin(\.js)?$/.test(req)) return C.admin;
    if (req === './_etsyMailEtsy' || /[\\/]_etsyMailEtsy(\.js)?$/.test(req)) return etsy;
    if (steps && (req === './_charmNestSteps' || /[\\/]_charmNestSteps(\.js)?$/.test(req))) return steps;
    if (req === 'node-fetch') { if (!guarded) guarded = guard(realLoad.call(this, req, parent, ...rest), 'node-fetch'); return guarded; }
    const m = realLoad.call(this, req, parent, ...rest);
    if ((req === './_etsyStop' || /[\\/]_etsyStop(\.js)?$/.test(req)) && m && typeof m._setStore === 'function' && !m.__e2e) { m._setStore(stopStore); m.__e2e = true; }
    return m;
  };
}

module.exports = { serve, client, guard, stubSteps, local };
