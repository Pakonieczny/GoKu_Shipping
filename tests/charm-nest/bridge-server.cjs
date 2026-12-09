// A local stand-in for the deployed site, for the bridge tests: serves the repo root on TWO origins (the sorter and the
// station are different origins in production, so the origin checks are exercised for real) and answers the Netlify
// functions both pages call with an in-memory fake — Etsy included — so a whole run can happen without the internet.
//   const { start } = require('./bridge-server.cjs'); const srv = await start(); … srv.close();
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
/* EMPNUM: the default test roster of the Employee Number login (firebaseOrders {pinLogin}); a test may hand its own as st.pins */
const PINS = { '111111': 'Paul K', '222222': 'Ana M', '333333': 'Tess Welder', '444444': 'Marco R.', '555555': 'Bea', '666666': 'Test Operator' };
const refuseNestedArrays = require('./_noNestedArrays.cjs');   // (st.strictArrays = true: the fake refuses what Firestore refuses, an array inside an array)
const root = path.join(__dirname, '../..');
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.mjs': 'text/javascript', '.css': 'text/css', '.json': 'application/json', '.png': 'image/png', '.jpg': 'image/jpeg', '.ai': 'application/pdf', '.pdf': 'application/pdf', '.otf': 'font/otf', '.ttf': 'font/ttf' };

function makeState(opts = {}) {
  const st = { docs: new Map(), blobs: new Map(), receipts: opts.receipts || [], counters: new Map(), calls: [], agentResults: opts.agentResults || {}, fail: {}, fn: {}, strictArrays: opts.strictArrays != null ? !!opts.strictArrays : process.env.CN_STRICT_ARRAYS === '1' };   // (opts.strictArrays / CN_STRICT_ARRAYS=1: every document written is checked for an array inside an array, as Firestore does)
  st.doc = (coll, id) => st.docs.get(coll + '/' + id);
  /* (a document's createTime, as Firestore's: when its path was first written, gone with the document; masterList `since` and the learned
      maps' `since` read it to count what was created after a copy was read) */
  const created = new Map(), rawSet = st.docs.set.bind(st.docs), rawDelete = st.docs.delete.bind(st.docs), rawClear = st.docs.clear.bind(st.docs);
  st.docs.set = (k, v) => { if (!st.docs.has(k)) created.set(k, Date.now()); return rawSet(k, v); };
  st.docs.delete = k => { created.delete(k); return rawDelete(k); };
  st.docs.clear = () => { created.clear(); return rawClear(); };
  st.createdAt = k => created.get(k);
  st.put = (coll, id, data, merge = true) => { const cur = merge && st.docs.get(coll + '/' + id) || {}; st.docs.set(coll + '/' + id, Object.assign({}, cur, data)); return st.docs.get(coll + '/' + id); };
  st.list = coll => [...st.docs.entries()].filter(([k]) => k.startsWith(coll + '/')).map(([k, v]) => Object.assign({ _id: k.slice(coll.length + 1) }, v));
  return st;
}
const json = (res, code, body, extra) => { res.writeHead(code, Object.assign({ 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': '*', 'Access-Control-Allow-Methods': 'GET,POST,OPTIONS,PUT' }, extra || {})); res.end(JSON.stringify(body)); };
const readBody = req => new Promise(r => { const c = []; req.on('data', d => c.push(d)); req.on('end', () => r(Buffer.concat(c))); });
const tokenUrl = (base, p) => `${base}/__blob/${encodeURIComponent(p)}?alt=media&token=t`;

/** The functions the two pages call, over the in-memory state. */
async function functions(st, name, req, res, base) {
  const q = Object.fromEntries(new URL(req.url, base).searchParams.entries());
  const bodyBuf = req.method === 'POST' ? await readBody(req) : null; let body = {}; try { body = bodyBuf && bodyBuf.length ? JSON.parse(bodyBuf.toString('utf8')) : {}; } catch (_) { body = {}; }
  st.calls.push({ name, op: body.op || q.op || null, body, q });
  if (st.fail[name]) return json(res, 500, { error: 'forced failure' });
  // a test may hand a function to the REAL handler (st.fn[name] = require('…/firebaseOrders.js').handler, over the same in-memory
  // Firestore): the stations' sign-in sessions and activity (POST {session} / {activity}), employeeEfficiency, and so on
  if (st.fn[name] && (name !== 'firebaseOrders' || (req.method === 'POST' && (body.session || Array.isArray(body.activity))))) {
    const out = await st.fn[name]({ httpMethod: req.method, headers: Object.fromEntries(Object.entries(req.headers)), queryStringParameters: q, body: bodyBuf ? bodyBuf.toString('utf8') : '' });
    res.writeHead(out.statusCode || 200, Object.assign({ 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': '*' }, out.headers || {})); return res.end(out.body || '');
  }
  if (name === 'authGate') return json(res, 200, { locked: false });
  // ── Design Station's Etsy ──
  if (name === 'listOpenOrders') { const off = +q.offset || 0; return json(res, 200, { results: st.receipts.slice(off, off + 100).map(r => Object.assign({}, r, { transactions: undefined })) }); }
  if (name === 'etsyOrderProxy') { const r = st.receipts.find(x => String(x.receipt_id) === String(q.orderId)); if (!r) return json(res, 404, { error: 'no such receipt' }); return json(res, 200, { receipt: Object.assign({}, r, { transactions: undefined }), transactions: r.transactions }); }
  // a listing's pictures, and the proxy the station hands the sorter: a 1×1 PNG is enough to prove the card paints it
  if (name === 'etsyImages') return json(res, 200, [{ listing_id: q.listingId, url_570xN: `${base}/__pic/${q.listingId}.jpg` }]);
  if (name === 'imageProxy') { res.writeHead(200, { 'Content-Type': 'image/png', 'Access-Control-Allow-Origin': '*', 'Cross-Origin-Resource-Policy': 'cross-origin' }); return res.end(Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAAC0lEQVR4nGP4DwQACfsD/fteaysAAAAASUVORK5CYII=', 'base64')); }
  if (name === 'refreshEtsyToken') return json(res, 200, { access_token: 'tok', refresh_token: 'ref', expires_in: 3600 });
  const SB = q.sandbox === '1' ? 'Sandbox_' : '';
  // the order timeline: the sorter's ops (charmNestLibrary, sandbox in the body) and the stations' door (firebaseOrders)
  if (name === 'charmNestLibrary' && TIMELINE_OPS.has(body.op)) { const out = await timelineOp(st, body.op, body, [true, 1, '1'].includes(body.sandbox) ? 'Sandbox_' : ''); return json(res, out && out.error ? 400 : 200, out); }
  if (name === 'firebaseOrders' && req.method === 'POST' && Array.isArray(body.timeline)) return json(res, 200, Object.assign({ success: true }, await timelineOp(st, 'timelineAdd', { events: body.timeline }, SB, { source: 'station', stationOnly: true })));
  if (name === 'firebaseOrders' && req.method === 'GET' && q.cancelCheck) return json(res, 200, Object.assign({ success: true }, await timelineOp(st, 'cancelCheck', { orderIds: q.cancelCheck }, SB)));
  if (name === 'firebaseOrders') {
    if (req.method === 'POST') {
      // the stations' Employee Number login (_stationPinLogin.js; the sorter's sign-in since EMPNUM, 26 Oct 2026): a test roster, st.pins (number -> name)
      if (body.pinLogin !== undefined) {
        if (!/^\d{6}$/.test(String(body.pinLogin))) return json(res, 400, { ok: false, error: 'an Employee Number is 6 digits' });
        const roster = st.pins || PINS, nm = roster[String(body.pinLogin)];
        st.pinTries = (st.pinTries || 0) + 1;
        return json(res, 200, typeof nm === 'string' ? { ok: true, name: nm } : { ok: false, error: 'not on the list' });
      }
      const RT = SB + 'Design_RealTime_Selected_Orders';
      if (Array.isArray(body.rtClaimIds)) { body.rtClaimIds.forEach(id => st.put(RT, id, { claimed: true, claimedBy: body.claimedBy || 'sorter', claimRun: body.claimRun || null, at: Date.now() })); return json(res, 200, { success: true, count: body.rtClaimIds.length }); }
      if (Array.isArray(body.rtUnclaimIds)) { body.rtUnclaimIds.forEach(id => st.put(RT, id, { claimed: false, claimedBy: null, at: Date.now() })); return json(res, 200, { success: true }); }
      if (Array.isArray(body.rtLockIds)) { body.rtLockIds.forEach(id => st.put(RT, id, { selected: true, selectedBy: body.clientId, page: body.page, at: Date.now() })); return json(res, 200, { success: true }); }
      if (Array.isArray(body.rtUnlockIds)) { body.rtUnlockIds.forEach(id => st.put(RT, id, { selected: false, selectedBy: null, at: Date.now() })); return json(res, 200, { success: true }); }
      if (Array.isArray(body.completedIds)) { body.completedIds.forEach(id => st.put(SB + 'Design_Completed Orders', id, { completed: true, at: Date.now() })); return json(res, 200, { success: true }); }
      if (Array.isArray(body.uncompleteIds)) { body.uncompleteIds.forEach(id => st.docs.delete(SB + 'Design_Completed Orders/' + id)); return json(res, 200, { success: true }); }
      if (typeof body.newMessage === 'string') {
        const coll = SB + 'Brites_Orders/' + body.orderNumber + '/messages';
        const messageId = body.designSetId ? 'designed-set-' + encodeURIComponent(body.designSetId) : null;
        st.put(SB + 'Brites_Orders', body.orderNumber, { touched: Date.now() });
        if (!messageId || !st.doc(coll, messageId)) st.put(coll, messageId || 'm' + Date.now() + Math.random().toString(36).slice(2, 6), { text: body.newMessage, senderName: body.employeeName || 'Staff', at: Date.now() });
        return json(res, 200, { success: true, ...(messageId ? {messageId} : {}) });
      }
      if (body.staffNote !== undefined) { st.put(SB + 'Brites_Orders', body.orderNumber, { 'Staff Note': body.staffNote }); return json(res, 200, { success: true }); }
      return json(res, 200, { success: true });
    }
    const RT = SB + 'Design_RealTime_Selected_Orders'; const DC = SB + 'Design_Completed Orders', BO = SB + 'Brites_Orders';
    if (q.dcFor != null) return json(res, 200, { success: true, orderNumbers: q.dcFor.split(',').filter(id => st.doc(DC, id)), now: Date.now() });
    if (q.staffNotesFor != null) return json(res, 200, { success: true, orderNumbers: q.staffNotesFor.split(',').filter(id => (st.doc(BO, id) || {})['Staff Note']), now: Date.now() });
    if (q.rtFor != null) { const locks = {}, claims = {}; q.rtFor.split(',').forEach(id => { const v = st.doc(RT, id); if (v && v.selected) locks[id] = v; if (v && v.claimed) claims[id] = { claimedBy: v.claimedBy, run: v.claimRun }; }); return json(res, 200, { success: true, locks, claims, now: Date.now() }); }
    if (q.rtSince != null) { const since = +q.rtSince; const locks = {}, unlocks = [], claims = {}, unclaims = []; st.list(RT).forEach(v => { if ((v.at || 0) < since) return; if (v.selected === true) locks[v._id] = { selectedBy: v.selectedBy, page: v.page, atMs: v.at }; else if (v.selected === false) unlocks.push(v._id); if (v.claimed === true) claims[v._id] = { claimedBy: v.claimedBy, run: v.claimRun, atMs: v.at }; else if (v.claimed === false) unclaims.push(v._id); }); return json(res, 200, { success: true, locks, unlocks, claims, unclaims, now: Date.now() }); }
    if (q.rt === '1') { const locks = {}, claims = {}; st.list(RT).forEach(v => { if (v.selected) locks[v._id] = v; if (v.claimed) claims[v._id] = { claimedBy: v.claimedBy, run: v.claimRun }; }); return json(res, 200, { success: true, locks, claims }); }
    if (q.dcSince != null) return json(res, 200, { success: true, orderNumbers: st.list(DC).filter(v => (v.at || 0) >= +q.dcSince).map(v => v._id), now: Date.now() });
    if (q.designCompleted === '1') return json(res, 200, { success: true, orderNumbers: st.list(DC).map(v => v._id) });
    if (q.staffNotes === '1') return json(res, 200, { success: true, orderNumbers: st.list(BO).filter(v => v['Staff Note']).map(v => v._id) });
    if (q.orderId) { const d = st.doc(BO, q.orderId); return json(res, 200, d ? { success: true, data: d } : { success: false, notFound: true }); }
    return json(res, 400, { error: 'unhandled' });
  }
  if (name === 'designArchive') { if (req.method === 'POST') { (body.orders || []).forEach(o => st.put(SB + 'Design_Order_Archive', o.receiptId, o)); return json(res, 200, { success: true, saved: (body.orders || []).length }); } if (q.op === 'index') return json(res, 200, { success: true, rows: [], nextCursor: null, now: Date.now() }); if (q.op === 'have') return json(res, 200, { success: true, have: [] }); return json(res, 200, { success: true, rows: [] }); }
  // ── sorter's functions: the real handlers against an in-memory firebase-admin ──
  if (name === 'etsyApiUsage') return json(res, 200, { verified: false, count: 0, error: 'no counters in the test server' });
  if (name === 'etsyApiProbe') return json(res, 200, { ok: true, verified: true, limitPerDay: 10000, remainingToday: 9990, note: 'test server' });
  // production artwork is read through the same-origin asset function, in ranged parts
  if (name === 'charmNestAsset') {
    const assets = require(path.join(root, 'netlify/functions/_charmNestAsset.js'));
    const headers = new Headers(); for (const [k, v] of Object.entries(req.headers)) headers.set(k, Array.isArray(v) ? v.join(',') : String(v));
    const out = await assets.serve(new Request(new URL(req.url, base), { method: req.method, headers }), st.bucket);
    res.writeHead(out.status, Object.fromEntries(out.headers.entries()));
    return res.end(out.body ? Buffer.from(await out.arrayBuffer()) : undefined);
  }
  if (name === 'charmNestLibrary' || name === 'charmNestOutput' || name === 'charmNestCheck' || name === 'etsySandbox' || name === 'charmNestAgent-background' || name === 'charmEngrave-background' || name === 'charmMaster-background') {
    const h = st.handlers[name]; if (!h) return json(res, 404, { error: 'no handler' });
    // the Charm Repo's password door (plans/repo-protect-1011): unless a test sets st.repoStrict, a call to a protected op carries a token the door issued on this
    // same in-memory Firestore, as if the master admin had unlocked (a body that brings its own repoToken is left alone; REPO_TEST says how to unlock for real)
    let bodyText = bodyBuf ? bodyBuf.toString('utf8') : '';
    if (!st.repoStrict && bodyText && (name === 'charmNestLibrary' || name === 'charmNestOutput')) {
      try {
        let b = JSON.parse(bodyText), changed = false;
        // (the sorter page is served with a stand-in token in its sessionStorage, see start(): the door issues a real one for it here)
        if (b && st.repoToken && b.repoToken === st.repoToken) { b = Object.assign({}, b); delete b.repoToken; changed = true; }
        // (and the page's standing unlock, stored in its localStorage with the same stand-in token, is the door's real one here: the page's questions about it, its Lock now and its
        //  delete-confirm without a password all reach the real code with a real session of this same in-memory Firestore)
        if (b && st.repoToken && b.sessionToken === st.repoToken && /^repo(Session|Lock|Unlock)$/.test(String(b.op))) { b = Object.assign({}, b, { sessionToken: await require('./_repoToken.cjs').session(st.db) }); changed = true; }
        const s2 = await require('./_repoToken.cjs')(name, b, st.db);
        if (changed || s2 !== b) bodyText = JSON.stringify(s2);
      } catch (_) { /* not JSON: left as it is */ }
    }
    const out = await h.handler({ httpMethod: req.method, headers: Object.fromEntries(Object.entries(req.headers)), body: bodyText, queryStringParameters: q });
    res.writeHead(out.statusCode || 200, Object.assign({ 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': '*' }, out.headers || {})); return res.end(out.body || '');
  }
  return json(res, 404, { error: 'no functions in the test server: ' + name });
}

/* The order timeline (netlify/functions/_orderTimeline.js) over the in-memory state, as the sorter (charmNestLibrary
   timelineAdd / timelineGet / cancelCheck) and the stations (firebaseOrders POST {timeline}, GET ?cancelCheck=) call it.
   Events land in st under (Sandbox_)Order_Timeline, cancel records are read from (Sandbox_)Charm_Nest_Cancelled (where
   the real cancelPut writes them). timelineGet answers the recorded events alone (with `where`); the events derived from
   the shop's other records have their own test (timeline-derive.cjs). */
const Timeline = require(path.join(root, 'netlify/functions/_orderTimeline.js'));
const TIMELINE_OPS = new Set(['timelineAdd', 'timelineGet', 'cancelCheck']);
const plainCopy = d => JSON.parse(JSON.stringify(d || {}));
function timelineDb(st) {
  const doc = (c, id) => ({ id, _c: c, async get() { const d = st.doc(c, id); return { exists: !!d, id, data: () => (d ? plainCopy(d) : undefined) }; } });
  return {
    // (as Firestore: an equality query answers in document-id order; orderBy("__name__").startAfter(id) pages it — the
    //  store's paged reads of a long history)
    collection: c => ({ doc: id => doc(c, id), where: (f, op, v) => { const q = after => ({ orderBy: () => q(after), startAfter: a => q(a), limit: n => ({ async get() { const docs = st.list(c).filter(x => x[f] === v && (after == null || x._id > after)).sort((a, b) => (a._id < b._id ? -1 : a._id > b._id ? 1 : 0)).slice(0, n).map(({ _id, ...d }) => ({ id: _id, data: () => plainCopy(d) })); return { docs, size: docs.length }; } }) }); return q(null); } }),
    async getAll(...refs) { return Promise.all(refs.filter(r => r && typeof r.get === 'function').map(r => r.get())); },
    batch() { const ops = []; return { set: (r, d) => ops.push(() => st.put(r._c, r.id, d)), async commit() { ops.forEach(o => o()); } }; }
  };
}
async function timelineOp(st, op, b, prefix, extra = {}) {
  const db = timelineDb(st);
  if (op === 'timelineAdd') return Timeline.add(db, { serverTimestamp: () => Date.now() }, b.events, Object.assign({ prefix, source: 'sorter' }, extra));
  // (st.deriveTimeline = true: the real derivation over the in-memory Firestore, as production answers: the events the shop's records tell, `where`, placementRev)
  if (op === 'timelineGet') return st.deriveTimeline && st.db ? Timeline.get(st.db, b.orderId, { prefix }) : Timeline.get(db, b.orderId, { prefix, derive: false });
  return Timeline.cancelCheck(db, b.orderIds || b.orderId, { prefix });
}

/* firebase-admin's Timestamp: new Timestamp(seconds, nanoseconds) (cancelList's cursor builds one), fromMillis, now;
   seconds and nanoseconds read as the real one's (kept as _seconds/_nanoseconds, so JSON shows what Firestore's does),
   and valueOf makes two of them compare with < and >, as the real one does. A server timestamp is stored as one. */
class Timestamp {
  constructor(seconds, nanoseconds) { this._seconds = Math.floor(+seconds || 0); this._nanoseconds = Math.floor(+nanoseconds || 0); }
  get seconds() { return this._seconds; }
  get nanoseconds() { return this._nanoseconds; }
  static fromMillis(ms) { const s = Math.floor(ms / 1000); return new Timestamp(s, Math.round((ms - s * 1000) * 1e6)); }
  static fromDate(d) { return Timestamp.fromMillis(d.getTime()); }
  static now() { return Timestamp.fromMillis(Date.now()); }
  toMillis() { return this._seconds * 1000 + Math.floor(this._nanoseconds / 1e6); }
  toDate() { return new Date(this.toMillis()); }
  isEqual(o) { return o instanceof Timestamp && o._seconds === this._seconds && o._nanoseconds === this._nanoseconds; }
  valueOf() { return String(this._seconds + 62135596800).padStart(12, '0') + '.' + String(this._nanoseconds).padStart(9, '0'); }
}

/* a where() on a field PATH ("review.state") reads the nested field, as Firestore does (a flat key of that very name still wins: the old fake read only flat keys, so a query on a nested field found nothing) */
const fieldOf = (d, f) => { if (d[f] !== undefined || !String(f).includes('.')) return d[f]; let x = d; for (const k of String(f).split('.')) { if (x == null) return undefined; x = x[k]; } return x; };
/** firebase-admin fake shared by the real charmNest* handlers (the same shape tests/charm-nest/functions.cjs injects). */
function fakeAdmin(st, base) {
  const SERVER_TS = { __ts: true };
  const FieldValue = { serverTimestamp: () => SERVER_TS, increment: n => ({ __inc: n }), delete: () => ({ __del: true }) };
  const apply = (target, src) => { for (const [k, v] of Object.entries(src)) { if (v && v.__inc != null) target[k] = (target[k] || 0) + v.__inc; else if (v && v.__del) delete target[k]; else if (v === SERVER_TS) target[k] = Timestamp.now(); else target[k] = v; } return target; };   // fixed when written, as Firestore does: a clock read on every get made each record look changed
  /* (a document's update time, as Firestore's: it changes with every write to the document, which here is a new object in
      st.docs; st.reads counts the documents read, as Firestore bills them; st.queries the queries run) */
  const stamps = new WeakMap(); let stamped = 0;
  const updateTime = d => { let t = stamps.get(d); if (!t) stamps.set(d, t = Timestamp.fromMillis(1790000000000 + ++stamped)); return t; };
  const createTime = k => { const t = st.createdAt && st.createdAt(k); return t != null ? Timestamp.fromMillis(t) : undefined; };
  /* (st.tick(what): a test's hook, awaited at each read and at each commit, where a reader or a writer may look in; a hook that
      runs other ops of its own sets st.quiet while it does, so that they are not looked into in turn. A read made with a `view`
      (a snapshot Map of st.docs, as a read-only transaction's) sees the documents as they were then) */
  const tick = async what => { if (st.tick && !st.quiet) await st.tick(what); };
  const docRef = (coll, id) => ({ id, path: coll + '/' + id, collection: sub => collection(coll + '/' + id + '/' + sub), async get(view) { if (st.tick) await tick('get ' + coll + '/' + id); const d = (view || st.docs).get(coll + '/' + id); st.reads = (st.reads || 0) + 1; if (st.getBytes && d && !st.inGetAll) st.readBytes = (st.readBytes || 0) + JSON.stringify(d).length; return { exists: !!d, id, data: () => (d ? { ...d } : undefined), get: k => d && d[k], updateTime: d ? updateTime(d) : undefined, createTime: d ? createTime(coll + '/' + id) : undefined }; }, async set(data, o) { if (st.strictArrays) refuseNestedArrays(data, coll + '/' + id); const cur = (o && o.merge && st.docs.get(coll + '/' + id)) || {}; st.docs.set(coll + '/' + id, apply({ ...cur }, data)); }, async update(data) { if (st.strictArrays) refuseNestedArrays(data, coll + '/' + id); const cur = st.docs.get(coll + '/' + id); if (!cur) throw new Error('NOT_FOUND: ' + coll + '/' + id); st.docs.set(coll + '/' + id, apply({ ...cur }, data)); }, async create(data) { if (st.docs.has(coll + '/' + id)) throw new Error('6 ALREADY_EXISTS: ' + coll + '/' + id); if (st.strictArrays) refuseNestedArrays(data, coll + '/' + id); st.docs.set(coll + '/' + id, apply({}, data)); }, async delete() { st.docs.delete(coll + '/' + id); } });
  /* (orderBy(FieldPath.documentId()) orders by the document's id; several orderBy order by each in turn, and startAfter
     starts past the values given, one for each, as Firestore's cursor does) */
  /* (st.collEntries(coll), opt-in: a seeded test of hundreds of thousands of documents hands one collection's entries, so a query does not scan every document; the filters read the stored fields without copying them) */
  const query = (coll, filters = [], order = [], lim = 0, after = null) => ({ where: (f, op, v) => query(coll, filters.concat([[f, op, v]]), order, lim, after), orderBy: (f, dir) => query(coll, filters, order.concat([[f, dir || 'asc']]), lim, after), limit: n => query(coll, filters, order, n, after), startAfter: (...v) => query(coll, filters, order, lim, v), select() { return this; }, count() { const q = this; return { get: async () => { const r = await q.get(); return { data: () => ({ count: r.size }) }; } }; }, async get(view) { if (st.tick) await tick('query ' + coll); st.queries = (st.queries || 0) + 1; let rows = [...(!view && st.collEntries ? st.collEntries(coll) : (view || st.docs).entries())].filter(([k]) => k.startsWith(coll + '/') && !k.slice(coll.length + 1).includes('/')).map(([k, v]) => ({ id: k.slice(coll.length + 1), exists: true, _raw: v, data: () => ({ ...v }), ref: docRef(coll, k.slice(coll.length + 1)), get: f => v[f], updateTime: updateTime(v), createTime: createTime(k) })); for (const [f, op, v] of filters) rows = rows.filter(r => { const x = f === '__name__' ? r.id : fieldOf(r._raw, f); return op === '==' ? x === v : op === '>=' ? x >= v : op === '<=' ? x <= v : op === '>' ? x > v : op === '<' ? x < v : op === '!=' ? x !== v : op === 'in' ? v.includes(x) : op === 'array-contains' ? Array.isArray(x) && x.includes(v) : op === 'array-contains-any' ? Array.isArray(x) && x.some(e => v.includes(e)) : true; }); const norm = x => (x && x.toMillis ? x.toMillis() : x), key = (r, f) => norm(f === '__name__' ? r.id : r._raw[f]), cmp = (x, y) => (x > y ? 1 : x < y ? -1 : 0); if (order.length) rows.sort((a, b) => { for (const [f, dir] of order) { const c = cmp(key(a, f), key(b, f)); if (c) return dir === 'desc' ? -c : c; } return 0; }); if (order.length && after != null) rows = rows.filter(r => { for (const [i, [f, dir]] of order.entries()) { if (i >= after.length) return false; const x = key(r, f); if (x === undefined) return false; const c = cmp(x, norm(after[i])); if (c) return dir === 'desc' ? c < 0 : c > 0; } return false; }); if (lim) rows = rows.slice(0, lim); st.reads = (st.reads || 0) + rows.length; return { size: rows.length, docs: rows, empty: !rows.length, forEach: fn => rows.forEach(fn) }; }, async add(data) { const id = 'auto' + Math.random().toString(36).slice(2, 8); await docRef(coll, id).set(data); return docRef(coll, id); }, doc: id => docRef(coll, id || 'auto' + Math.random().toString(36).slice(2, 10)) });
  // (listDocuments, as Firestore's: every document named under the collection, written or only holding a subcollection; the sandbox reset sweeps an order's messages by it)
  const collection = c => Object.assign(query(c), { listDocuments: async () => [...new Set([...st.docs.keys()].filter(k => k.startsWith(c + '/')).map(k => k.slice(c.length + 1).split('/')[0]))].sort().map(id => docRef(c, id)) });
  /* A batch commits all at once, as Firestore's does (every write lands before anything else can run: a reader between two of
     them saw half a change here that it cannot see there). A transaction is, by default, a pass-through (reads and writes happen
     as they are called). With st.atomic = true it is Firestore's: its writes are held until it commits and land together, a read
     that another commit changed before then makes it run again (optimistic, up to five more times: st.txRetries counts them),
     and a read-only one sees the documents as they were when it began. */
  const isQuery = x => typeof x.orderBy === 'function';
  const db = { collection, batch() { const ops = []; return { set: (ref, data, o) => ops.push(() => ref.set(data, o)), update: (ref, data) => ops.push(() => ref.update(data)), create: (ref, data) => ops.push(() => ref.create(data)), delete: ref => ops.push(() => ref.delete()), async commit() { if (st.tick) await tick('commit'); await Promise.all(ops.map(o => o())); } }; }, async getAll(...refs) { /* a trailing { fieldMask } is read options, not a document */ let opts = null; if (refs.length && typeof refs[refs.length - 1].get !== 'function') opts = refs.pop(); st.inGetAll = (st.inGetAll || 0) + 1; let snaps; try { snaps = await Promise.all(refs.map(r => r.get())); } finally { st.inGetAll--; } if (!st.strictMasks) return snaps;
      /* st.strictMasks (opt-in): a read with a fieldMask returns only those fields, as Firestore does, and st.readBytes counts the bytes of what came back */
      const mask = opts && Array.isArray(opts.fieldMask) ? new Set(opts.fieldMask) : null; st.readBytes = st.readBytes || 0;
      return snaps.map(sn => { if (!sn.exists) return sn; const whole = sn.data(), data = mask ? Object.fromEntries(Object.entries(whole).filter(([k]) => mask.has(k))) : whole; st.readBytes += JSON.stringify(data).length; return mask ? { ...sn, data: () => ({ ...data }), get: k => data[k] } : sn; }); },
    async runTransaction(fn, opts) {
      if (!st.atomic) { const t = { get: ref => ref.get(), getAll: (...refs) => db.getAll(...refs), set: (ref, data, o) => { if (st.strictArrays) refuseNestedArrays(data, ref.path); return ref.set(data, o); }, update: (ref, data) => { if (st.strictArrays) refuseNestedArrays(data, ref.path); return ref.update(data); }, delete: ref => ref.delete() }; t.create = (ref, data) => ref.create(data); return fn(t); }
      const readOnly = !!(opts && opts.readOnly);
      for (let attempt = 0; ; attempt++) {
        const view = readOnly ? new Map(st.docs) : undefined, seen = new Map(), writes = [];
        const note = (path, ut) => { if (!seen.has(path)) seen.set(path, ut ? ut.valueOf() : null); };
        const t = {
          get: async x => { const r = await x.get(view); if (isQuery(x)) r.docs.forEach(d => note(d.ref.path, d.updateTime)); else note(x.path, r.exists ? r.updateTime : null); return r; },
          getAll: async (...refs) => { if (refs.length && typeof refs[refs.length - 1].get !== 'function') refs.pop(); return Promise.all(refs.map(r => t.get(r))); },
          set: (ref, data, o) => { writes.push(() => ref.set(data, o)); return t; }, create: (ref, data) => { writes.push(() => ref.create(data)); return t; }, update: (ref, data) => { writes.push(() => ref.update(data)); return t; }, delete: ref => { writes.push(() => ref.delete()); return t; }
        };
        const out = await fn(t);
        if (st.tick) await tick('tx commit');
        // (no await from here to the end of the writes: the check and the commit are one step)
        const changed = !readOnly && [...seen].some(([path, ut]) => { const cur = st.docs.get(path); return (cur ? updateTime(cur).valueOf() : null) !== ut; });
        if (changed && attempt < 5) { st.txRetries = (st.txRetries || 0) + 1; continue; }
        if (changed) throw new Error('ABORTED: too much contention on these documents');
        await Promise.all(writes.map(w => w()));
        return out;
      }
    } };
  const bucket = { name: 'test-bucket', /* one page of names in order, as the real listing (autoPaginate:false) returns it */ async getFiles(q = {}) { const names = [...st.blobs.keys()].filter(k => k.startsWith(q.prefix || '')).sort().filter(k => !q.pageToken || k > q.pageToken), page = names.slice(0, q.maxResults || 1000); return [page.map(n => this.file(n)), names.length > page.length ? Object.assign({}, q, { pageToken: page[page.length - 1] }) : null]; }, async getMetadata() { return [{ location: 'TEST', storageClass: 'STANDARD', cors: [{ origin: st.corsOrigins || ['*'], method: ['GET', 'PUT', 'HEAD'], responseHeader: ['Content-Type'], maxAgeSeconds: 3600 }] }]; }, file(p) { return { name: p, async save(buf, o) { st.blobs.set(p, { buf: Buffer.from(buf), generation: (st.generation = (st.generation || 0) + 1), meta: { contentType: o && o.contentType, metadata: (o && o.metadata && o.metadata.metadata) || {} } }); }, async exists() { return [st.blobs.has(p)]; }, async download() { const b = st.blobs.get(p); if (!b) throw new Error('no blob ' + p); return [b.buf]; }, async delete() { st.blobs.delete(p); }, async getMetadata() { const b = st.blobs.get(p); if (!b) throw Object.assign(new Error('no blob'), { code: 404 }); return [{ contentType: b.meta.contentType, size: b.buf.length, generation: b.generation || 1, metadata: Object.assign({ firebaseStorageDownloadTokens: 't' }, b.meta.metadata) }]; }, createReadStream({ start = 0, end } = {}) { const b = st.blobs.get(p); if (!b) throw Object.assign(new Error('no blob'), { code: 404 }); return require('stream').Readable.from([b.buf.subarray(start, end == null ? b.buf.length : end + 1)]); }, async setMetadata(m) { const b = st.blobs.get(p) || { buf: Buffer.alloc(0), meta: { metadata: {} } }; if (m.contentType) b.meta.contentType = m.contentType; Object.assign(b.meta.metadata, m.metadata || {}); st.blobs.set(p, b); }, async getSignedUrl() { return [`${base}/__put/${encodeURIComponent(p)}`]; } }; } };
  return { firestore: Object.assign(() => db, { FieldValue, Timestamp, FieldPath: { documentId: () => '__name__' } }), storage: () => ({ bucket: () => bucket }) };
}

async function start(opts = {}) {
  const st = makeState(opts);
  const servers = [];
  /* The Charm Repo is locked for uploads, removals, changes and downloads (charm-nest-repo-lock.js): the page asks for a password and keeps
     the token it is given in sessionStorage. A test that is not about the lock must not wait for a person, so the sorter page is served
     with an unlock token already in its tab's sessionStorage (`other` serves every upload / change / download; a delete is never held).
     The token is made new each run and is the fake server's (st.repoToken, srv.repoToken); { repoSeed: false } serves the page locked.
     PERSON (26 Oct 2026): nothing is kept for the computer any more, so the Settings ops' unlock (the sandbox's pull, reset, a purge) is seeded as the tab's carried
     unlock (cn.repoCarry.v1, as Settings carries it across its own reload), with no person on it: it serves those ops whoever signs in. Opening Settings still asks
     (unlockSettings). */
  const repoToken = 'tt-' + crypto.randomBytes(12).toString('hex'); st.repoToken = repoToken;
  const repoSeed = opts.repoSeed === false ? '' : `<script>try{var k='cn.repoLock.v1';if(!sessionStorage.getItem(k))sessionStorage.setItem(k,JSON.stringify({other:{t:${JSON.stringify(repoToken)},e:Date.now()+8*3600*1000}}))}catch(_){}try{var q='cn.repoCarry.v1';if(!sessionStorage.getItem(q))sessionStorage.setItem(q,JSON.stringify({t:${JSON.stringify(repoToken)},e:Date.now()+8*3600*1000}))}catch(_){}</script>`;
  const handler = (base) => async (req, res) => {
    try {
      if (req.method === 'OPTIONS') return json(res, 204, {});
      const u = new URL(req.url, base); const p = decodeURIComponent(u.pathname);
      if (p.startsWith('/.netlify/functions/')) return functions(st, p.slice('/.netlify/functions/'.length), req, res, base);
      if (p.startsWith('/__put/')) { const key = decodeURIComponent(p.slice(7)); const buf = await readBody(req); st.blobs.set(key, { buf, generation: (st.generation = (st.generation || 0) + 1), meta: { contentType: req.headers['content-type'], metadata: { firebaseStorageDownloadTokens: 't' } } }); return json(res, 200, { ok: true }); }
      if (p.startsWith('/__blob/')) { const key = decodeURIComponent(p.slice(8)); const b = st.blobs.get(key); if (!b) { res.writeHead(404); return res.end(); } res.writeHead(200, { 'Content-Type': b.meta.contentType || 'application/octet-stream', 'Access-Control-Allow-Origin': '*', 'Cross-Origin-Resource-Policy': 'cross-origin' }); return res.end(b.buf); }
      const f = path.join(root, p === '/' ? 'charm-nest-1.html' : p);
      if (!f.startsWith(root) || !fs.existsSync(f) || fs.statSync(f).isDirectory()) { res.writeHead(404, { 'Access-Control-Allow-Origin': '*' }); return res.end(); }
      const headers = { 'Content-Type': MIME[path.extname(f)] || 'application/octet-stream', 'Cross-Origin-Opener-Policy': 'same-origin', 'Cross-Origin-Embedder-Policy': 'require-corp', 'Cross-Origin-Resource-Policy': 'cross-origin', 'Access-Control-Allow-Origin': '*' };
      if (p === '/design-1.html') headers['Content-Security-Policy'] = `frame-ancestors 'self' ${opts.sorterOrigin || 'http://127.0.0.1:*'} http://localhost:* http://127.0.0.1:*`;
      if (repoSeed && path.basename(f) === 'charm-nest-1.html') { res.writeHead(200, headers); return res.end(fs.readFileSync(f, 'utf8').replace(/<head[^>]*>/i, m => m + repoSeed)); }
      res.writeHead(200, headers); fs.createReadStream(f).pipe(res);
    } catch (e) { json(res, 500, { error: e.message }); }
  };
  // (the origin is read once, when the server starts: s.address() is null once it has closed, and a late request then threw "port of null")
  const listen = host => new Promise(r => { let origin = ''; const s = http.createServer((req, res) => handler(origin)(req, res)); s.listen(0, host, () => { origin = `http://${host}:${s.address().port}`; r(s); }); });
  const sorter = await listen('127.0.0.1'); const station = await listen('localhost');
  servers.push(sorter, station);
  const sorterOrigin = `http://127.0.0.1:${sorter.address().port}`, stationOrigin = `http://localhost:${station.address().port}`;
  // the real charmNest* handlers against the in-memory admin; node-fetch (the background kicks) rewired to call the handlers directly
  const admin = fakeAdmin(st, stationOrigin);
  st.bucket = admin.storage().bucket();
  const fnDir = path.join(root, 'netlify/functions');
  const Module = require('module'), realLoad = Module._load;
  const handlers = {};
  Module._load = function (req, ...rest) {
    if (req === 'node-fetch') return async (url, init) => { const name = String(url).split('/.netlify/functions/')[1]; const h = handlers[name]; if (!h) return { ok: false, status: 404, statusText: 'no handler', text: async () => '' }; setTimeout(() => h.handler({ httpMethod: 'POST', headers: {}, body: init && init.body || '' }).catch(e => console.error('bg', e)), 20); return { ok: true, status: 202, text: async () => '' }; };
    if (req === 'firebase-admin' || /[\/]firebaseAdmin(\.js)?$/.test(req) || req === './firebaseAdmin') return admin;
    if (req === '@resvg/resvg-js') throw new Error('not installed in the test');
    return realLoad.call(this, req, ...rest);
  };
  for (const n of ['charmNestLibrary', 'charmNestOutput', 'charmNestCheck', 'etsySandbox', 'charmNestAgent-background', 'charmEngrave-background', 'charmMaster-background']) { delete require.cache[require.resolve(path.join(fnDir, n + '.js'))]; handlers[n] = require(path.join(fnDir, n + '.js')); }
  // the model is a stub: answers per mode from opts.agentResults or a sensible default
  const anthro = require(path.join(fnDir, '_etsyMailAnthropic.js'));
  anthro.callClaudeRaw = async (o) => { const sys = (o.system && o.system[0] && o.system[0].text) || ''; const mode = /Grade EVERY numbered charm/.test(sys) ? 'packing' : /engraver and decide/.test(sys) ? 'engraveIntent' : /rendered BACK/.test(sys) ? 'engraveReview' : /strip directly BELOW/.test(sys) ? 'labelRead' : /quality reviewer/.test(sys) ? 'grouping' : /final inspector/.test(sys) ? 'layout' : 'name'; const fn = st.agentResults[mode]; const text = JSON.stringify(typeof fn === 'function' ? fn(o) : (fn || defaultAgent(mode, o))); return { stop_reason: 'end_turn', usage: { input_tokens: 1, output_tokens: 1 }, content: [{ type: 'text', text }] }; };
  process.env.ANTHROPIC_API_KEY = 'test';
  st.handlers = handlers; st.admin = admin; st.db = admin.firestore();   // (a test may read through the real functions' own db: the order timeline's derivation)
  // Paul's login for the repo door, throwaway and only in this in-memory state: operator `paul`, password REPO_TEST.password
  { const salt = crypto.randomBytes(32), hash = crypto.pbkdf2Sync(REPO_TEST.password, salt, 2000, 64, 'sha512'); st.put('EtsyMail_Operators', 'paul', { username: 'paul', displayName: 'Paul K', role: 'owner', passwordHash: hash.toString('hex'), salt: salt.toString('hex'), iterations: 2000, digest: 'sha512' }, false); }   // (a test may read through the real functions' own db: the order timeline's derivation)
  return { st, sorterOrigin, stationOrigin, repoToken, close: () => { servers.forEach(s => s.close()); Module._load = realLoad; }, blobUrl: p => tokenUrl(stationOrigin, p) };
}
function defaultAgent(mode, o) {
  if (mode === 'engraveIntent') { const txt = String(o.messages[0].content[0].text); const m = /Personalisation field: (\[.*?\])/.exec(txt); let pers = []; try { pers = JSON.parse(m ? m[1] : '[]'); } catch (_) {} const engrave = pers.length > 0; return { engrave, text: pers.join('\n'), source: engrave ? 'personalization' : 'none', sourceQuote: pers[0] || '', requests: { side: 'back', font: null, handwriting: false, image: false }, questions: [], confidence: engrave ? 0.97 : 0.95 }; }
  if (mode === 'engraveReview') return { legible: true, notes: 'reads fine', concerns: [] };
  // shape grades for the solver: one profile per numbered shape on the contact sheet
  if (mode === 'packing') { const txt = String(o.messages[0].content[0].text); let pieces = []; try { pieces = JSON.parse(txt.slice(txt.indexOf('Numbered shapes:') + 16)); } catch (_) {} return { profiles: pieces.map(p => ({ index: p.index, adaptability: 60, interlock: 40, edgeAffinity: 50, priority: 50, edgeRole: 'either', family: 'compact', mates: ['compact'], angles: [0, 90], note: 'test grade' })), pairs: [], suggestions: [], summary: 'test grades' }; }
  if (mode === 'labelRead') return { reads: [] };
  if (mode === 'grouping') { const n = (o.messages[0].content.filter(c => c.type === 'image').length - 1); return { verdicts: Array.from({ length: n }, (_, i) => ({ index: i, verdict: 'complete', mergeInto: null, note: '' })), realCharmCount: n, summary: 'all complete' }; }
  if (mode === 'layout') return { ok: true, issues: [], summary: 'fine' };
  return { charms: [] };
}
const REPO_TEST = { password: 'test-' + crypto.randomBytes(8).toString('hex') };   // (the stand-in's operator `paul`: made fresh at every start, offline only, never a real login)
/* EMPNUM (Paul, 26 Oct 2026): the sorter signs a person in only with their Employee Number (charm-nest-account.js signInNumber; a name set by a script switches
   nobody). A test signs someone in the same way: the name goes on this fake server's roster (st.pins) under a number of its own, and the page enters it.
     pinOf(st, name) -> the number                    signInAs(page, srv, name) -> the name the page signed in (throws when it did not) */
let pinSeq = 700000;
function pinOf(st, name) {
  st.pins = st.pins || Object.assign({}, PINS);
  for (const [k, v] of Object.entries(st.pins)) if (v === name) return k;
  const k = String(++pinSeq); st.pins[k] = name; return k;
}
async function signInAs(page, srv, name) {
  const num = pinOf(srv.st || srv, name);
  return page.evaluate(n => CNAccount.signInNumber(n).then(r => { if (!r || !r.ok) throw new Error('not signed in: ' + (r && r.error)); return r.name; }), num);
}
/* PERSON (Paul, 26 Oct 2026: "the Settings menu now opens without the need for a password ... I need the password to be re-implemented"): Settings asks for the
   admin password EVERY time it is opened (charm-nest-repo-lock.js). A test that opens it answers the real dialog with the stand-in operator's password (REPO_TEST),
   after its own click on Settings: → true when the menu opened. */
async function unlockSettings(page, timeout = 10000) {
  const dlg = 'dialog.repoDlg[data-repo-action="settings"]';
  const asked = page.waitForSelector(dlg, { timeout }).then(() => 'ask', () => ''), open = page.waitForSelector('#dlgSettings[open]', { timeout }).then(() => 'open', () => '');
  if ((await Promise.race([asked, open])) === 'ask' && await page.$(dlg + '[open] #repoPw')) {   // (answered already by answerSettingsAsks: the menu just opens)
    await page.fill(dlg + ' #repoPw', REPO_TEST.password).catch(() => {});
    await page.click(dlg + ' [data-k=go]').catch(() => {});
  }
  return page.waitForSelector('#dlgSettings[open]', { timeout }).then(() => true, () => false);
}
/* PERSON: the sandbox's own Settings ops outside the menu (Start on the Orders tab, a Reset called by a test, the pull after it) ask for the password like the menu;
   a test of those flows answers each ask as the person running the sandbox would, with the stand-in's password: on every page of the context, after every reload. */
async function answerSettingsAsks(ctxOrPage) {
  await ctxOrPage.addInitScript(pw => {
    const go = () => { const d = document.querySelector('dialog.repoDlg[open][data-repo-action="settings"]'); if (!d || d.dataset.answered) return; const f = d.querySelector('#repoPw'), b = d.querySelector('[data-k=go]'); if (!f || !b) return; d.dataset.answered = '1'; f.value = pw; b.click(); };
    try { new MutationObserver(go).observe(document, { childList: true, subtree: true, attributes: true, attributeFilter: ['open'] }); } catch (_) {}
  }, REPO_TEST.password);
}
module.exports = { start, makeState, Timestamp, fakeAdmin, REPO_TEST, PINS, pinOf, signInAs, unlockSettings, answerSettingsAsks };
if (require.main === module) start().then(s => console.log('sorter', s.sorterOrigin, 'station', s.stationOrigin));
