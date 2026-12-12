/*  netlify/functions/_charmNestFeed.js — CHANGEFEED, part 2 of 2: read only what changed (Paul, 9 Dec 2026: "cut that bill in half … marginal effects on how it functions and
 *  how real time it is"). Part 1 (_writeStamp.js) makes every write to a Charm Sorter collection carry the instant it landed (`_u`, Firestore's own clock).
 *
 *  A function instance that has read a document keeps it (its own memory: a warm server instance; nothing is kept in any browser), and before it answers from that copy it asks
 *  Firestore, once per collection, what was written there since its last look (`where("_u", ">", …)`: the ids and update times only) and what was deleted (the delete markers,
 *  Ops_Gone_<collection>). A copy older than a change it hears of is dropped and read again, with the fields its caller asks for. That costs one read per question plus two per
 *  document that did change, instead of one per document asked every time; the bytes sent are the changed documents' asked fields only. The copy answered from is the record
 *  Firestore holds at that moment: the same answer as a plain read, as fresh (each answer starts with its own look; a write that landed before the ask is always seen).
 *
 *    docsByIds(db, coll, ids, { fieldMask })   = getAll(...refs, { fieldMask }): a snapshot per id, in the order asked (missing ones too)
 *    docsWhere(db, coll, [[field, value], …], { select }) = collection.where(field, "==", value)….select(…).get().docs: the documents in document-id order
 *    queryKept(db, coll, key, run)             = run() (any query of coll: array-contains-any, order, limit), asked again only once something in coll was written or deleted
 *
 *  Kept honest four ways: a look reaches 5 seconds behind the last one (the stamp is Firestore's time to the millisecond; a copy already as new as a change it hears of again is
 *  kept); a query's members are counted by Firestore at every ask (count(): one read) and read again when the count disagrees; every copy is checked against Firestore's update
 *  time at least every 10 minutes (a one-field read) and read again if it differs; a look that finds MAX_CHANGES changes starts that collection again. Used only when the stamps are
 *  known to be complete: this process stamps (_writeStamp installed), and Ops_Feed/epoch, made by the first stamped write, is older than any function that could still run code
 *  from before them (20 minutes). Anything unexpected reads exactly as before. CHARM_NEST_FEED=0 turns the readers off (the stamps go on; they cost nothing); WRITE_STAMP=off turns
 *  both off and removes the epoch, so that turning them on again waits the 20 minutes again.                                                                                    */
"use strict";
const { stampedColl, FIELD, GONE } = require("./_writeStamp");
const stamped = coll => !!stampedColl(String(coll || "") + "/_");   // (a collection whose every write is stamped)
const VERIFY_MS = 10 * 60000;          // (each copy and each query's members checked against Firestore at least this often)
const OVERLAP_MS = 5000;               // (a look reaches this far behind the last one: the stamp's millisecond against the read time's microsecond, and any clock doubt)
const EPOCH_AGE_MS = 20 * 60000;       // (the stamps are trusted once the first stamped write is this old: a background function runs 15 minutes at most)
const EPOCH_RETRY_MS = 2 * 60000;
const MAX_CHANGES = 300;               // (a look that finds this many changes in one collection starts that collection again: cheaper than catching up)
const MAX_BYTES = 64 * 1024 * 1024;    // (the copies one instance keeps, by their JSON size; the least recently used go first)
const ROOT = global.__charmNestFeed || (global.__charmNestFeed = { dbs: new WeakMap() });
const stats = ROOT.stats || (ROOT.stats = { calls: 0, looks: 0, changes: 0, gone: 0, served: 0, read: 0, verified: 0, counts: 0, refreshes: 0, drops: 0, plain: 0, errors: 0, keptAsked: 0, keptServed: 0, lookShared: 0, keptPatched: 0 });
/* SHAREDLOOK (Paul, 11 Dec 2026: "we already cut everything down"): the Library's sheet list asks 50 kept queries side by side, and each one began with its own look (2 reads):
   inside one request (scope(): the Library's handler), a look of the same collection begun under LOOK_SHARE_MS ago by another read of that request is shared, unless this process
   wrote to that collection since it began (its own write is always seen). Another request never shares a look it did not begin: what landed before it asked is always seen. */
const LOOK_SHARE_MS = 1000;
const ALS = ROOT.als || (ROOT.als = new (require("async_hooks").AsyncLocalStorage)());
/** fn() inside a request's own scope (SHAREDLOOK): the reads it makes may share their looks. */
const scope = fn => ALS.run({ looks: new Map() }, fn);
const KEPT_DOCS = 20000, HEARD_MAX = 20000;   // (queryKept: the documents of the answers one collection keeps; the changes it remembers having heard, to count each once)

/* Firestore time → a number that orders (microseconds); none → -1 */
const tk = t => (t && typeof t.seconds === "number" ? t.seconds * 1e6 + Math.floor((t.nanoseconds || 0) / 1000) : t && typeof t.toMillis === "function" ? t.toMillis() * 1000 : -1);
const earlier = (a, b) => (!a ? b : !b ? a : tk(a) <= tk(b) ? a : b);
/* a Firestore time ms earlier, of the same kind (the library's Timestamp, or a plain { seconds, nanoseconds }) */
function before(ts, ms) {
  const t = Math.max(0, tk(ts) - ms * 1000), C = ts && ts.constructor;
  if (C && C !== Object && typeof C.fromMillis === "function") return C.fromMillis(Math.floor(t / 1000));
  return { seconds: Math.floor(t / 1e6), nanoseconds: (t % 1e6) * 1000 };
}
const off = () => /^(0|off|false|no)$/i.test(String(process.env.CHARM_NEST_FEED || ""));
const maskKey = mask => (mask && mask.length ? [...new Set(mask.map(String))].sort().join(",") : "*");

function dbState(db) { let s = ROOT.dbs.get(db); if (!s) ROOT.dbs.set(db, s = { colls: new Map(), lru: new Map(), bytes: 0, epoch: { ok: false, at: 0, cleared: false } }); return s; }
function collState(s, name) { let c = s.colls.get(name); if (!c) s.colls.set(name, c = { name, since: null, byId: new Map(), queries: new Map(), gen: 0, heard: new Map(), kept: new Map(), keptDocs: 0 }); return c; }

/** Whether this instance may answer from copies (the stamps are on here, and old enough everywhere). */
async function on(db) {
  if (off() || !db || typeof db.collection !== "function") return false;
  const W = global.__writeStamp, s = dbState(db);
  if (!W || !W.ok) {
    // (the stamps switched off here: so they are everywhere (one setting for every function); the epoch goes, so that switching them on again waits 20 minutes again)
    if (W && /WRITE_STAMP=off/.test(W.why || "") && !s.epoch.cleared) { s.epoch.cleared = true; try { await db.collection("Ops_Feed").doc("epoch").delete(); } catch (_) { /* the next instance */ } }
    return false;
  }
  if (s.epoch.ok || W.epochOk === true) return true;
  if (Date.now() - s.epoch.at < EPOCH_RETRY_MS) return false;
  s.epoch.at = Date.now();
  try {
    const e = await db.collection("Ops_Feed").doc("epoch").get();
    if (!e.exists) return false;
    const born = e.createTime && tk(e.createTime) > 0 ? tk(e.createTime) / 1000 : Number((e.data() || {}).at) || 0;
    s.epoch.ok = born > 0 && Date.now() - born > EPOCH_AGE_MS;
  } catch (_) { return false; }
  return s.epoch.ok;
}

/* ─── the copies: per collection, per document, per field set (mask key "*": whole) ─── */
function sizeOf(snap) { try { return snap && snap.exists ? JSON.stringify(snap.data() || {}).length + 200 : 120; } catch (_) { return 4096; } }
const lruKey = (c, id, mk) => c.name + "\u0000" + id + "\u0000" + mk;
/** an entry: { id, mk, snap, ut: its update time (-1: missing), rt: when it was read, bytes, checkedAt } */
function put(s, c, snap, mk, readTime, now) {
  let views = c.byId.get(snap.id); if (!views) c.byId.set(snap.id, views = new Map());
  const old = views.get(mk); if (old) { s.bytes -= old.bytes; s.lru.delete(lruKey(c, snap.id, mk)); }
  const e = { id: snap.id, mk, snap, ut: snap.exists ? tk(snap.updateTime) : -1, rt: tk(readTime), bytes: sizeOf(snap), checkedAt: now };
  views.set(mk, e); s.lru.set(lruKey(c, snap.id, mk), e); s.bytes += e.bytes;
  while (s.bytes > MAX_BYTES && s.lru.size) { const k = s.lru.keys().next().value, [cn, id, m] = k.split("\u0000"); forget(s, collState(s, cn), id, m); }
  return e;
}
function forget(s, c, id, mk) {
  const views = c.byId.get(id); if (!views) return;
  for (const m of mk === undefined ? [...views.keys()] : [mk]) { const e = views.get(m); if (!e) continue; views.delete(m); s.lru.delete(lruKey(c, id, m)); s.bytes -= e.bytes; }
  if (!views.size) c.byId.delete(id);
}
/* the copy a caller with this mask can be given: its own, or a whole one seen through the mask */
function viewOf(c, id, mk, mask) {
  const views = c.byId.get(id); if (!views) return null;
  const own = views.get(mk); if (own) return { e: own, snap: own.snap };
  const whole = mk !== "*" ? views.get("*") : null; if (whole) return { e: whole, snap: masked(whole.snap, mask) };
  return null;
}
function touch(s, c, e) { const k = lruKey(c, e.id, e.mk); s.lru.delete(k); s.lru.set(k, e); }
/* drop the copies of a document older than a change made at t (µs): a copy read after the change already holds it */
function staleBefore(s, c, id, t) {
  const views = c.byId.get(id); if (!views) return;
  for (const [m, e] of [...views]) if ((e.snap.exists ? e.ut : e.rt) < t) forget(s, c, id, m);
}
function drop(s, c) { for (const id of [...c.byId.keys()]) forget(s, c, id); c.queries.clear(); c.kept.clear(); c.keptDocs = 0; c.heard.clear(); c.gen++; c.since = null; c.drops = (c.drops || 0) + 1; stats.drops++; }
/* a change heard for the first time moves the collection's generation (queryKept: every answer kept from before it is asked again) */
function heard(c, key, t) { if ((c.heard.get(key) || -1) >= t) return; if (c.heard.size >= HEARD_MAX) c.heard.clear(); c.heard.set(key, t); c.gen++; }
/** A document read at readTime may be kept when every change after it will be heard by this collection's next look. */
function keepable(c, readTime) {
  if (!readTime || tk(readTime) < 0) return false;
  if (!c.since) { c.since = readTime; return true; }
  return tk(readTime) >= tk(c.since);
}
const valueAt = (snap, f) => { try { return snap.get(f); } catch (_) { return undefined; } };
const matches = (snap, filters) => !!(snap && snap.exists) && filters.every(([f, v]) => valueAt(snap, f) === v);
/* KEPTPATCH: whether an array field holds any of the values asked (array-contains-any: the same type and value, "12" is not 12) */
const anyOf = (arr, set) => Array.isArray(arr) && arr.some(v => set.has(v));
/** KEPTPATCH: a kept array-contains-any answer brought up to date by one changed document: snap (it matches, seen through the query's select) or null (it does not, or it is gone). */
function patchKept(c, k, id, snap) {
  const docs = k.docs; let lo = 0, hi = docs.length;
  while (lo < hi) { const m = (lo + hi) >> 1; if (docs[m].id < id) lo = m + 1; else hi = m; }
  const at = lo < docs.length && docs[lo].id === id;
  if (snap) { if (at) docs[lo] = snap; else { docs.splice(lo, 0, snap); c.keptDocs++; } }
  else if (at) { docs.splice(lo, 1); c.keptDocs--; }
  else return;
  stats.keptPatched++;
}
/** SHAREDLOOK: look(), or the look another caller of this instance began under LOOK_SHARE_MS ago when this instance has written nothing to the collection since. */
function lookShared(db, s, c) {
  const sc = ALS.getStore(), W = global.__writeStamp, wrote = W && W.wrote ? W.wrote[c.name] || 0 : null;
  if (!sc || wrote === null) return look(db, s, c);
  const now = Date.now(), L = sc.looks.get(c);
  if (L && !L.failed && L.gen === c.drops && now - L.at <= LOOK_SHARE_MS && now >= L.at && wrote === L.wrote) { stats.lookShared++; return L.p; }
  const rec = { at: now, wrote, gen: c.drops, failed: false, p: null };
  sc.looks.set(c, rec);
  rec.p = look(db, s, c).catch(e => { rec.failed = true; if (sc.looks.get(c) === rec) sc.looks.delete(c); throw e; });
  return rec.p;
}

/** The look: what this collection had written, and deleted, since the last one (and OVERLAP_MS before it). Drops the copies older than those changes, and keeps the members of
    every query held for this collection right (the look reads each changed document's filter fields). */
async function look(db, s, c) {
  if (!c.since) return;
  const specs = [...c.kept.values()].filter(k => k.spec);
  const from = before(c.since, OVERLAP_MS), fields = [...new Set([FIELD, ...[...c.queries.values()].flatMap(q => q.filters.map(f => f[0])), ...specs.flatMap(k => [k.spec.field, ...k.spec.select])])];
  const [ch, gn] = await Promise.all([
    db.collection(c.name).where(FIELD, ">", from).orderBy(FIELD).select(...fields).limit(MAX_CHANGES).get(),
    db.collection(GONE + c.name).where(FIELD, ">", from).orderBy(FIELD).limit(MAX_CHANGES).get()
  ]);
  stats.looks++;
  if (ch.size >= MAX_CHANGES || gn.size >= MAX_CHANGES) { drop(s, c); return; }
  const written = new Map();
  for (const d of ch.docs) {
    const ut = tk(d.updateTime); written.set(d.id, ut);
    staleBefore(s, c, d.id, ut); heard(c, d.id, ut);
    for (const q of c.queries.values()) { if (matches(d, q.filters)) q.members.add(d.id); else q.members.delete(d.id); }
    for (const k of specs) patchKept(c, k, d.id, anyOf(valueAt(d, k.spec.field), k.spec.any) ? masked(d, k.spec.select) : null);
    stats.changes++;
  }
  for (const g of gn.docs) {
    const id = String(valueAt(g, "id") || g.id), gt = tk(valueAt(g, FIELD));
    staleBefore(s, c, id, gt); heard(c, "\u0000gone\u0000" + id, gt);
    if ((written.get(id) || -1) > gt) continue;   // (written again after the delete: the change above has its members right)
    for (const q of c.queries.values()) q.members.delete(id);
    for (const k of specs) patchKept(c, k, id, null);
    stats.gone++;
  }
  c.since = earlier(ch.readTime, gn.readTime) || c.since;
}

/* ─── reading ─── */
const chunks = (a, n) => { const out = []; for (let i = 0; i < a.length; i += n) out.push(a.slice(i, i + n)); return out; };
async function getAllOf(db, coll, ids, fieldMask) {
  const out = [];
  for (const part of chunks(ids, 100)) { const refs = part.map(id => db.collection(coll).doc(id)); out.push(...(await (fieldMask ? db.getAll(...refs, { fieldMask }) : db.getAll(...refs)))); }
  return out;
}
/* a whole copy seen through a field mask: what a masked read of it gives (data() and get() of those fields only; everything else is the snapshot's own) */
const inMask = (f, mask) => mask.some(m => f === m || f.startsWith(m + ".") || m.startsWith(f + "."));
function pick(d, mask) {
  if (!d) return d; const out = {};
  for (const m of mask) {
    const parts = String(m).split("."); let src = d, dst = out;
    for (let i = 0; i < parts.length; i++) {
      if (!src || typeof src !== "object" || !(parts[i] in src)) break;
      if (i === parts.length - 1) dst[parts[i]] = src[parts[i]];
      else { src = src[parts[i]]; dst = dst[parts[i]] = dst[parts[i]] && typeof dst[parts[i]] === "object" ? dst[parts[i]] : {}; }
    }
  }
  return out;
}
function masked(snap, mask) {
  if (!snap || !snap.exists || !mask) return snap;
  const view = Object.create(snap);
  view.data = () => pick(snap.data(), mask);
  view.get = f => (inMask(String(f), mask) ? snap.get(f) : undefined);
  return view;
}
/* every copy among these older than VERIFY_MS is checked against Firestore's update time (one tiny field each); → the ids whose copy differs (dropped) */
async function verify(db, s, c, list, now) {
  const due = list.filter(x => now - x.e.checkedAt > VERIFY_MS); if (!due.length) return new Set();
  stats.verified += due.length;
  const heads = new Map((await getAllOf(db, c.name, [...new Set(due.map(x => x.e.id))], [FIELD])).map(h => [h.id, h])), bad = new Set();
  for (const { e } of due) { const h = heads.get(e.id), ut = h && h.exists ? tk(h.updateTime) : -1; if (ut === e.ut) e.checkedAt = now; else { bad.add(e.id); forget(s, c, e.id); } }
  return bad;
}

/** getAll(...ids of coll, { fieldMask }): a snapshot per id asked, in that order (a missing document as a missing snapshot). */
async function docsByIds(db, coll, ids, opts = {}) {
  const list = (ids || []).map(String).filter(Boolean), uniq = [...new Set(list)], mask = opts.fieldMask && opts.fieldMask.length ? opts.fieldMask : null, mk = maskKey(mask);
  const plain = async () => { stats.plain++; const got = await getAllOf(db, coll, uniq, mask), by = new Map(got.map(g => [g.id, g])); return list.map(id => by.get(id)); };
  if (!uniq.length) return [];
  if (!stamped(coll) || !(await on(db))) return plain();
  const s = dbState(db), c = collState(s, coll);
  stats.calls++;
  try {
    await lookShared(db, s, c);
    const now = Date.now(), held = new Map(), need = [];
    for (const id of uniq) { const v = viewOf(c, id, mk, mask); if (v) held.set(id, v); else need.push(id); }
    for (const id of await verify(db, s, c, [...held.values()], now)) { held.delete(id); need.push(id); }
    const fresh = new Map();
    if (need.length) {
      stats.read += need.length;
      for (const g of await getAllOf(db, coll, need, mask)) { fresh.set(g.id, g); if (keepable(c, g.readTime)) put(s, c, g, mk, g.readTime, now); }
    }
    stats.served += held.size;
    for (const v of held.values()) touch(s, c, v.e);
    return list.map(id => fresh.get(id) || held.get(id).snap);
  } catch (err) { stats.errors++; drop(s, c); return plain(); }
}

/** collection.where(f1, "==", v1)….select(…).get().docs: the matching documents, in document-id order. */
async function docsWhere(db, coll, filters, opts = {}) {
  const F = (filters || []).map(([f, v]) => [String(f), v]), sel = opts.select && opts.select.length ? opts.select : null, mk = maskKey(sel);
  const query = () => { let q = db.collection(coll); for (const [f, v] of F) q = q.where(f, "==", v); return q; };
  const plain = async () => { stats.plain++; return (await (sel ? query().select(...sel) : query()).get()).docs; };
  if (!F.length || !stamped(coll) || !(await on(db))) return plain();
  const s = dbState(db), c = collState(s, coll), sig = JSON.stringify(F);
  stats.calls++;
  try {
    await lookShared(db, s, c);
    const now = Date.now(); let q = c.queries.get(sig), ids = null;
    if (q && now - q.fullAt <= VERIFY_MS) {
      stats.counts++;
      const n = (await query().count().get()).data().count;
      if (n === q.members.size) ids = [...q.members].sort();
    }
    const held = new Map(), need = [];
    if (!ids) {
      // the members read again (ids and update times only): a copy whose update time is not Firestore's is read again
      stats.refreshes++;
      const heads = await query().select(FIELD).get();
      ids = heads.docs.map(h => h.id);
      for (const h of heads.docs) { const v = viewOf(c, h.id, mk, sel); if (v && v.e.ut === tk(h.updateTime)) { v.e.checkedAt = now; held.set(h.id, v); } else { if (v) forget(s, c, h.id); need.push(h.id); } }
      if (keepable(c, heads.readTime)) c.queries.set(sig, { filters: F, members: new Set(ids), fullAt: now }); else c.queries.delete(sig);
    } else {
      for (const id of ids) { const v = viewOf(c, id, mk, sel); if (v) held.set(id, v); else need.push(id); }
      for (const id of await verify(db, s, c, [...held.values()], now)) { held.delete(id); need.push(id); }
    }
    const fresh = new Map();
    if (need.length) {
      stats.read += need.length;
      for (const g of await getAllOf(db, coll, need, sel)) { fresh.set(g.id, g); if (keepable(c, g.readTime)) put(s, c, g, mk, g.readTime, now); }
    }
    stats.served += held.size;
    const out = [];
    for (const id of ids) {
      const v = held.get(id), snap = fresh.get(id) || (v && v.snap);
      if (!snap || !snap.exists) continue;   // (deleted between the members and the read)
      if (v && !fresh.has(id)) touch(s, c, v.e);
      out.push(snap);
    }
    return out;
  } catch (err) { stats.errors++; drop(s, c); return plain(); }
}

/** run() (a query of coll, by its caller's own key: the same key, the same query) answered from what this instance got for it while nothing in coll has been written or deleted since
    (the look says so), at most VERIFY_MS old; any change to coll asks again. For the queries the two above do not answer (array-contains-any, order, limit). Each caller gets
    its own list of the same snapshots (their data() is a fresh object each time). An error of run() is the caller's, as it would be. */
async function queryKept(db, coll, key, run, spec = null) {
  const view = (docs, readTime) => ({ docs: docs.slice(), size: docs.length, empty: !docs.length, readTime, forEach(f) { this.docs.forEach(f); } });
  if (!stamped(coll) || !(await on(db))) { stats.plain++; return run(); }
  const s = dbState(db), c = collState(s, coll);
  // KEPTPATCH: an array-contains-any query whose field and select are named ({ field, any: [values], select: [fields] }) is kept up to date by each look (the changed documents
  // it reads, with that field), not asked again at every change to its collection; still asked again whole every VERIFY_MS
  const sp = spec && typeof spec.field === "string" && Array.isArray(spec.any) && spec.any.length && Array.isArray(spec.select) && spec.select.length ? { field: spec.field, any: new Set(spec.any), select: spec.select.map(String) } : null;
  stats.calls++; stats.keptAsked++;
  try { await lookShared(db, s, c); } catch (err) { stats.errors++; drop(s, c); return run(); }
  const now = Date.now(), k = c.kept.get(key);
  if (k && (k.spec ? !!sp : k.gen === c.gen) && now - k.at <= VERIFY_MS) { stats.keptServed++; c.kept.delete(key); c.kept.set(key, k); return view(k.docs, k.readTime); }
  if (k) { c.kept.delete(key); c.keptDocs -= k.docs.length; }
  const gen = c.gen, q = await run();
  if (q && Array.isArray(q.docs) && q.docs.length <= KEPT_DOCS / 4 && keepable(c, q.readTime)) {
    const docs = sp ? q.docs.slice().sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0)) : q.docs.slice();
    c.kept.set(key, { docs, readTime: q.readTime, gen, at: now, spec: sp }); c.keptDocs += docs.length;
    while (c.keptDocs > KEPT_DOCS && c.kept.size) { const [k0, v0] = c.kept.entries().next().value; c.kept.delete(k0); c.keptDocs -= v0.docs.length; }
  }
  return q && Array.isArray(q.docs) ? view(q.docs, q.readTime) : q;
}

module.exports = { on, scope, docsByIds, docsWhere, queryKept, before, stats, VERIFY_MS, MAX_CHANGES, OVERLAP_MS, _state: dbState, _reset: db => { const s = ROOT.dbs.get(db); if (s) { for (const c of s.colls.values()) drop(s, c); s.epoch = { ok: false, at: 0, cleared: false }; } } };
