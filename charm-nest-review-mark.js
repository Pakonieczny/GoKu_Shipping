/* Charm Nest · Hold Order, was Send to Review (window.CharmNestReviewMark; HOLDORDER, Paul 20 Oct 2026: the button's new name; kind and keys unchanged). Paul, 12 Oct 2026: "one button per each order ... that allows me to mark an
   order for review and add it to the review tab". This file is the model: a person puts an ORDER into the Review tab on their word, and takes it
   out again. It has no screen of its own but the small additions to a Review row (decorateRow); the button is in the Orders tab (REVBTN).

   What it stores: one document per marked order, "{receiptId}_review", in the custom-order records (Charm_Custom_Orders, or its Sandbox_ copy in
   the sandbox, so a sandbox order is marked in the sandbox and a reset clears it). It rides what the page already reads: the maps' list at load
   and the Review tab's 2 s changes feed (charm-nest-review-live.js), so another computer sees a mark within seconds with NO new listener, NO poll and
   NO extra read. Two writes in all, one when marked and one when resolved (charmNestLibrary reviewMarkPut). It is no completion and no seal.
   The page keeps the records in B.maps.reviewMarks (rid + "_review" -> record), apart from the completed / reopened ones (Orders.mergeCustom and
   Orders.takeCustom route them), and the Review list builds one item for each open mark (Review.syncOrderItems asks itemsFor).

     mark(rid, {by})                     -> Promise<{ok, already, rid, error?}>   idempotent; an order already in Review writes nothing
     resolve(rid, {by, how, sku, rowKey}) -> Promise<{ok, already, error?}>       how: "ok" (the match is right) | "pick" (a vector file was chosen) | "other" ("Release to nesting queue" on the Review row, RELTOQ)
     isMarked(rid) / markedRids() / openRids() / info(rid) / reasonOf(rid)         synchronous, no read; true / listed only while unresolved
     onChange(fn)                          fn({rid, kind: "marked" | "resolved" | "synced"}), also the document event "cn-review-mark"
     released(rid)                         RELHOLD (Paul, 18 Oct 2026): who released the order with the Review card's Release Hold, and when: { at, by, how, id } from the cloud's
                                           record (the same document; every computer has it from the maps' list and the changes feed), or null; synchronous, no read
     release(rid, {by, at, id, how, path})  -> Promise<{ok, already, error?}>  records that release (charmNestLibrary reviewMarkPut action "release"); never a mark, never resolves one
     sheet(rid, {by, at, id}) / sheetSent(rid) / sheetSeals(rid)   SEALSHEET (Paul, 20 Oct 2026): the Send to Sheet seal, kept as release is (sheet { at, by, how: "sheet", id, earlier? })
     cancel(rid, {by, at, id}) / uncancel(rid, {by}) / cancelled(rid) / sealsOf(rid)   SEALCANCEL (Paul, 20 Oct 2026): the Cancel Order seal, kept as release is (cancel { at, by, how: "cancel", id })
     engrave(rid, {by, at, id}) / engraved(rid)   ENGDONE (Paul, 28 Nov 2026): the Complete Engraving press of Design & Engrave, kept as release is (engrave { at, by, how: "engraveComplete", id, kind: "engrave" })
     open(rid)                             the Review tab, at that order's row                                                              */
(function (root) {
  "use strict";
  const doc = root.document;
  const subs = new Set(), flying = new Map(), seen = new Map();
  const ridOf = v => String(v == null ? "" : v).replace(/\D/g, "").slice(0, 30);
  const keyOf = rid => ridOf(rid) + "_review";
  const maps = () => { const B = root.B; if (!B) return {}; if (!B.maps) B.maps = {}; return B.maps.reviewMarks || {}; };
  const recOf = rid => maps()[keyOf(rid)] || null;
  const rvOf = rid => { const r = recOf(rid); return r && r.review && typeof r.review === "object" ? r.review : null; };
  const isMarked = rid => { const v = rvOf(rid); return !!v && v.state === "open"; };
  const markedRids = () => { const out = []; for (const [k, r] of Object.entries(maps())) if (r && r.review && r.review.state === "open") out.push(ridOf(r.receiptId || k)); return out; };
  const toast = (m, kind) => { try { if (typeof root.toast === "function") root.toast(m, kind); } catch (_) {} };
  const sandbox = () => { try { return typeof WORKSPACE_SANDBOX !== "undefined" && !!WORKSPACE_SANDBOX; } catch (_) { return false; } };

  /** What a mark says of itself: the plain words under the card and on the Approve line ("Order held by Name One"). (HOLDORDER, Paul 20 Oct 2026: the button is Hold Order now; was "Sent to Review by …") */
  function reasonOf(rid) { const v = isMarked(rid) ? rvOf(rid) : null; return v ? "Order held" + (v.markedBy ? " by " + v.markedBy : "") : ""; }
  function info(rid) {
    const v = rvOf(rid); if (!v) return null;
    return { rid: ridOf(rid), state: v.state === "open" ? "open" : "done", by: v.markedBy || "", at: +v.markedAt || 0, doneBy: v.doneBy || "", doneAt: +v.doneAt || 0, how: v.how || "", sku: v.sku || "", rowKey: v.rowKey || "" };
  }
  const whenOf = t => {
    if (!(t > 0)) return ""; const d = new Date(t), today = new Date();
    const hm = d.toLocaleTimeString(undefined, { hour: "numeric", minute: "2-digit" });
    return d.toDateString() === today.toDateString() ? hm : d.toLocaleDateString(undefined, { month: "short", day: "numeric" }) + " " + hm;
  };
  const whyOf = rid => { const v = rvOf(rid); return v ? reasonOf(rid) + (v.markedAt ? " · " + whenOf(+v.markedAt) : "") : ""; };

  function emit(ev) {
    for (const fn of [...subs]) { try { fn(ev); } catch (e) { console.warn("[ReviewMark] listener", e); } }
    try { if (doc && typeof root.CustomEvent === "function") doc.dispatchEvent(new root.CustomEvent("cn-review-mark", { detail: ev })); } catch (_) {}
  }
  function onChange(fn) { if (typeof fn !== "function") return () => {}; subs.add(fn); return () => subs.delete(fn); }
  const stateSig = rec => { const v = rec && rec.review; return v ? v.state + ":" + (v.state === "open" ? v.markedAt : v.doneAt) + ":" + (v.markedBy || "") : ""; };

  /** The page's records changed behind its back (the maps' list, the 2 s changes feed, another tab): tell the listeners which orders changed. Called by Review.syncOrderItems; cheap. */
  function sync() {
    const m = maps(), now = new Set();
    for (const [k, r] of Object.entries(m)) {
      if (!r || !r.review) continue;
      const rid = ridOf(r.receiptId || k), sig = stateSig(r); now.add(rid);
      if (seen.get(rid) !== sig) { seen.set(rid, sig); emit({ rid, kind: "synced" }); }
    }
    for (const rid of [...seen.keys()]) if (!now.has(rid)) { seen.delete(rid); emit({ rid, kind: "synced" }); }
  }

  function put(rec) {   // the record joins the page's map at once (a new object, as the maps are replaced whole)
    const B = root.B; if (!B || !rec || !rec.key) return;
    B.maps.reviewMarks = Object.assign({}, B.maps.reviewMarks, { [rec.key]: rec });
    try { if (B.maps.customWrites) B.maps.customWrites.set(rec.key, Date.now()); } catch (_) {}
  }
  function drop(key) { const B = root.B; if (!B || !B.maps.reviewMarks || !(key in B.maps.reviewMarks)) return; const n = Object.assign({}, B.maps.reviewMarks); delete n[key]; B.maps.reviewMarks = n; }
  const rowsOfRid = rid => { try { return (root.Orders && root.Orders.rows ? root.Orders.rows() : []).filter(r => r && r.order && String(r.order.receiptId) === rid && r.state !== "gone"); } catch (_) { return []; } };
  const redraw = () => { try { if (root.Review && root.Review.syncOrderItems) root.Review.syncOrderItems(); } catch (e) { console.warn("[ReviewMark] redraw", e); } };

  /** The signed-in login's name (never typed here): the one the page already keeps; none = the small name bar asks, and nothing is written. */
  async function whoIs(opts) {
    let n = String((opts && opts.by) || "").trim();
    if (!n) { try { if (typeof employeeName === "function") n = String(employeeName() || "").trim(); } catch (_) {} }
    if (!n) { try { n = String((root.B && root.B.employee) || "").trim(); } catch (_) {} }
    if (!n) { try { if (typeof needEmployee === "function") n = String((await needEmployee("Kept with this Hold Order.")) || "").trim(); } catch (_) {} }
    return n.slice(0, 80);
  }
  function told(rid, rec) {   // after the cloud answered: the other tabs of this computer hear the record (BroadcastChannel, no read), and the feed reads soon
    try { if (root.ReviewLive && root.ReviewLive.announce) root.ReviewLive.announce("customPut", { record: rec }); } catch (_) {}
    if (root.CharmNestStore && root.CharmNestStore.mutate) return;   // (OUTBOX: the answer is the record; the computer's changes feed tells the other computers: no read follows the press)
    try { if (root.ReviewLive && root.ReviewLive.nudge) root.ReviewLive.nudge(); } catch (_) {}
  }
  function line(rid, text, id, data) {   // a plain line on the order's timeline (a note; HOLDORDER: the mark's own note, the one with no `how`, draws the ORDER HELD seal)
    try { const rows = rowsOfRid(rid); if (rows[0] && root.CNTimeline) root.CNTimeline.line(rows[0], "note", { id, text: String(text).slice(0, 200), data: Object.assign({ reviewMark: true }, data || {}) }); } catch (_) {}
  }

  /* OUTBOX (Paul, 28 Oct 2026: "nothing he presses may wait for the cloud"; plan: phase 3, Approvals and Complete Order: reviewMarkPut): each write of this file is kept in this
     computer's outbox at the press (charm-nest-store.js mutate) and sent from there with its mutation id, so a page closed or offline loses none and none is written twice; the press
     goes on at once (what it changes is on the page already: put), and the cloud's answer comes back to it (onAnswer: the record replaces the page's; onRefused: the page's goes back,
     and the person is told where they pressed, in the cloud's words). No read follows (the other tabs hear the record on the channel, no feed nudge). Without the outbox, as before:
     the press waits for the answer. → { ok, pending?, already?, rid, error? } */
  function write(body, label, onAnswer, onRefused, needRecord) {
    const St = root.CharmNestStore, rid = body.rid;
    const fine = r => !!r && !r.error && (!needRecord || !!r.record);
    if (!St || typeof St.mutate !== "function") {
      return root.api("charmNestLibrary", body, { quiet: true }).then(r => { if (!fine(r)) throw new Error((r && r.error) || "The cloud sent no record"); onAnswer(r); return { ok: true, already: !!r.already, rid }; },
        e => { onRefused(e); return { ok: false, rid, error: String((e && e.message) || e || "Not saved") }; });
    }
    const args = Object.assign({}, body); delete args.op;
    const h = St.mutate({ entity: "c:" + keyOf(rid), op: body.op, args, label, by: body.by || "" });
    const fail = e => { onRefused(e); emit({ rid, kind: "refused", action: body.action, error: String((e && e.message) || e || "Not saved") }); };
    if (!h.k) { h.done.catch(fail); return h.done.then(() => ({ ok: true, rid }), e => ({ ok: false, rid, error: String((e && e.message) || e || "Not saved") })); }
    h.done.then(r => { if (!fine(r)) return fail(new Error((r && r.error) || "The cloud sent no record")); try { onAnswer(r); } catch (x) { console.warn("[ReviewMark] answer", x); } }, fail);
    return Promise.resolve({ ok: true, pending: true, rid, mid: h.mid });
  }
  const sayRefused = (opts, rid, what, e) => { const msg = `${what} was not kept: ${String((e && e.message) || e || "the cloud said no").replace(/\.$/, "")}.`; try { if (opts && typeof opts.onRefused === "function") return opts.onRefused(msg, e); } catch (_) {} toast(`Order ${rid}: ${msg}`, "bad"); };

  function run(rid, kind, body) {
    if (flying.has(rid)) return flying.get(rid);   // a second press joins the one in flight: nothing is written twice
    const p = (async () => body())().finally(() => { flying.delete(rid); });
    flying.set(rid, p); return p;
  }

  async function mark(rid, opts) {
    rid = ridOf(rid); if (!rid) return { ok: false, rid, error: "No order number" };
    if (isMarked(rid)) return { ok: true, already: true, rid };
    return run(rid, "mark", async () => {
      if (isMarked(rid)) return { ok: true, already: true, rid };
      if (!rowsOfRid(rid).length) return { ok: false, rid, error: "This order is not in the list" };
      const by = await whoIs(opts); if (!by) return { ok: false, rid, error: "No name" };
      if (isMarked(rid)) return { ok: true, already: true, rid };
      const key = keyOf(rid), was = recOf(rid), at = Date.now();
      // at once: the Review list and every Hold / button that asks isMarked say so while the cloud writes (an older answer of the feed cannot undo it: customWrites)
      put(Object.assign({ key, kind: "reviewMark", category: "Review", receiptId: rid, state: "open", review: { state: "open", markedAt: at, markedBy: by }, updatedAtMs: 0, pending: true }, was && was.release ? { release: was.release } : {}, was && was.cancel ? { cancel: was.cancel } : {}, was && was.sheet ? { sheet: was.sheet } : {}));   // (RELHOLD: a release kept on the record stays) (SEALCANCEL, Paul 20 Oct 2026: and a cancel seal)
      seen.set(rid, stateSig(recOf(rid))); emit({ rid, kind: "marked" }); redraw();
      return write({ op: "reviewMarkPut", action: "mark", rid, by }, `Hold Order on order ${rid}`, r => {
        put(r.record); seen.set(rid, stateSig(r.record)); told(rid, r.record); redraw();
        // (HOLDORDER, Paul 20 Oct 2026: the line says what the Hold Order button did; its id and data are as before, so an older line still draws its ORDER HELD seal, charm-nest-timeline-ui.js holdOrderNote)
        if (!r.already) line(rid, "Order held by " + by, `rvmark.${rid}.${(r.record.review && r.record.review.markedAt) || at}`, { by });
      }, e => {   // not written: the order goes back to what it was (nothing else was touched), and the person is told where they pressed
        if (was) put(was); else drop(key);
        seen.set(rid, stateSig(recOf(rid))); emit({ rid, kind: "synced" }); redraw();
        if (root.CharmNestStore && root.CharmNestStore.mutate) sayRefused(opts, rid, "Hold Order", e);
      }, true);
    });
  }

  async function resolve(rid, opts) {
    rid = ridOf(rid); opts = opts || {}; if (!rid) return { ok: false, rid, error: "No order number" };
    if (!isMarked(rid)) return { ok: true, already: true, rid };
    return run(rid, "resolve", async () => {
      if (!isMarked(rid)) return { ok: true, already: true, rid };
      const by = await whoIs(opts); if (!by) return { ok: false, rid, error: "No name" };
      const how = opts.how === "pick" ? "pick" : opts.how === "ok" ? "ok" : "other", sku = String(opts.sku || "").slice(0, 60), rowKey = String(opts.rowKey || "").slice(0, 120);
      const key = keyOf(rid), was = recOf(rid), at = Date.now();
      const done = Object.assign({}, was.review, { state: "done", doneAt: at, doneBy: by, how }, sku ? { sku } : {}, rowKey ? { rowKey } : {});
      put(Object.assign({}, was, { review: done, updatedAtMs: 0, pending: true }));
      seen.set(rid, stateSig(recOf(rid))); emit({ rid, kind: "resolved" }); redraw();
      return write({ op: "reviewMarkPut", action: "resolve", rid, by, how, sku, rowKey }, `Review answered for order ${rid}`, r => {
        if (r.record) { put(r.record); seen.set(rid, stateSig(r.record)); told(rid, r.record); }
        redraw();
        if (!r.already) line(rid, (how === "pick" ? "Review: charm picked" + (sku ? " (" + sku + ")" : "") : how === "other" ? "Review: released to the nesting queue" : "Review: marked OK") + " by " + by, `rvmark.${rid}.done.${at}`, { by, how, sku });
      }, e => {   // not written: it is in Review again
        put(was); seen.set(rid, stateSig(was)); emit({ rid, kind: "synced" }); redraw();
        if (root.CharmNestStore && root.CharmNestStore.mutate) sayRefused(opts, rid, "The Review answer", e);
      }, false);
    });
  }

  /* RELHOLD (Paul, 18 Oct 2026): the Review card's Release Hold press, kept in the cloud on the order's own Review document (release { at, by, how, id }), so the Orders tab's
     RELEASE HOLD seal reads the same on every computer and after a reload. Written once per press (its id); the page has it at once (put), and the cloud's answer replaces it. */
  function released(rid) {
    const r = recOf(ridOf(rid)), v = r && r.release && typeof r.release === "object" ? r.release : null;
    return v && +v.at > 0 ? { at: +v.at, by: String(v.by || ""), how: String(v.how || "releaseHold"), id: String(v.id || "") } : null;
  }
  async function release(rid, opts) {
    rid = ridOf(rid); opts = opts || {}; if (!rid) return { ok: false, rid, error: "No order number" };
    const by = String(opts.by || "").trim().slice(0, 80); if (!by) return { ok: false, rid, error: "No name" };
    const at = +opts.at > 0 ? +opts.at : Date.now(), id = String(opts.id || `releaseHold:${rid}:${at}`).slice(0, 120), how = String(opts.how || "releaseHold").slice(0, 20), key = keyOf(rid), was = recOf(rid);
    const mine = Object.assign({ at, by, how, id }, opts.path ? { path: String(opts.path).slice(0, 20) } : {});
    put(Object.assign({ key, kind: "reviewMark", category: "Review", receiptId: rid, state: "open", hasLabel: false }, was || {}, { release: mine, updatedAtMs: 0, pending: true }));
    // (not kept in the cloud: the page keeps what it showed (the run's lines and the timeline still have the release), and says so)
    return write(Object.assign({ op: "reviewMarkPut", action: "release", rid, by, at, id, how }, opts.path ? { path: mine.path } : {}), `Release Hold on order ${rid}`, r => { put(r.record); told(rid, r.record); },
      e => { if (root.CharmNestStore && root.CharmNestStore.mutate) sayRefused(opts, rid, "The Release Hold seal", e); }, true);
  }

  /* SEALCANCEL (Paul, 20 Oct 2026: "every action button stamps and leaves a custom seal beside it ... persisted on the order so the seal travels with it everywhere until its conclusion"):
     the Cancel Order press, kept the way Release Hold is: on the order's own Review document, cancel { at, by, how: "cancel", id, earlier? } (charmNestLibrary reviewMarkPut action "cancel"),
     riding the same maps' list and changes feed. Undo of the cancel marks it undone (action "uncancel": cancel.undoneAt / cancel.undoneBy, nothing deleted), so it no longer shows; the
     order's other seals (release, the custom records' stamps) are never touched. cancelled(rid) → { at, by, how: "cancel", id } or null (none, or undone); synchronous, no read. */
  function cancelled(rid) {
    const r = recOf(ridOf(rid)), v = r && r.cancel && typeof r.cancel === "object" ? r.cancel : null;
    return v && +v.at > 0 && !(+v.undoneAt > 0) ? { at: +v.at, by: String(v.by || ""), how: "cancel", id: String(v.id || "") } : null;
  }
  async function cancel(rid, opts) {
    rid = ridOf(rid); opts = opts || {}; if (!rid) return { ok: false, rid, error: "No order number" };
    const by = String(opts.by || "").trim().slice(0, 80); if (!by) return { ok: false, rid, error: "No name" };
    const at = +opts.at > 0 ? +opts.at : Date.now(), id = String(opts.id || `cancel:${rid}:${at}`).slice(0, 120), key = keyOf(rid), was = recOf(rid);
    put(Object.assign({ key, kind: "reviewMark", category: "Review", receiptId: rid, state: "open", hasLabel: false }, was || {}, { cancel: { at, by, how: "cancel", id }, updatedAtMs: 0, pending: true }));
    return write({ op: "reviewMarkPut", action: "cancel", rid, by, at, id, how: "cancel" }, `Cancel Order seal on order ${rid}`, r => { put(r.record); told(rid, r.record); },
      e => { if (root.CharmNestStore && root.CharmNestStore.mutate) sayRefused(opts, rid, "The Cancel Order seal", e); }, true);   // (the page keeps what it showed; the timeline has the cancel)
  }
  async function uncancel(rid, opts) {
    rid = ridOf(rid); opts = opts || {}; if (!rid) return { ok: false, rid, error: "No order number" };
    const was = recOf(rid), c = was && was.cancel && typeof was.cancel === "object" ? was.cancel : null;
    if (!c || +c.undoneAt > 0) return { ok: true, already: true, rid };
    const by = String(opts.by || "").trim().slice(0, 80) || "operator", at = Date.now();
    put(Object.assign({}, was, { cancel: Object.assign({}, c, { undoneAt: at, undoneBy: by }), updatedAtMs: 0, pending: true }));
    return write({ op: "reviewMarkPut", action: "uncancel", rid, by, id: String(c.id || "") }, `Cancel undone on order ${rid}`, r => { put(r.record); told(rid, r.record); },
      e => { put(was); emit({ rid, kind: "synced" }); if (root.CharmNestStore && root.CharmNestStore.mutate) sayRefused(opts, rid, "Undo of the cancel", e); }, true);
  }
  /* SEALSHEET (Paul, 20 Oct 2026: "every action button stamps and leaves a custom seal beside it, persisted on the order so the seal travels with it everywhere until its conclusion"): the Send to
     Sheet press, kept the way Release Hold and Cancel Order are: on the order's own Review document, sheet { at, by, how: "sheet", id, earlier? } (charmNestLibrary reviewMarkPut action "sheet"),
     written only once the send is through (never for a failed one), once per press (its id: the send's decision id); a later send of the order keeps the one before in sheet.earlier. A seal is
     history: pieces taken off their sheet afterwards (Wrong charm, a hold) leave it as it is. sheetSent(rid) → the latest { at, by, how: "sheet", id } or null; sheetSeals(rid) → every one kept,
     oldest first. Synchronous, no read. */
  const sheetOne = v => v && typeof v === "object" && +v.at > 0 ? { at: +v.at, by: String(v.by || ""), how: "sheet", id: String(v.id || "") } : null;
  function sheetSent(rid) { const r = recOf(ridOf(rid)); return sheetOne(r && r.sheet); }
  function sheetSeals(rid) {
    const r = recOf(ridOf(rid)), v = r && r.sheet && typeof r.sheet === "object" ? r.sheet : null; if (!v) return [];
    const out = []; for (const x of [v].concat(Array.isArray(v.earlier) ? v.earlier : [])) { const o = sheetOne(x); if (o && !out.some(y => (o.id && y.id === o.id) || y.at === o.at)) out.push(o); }
    return out.sort((a, b) => a.at - b.at);
  }
  async function sheet(rid, opts) {
    rid = ridOf(rid); opts = opts || {}; if (!rid) return { ok: false, rid, error: "No order number" };
    const by = String(opts.by || "").trim().slice(0, 80); if (!by) return { ok: false, rid, error: "No name" };
    const at = +opts.at > 0 ? +opts.at : Date.now(), id = String(opts.id || `sheet:${rid}:${at}`).slice(0, 120), key = keyOf(rid), was = recOf(rid), cur = was && was.sheet && typeof was.sheet === "object" ? was.sheet : null;
    if (cur && cur.id === id) return { ok: true, already: true, rid };
    const earlier = cur ? [Object.assign({}, cur)].concat(Array.isArray(cur.earlier) ? cur.earlier : []).map(e => { const o = Object.assign({}, e); delete o.earlier; return o; }).slice(0, 10) : [];
    put(Object.assign({ key, kind: "reviewMark", category: "Review", receiptId: rid, state: "open", hasLabel: false }, was || {}, { sheet: Object.assign({ at, by, how: "sheet", id }, earlier.length ? { earlier } : {}), updatedAtMs: 0, pending: true }));
    return write({ op: "reviewMarkPut", action: "sheet", rid, by, at, id, how: "sheet" }, `Send to Sheet seal on order ${rid}`, r => { put(r.record); told(rid, r.record); },
      e => { if (root.CharmNestStore && root.CharmNestStore.mutate) sayRefused(opts, rid, "The Send to Sheet seal", e); }, true);   // (the page keeps what it showed; the send's own record and the timeline have it)
  }
  /* ENGDONE (Paul, 28 Nov 2026: "Users also need to be able to mark as completed any engraving order. Add a new button at the right of each order card called 'Complete Engraving' which will send the engraving
     order to the 'Approved' sub tab"): the press, kept on the order's own Review document as Send to Sheet is, engrave { at, by, how: "engraveComplete", kind: "engrave", id } (charmNestLibrary reviewMarkPut action
     "engrave"), so every computer's Design & Engrave lists the order under Approved and its seal travels with it (CNSealTravel reads every seal-shaped field of this document). Once per order: a second press
     writes nothing. engraved(rid) → { at, by, how, kind, id } or null; synchronous, no read. */
  const engraveOne = v => v && typeof v === "object" && +v.at > 0 && !(+v.undoneAt > 0) ? { at: +v.at, by: String(v.by || ""), how: "engraveComplete", kind: "engrave", id: String(v.id || "") } : null;
  function engraved(rid) { const r = recOf(ridOf(rid)); return engraveOne(r && r.engrave); }
  async function engrave(rid, opts) {
    rid = ridOf(rid); opts = opts || {}; if (!rid) return { ok: false, rid, error: "No order number" };
    const by = String(opts.by || "").trim().slice(0, 80); if (!by) return { ok: false, rid, error: "No name" };
    if (engraved(rid)) return { ok: true, already: true, rid };
    const at = +opts.at > 0 ? +opts.at : Date.now(), id = String(opts.id || `engraveComplete:${rid}:${at}`).slice(0, 120), key = keyOf(rid), was = recOf(rid);
    put(Object.assign({ key, kind: "reviewMark", category: "Review", receiptId: rid, state: "open", hasLabel: false }, was || {}, { engrave: { at, by, how: "engraveComplete", kind: "engrave", id }, updatedAtMs: 0, pending: true }));
    emit({ rid, kind: "engraved" });
    return write({ op: "reviewMarkPut", action: "engrave", rid, by, at, id }, `Complete Engraving on order ${rid}`, r => { put(r.record); told(rid, r.record); emit({ rid, kind: "synced" }); },
      e => { put(was || null); if (!was) drop(key); emit({ rid, kind: "synced" }); if (root.CharmNestStore && root.CharmNestStore.mutate) sayRefused(opts, rid, "Complete Engraving", e); }, true);
  }
  /** (SEALCANCEL) Every order-level seal this order's Review document keeps, oldest first, as stamps any renderer draws by kind (Seal.html, Seal.labelOf(how), Seal.INK[how]): its Release Hold and its Cancel Order (SEALSHEET: and its Send to Sheet). */
  const sealsOf = rid => [released(rid), cancelled(rid), sheetSent(rid), engraved(rid)].filter(Boolean).sort((a, b) => a.at - b.at);   // (ENGDONE: and its Complete Engraving)

  /** The items Review.syncOrderItems adds to the list: one for each open mark whose order has a line in the pull (keys "ord:rvm:" + rid, so the list drops one the moment its mark is resolved). */
  function itemsFor(rows) {
    if (!markedRids().length) return [];
    const by = new Map();
    for (const r of rows || []) {
      if (!r || !r.order || r.state === "gone") continue;
      const rid = String(r.order.receiptId); if (!isMarked(rid)) continue;
      if (!by.has(rid)) by.set(rid, []); by.get(rid).push(r);
    }
    return [...by].map(([rid, rs]) => ({ kind: "reviewMark", key: "ord:rvm:" + rid, rid, row: rs[0], rows: rs, problem: { kind: "reviewMark", rid }, problems: [], why: whyOf(rid) }));
  }

  /** The resolved marks, for Completed (Review.render): who and what, from the cloud's record, so a reload and a second computer show them too. Newest first. */
  const doneCache = new Map();
  function doneSettled(rows) {
    const out = [], live = new Set();
    for (const [k, r] of Object.entries(maps())) {
      const v = r && r.review; if (!v || v.state !== "done") continue;
      const rid = ridOf(r.receiptId || k), rs = (rows || []).filter(x => x && x.order && String(x.order.receiptId) === rid && x.state !== "gone");
      const sig = [v.doneAt, v.doneBy, v.how, v.sku, rs.length, rs[0] && rs[0].key].join("|"); live.add(rid);
      let d = doneCache.get(rid);
      if (!d || d.sig !== sig || d.row !== (rs[0] || null)) {
        d = { sig, key: "ord:rvm:" + rid, row: rs[0] || null, kind: "reviewMark", why: v.how === "pick" ? "Charm picked" + (v.sku ? ": " + v.sku : "") : v.how === "other" ? "Released to the nesting queue" : "Marked OK", lines: rs.length || 1, orders: [rid], by: v.doneBy || "", t: +v.doneAt || 0 };
        doneCache.set(rid, d);
      }
      out.push(d);
    }
    for (const rid of [...doneCache.keys()]) if (!live.has(rid)) doneCache.delete(rid);
    return out.sort((a, b) => b.t - a.t).slice(0, 200);
  }

  const rowHooks = new Set();
  /** onRow(fn): fn(node, item) is called each time a Review row of an open mark is BUILT (the row is kept while it reads the same), after its slots exist: REVSUGGEST fills the slots there. Returns an unsubscribe. */
  function onRow(fn) { if (typeof fn !== "function") return () => {}; rowHooks.add(fn); return () => rowHooks.delete(fn); }

  /** A Review row of an open mark (Review.reviewRow, once, when it is built): one empty slot for each line, where the suggested charms go (REVSUGGEST; an empty slot is nothing), (NOMARKOK: no Mark OK button any more; Release Hold takes the order out of Review). */
  function decorateRow(node, it) {
    try {
      if (!node || !it || it.kind !== "reviewMark") return;
      const rid = String(it.rid || ""), idn = node.querySelector(".engravingIdentity");
      if (idn && !idn.querySelector(".rvMarkSlot")) {
        const after = idn.querySelector(".rowExcerpt");
        for (const r of (it.rows && it.rows.length ? it.rows : it.row ? [it.row] : []).slice().reverse()) {
          const s = doc.createElement("div"); s.className = "rvMarkSlot"; s.dataset.row = r.key; s.dataset.rid = rid;
          if (after) after.insertAdjacentElement("afterend", s); else idn.appendChild(s);
        }
      }
      // (NOMARKOK, Paul 19 Oct 2026: "Remove the 'Mark OK' button and function. This is NOT necessary as we already have the 'Release Hold' button for this": the row has no Mark OK any more; Release Hold resolves the mark (how "other"))
      for (const fn of [...rowHooks]) { try { fn(node, it); } catch (e) { console.warn("[ReviewMark] row hook", e); } }
    } catch (e) { console.warn("[ReviewMark] row", e); }
  }

  /** The Review tab, at this order's row (REVBTN: "in Review" opens it there). */
  function open(rid) {
    rid = ridOf(rid); if (!rid || !isMarked(rid)) return false;
    try { if (root.Review && root.Review.showCard) { root.Review.showCard("ord:rvm:" + rid, "open", "reviewMark"); return true; } } catch (e) { console.warn("[ReviewMark] open", e); }
    return false;
  }

  /** One read of the Review live feed right now (the same one the open Review, Orders and Library tabs make every 2 s, which rests while the Nest or Engraving tab is on screen): for a gate on such a tab to ask just before it acts. Resolves true when the feed answered. */
  async function refresh() { try { return !!(root.ReviewLive && root.ReviewLive.poll && await root.ReviewLive.poll({ quiet: true })); } catch (_) { return false; } }

  /** A sandbox reset cleared the records: forget them here too. */
  function reset() { const B = root.B; if (B && B.maps) B.maps.reviewMarks = {}; seen.clear(); doneCache.clear(); }

  root.CharmNestReviewMark = { mark, resolve, release, released, cancel, uncancel, cancelled, sheet, sheetSent, sheetSeals, engrave, engraved, sealsOf, isMarked, markedRids, openRids: markedRids, info, reasonOf, onChange, onRow, refresh, open, itemsFor, doneSettled, decorateRow, sync, reset, _key: keyOf, _sandbox: sandbox };
})(typeof window !== "undefined" ? window : globalThis);
