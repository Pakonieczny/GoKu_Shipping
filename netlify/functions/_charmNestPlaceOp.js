/*  netlify/functions/_charmNestPlaceOp.js — placeOnSheet: the cloud puts ONE line's pieces of one metal on ONE sheet record, in ONE transaction (cloud plan v2 §1.4, build step 5;
 *  P4, P5). CLOUD_ONLY (_charmNestOpClass.js): charmNestLibrary's handler refuses it on every page's request, in every mode; it runs only as the cloud's own in-process call,
 *  fenced on the cloud driver's lease and the run's carrier (fenceTx, the first read of its transaction). Nothing calls it while Charm_Nest_Open/drive is absent or "off":
 *  only the driver's placement unit sends it (_charmNestPlaceUnit.js), and the driver runs a step only when the owner has listed it in drive.cloudSteps.
 *
 *  placeOnSheet { runId, sheetId, layoutBase, contentBase, pieces: [charm], home?: orderId }
 *               { runId, create: { metal, page, greenLeftover? }, pieces, home? }        a NEW DRAFT, made in the same transaction
 *    In one transaction it reads the sheet (and, for a new draft, Charm_Nest_Drive/state.draftSeq: the draft's id is "d-" + sha16(runId|metal|draftSeq), created with create(),
 *    the counter moved in the same commit, so a replay never makes a second draft), the run's holds, the sets that list the sheet, the pieces' rows and every live sheet that
 *    lists one of them (poolIds array-contains-any, 30 at a time: the query poolTakeOff already runs inside its transaction); then it refuses, in words and with nothing written:
 *      · a layout or content revision that moved since the unit read the sheet (layoutBase, contentBase: 409 conflict; the unit reads again and decides again)
 *      · a piece another live sheet lists (one piece on exactly one sheet record), a piece taken off on purpose (held, cancelled) or cleaned off, a piece of another run or metal,
 *        a piece already made (committed, engraved, labelled), a piece named twice
 *      · SETSHUT: a sheet in a set takes no new order; a piece of an order already on it may join it (putSheet's own rule, step 1d)
 *      · a sheet that takes no new order (closedRec: cut, released full, held, by hand, a heavy task on it, in a set), unless `home` names the pieces' own order, the sheet already
 *        holds it and it reopens for it (R16: reopensHomeRec), a cut layout (the rose guard), an archived sheet, a record that would pass 900 KB
 *    and otherwise appends the charms and the pool ids (a piece the record already names as a charm is not named twice), marks the nest owed (nestOwed: the time) and the sheet
 *    dirty, raises layoutRev and contentRev, and writes each row's sheetId in the same commit. Pieces already on this very sheet are answered `already` and cost no write.
 *    It never writes placements (the nest does) and never a sheet's membership (setId, draft, setSeq, sheetIndex: NOPARTIALSET, KEEPINSET, OWNEROVERRIDE stay the owner's).
 *  → { ok, sheetId, created, layoutRev, contentRev, placed: [poolId], already: [poolId] } | { error, status: 409, conflict | refused, ... }                                    */
"use strict";
const crypto = require("crypto");
const Place = require("../../charm-nest-place.js");

const str = (v, n = 200) => String(v == null ? "" : v).slice(0, n);
const num = v => (Number.isFinite(+v) ? +v : 0);
const sha16 = s => crypto.createHash("sha256").update(String(s)).digest("hex").slice(0, 16);
const MADE = new Set(["committed", "engraved", "labelled"]);
const ROW_FIELDS = ["greenWait", "sku", "state", "sheetId", "runId", "material", "metal", "orderId", "heldAt", "removedAt", "heldBy", "removedBy", "repooledAt", "side", "mirror", "custom", "gatheredAt"];
const SHEET_PIECE_KEYS = ["id", "hash", "name", "sourceId", "sourceName", "index", "order", "layer", "poolId", "custom", "sku", "metal", "lineKey", "areaPt2", "widthPt", "heightPt", "aiPath", "orderDate", "arrivedAt", "frontAt",
  "excluded", "open", "side", "mirror", "bodyIndex", "groupKey", "groupSize", "oneBody", "chunk", "placedBy", "placedAt", "hand"];   // (hand: S3, artwork a person added by hand)

/** deps: { db, col, FV, txGetAll, Placement, fenceTx, revTouch, feedOrders, isPoolId, isId, orderOfKey, SHEETS, SETS, POOL, RUNS, SHEET_DOC_BYTES, marked(), fenced(), sandbox() } */
module.exports = function placeOp(d) {
  const { db, col, FV, txGetAll, Placement, fenceTx, isPoolId, isId, orderOfKey, SHEETS, SETS, POOL, RUNS, SHEET_DOC_BYTES } = d;
  /** A charm as the cloud sends it, kept to the fields a sheet record's charm has (finish-core record()) and the cloud's own marks; the pair fields are kept only when sound. */
  function cleanPiece(c) {
    const out = {}; for (const k of SHEET_PIECE_KEYS) if (c[k] !== undefined) out[k] = c[k];
    if (c.custom === true && c.frozen && typeof c.frozen === "object" && !Array.isArray(c.frozen)) out.frozen = frozenOf(c.frozen);   // (CESEND: a custom piece keeps its exact size and hash on the sheet)
    out.poolId = String(c.poolId); out.order = str(c.order || orderOfKey(c.poolId), 40); out.id = str(c.id || "cloud:" + c.poolId, 200); out.excluded = false;
    return Placement.cleanPiece(out);
  }
  /** CESEND: a custom piece's frozen fields, flat and bounded (charm-nest-custom-pool.js frozen). */
  function frozenOf(f) {
    const out = {}; for (const k of ["designId", "designHash", "geomHash", "penHash", "customId", "name", "by"]) if (f[k] != null) out[k] = str(f[k], 120);
    for (const k of ["version", "widthMm", "heightMm", "at"]) if (Number.isFinite(+f[k])) out[k] = +f[k];
    out.orderless = f.orderless === true; return out;
  }
  async function placeOnSheet(b) {
    if (!d.marked()) return { error: "only the cloud places a piece on a sheet", status: 403 };
    if (!d.fenced()) return { error: "the cloud's placement is always fenced on its lease: nothing was written", status: 400 };
    if (d.sandbox()) return { error: "the cloud places pieces in production only", status: 400 };
    const runId = str(b.runId, 80); if (!isId(runId)) return { error: "bad run id" };
    const create = b.create && typeof b.create === "object" ? b.create : null;
    const sheetId = create ? null : str(b.sheetId, 120); if (!create && !isId(sheetId)) return { error: "bad sheet id" };
    if (create && !Place.METALS.includes(create.metal)) return { error: "a new draft needs its metal" };
    const sent = (Array.isArray(b.pieces) ? b.pieces : []).filter(c => c && typeof c === "object" && isPoolId(c.poolId)).slice(0, 200);
    if (!sent.length) return { error: "no pieces to place" };
    const ids = sent.map(c => String(c.poolId));
    if (new Set(ids).size !== ids.length) return { error: "a piece is named twice: a piece goes on a sheet once", status: 409 };
    const home = b.home != null && b.home !== "" ? String(b.home).split("/")[0] : null, now = Date.now();
    const stateRef = db.collection("Charm_Nest_Drive").doc("state");   // (the driver's own state document: the drafts' counter, draftSeq; production only)
    let answer = null;
    const refused = await db.runTransaction(async tx => {
      answer = null;
      await fenceTx(tx);   // (P7/C7: the lease's nonce, its state and the run's carrier, read first; a pass that lost its lease writes nothing)
      // ── reads (a transaction writes after it has read) ──
      let ref = null, snap = null, seq = 0;
      if (create) {
        const st = await tx.get(stateRef); seq = num(st.exists ? (st.data() || {}).draftSeq : 0);
        for (let k = 0; k < 8; k++) { seq++; ref = col(SHEETS).doc("d-" + sha16(`${runId}|${create.metal}|${seq}`)); snap = await tx.get(ref); if (!snap.exists) break; }   // (an id already taken: the next number)
        if (snap.exists) return { error: "no free id for a new draft", status: 409, conflict: true };
      } else { ref = col(SHEETS).doc(sheetId); snap = await tx.get(ref); if (!snap.exists) return { error: "that sheet is not in the cloud", status: 404, gone: true }; }
      const old = snap.exists ? snap.data() || {} : {}, id = ref.id, metal = create ? create.metal : old.metal, label = Placement.labelOf(Object.assign({ id }, old)) || `Sheet ${id}`;
      const [runSnap] = await txGetAll(tx, [col(RUNS).doc(runId)], ["sheetHolds", "status", "runId", ...(metal==="rose" && b.roseResume ? ["lines","liveLines"] : [])]);
      const run = Object.assign({ runId }, runSnap && runSnap.exists ? runSnap.data() || {} : {});
      const listing = create ? [] : (await tx.get(col(SETS).where("sheetIds", "array-contains", id))).docs.map(x => Object.assign({ setId: x.id }, x.data()));
      const rows = new Map(); for (let i = 0; i < ids.length; i += 100) for (const r of await txGetAll(tx, ids.slice(i, i + 100).map(x => col(POOL).doc(x)), ROW_FIELDS)) rows.set(r.id, r.exists ? r.data() || {} : null);
      const elsewhere = new Map(); for (let i = 0; i < ids.length; i += 30) for (const x of (await tx.get(col(SHEETS).where("poolIds", "array-contains-any", ids.slice(i, i + 30)).select("poolIds", "archived", "metal", "runId", "fileBase"))).docs) {
        if (x.id === id || (x.data() || {}).archived) continue;
        for (const p of (x.data() || {}).poolIds || []) if (ids.includes(String(p))) elsewhere.set(String(p), x.id);
      }
      // ── the checks, in words ──
      if (old.archived) return { error: `${label} is no longer in use: nothing was placed on it`, status: 409, refused: "archived" };
      if (!create) {
        if (!(typeof b.layoutBase === "number" && Number.isFinite(b.layoutBase)) || !(typeof b.contentBase === "number" && Number.isFinite(b.contentBase))) return { error: "the cloud's placement names the revisions it read", status: 400 };
        if (b.layoutBase !== num(old.layoutRev) || b.contentBase !== num(old.contentRev)) return { error: `${label} changed since the cloud read it: it is read again`, status: 409, conflict: true, layoutRev: num(old.layoutRev), contentRev: num(old.contentRev) };
        if (old.runId && old.runId !== runId) return { error: `${label} is another run's sheet`, status: 409, refused: "run" };
        if (old.roseCutAt) return { error: `${label} was already cut: its leftover is a new sheet`, status: 409, refused: "cut" };
      }
      const had = new Set((old.poolIds || []).map(String)), already = ids.filter(x => had.has(x)), adding = ids.filter(x => !had.has(x));
      if (!adding.length) { answer = { ok: true, sheetId: id, created: false, layoutRev: num(old.layoutRev), contentRev: num(old.contentRev), placed: [], already }; return null; }
      const other = adding.filter(x => elsewhere.has(x));
      if (other.length) return { error: `${other.length === 1 ? "Piece " + other[0] + " is" : other.length + " pieces are"} on another sheet already: nothing was placed`, status: 409, refused: "elsewhere", where: Object.fromEntries(other.slice(0, 20).map(x => [x, elsewhere.get(x)])) };
      const cleared = new Set(old.cleanup ? [].concat(old.cleanup.removedPoolIds || []) : []);
      const bad = [];
      for (const x of adding) {
        const r = rows.get(x), c = sent.find(p => String(p.poolId) === x);
        if (!r) { bad.push([x, "its row is not in the cloud"]); continue; }
        if (Placement.takenOff(r) || Placement.TAKE_OFF_STATES.has(r.state)) { bad.push([x, "it was taken off on purpose (on hold, cancelled or replaced)"]); continue; }
        // (GATHER, 2 Dec 2026: "engraved" says the piece's engraving file was written, not that it was cut; a piece the gather lifted off its sheet to put its order back together goes on its new sheet,
        //  its approved engraving with it: RELINK below. Committed and labelled pieces stay refused)
        if (MADE.has(r.state) && !(r.state === "engraved" && num(r.gatheredAt) > 0)) { bad.push([x, "it is made already"]); continue; }
        if (r.runId && r.runId !== runId) { bad.push([x, "it is another run's piece"]); continue; }
        if ((r.material || r.metal) && (r.material || r.metal) !== metal) { bad.push([x, `it is ${r.material || r.metal}, the sheet ${metal}`]); continue; }
        if (cleared.has(x)) { bad.push([x, "a cleanup took it off this sheet on purpose"]); continue; }
        if (c && (r.side === "L" || r.side === "R") && (c.side === "L" || c.side === "R") && typeof c.mirror === "boolean" && typeof r.mirror === "boolean" && (c.side !== r.side || c.mirror !== r.mirror)) { bad.push([x, "it would face the other way from its piece record"]); continue; }
      }
      if (bad.length) return { error: `Nothing was placed on ${label}: ${bad.slice(0, 3).map(([x, why]) => `${x} (${why})`).join("; ")}`, status: 409, refused: "pieces", pieces: bad.slice(0, 20).map(([x, why]) => ({ poolId: x, why })) };
      if (metal === "rose") {
        const reject = error => ({ status: 409, refused: "roseSection", error });
        if (b.roseResume) {
          const { key, base } = b.roseResume;
          let line = run?.lines?.[key];
          if (run?.liveLines) {
            line = null;
            for (const id of run.liveLines.ids || []) {
              const part = (await tx.get(col("Charm_Nest_Run_Live").doc(id))).data();
              if (!part?.json) return reject("The waiting line is being refreshed");
              line = JSON.parse(part.json)[key];
              if (line) break;
            }
          }
          if (!line || !base || line.state !== base.state || (line.wait?.sheetId || null) !== base.sheetId ||
              (line.wait?.at || 0) !== base.at || JSON.stringify(line.poolIds || []) !== JSON.stringify(base.poolIds || []) ||
              adding.some(id => !line.poolIds?.includes(id)))
            return reject("The waiting order changed before placement");
        }
        const sources = new Set(adding.map(x => rows.get(x)?.greenWait).filter(Boolean));
        for (const key of sources) {
          const source = (await tx.get(col(SHEETS).doc(key))).data();
          if (!source?.roseCutAt || !source.roseStockId || source.runId !== runId || source.metal !== "rose" || source.archived)
            return reject("Waiting for the original Rose Gold sheet's recorded cut");
          if (source.roseExhausted || old.greenNoRoom?.includes(source.roseStockId)) continue;
          const next = create?.greenLeftover || old.greenLeftover;
          if ((old.roseStockId || next?.stockId) !== source.roseStockId)
            return reject("Waiting for the correct Rose Gold leftover");
        }
        if (create) {
          // Only once per new section. The sequence document read above
          // serializes contenders. Recheck on each Firestore transaction retry.
          const q = col(SHEETS).where("runId", "==", runId).where("metal", "==", "rose")
            .select("archived","recalled","metal","poolIds","charmCount","placedCount","laserDoneAt",
              "roseStockId","roseCutAt","roseCutRevision","roseRevision","greenLeftover","roseContinuation","roseExhausted");
          const plates = (await tx.get(q)).docs.map(d => ({ ...d.data(), sheetId: d.id }))
            .filter(p => !p.archived && !p.recalled && (p.roseContinuation || p.roseCutAt || p.placedCount || p.charmCount || p.poolIds?.length));
          if (plates.some(p => !p.roseCutAt && !p.laserDoneAt))
            return reject("An uncut Rose Gold section is still active");
          const left = create.greenLeftover;
          const latest = Place.greenLeftoverRec(plates, metal);
          if (latest && !left) return reject("Use the remaining Rose Gold first");
          if (left) {
            const last = Place.greenLeftoverRec(plates.filter(p => p.roseStockId === left.stockId), metal);
            if (!last || last.from !== left.from || last.revision !== num(left.revision))
              return reject("The Rose Gold leftover has changed");
          }
        }
      }
      // SETSHUT. The sole additional case is the RG part of an order
      // already listed on a GF/SS member of this exact set. Use the set's
      // copies read in this transaction. Never add its partner to the set.
      let sameSet = false, destination = null, requiredDraft = false;
      if (metal === "rose") {
        // The summary and the planner can both be stale. Read the incoming
        // order's actual partner records inside this fenced transaction.
        const proof = b.rosePartner, incoming = new Set(adding.map(x => String(rows.get(x)?.orderId || orderOfKey(x))));
        const block = error => ({status:409,refused:"rosePartner",error});
        if (old.rosePlanHash || old.rosePlanJson || old.roseProtectedJson || old.laserDoneAt ||
            old.processReady || Place.roseWorked(old) || old.autoCutOff || old.leftSet || old.roseLinkCut)
          return block("This Rose Gold section is protected");
        const known = old.setId || old.roseDestination || old.autoMatched || old.cardinalHome;
        const linked = !known && !create ? (old.charms || []).filter(c=>!c.excluded && !old.shippedOut?.[c.poolId]).map(c=>String(c.order || orderOfKey(c.poolId))) : [];
        const partners = new Map(), orders = [...new Set([...incoming,...linked])];
        const mask = ["runId","metal","setId","draft","shippedOut","laserDoneAt","archived","recalled","charms","placements","orders"];
        for (let i=0; i<orders.length; i+=15) {
          const keys = orders.slice(i,i+15).flatMap(o => Number.isSafeInteger(+o) ? [o,+o] : [o]);
          const hits = await tx.get(col(SHEETS).where("orders","array-contains-any",keys).select(...mask));
          for (const doc of hits.docs) {
            const q = doc.data();
            if (q.archived || q.recalled || q.runId !== runId || !["gold","silver"].includes(q.metal)) continue;
            if (Place.roseWorked(q)) return block("A partner sheet was already processed");
            partners.set(doc.id,q);
          }
        }
        const sid = known || proof?.setId ||
          [...partners.values()].find(q => q.setId && !q.draft)?.setId;
        if (sid) {
          const set = listing.find(s => s.setId === sid) || (await tx.get(col(SETS).doc(sid))).data();
          if (Place.roseSetClosed(set) || set.runId !== runId || !Array.isArray(set.sheetIds) ||
              [...partners].some(([k,q]) => !set.sheetIds.includes(k) || q.setId !== sid || q.draft))
            return block("Waiting for an eligible existing set");
          const other = set.sheetIds.filter(k => k !== id && !partners.has(k));
          if (other.length) for (const snap of await txGetAll(tx,other.map(k=>col(SHEETS).doc(k)),["metal","archived","laserDoneAt","shippedOut","setId","draft"])) {
            const q = snap.data();
            if (!q || q.archived || q.metal === "rose" || Place.roseWorked(q) || q.setId !== sid || q.draft)
              return block("Set membership changed or another Rose Gold sheet holds the place");
          }
          for (const q of partners.values()) {
            const nested = new Set((q.placements||[]).map(p=>p.id));
            if ((q.orders || []).some(o=>incoming.has(String(o))) && !(q.charms||[]).some(c=>!c.excluded && incoming.has(String(c.order)) && nested.has(c.id))) return block("The partner is not placed");
          }
          if (proof?.roseOnly && [...partners.values()].some(q=>q.orders?.some(o=>incoming.has(String(o))))) return block("The order now has another metal");
          if (proof?.pieces?.some(p=>!partners.get(p.sheetId)?.charms?.some(c=>c.poolId===p.poolId && !c.excluded &&
              partners.get(p.sheetId).placements?.some(a=>a.id===c.id)))) return block("A matching piece changed");
          if (old.draft || create) destination = sid;
          requiredDraft = !!old.draft && !listing.length && (old.releaseFull || old.intakeFinalized) &&
            !run.sheetHolds?.[id] && !old.saving && !old.problem && !(old.manualEdit && now-num(old.manualEdit.at)<90000) &&
            [...partners.values()].some(q=>q.charms?.some(c=>!c.excluded && incoming.has(String(c.order)) &&
              q.placements?.some(p=>p.id===c.id)));
        }
      }
      if (b.rosePartner) {
        const set = listing.length === 1 && listing[0], proof = b.rosePartner;
        const oid = String(orderOfKey(adding[0])), pieces = proof.pieces;
        // Actual placed companions were checked above. Summary labels can be stale after a rename.
        sameSet = !create && metal === "rose" && set && set.runId === runId && proof.setId === set.setId &&
          !run.sheetHolds?.[id] && Place.roseReceiving({ ...old, id }, set, now, !proof.roseOnly) &&
          adding.every(x => String(orderOfKey(x)) === oid && String(rows.get(x)?.orderId || oid) === oid) &&
          Array.isArray(pieces) && (proof.roseOnly === true ? !pieces.length :
            pieces.length > 0 && pieces.every(q=>q && q.sheetId !== id && set.sheetIds.includes(q.sheetId) && String(orderOfKey(q.poolId)) === oid));
        if (!sameSet) return { status: 409, refused: "rosePartner", error: "Waiting for the matching GF or SS piece in this set. Check membership again." };
      }
      const own = new Set([...had].map(orderOfKey).filter(Boolean).map(String).concat((old.orders || []).map(String)).concat((old.charms || []).filter(c => c && c.poolId && had.has(String(c.poolId))).map(c => String(c.order || "").split("/")[0])));
      if (!sameSet && ((old.setId && !old.draft) || listing.length)) {
        const shut = adding.filter(x => !own.has(String(orderOfKey(x))));
        if (shut.length) return { error: `${label} is in a set: it takes no new order (${shut.slice(0, 3).join(", ")}${shut.length > 3 ? "…" : ""})`, status: 409, refused: "setShut", pieces: shut.slice(0, 20) };
      }
      if (old.metal === "rose" && old.roseLinkCut && adding.some(x => !own.has(String(orderOfKey(x))))) return { error: `${label} waits for its green line`, status: 409, refused: "closed" };
      // a sheet that takes no new order, unless it is these pieces' own order's sheet and reopens for it (R16)
      if (!sameSet && !requiredDraft && !create && Place.closedRec(Object.assign({ id }, old), listing, run, now)) {
        const mine = !!home && own.has(home) && adding.every(x => String(orderOfKey(x)) === home);
        if (!mine || !Place.reopensHomeRec(Object.assign({ id }, old), listing, run, now)) return { error: `${label} takes no new order now: nothing was placed on it`, status: 409, refused: "closed" };
      }
      /* RELINK (Paul, 23 Nov 2026, orders 4230787700 and 4238855149: taken off a Rose Gold sheet, released and placed again in the right metal, their approved engraving was on no sheet: the piece "approved already" could not be
         approved again and its sheet never became ready). A piece that comes back onto a sheet brings its own saved engraving (Charm_Pool_Back, back and front) when that record still stands (not invalidated, approved by a
         person), belongs to no sheet now, and is of the same design (SKU). Nothing is approved here: the approval a person gave is put back where the piece is. */
      const relink = [];
      if (d.BACK && d.Faces && typeof d.sheetBack === "function") {
        const want = adding.flatMap(x => ["back", "front"].map(f => d.Faces.recKey(x, f)));
        for (let i = 0; i < want.length; i += 100) for (const s0 of await tx.getAll(...want.slice(i, i + 100).map(k => col(d.BACK).doc(k)))) {
          const bk = s0.exists ? s0.data() || {} : null; if (!bk || bk.invalidated !== false || !(num(bk.approvedAt) > 0) || !bk.approvedBy || (bk.sheetId && bk.sheetId !== id)) continue;
          const pid = String(bk.poolId || String(s0.id).replace(/~front$/, "")), r = rows.get(pid); if (!r || !adding.includes(pid)) continue;
          if (bk.sku && r.sku && String(bk.sku).trim().toUpperCase() !== String(r.sku).trim().toUpperCase()) continue;
          relink.push({ ref: s0.ref, back: d.sheetBack(Object.assign({}, bk, { poolId: pid, sheetId: id })) });
        }
      }
      // ── the writes ──
      const keep = Array.isArray(old.charms) ? old.charms.slice() : [];
      // (a charm the record already names but does not list, written by a page before the cloud carried the run, is that piece: it is named once, and what the page traced of it is kept)
      for (const x of adding) { const c = cleanPiece(Object.assign({}, sent.find(p => String(p.poolId) === x), { placedBy: "Cloud", placedAt: now })), i = keep.findIndex(k => k && String(k.poolId) === x); if (i >= 0) keep[i] = Object.assign({}, c, keep[i], { placedBy: "Cloud", placedAt: now, excluded: false }, c.chunk ? { chunk: c.chunk } : {}); else keep.push(c); }
      const poolIds = (old.poolIds || []).map(String).concat(adding), layoutRev = num(old.layoutRev) + 1, contentRev = num(old.contentRev) + 1;
      // (CESEND: a custom piece's design file joins the record's sources, so the cloud's nest makes the piece from it: _charmNestNestPieces.js charmOf)
      const srcs = Array.isArray(old.sources) ? old.sources.slice() : [], srcAdd = [];
      for (const x of adding) { const c = sent.find(p => String(p.poolId) === x), s0 = c && c.custom === true && c.source && typeof c.source === "object" ? c.source : null; if (s0 && s0.id && s0.path && !srcs.concat(srcAdd).some(z => z && z.id === String(s0.id))) srcAdd.push({ id: str(s0.id, 300), name: str(s0.name, 160), path: str(s0.path, 300), custom: true }); }
      /* (PLACEORDERS, 23 Nov 2026: the Rose Gold draft the cloud opened on RG Draft 1's leftover for order 4244381926 read "3/3 · 0 orders" in the Library: a placement never named the orders of the
         pieces it put on a record, and a draft it made started with none. The record's orders are the ones it had and those of every piece placed now, each once) */
      const ordOf = x => { const c = sent.find(p => String(p.poolId) === x); return str((c && c.order) || String(x).split("_")[0], 40); };
      const orders = [...new Set((Array.isArray(old.orders) ? old.orders : []).map(String).concat(adding.map(ordOf)).filter(Boolean))];
      const patch = { id, runId, metal, ...(destination ? { roseDestination: destination } : {}), charms: keep, poolIds, orders, charmCount: keep.length, ...(srcAdd.length ? { sources: srcs.concat(srcAdd) } : {}), nestOwed: now, dirty: true, layoutRev, contentRev, cloudPlaced: { at: now, n: adding.length }, archived: false, updatedAt: FV.serverTimestamp() };
      if(old.roseRemainderPreview)patch.roseRemainderPreview=null;
      if (requiredDraft || (sameSet && !b.rosePartner.roseOnly))
        Object.assign(patch,{releaseFull:false,intakeFinalized:false,noRoomRun:[],releaseWhy:null});
      if (relink.length) { const keys = new Set(relink.map(x => d.recKeyOf(x.back))); patch.backPool = (old.backPool || []).filter(x => !keys.has(d.recKeyOf(x))).concat(relink.map(x => x.back)); }   // (RELINK)
      if (create) Object.assign(patch, { page: Math.max(1, Math.floor(num(create.page)) || 1), draft: true, setId: null, setSeq: null, sheetIndex: null, placements: [], placedCount: 0, status: "ready", current: true,
        cardStartedAt: now, createdAt: FV.serverTimestamp(), createdBy: "Cloud", day: str(create.day, 20) || null, ...(create.greenLeftover && typeof create.greenLeftover === "object" ? { greenLeftover: { stockId: str(create.greenLeftover.stockId, 120), revision: num(create.greenLeftover.revision), partialId: str(create.greenLeftover.partialId, 160), from: str(create.greenLeftover.from, 120) || null } } : {}) });
      const bytes = Buffer.byteLength(JSON.stringify(Object.assign({}, old, patch)));
      if (bytes > SHEET_DOC_BYTES) return { error: `${label}: its record would be ${Math.round(bytes / 1024)} KB, over what one sheet record holds: nothing was placed`, status: 413, refused: "size" };
      if (create) { tx.create(ref, patch); tx.set(stateRef, { draftSeq: seq }, { merge: true }); }
      else tx.set(ref, patch, { merge: true });
      for (const x of adding) tx.set(col(POOL).doc(x), Object.assign({ sheetId: id, placedAt: now, placedBy: "Cloud", updatedAt: FV.serverTimestamp() }, num((rows.get(x) || {}).gatheredAt) > 0 ? { gatheredAt: null, gatheredTo: id, greenWait: null } : {}), { merge: true });   // (GATHER: placed again; it leaves the gather's list of lifted pieces)
      for (const x of relink) tx.set(x.ref, { sheetId: id, relinkedAt: now, updatedAt: FV.serverTimestamp() }, { merge: true });   // (RELINK)
      answer = { ok: true, sheetId: id, created: !!create, layoutRev, contentRev, placed: adding, already };
      return null;
    });
    if (refused) return refused;
    if (answer && answer.placed && answer.placed.length) { d.revTouch(b, ["s:" + answer.sheetId]); d.feedOrders(b, [answer.placed]); }   // (FEED: the sheet and the orders whose pieces moved, so every page hears it)
    return answer || { error: "nothing was answered", status: 500 };
  }
  /* RELINK, the pieces already placed: { runId, sheetId, poolIds } (CLOUD_ONLY, fenced): a piece the sheet lists whose own saved engraving still stands and is on no sheet takes it back (the same rule as a placement's, above);
     the layout is not touched (contentRev and layoutRev stay), only the sheet's engravings. */
  async function relinkBacks(b) {
    if (!d.marked() || !d.fenced()) return { error: "only the cloud puts a saved engraving back on its sheet", status: 403 };
    const id = str(b.sheetId, 120), ids = [...new Set((Array.isArray(b.poolIds) ? b.poolIds : []).map(String))].filter(isPoolId).slice(0, 60); if (!isId(id) || !ids.length) return { error: "bad sheet or pieces", status: 400 };
    let n = 0;
    await db.runTransaction(async tx => {
      n = 0; await fenceTx(tx);
      const ref = col(SHEETS).doc(id), snap = await tx.get(ref), s = snap.exists ? snap.data() || {} : null; if (!s || s.archived || num(s.laserDoneAt) > 0) return;
      const on = new Set((s.poolIds || []).map(String)), mine = ids.filter(x => on.has(x)), rows = new Map(); for (const r of await txGetAll(tx, mine.map(x => col(POOL).doc(x)), ROW_FIELDS)) rows.set(r.id, r.exists ? r.data() || {} : null);
      const add = []; for (const s0 of mine.length ? await tx.getAll(...mine.flatMap(x => ["back", "front"].map(f => col(d.BACK).doc(d.Faces.recKey(x, f))))) : []) {
        const bk = s0.exists ? s0.data() || {} : null; if (!bk || bk.invalidated !== false || !(num(bk.approvedAt) > 0) || !bk.approvedBy || bk.sheetId) continue;
        const pid = String(bk.poolId || String(s0.id).replace(/~front$/, "")), r = rows.get(pid); if (!r || (bk.sku && r.sku && String(bk.sku).trim().toUpperCase() !== String(r.sku).trim().toUpperCase())) continue;
        add.push({ ref: s0.ref, back: d.sheetBack(Object.assign({}, bk, { poolId: pid, sheetId: id })) });
      }
      if (!add.length) return; n = add.length;
      const keys = new Set(add.map(x => d.recKeyOf(x.back))); tx.set(ref, { backPool: (s.backPool || []).filter(x => !keys.has(d.recKeyOf(x))).concat(add.map(x => x.back)), updatedAt: FV.serverTimestamp() }, { merge: true });
      for (const x of add) tx.set(x.ref, { sheetId: id, relinkedAt: Date.now(), updatedAt: FV.serverTimestamp() }, { merge: true });
    });
    if (n) d.revTouch(b, ["s:" + id]);
    return { ok: true, sheetId: id, relinked: n };
  }
  return { placeOnSheet, relinkBacks };
};
