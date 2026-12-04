/*  netlify/functions/_charmNestSplitGuard.js — NOCUTSPLIT (Paul, 4 Dec 2026: "a cut sheet should never be able to split an order. This should not be allowed.")
 *
 *  Order 4251306418 (Nov 27): its Sterling Silver piece went on SS Sheet 1 and its Rose Gold piece waited for its custom design; the set formed with SS Sheet 1, the Rose Gold piece
 *  was placed on RG Draft 13 three days later (outside that set), and on Dec 3 the set was approved for laser cutting by its Override and cut. The order was split for good, and
 *  RG Draft 13 then waited for a set that could never take it.
 *
 *  The rule, at the two presses that send sheets to the laser (the approval, approveGate in charmNestLibrary.js; the owner's Override, _charmNestSetOverride.js): a sheet is cut only
 *  with every live piece of each order it holds in the SAME set. A piece of such an order that is
 *    · on a sheet outside the set that is not cut,
 *    · on no sheet (waiting to be placed, or on hold: taken off its sheet), or
 *    · not made yet (a line with no piece: a custom design awaited, an option to map)
 *  ("on no sheet" and "not made yet" are the order check's own answer, the sheet's orderReadiness blocks that sit on no sheet: it reads a piece completed by hand, a line with nothing to
 *   cut and the custom orders' own records; the run's copy of a line is never read here)
 *  splits the order if the set is cut, so the press is refused, in words that name the order, the piece and where it is. A piece already cut on another sheet does not stop it
 *  (that order was split by the earlier cut: cutting the rest together splits nothing more); a piece taken off for a cancel, made up again, or of a run given up is no piece of the order.
 *  A KNOWN SPLIT does not stop it either (charm-nest-readiness.js knownSplit, Paul 26 Oct 2026): a piece on a sheet of ANOTHER set where that sheet or the order's sheet in this set is a
 *  green-line one (Rose Gold, 10K, 14K). The assembly put the two sides in two sets on purpose (a green sheet is in ONE set: its other orders "ship in two parts"), each is cut with its own
 *  set; refusing it would leave both sets waiting on each other for good. A piece on a sheet in NO set, or on no sheet, is never a known split (where it goes is not decided yet).
 *  Reads only. The answer of where each piece is comes from the ONE placement truth (_charmNestPlacement.js reconcile, through readOrderPieces).
 */
"use strict";

const num = v => (Number.isFinite(+v) ? +v : 0);
const METAL = { gold: "Gold Filled", silver: "Sterling Silver", rose: "Rose Gold", gold10k: "10K Gold", gold14k: "14K Gold" };
const orderOfKey = k => (/^(\d{1,30})_/.exec(String(k || "")) || [])[1] || "";
const GREEN = new Set(["rose", "gold10k", "gold14k"]);

/** What splits one order if the sheets `members` (Set of sheet ids) are cut: [{ poolId|lineKey, sku, metal, state, sheetId, sheetLabel, why }]. Pure.
 *  placement: readOrderPieces' placement map of the order { poolId: { state, sheetId, sheetLabel, cut } } (only its pieces ON a sheet are read: one outside the set, not cut, splits it);
 *  pools: its pool rows; offSheet: the order check's blocks of its pieces on no sheet ([{ poolId, lineKey, label, key, why }], from the members' orderReadiness);
 *  o: { mySet: the group's set id (none for a sheet in no set), metals: Map(member sheet id → metal) } for the known split. */
function orderSplit(placement, pools, offSheet, members, o = {}) {
  const out = [], rows = new Map((pools || []).map(p => [String(p.poolId), p])), seen = new Set(), metals = o.metals || new Map();
  const greenHere = Object.values(placement || {}).some(pl => pl && pl.state === "sheet" && members.has(String(pl.sheetId)) && GREEN.has(String(metals.get(String(pl.sheetId)) || pl.metal || "")));
  for (const [id, pl] of Object.entries(placement || {})) {
    if (!pl || pl.state !== "sheet" || members.has(String(pl.sheetId)) || pl.cut) continue;
    if (o.mySet && pl.setId && String(pl.setId) !== String(o.mySet) && (greenHere || GREEN.has(String(pl.metal || "")))) continue;   // (a known split: see above)
    const r = rows.get(id) || {};
    seen.add(id);
    out.push({ poolId: id, sku: r.sku || null, metal: r.material || pl.metal || null, state: "sheet", sheetId: pl.sheetId || null, sheetLabel: pl.sheetLabel || null, why: null });
  }
  for (const b of offSheet || []) {
    if (!b || b.sheetId || (Array.isArray(b.sheetIds) && b.sheetIds.length)) continue;
    const id = b.poolId ? String(b.poolId) : null, key = id || "line:" + String(b.lineKey || "");
    if (seen.has(key)) continue; seen.add(key);
    const r = (id && rows.get(id)) || {};
    out.push({ ...(id ? { poolId: id } : {}), ...(b.lineKey ? { lineKey: String(b.lineKey) } : {}), sku: r.sku || null, label: b.label || null, metal: r.material || null, state: b.key === "held" ? "held" : (id && rows.has(id)) ? "waiting" : "notMade", sheetId: null, sheetLabel: null, why: String(b.why || "").slice(0, 160) || null });
  }
  return out;
}
/** One piece of a refusal in words: "its Rose Gold piece MEMORIAL_0437 is on RG Draft 13, which is not in Set-1". */
function pieceWords(x, setName) {
  const what = `its ${METAL[x.metal] ? METAL[x.metal] + " " : ""}piece${x.sku ? " " + x.sku : x.label ? " " + x.label : ""}`;
  if (x.state === "sheet") return `${what} is on ${x.sheetLabel || "another sheet"}, which is not in ${setName}`;
  if (x.state === "held") return `${what} is on hold, on no sheet${x.why ? ` (${x.why})` : ""}`;
  if (x.state === "notMade") return `${what} is not made yet${x.why ? ` (${x.why})` : ""}`;
  return `${what} is not on a sheet yet`;
}
/** The refusal's one line for these splits ([{ orderId, pieces }]), or "". */
function splitLine(splits, setName) {
  if (!splits.length) return "";
  // (two copies of one line say the same words: said once, with how many)
  const said = s => { const n = new Map(); for (const x of s.pieces) { const w = pieceWords(x, setName); n.set(w, (n.get(w) || 0) + 1); } return [...n].slice(0, 2).map(([w, k]) => (k > 1 ? `${w} (${k} of them)` : w)).join("; "); };
  const list = splits.slice(0, 4).map(s => `order ${s.orderId}: ${said(s)}`).join(" · ");
  const more = splits.length > 4 ? ` · and ${splits.length - 4} more order${splits.length - 4 === 1 ? "" : "s"}` : "";
  return `${setName} cannot be cut: it would split ${splits.length === 1 ? "an order" : splits.length + " orders"} (${list}${more}). A cut sheet never splits an order: put the sheet with the other pieces in ${setName}, wait until they are placed, or take ${splits.length === 1 ? "that order" : "those orders"} off ${setName}'s sheets, then approve again`;
}

/** d: { db, col, str, isId, readOrderPieces(reader, ids, sheetIds), CANCELLED } */
function create(d) {
  const reader = { get: q => q.get(), getAll: (...a) => d.db.getAll(...a) };
  /** The orders that cutting these sheets would split. members: the group's sheet records (a set's sheets, or one sheet in no set: { id, poolIds, laserDoneAt, archived, runId });
   *  o: { setId: the group's set (none for a sheet in no set), offSheet(members) → Map(orderId → the order check's blocks of its pieces on no sheet) } → { splits: [{ orderId, pieces }], checked: n } */
  async function check(members, o = {}) {
    const live = (members || []).filter(m => m && m.id && !m.archived), ids = new Set(live.map(m => String(m.id))), metals = new Map(live.map(m => [String(m.id), m.metal || null]));
    const mySet = o.setId || null;
    const orders = [...new Set(live.filter(m => !(num(m.laserDoneAt) > 0)).flatMap(m => (m.poolIds || []).map(orderOfKey)).filter(Boolean))];
    if (!orders.length) return { splits: [], checked: 0 };
    const gone = new Set();
    for (let i = 0; i < orders.length; i += 100) for (const x of await d.db.getAll(...orders.slice(i, i + 100).map(x => d.col(d.CANCELLED).doc(x)), { fieldMask: ["at"] })) if (x.exists) gone.add(x.id);
    const ask = orders.filter(x => !gone.has(x));
    if (!ask.length) return { splits: [], checked: 0 };
    // (the order check's own blocks on no sheet, from the members' readiness records: o.offSheet(members) → Map(orderId → [block]); without it, only pieces on other sheets are read)
    const off = typeof o.offSheet === "function" ? (await o.offSheet(live)) || new Map() : new Map();
    const ans = await d.readOrderPieces(reader, ask, []), splits = [];
    for (const rid of ask) {
      const t = (ans && ans.orders && ans.orders[rid]) || {};
      const pieces = orderSplit(t.placement, t.pools, off.get(rid) || [], ids, { mySet, metals });
      if (pieces.length) splits.push({ orderId: rid, pieces });
    }
    return { splits, checked: ask.length };
  }
  return { check };
}

module.exports = { create, orderSplit, pieceWords, splitLine };
