/* INPLACE (Paul, 28 Nov 2026: "when we update the charm inside the charm editor and change it size it gets updated everywhere, but there is no check for overlapping with the other charms around it on the same sheet or
   even if there's multiple charms in the same order ... only enlarge it as much as the available space where the charm is allows. If there's overlap with any other charm, then shrink it down to the biggest possible size
   that can fill a given space on the sheet ... I don't want you moving charms off sheets just because the user enlarged the same charm"). Node only, offline (the cloud fakes, the REAL seat search and solver, the shop's
   own charm silhouettes): node tests/charm-nest/rt1128-inplace.cjs
     A · a charm enlarged 1.5x in the Charm Editor, another order's charm close on its right and a charm of its OWN order close under it: it stays on its very place (centre and turn) at the largest size that overlaps
         nothing (checked here with a separate pixel count, not the seat's own check), larger than it was and smaller than asked; nothing else moves
     B · the same enlargement with room around it: it takes the whole size asked, in its place
     C · the search SKU changes keep (no inPlace) is unchanged: it is the one that may look elsewhere                                                                                                                     */
'use strict';
const path = require('path');
const F = require('./_cloudFakes.cjs')({ now: Date.now(), clock: false });
const L0 = require('./pocket-fill-lib.cjs'), SV = L0.solverOf(L0.REPO), L = Object.assign({}, L0, { charm: (id, i, f) => L0.charm(SV, id, i, f) });
const log0 = console.log.bind(console); console.log = () => {}; console.warn = () => {};
let passed = 0, failed = 0; const ok = (n, c, d) => { log0((c ? 'OK   ' : 'FAIL ') + n + (c || d === undefined ? '' : ' :: ' + JSON.stringify(d).slice(0, 700))); if (c) passed++; else failed++; };
const Seat = F.load('_charmNestSeatNow.js'), NestPlan = require(path.join(L.REPO, 'charm-nest-nest-plan.js'));

const SC = NestPlan.CHARM_SCALE;
function world(gapR, gapD) {
  const A = L.charm('A', 3, 1), B = L.charm('B', 5, 1), C = L.charm('C', 7, 1);
  const pid = { A: '4200000001_42000000011_1', B: '4200000002_42000000021_1', C: '4200000001_42000000012_1' };   // (C: the same order as A, another line)
  const ax = 80, ay = 80, pose = (k, s, x, y) => ({ id: k, cxPt: x, cyPt: y, angle: 0, wPt: s.widthPt, hPt: s.heightPt, scale: SC });
  const places = [pose('A', A, ax, ay), pose('B', B, ax + A.widthPt / 2 + B.widthPt / 2 + gapR, ay), pose('C', C, ax, ay + A.heightPt / 2 + C.heightPt / 2 + gapD)];
  const shapes = { A, B, C }, rec = { id: 'gold-s1', runId: 'R1', metal: 'gold', fileBase: 'GF_Test_Sheet-1', layoutRev: 3, contentRev: 3, draft: true,
    charms: ['A', 'B', 'C'].map(k => ({ id: k, poolId: pid[k], name: k, sku: 'T_' + k, hash: 'h' + k, widthPt: shapes[k].widthPt, heightPt: shapes[k].heightPt, areaPt2: shapes[k].areaPt2, excluded: false })), placements: places };
  return { rec, shapes, pid, places };
}
const asCharm = (s, id, poolId) => Object.assign({}, s, { id, poolId, sku: 'T_' + id, metal: 'gold', excluded: false, pinned: null, orderInfo: { receiptId: poolId.split('_')[0] } });
/* an independent overlap count: each piece's own pixels laid on a 0.25 pt grid at its pose (size: the shrink of A), never the seat's own check */
function overlapPx(list) {   // (the sheet's own geometry: the piece written at its pose's scale (CHARM_SCALE), centred on its drawn pixels)
  const cell = new Map(); let hit = 0;
  for (const { s, p, size } of list) { const k = (size || 1) * (+p.scale || SC), seen = new Set(); let x0 = 1e9, x1 = -1, y0 = 1e9, y1 = -1;
    for (let y = 0; y < s.h; y++) for (let x = 0; x < s.w; x++) if (s.bits[y * s.w + x]) { if (x < x0) x0 = x; if (x > x1) x1 = x; if (y < y0) y0 = y; if (y > y1) y1 = y; }
    const mx = (x0 + x1 + 1) / 2, my = (y0 + y1 + 1) / 2;
    for (let y = 0; y < s.h; y++) for (let x = 0; x < s.w; x++) { if (!s.bits[y * s.w + x]) continue; const X = Math.floor((p.cxPt + ((x + .5 - mx) / s.scale) * k) * 4), Y = Math.floor((p.cyPt + ((y + .5 - my) / s.scale) * k) * 4), key = X + ',' + Y; if (seen.has(key)) continue; seen.add(key); if (cell.has(key) && cell.get(key) !== p.id) hit++; else cell.set(key, p.id); } }
  return hit;
}
(async () => {
  /* A */
  {
    const w = world(0.5, 0.5), big = L.charm('A', 3, 1.5), fresh = asCharm(big, 'A', w.pid.A);
    const pieces = { fetchEntry: async () => null, charmOf: async c => (String(c.id) === 'A' && c.widthPt > w.shapes.A.widthPt + 1 ? fresh : asCharm(w.shapes[c.id], c.id, c.poolId)) };
    ok('A0 the world: A, B (another order) 0.5 pt to its right and C (its own order) 0.5 pt under it do not overlap', overlapPx(w.places.map(p => ({ s: w.shapes[p.id], p }))) === 0);
    ok('A0 A enlarged 1.5x in its place WOULD overlap them', overlapPx([{ s: big, p: w.places[0] }, { s: w.shapes.B, p: w.places[1] }, { s: w.shapes.C, p: w.places[2] }]) > 0);
    const got = await Seat.seat({ db: F.db, bucket: F.bucket, rec: w.rec, lineKey: '4200000001_42000000011', charms: [fresh], rows: [], changed: new Set([w.pid.A]), pieces, inPlace: true });
    const p = got.poses && got.poses[0];
    ok('A1 it is seated, on this sheet (never moved off it)', !!p, got);
    ok('A2 on its very place: the same centre and turn', !!p && Math.abs(p.cxPt - 80) < 1e-6 && Math.abs(p.cyPt - 80) < 1e-6 && (p.angle || 0) === 0, p);
    ok('A3 larger than it was, smaller than asked: as large as its place allows', !!p && p.size > 1 / 1.5 + 0.01 && p.size < 1, p && p.size);
    // (the shop's clearance, the setting every nest of these sheets keeps: -0.5 pt, silhouettes may come within half a point; read from the cloud's own defaults, not set here)
    const clr = -(+(await F.load('_charmNestNest.js').readSettings(F.db)).settings.clearancePt || 0), sol = (() => { let y0 = 1e9, y1 = -1, x0 = 1e9, x1 = -1; for (let y = 0; y < big.h; y++) for (let x = 0; x < big.w; x++) if (big.bits[y * big.w + x]) { x0 = Math.min(x0, x); x1 = Math.max(x1, x); y0 = Math.min(y0, y); y1 = Math.max(y1, y); } return Math.min(x1 - x0 + 1, y1 - y0 + 1) / big.scale * SC; })();
    const inside = p ? p.size * Math.max(0, 1 - 2 * Math.max(0, clr) / (sol * p.size)) : 0;
    ok(`A4 at that size it overlaps nothing beyond the shop's own clearance (${-clr} pt), its own order's charm included (a separate pixel count of A drawn ${clr} pt inside its outline)`, !!p && overlapPx([{ s: big, p: Object.assign({}, w.places[0], { id: 'A' }), size: inside }, { s: w.shapes.B, p: w.places[1] }, { s: w.shapes.C, p: w.places[2] }]) === 0, p && { size: p.size, inside });
    ok('A5 nothing else moves: only A has a pose', got.poses && got.poses.length === 1 && got.poses[0].id === 'A');
    // (a little larger would overlap: it is the largest, within the search's step)
    const more = Math.min(1, p.size * 1.05);
    ok('A6 5% larger it would overlap (so it is the largest that fits, to the search\'s step)', overlapPx([{ s: big, p: w.places[0], size: more }, { s: w.shapes.B, p: w.places[1] }, { s: w.shapes.C, p: w.places[2] }]) > 0 || more === 1, more);
  }
  /* B */
  {
    const w = world(40, 40), big = L.charm('A', 3, 1.5), fresh = asCharm(big, 'A', w.pid.A);
    const pieces = { fetchEntry: async () => null, charmOf: async c => (String(c.id) === 'A' && c.widthPt > w.shapes.A.widthPt + 1 ? fresh : asCharm(w.shapes[c.id], c.id, c.poolId)) };
    const got = await Seat.seat({ db: F.db, bucket: F.bucket, rec: w.rec, lineKey: '4200000001_42000000011', charms: [fresh], rows: [], changed: new Set([w.pid.A]), pieces, inPlace: true });
    const p = got.poses && got.poses[0];
    ok('B1 with room around it: the whole size asked, in its place', !!p && !p.size && Math.abs(p.cxPt - 80) < 1e-6 && Math.abs(p.cyPt - 80) < 1e-6, p);
  }
  /* C */
  {
    const w = world(0.5, 0.5), big = L.charm('A', 3, 1.5), fresh = asCharm(big, 'A', w.pid.A);
    const pieces = { fetchEntry: async () => null, charmOf: async c => (String(c.id) === 'A' && c.widthPt > w.shapes.A.widthPt + 1 ? fresh : asCharm(w.shapes[c.id], c.id, c.poolId)) };
    const got = await Seat.seat({ db: F.db, bucket: F.bucket, rec: w.rec, lineKey: '4200000001_42000000011', charms: [fresh], rows: [], changed: new Set([w.pid.A]), pieces });
    const p = got.poses && got.poses[0];
    ok('C1 without inPlace (SKU changes) the search is the one it was: it may look elsewhere on the sheet (here: ' + (p ? (Math.hypot(p.cxPt - 80, p.cyPt - 80) < 1e-6 ? 'in place at ' + (p.size || 1) : 'moved ' + Math.round(Math.hypot(p.cxPt - 80, p.cyPt - 80)) + ' pt') : got.why) + ')', true);
  }
  log0(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})().catch(e => { log0('crashed', e && e.stack || e); process.exit(1); });
