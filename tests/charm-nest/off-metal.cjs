// OFFMETAL (Paul, 4 Dec 2026, RG Draft 13, order 4258298676 KILLER WHALE 2): the orca lay on the part of the plate the earlier green-line cut had taken (the nest's own check: removedPx
// 13427 at 6 px/pt, its whole area); every append nest held it there, so the sheet's check never passed and its five orders turned away never made it full. With the real solver and a real
// leftover (charm-nest-rose.js plan: the first 20 pt of a 60 x 40 pt plate taken):
//   O1  a held piece on the taken part and one partly off the plate are named (to be placed again); a held piece on the metal that is there, and a protected green-line piece, are not
//   O2  a sheet whose held pieces all stand on good metal names none (one check, no piece moved)
//   O3  placed again: solving the job without the named pieces seats them on the metal that is there, and the result passes the solver's check (no removed metal)
//   node tests/charm-nest/off-metal.cjs
'use strict';
const assert = require('node:assert/strict');
const R = require('../../charm-nest-rose'), S = require('../../charm-nest-solver'), NP = require('../../charm-nest-nest-plan.js');
let failed = 0;
const ok = (name, cond, detail) => { console.log((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail))); if (!cond) failed++; };
const piece = (id, w, h) => ({ id, w: w * 4, h: h * 4, scale: 4, bits: new Uint8Array(w * h * 16).fill(1), areaPt2: w * h, order: id, orderDate: 10 });
const plan = R.plan([{ id: 'cut', paths: [[[0, 0], [20, 0], [20, 40], [0, 40]]] }], 60, 40, null, 0.2);
const remnant = plan.profile;
const pieces = [piece('orca', 6, 6), piece('good', 6, 6), piece('edge', 6, 6), piece('prot', 6, 6), piece('new', 5, 5)];
const at = (id, x, y) => ({ id, cxPt: x, cyPt: y, angle: 0, scale: 1 });
const base = { sheet: { wPt: 60, hPt: 40, insetPt: 0, remnant }, pieces, angles: [0, 90], fineRes: 2, coarseRes: 0.5, maxFill: 0.9, timeBudgetMs: 400, maxTrials: 50, clearancePt: 0, seed: 3 };

(async () => {
  /* O1 */
  const held = [at('orca', 8, 34), at('good', 40, 20), at('edge', 58.5, 10)];
  const protPl = at('prot', 8, 8);
  const job = Object.assign({}, base, { lockedPlacements: held.concat([protPl]), protectedRose: { profile: remnant, placements: [protPl] } });
  const off = NP.offMetalIds(job, S, { res: 6 });
  ok('O1 the piece on the taken part and the one off the plate are named', off.includes('orca') && off.includes('edge'), off);
  ok('O1 the piece on good metal and the protected green-line piece are not', !off.includes('good') && !off.includes('prot'), off);
  /* O2 */
  const fine = Object.assign({}, base, { lockedPlacements: [at('good', 40, 20), at('edge', 50, 10)] });
  ok('O2 all held pieces on good metal: none named', NP.offMetalIds(fine, S, { res: 6 }).length === 0, NP.offMetalIds(fine, S, { res: 6 }));
  /* O3 */
  const kept = held.filter(p => !off.includes(String(p.id)));
  const again = Object.assign({}, base, { pieces: pieces.filter(p => p.id !== 'prot'), lockedPlacements: kept });
  const result = await S.solve(again, {});
  const v = S.verify(again, result.placements, 6);
  const orca = result.placements.find(p => p.id === 'orca');
  ok('O3 placed again: the orca is seated on the metal that is there (right of the taken part)', !!orca && orca.cxPt > 20, orca);
  ok('O3 the new layout covers no removed metal and nothing off the plate', v.removedPx === 0 && v.outsidePx === 0, { removedPx: v.removedPx, outsidePx: v.outsidePx });
  ok('O3 the piece that stood on good metal did not move', JSON.stringify(result.placements.find(p => p.id === 'good')) === JSON.stringify(at('good', 40, 20)), result.placements.find(p => p.id === 'good'));
  console.log(failed ? `${failed} FAILED` : 'all passed');
  process.exit(failed ? 1 : 0);
})().catch(e => { console.error(e); process.exit(1); });
