// NOTIE (5 Dec 2026, SS Draft 26 at 23 %): a Sterling Silver draft tied to four Gold Filled sheets by orders moved on to them refused every order, silver-only ones too, and 198 lines
// waited for it "to fill" while it could take nothing. An order that adds no tie goes on the sheet still filling; one that would add a tie goes on the next draft, never held (NEXTDRAFT).
//   node tests/charm-nest/pair-notie.cjs
'use strict';
const fs = require('fs'), path = require('path');
const Place = require('../../charm-nest-place.js');
let failed = 0; const ok = (n, c, d) => { console.log((c ? 'OK   ' : 'FAIL ') + n + (c || d === undefined ? '' : ' :: ' + JSON.stringify(d).slice(0, 400))); if (!c) failed++; };
const T0 = Date.UTC(2026, 11, 5, 20, 0, 0), RID = 'R';
const ch = (id, order) => ({ id, poolId: id, order, widthPt: 20, heightPt: 20, areaPt2: 300 });
const sheet = (id, metal, page, orders, extra = {}) => Object.assign({ id, metal, runId: RID, page, draft: true, setId: null, status: 'complete', layoutRev: 3, contentRev: 3, cardStartedAt: T0 - 86400000 + page,
  charms: orders.map((o, i) => ch(`${id}-${i}`, o)), placements: orders.map((o, i) => ({ id: `${id}-${i}`, x: i * 22, y: 0 })), poolIds: orders.map((o, i) => `${id}-${i}`), orders }, extra);
// SS Draft 26: eleven orders, four of them also on four different Gold Filled sheets (one in a set)
const records = [
  sheet('gf-a', 'gold', 10, ['o1', 'g1']), sheet('gf-b', 'gold', 11, ['o2', 'g2']), sheet('gf-c', 'gold', 12, ['o3', 'g3']),
  sheet('gf-set', 'gold', 9, ['o4', 'g4'], { draft: false, setId: 'set-1' }),
  sheet('ss-26', 'silver', 26, ['o1', 'o2', 'o3', 'o4', 's1', 's2', 's3', 's4', 's5', 's6', 's7']),
];
const lines = {
  'n1_1': { orderId: 'n1', material: 'silver', state: 'waiting', poolIds: ['n1-p'], wait: { kind: 'pair', material: 'silver', sheetId: 'ss-26', page: 26, at: T0 } },
  'm1_1': { orderId: 'm1', material: 'silver', state: 'waiting', poolIds: ['m1-p'], wait: { kind: 'pair', material: 'silver', sheetId: 'ss-26', page: 26, at: T0 } },
  'm1_2': { orderId: 'm1', material: 'gold', state: 'pooled', poolIds: ['m1-g'] },   // (its Gold Filled line is still to come: it would tie SS Draft 26 to a fifth GF sheet)
};
const run = { runId: RID, lines };
const W = Place.recordHost({ run, records, sets: [{ setId: 'set-1', sheetIds: ['gf-set'], runId: RID }], now: T0 });
const R = W.rules, ss = W.views().find(v => v.sheetId === 'ss-26');
ok('1 · SS Draft 26 is the Sterling Silver sheet still filling', W.fillingPage('silver') === ss, W.fillingPage('silver') && W.fillingPage('silver').sheetId);
ok('2 · a silver-only order (no tie added) may go on it', R.pairFits(ss, ['n1'], run) === true);
ok('3 · an order whose Gold Filled line is still to come still may not (it would add a tie)', R.pairFits(ss, ['m1'], run) === false);
ok('4 · an order already on one of its GF partners adds no tie: it may go on', R.pairFits(ss, ['g1'], run) === true);
const d1 = R.chooseSheet({ metal: 'silver', rid: 'n1', run, list: [ch('n1-p', 'n1')], info: null, matePages: [], byMetalSize: 1 });
ok('6 · the silver-only line is placed on SS Draft 26, not left waiting', !d1.wait && d1.page === ss, { wait: !!d1.wait, page: d1.page && (d1.page.sheetId || 'new') });
const d2 = R.chooseSheet({ metal: 'silver', rid: 'm1', run, list: [ch('m1-p', 'm1')], info: null, matePages: [], byMetalSize: 1 });
ok('7 · NEXTDRAFT: the line that would add a tie is not held: it goes on the next SS draft (a new one), never on SS Draft 26', !d2.wait && !!d2.page && d2.page !== ss && d2.page.metal === 'silver', { wait: d2.wait && d2.wait.kind, page: d2.page && (d2.page.sheetId || 'new') });
const unit = fs.readFileSync(path.join(__dirname, '../../netlify/functions/_charmNestPlaceUnit.js'), 'utf8');
ok('8 · NEXTDRAFT: the cloud lets every waiting "pair" line go on now', /else due = true;\s+\/\/ \(NEXTDRAFT/.test(unit));
const bridge = fs.readFileSync(path.join(__dirname, '../../charm-nest-bridge.js'), 'utf8');
ok('9 · the page does the same (pairResume)', /return true;\s+\/\/ \(NEXTDRAFT/.test(bridge));
console.log(failed ? `FAIL pair-notie (${failed})` : 'PASS pair-notie'); process.exit(failed ? 1 : 0);
