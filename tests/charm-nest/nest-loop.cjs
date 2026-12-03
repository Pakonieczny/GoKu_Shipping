// NESTLOOP (Paul, 2 Dec 2026, order 4260276309 SPORT JERSEY: "this order just keeps on saying updating. It's been like 10 minutes"). Live, read-only: its two earrings were placed on GF Draft 48 at
// 7:47 PM; at 8:24 PM all 13 charms of that draft were placed and its files written, yet its nestOwed mark of 8:20 PM stood (no nest clears it, by design: it is only the reason a nest was asked),
// the intake asked a new nest of every sheet still carrying it (a new layout each time: nested again and again), and the "Updating…" spinner read any mark younger than an hour as "placing".
//   N1  the nest's own rule (_charmNestNest.js owedNest): a draft whose every piece is placed owes no nest, whatever its nestOwed mark; one with a piece waiting does
//   N2  the intake asks a nest only by that rule (owesNestNow), never by the bare mark
//   N3  the spinner (charm-nest-1.html SHEETBUSY busyWhy): "placing" only while a piece waits (charms and placements, else the counts), none after a nest ended since the mark; "nesting" while one runs
//   node tests/charm-nest/nest-loop.cjs
'use strict';
const fs = require('fs'), path = require('path');
const root = path.join(__dirname, '../..');
let failed = 0;
const ok = (name, cond, detail) => { console.log((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail))); if (!cond) failed++; };
const N = require(path.join(root, 'netlify/functions/_charmNestNest.js'));
const now = 1796260971162, owed = 1796260801652;
const charms = ['a', 'b', 'c'].map(id => ({ id, poolId: '4260276309_5330004156_' + id }));
const draft = extra => Object.assign({ id: 'd-cb83b0a3ceab3db9', metal: 'gold', draft: true, page: 48, runId: 'run-x', nestOwed: owed, charms, placements: charms.map(c => ({ id: c.id })), rejects: [], poolIds: charms.map(c => c.poolId), dirty: false, filesOwed: null }, extra || {});

/* N1 */
ok('N1 every piece placed: no nest owed, the mark notwithstanding', N.owedNest(draft(), null, now).owed === false, N.owedNest(draft(), null, now));
ok('N1 a piece waiting: a nest is owed', N.owedNest(draft({ placements: [{ id: 'a' }, { id: 'b' }] }), null, now).owed === true);
ok('N1 a piece turned away (rejected): no nest owed', N.owedNest(draft({ placements: [{ id: 'a' }, { id: 'b' }], rejects: ['c'] }), null, now).owed === false);

/* N2 */
const src = fs.readFileSync(path.join(root, 'netlify/functions/_charmNestIntake.js'), 'utf8');
ok('N2 the intake never asks a nest by the bare nestOwed mark', !/s && s\.nestOwed && !s\.archived && !busySheet\(s\)/.test(src) && (src.match(/owesNestNow\(s, fr\)/g) || []).length === 2);
const I = require(path.join(root, 'netlify/functions/_charmNestIntake.js'));
ok('N2 the intake module still loads', typeof I.passIntake === 'function');

/* N3 */
const html = fs.readFileSync(path.join(root, 'charm-nest-1.html'), 'utf8'), i = html.indexOf('(function sheetBusy() {'), j = html.indexOf('const WORDS = { nesting:', i);
const busyWhy = new Function(html.slice(i + '(function sheetBusy() {'.length, j) + '\nreturn busyWhy;')();
const live = { nestOwed: owed, nestJob: { at: 1796260956080, status: 'queued' }, layoutRev: 15, previewRev: 15, updatedAt: now - 1000, charms, placements: charms.map(c => ({ id: c.id })), rejects: [] };
ok('N3 a nest running: "nesting"', busyWhy(live, now) === 'nesting');
ok('N3 GF Draft 48 at 8:24 PM (all placed, nest ended, files written): not busy', busyWhy(Object.assign({}, live, { nestJob: { at: 1796260956080, status: 'nested' } }), now) === '', busyWhy(Object.assign({}, live, { nestJob: { at: 1796260956080, status: 'nested' } }), now));
ok('N3 a piece still waiting: "placing"', busyWhy(Object.assign({}, live, { nestJob: { at: 1796260956080, status: 'nested' }, placements: [{ id: 'a' }] }), now) === 'placing');
ok('N3 the Library\'s slim record, all counted in: not busy', busyWhy({ nestOwed: now - 60000, charmCount: 13, placedCount: 13, updatedAt: now }, now) === '');
ok('N3 the slim record, 2 waiting: "placing"', busyWhy({ nestOwed: now - 60000, charmCount: 13, placedCount: 11, updatedAt: now }, now) === 'placing');
ok('N3 no counts, a nest ended after the mark: not busy', busyWhy({ nestOwed: now - 60000, nestJob: { at: now - 30000, status: 'nested' }, updatedAt: now }, now) === '');
ok('N3 no counts, no nest yet: "placing"', busyWhy({ nestOwed: now - 60000, updatedAt: now }, now) === 'placing');
ok('N3 files being written still says so', busyWhy({ filesOwed: now - 5000, updatedAt: now }, now) === 'writing files');

console.log(failed ? `${failed} FAILED` : 'all passed');
process.exit(failed ? 1 : 0);
