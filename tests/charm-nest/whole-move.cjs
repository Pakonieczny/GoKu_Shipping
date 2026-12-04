// WHOLEMOVE (Paul, 4 Dec 2026, order 4262023870: its custom unicorn did not fit on SS Set-3 Sheet 1 and went on to SS Draft 25 alone, its other three pieces left behind):
// "any order whether it's Custom or not that if it has several pieces on it and not all of those pieces fit on a given sheet then all of those pieces for a given order need to be put on
// the next sheet in line". The cause: the cloud's NODROP (a sheet in a set keeps its layout exactly) turned away the piece that came and cleared the order's saved pieces the pick had
// lifted with it. Offline, pure functions and the sources:
//   W1  turnedAwayMates: the saved pieces of the turned-away piece's order leave with it (placements, rejects, nestInitial); the other orders stay where they are
//   W2  custom or not: a custom order's saved pieces leave the same way
//   W3  the exceptions every lift has: a piece a person pinned and a protected Rose Gold piece stay; a pin the sheet made to hold its saved layout (arrivalPin) does not keep a piece
//   W4  an order bigger than one sheet is not lifted (its chunks fill sheets one after another); the last pieces of a sheet are not lifted; nothing turned away: nothing lifted
//   W5  the cloud's nest (NODROP) runs it with the pick's own rules, and its result names them (ordersWhole.wholeMates: they fitted, they are no "no room")
//   W6  a Charm Editor change that fits nowhere on the sheet takes the order's other pieces with it
//   W7  the gather puts a split custom order back together (it no longer skips custom pieces); a piece a person pinned still keeps its order as it is
//   node tests/charm-nest/whole-move.cjs
'use strict';
const fs = require('fs'), path = require('path');
const NP = require('../../charm-nest-nest-plan.js'), Place = require('../../charm-nest-place.js');
let failed = 0;
const ok = (name, cond, detail) => { console.log((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail).slice(0, 1200))); if (!cond) failed++; };
const O = '4262023870', X = '4250000001', Y = '4250000002';
const ch = (id, order, extra) => Object.assign({ id, poolId: `${order}_5326475307_${id}`, order, areaPt2: 300, widthPt: 20, heightPt: 20 }, extra || {});
const at = id => ({ id, cxPt: 10, cyPt: 10, angle: 0, scale: 0.971 });
const env = { usableArea: () => 10000, inflatedArea: c => +c.areaPt2 || 0, settings: { maxFill: 0.8 } };
function sheet(charms, savedIds, turned, extra) {
  const placements = savedIds.map(at);
  return Object.assign({ metal: 'silver', charms, placements, rejects: turned.slice(), nestInitial: placements.map(p => Object.assign({}, p)), appendOnly: true }, extra || {});
}
const ids = a => a.map(p => (typeof p === 'string' ? p : p.id)).sort();

/* W1 */
{
  const charms = [ch('uni', O), ch('ele', O), ch('cre', O), ch('cal', O), ch('x1', X), ch('y1', Y)];
  const byId = new Map(charms.map(c => [c.id, c])), sh = sheet(charms, ['ele', 'cre', 'cal', 'x1', 'y1'], ['uni']), said = [];
  const m = NP.turnedAwayMates(sh, byId, ['uni'], Object.assign({ agent: (a, b, t) => said.push(t) }, env));
  ok('W1 the order\'s three saved pieces leave with the unicorn', JSON.stringify(ids(m)) === JSON.stringify(['cal', 'cre', 'ele']), ids(m));
  ok('W1 the sheet keeps the other orders where they are', JSON.stringify(ids(sh.placements)) === JSON.stringify(['x1', 'y1']), ids(sh.placements));
  ok('W1 all four pieces of the order are turned away together (they go on as one)', JSON.stringify(ids(sh.rejects)) === JSON.stringify(['cal', 'cre', 'ele', 'uni']), sh.rejects);
  ok('W1 the saved layout the check holds no longer lists them', JSON.stringify(ids(sh.nestInitial)) === JSON.stringify(['x1', 'y1']), ids(sh.nestInitial));
  ok('W1 it says so', said.length === 1 && /3 saved piece\(s\) of 1 order/.test(said[0]), said);
}
/* W2 */
{
  const charms = [ch('uni', O, { custom: true, frozen: true }), ch('ele', O, { custom: true }), ch('x1', X)];
  const byId = new Map(charms.map(c => [c.id, c])), sh = sheet(charms, ['ele', 'x1'], ['uni']);
  const m = NP.turnedAwayMates(sh, byId, ['uni'], env);
  ok('W2 custom or not: the custom order\'s saved piece leaves with it', JSON.stringify(ids(m)) === '["ele"]' && JSON.stringify(ids(sh.rejects)) === '["ele","uni"]', { m: ids(m), rejects: sh.rejects });
}
/* W3 */
{
  const charms = [ch('uni', O), ch('pin', O, { pinned: { cxPt: 1 } }), ch('arr', O, { pinned: { cxPt: 1 }, arrivalPin: true }), ch('prot', O), ch('x1', X)];
  const byId = new Map(charms.map(c => [c.id, c])), sh = sheet(charms, ['pin', 'arr', 'prot', 'x1'], ['uni'], { roseProtected: { placements: [{ id: 'prot' }] } });
  const m = NP.turnedAwayMates(sh, byId, ['uni'], env);
  ok('W3 a piece a person pinned and a protected Rose Gold piece stay; an arrival pin does not keep one', JSON.stringify(ids(m)) === '["arr"]', ids(m));
}
/* W4 */
{
  const big = [ch('uni', O, { areaPt2: 6000 }), ch('ele', O, { areaPt2: 2000 }), ch('x1', X)];
  let byId = new Map(big.map(c => [c.id, c])), sh = sheet(big, ['ele', 'x1'], ['uni']);
  ok('W4 an order bigger than one sheet is not lifted', NP.turnedAwayMates(sh, byId, ['uni'], env).length === 0 && sh.placements.length === 2);
  const only = [ch('uni', O), ch('ele', O), ch('cre', O)];
  byId = new Map(only.map(c => [c.id, c])); sh = sheet(only, ['ele', 'cre'], ['uni']);
  ok('W4 the last pieces of a sheet are not lifted', NP.turnedAwayMates(sh, byId, ['uni'], env).length === 0 && sh.placements.length === 2);
  const charms = [ch('uni', O), ch('ele', O), ch('x1', X)]; byId = new Map(charms.map(c => [c.id, c])); sh = sheet(charms, ['ele', 'x1'], []);
  ok('W4 nothing turned away: nothing lifted', NP.turnedAwayMates(sh, byId, [], env).length === 0 && sh.placements.length === 2);
  const one = [ch('x2', X), ch('ele', O), ch('y1', Y)]; byId = new Map(one.map(c => [c.id, c])); sh = sheet(one, ['ele', 'y1'], ['x2']);
  ok('W4 a single-piece order turned away lifts nothing of other orders', NP.turnedAwayMates(sh, byId, ['x2'], env).length === 0 && sh.placements.length === 2);
}
/* W5 */
{
  const slot = fs.readFileSync(path.join(__dirname, '../../netlify/functions/_charmNestNestSlot.js'), 'utf8');
  const nd = slot.slice(slot.indexOf('let noDropKept = false;'), slot.indexOf('// the check (the solver'));
  ok('W5 the NODROP branch lifts the turned-away orders\' saved pieces after it holds the layout', /whole\.behind = \[\];[\s\S]*whole\.wholeMates = NestPlan\.turnedAwayMates\(sh, byId, arriving, wholeEnv\);/.test(nd));
  ok('W5 with the pick\'s own rules (the same env as keepOrdersWhole)', /const whole = NestPlan\.keepOrdersWhole\(sh, turn, new Set\(pick\.pocketFilled \|\| \[\]\), wholeEnv\);/.test(slot) && /const wholeEnv = \{ groupOf: Nest\.groupOf, Orders: O, usableArea: \(\) => num\(meta\.usablePt2\)/.test(slot));
  ok('W5 the result names them as fitted (ordersWhole.wholeMates)', /wholeMates: whole\.wholeMates\.map\(p => String\(p\.id\)\)/.test(slot));
}
/* W6 */
{
  const fin = fs.readFileSync(path.join(__dirname, '../../netlify/functions/_charmNestFinish.js'), 'utf8');
  const seat = fin.slice(fin.indexOf('async function seatChanged('), fin.indexOf('async function moveOn('));
  ok('W6 a Charm Editor line that fits nowhere takes its order\'s other placed pieces with it', /const mates = view\.charms\.filter\(c => c && !c\.excluded && lineOf\(c\) !== lineKey && orderOfC\(c\) === rid && poseOf\.has/.test(seat) && /const ids = all\.concat\(mates\)\.map/.test(seat) && /off\.push\(\.\.\.ids\)/.test(seat));
  ok('W6 a protected green-line piece or one a person pinned stays', /!prot\.has\(String\(c\.id\)\) && !\(c\.pinned && !c\.arrivalPin\)/.test(seat));
  ok('W6 a line that already left with its order is not seated again', /if \(!all\.length\) continue;/.test(seat));
}
/* W7 */
{
  const rec = (id, charms, page) => ({ id, runId: 'r1', metal: 'silver', page, charms, poolIds: charms.map(c => c.poolId), placements: charms.map(c => at(c.id)), status: 'nested' });
  const a = rec('d-a', [ch('ele', O, { custom: true }), ch('x1', X)], 1), b = rec('d-b', [ch('uni', O, { custom: true }), ch('y1', Y)], 2);
  const plan = Place.gatherPlanRec([a, b], [], { runId: 'r1' }, { now: Date.now() });
  ok('W7 a custom order split over two sheets is gathered', plan.length === 1 && plan[0].orderId === O && plan[0].sources.length === 2, plan);
  const p2 = rec('d-c', [ch('ele', O, { pinned: { cxPt: 1 } }), ch('x1', X)], 1);
  ok('W7 a piece a person pinned still keeps its order as it is', Place.gatherPlanRec([p2, b], [], { runId: 'r1' }, { now: Date.now() }).length === 0);
}
console.log(failed ? `${failed} FAILED` : 'all passed');
process.exit(failed ? 1 : 0);
