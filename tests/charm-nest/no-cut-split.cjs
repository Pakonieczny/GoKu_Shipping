// NOCUTSPLIT (Paul, 4 Dec 2026: "a cut sheet should never be able to split an order. This should not be allowed."). Order 4251306418: its silver piece on SS Sheet 1 (Nov 27 Set-1), its Rose Gold
// piece (a custom design, made three days later) on RG Draft 13, outside that set; the set was approved by its Override and cut on Dec 3, so the order was split for good, and RG Draft 13 then
// waited for "SS Sheet 1, which is in no set yet: it joins their set once it forms", a set that could never take it.
//   C1  the guard (_charmNestSplitGuard.js orderSplit): a piece on a sheet outside the set that is not cut, a piece on hold, a piece waiting and a line with no piece yet each split the order;
//       pieces on the set's own sheets, a piece cut already elsewhere, a known green-line split across two sets, and a piece taken off for a cancel / made up again / of a run given up do not
//   C2  its words name the order, the piece and where it is, and the way out
//   C3  check(): reads the order's pieces and the order check's blocks on no sheet, leaves out a cancelled order and a sheet cut already; the set of 4251306418 as it stood on Dec 3 is refused
//   C4  both presses that send sheets to the laser ask it: approveGate before its other set rules, and the owner's Override (its look says it, its press refuses it)
//   C5  the rule (charm-nest-shared-orders.js greenHomes o.gone): a partner the laser cut is a known split that holds the green-line sheet nowhere; without o.gone nothing changes
//   C7  the window after the Override (charm-nest-readiness.js overrideSplit): a piece of its order that lands outside its set takes the Override's approval back
//   C6  the assembly (charm-nest-assembly-core.js greenHomesOf): a cut partner in a committed set no longer holds a full Rose Gold sheet the person said yes to: it joins the open set
//   node tests/charm-nest/no-cut-split.cjs
'use strict';
const fs = require('fs'), path = require('path');
const root = path.join(__dirname, '../..');
let failed = 0;
const ok = (name, cond, detail) => { console.log((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail))); if (!cond) failed++; };
const G = require(path.join(root, 'netlify/functions/_charmNestSplitGuard.js'));

(async () => {
  /* C1 */
  const members = new Set(['ss1', 'gf1']);
  const pools = [{ poolId: '9_1_1', sku: 'MEMORIAL_0437', material: 'silver' }, { poolId: '9_2_1', sku: 'MEMORIAL_0437', material: 'rose' }];
  const split = (placement, lines, pl) => G.orderSplit(placement, pl || pools, lines || [], members);
  ok('C1 the Rose Gold piece on RG Draft 13 (not in the set, not cut) splits the order', split({ '9_1_1': { state: 'sheet', sheetId: 'ss1' }, '9_2_1': { state: 'sheet', sheetId: 'rg13', sheetLabel: 'RG Draft 13', cut: false } }).length === 1);
  const ss = { '9_1_1': { state: 'sheet', sheetId: 'ss1' } };
  ok('C1 a piece on hold (the order check: on no sheet) splits it', split(ss, [{ poolId: '9_2_1', key: 'held', why: 'on hold' }])[0].state === 'held');
  ok('C1 a piece waiting to be placed splits it', split(ss, [{ poolId: '9_2_1', key: 'pooled' }])[0].state === 'waiting');
  const awaited = split(ss, [{ lineKey: '9_2', key: 'unmatchedSku', label: 'MEMORIAL_0437', why: 'needs an option mapped' }], [pools[0]]);
  ok('C1 a line with no piece yet (its custom design awaited, Nov 27) splits it', awaited.length === 1 && awaited[0].state === 'notMade' && awaited[0].lineKey === '9_2', awaited);
  ok('C1 every piece on the set\'s own sheets: no split', split({ '9_1_1': { state: 'sheet', sheetId: 'ss1' }, '9_2_1': { state: 'sheet', sheetId: 'gf1' } }).length === 0);
  ok('C1 a piece cut already on another sheet: no split (that cut split it; the rest go together)', split({ '9_1_1': { state: 'sheet', sheetId: 'ss1' }, '9_2_1': { state: 'sheet', sheetId: 'old', cut: true } }).length === 0);
  const ks = (pl, metals) => G.orderSplit(pl, pools, [], members, { mySet: 'set-1', metals: new Map(metals || [['ss1', 'silver'], ['gf1', 'gold']]) });
  ok('C1 a KNOWN split (its Rose Gold piece on a Rose Gold sheet of ANOTHER set, the assembly\'s "ships in two parts"): no refusal, so the two sets never wait on each other', ks({ '9_1_1': { state: 'sheet', sheetId: 'ss1' }, '9_2_1': { state: 'sheet', sheetId: 'rg9', setId: 'set-2', metal: 'rose', cut: false } }).length === 0);
  ok('C1 the same from the green side (this set\'s sheet is the Rose Gold one): no refusal', G.orderSplit({ '9_1_1': { state: 'sheet', sheetId: 'rg1' }, '9_2_1': { state: 'sheet', sheetId: 'ss9', setId: 'set-2', metal: 'silver' } }, pools, [], new Set(['rg1']), { mySet: 'set-1', metals: new Map([['rg1', 'rose']]) }).length === 0);
  ok('C1 a Rose Gold piece on a sheet in NO set is no known split (Dec 3, RG Draft 13): refused', ks({ '9_1_1': { state: 'sheet', sheetId: 'ss1' }, '9_2_1': { state: 'sheet', sheetId: 'rg13', setId: null, metal: 'rose' } }).length === 1);
  ok('C1 a Gold Filled / Sterling Silver split across two sets (the cardinal rule): refused', ks({ '9_1_1': { state: 'sheet', sheetId: 'ss1' }, '9_2_1': { state: 'sheet', sheetId: 'gf9', setId: 'set-2', metal: 'gold' } }).length === 1);
  ok('C1 a sheet in no set has no known split: a Rose Gold piece in a set elsewhere refuses it', G.orderSplit({ '9_1_1': { state: 'sheet', sheetId: 'ss1' }, '9_2_1': { state: 'sheet', sheetId: 'rg9', setId: 'set-2', metal: 'rose' } }, pools, [], members, { mySet: null }).length === 1);
  ok('C1 a piece taken off for a cancel, made up again or of a run given up: no split', ['removed', 'superseded', 'abandoned'].every(st => split({ '9_1_1': { state: 'sheet', sheetId: 'ss1' }, '9_2_1': { state: st } }).length === 0));
  ok('C1 a block the order check puts on a sheet is not read here (its sheet is read from the placement)', split(ss, [{ poolId: '9_2_1', key: 'otherSheetNotReady', sheetId: 'ss1' }, { poolId: '9_2_1', key: 'doubled', sheetIds: ['ss1'] }]).length === 0);
  ok('C1 no block and every piece placed in the set (a line completed by hand, nothing to cut): no split', split(ss, [], [pools[0]]).length === 0);

  /* C2 */
  const line = G.splitLine([{ orderId: '4251306418', pieces: [{ state: 'sheet', metal: 'rose', sku: 'MEMORIAL_0437', sheetLabel: 'RG Draft 13' }] }], 'Set-1');
  ok('C2 the words name the order, the piece, where it is and the way out', /Set-1 cannot be cut/.test(line) && /order 4251306418/.test(line) && /Rose Gold piece MEMORIAL_0437 is on RG Draft 13, which is not in Set-1/.test(line) && /never splits an order/.test(line), line);
  const twice = G.splitLine([{ orderId: '4257732707', pieces: [{ state: 'waiting', metal: 'rose', sku: 'SEATURTLE3' }, { state: 'waiting', metal: 'rose', sku: 'SEATURTLE3' }] }], 'Set-2');
  ok('C2 two copies of one line are said once, with how many', (twice.match(/SEATURTLE3/g) || []).length === 1 && /SEATURTLE3 is not on a sheet yet \(2 of them\)/.test(twice), twice);
  ok('C2 nothing to say: ""', G.splitLine([], 'Set-1') === '');

  /* C3 */
  const docs = { 'Charm_Nest_Cancelled/4299999999': { at: 1 }, 'Charm_Nest_Runs/run-1': { lines: {} } };
  const snap = (key) => ({ id: key.split('/')[1], exists: !!docs[key], data: () => docs[key] });
  const col = name => ({ doc: id => ({ key: name + '/' + id, get: async () => snap(name + '/' + id) }) });
  const db = { getAll: async (...refs) => refs.filter(r => r && r.key).map(r => snap(r.key)) };
  let asked = null;
  const guard = G.create({ db, col, str: (v, n) => String(v == null ? '' : v).slice(0, n || 9999), isId: x => /^[\w-]{3,80}$/.test(String(x || '')), CANCELLED: 'Charm_Nest_Cancelled',
    readOrderPieces: async (rd, ids) => { asked = ids.slice(); return { orders: { '4251306418': { pools: [{ poolId: '4251306418_5314686247_1', material: 'silver', sku: 'MEMORIAL_0437' }, { poolId: '4251306418_5314851454_1', material: 'rose', sku: 'MEMORIAL_0437' }],
      placement: { '4251306418_5314686247_1': { state: 'sheet', sheetId: 'd-55bbbbac3d0b1009', cut: false }, '4251306418_5314851454_1': { state: 'sheet', sheetId: 'd-ffa6646ce62d30ea', sheetLabel: 'RG Draft 13', cut: false } } } } }; } });
  const setOn3Dec = [{ id: 'd-55bbbbac3d0b1009', runId: 'run-1', poolIds: ['4251306418_5314686247_1', '4299999999_1_1'] }, { id: 'd-cut', runId: 'run-1', laserDoneAt: 5, poolIds: ['4200000000_1_1'] }];
  let offAsked = null;
  const r = await guard.check(setOn3Dec, { offSheet: async live => { offAsked = live.map(m => m.id); return new Map(); } });
  ok('C3 the Nov 27 set as it stood on Dec 3 is refused: order 4251306418, its Rose Gold piece on RG Draft 13', r.splits.length === 1 && r.splits[0].orderId === '4251306418' && r.splits[0].pieces[0].sheetLabel === 'RG Draft 13', r);
  ok('C3 a cancelled order and the orders of a sheet cut already are not read', JSON.stringify(asked) === JSON.stringify(['4251306418']), asked);
  ok('C3 the order check is asked for the set\'s live sheets', JSON.stringify(offAsked) === JSON.stringify(['d-55bbbbac3d0b1009', 'd-cut']), offAsked);
  const held = await guard.check([setOn3Dec[0]], { offSheet: async () => new Map([['4251306418', [{ lineKey: '4251306418_5314851454', key: 'unmatchedSku', why: 'custom design awaited' }]]]) });
  ok('C3 the order check\'s block on no sheet is read with the placement', held.splits.length === 1 && held.splits[0].pieces.some(x => x.state === 'notMade'), held);
  ok('C3 a set whose sheets are all cut asks nothing', (await guard.check([{ id: 'x', laserDoneAt: 9, poolIds: ['1_1_1'] }], {})).checked === 0);

  /* C4 */
  const lib = fs.readFileSync(path.join(root, 'netlify/functions/charmNestLibrary.js'), 'utf8');
  const gate = lib.slice(lib.indexOf('async function approveGate('), lib.indexOf('/* ── Adding a sheet to, and taking a sheet out of, a set that is already committed'));
  ok('C4 approveGate asks the guard before its other set rules', gate.indexOf('cutSplitRefusal(') > 0 && gate.indexOf('cutSplitRefusal(') < gate.indexOf('setGatesFor('));
  ok('C4 at approval only pieces on other sheets are read (its readiness seal already turns away a piece on no sheet); the Override reads both', /cutSplitRefusal\(\[\.\.\.setIds\], loose, \{ onSheetsOnly: true \}\)/.test(gate) && /offSheet: opt\.onSheetsOnly \? null : offSheetBlocks/.test(lib));
  ok('C4 the guard\'s refusal is a 409 "orderSplit" with the orders', /refused: "orderSplit"/.test(lib) && /splits: r\.splits/.test(lib));
  const ov = fs.readFileSync(path.join(root, 'netlify/functions/_charmNestSetOverride.js'), 'utf8');
  const press = ov.slice(ov.indexOf('async function setOverride(b)'), ov.indexOf('const res = await db.runTransaction', ov.indexOf('async function setOverride(b)')));
  ok('C4 the Override press refuses a set whose cut would split an order, before it writes anything', /cutSplitRefusal\(\[setId\], \[\]\)/.test(press) && /if \(split\) return split/.test(press));
  ok('C4 the Override\'s look says it before the password', /r\.split = \{ line: split\.error/.test(ov));
  ok('C4 the library hands the guard to the Override', /ops: \(\) => OPS, cutSplitRefusal \}/.test(lib));
  const page = fs.readFileSync(path.join(root, 'charm-nest-set-override.js'), 'utf8');
  ok('C4 the Override dialog lists it and greys "Approve for laser cutting anyway"', /It would split an order, so it cannot be cut/.test(page) && /b\.disabled = no/.test(page));

  /* C5 */
  const SO = require(path.join(root, 'charm-nest-shared-orders.js')).core;
  const sheets = [{ id: 'rg13', setId: null, pieces: [{ orderId: '4251306418', key: '4251306418_5314851454_1' }] }, { id: 'ss1', setId: 'set-nov27', pieces: [{ orderId: '4251306418', key: '4251306418_5314686247_1' }] }];
  const green = s => s.id === 'rg13';
  const before = SO.greenHomes(sheets, { green }).get('rg13'), after = SO.greenHomes(sheets, { green, gone: s => s.id === 'ss1' }).get('rg13');
  ok('C5 without o.gone the cut partner still counts (nothing else changes)', before.partners.includes('ss1'));
  ok('C5 with o.gone: no partner holds it, no home is made up, the order is a known split', after.partners.length === 0 && after.home === null && after.split.length === 1 && after.split[0].sheet === 'ss1' && after.split[0].orders[0] === '4251306418', after);
  const inSame = SO.greenHomes([Object.assign({}, sheets[0], { setId: 'set-nov27' }), sheets[1]], { green, gone: () => true }).get('rg13');
  ok('C5 a cut partner in the green sheet\'s OWN set stays its partner', inSame.partners.includes('ss1') && inSame.home === 'set-nov27');

  /* C6 */
  const core = fs.readFileSync(path.join(root, 'charm-nest-assembly-core.js'), 'utf8');
  ok('C6 the assembly tells greenHomes which partners are gone: cut, or in a committed / completed set', /gone: n => \{ const p = W\.page\.get\(n\.id\); if \(!p\) return false; if \(\+p\.laserDoneAt > 0\) return true;/.test(core) && /SR\.exempt\(st\)\) \|\| \+st\.laserDoneAt > 0/.test(core));
  ok('C6 its note says the order ships in two parts, never "belongs to its set only" for a sheet in no set', /\(its other piece was cut already\)/.test(core));

  /* C7 */
  const RD = require(path.join(root, 'charm-nest-readiness.js'));
  const ovr = (blocks, extra) => Object.assign({ id: 'ss1', setId: 'set-1', metal: 'silver', orders: ['9'], poolIds: ['9_1_1'], laserOverride: { at: 5, by: 'Owner', setId: 'set-1' },
    orderReadiness: blocks === null ? undefined : { '9': blocks.length ? { ready: false, blocks } : { ready: true } } }, extra || {});
  ok('C7 an overridden sheet whose orders are all with its set keeps its Override', RD.completedBefore(ovr([])) === true);
  ok('C7 a piece of its order on NO sheet since the Override: the Override no longer counts (the set leaves Laser cutting)', RD.overrideSplit(ovr([{ key: 'pooled', poolId: '9_2_1', sheetId: null }])) === true && RD.completedBefore(ovr([{ key: 'pooled', poolId: '9_2_1', sheetId: null }])) === false);
  ok('C7 a piece on a sheet of ANOTHER set (no known split): the Override no longer counts', RD.completedBefore(ovr([{ key: 'otherSheetNotReady', poolId: '9_2_1', sheetId: 'gf9', setId: 'set-2', setIds: ['set-2'] }])) === false);
  ok('C7 a known green-line split, a piece on a sheet of its own set, a hold the Override released on a sheet, a piece listed twice: the Override stands',
    RD.completedBefore(ovr([{ key: 'otherSheetNotReady', poolId: '9_2_1', sheetId: 'rg9', setId: 'set-2', setIds: ['set-2'], green: true }])) === true
    && RD.completedBefore(ovr([{ key: 'otherSheetNotReady', poolId: '9_2_1', sheetId: 'gf1', setId: 'set-1', setIds: ['set-1'] }])) === true
    && RD.completedBefore(ovr([{ key: 'held', poolId: '9_2_1', sheetId: 'gf1', why: 'on hold' }])) === true
    && RD.completedBefore(ovr([{ key: 'doubled', poolId: '9_1_1', sheetId: 'ss1', sheetIds: ['ss1', 'gf1'] }])) === true);
  ok('C7 no order report yet: the Override stands; a sheet already cut is cut', RD.completedBefore(ovr(null)) === true && RD.completedBefore(ovr([{ key: 'pooled', sheetId: null }], { laserDoneAt: 9 })) === true);
  ok('C7 an Override for another set (the sheet moved) is no Override, as before', RD.completedBefore(ovr([], { setId: 'set-9' })) === false);
  ok('C7 the server checks the orders of an overridden sheet not yet cut (asks by cutBefore)', /const asking=\[\.\.\.new Set\(records\.filter\(s=>!Readiness\.cutBefore\(s\)\)/.test(lib));
  console.log(failed ? `${failed} FAILED` : 'all passed');
  process.exit(failed ? 1 : 0);
})().catch(e => { console.error(e); process.exit(1); });
