// EARUNDO (Paul, 2 Dec 2026, order 4260276309: "do it yourself and then undo that to make sure the whole process works forward and backwards"). Live: the right earring edited, saved and its
// picture sent to the cloud; the page opened again; the edit undone and saved: its record and stamp were back to none, but its thumbnail kept the edited picture everywhere. Two causes in
// charm-nest-made-thumb.js: an earring has no engraving job, so "no job" read as "not plain" and the cloud's picture won (plainNow); and a page that first saw the piece after the edit never
// sent the clear (the sweep's first look skipped a piece with no picture of its own). Offline, the module in node with a stand-in page:
//   U1  an earring with no edit, its cloud picture still there: not shown (forPiece null: its plain drawing is drawn instead)
//   U2  a page opened after the edit, the undo saved here (changed 'art'): the cloud's picture is cleared (madeThumbPut clear)
//   U3  unchanged: a necklace with no job on this page keeps its cloud picture (it may hold words this page does not know); an earring still edited keeps its picture
//   node tests/charm-nest/ear-undo-thumb.cjs
'use strict';
const path = require('path');
let failed = 0;
const ok = (name, cond, detail) => { console.log((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail))); if (!cond) failed++; };
const MT = require(path.join(__dirname, '../../charm-nest-made-thumb.js'));
const R = '4260276309_5330004156_2', N = '4260000001_5300000001_1', E = '4260276309_5330004156_1';
const made = { url: 'https://example.invalid/made.png', sig: 'old', faces: ['front'], v: 9, dev: 'otherdev', at: 1 };
const rows = {
  [R]: { poolId: R, side: 'R', state: 'nested', artEdit: { front: null }, made },
  [N]: { poolId: N, state: 'nested', made },
  [E]: { poolId: E, side: 'L', state: 'nested', artEdit: { front: 1796264937792 }, made }
};
const charms = { [R]: { hash: 'h', members: [{}], artEdit: {} }, [N]: { hash: 'n', members: [{}], artEdit: {} }, [E]: { hash: 'e', members: [{}], artEdit: { front: { added: [{ id: 'x' }], at: 5 } } } };
const calls = [];
MT.setHost({ api: async (fn, body) => { calls.push(body); return { ok: true, made: null }; }, who: () => 'Test', poolRows: id => (rows[id] ? [rows[id]] : []), charmOf: id => charms[id] || null, pieceIndex: () => new Map(), refresh: () => {}, busy: () => {}, keepMade: () => {}, poolIdsOf: r => r.poolIds || [] });

(async () => {
  ok('U1 an earring with no edit: its old cloud picture is not shown', MT.forPiece(R) === null, MT.forPiece(R));
  ok('U3 a necklace with no job on this page keeps its cloud picture', !!MT.forPiece(N) && MT.forPiece(N).local === false);
  MT.changed('art', [R]);
  await new Promise(r => setTimeout(r, 2500));
  const clear = calls.find(b => b.op === 'madeThumbPut' && b.poolId === R && b.clear === true);
  ok('U2 the undo saved on a page opened after the edit clears the cloud picture', !!clear, calls);
  ok('U3 nothing is sent for the other pieces', !calls.some(b => b.poolId !== R), calls);
  console.log(failed ? `${failed} FAILED` : 'all passed');
  process.exit(failed ? 1 : 0);
})();
