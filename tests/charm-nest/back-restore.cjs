// RESTORE (Paul, 4 Dec 2026, order 4248686254 BEADY BUTTON: "Yes, restore it"). Offline: the real charmNestLibrary handler over the in-memory Firestore (bridge-server.cjs).
//   R1  a withdrawn approval is put back as it was: valid again, on its sheet's list of backs, who restored it and the withdrawal it undid kept, one timeline line
//   R2  a second restore is refused (it is not withdrawn any more); nothing doubles on the sheet
//   R3  refused, nothing written: no `by`; a record never withdrawn; a sheet that no longer holds the piece
//   R4  a new approval after the restore is still taken (backPut)
'use strict';
const assert = require('assert/strict');
const { start } = require('./bridge-server.cjs');
const results = [];
const t = async (name, fn) => { try { await fn(); results.push([name, null]); console.log('  ok  ' + name); } catch (e) { results.push([name, e]); console.log('  FAIL ' + name + '\n      ' + String(e && e.stack || e).split('\n').slice(0, 3).join('\n      ')); } };
const NOW = Date.now(), RID = '4248686254', TID = '5311706707', P = `${RID}_${TID}_1`, P2 = `${RID}_${TID}_2`, SHEET = 'd-restore-1';
const back = (o = {}) => Object.assign({ poolId: P, sheetId: SHEET, order: RID, transactionId: TID, sku: 'MINI_0001', copy: 1, text: 'My wee button', lines: ['My wee button'], approvedAt: NOW, approvedBy: 'Michelle_R', outputs: { ai: { path: 'charmnest/backs/x.ai' } } }, o);
(async () => {
  const srv = await start(); const st = srv.st; st.atomic = true;
  st.put('Charm_Nest_Sheets', SHEET, { id: SHEET, metal: 'gold', sheetIndex: 1, page: 1, day: '2026-11-27', status: 'written', folder: SHEET, fileBase: SHEET, poolIds: [P, P2], orders: [RID], charmCount: 2, placedCount: 2, backPool: [] });
  for (const id of [P, P2]) st.put('Charm_Pool', id, { poolId: id, orderId: RID, transactionId: TID, lineKey: `${RID}_${TID}`, sku: 'MINI_0001', material: 'gold', copy: 1, quantity: 1, state: 'written', sheetId: SHEET });
  const call = async body => { const r = await fetch(`${srv.sorterOrigin}/.netlify/functions/charmNestLibrary`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) }); return { status: r.status, body: await r.json() }; };
  const doc = id => st.doc('Charm_Pool_Back', id), sheet = () => st.doc('Charm_Nest_Sheets', SHEET);
  try {
    let r = await call({ op: 'backPut', backs: [back(), back({ poolId: P2, text: 'Two' })] }); assert.equal(r.status, 200, JSON.stringify(r.body));
    r = await call({ op: 'backInvalidate', poolIds: [P], expectedApprovedAt: { [P]: doc(P).approvedAt }, by: 'Ana_M', why: "This charm's back changed since the words were approved — fit the words again" }); assert.equal(r.status, 200);
    assert.equal(doc(P).invalidated, true); assert.equal(sheet().backPool.filter(b => b.poolId === P).length, 0);
    await t('R1 a withdrawn approval is put back as it was, on its sheet, with who restored it', async () => {
      const r = await call({ op: 'backRestore', poolId: P, by: 'Paul' }); assert.equal(r.status, 200, JSON.stringify(r.body)); assert.equal(r.body.ok, true);
      const d = doc(P); assert.equal(d.invalidated, false); assert.equal(d.invalidatedAt, null); assert.equal(d.restoredBy, 'Paul'); assert.equal(d.approvedBy, 'Michelle_R'); assert.equal(d.approvedAt, NOW); assert.equal(d.text, 'My wee button');
      assert.equal(d.invalidatedWas.by, 'Ana_M'); assert.match(d.invalidatedWas.why, /changed since/);
      const on = sheet().backPool.filter(b => b.poolId === P); assert.equal(on.length, 1); assert.equal(on[0].approvedAt, NOW); assert.equal(on[0].outputs.ai.path, 'charmnest/backs/x.ai'); assert.equal(on[0].invalidated, false);
      assert.equal(sheet().backPool.filter(b => b.poolId === P2).length, 1, 'the other back is untouched');
      const e = st.list('Order_Timeline').filter(x => x.orderId === RID && /restored/.test(x.text || '')); assert.equal(e.length, 1); assert.match(e[0].text, /Michelle_R/);
      const g = (await call({ op: 'getSheet', id: SHEET })).body.sheet; assert.equal(g.backPool.filter(b => b.poolId === P).length, 1, 'getSheet serves it (whole record, valid)');
    });
    await t('R2 a second restore is refused; nothing doubles', async () => {
      const r = await call({ op: 'backRestore', poolId: P, by: 'Paul' }); assert.equal(r.status, 409, JSON.stringify(r.body)); assert.equal(sheet().backPool.filter(b => b.poolId === P).length, 1);
    });
    await t('R3 refused with nothing written: no by; never withdrawn; sheet no longer holds the piece', async () => {
      const before = JSON.stringify([doc(P), doc(P2), sheet()]);
      assert.equal((await call({ op: 'backRestore', poolId: P })).status, 400);
      assert.equal((await call({ op: 'backRestore', poolId: P2, by: 'Paul' })).status, 409);
      await call({ op: 'backInvalidate', poolIds: [P2], expectedApprovedAt: { [P2]: doc(P2).approvedAt }, by: 'Ana_M' }); const s = sheet(); st.put('Charm_Nest_Sheets', SHEET, Object.assign({}, s, { poolIds: [P] }));
      const mid = JSON.stringify([doc(P), doc(P2), sheet()]);
      const r = await call({ op: 'backRestore', poolId: P2, by: 'Paul' }); assert.equal(r.status, 409, JSON.stringify(r.body)); assert.match(r.body.error, /no longer holds/);
      assert.equal(JSON.stringify([doc(P), doc(P2), sheet()]), mid); void before;
    });
    await t('R4 a new approval after the restore is still taken', async () => {
      const r = await call({ op: 'backPut', backs: [back({ text: 'My new button', approvedAt: NOW + 5000, approvedBy: 'Paul' })] }); assert.equal(r.status, 200, JSON.stringify(r.body)); assert.equal(r.body.written, 1);
      assert.equal(doc(P).text, 'My new button'); assert.equal(sheet().backPool.filter(b => b.poolId === P).length, 1); assert.equal(sheet().backPool.find(b => b.poolId === P).text, 'My new button');
    });
  } finally { await srv.close?.(); }
  const bad = results.filter(x => x[1]); console.log(bad.length ? `${bad.length} FAILED` : `all ${results.length} passed`); process.exit(bad.length ? 1 : 0);
})().catch(e => { console.error(e); process.exit(1); });
