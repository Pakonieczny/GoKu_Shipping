/* ART EDIT (Paul, 27 Oct 2026): ONE piece's own artwork edit on the real sorter page (charm-nest-1.html with charm-nest-art-edit.js and the bridge), in headless Chromium against the
   in-memory stand-in of tests/charm-nest/bridge-server.cjs (the real charmNestLibrary handler). No live service, no credential.
     A  the page loads the module before the bridge and the bridge lends it the page's ways (setHost); nothing on the page errs
     B  A saved engraving belongs to artFront. The last approval stands until replaced (STANDS).
     C  Editing the cut triggers a placement check on the same sheet (CESAVE).
   PW_DIR=<dir with playwright-core> CHROMIUM=<chrome> node tests/charm-nest/art-edit-page.cjs        (skipped without a browser) */
'use strict';
const assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path');
const ROOT = path.join(__dirname, '..', '..');
let n = 0; const ok = (c, m) => { assert.ok(c, m); n++; };

(async () => {
  const pwDir = process.env.PW_DIR || '/opt/node-tools/node_modules';
  let chromium; try { ({ chromium } = require(path.join(pwDir, 'playwright-core'))); } catch (_) { console.log('art-edit-page: skipped (no playwright-core)'); return; }
  const chromePath = process.env.CHROMIUM || '/opt/pw-browsers/chromium-1243/chrome-linux64/chrome';
  if (!fs.existsSync(chromePath)) { console.log('art-edit-page: skipped (no chrome)'); return; }
  const { start } = require('./bridge-server.cjs');
  const srv = await start({ receipts: [] }), st = srv.st, browser = await chromium.launch({ executablePath: chromePath, args: ['--no-sandbox'] });
  try {
    const html = fs.readFileSync(path.join(ROOT, 'charm-nest-1.html'), 'utf8');
    ok(/<script src="charm-nest-art-edit\.js\?v=[^"]+"><\/script>/.test(html) && html.indexOf('charm-nest-art-edit.js') < html.indexOf('charm-nest-bridge.js?v='), 'A the page loads the module, with a cache token, before the bridge');
    const page = await browser.newPage(), errors = [];
    page.on('pageerror', e => errors.push(e.message));
    await page.goto(`${srv.sorterOrigin}/charm-nest-1.html`, { waitUntil: 'load' });
    await page.waitForFunction(() => window.CN && window.Engrave && window.Pool && CN.S.cloud.ok === true, null, { timeout: 60000 });
    const host = await page.evaluate(() => Object.keys(CharmNestArtEdit.host()).sort().join());
    ok(host === 'api,changed,charmOf,flag,freshRows,liveCharms,note,parsedOf,placed,rowOf,swap,who' && await page.evaluate(() => typeof Engrave.artChanged === 'function'), 'A the bridge lends the module the page\'s ways: ' + host);

    const PID = '4170000001_10010_1', SHEET = 'gold-art-page-1', b64 = fs.readFileSync(path.join(__dirname, 'fixtures', 'MASTER_5X8_5.ai')).toString('base64');
    st.put('Charm_Pool', PID, { poolId: PID, orderId: '4170000001', sku: 'MASTER_5X8_5', state: 'written', sheetId: SHEET });
    st.put('Charm_Nest_Sheets', SHEET, { id: SHEET, metal: 'gold', fileBase: 'GF_Oct.27.26_Set-1_Sheet-1', poolIds: [PID] });
    st.put('Charm_Pool_Back', PID + '~front', { poolId: PID, face: 'front', sheetId: SHEET, approvedAt: 5, approvedBy: 'Bea', invalidated: false });
    st.put('Charm_Pool_Back', PID, { poolId: PID, sheetId: SHEET, approvedAt: 6, approvedBy: 'Bea', invalidated: false });
    const out = await page.evaluate(async ([b64, PID, SHEET]) => {
      const bytes = Uint8Array.from(atob(b64), c => c.charCodeAt(0));
      const parsed = await CharmNestPDF.parseSource(bytes, 'MASTER_5X8_5.ai'), master = CharmNestPDF.groupCharms(parsed).charms[0];
      Object.assign(master, { id: 'src:0', sourceId: 'src', centerPt: [10, 15], strokePt: 0.5, hash: 'm5x8' });
      const piece = Object.assign({}, master, { id: 'src:' + PID, poolId: PID, pinned: null });   // (Pool.cloneCharm: the master's members shared)
      const sh = allSheets()[0]; Object.assign(sh, { sheetId: SHEET, fileBase: 'GF_Oct.27.26_Set-1_Sheet-1', outputs: { ai: { url: 'x' } }, status: 'complete' });
      sh.charms = sh.charms.concat([piece]); sh.placements = sh.placements.concat([{ id: piece.id, cxPt: 60, cyPt: 60, angle: 0, scale: 0.971 }]);
      B.pool.rows.set(PID, { poolId: PID, state: 'written', sheetId: SHEET });
      const writes = []; window.writeAsPlaced = async s => { writes.push(s.sheetId); return true; };   // (the write as it stands is the nest's own finish: here only that it is asked for)
      const job = { key: 'line-1~front', face: 'front', copies: [PID], state: 'written', approvedAt: 5, approvedBy: 'Bea', view: {}, mask: {}, fit: {}, backs: [{ poolId: PID, face: 'front', approvedAt: 5 }], row: { key: 'line-1', order: { receiptId: '4170000001' }, engrave: { state: 'written', approved: true } } };
      const back = { key: 'line-1', copies: [PID], state: 'written', approvedAt: 6, approvedBy: 'Bea', backs: [], row: job.row };
      Engrave.items().set(job.key, job); Engrave.items().set(back.key, back);
      const ids = CharmNestArtEdit.memberIds(piece), line = piece.members.findIndex(m => CharmNestArtEdit.roleOf(m, piece) === 'line'), view = { M: [1, 0, 0, 1, 0, 0], R: [1, 0, 0, 1, 0, 0] };
      const res = await CharmNestArtEdit.save(PID, 'front', { removed: [ids[line]], added: [{ id: 'dot', kind: 'text', role: 'hatch', subpaths: [[['m', [9, -16]], ['l', [11, -16]], ['l', [11, -14]], ['l', [9, -14]], ['h']]] }] }, { view, by: 'Paul K' });

      const live = Pool.charmOf(PID);

      return { swapped: live === res.charm, sameId: live.id === piece.id, members: live.members.length, was: piece.members.length, masterClean: master.members.every(m => !m.artRedraw && !m.synthetic), sharedArray: piece.members === master.members,
        artFront:live.artFront?.length, hash: live.hash, flag: B.pool.rows.get(PID).artEdit, job: [job.state, job.reason, job.approvedAt, !!job.fit], back: [back.state, back.approvedAt], writes, standing:job.standing?.backs?.[0]?.approvedAt };
    }, [b64, PID, SHEET]);
    const rec = st.doc('Charm_Pool_Art', PID + '~front');
    ok(rec && rec.by === 'Paul K' && rec.removed.length === 1 && rec.added.length === 1 && rec.sheetId === SHEET, 'B the cloud keeps the edit, who made it, on which sheet');
    ok(out.flag && out.flag.front === rec.at && st.doc('Charm_Pool', PID).artEdit.front === rec.at, 'B the pool row says so, on the page and in the cloud');
    ok(out.swapped && out.sameId && out.members === out.was - 1 && out.artFront===1 && /~ae[0-9a-z]+$/.test(out.hash), 'B the sheet holds the piece\'s new charm: same id, one part removed and one added, a hash of its own (' + out.hash + ')');
    ok(out.masterClean && out.sharedArray, 'B the shared master is untouched');
    ok(out.job[0] === 'ready' && out.job[2] === null && !out.job[3] && out.standing === 5, 'B changed front waits for approval with the old approval standing');
    ok(out.back[0] === 'written' && out.back[1]===6, 'B front-only changes leave the back alone');
    const approved = face => st.doc('Charm_Pool_Back',PID+face)?.invalidated === false;
    ok(approved('~front') && approved(''), 'B both approved files stand');
    const before = st.doc('Charm_Nest_Sheets',SHEET);
    ok(!out.writes.length && before.filesOwed===rec.at && before.artOwed===rec.at && !before.cutCheck, 'B cloud writer owes the new artwork, no reseat for an engraving');
    // Save a change to the cut only after checking the front-only save.
    const changed = await page.evaluate(async pid=>{
      const view={M:[1,0,0,1,0,0],R:[1,0,0,1,0,0]};
      const result=await CharmNestArtEdit.save(pid,'front',{added:[{id:'hole',role:'cut',subpaths:[[['m',[9,-16]],['l',[10,-16]],['l',[10,-15]],['h']]]}]},{view,by:'Paul K'});
      return {cut:result.cutChanged,at:result.record.at};
    }, PID);
    const after=st.doc('Charm_Nest_Sheets',SHEET);
    ok(changed.cut && after.cutCheck?.[PID]?.at===changed.at && after.filesOwed===changed.at && after.artOwed===changed.at, 'C cut edit must be checked on its own sheet before export');
    ok(approved('~front') && approved(''), 'C a shape edit alone cannot revoke either approval');
    ok(!errors.length,'no browser errors: '+errors.join(' | '));
    console.log(`PASS ${n} checks for front engraving, saved approvals and placement verification`);
  } finally { await browser.close(); srv.close(); }
})().catch(e => { console.error(e); process.exit(1); });
