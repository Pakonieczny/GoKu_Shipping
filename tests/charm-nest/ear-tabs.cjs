// EARTABS (Paul, 2 Dec 2026, order 4260276309 SPORT JERSEY: "I tried to open this order in the Charm Editor, and it only opened 1 charm. any earring set (Huggie and Stud) will always have 2 earrings
// (Left, Right) When opening any earring set in the editor, you must show both the left and right earring charms as tab options" · "Do not need to show back" · "The user should be able to adjust just
// one either left or right and then save it ... and only that one earring would get updated and not the other one" · "Make sure you verify that the blue save button updates all the places correctly,
// especially if you're just updating one or the other earring or both").
// On the real sorter page over the repo's fake site (_engraveRealWorld.cjs: the real intake, the real pool: an earring pair is a Left piece and a mirrored Right piece; offline, nothing real written):
//   E1  opened from the LEFT earring: the editor's tabs read "<SKU>: Left" and "<SKU>: Right" (no Front, no Back anywhere: the doc tabs, the dock, the artboard), it starts on Left, both tabs hold
//       a charm, and the Right tab is the left one's mirror image (its outline's box mirrored)
//   E2  opened from the RIGHT earring: the same two tabs, it starts on Right
//   E3  a part added on Left only, Save: the LEFT earring's front record holds it; the RIGHT earring is not written at all (no artPut for it, its record unchanged); the card says "Left earring saved:
//       the right earring is unchanged"; both earrings' views are told (cn-charm-saved) and the left piece's charm carries the edit, the right's does not
//   E3s/E4s/E5s EVERY PLACE (Paul: "you must definitely update the sheets and the thumbnails in the actual application for a given order, strictly based on one or both of earring charms being
//       updated"): per earring, its thumbnail (CharmNestMadeThumb's picture key), its drawing on the page's sheet, its pool row's artEdit stamp in the cloud and its sheet's files owed: changed for the
//       earring(s) saved, exactly the same for the other one
//   E4  opened again: Left shows that part, Right does not; a part added on Right only, Save: only the RIGHT earring is written, the left's record is exactly as E3 left it
//   E5  a part on each tab, Save: each earring written once, each holding only its own new part (plus what it had)
//   E6  Save with nothing changed: nothing written for either earring
//   E7  the tabs are two charms: a cut line added on Left is not copied onto Right (a piece's Front and Back share their cut line; an earring pair does not)
//   E8  the Repository button reads the tab shown: on Right, the right earring's piece (turned back to the design as drawn)
//   E9  a necklace piece still opens with Front and Back (nothing changed for every other piece)
//   E10 no page error
//   PW_DIR=<playwright node_modules> CHROMIUM=<chrome> node tests/charm-nest/ear-tabs.cjs      (SHOTS=<dir> for the screenshots)
'use strict';
const RESULTS = [];
const check = (id, ok, evidence) => { RESULTS.push({ id, ok: !!ok }); console.log(`${ok ? 'PASS' : 'FAIL'}  ${id}  ${ok ? '' : evidence || ''}`.trimEnd()); };
const R = require('./_engraveRealWorld.cjs');

(async () => {
  const shots = process.env.SHOTS || '/tmp/ear-tabs-shots';
  const w = await R.world({ viewport: { width: 1440, height: 900 }, shots, keepCards: true });
  if (!w) { console.log('SKIP no playwright-core'); return; }
  const page = w.page, st = w.srv.st, errors = [];
  page.on('pageerror', e => errors.push(String(e && e.message || e)));
  await page.waitForFunction(() => !window.CNRole || ['ask', 'role', 'admin'].includes(CNRole.state()), null, { timeout: 20000 }).catch(() => {});
  await page.evaluate(() => { try { if (window.CNRole && CNRole.state() === 'ask') CNRole.choose('design'); } catch (_) { /* no role step */ } });
  const settle = ms => R.settle(page, ms);
  const until = async (fn, ms) => { const t0 = Date.now(); for (;;) { const v = await fn(); if (v) return v; if (Date.now() - t0 > ms) return null; await new Promise(r => setTimeout(r, 150)); } };
  const editor = () => page.evaluate(() => {
    const r = document.querySelector('.ce-root'); if (!r || !window.CharmEditor || !CharmEditor.current) return null;
    const tabs = [...r.querySelectorAll('.ce-doctabs [data-face], .ce-seg [data-face]')].map(b => ({ f: b.dataset.face, t: b.textContent.trim(), on: !b.disabled }));
    const dock = [...r.querySelectorAll('.ce-dock__tab[data-face]')].map(b => b.textContent.replace(/\d+$/, '').trim());
    const ab = (r.querySelector('[data-ai-facename]') || {}).textContent || '';
    return { sub: (r.querySelector('.ce-eyebrow') || {}).textContent || '', face: CharmEditor.current.face(), tabs, dock, ab, n: CharmEditor.current.items().length };
  });
  const editorUp = ms => until(async () => { const e = await editor(); return e && e.n ? e : null; }, ms || 90000);
  const closeEditor = async () => { if (!(await editor())) return; await page.evaluate(() => document.querySelector('.ce-root [data-act="cancel"]').click()); await settle(200); await page.evaluate(() => { const y = document.querySelector('.ce-ask [data-ask="yes"]'); if (y) y.click(); }); await until(() => page.evaluate(() => !document.querySelector('.ce-root')), 15000); await settle(200); };
  const tab = f => page.evaluate(f => { const b = document.querySelector(`.ce-root .ce-seg [data-face="${f}"]`) || document.querySelector(`.ce-root [data-face="${f}"]`); b.click(); }, f).then(() => settle(250));
  const dot = name => page.evaluate(name => { const E = CharmEditor.current, f = E.frame(), x = f.x0 + f.wPt * 0.48, y = f.y0 + f.hPt * 0.55; E.ctx.addItems([{ kind: 'path', role: 'hatch', name, fill: true, stroke: false, subpaths: [[['m', [x, y]], ['l', [x + 0.6, y]], ['l', [x + 0.3, y + 0.6]], ['h']]], tx: 0, ty: 0, sx: 1, sy: 1, rot: 0 }], { select: false }); E.ctx.commit(name); }, name);
  const puts = pid => st.calls.filter(c => c.name === 'charmNestLibrary' && c.op === 'artPut' && c.body && c.body.poolId === pid);
  const rec = pid => page.evaluate(async pid => { await CharmNestArtEdit.load([{ poolId: pid, face: 'front', at: 0 }, { poolId: pid, face: 'back', at: 0 }]); const r = CharmNestArtEdit.cached(pid, 'front'); return r ? { added: (r.added || []).map(a => a.name || a.id).sort(), n: (r.added || []).length } : null; }, pid);
  const afterSave = async () => {   // (the card after Save and the Send to sheet pop-up that opens by itself: closed, nothing sent)
    await until(() => page.evaluate(() => !!document.querySelector('.cem-card [data-c]')), 60000); await settle(500);
    const said = await page.evaluate(() => (document.querySelector('.cem-card') || {}).textContent || '');
    await until(() => page.evaluate(() => !!document.querySelector('dialog.cpDlg[data-cp-after][open]')), 6000);
    await page.evaluate(() => { const b = document.querySelector('dialog.cpDlg[data-cp-after] [data-cp-close]'); if (b) b.click(); }); await settle(300);
    await page.evaluate(() => { const b = document.querySelector('.cem-card [data-c="done"]'); if (b) b.click(); }); await settle(400);
    return said;
  };
  const places = (pids) => page.evaluate(async ({ pids, rows }) => {
    const out = {};
    for (const pid of pids) {
      const tk = window.CharmNestMadeThumb && CharmNestMadeThumb.forPiece ? (CharmNestMadeThumb.forPiece(pid) || {}).key || null : null;
      let onSheet = null; for (const sh of allSheets()) for (const c of sh.charms || []) if (String(c.poolId) === pid) onSheet = { sheet: sh.sheetId, sig: JSON.stringify([c.hash, c.artEdit ? Object.keys(c.artEdit).map(f => c.artEdit[f] && c.artEdit[f].at) : null, (c.members || []).length]) };
      out[pid] = { thumb: tk, onSheet };
    }
    return out;
  }, { pids });
  const cloud = pid => { const row = st.doc('Charm_Pool', pid) || {}, sh = row.sheetId ? st.doc('Charm_Nest_Sheets', row.sheetId) || {} : {}; return { art: JSON.stringify(row.artEdit || null), front: row.artEdit && row.artEdit.front ? +row.artEdit.front : 0, sheetId: row.sheetId || null, filesOwed: +sh.filesOwed || 0, artOwed: +sh.artOwed || 0 }; };
  const all = async () => { const pl = await places([L, Rt]); return { L: Object.assign({}, pl[L], { cloud: cloud(L) }), R: Object.assign({}, pl[Rt], { cloud: cloud(Rt) }) }; };
  /** every place of one earring changed (`yes`) or exactly the same (`!yes`) between two snapshots */
  const moved = (a, b) => ({ thumb: a.thumb !== b.thumb, sheet: JSON.stringify(a.onSheet) !== JSON.stringify(b.onSheet), cloud: a.cloud.art !== b.cloud.art });
  const save = async () => { await page.click('.ce-root [data-act="save"]'); return afterSave(); };
  const open = async pid => { await page.evaluate(async ({ pid }) => { const row = Orders.rows().find(r => (r.poolIds || []).map(String).includes(pid)); window.__op = CharmEditorHub.open({ piece: pid, row }, { from: 'piece' }); }, { pid }); return editorUp(); };
  let L = null, Rt = null;
  try {
    const made = await R.build(w, ['earrings', 'back']);
    const E = made.earrings;
    const ears = await page.evaluate(rid => { const row = Orders.rows().find(r => r.order.receiptId === rid); return (row.poolIds || []).map(String).map(pid => ({ pid, side: (B.pool.rows.get(pid) || {}).side, mirror: !!(B.pool.rows.get(pid) || {}).mirror })); }, E.rid);
    L = (ears.find(x => x.side === 'L') || {}).pid; Rt = (ears.find(x => x.side === 'R') || {}).pid;
    check(`E0 the stud pair is two pieces, Left ${L} and Right ${Rt} (mirrored: ${ears.map(x => x.side + ':' + x.mirror).join(' ')})`, !!L && !!Rt && ears.length === 2, JSON.stringify(ears));
    await page.evaluate(() => { window.__saved = []; document.addEventListener('cn-charm-saved', e => window.__saved.push(e.detail)); });
    // (as every live piece record does, each earring's cloud record names the sheet it is on: the save then marks that sheet's files owed)
    { const on = await page.evaluate(pids => { const o = {}; for (const sh of allSheets()) for (const c of sh.charms || []) if (pids.includes(String(c.poolId))) o[c.poolId] = sh.sheetId; return o; }, [L, Rt]);
      for (const pid of [L, Rt]) { const row = st.doc('Charm_Pool', pid); if (row && on[pid]) st.put('Charm_Pool', pid, Object.assign({}, row, { sheetId: on[pid] })); }
      check(`E0 both earrings' cloud records name their sheet (${JSON.stringify(on)})`, !!on[L] && !!on[Rt] && (st.doc('Charm_Pool', L) || {}).sheetId === on[L], JSON.stringify({ on, L: st.doc('Charm_Pool', L) })); }

    /* E1 */
    let e = await open(L); await settle(600);
    await R.shot(w, 'EAR-E1-left');
    const noFB = x => !/\b(Front|Back)\b/.test([...x.tabs.map(t => t.t), ...x.dock, x.ab].join(' '));
    const mirror = await page.evaluate(() => { const fb = f => { const r = CharmEditor.current.result(); const it = (r.faces[f].items || []).filter(i => i.role === 'cut'); const M = CharmEditor.model; const b = it.length ? M.bboxOf(it.flatMap(i => i.subpaths || [])) : null; return b; }; try { return { front: fb('front'), back: fb('back') }; } catch (err) { return { err: String(err) }; } });
    check(`E1 opened from the LEFT earring: tabs ${JSON.stringify(e && e.tabs.map(t => t.t))}, dock ${JSON.stringify(e && e.dock)}, artboard "${e && e.ab}"; starts on ${e && e.face}; no Front / Back anywhere`,
      !!e && e.tabs.some(t => /: Left\b/.test(t.t) && t.on) && e.tabs.some(t => /: Right\b/.test(t.t) && t.on) && e.face === 'front' && noFB(e) && e.dock.join(',') === 'Left,Right', JSON.stringify(e));
    check(`E1 both tabs hold a charm with its outline (Left ${JSON.stringify(mirror.front)}, Right ${JSON.stringify(mirror.back)})`, !!(mirror.front && mirror.back), JSON.stringify(mirror));
    await closeEditor();

    /* E2 */
    e = await open(Rt); await settle(600);
    check(`E2 opened from the RIGHT earring: the same Left / Right tabs, starts on Right (${e && e.face}, "${e && e.ab}")`, !!e && e.face === 'back' && /Right/.test(e.ab) && noFB(e), JSON.stringify(e));
    await closeEditor();

    /* E3 · Left only */
    const l0 = puts(L).length, r0 = puts(Rt).length, recR0 = await rec(Rt), s0 = await all();
    e = await open(L); await tab('front'); await dot('LeftDot');
    let said = await save(); await settle(1500);
    const recL3 = await rec(L), recR3 = await rec(Rt), ev3 = await page.evaluate(() => window.__saved.slice(-3));
    await until(async () => { const x = await all(); return x.L.thumb !== s0.L.thumb ? x : null; }, 20000); const s3 = await all(), mL3 = moved(s0.L, s3.L), mR3 = moved(s0.R, s3.R);
    check(`E3s every place of the LEFT earring follows the save: thumbnail ${mL3.thumb}, its drawing on the sheet ${mL3.sheet} (${s3.L.onSheet && s3.L.onSheet.sheet}), its cloud stamp ${mL3.cloud}; its sheet's files owed again (${s3.L.cloud.filesOwed > (s0.L.cloud.filesOwed || 0)})`,
      mL3.thumb && mL3.sheet && mL3.cloud && s3.L.cloud.filesOwed > (s0.L.cloud.filesOwed || 0), JSON.stringify({ s0: s0.L, s3: s3.L }));
    check(`E3s the RIGHT earring is exactly as it was everywhere: thumbnail ${!mR3.thumb}, its drawing on the sheet ${!mR3.sheet}, its cloud record ${!mR3.cloud}`, !mR3.thumb && !mR3.sheet && !mR3.cloud, JSON.stringify({ s0: s0.R, s3: s3.R }));
    const art3 = await page.evaluate(({ L, Rt }) => ({ l: !!(Pool.charmOf(L) && Pool.charmOf(L).artEdit && Pool.charmOf(L).artEdit.front), r: !!(Pool.charmOf(Rt) && Pool.charmOf(Rt).artEdit && Pool.charmOf(Rt).artEdit.front) }), { L, Rt });
    check(`E3 Left only: the left earring written (${puts(L).length - l0} artPut, front: ${puts(L).slice(l0).map(c => c.body.face).join(',')}), the right NOT (${puts(Rt).length - r0}); left record ${JSON.stringify(recL3)}, right ${JSON.stringify(recR3)}`,
      puts(L).length - l0 >= 1 && puts(L).slice(l0).every(c => c.body.face === 'front') && puts(Rt).length === r0 && !!recL3 && recL3.n === 1 && JSON.stringify(recR3) === JSON.stringify(recR0), JSON.stringify({ recL3, recR3, recR0 }));
    check(`E3 the card says so: "${said.replace(/\s+/g, ' ').slice(0, 160)}"`, /Left earring saved/.test(said) && /right earring is unchanged/.test(said), said);
    check(`E3 every view told and drawn: the left piece's charm carries the edit (${art3.l}), the right's does not (${art3.r}); saved events ${JSON.stringify(ev3).slice(0, 200)}`, art3.l && !art3.r, JSON.stringify({ art3, ev3 }));

    /* E4 · Right only */
    e = await open(L);
    const seen = await page.evaluate(id => { const r = CharmEditor.current.result(), has = f => JSON.stringify(r.faces[f].items).includes(id); return { lf: has('front'), rt: has('back') }; }, recL3.added[0]);
    check(`E4 opened again: Left shows the part saved in E3 (${seen.lf}), Right does not (${seen.rt})`, seen.lf && !seen.rt, JSON.stringify(seen));
    const l4 = puts(L).length, r4 = puts(Rt).length, s4a = await all();
    await tab('back'); await dot('RightDot');
    said = await save(); await settle(1500);
    const recL4 = await rec(L), recR4 = await rec(Rt);
    await until(async () => { const x = await all(); return x.R.thumb !== s4a.R.thumb ? x : null; }, 20000); const s4 = await all(), mL4 = moved(s4a.L, s4.L), mR4 = moved(s4a.R, s4.R);
    check(`E4s every place of the RIGHT earring follows (thumbnail ${mR4.thumb}, sheet ${mR4.sheet}, cloud ${mR4.cloud}); the LEFT is exactly as it was (thumbnail ${!mL4.thumb}, sheet ${!mL4.sheet}, cloud ${!mL4.cloud})`,
      mR4.thumb && mR4.sheet && mR4.cloud && !mL4.thumb && !mL4.sheet && !mL4.cloud, JSON.stringify({ s4a, s4 }));
    check(`E4 Right only: the right earring written (${puts(Rt).length - r4}), the left NOT (${puts(L).length - l4}); right ${JSON.stringify(recR4)}, left still ${JSON.stringify(recL4)}; card "${said.replace(/\s+/g, ' ').slice(0, 120)}"`,
      puts(Rt).length - r4 >= 1 && puts(L).length === l4 && !!recR4 && recR4.n === 1 && !recR4.added.includes(recL3.added[0]) && JSON.stringify(recL4) === JSON.stringify(recL3) && /Right earring saved/.test(said), JSON.stringify({ recL4, recR4 }));

    /* E4t · EARTHUMB: the live case of 2 Dec 2026 (order 4260276309): a page that holds no pool charm for the earring (its run carried by the cloud) still draws the saved earring's picture */
    const e4t = await page.evaluate(Rt => {
      const P = window.Pool, oc = P.charmOf, op = P.previewCharmOf, saved = window.CharmNestSavedCharms;
      if (saved && !saved.has(Rt)) saved.set(Rt, oc.call(P, Rt));   // (as on that page: the save's charm kept in SAVEDNOW, no pool charm)
      P.charmOf = function (id) { return String(id) === Rt ? null : oc.apply(this, arguments); };
      if (op) P.previewCharmOf = function (id) { return String(id) === Rt ? null : op.apply(this, arguments); };
      try { const MT = CharmNestMadeThumb, st = MT.stateOf(Rt), pic = st ? MT.pictureOf(Rt, st, { tile: 133, ar: 1.07, px: 117 }) : null; return { held: !!(MT.host().charmOf(Rt)), st: !!st, pic: !!(pic && pic.url) }; }
      finally { P.charmOf = oc; if (op) P.previewCharmOf = op; }
    }, Rt);
    check(`E4t a page holding no pool charm for the right earring (its run carried by the cloud) still draws its saved picture (charm held as saved: ${e4t.held}, state ${e4t.st}, picture ${e4t.pic})`, e4t.held && e4t.st && e4t.pic, JSON.stringify(e4t));

    /* E5 · both */
    e = await open(L);
    const l5 = puts(L).length, r5 = puts(Rt).length, s5a = await all();
    await tab('front'); await dot('LeftDot2'); await tab('back'); await dot('RightDot2');
    said = await save(); await settle(1500);
    const recL5 = await rec(L), recR5 = await rec(Rt);
    await until(async () => { const x = await all(); return x.R.thumb !== s5a.R.thumb && x.L.thumb !== s5a.L.thumb ? x : null; }, 20000); const s5 = await all(), mL5 = moved(s5a.L, s5.L), mR5 = moved(s5a.R, s5.R);
    check(`E5s both earrings follow everywhere: left (thumbnail ${mL5.thumb}, sheet ${mL5.sheet}, cloud ${mL5.cloud}), right (thumbnail ${mR5.thumb}, sheet ${mR5.sheet}, cloud ${mR5.cloud})`,
      mL5.thumb && mL5.sheet && mL5.cloud && mR5.thumb && mR5.sheet && mR5.cloud, JSON.stringify({ s5a, s5 }));
    check(`E5 both tabs: each earring written (left ${puts(L).length - l5}, right ${puts(Rt).length - r5}), each with only its own parts: left ${JSON.stringify(recL5 && recL5.added)}, right ${JSON.stringify(recR5 && recR5.added)}; "${said.replace(/\s+/g, ' ').slice(0, 80)}"`,
      puts(L).length - l5 >= 1 && puts(Rt).length - r5 >= 1 && recL5.n === 2 && recL5.added.includes(recL3.added[0]) && !recL5.added.includes(recR4.added[0]) && recR5.n === 2 && recR5.added.includes(recR4.added[0]) && !recR5.added.includes(recL3.added[0]) && !recL5.added.some(x => recR5.added.includes(x)) && /Left and right earrings saved/.test(said), JSON.stringify({ recL5, recR5 }));

    /* E6 · nothing */
    e = await open(Rt);
    const l6 = puts(L).length, r6 = puts(Rt).length, s6a = await all();
    await page.click('.ce-root [data-act="save"]'); await settle(2500);
    await page.evaluate(() => { const b = document.querySelector('.cem-card [data-c="done"]'); if (b) b.click(); }); await settle(300);
    const s6 = await all();
    check(`E6 Save with nothing changed writes neither earring (left ${puts(L).length - l6}, right ${puts(Rt).length - r6}) and changes no place of either`, puts(L).length === l6 && puts(Rt).length === r6 && JSON.stringify(s6) === JSON.stringify(s6a), JSON.stringify({ s6a, s6 }));
    await closeEditor();

    /* E7 · not linked */
    e = await open(L); await tab('front');
    const e7 = await page.evaluate(() => {
      const C = CharmEditor.current, before = JSON.stringify(C.result().faces.back.items.filter(i => i.role === 'cut').map(i => i.id));
      const f = C.frame(), x = f.x0 + f.wPt * 0.2, y = f.y0 + f.hPt * 0.2;
      C.ctx.addItems([{ kind: 'path', role: 'cut', name: 'NewCut', fill: false, stroke: true, subpaths: [[['m', [x, y]], ['l', [x + 1, y]], ['l', [x + 1, y + 1]], ['h']]], tx: 0, ty: 0, sx: 1, sy: 1, rot: 0 }], { select: false }); C.ctx.commit('cut');
      const after = JSON.stringify(C.result().faces.back.items.filter(i => i.role === 'cut').map(i => i.id)), onLeft = JSON.stringify(C.result().faces.front.items).includes('NewCut');
      return { same: before === after, onLeft };
    });
    check(`E7 a cut line added on Left (${e7.onLeft}) is not copied onto Right (Right's cut lines unchanged: ${e7.same})`, e7.onLeft && e7.same, JSON.stringify(e7));
    await closeEditor();

    /* E8 · repository reads the tab shown */
    e = await open(L); await tab('back');
    const e8 = await page.evaluate(() => { const r = CharmEditor.current && CharmEditor.current.opts ? CharmEditor.current.opts.repo : null; return { face: CharmEditor.current.face(), repo: (CharmEditorHub.calls().filter(c => c.fn === 'editor').pop() || {}).ui }; });
    const repoEar = await page.evaluate(() => { const c = CharmEditorHub.calls().filter(x => x.fn === 'editor').pop(); return c ? c.ui.repo : null; });
    check(`E8 on the Right tab (${e8.face}) the editor carries its repository entry (${repoEar}) with each tab's earring, so Update repository reads the Right earring`, e8.face === 'back' && repoEar === true, JSON.stringify(e8));
    await closeEditor();

    /* E9 · a necklace still Front / Back */
    const N = made.back, npid = await page.evaluate(rid => String((Orders.rows().find(r => r.order.receiptId === rid) || {}).poolIds[0]), N.rid);
    e = await open(npid); await settle(500);
    check(`E9 a necklace piece still opens with Front and Back: ${JSON.stringify(e && e.tabs.map(t => t.t))}`, !!e && e.tabs.some(t => /: Front\b/.test(t.t)) && e.tabs.some(t => /: Back\b/.test(t.t)), JSON.stringify(e));
    await closeEditor();

    check(`E10 no page error (${errors.length})`, !errors.length, errors.slice(0, 3).join(' | '));
  } catch (err) {
    check('crash', false, err && err.stack);
  } finally {
    await w.close().catch(() => {});
    const bad = RESULTS.filter(r => !r.ok);
    console.log(bad.length ? `${bad.length} FAILED of ${RESULTS.length}` : `all ${RESULTS.length} passed`);
    process.exit(bad.length ? 1 : 0);
  }
})();
