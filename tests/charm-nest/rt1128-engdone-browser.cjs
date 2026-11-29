// ENGDONE (Paul, 28 Nov 2026): "the back engraving for orders that have been marked as completed or shipped should not be remaining in the back engraving list. Such orders should automatically be moved into
// the completed tab of the design and engraving primary tab" (Approved, his answer); "Add a new button at the right of each order card called 'Complete Engraving' which will send the engraving order to the
// 'Approved' sub tab"; "sweep the entire Design and Engrave list and move out any offending orders to 'Approved'".
// The REAL page in Chromium over the repo's fake site (_engraveRealWorld.cjs: the real charmNestLibrary handlers over an in-memory Firestore). Made-up buyers; no Etsy, no paid call, nothing real written.
//   1  every order card in Placements has "Complete Engraving" at its right, enabled
//   2  a line completed by hand (skipped at Release Hold, as the five live orders were) leaves Placements by itself and is listed under Approved, saying so; its button is greyed
//   3  an order shipped (the Completed pile) does the same
//   4  the press on the last card: one reviewMarkPut "engrave" write, the order's Review document keeps engrave { at, by, how "engraveComplete" }, the card leaves Placements for Approved, the button greys,
//      its ENGRAVING COMPLETE seal shows beside it; the press never opens the card
//   5  no page errors
//   CHROMIUM=<chrome> node tests/charm-nest/rt1128-engdone-browser.cjs [playwright-core dir]
'use strict';
const path = require('path');
const root = path.join(__dirname, '../..');
const fails = []; let nCheck = 0;
const check = (ok, msg) => { nCheck++; if (!ok) fails.push(msg); console.log((ok ? '  ✓ ' : '  ✗ ') + msg); };
const sleep = ms => new Promise(r => setTimeout(r, ms));
(async () => {
  const pwDir = process.argv[2] || process.env.PW_DIR || path.join(root, 'node_modules');
  try { require(path.join(pwDir, 'playwright-core')); } catch (_) { console.log('rt1128-engdone-browser: no playwright-core, nothing run'); return finish(); }
  process.env.PW_DIR = pwDir;
  const R = require('./_engraveRealWorld.cjs');
  const w = await R.world({ viewport: { width: 1440, height: 900 }, shots: process.env.SHOTS || '/tmp/engdone' });
  if (!w) { console.log('rt1128-engdone-browser: no playwright-core, nothing run'); return finish(); }
  const page = w.page, writes = [];
  page.on('request', rq => { if (rq.method() === 'POST') { try { const b = JSON.parse(rq.postData() || '{}'); if (b && b.op === 'reviewMarkPut') writes.push(b); } catch (_) {} } });
  const until = async (fn, what, ms = 30000) => { const t0 = Date.now(); for (;;) { const v = await fn(); if (v) return v; if (Date.now() - t0 > ms) { console.log('   (waited for ' + what + ')'); return v; } await sleep(150); } };
  try {
    await R.build(w, ['back', 'refAnna', 'refMarck']);
    const rid = n => R.ORDERS[n].rid;
    await page.evaluate(() => { if (window.B && !window.B.employee) window.B.employee = 'Tester'; });
    const openTab = tab => page.evaluate(tab => { CN.setMode('engrave'); Engrave.restoreView({ tab, list: true, chosen: true, focus: null, pin: null, openDone: null, q: '' }); Engrave.render(); }, tab);
    const chips = () => page.evaluate(() => Object.fromEntries([...document.querySelectorAll('#engraveView .ordBar .egTab[data-tab]')].map(b => [b.dataset.tab, +((b.querySelector('b') || {}).textContent || 0)])));
    const rows = () => page.evaluate(() => [...document.querySelectorAll('#egQueue .egPlacementList .placementRow')].map(r => {
      const b = r.querySelector(':scope > .egDoneCell [data-eg-done]'), rb = r.getBoundingClientRect(), bb = b && b.getBoundingClientRect(), hit = (p, q) => p.left < q.right - 1 && q.left < p.right - 1 && p.top < q.bottom - 1 && q.top < p.bottom - 1, overlaps = bb ? [...r.querySelectorAll('.engravingIdentity > *, .purchaseSummary, .egPlacementSeals > *, .comparePair')].filter(n => n.getClientRects().length && hit(bb, n.getBoundingClientRect())).map(n => n.className || n.tagName) : [];
      return { rid: r.dataset.rid, text: r.innerText.replace(/\s+/g, ' ').trim(), btn: b ? { text: b.textContent.trim(), disabled: b.disabled, title: b.title, right: Math.round(bb.right), left: Math.round(bb.left), rowRight: Math.round(rb.right), overlaps } : null, seal: (r.querySelector('.egDoneSeal') || {}).innerText || '' };
    }));
    await openTab('place'); await page.waitForSelector('#egQueue .egPlacementList .placementRow', { timeout: 30000 }); await sleep(1200);
    const all = [rid('back'), rid('refAnna'), rid('refMarck')];
    // 1
    let rs = await rows(), c0 = await chips();
    check(all.every(r => rs.some(x => x.rid === r)), '1 Placements lists the three orders: ' + rs.map(x => x.rid).join(','));
    check(rs.length > 0 && rs.every(x => x.btn && x.btn.text === 'Complete Engraving' && !x.btn.disabled), '1 every card has "Complete Engraving", enabled: ' + JSON.stringify(rs.map(x => x.btn && [x.btn.text, x.btn.disabled])));
    check(rs.every(x => x.btn && !x.btn.overlaps.length && x.btn.right <= x.btn.rowRight && x.btn.right >= x.btn.rowRight - 40), '1 the button stands at the right of its card, over nothing else: ' + JSON.stringify(rs.map(x => x.btn && [x.btn.right, x.btn.rowRight, x.btn.overlaps])));
    { await page.setViewportSize({ width: 1000, height: 800 }); await sleep(900);
      const narrow = await page.evaluate(() => [...document.querySelectorAll('#egQueue .egPlacementList .placementRow')].map(r => { const id = () => Math.round(r.querySelector('.engravingIdentity').getBoundingClientRect().width), c = r.querySelector(':scope > .egDoneCell'), w1 = id(); c.style.display = 'none'; const w0 = id(); c.style.display = ''; return [w1, w0]; }));
      check(narrow.length && narrow.every(([w1, w0]) => w1 >= w0 - 1), '1 a narrower window (1000 px): the button takes no width from the order and its words (with / without it): ' + JSON.stringify(narrow));
      await page.setViewportSize({ width: 1440, height: 900 }); await sleep(600); }
    // 2 · completed by hand: skipped at Release Hold (no hold, no pieces), as the live five
    await page.evaluate(r => { for (const row of Orders.rows().filter(x => String(x.order.receiptId) === r)) { row.state = 'skipped'; row.hold = null; row.poolIds = []; row.releasedBy = 'Michelle_R'; } Engrave.render(); }, rid('refAnna'));
    await sleep(800); rs = await rows(); let c1 = await chips();
    check(!rs.some(x => x.rid === rid('refAnna')), '2 the order completed by hand left Placements by itself: ' + rs.map(x => x.rid).join(','));
    check(c1.place === c0.place - 1 && c1.approved === (c0.approved || 0) + 1, '2 the chips follow: Placements ' + c0.place + ' → ' + c1.place + ', Approved ' + (c0.approved || 0) + ' → ' + c1.approved);
    // 3 · shipped (the Completed pile)
    await page.evaluate(r => { const rows = Orders.rows().filter(x => String(x.order.receiptId) === r); CNCompleted.learn(r, { type: 'shipped', at: Date.now(), by: 'Etsy', src: 'test' }, rows); Engrave.render(); }, rid('refMarck'));
    await sleep(800); rs = await rows(); const c2 = await chips();
    check(!rs.some(x => x.rid === rid('refMarck')) && c2.place === c1.place - 1 && c2.approved === c1.approved + 1, '3 the shipped order left Placements for Approved: ' + JSON.stringify(c2));
    await openTab('approved'); await sleep(900); let ap = await rows();
    const anna = ap.find(x => x.rid === rid('refAnna')), marck = ap.find(x => x.rid === rid('refMarck'));
    check(!!anna && /Order completed by hand/i.test(anna.text) && anna.btn && anna.btn.disabled && /completed by hand/.test(anna.btn.title), '2 under Approved it says "Order completed by hand", its button greyed: ' + JSON.stringify(anna && [anna.text.slice(0, 160), anna.btn]));
    check(!!marck && /Order shipped/i.test(marck.text) && marck.btn && marck.btn.disabled, '3 under Approved it says "Order shipped", its button greyed: ' + JSON.stringify(marck && [marck.text.slice(0, 160), marck.btn && marck.btn.disabled]));
    // 4 · the press
    await openTab('place'); await sleep(900);
    const before = writes.length, sel = `#egQueue .egPlacementList .placementRow[data-rid="${rid('back')}"] [data-eg-done]`;
    await page.click(sel);
    await until(() => writes.length > before, 'the write');
    await sleep(1200);
    const wr = writes.slice(before), who = wr.length ? String(wr[0].by || '') : '';
    check(wr.length === 1 && wr[0].action === 'engrave' && wr[0].rid === rid('back') && !!who, '4 one write: reviewMarkPut action "engrave" for the order, by the person: ' + JSON.stringify(wr.map(x => [x.action, x.rid, x.by])));
    const doc = await until(() => { const k = [...w.srv.st.docs.keys()].find(k => k.endsWith('/' + rid('back') + '_review')); const d = k && w.srv.st.docs.get(k); const v = d && (d.data || d); return v && v.engrave ? v : null; }, 'the record');
    check(!!doc && doc.engrave.how === 'engraveComplete' && doc.engrave.by === who && +doc.engrave.at > 0 && doc.kind === 'reviewMark' && !doc.review, '4 the order\'s Review document keeps engrave { at, by, how } and is no Review mark: ' + JSON.stringify(doc && { engrave: doc.engrave, kind: doc.kind, review: doc.review || null }));
    const v4 = await page.evaluate(() => Engrave.view());
    check(v4.list === true && !v4.focus, '4 the press did not open the card: the list stays in front: ' + JSON.stringify({ list: v4.list, focus: v4.focus }));
    rs = await rows(); const c3 = await chips();
    check(!rs.some(x => x.rid === rid('back')) && c3.place === c2.place - 1 && c3.approved === c2.approved + 1, '4 the card left Placements for Approved: ' + JSON.stringify(c3));
    await openTab('approved'); await sleep(900); ap = await rows();
    const back = ap.find(x => x.rid === rid('back'));
    check(!!back && /Engraving complete/i.test(back.text) && back.btn && back.btn.disabled && back.btn.title.startsWith('Engraving completed by ' + who), '4 under Approved: "Engraving complete", its button greyed, who pressed it in its title: ' + JSON.stringify(back && [back.text.slice(0, 160), back.btn]));
    check(!!back && /ENGRAVING COMPLETE/i.test(back.seal), '4 its seal beside the button: ' + JSON.stringify(back && back.seal));
    { await page.setViewportSize({ width: 1000, height: 800 }); await sleep(900);
      const narrow = await page.evaluate(() => [...document.querySelectorAll('#egQueue .egPlacementList .placementRow')].map(r => { const box = s => { const n = r.querySelector(s); return n ? Math.round(n.getBoundingClientRect().width) : 0; }, c = r.querySelector(':scope > .egDoneCell'), w1 = [box('.engravingIdentity'), box('.egPlacementSeals')]; c.style.display = 'none'; const w0 = [box('.engravingIdentity'), box('.egPlacementSeals')]; c.style.display = ''; return [w1, w0]; }));
      check(narrow.length && narrow.every(([w1, w0]) => w1[0] >= w0[0] - 1 && w1[1] >= w0[1] - 1), '4 Approved at 1000 px: the button takes no width from the order, its words or its seals (with / without it): ' + JSON.stringify(narrow));
      await page.setViewportSize({ width: 1440, height: 900 }); await sleep(600); }
    // 5
    check(!w.errors.length, '5 no page errors: ' + JSON.stringify(w.errors.slice(0, 3)));
  } catch (e) { check(false, 'crashed: ' + (e && e.stack || e)); }
  finally { await w.close(); }
  finish();
})();
function finish() { console.log(`\nrt1128-engdone-browser: ${nCheck - fails.length}/${nCheck} checks passed` + (fails.length ? ' · FAILED: ' + fails.join(' | ') : '')); process.exit(fails.length ? 1 : 0); }
