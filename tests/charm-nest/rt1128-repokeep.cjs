/* REPOKEEP (Paul, 28 Nov 2026: "when opening Charms using the Master charm repo, when pressing the Update Repository button the system should only update the charm in the repo and NOT anywhere else ... all
   future orders for that particular charm will see the update but not any previously purchased orders for that particular charm"). Node only, offline: node tests/charm-nest/rt1128-repokeep.cjs
     S · the cloud's repository write (_charmNestMaster.js editorPut) with keepPlaced: the entry draws the new drawing and names every drawing it replaced as kept (sizeFix.from), for its siblings too
     P · every computer's library read (charm-nest-bridge.js redrawNoted, the page's own code in a vm): such an entry makes NO piece again (nothing queued) and forgets the old drawing, so the next piece made
         takes the new one; an update made from an order's piece (no keepPlaced) still makes the open pieces again, as before
     W · the wiring: the editor opened from the repository asks for keepPlaced, from an order it does not; with keepPlaced the page asks the cloud for no remake of the open orders (keepsync) */
'use strict';
const fs = require('fs'), path = require('path'), vm = require('vm');
const ROOT = path.join(__dirname, '..', '..'), read = f => fs.readFileSync(path.join(ROOT, f), 'utf8');
let passed = 0, failed = 0;
const ok = (name, cond, detail) => { console.log((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail).slice(0, 500))); if (cond) passed++; else failed++; };
(async () => {
  /* S */
  const Master = require(path.join(ROOT, 'netlify/functions/_charmNestMaster.js'));
  const DEL = { del: 1 }, docs = new Map(), FV = { serverTimestamp: () => 'TS', delete: () => DEL };
  const ref = (c, id) => ({ id: id || 'auto' + Math.random().toString(36).slice(2), c });
  const snap = r => { const d = docs.get(r.c + '/' + r.id); return { id: r.id, exists: !!d, data: () => (d ? JSON.parse(JSON.stringify(d)) : undefined) }; };
  const put = (r, patch) => { const k = r.c + '/' + r.id, d = Object.assign({}, docs.get(k) || {}); for (const [f, v] of Object.entries(patch)) { if (v === DEL) delete d[f]; else d[f] = v; } docs.set(k, d); };
  const db = { collection: c => ({ doc: id => ref(c, id) }), getAll: async (...rs) => rs.map(snap), runTransaction: async fn => fn({ get: async r => snap(r), set: (r, p) => put(r, p) }) };
  const A = { sku: 'KIWI FRUIT', aiPath: 'charmnest/master/KIWI.ai', charmHash: 'old1', widthPt: 20, heightPt: 20, members: 3 };
  docs.set('Charm_Master_Index/KIWI FRUIT', A); docs.set('Charm_Master_Index/KIWI FRUIT2', Object.assign({}, A, { sku: 'KIWI FRUIT2' }));
  const entry = h => ({ charmHash: h, widthPt: 24, heightPt: 24, areaPt2: 400, members: 4, holes: 1, aiPath: `charmnest/master/edited/KIWI-${h}.ai`, thumbPath: `charmnest/master/edited/KIWI-${h}.png`, upAngle: 0, upSource: 'drawn' });
  const r = await Master.editorPut({ db, FV }, { sku: 'KIWI FRUIT', by: 'Paul_K', expect: { charmHash: 'old1' }, siblings: ['KIWI FRUIT2'], keepPlaced: true, entry: entry('new2') });
  const a = docs.get('Charm_Master_Index/KIWI FRUIT'), b = docs.get('Charm_Master_Index/KIWI FRUIT2');
  ok('S1 opened from the repository: the repository draws the new drawing', r.ok && a.charmHash === 'new2', r);
  ok('S2 the drawing it replaced is named as kept by the pieces already made (sizeFix.from), its sibling\'s too', a.sizeFix && a.sizeFix.from.includes('old1') && b.sizeFix && b.sizeFix.from.includes('old1'), { a: a.sizeFix, b: b.sizeFix });
  docs.set('Charm_Master_Index/KIWI FRUIT3', Object.assign({}, A, { sku: 'KIWI FRUIT3' }));
  const r2 = await Master.editorPut({ db, FV }, { sku: 'KIWI FRUIT3', by: 'Paul_K', expect: { charmHash: 'old1' }, entry: entry('new3') });
  const c = docs.get('Charm_Master_Index/KIWI FRUIT3');
  ok('S3 from an order\'s piece (no keepPlaced): no kept drawings, as before', r2.ok && c.charmHash === 'new3' && !c.sizeFix, c);

  /* P */
  const br = read('charm-nest-bridge.js'), cut = (x, y) => { const i = br.indexOf(x), j = br.indexOf(y, i); return i < 0 || j < 0 ? null : br.slice(i, j); };
  const REDRAW = cut('  const redrawWait = new Map(), redrawDone = new Set(), REDRAW_MAX = 500;', '  /** (REMAKESTALE');
  ok('P0 the page\'s REDRAW code is there', !!REDRAW);
  const forgot = [], said = [], ctx = { console, Map, Set, Promise, JSON, Object, Array, String, Number, Math, Date, setTimeout, clearTimeout,
    Pool: { forgetDrawing: (was, now) => { forgot.push([was.sku, now.charmHash]); return new Set([String(was.charmHash)]); } }, agent: (o, k, t) => said.push(t), heldLater() {}, redrawLater() {} };
  vm.createContext(ctx);
  vm.runInContext(REDRAW.replace('let redrawTimer = 0, redrawChain = Promise.resolve();', 'let redrawTimer = 0, redrawChain = null;') + '\nconst heldWait = new Set(); this.__r = { redrawNoted, redrawWait, heldWait };', ctx);
  const prev = new Map([['KIWI FRUIT', A]]), next = new Map([['KIWI FRUIT', a]]);
  const n1 = ctx.__r.redrawNoted(prev, next);
  ok('P1 a repository-only update makes no open piece again on any computer (nothing queued)', n1 === 0 && ctx.__r.redrawWait.size === 0, { n1, waiting: [...ctx.__r.redrawWait.keys()] });
  ok('P2 the old drawing is forgotten, so the next piece made takes the new one', forgot.some(f => f[0] === 'KIWI FRUIT' && f[1] === 'new2'), forgot);
  const n2 = ctx.__r.redrawNoted(new Map([['KIWI FRUIT3', Object.assign({}, A, { sku: 'KIWI FRUIT3' })]]), new Map([['KIWI FRUIT3', c]]));
  ok('P3 an update from an order\'s piece still makes the open pieces again, as before', n2 === 1 && ctx.__r.redrawWait.has('KIWI FRUIT3'), { n2 });

  /* W */
  const repo = read('charm-nest-ce-repo.js');
  ok('W1 the editor opened from the repository asks for keepPlaced; from an order it does not', /keepPlaced: st\.id\.kind !== 'order'/.test(repo));
  ok('W2 with keepPlaced the page sends it to the repository and asks the cloud for no remake of the open orders', /\.\.\.\(spec\.keepPlaced \? \{ keepPlaced: true \} : \{\}\)/.test(br) && /if \(!spec\.keepPlaced && !B\.run && typeof window\.CNRelayAsk === "function"\) window\.CNRelayAsk\(\{ type: "keepsync"/.test(br));
  ok('W3 the person is told: future orders take it, orders already bought keep theirs', /orders already bought keep the drawing they have/.test(repo));
  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})();
