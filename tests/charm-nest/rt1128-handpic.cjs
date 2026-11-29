/* HANDPIC (Paul, 28 Nov 2026, released orders 4222446952 COMEDY_88846, 4223725716 STAR_36989, 4224928484 KIWI FRUIT, 4225431882 RUNNING HORSE2, 4224339537 UMBRELLA (SHAPE), all 14k gold:
   "Why are the vector charm images missing from these orders. All of them have matching SKU charms from our repo"). Each line was completed by hand (Custom Orders, its QR label printed by
   Michelle_R), so the intake reads it as noDesign (no charm is cut for it), and the picture code drew nothing for any noDesign line: "No vector available". Paul, the same day: "irrespective of the
   reason, the vector thumbnail should never disappear".
   Node only, offline: node tests/charm-nest/rt1128-handpic.cjs [path of another charm-nest-bridge.js, to run the same checks on it]
   The page's own picture module (ListMedia, sliced out of charm-nest-bridge.js) runs in a vm over a small stand-in box. Stand-ins: the repo (Master.entryFor: the five SKUs and a few more),
   the drawing (Pool.masterPreview: a picture named after the design it draws), the box (the order list's / order window's Vector design box).
     A · the five live lines as the page holds them (their spec read on production, read-only): the box shows the repo design's picture, never "No vector available"; its key names it
     B · every other reason a line is noDesign (chain only, the no-design list) keeps its repo design's picture too; the Release Hold question (designs) is unchanged
     C · what has no repo picture, as before: an own-design listing (add-on, pre-made: "Do not match this SKU with a repo charm"), a design the repo does not hold
     D · an ordinary line is drawn as before */
'use strict';
const fs = require('fs'), path = require('path'), vm = require('vm');
const ROOT = path.join(__dirname, '..', '..');
const BRIDGE = process.argv[2] ? path.resolve(process.argv[2]) : path.join(ROOT, 'charm-nest-bridge.js');
let passed = 0, failed = 0;
const ok = (name, cond, detail) => { console.log((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail).slice(0, 600))); if (cond) passed++; else failed++; };
const src = fs.readFileSync(BRIDGE, 'utf8');
const between = (s, a, b) => { const i = s.indexOf(a); if (i < 0) return null; const j = s.indexOf(b, i); return j < 0 ? null : s.slice(i, j); };
const EAR = between(src, 'function earPairRow(row) {', '/** What an earring pair line');
const LM = between(src, 'const ListMedia = window.ListMedia = (() => {', 'window.PieceMedia =');
ok('0 the page\'s picture module is there (charm-nest-bridge.js: ListMedia, earPairRow)', !!LM && !!EAR, { LM: !!LM, EAR: !!EAR });

/* ── the repo: the five designs as the live library has them, and a few more ── */
const REPO = new Map(['COMEDY_88846', 'STAR_36989', 'KIWI FRUIT', 'RUNNING HORSE2', 'UMBRELLA (SHAPE)', 'HUGGIE_3722', 'DAINTY_1450', 'HEART_1'].map(k => [k, { sku: k, aiPath: 'masters/' + k + '.ai', charmHash: 'h-' + k, updatedAt: 1 }]));
const drawn = [];
const Master = { entryFor: s => REPO.get(String(s || '').toUpperCase()) || null, fetchEntry: async s => REPO.get(String(s || '').toUpperCase()) || null };
const Pool = {
  masterPreview: async (e, size, big, ro) => { drawn.push(e.sku); return 'data:image/png;base64,PIC:' + e.sku; },
  masterFront: async (e, size, px, ro) => { drawn.push(e.sku); return 'data:image/png;base64,PIC:' + e.sku; },
  charmOf: () => null, previewIds: () => [], previewCharmOf: () => null, sizeEntry: e => e,
};
/* ── the box (the Orders list row's / the order window's Vector design) and the page around it ── */
function box() {
  const attrs = new Map([['data-vector', ''], ['aria-label', 'Vector design']]);
  return { attrs, kids: [], innerHTML: '', _text: '', dataset: {}, isConnected: true, title: '',
    get textContent() { return this._text; }, set textContent(v) { this._text = String(v); this.kids = []; },
    setAttribute(k, v) { attrs.set(k, String(v)); }, getAttribute(k) { return attrs.has(k) ? attrs.get(k) : null; }, removeAttribute(k) { attrs.delete(k); }, hasAttribute(k) { return attrs.has(k); },
    getClientRects() { return [{}]; }, closest() { return null; }, querySelector(q) { return /img/.test(q) && this.kids.some(k => k.tag === 'img') ? this.kids[0] : null; },
    appendChild(k) { this.kids.push(k); }, replaceChildren(...k) { this.kids = k; this._text = ''; }, clientWidth: 104, clientHeight: 104 };
}
const sandbox = {
  console, setTimeout, clearTimeout, setInterval, clearInterval, Promise, JSON, Map, Set, WeakMap, Object, Array, String, Number, Math, Date, Error, encodeURIComponent,
  localStorage: { length: 0, key: () => null, removeItem() {}, getItem: () => null },
  document: { hidden: false, addEventListener() {}, querySelectorAll: () => [], createElement: tag => { const k = { tag, set src(v) { this._src = v; setTimeout(() => this.onload && this.onload(), 0); }, get src() { return this._src; } }; return k; } },
  Image: function () {}, requestAnimationFrame: f => setTimeout(f, 0),
  Master, Pool, Orders: { rows: () => [] }, Engrave: { renderFront: () => null }, P: {}, ListZoom: { bind() {}, detach() {}, clean() {} },
  api: async () => ({}), cors: u => u, el: () => ({}), esc: s => String(s), O: {}, B: { pool: { rows: new Map() } },
};
sandbox.window = sandbox; sandbox.addEventListener = () => {};
vm.createContext(sandbox);
let L = null;
try { vm.runInContext(EAR + '\n' + LM + '\nthis.__LM = ListMedia;', sandbox, { filename: 'ListMedia' }); L = sandbox.__LM; } catch (e) { ok('0b the module runs', false, String(e && e.stack || e).slice(0, 400)); }
const settle = () => new Promise(r => setTimeout(r, 30));
async function shown(row) { const h = box(); L.vectorInto(h, row); for (let i = 0; i < 20 && h.getAttribute('aria-busy') === 'true'; i++) await settle(); await settle(); const img = h.kids.find(k => k.tag === 'img'); return { text: h.textContent, img: img ? img.src : null }; }

/* ── the five lines as production holds them (read on the live page, 28 Nov 2026: Orders.rows(), read-only) ── */
const hand = (rid, tid, sku, design, mat, form, extra) => ({ key: rid + '_' + tid, state: 'skipped', reason: 'no charm made: skipped at Release Hold by Michelle_R', poolIds: [], problems: [],
  order: { receiptId: rid }, line: { sku, receiptId: rid, transactionId: tid, quantity: 1 },
  spec: Object.assign({ designSku: design, skuSource: 'transaction', material: mat, form, size: null, noDesign: true, noDesignWhy: 'completed by hand (Custom Orders)', lineForm: 'necklace', designForm: 'unknown', pieceCount: 1, problems: [], options: [], pair: { kind: 'single' },
    customDone: { category: 'Held', state: 'completed', how: 'print', completedBy: 'Michelle_R', completedAt: 1795718177282, key: rid + '_' + tid, receiptId: rid, transactionId: tid, sku: design, hasLabel: true } }, extra || {}) });
const FIVE = [
  hand('4222446952', '5278169216', 'Comedy_88846', 'COMEDY_88846', 'gold14k', null),
  hand('4223725716', '5279242427', 'Star_36989', 'STAR_36989', 'gold14k', null),
  hand('4224928484', '5281085081', 'KIWI FRUIT', 'KIWI FRUIT', 'gold14k', 'charm'),
  hand('4225431882', '5281979538', 'Running Horse2-CO', 'RUNNING HORSE2', 'gold14k', 'charm', { skuSource: 'variation' }),
  hand('4224339537', '5282531532', 'Umbrella (Shape)', 'UMBRELLA (SHAPE)', 'gold14k', null),
];

(async () => {
  if (!L) { console.log(`\n${passed} passed, ${failed + 1} failed`); process.exit(1); }
  /* A */
  for (const r of FIVE) {
    const s = await shown(r), want = 'data:image/png;base64,PIC:' + r.spec.designSku;
    ok(`A ${r.key} ${r.spec.designSku}: the Vector design box shows the repo design, not "No vector available"`, s.img === want && !/No vector available/.test(s.text), s);
    ok(`A ${r.key}: its picture key names that design`, L.vectorKey(r).startsWith('sku:' + r.spec.designSku + '|'), L.vectorKey(r));
    ok(`A ${r.key}: the hover card / station picture (vectorThumb) is that design too`, (await L.vectorThumb(r)) === want);
  }
  /* B */
  const plain = (extra, line) => ({ key: 'X_' + Math.random().toString(36).slice(2), state: 'noDesign', poolIds: [], order: { receiptId: '1' }, line: Object.assign({ sku: 'HEART_1', quantity: 1 }, line || {}), spec: Object.assign({ designSku: 'HEART_1', size: null, pair: { kind: 'single' } }, extra) });
  const done = { state: 'completed', how: 'print', completedBy: 'Michelle_R' };
  const kept = [
    ['chain only (special, not cut), its SKU in the repo', plain({ noDesign: true, noDesignWhy: 'chain only · not laser cut', special: { kind: 'chainOnly', label: 'Chain only', notCut: true, signals: ['title'] } })],
    ['on the no-design list, its SKU in the repo', plain({ noDesign: true, noDesignWhy: 'on the no-design list' })],
    ['a special order completed by hand, its SKU in the repo', plain({ noDesign: true, noDesignWhy: 'completed by hand (Custom Orders)', special: { kind: 'special', label: 'Special order', signals: ['option'] }, customDone: done })],
  ];
  for (const [name, r] of kept) { const s = await shown(r); ok('B ' + name + ': the box keeps its repo design', s.img === 'data:image/png;base64,PIC:HEART_1', s); }
  ok('B the Release Hold question is unchanged: a noDesign line names no design to ask about (designs)', FIVE.concat(kept.map(x => x[1])).every(r => L.designs(r).length === 0), FIVE.concat(kept.map(x => x[1])).map(r => L.designs(r)));
  /* C */
  const none = [
    ['an add-on listing (own design), open', plain({ designSku: 'HUGGIE_3722', ownDesign: true, special: { kind: 'addOn', own: true, label: 'Add-on', signals: ['listing'] } })],
    ['an add-on listing (own design), completed by hand', plain({ designSku: 'HUGGIE_3722', ownDesign: true, noDesign: true, special: { kind: 'addOn', own: true, label: 'Add-on', signals: ['listing'] }, customDone: done })],
    ['a pre-made listing (own design), completed by hand', plain({ designSku: 'DAINTY_1450', ownDesign: true, noDesign: true, special: { kind: 'custom', own: true, label: 'Custom necklace', signals: ['listing'] }, customDone: done })],
    ['completed by hand, its SKU in no master file', plain({ designSku: 'NOT_IN_REPO_1', noDesign: true, customDone: done }, { sku: 'NOT_IN_REPO_1' })],
  ];
  for (const [name, r] of none) { const s = await shown(r); ok('C ' + name + ': no repo picture, "No vector available" as before', s.img === null && s.text === 'No vector available', s); }
  ok('C an own-design listing has no picture key', none.slice(0, 3).every(([, r]) => L.vectorKey(r) === ''), none.map(([n, r]) => [n, L.vectorKey(r)]));
  /* D */
  { const r = plain({ designSku: 'HEART_1' }), s = await shown(r); ok('D an ordinary line is drawn from its repo design, as before', s.img === 'data:image/png;base64,PIC:HEART_1', s); }
  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})();
