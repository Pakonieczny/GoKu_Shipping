/*  charm-nest-solver.js
 *  ═══════════════════════════════════════════════════════════════════════
 *  Raster nesting solver for the Charm Nesting Station.
 *
 *  One file, three hosts: the browser Web Worker (importScripts), Node
 *  (require, for the charmNestSolve-background fallback and the unit test)
 *  and, if ever needed, a plain <script>. No dependencies.
 *
 *  THE SEARCH
 *  Pieces are solid cut silhouettes (bitmaps), largest area first. Neighbour
 *  searches reward distinct nearby charms and close contour contact. A
 *  boundary-aligned construction seed remains among the proposals to avoid
 *  losing capacity to a greedy local optimum; it does not determine the
 *  final quality score. Restarts reshuffle order and angles. Layout selection
 *  preserves piece count and usable offcuts, then rewards measured silhouette
 *  contact with a smaller edge-alignment bonus; final refinement improves both.
 *  Sparse queues instead minimise growth of an occupied strip from the left
 *  (top on portrait stock). Contact breaks ties inside that strip. On a
 *  partial Rose Gold sheet the next green line removes, line by line, all
 *  stock up to the farthest charm. There every other restart also charges
 *  a smaller cost for the area that line would add, so charms settle into
 *  the bays of the previous line instead of leaving gaps along it. Layouts
 *  still rank by charm count and a straight usable front first; the line
 *  area only decides between equal fronts, ahead of contact. A handful
 *  of restarts plus rotation refinement compact the result after all pieces fit, preserving a
 *  rectangular offcut without changing any piece's dimensions or clearance.
 *
 *  This is the contact-scored, multi-resolution search from the design
 *  document. The design document evaluated feasibility with FFT
 *  cross-correlation; this implementation evaluates the identical predicate
 *  with bit-parallel row tests instead:
 *
 *    · the sheet is a packed bitmap (32 cells per word);
 *    · every piece mask is pre-shifted into its 32 sub-word alignments once
 *      per angle, so a candidate position costs one AND per word with an
 *      early exit on the first collision;
 *    · a coarse pass (0.5 px/pt) scans every position exhaustively and keeps
 *      the best-scoring candidates; a fine pass (2 px/pt) tests the exact
 *      dilated masks in a small window around each candidate, so every
 *      committed placement is verified at full resolution — the coarse pass
 *      only decides where to look, never whether a placement is legal.
 *
 *  In JavaScript this runs a full 21-piece trial in about a second, so the
 *  three-minute default budget buys well over a hundred restarts instead of
 *  the dozen an FFT pass affords. Same predicate, same scoring, same
 *  guarantees; different arithmetic.
 *
 *  GUARANTEES
 *    · A committed placement never overlaps another piece or leaves the
 *      inset sheet area, at fine resolution, with each mask dilated by half
 *      the clearance — so any two silhouettes are at least `clearancePt`
 *      apart and every silhouette is at least `insetPt` from the sheet edge.
 *    · Mirroring is never applied. Engraved text must stay readable.
 *    · A piece that fits nowhere is rejected; the sheet continues.
 *    · The run is reproducible from (seed, angle set, clearance, resolution,
 *      piece order). The report carries all of them.
 *  ═══════════════════════════════════════════════════════════════════════ */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory(require("./charm-nest-rose.js"));
  else root.CharmNestSolver = factory(root.CharmNestRose);
})(typeof self !== "undefined" ? self : this, function (Rose) {
  "use strict";

  /* ── seeded RNG (mulberry32) ─────────────────────────────────────────── */
  function rng(seed) {
    let a = (seed >>> 0) || 1;
    return function () {
      a |= 0; a = (a + 0x6D2B79F5) | 0;
      let t = Math.imul(a ^ (a >>> 15), 1 | a);
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
  }

  function popcount32(v) {
    v = v - ((v >>> 1) & 0x55555555);
    v = (v & 0x33333333) + ((v >>> 2) & 0x33333333);
    return (((v + (v >>> 4)) & 0x0F0F0F0F) * 0x01010101) >>> 24;
  }

  /* ── bitmap helpers (Uint8Array, 1 byte per cell) ─────────────────────── */

  /** Rotate a 0/1 bitmap (w×h, y-down) by `deg` clockwise on screen about its
   *  centre. Supersampled 2×2 so thin features survive. Returns the tight
   *  bitmap plus the offset of the tight box from the rotation centre. */
  function rotateBitmap(bits, w, h, deg) {
    const th = deg * Math.PI / 180, c = Math.cos(th), s = Math.sin(th);
    const cx = w / 2, cy = h / 2;
    const W = Math.ceil(Math.abs(w * c) + Math.abs(h * s)) + 2;
    const H = Math.ceil(Math.abs(w * s) + Math.abs(h * c)) + 2;
    const CX = W / 2, CY = H / 2;
    const out = new Uint8Array(W * H);
    const sub = [0.25, 0.75];
    for (let y = 0; y < H; y++) for (let x = 0; x < W; x++) {
      let hit = 0;
      for (const oy of sub) { for (const ox of sub) {
        const dx = x + ox - CX, dy = y + oy - CY;
        // inverse rotation
        const sx = c * dx + s * dy + cx, sy = -s * dx + c * dy + cy;
        const ix = sx | 0, iy = sy | 0;
        if (sx >= 0 && sy >= 0 && ix < w && iy < h && bits[iy * w + ix]) { hit = 1; break; }
      } if (hit) break; }
      if (hit) out[y * W + x] = 1;
    }
    return tight(out, W, H, CX, CY);
  }

  /** Crop to the tight bounding box; report centre offsets. */
  function tight(bits, W, H, CX, CY) {
    let x0 = W, y0 = H, x1 = -1, y1 = -1;
    for (let y = 0; y < H; y++) for (let x = 0; x < W; x++) if (bits[y * W + x]) {
      if (x < x0) x0 = x; if (x > x1) x1 = x; if (y < y0) y0 = y; if (y > y1) y1 = y;
    }
    if (x1 < 0) return { bits: new Uint8Array(0), w: 0, h: 0, cx: 0, cy: 0 };
    const w = x1 - x0 + 1, h = y1 - y0 + 1, out = new Uint8Array(w * h);
    for (let y = 0; y < h; y++) out.set(bits.subarray((y + y0) * W + x0, (y + y0) * W + x0 + w), y * w);
    // centre of rotation relative to the tight box origin
    return { bits: out, w, h, cx: CX - x0, cy: CY - y0 };
  }

  /** Resample a bitmap from `sFrom` px/pt to `sTo` px/pt (any → set). */
  function resample(bits, w, h, sFrom, sTo) {
    const k = sFrom / sTo;
    const W = Math.max(1, Math.ceil(w / k)), H = Math.max(1, Math.ceil(h / k));
    const out = new Uint8Array(W * H);
    // (27 Oct 2026: enlarging reads each pixel from its source, so the mask stays solid. Spreading the source pixels instead left a hole every few
    //  pixels, and verify()'s erosion for a negative clearance then emptied the whole charm: an enlarged charm, or one drawn at under `res` px/pt, overlapped nothing)
    if (k < 1) {
      for (let y = 0; y < H; y++) { const sy = Math.min(h - 1, (y * k) | 0) * w; for (let x = 0; x < W; x++) if (bits[sy + Math.min(w - 1, (x * k) | 0)]) out[y * W + x] = 1; }
      return { bits: out, w: W, h: H };
    }
    for (let y = 0; y < h; y++) {
      const ty = Math.min(H - 1, (y / k) | 0);
      for (let x = 0; x < w; x++) if (bits[y * w + x]) out[ty * W + Math.min(W - 1, (x / k) | 0)] = 1;
    }
    return { bits: out, w: W, h: H };
  }

  /** Disc dilation by r cells; the box grows by r on every side. */
  function dilate(bits, w, h, r) {
    if (r <= 0) return { bits: bits.slice(), w, h };
    const W = w + 2 * r, H = h + 2 * r, out = new Uint8Array(W * H);
    const offs = [];
    for (let dy = -r; dy <= r; dy++) for (let dx = -r; dx <= r; dx++) if (dx * dx + dy * dy <= r * r + r) offs.push([dx, dy]);
    // A disc dilation of a set is the set itself plus discs at its boundary
    // pixels, so interior pixels only copy themselves.
    for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) if (bits[y * w + x]) {
      const interior = x > 0 && y > 0 && x < w - 1 && y < h - 1 && bits[y * w + x - 1] && bits[y * w + x + 1] && bits[(y - 1) * w + x] && bits[(y + 1) * w + x];
      if (interior) { out[(y + r) * W + (x + r)] = 1; continue; }
      for (let i = 0; i < offs.length; i++) out[(y + r + offs[i][1]) * W + (x + r + offs[i][0])] = 1;
    }
    return { bits: out, w: W, h: H };
  }

  /** Ring = dilate(mask, r) minus mask. Same box as the dilation. */
  function ring(bits, w, h, r) {
    const d = dilate(bits, w, h, r);
    for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) if (bits[y * w + x]) d.bits[(y + r) * d.w + (x + r)] = 0;
    return d;
  }

  /** Disc erosion by r cells (the box shrinks by r on every side). */
  // (MCINSTANT, 28 Oct 2026: the same disc, read a row at a time: each row of the disc is one run of pixels, counted from the row's running sum, so a pixel costs 2r+1 reads, not
  //  the ~r² of testing every offset (r = 7 at the verifier's 6 px/pt: 15 reads, not ~160). Exactly the same pixels: a run must lie inside the bitmap and be all set)
  function erode(bits, w, h, r) {
    if (r <= 0) return { bits: bits.slice(), w, h };
    const W = Math.max(1, w - 2 * r), H = Math.max(1, h - 2 * r), out = new Uint8Array(W * H), R2 = r * r + r;
    const half = new Int32Array(2 * r + 1);
    for (let dy = -r; dy <= r; dy++) { let hw = 0; while ((hw + 1) * (hw + 1) + dy * dy <= R2) hw++; half[dy + r] = hw; }
    const w1 = w + 1, P = new Int32Array(w1 * h);
    for (let y = 0; y < h; y++) { let n = 0; for (let x = 0; x < w; x++) { n += bits[y * w + x] ? 1 : 0; P[y * w1 + x + 1] = n; } }
    for (let y = 0; y < H; y++) for (let x = 0; x < W; x++) {
      let ok = 1;
      for (let dy = -r; dy <= r; dy++) {
        const sy = y + r + dy, hw = half[dy + r], a = x + r - hw, b = x + r + hw;
        if (sy < 0 || sy >= h || a < 0 || b >= w || P[sy * w1 + b + 1] - P[sy * w1 + a] !== b - a + 1) { ok = 0; break; }
      }
      out[y * W + x] = ok;
    }
    return { bits: out, w: W, h: H };
  }
  function areaOf(bits) { let n = 0; for (let i = 0; i < bits.length; i++) n += bits[i]; return n; }

  /* ── the writer's shrink (job.writeScale), 25 Oct 2026 ─────────────────────
     The page writes every placed charm shrunk about its own centre (CHARM_SCALE 0.971: finishNest → buildSheet), after the
     nest and its checks. For two charms A, B shrunk by s about their centres cA, cB that is the same as moving B by
     (1/s − 1)(cB − cA) against A unshrunk: away from A when A's centre lies behind A's own edge (most charms), but INTO A when
     B sits within A's reach — in the gap of a two-part charm (a merged fragment: the e2e's heart + circle is 247 pt wide with
     its centre in the empty gap) or deep in a concavity — up to 3 % of the centre distance, ~3 pt there, against the ~1 pt of
     stroke the nest lets two outlines share. The nest and verify() passed and the render check of the written file flagged
     the pair (e2e: 42 px, TEST-GF-sheet-01 ↔ TEST-GF-sheet-10). With job.writeScale the solver nests each piece as its
     silhouette united with its own shrunk copy (same bitmap, same centre, so every placement reads as before): two such
     masks apart means the written, shrunk charms are apart as well as the full-size ones, whatever the neighbour's centre.
     A charm its centre sees whole (a disc, tag, star, heart) holds its shrunk copy already: its mask does not change.
     verify() checks the charms at the size written. No writeScale (or 1): nothing changes anywhere.              */
  function writeScaleOf(job) { const s = +(job && job.writeScale); return s > 0 && s < 1 ? s : 1; }
  /** bits ∪ (bits shrunk by s about the bitmap's centre, the centre every rotation and placement uses), sampled 2×2 per pixel. */
  function shrinkUnion(bits, w, h, s) {
    const out = bits.slice(), cx = w / 2, cy = h / 2, k = 1 / s, sub = [0.25, 0.75];
    for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) {
      if (out[y * w + x]) continue;
      let hit = 0;
      for (const oy of sub) { for (const ox of sub) {
        const sx = cx + (x + ox - cx) * k, sy = cy + (y + oy - cy) * k, ix = sx | 0, iy = sy | 0;
        if (sx >= 0 && sy >= 0 && ix < w && iy < h && bits[iy * w + ix]) { hit = 1; break; }
      } if (hit) break; }
      if (hit) out[y * w + x] = 1;
    }
    return out;
  }
  /** The job with each piece's bits replaced by shrinkUnion once (marked, so the append's inner solve does not grow it again). */
  function withWriteShrink(job) {
    const s = writeScaleOf(job);
    if (s === 1 || !Array.isArray(job.pieces)) return job;
    return { ...job, pieces: job.pieces.map(p => !p || !p.bits || p.writeShrunk === s ? p : { ...p, bits: shrinkUnion(p.bits, p.w, p.h, s), writeShrunk: s }) };
  }

  /* ── packed masks: 32 pre-shifted copies ───────────────────────────────── */
  function packShifted(bits, w, h) {
    const words = ((w + 31) >> 5) + 1;                 // +1 so a shift never overflows
    const variants = new Array(32);
    for (let s = 0; s < 32; s++) {
      const arr = new Uint32Array(words * h);
      for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) if (bits[y * w + x]) {
        const px = x + s; arr[y * words + (px >> 5)] |= (1 << (px & 31)) >>> 0;
      }
      variants[s] = arr;
    }
    return { variants, words, w, h, cells: areaOf(bits) };
  }

  /* ── one resolution level of the sheet ─────────────────────────────────── */
  function Grid(W, H) {
    this.W = W; this.H = H; this.words = (W + 31) >> 5;
    this.occ = new Uint32Array(this.words * H);     // 1 = material or out of bounds
    this.free = new Uint8Array(W * H);               // 1 = free cell inside the sheet (for pocket search)
  }
  Grid.prototype.set = function (x, y) { this.occ[y * this.words + (x >> 5)] |= (1 << (x & 31)) >>> 0; this.free[y * this.W + x] = 0; if (this.material) this.material.set(x, y); };
  Grid.prototype.get = function (x, y) { return (this.occ[y * this.words + (x >> 5)] >>> (x & 31)) & 1; };
  Grid.prototype.clone = function () { const g = new Grid(this.W, this.H); g.occ.set(this.occ); g.free.set(this.free); if (this.sat) g.sat = this.sat.slice(); if (this.material) g.material = this.material.clone(); if (this.parts) g.parts = this.parts.slice(); g.walls = this.walls; g.materialOnly = this.materialOnly; g.remnant = this.remnant; g.corners = this.corners; g.cornerOnly = this.cornerOnly; return g; };
  Grid.prototype.trackMaterial = function (owners = false) { this.walls = new Grid(this.W, this.H); this.walls.occ.set(this.occ); this.walls.materialOnly = true; this.material = new Grid(this.W, this.H); this.material.materialOnly = true; if (owners) this.parts = []; return this; };
  /** Legal position test: no overlap between the packed mask and the grid. */
  Grid.prototype.fits = function (pm, x, y) {
    if (x < 0 || y < 0 || x + pm.w > this.W || y + pm.h > this.H) return false;
    const v = pm.variants[x & 31], wx = x >> 5, gw = this.words, mw = pm.words, occ = this.occ;
    const wmax = Math.min(mw, gw - wx);
    for (let r = 0; r < pm.h; r++) {
      const gi = (y + r) * gw + wx, mi = r * mw;
      for (let k = 0; k < wmax; k++) if (occ[gi + k] & v[mi + k]) return false;
    }
    return (!this.remnant || !pm.outline || clearOfRemnant(this.remnant, pm.outline, x, y)) && (!this.corners || !pm.outline || clearOfCorners(this.corners, pm.outline, x, y));
  };
  /** (CORNERS) Whether the whole outline of an eroded mask at x, y comes into a corner keep-out (the words of a refusal). */
  Grid.prototype.cornersBlock = function (pm, x, y) { return !!(this.corners && pm.outline && !clearOfCorners(this.corners, pm.outline, x, y)); };
  /** (CORNERS) A pinned piece, a placement already made, is held to everything but the corner triangles: it keeps its spot (verify flags it). */
  Grid.prototype.fitsPinned = function (pm, x, y) {
    if (this.fits(pm, x, y)) return true;
    const only = this.cornerOnly; if (!only || x < 0 || y < 0 || x + pm.w > this.W || y + pm.h > this.H) return false;
    const v = pm.variants[x & 31], wx = x >> 5, gw = this.words, mw = pm.words, occ = this.occ, wmax = Math.min(mw, gw - wx);
    for (let r = 0; r < pm.h; r++) { const gi = (y + r) * gw + wx, mi = r * mw; for (let k = 0; k < wmax; k++) if ((occ[gi + k] & ~only[gi + k]) & v[mi + k]) return false; }
    return !this.remnant || !pm.outline || clearOfRemnant(this.remnant, pm.outline, x, y);
  };
  /* Rose Gold stock that is already cut away is tested against the whole
     silhouette, not only the eroded mask. Erosion can erase a thin part such
     as a jump ring entirely, and no pad around the removed stock stands in
     for a part the mask no longer has. front[i] is how many cells of line i
     are removed (with the pad); outline holds the silhouette's first filled
     cell on each row and column, in the eroded mask's frame.               */
  const NO_CELL = 0x3fffffff;
  function remnantFront(profile, res, pad, W, H) {
    const n = profile.axis === "x" ? H : W, front = new Int32Array(n);
    for (let i = 0; i < n; i++) { const f = Rose.frontier(profile, i / res, (i + 1) / res, pad); front[i] = f > 0 ? Math.ceil(f * res) : 0; }
    return { axis: profile.axis, front };
  }
  function outlineEdges(bits, w, h, off) {
    const rows = new Int32Array(h).fill(NO_CELL), cols = new Int32Array(w).fill(NO_CELL);
    const ends = new Int32Array(h).fill(NO_CELL);   // (CORNERS: the last filled cell of each row too, for the right-hand corners)
    for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) if (bits[y * w + x]) { if (rows[y] === NO_CELL) rows[y] = x; if (cols[x] === NO_CELL) cols[x] = y; ends[y] = x; }
    return { off, rows, cols, ends };
  }
  // The eroded mask already keeps an ordinary edge `pad` from the removed stock, so its silhouette stays `pad` less the erosion away.
  function outlinePad(pad, erodeFine, res) { return Math.max(0, pad - erodeFine / res); }
  function fineMask(eroded, rot, erodeFine) { const pm = packShifted(eroded.bits, eroded.w, eroded.h); if (erodeFine) pm.outline = outlineEdges(rot.bits, rot.w, rot.h, -erodeFine); return pm; }
  function clearOfRemnant(rem, u, x, y) {
    const f = rem.front, n = f.length, ox = x + u.off, oy = y + u.off;
    if (rem.axis === "x") { for (let r = 0; r < u.rows.length; r++) { const g = oy + r; if (g >= 0 && g < n && ox + u.rows[r] < f[g]) return false; } }
    else for (let c = 0; c < u.cols.length; c++) { const g = ox + c; if (g >= 0 && g < n && oy + u.cols[c] < f[g]) return false; }
    return true;
  }
  /* ── CORNERS (Paul, 9 Nov 2026: "on the four corners of the sheet, I need you to leave a triangle shape area that is 1.5 x 1.5 mm in the X and Y direction") ──
     At each corner of the PHYSICAL sheet (the stock's own corners, not the inset line) a right triangle whose legs run sheet.cornerPt along both edges (default
     1.5 mm: CORNER_DEFAULT_PT; the page's Settings, beside the inset and clearance, and every job the page makes carries it) is kept out: no charm's outline, its clearance or anything cut or engraved goes in it. It is no
     cut: only a keep-out, like metal already removed. A job without cornerPt (one made before the rule, a test of something else) has none. A piece pinned
     where it stands (a placement already made) keeps its spot even in a corner: only new placements follow the rule, and verify() flags it (cornerPx, cornerIds). A remnant (Rose Gold, 10K, 14K) keeps it at each stock corner that is still metal. sheet.cornerFrame
     {x, y, wPt, hPt}: the stock's rectangle in this sheet's frame, when the sheet checked is a part of it (Manual Control's local check); the sheet itself otherwise. */
  const CORNER_DEFAULT_PT = 1.5 * 72 / 25.4;
  function cornerLegPt(sheet) { const v = sheet ? sheet.cornerPt : null; return v == null || v === "" || !Number.isFinite(+v) ? 0 : Math.max(0, +v); }
  /** The keep-out triangles: [{ x, y, sx, sy, c }], (x, y) the stock's corner, (sx, sy) the way into the sheet, c the legs (pt). */
  function cornerTriangles(sheet) {
    const c = cornerLegPt(sheet); if (!sheet || !(c > 0)) return [];
    const f = sheet.cornerFrame || { x: 0, y: 0, wPt: +sheet.wPt, hPt: +sheet.hPt }, out = [], e = .01;
    if (!(f.wPt > 0 && f.hPt > 0)) return [];
    for (const [ix, iy] of [[0, 0], [1, 0], [0, 1], [1, 1]]) {
      const x = f.x + ix * f.wPt, y = f.y + iy * f.hPt;
      // (a corner already cut away is no metal: the cut keeps charms off it, and the stock has no corner there)
      if (sheet.remnant && Rose.intersects(sheet.remnant, ix ? x - e : x, iy ? y - e : y, e, e)) continue;
      out.push({ x, y, sx: ix ? -1 : 1, sy: iy ? -1 : 1, c });
    }
    return out;
  }
  /** Whether the box [x0,x1] × [y0,y1] (pt) comes into a corner triangle, or within pad of it. Only the stock's own area counts. */
  function boxInCorner(tris, x0, y0, x1, y1, pad) {
    for (const t of tris) {
      const ua = (x0 - t.x) * t.sx, ub = (x1 - t.x) * t.sx, va = (y0 - t.y) * t.sy, vb = (y1 - t.y) * t.sy;
      if (Math.max(ua, ub) <= 0 || Math.max(va, vb) <= 0) continue;   // (wholly off the stock on that side)
      const u = Math.max(0, Math.min(ua, ub)), v = Math.max(0, Math.min(va, vb));
      if (u + v < t.c - 1e-9) return true;
      if (pad > 0) { const s = Math.max(0, Math.min(1, (v - u + t.c) / (2 * t.c))); if (Math.hypot(u - t.c * (1 - s), v - t.c * s) < pad - 1e-9) return true; }
    }
    return false;
  }
  /** Fill every cell of a grid (res cells a point) that comes within pad of a corner triangle, as wall. → the triangles stamped */
  function stampCorners(grid, tris, res, pad) {
    for (const t of tris) {
      const r = t.c + pad, X0 = Math.max(0, Math.floor((t.sx > 0 ? t.x : t.x - r) * res)), X1 = Math.min(grid.W, Math.ceil((t.sx > 0 ? t.x + r : t.x) * res));
      const Y0 = Math.max(0, Math.floor((t.sy > 0 ? t.y : t.y - r) * res)), Y1 = Math.min(grid.H, Math.ceil((t.sy > 0 ? t.y + r : t.y) * res));
      for (let y = Y0; y < Y1; y++) for (let x = X0; x < X1; x++) if (boxInCorner([t], x / res, y / res, (x + 1) / res, (y + 1) / res, pad)) { grid.set(x, y); grid.free[y * grid.W + x] = 0; }
    }
    return tris;
  }
  // a grid's corners, kept on it for the outline test below (an eroded mask can lose a thin part that the whole outline still has: see remnantFront)
  function gridCorners(tris, res) { return tris.length ? { tris, res, pad: .5 / res, reach: Math.max(...tris.map(t => t.c)) + 1 / res } : null; }
  // half a cell more than the clearance asks: a cell of the grid is a position as near as half a cell to the outline the verifier draws
  function cornerPadPt(halfGapCells, res) { return (halfGapCells + .5) / res; }
  function clearOfCorners(cn, u, x, y) {
    const res = cn.res, ox = x + u.off, oy = y + u.off, H = u.rows.length;
    // (SEARCHFAST, 11 Dec 2026: an outline whose whole box keeps off every corner does so in every row: most positions of a sheet are told here, at once. The same answer as the rows')
    let bx = u.cornerBox; if (!bx) { let a = Infinity, b = -Infinity; for (let r = 0; r < H; r++) if (u.rows[r] !== NO_CELL) { if (u.rows[r] < a) a = u.rows[r]; if (u.ends[r] > b) b = u.ends[r]; } bx = u.cornerBox = { a, b }; }
    if (bx.b < bx.a) return true;
    const X0 = (ox + bx.a - 1) / res, X1 = (ox + bx.b + 2) / res, Y0 = (oy - 1) / res, Y1 = (oy + H + 1) / res;
    let near = false;
    for (const t of cn.tris) {
      const ul = Math.min((X0 - t.x) * t.sx, (X1 - t.x) * t.sx), vl = Math.min((Y0 - t.y) * t.sy, (Y1 - t.y) * t.sy), far = t.c + cn.pad + 2 / res;
      if (ul < far && vl < far) { near = true; break; }
    }
    if (!near) return true;
    for (let r = 0; r < H; r++) {
      const a = u.rows[r]; if (a === NO_CELL) continue;
      const gy = (oy + r) / res, x0 = (ox + a) / res, x1 = (ox + u.ends[r] + 1) / res;
      for (const t of cn.tris) {
        if (Math.abs(gy - t.y) > cn.reach + 1 / res) continue;
        const near = Math.abs(x0 - t.x) < Math.abs(x1 - t.x) ? x0 : x1 - 1 / res;   // the row's cell nearest that corner
        if (boxInCorner([t], near, gy, near + 1 / res, gy + 1 / res, cn.pad)) return false;
      }
    }
    return true;
  }
  /** Count overlapping cells (used for coarse tolerance + contact scoring). */
  Grid.prototype.overlap = function (pm, x, y, limit) {
    const v = pm.variants[x & 31], wx = x >> 5, gw = this.words, mw = pm.words, occ = this.occ;
    let n = 0;
    for (let r = 0; r < pm.h; r++) {
      const gy = y + r; if (gy < 0 || gy >= this.H) { if (!this.materialOnly) n += pm.cells; if (n > limit) return n; continue; }
      const gi = gy * gw + wx, mi = r * mw;
      for (let k = 0; k < mw; k++) {
        const gk = wx + k; const g = (gk < 0 || gk >= gw) ? (this.materialOnly ? 0 : 0xFFFFFFFF) : occ[gi + k];
        const a = g & v[mi + k]; if (a) { n += popcount32(a); if (n > limit) return n; }
      }
    }
    return n;
  };
  Grid.prototype.stamp = function (bits, w, h, x, y, id) {
    for (let r = 0; r < h; r++) for (let c = 0; c < w; c++) if (bits[r * w + c]) this.set(x + c, y + r);
    if (this.parts) { const grid = new Grid(w, h); grid.materialOnly = true; grid.stamp(bits, w, h, 0, 0); this.parts.push({x,y,w,h,grid,id}); }
  };
  /** Summed-area table of occupancy; cells outside the grid count as occupied. */
  Grid.prototype.buildSAT = function () {
    const W = this.W, H = this.H, S = this.sat || (this.sat = new Int32Array((W + 1) * (H + 1)));
    for (let y = 1; y <= H; y++) { let row = 0; for (let x = 1; x <= W; x++) { row += this.get(x - 1, y - 1); S[y * (W + 1) + x] = S[(y - 1) * (W + 1) + x] + row; } }
    if (this.material) this.material.buildSAT();
    return S;
  };
  Grid.prototype.boxSum = function (x0, y0, x1, y1) {   // half-open [x0,x1) × [y0,y1)
    const W = this.W, H = this.H, S = this.sat;
    const cx0 = Math.max(0, x0), cy0 = Math.max(0, y0), cx1 = Math.min(W, x1), cy1 = Math.min(H, y1);
    let inside = 0;
    if (cx1 > cx0 && cy1 > cy0) inside = S[cy1 * (W + 1) + cx1] - S[cy0 * (W + 1) + cx1] - S[cy1 * (W + 1) + cx0] + S[cy0 * (W + 1) + cx0];
    const total = (x1 - x0) * (y1 - y0), clipped = Math.max(0, cx1 - cx0) * Math.max(0, cy1 - cy0);
    return inside + (this.materialOnly ? 0 : total - clipped); // only the collision grid treats outside as wall
  };
  Grid.prototype.freeCells = function () { let n = 0; const f = this.free; for (let i = 0; i < f.length; i++) n += f[i]; return n; };
  /** Largest axis-aligned empty rectangle (histogram/stack method). */
  Grid.prototype.largestPocket = function () {
    const W = this.W, H = this.H, f = this.free, hgt = new Int32Array(W);
    let best = { area: 0, x: 0, y: 0, w: 0, h: 0 };
    const stack = new Int32Array(W + 1);
    for (let y = 0; y < H; y++) {
      for (let x = 0; x < W; x++) hgt[x] = f[y * W + x] ? hgt[x] + 1 : 0;
      let sp = 0;
      for (let x = 0; x <= W; x++) {
        const cur = x < W ? hgt[x] : 0;
        while (sp > 0 && hgt[stack[sp - 1]] >= cur) {
          const hh = hgt[stack[--sp]];
          const left = sp > 0 ? stack[sp - 1] + 1 : 0;
          const ww = x - left, area = ww * hh;
          if (area > best.area) best = { area, x: left, y: y - hh + 1, w: ww, h: hh };
        }
        stack[sp++] = x;
      }
    }
    return best;
  };

  /* ── main solve ─────────────────────────────────────────────────────────── */

  /**
   * @param {object} job
   *   sheet        {wPt, hPt, insetPt}
   *   clearancePt  gap guaranteed between any two silhouettes
   *   angles       degrees, e.g. [0,30,...,330]  (never mirrored)
   *   fineRes      px/pt for the exact pass (default 2)
   *   coarseRes    px/pt for the candidate pass (default 0.5)
   *   timeBudgetMs total wall time (default 180 000)
   *   maxTrials    restart cap (default 400)
   *   seed         integer
   *   pieces       [{id, w, h, scale, bits(Uint8Array 0/1), areaPt2, pinned?:{cxPt,cyPt,angle}}]
   * @param {object} cb   optional callbacks:
   *   onStage(stage, done, total)  onPlaced(placement, trial)  onReject(id, trial)
   *   onTrial(summary)  onBest(layout)  shouldStop()  yield()  (async, lets a stop arrive)
   */
  // Search records own every rotation mask. Only layout data may leave the
  // solver: cloning the records for previews/checkpoints multiplies that memory.
  function publicLayout(layout) {
    if (!layout) return layout;
    const { grids, rec, ...out } = layout;
    out.placements = (layout.placements || []).map(p => ({ ...p }));
    for (const key of ["rejects", "capped", "liftedForOrders", "pocketFilled"]) if (Array.isArray(layout[key])) out[key] = layout[key].slice();
    if (layout.pocket) out.pocket = { ...layout.pocket };
    if (layout.pairing) out.pairing = { ...layout.pairing, split: layout.pairing.split.slice(), near: { ...layout.pairing.near } };
    if (layout.unjam) out.unjam = { ...layout.unjam, moved: layout.unjam.moved.slice(), filled: layout.unjam.filled.slice(), tries: layout.unjam.tries.map(t => ({ ...t })) };
    if (layout.params) out.params = { ...layout.params, ...(layout.params.angles ? { angles: layout.params.angles.slice() } : {}), ...(layout.params.pieceOrder ? { pieceOrder: layout.params.pieceOrder.slice() } : {}) };
    return out;
  }
  // ── pairs: earrings sold as a left and a right, matching or of two different charms (Paul, 9 Oct 2026) ──────────────────────
  // A pair is two ordinary pieces (own bitmap, own id) that carry `group` (the order line they belong to), `side`
  // ("L" or "R") and `near`. Every path of this solver already seats the pieces that share an `order` together or turns them
  // away together; linkGroups makes `group` count too, whatever order key the page gave, and `near` asks the careful pass to seat a
  // piece close to the others of its group. A piece without these fields is nested exactly as before.
  // The Right earring of a pair is the Left turned over about the vertical axis (Paul, 9 Oct 2026, 18:47): the page
  // hands the solver that outline as the piece's own bits (flag `mirror` says so). The solver rotates pieces and never
  // turns one over, and every variant is made from the piece's own bits (nothing is shared between two pieces), so a Right is
  // always placed as the image of its Left under whatever rotation each has.
  const PAIR_FLAG = "mirror";   // the information flag of a piece whose bits are the Right earring's (turned over) outline
  /** The pair fields of a charm (what the page keeps: groupKey or orderInfo, side, bodyIndex) as job-piece fields; {} for any other charm. A job piece gives its own back. */
  function pairFields(c) {
    if (!c) return {};
    const oi = c.orderInfo || null;
    const usable = k => k != null && String(k) !== "" && String(k).split(":")[0] !== "";   // (":" is the pair module's "no key": it must never join pieces of different orders)
    const given = usable(c.groupKey) ? c.groupKey : usable(c.group) ? c.group : null;   // (a charm's groupKey, or a job piece's own group, which this passes on unchanged)
    const side = c.side === "L" || c.side === "R" ? c.side : null;
    // only a piece of a GROUP is told its group from its order line (an earring pair, counted discs / letters / charms of one necklace: groupSize 2 or more, or an ear when it says no size);
    // the copies of a plain quantity-N line each stand alone and are handed to the nester as they always were (Paul 9 Oct, after ADVCOMPAT 2)
    const size = c.groupSize != null && Number.isFinite(+c.groupSize) && +c.groupSize > 0 ? +c.groupSize : 0, grouped = size ? size >= 2 : !!side;
    const group = given != null ? String(given) : grouped && oi && oi.receiptId != null && oi.transactionId != null ? String(oi.receiptId) + ":" + String(oi.transactionId) : null;
    if (group == null && !side) return {};
    const out = {};
    if (group != null) out.group = group;
    if (side) { out.side = side; out.near = true; }
    if (c.near != null) out.near = !!c.near;
    if (c.bodyIndex != null && Number.isFinite(+c.bodyIndex)) out.bodyIndex = +c.bodyIndex;
    if (c.groupSize != null && Number.isFinite(+c.groupSize) && +c.groupSize > 0) out.groupSize = +c.groupSize;
    if (c[PAIR_FLAG] === true) out[PAIR_FLAG] = true;   // (a plain flag: the charm's own bits ARE already the Right's outline; nothing here changes a bitmap)
    return out;
  }
  /** The pair fields a prepared piece keeps: its group, side, body, and whether it asks to be seated near its group (nothing at all for any other piece). */
  function pairKeys(p) {
    if (!p || p.group == null && !p.side) return {};
    const near = p.near != null ? !!p.near : p.side === "L" || p.side === "R";
    return { ...(p.group != null ? { group: String(p.group) } : {}), ...(p.side ? { side: p.side } : {}), ...(p.bodyIndex != null ? { bodyIndex: p.bodyIndex } : {}), ...(p[PAIR_FLAG] ? { [PAIR_FLAG]: true } : {}), near };
  }
  /** The job with the pieces of one `group` brought under one `order` (the first order met), so no path of the solver can part them;
      the same object when every group already shares its order (always, for the page as it is). */
  function linkGroups(job) {
    const pieces = job && job.pieces;
    if (!Array.isArray(pieces) || !pieces.some(p => p && p.group != null)) return job;
    const key = p => p.order || p.id, parent = new Map(), first = new Map();
    const find = k => { let r = k; while (parent.has(r) && parent.get(r) !== r) r = parent.get(r); return r; };
    for (const p of pieces) if (p && !parent.has(key(p))) parent.set(key(p), key(p));
    for (const p of pieces) {
      if (!p || p.group == null) continue;
      if (!first.has(p.group)) { first.set(p.group, key(p)); continue; }
      const a = find(first.get(p.group)), b = find(key(p));
      if (a !== b) parent.set(b, a);
    }
    if (!pieces.some(p => p && find(key(p)) !== key(p))) return job;
    return { ...job, pieces: pieces.map(p => p && find(key(p)) !== key(p) ? { ...p, order: find(key(p)) } : p), pairLinked: true };
  }
  /** Where the groups of two or more pieces stand: seated whole, turned away whole, or (never by this solver) in part. `box(id)` gives a placed piece's box in pt, when known. */
  function pairingOf(pieces, placed, box) {
    const by = new Map();
    for (const p of pieces || []) if (p && p.group != null) (by.get(p.group) || by.set(p.group, []).get(p.group)).push(p);
    let groups = 0, seated = 0, turnedAway = 0; const split = [], gaps = [];
    for (const [g, list] of by) {
      if (list.length < 2) continue;
      groups++;
      const n = list.filter(p => placed.has(p.id)).length;
      if (n === list.length) seated++; else if (n === 0) turnedAway++; else split.push(String(g));
      if (n === list.length && box && list.some(p => p.near === true || p.near == null && (p.side === "L" || p.side === "R"))) {
        const boxes = list.map(p => box(p.id)).filter(Boolean);
        // the worst piece of the group: its gap to the nearest other piece of the group
        if (boxes.length === list.length) gaps.push(Math.max(...boxes.map(a => Math.min(...boxes.filter(b => b !== a).map(b => Math.hypot(Math.max(0, a[0] - b[2], b[0] - a[2]), Math.max(0, a[1] - b[3], b[1] - a[3])))))));
      }
    }
    if (!groups) return null;
    const mm = 25.4 / 72, near = gaps.length ? { n: gaps.length, meanMm: +(gaps.reduce((s, g) => s + g, 0) / gaps.length * mm).toFixed(2), maxMm: +(Math.max(...gaps) * mm).toFixed(2) } : { n: 0, meanMm: 0, maxMm: 0 };
    return { groups, seated, turnedAway, split, near };
  }
  /** A placement's box in pt as the solver reports it, or null when it carries none (a saved placement the page kept without one). */
  const placementBox = pl => pl && [pl.xPt, pl.yPt, pl.xPt + pl.wPt, pl.yPt + pl.hPt].every(Number.isFinite) ? [pl.xPt, pl.yPt, pl.xPt + pl.wPt, pl.yPt + pl.hPt] : null;
  /** A placed piece's laid outline, read from the bits the nester was given: the outline of the piece's silhouette, turned by the placement's angle (a rotation, never a reflection;
   *  the same sense as rotateBitmap, clockwise on the y-down sheet) and put at the placement's centre, as polygons in pt, y UP (opts.sheetHPt: the sheet's height, the y flip is about it;
   *  without it y is simply negated), the outer outline first and the holes after it. The outline is turned as a polygon, not read from the rotated bitmap: rotateBitmap thickens a
   *  shape by up to a pixel in a direction that depends on the angle, which would blur a direction check on a thin design.
   *  The page stores JSON.stringify(result) as the sheet charm's `shapeJson` (a list of polygons is an array in an array, which Firestore refuses), so the placement oracle reads the
   *  direction the NESTER gave a pair, not what the master says: a Right that reached the solver with the Left's bits lies reflected from what its record claims, and this shows it. */
  function laidOutline(piece, placement, opts) {
    opts = opts || {};
    if (!piece || !piece.bits || !piece.w || !piece.h || !(piece.scale > 0) || !placement) return [];
    const w = piece.w, h = piece.h, s = piece.scale, bits = piece.bits, on = (x, y) => x >= 0 && y >= 0 && x < w && y < h && bits[y * w + x] === 1;
    // the cracks between a set pixel and an empty one, walked so that the set side is always on the same hand: outer loops one way round, holes the other
    const out = new Map(), addEdge = (x0, y0, x1, y1) => { const k = y0 * (w + 1) + x0; (out.get(k) || out.set(k, []).get(k)).push([x1, y1, false]); };
    for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) {
      if (bits[y * w + x] !== 1) continue;
      if (!on(x, y - 1)) addEdge(x, y, x + 1, y);
      if (!on(x + 1, y)) addEdge(x + 1, y, x + 1, y + 1);
      if (!on(x, y + 1)) addEdge(x + 1, y + 1, x, y + 1);
      if (!on(x - 1, y)) addEdge(x, y + 1, x, y);
    }
    const loops = [];
    for (const [k0, list0] of out) {
      for (const e0 of list0) {
        if (e0[2]) continue;
        const sx = k0 % (w + 1), sy = (k0 / (w + 1)) | 0, pts = [[sx, sy]];
        let e = e0, px = sx, py = sy, guard = 0;
        for (;;) {
          e[2] = true; const nx = e[0], ny = e[1];
          if (nx === sx && ny === sy) break;
          pts.push([nx, ny]);
          const cands = (out.get(ny * (w + 1) + nx) || []).filter(c => !c[2]);
          if (!cands.length || ++guard > 4 * w * h) break;
          // at a pinch two edges leave the corner: turn the same way every time, so two pixels that only touch stay two loops
          const dx = nx - px, dy = ny - py;
          e = cands.length === 1 ? cands[0] : cands.map(c => ({ c, t: dx * (c[1] - ny) - dy * (c[0] - nx) })).sort((a, b) => b.t - a.t)[0].c;
          px = nx; py = ny;
        }
        if (pts.length >= 4) loops.push(pts);
      }
    }
    const area = p => { let a = 0; for (let i = 0, j = p.length - 1; i < p.length; j = i++) a += p[j][0] * p[i][1] - p[i][0] * p[j][1]; return a / 2; };
    const withArea = loops.map(p => ({ p, a: area(p) })).filter(l => Math.abs(l.a) >= 6).sort((a, b) => Math.abs(b.a) - Math.abs(a.a));
    if (!withArea.length) return [];
    // px: the crack staircase is smoothed to about a percent of the piece (0.25 pt at most), a fifth of what the oracle allows (4.5 percent); small pieces get the finer cut
    const tol = opts.tolPx != null ? +opts.tolPx : Math.min(1.5, Math.max(.75, .012 * Math.max(w, h)));
    const dp = pts => {   // Douglas-Peucker on a closed loop: cut at the corner farthest from the first point, simplify both halves
      const n = pts.length; if (n < 8) return pts;
      let far = 0, fd = -1; for (let i = 1; i < n; i++) { const d = (pts[i][0] - pts[0][0]) ** 2 + (pts[i][1] - pts[0][1]) ** 2; if (d > fd) { fd = d; far = i; } }
      const keep = new Uint8Array(n); keep[0] = keep[far] = 1;
      const run = (a, b) => {   // indices a..b of the open run; b may be n (the first point again)
        let md = -1, mi = -1; const A = pts[a], B = pts[b % n], dx = B[0] - A[0], dy = B[1] - A[1], L = Math.hypot(dx, dy) || 1e-9;
        for (let i = a + 1; i < b; i++) { const d = Math.abs((pts[i][0] - A[0]) * dy - (pts[i][1] - A[1]) * dx) / L; if (d > md) { md = d; mi = i; } }
        if (md > tol) { keep[mi] = 1; run(a, mi); run(mi, b); }
      };
      run(0, far); run(far, n);
      return pts.filter((_, i) => keep[i]);
    };
    const th = (((+placement.angle || 0) % 360) + 360) % 360 * Math.PI / 180, c = Math.cos(th), sn = Math.sin(th), ox = +placement.cxPt || 0, oy = +placement.cyPt || 0;
    const sign = Math.sign(withArea[0].a), polys = [];
    for (const l of withArea) {
      // only the outer loop and the holes in it (half a square pt and more): a loop turning the same way as the outer one is metal inside a hole, not part of this outline
      if (polys.length && (Math.sign(l.a) === sign || Math.abs(l.a) < .5 * s * s)) continue;
      const q = dp(l.p); if (q.length < 3) continue;
      polys.push(q.map(([vx, vy]) => {
        const ux = vx - w / 2, uy = vy - h / 2, x = ox + (c * ux - sn * uy) / s, yDown = oy + (sn * ux + c * uy) / s;
        return [Math.round(x * 100) / 100, Math.round((opts.sheetHPt != null ? opts.sheetHPt - yDown : -yDown) * 100) / 100];
      }));
      if (polys.length >= 8) break;
    }
    return polys;
  }
  function bestResult(result, incumbent, sheet, o = {}) {
    if (!incumbent || result && betterLayout(result, incumbent, sheet, o)) return publicLayout(result);
    const out = { ...publicLayout(result), ...publicLayout(incumbent), retainedBest: true };
    for (const key of ["endedBy", "trials", "elapsedMs"]) if (result?.[key] != null) out[key] = result[key];
    if (result?.params) out.params = { ...result.params, ...incumbent.params };
    return out;
  }
  const SHAPE_FAMILIES = ["round", "compact", "elongated", "concave", "branched", "angular"];
  function normalizePackingPlan(plan, count) {
    const valid = n => Number.isInteger(n) && n >= 0 && n < count;
    const score = n => Number.isFinite(n) ? Math.max(0, Math.min(100, n)) : 0;
    const angles = xs => (Array.isArray(xs) ? xs : []).filter(Number.isFinite).slice(0,3).map(a=>((Math.round(a)%360)+360)%360);
    const seen = new Set(), paired = new Set();
    const profiles = (Array.isArray(plan.profiles) ? plan.profiles : []).filter(p=>p && valid(p.index) && !seen.has(p.index) && seen.add(p.index) && [p.adaptability,p.interlock,p.edgeAffinity,p.priority].every(Number.isFinite) && SHAPE_FAMILIES.includes(p.family)).map(p=>({index:p.index,adaptability:score(p.adaptability),interlock:score(p.interlock),edgeAffinity:score(p.edgeAffinity),priority:score(p.priority),family:p.family,edgeRole:["long-edge","short-edge","corner","interior","either"].includes(p.edgeRole)?p.edgeRole:"either",mates:(Array.isArray(p.mates)?p.mates:[]).filter(x=>SHAPE_FAMILIES.includes(x)).slice(0,6),angles:angles(p.angles),note:String(p.note||"").slice(0,180)}));
    const pairs = (Array.isArray(plan.pairs) ? plan.pairs : []).filter(p=>{if(!p || !valid(p.a) || !valid(p.b) || p.a===p.b || !Number.isFinite(p.score))return false;const k=[p.a,p.b].sort((a,b)=>a-b).join(":");if(paired.has(k))return false;paired.add(k);return true;}).slice(0,240).map(p=>({a:p.a,b:p.b,score:score(p.score),reason:String(p.reason||"").slice(0,160)}));
    const hintsSeen=new Set();
    const suggestions=(Array.isArray(plan.suggestions)?plan.suggestions:[]).filter(p=>p && valid(p.index) && !hintsSeen.has(p.index) && hintsSeen.add(p.index)).slice(0,24).map(p=>({index:p.index,angles:angles(p.angles)}));
    return {profiles,pairs,suggestions,summary:String(plan.summary||"").slice(0,700)};
  }
  // (a mirrored piece, the Right earring of a pair, is a different shape from its Left: never one cache entry for both)
  function shapeKey(p) { return JSON.stringify(p.mirror ? [p.hash || p.id,p.w,p.h,p.scale,p.areaPt2,"mirror"] : [p.hash || p.id,p.w,p.h,p.scale,p.areaPt2]); }
  function packingCompatibility(a, b, hints) {
    const explicit=hints?.partners?.[a]?.[b];
    if(Number.isFinite(explicit))return Math.max(0,Math.min(1,explicit/100));
    const x=hints?.profiles?.[a],y=hints?.profiles?.[b];
    if(!x || !y)return 0;
    // Family matches are model guidance too, including shapes from different batches.
    return ((x.mates?.includes(y.family)?1:0)+(y.mates?.includes(x.family)?1:0))*.25 * Math.min(x.interlock,y.interlock)/100;
  }
  function guidedOrderScore(p, placed, hints) {
    const profile=hints?.profiles?.[p.id];
    if(!profile)return 0;
    const mate=placed.reduce((n,r)=>Math.max(n,packingCompatibility(p.id,r.p?.id || r.id,hints)),0);
    return profile.priority + .25*(100-profile.adaptability) + .15*profile.interlock + 100*mate;
  }
  // Append searches treat saved placements as obstacles, and Rose Gold
  // contours as reserved material. Every streamed layout retains the originals.
  /* LONGFIRST (Paul, 12 Nov 2026): an elongated piece (a bar: longest side LONG_MM or more and LONG_ASPECT times its width) stood upright
     in the block leaves an empty column beside it. Before the search, such pieces are seated flat (along the sheet's long axis)
     against the top and bottom long edges, from the left inset, side by side, alternating top and bottom, while the block's expected
     front (all the pieces' area over the usable height at the fill ceiling) reaches at least the bar's far end; the rest are left to
     the search. Seated bars are locked placements for the rest of the search (and the unjam never lifts them). Wide sheets only. */
  const LONG_MM = 20, LONG_ASPECT = 3;
  function longFirstJob(job) {
    const out = { ...job, _longFirstDone: true }, res = job.fineRes || 2, clr = +job.clearancePt || 0, MMPT = 72 / 25.4;
    if (job.sheet.wPt < job.sheet.hPt || (job.sheet.remnant && job.sheet.remnant.axis !== "x")) return out;
    const base = job.lockedPlacements?.length ? job.lockedPlacements : job.protectedRose ? job.protectedRose.placements : [], locked = new Set(base.map(p => p.id));
    const flatOf = p => { const v = prepareVariant(p, 0, clr, res); if (!v) return null; const L = Math.max(v.solid.w, v.solid.h) / res, S = Math.min(v.solid.w, v.solid.h) / res; return L / MMPT >= LONG_MM && L / Math.max(1e-6, S) >= LONG_ASPECT ? { p, L, angles: v.solid.w >= v.solid.h ? [0, 180] : [90, 270] } : null; };
    const bars = job.pieces.filter(p => !locked.has(p.id) && !p.pinned && !p.hold).map(flatOf).filter(Boolean).sort((a, b) => b.L - a.L);
    if (!bars.length) return out;
    const inset = job.sheet.insetPt == null ? 1.5 : +job.sheet.insetPt, usableH = job.sheet.hPt - 2 * inset;
    const g = makeSheetGrid({ ...job.sheet, fixedPieces: base.map(pl => ({ piece: job.pieces.find(c => c.id === pl.id), placement: pl })) }, clr, res);
    /* (LONGFIRST on a cut sheet, Paul 14 Nov 2026: "why don't you put the bar along the edge so it doesn't have to put this weird gap": RG Sheet 1's 30 mm bar stood upright because the block's
       front was counted from the sheet's left edge, as if the part cut away and the saved charms were free: it is counted from where the free material starts, each row's first free cell, on average) */
    let startPt = inset; { let sum = 0, rows = 0; for (let y = 0; y < g.H; y++) { let x = 0; while (x < g.W && g.get(x, y)) x++; if (x < g.W) { sum += x; rows++; } } if (rows) startPt = Math.max(inset, sum / rows / res); }
    const area = job.pieces.filter(p => !locked.has(p.id)).reduce((n, p) => n + (+p.areaPt2 || 0), 0), front = startPt + area / Math.max(1, usableH * (job.maxFill > 0 && job.maxFill < 1 ? job.maxFill : .8));
    const band = Math.round((+job.longFirstBandMm || 8) * MMPT * res), seated = [];
    const spot = (v, top) => {   // leftmost, then nearest the edge, within `band` of it
      const ys = []; if (top) for (let y = 0; y <= Math.min(g.H - v.fine.h, band); y++) ys.push(y); else for (let y = g.H - v.fine.h; y >= Math.max(0, g.H - v.fine.h - band); y--) ys.push(y);
      // (FLUSH, Paul 14 Nov 2026: "put the bar against the side of the sheet"): with longFirstForce the bar sits flush on the edge, the row nearest it where it fits, then leftmost there
      if (job.longFirstForce) { for (const y of ys) for (let x = 0; x + v.fine.w <= g.W; x++) if (g.fits(v.fine.pm, x, y)) return { x, y }; return null; }
      for (let x = 0; x + v.fine.w <= g.W; x++) for (const y of ys) if (g.fits(v.fine.pm, x, y)) return { x, y };
      return null;
    };
    let top = true;
    for (const b of bars) {
      let pick = null;
      for (const edge of [top, !top]) {
        for (const a of b.angles) { const v = prepareVariant(b.p, a, clr, res); if (!v) continue; const s = spot(v, edge); if (s && (!pick || s.x + v.fine.w < pick.x + pick.v.fine.w)) pick = { ...s, v, a, edge }; }
        if (job.longFirstForce) continue;   // (FLUSH: both edges are tried; the one whose bar ends first is taken)
        if (pick && (pick.x + pick.v.fine.w) / res <= front) break; pick = null;   // (longFirstForce: KEEPSEARCH's every other search lays the bars flat whatever the estimate; the least wasteful layout is kept)
      }
      if (!pick) continue;
      const { x, y, v, a } = pick; g.stamp(v.fine.bits, v.fine.w, v.fine.h, x, y);
      seated.push({ id: b.p.id, angle: a, cxPt: (x + v.solid.cx) / res, cyPt: (y + v.solid.cy) / res, xPt: (x + (v.fine.w - v.solid.w) / 2) / res, yPt: (y + (v.fine.h - v.solid.h) / 2) / res, wPt: v.solid.w / res, hPt: v.solid.h / res, contact: 0 });
      top = !pick.edge;
    }
    if (!seated.length) return out;
    return { ...out, lockedPlacements: base.concat(seated), longFirstIds: (job.longFirstIds || []).concat(seated.map(p => p.id)) };
  }
  async function solveAppend(job, cb) {
    const guard=job.protectedRose, fixed=job.lockedPlacements?.length?job.lockedPlacements:guard.placements, ids=new Set(fixed.map(p=>p.id));
    if(guard)Rose.validate(guard.profile,job.sheet.wPt,job.sheet.hPt);
    if(ids.size!==fixed.length || fixed.some(p=>!job.pieces.some(c=>c.id===p.id)))throw new Error('Reload the saved charms before appending to this sheet');
    const usable=makeSheetGrid(job.sheet,job.clearancePt,job.fineRes||2).usableCells/Math.pow(job.fineRes||2,2);
    /* Unjam (see carefulAppend): the most recently placed charms of this sheet that nothing protects may be lifted and seated
       again beside a charm that missed. Never one the green line holds (a Rose Gold or cut-leftover sheet's saved charms), never a
       one an operator pinned (the piece's `hold`; the pin the run puts on every placed charm is not one), never one older than the last UNJAM_WINDOW; the rest of the saved layout is a wall, as before. */
    const guardIds=new Set((guard?.placements||[]).map(p=>p.id)), pieceOf=id=>job.pieces.find(c=>c.id===id);
    const barIds=new Set(job.longFirstIds||[]),movable=job.unjam&&job.careful?new Set(fixed.filter(p=>!guardIds.has(p.id)&&!barIds.has(p.id)&&!pieceOf(p.id)?.hold).slice(-Math.max(1,+job.unjamWindow||UNJAM_WINDOW)).map(p=>p.id)):new Set();
    const remainderSheet={...job.sheet,...(guard?{remnant:guard.profile}:{}),fixedPieces:fixed.map(placement=>({piece:pieceOf(placement.id),placement,...(movable.has(placement.id)?{movable:true}:{})}))};
    const remaining=makeSheetGrid(remainderSheet,job.clearancePt,job.fineRes||2).usableCells/Math.pow(job.fineRes||2,2);
    const fixedArea=fixed.reduce((n,p)=>{const v=prepareVariant(job.pieces.find(c=>c.id===p.id),p.angle,job.clearancePt,job.fineRes||2);return n+(v?areaOf(v.fine.bits)/Math.pow(job.fineRes||2,2):0);},0);
    const cap=Math.max(0,usable*(job.maxFill||.8)-fixedArea), pieces=job.pieces.filter(p=>!ids.has(p.id));
    // a charm the unjam lifted comes back in the result's own placements, at its new spot: the saved one and its area leave the fixed part
    const areaOfFixed=p=>{const v=prepareVariant(pieceOf(p.id),p.angle,job.clearancePt,job.fineRes||2);return v?areaOf(v.fine.bits)/Math.pow(job.fineRes||2,2):0;};
    const merge=r=>{const moved=new Set(r.unjam?.moved||[]),kept=moved.size?fixed.filter(p=>!moved.has(p.id)):fixed,area=moved.size?fixedArea-fixed.filter(p=>moved.has(p.id)).reduce((n,p)=>n+areaOfFixed(p),0):fixedArea;
      const out={...r,placements:[...kept.map(p=>({...p})),...(r.placements||[])],placedPt2:area+(r.placedPt2||0),usablePt2:usable,freePt2:r.freePt2??remaining,placedCells:(area+(r.placedPt2||0))*Math.pow(job.fineRes||2,2),density:(area+(r.placedPt2||0))/Math.max(1,usable),params:{seed:job.seed,angles:job.angles,clearancePt:job.clearancePt,insetPt:job.sheet.insetPt,...r.params,maxFill:job.maxFill||.8}};
      // pairs: the saved pieces count as seated, so a group with a saved piece and a turned-away one is reported as split (the page flags it)
      delete out.pairing; const byId=new Map(out.placements.map(p=>[p.id,p])), pr=pairingOf(job.pieces,new Set(byId.keys()),id=>placementBox(byId.get(id)));
      if(pr)out.pairing=pr;
      return out;};
    const info=r=>({...r,placed:(r.placed||0)+fixed.length,total:job.pieces.length,...(r.placedPt2!=null?{placedPt2:r.placedPt2+fixedArea,usablePt2:usable}:{}),...(r.density!=null?{density:(r.density*remaining+fixedArea)/Math.max(1,usable)}:{})});
    if(!pieces.length || cap<=0 || remaining<=0)return merge({placements:[],rejects:pieces.map(p=>p.id),trials:0,elapsedMs:0,endedBy:'cap',params:{maxFill:job.maxFill||.8}});
    const next={...job,protectedRose:null,lockedPlacements:null,sheet:remainderSheet,pieces,maxFill:Math.min(1,cap/remaining),initialLayout:(job.initialLayout||[]).filter(p=>!ids.has(p.id))};
    const result=await solve(next,{...cb,onPlaced:(p,i)=>cb.onPlaced?.(p,info(i)),onTrial:i=>cb.onTrial?.(info(i)),onBest:(r,i)=>cb.onBest?.(merge(r),info(i))});
    return merge(result);
  }
  async function solve(job, cb) {
    job = linkGroups(job);   // (the pieces of one pair or set share one order, whatever the page named it)
    job = withWriteShrink(job);   // (25 Oct 2026: legal also once the writer shrinks each charm about its centre — see shrinkUnion)
    if (job.careful && job.block && job.longFirst !== false && !job._longFirstDone) job = longFirstJob(job);   // (LONGFIRST: bars seated flat along the long edges first)
    if(job.protectedRose||job.lockedPlacements?.length)return solveAppend(job,cb||{});
    cb = cb || {};
    const t0 = now();
    const metrics={layouts:0,searches:0,positions:0,gpuPositions:0,groups:0,branches:0,pruned:0};
    let lastMetricsAt=-Infinity,gpu=cb.gpu || null,gpuSamples=[],gpuCalls=0;
    const reportMetrics=(force=false)=>{if(force||now()-lastMetricsAt>=150){lastMetricsAt=now();cb.onMetrics?.({...metrics});}};
    const measuredSearch=async(...args)=>{
      let result;
      if(gpu && args[0].variants.length && args[2].W*args[2].H*args[0].variants.length>=20000 && !stopped()){
        // Explicit GPU selection persists; adaptive callers may still calibrate.
        const probe=!job.useGPU && !job.gpuBenchmark && (gpuSamples.length<3 || ++gpuCalls%40===0), gpuStart=now();
        try{
          const candidates=await gpu.candidates(args,solverAPI,(job.seed||1)+metrics.searches);
          const tested=args[0].variants.reduce((n,v)=>n+Math.max(0,args[2].W-v.coarse.w+1)*Math.max(0,args[2].H-v.coarse.h+1),0);
          metrics.positions+=tested;metrics.gpuPositions+=tested;
          if(stopped()){reportMetrics(true);return null;}
          const gpuArgs=args.slice();gpuArgs[12]=candidates;gpuArgs[13]=metrics;gpuArgs[14]=reportMetrics;
          result=search(...gpuArgs);const gpuMs=now()-gpuStart;
          if(probe){
            const cpuArgs=args.slice();cpuArgs[6]=rng((job.seed||1)+metrics.searches);cpuArgs[13]=metrics;cpuArgs[14]=reportMetrics;
            const cpuStart=now(),baseline=search(...cpuArgs),cpuMs=now()-cpuStart;
            gpuSamples.push({gpuMs,cpuMs});
            if(baseline&&(!result||baseline.score>result.score))result=baseline;
            const samples=gpuSamples.slice(-3),gpuTime=samples.reduce((n,s)=>n+s.gpuMs,0),cpuTime=samples.reduce((n,s)=>n+s.cpuMs,0);
            if(samples.length===3){
              const faster=gpuTime<cpuTime*.9;
              cb.onGPU?.({active:faster,reason:faster?'GPU accelerated':'CPU is faster on this device',speedup:cpuTime/Math.max(.01,gpuTime),samples:samples.length});
              if(!faster && !job.gpuBenchmark){gpu.destroy?.();gpu=null;}
            }
          }
        }catch(e){gpu?.destroy?.();gpu=null;cb.onGPU?.({active:false,reason:'CPU fallback: '+String(e.message||e)});}
      }
      if(result===undefined){const cpuArgs=args.slice();cpuArgs[13]=metrics;cpuArgs[14]=reportMetrics;result=search(...cpuArgs);}
      metrics.searches++;reportMetrics();return result;
    };
    const fineRes = job.fineRes || 2, coarseRes = job.coarseRes || 0.5;
    const ratio = Math.round(fineRes / coarseRes);
    const angles = (job.angles && job.angles.length ? job.angles : [0]).map(a => ((a % 360) + 360) % 360);
    // Negative clearance = allowed overlap: masks are ERODED by half of it, so two
    // outlines may touch and their strokes overlap by up to |clearance|, never more.
    const clearancePt = +job.clearancePt || 0;
    const insetPt = Math.max(0, job.sheet.insetPt == null ? 1.5 : +job.sheet.insetPt);
    const budget = job.timeBudgetMs || 180000;
    const maxTrials = job.maxTrials || 400;
    const random = rng(job.seed == null ? 1 : job.seed);
    const yieldNow = cb.yield || (() => new Promise(r => setTimeout(r, 0)));
    /* A search that has not beaten its best for a while is done: on a sheet given more pieces than it can hold, the
       ceiling used to be spent trying to seat pieces that could not fit, minutes after the layout had settled. */
    const stallMs = job.fullBudget ? 0 : +job.stallMs || 0; let lastBetterAt = now(), stalled = false; let best = null;
    // placing one charm at a time, the charms are prepared and placed under a ceiling that grows with them (CAREFUL_MS)
    let ceiling = job.careful ? Math.max(budget, (job.pieces || []).length * CAREFUL_MS) : budget;
    let softUntil = Infinity;   // a bounded step of the careful pass (the pocket pass) ends here, as a time-out of that step only
    const stopped = () => (cb.shouldStop && cb.shouldStop()) || (now() - t0) > ceiling || now() > softUntil || (stalled = !!(stallMs && !job.packingPending && best && (!best.rejects.length || best.rejects.every(id => best.capped?.includes(id))) && (now() - lastBetterAt) > stallMs));

    /* sheet grids at both levels; the inset band is pre-filled as wall */
    const FW = Math.round(job.sheet.wPt * fineRes), FH = Math.round(job.sheet.hPt * fineRes);
    const CW = Math.ceil(FW / ratio), CH = Math.ceil(FH / ratio);
    const halfGapFine = clearancePt >= 0 ? Math.ceil(clearancePt / 2 * fineRes) : 0;
    const erodeFine = clearancePt < 0 ? Math.round(-clearancePt / 2 * fineRes) : 0;
    const wallFine = Math.round(insetPt * fineRes) + halfGapFine;
    const wallCoarse = Math.round(wallFine / ratio);
    let baseFine = new Grid(FW, FH), baseCoarse = new Grid(CW, CH);   // (let: an unjam attempt seats charms on the sheet without the ones it lifted)
    for (let y = 0; y < FH; y++) for (let x = 0; x < FW; x++) {
      if (x < wallFine || y < wallFine || x >= FW - wallFine || y >= FH - wallFine) baseFine.set(x, y); else baseFine.free[y * FW + x] = 1;
    }
    for (let y = 0; y < CH; y++) for (let x = 0; x < CW; x++) {
      if (x < wallCoarse || y < wallCoarse || x >= CW - wallCoarse || y >= CH - wallCoarse) baseCoarse.set(x, y); else baseCoarse.free[y * CW + x] = 1;
    }
    if(job.sheet.remnant){
      const pad=Math.max(insetPt,halfGapFine/fineRes);
      Rose.stamp(baseFine,job.sheet.remnant,fineRes,pad);
      Rose.stamp(baseCoarse,job.sheet.remnant,coarseRes,pad);
      baseFine.remnant=remnantFront(job.sheet.remnant,fineRes,outlinePad(pad,erodeFine,fineRes),FW,FH);
    }
    // CORNERS: the four corner triangles are wall, at both levels (and the whole outline of an eroded mask is held off them: Grid.fits)
    { const tris = cornerTriangles(job.sheet), pre = tris.length ? baseFine.occ.slice() : null;
      stampCorners(baseFine, tris, fineRes, cornerPadPt(halfGapFine, fineRes)); stampCorners(baseCoarse, tris, coarseRes, cornerPadPt(halfGapFine, fineRes)); baseFine.corners = gridCorners(tris, fineRes);
      if (pre) { const only = new Uint32Array(pre.length); for (let i = 0; i < pre.length; i++) only[i] = (baseFine.occ[i] & ~pre[i]) >>> 0; baseFine.cornerOnly = only; } }
    // the inset band and cut stock, which the thickness of free space looks past (see THICK): a gap is thin between charms,
    // not against the sheet's edge or the cut line, so an empty corner is not a cheap place to put a charm
    const edgeFine = new Uint8Array(FW * FH);
    for (let y = 0; y < FH; y++) for (let x = 0; x < FW; x++) edgeFine[y * FW + x] = baseFine.get(x, y) ? 1 : 0;
    // the saved charms an unjam may lift (job.unjam, see solveAppend) are stamped last, on a copy of the sheet without them
    const movableFixed = job.unjam ? (job.sheet.fixedPieces || []).filter(e => e.movable && e.piece) : [];
    stampFixed(baseFine,movableFixed.length ? job.sheet.fixedPieces.filter(e => !movableFixed.includes(e)) : job.sheet.fixedPieces,clearancePt,fineRes);
    stampFixed(baseCoarse,movableFixed.length ? job.sheet.fixedPieces.filter(e => !movableFixed.includes(e)) : job.sheet.fixedPieces,clearancePt,coarseRes);
    const staticBase = movableFixed.length ? { fine: baseFine.clone(), coarse: baseCoarse.clone() } : null;
    if (movableFixed.length) { stampFixed(baseFine,movableFixed,clearancePt,fineRes); stampFixed(baseCoarse,movableFixed,clearancePt,coarseRes); }
    baseCoarse.buildSAT();
    const usableCellsFine = baseFine.freeCells();
    // Walls constrain placement but are never counted as neighbouring charms.
    baseFine.trackMaterial(true); baseCoarse.trackMaterial(); baseCoarse.material.buildSAT();

    /* ── prepare every piece × angle once ───────────────────────────────── */
    const prepared = [];
    const pieces = job.pieces.slice();
    for (let i = 0; i < pieces.length; i++) {
      const p = pieces[i];
      if (stopped()) break;
      const fine = resample(p.bits, p.w, p.h, p.scale, fineRes);
      const solidFineCells = areaOf(fine.bits);
      const variants = [];
      const angleSet = p.pinned ? [((p.pinned.angle % 360) + 360) % 360] : angles;
      for (const a of angleSet) {
        const rot = rotateBitmap(fine.bits, fine.w, fine.h, a);
        if (!rot.w) continue;
        const dil = erodeFine ? erode(rot.bits, rot.w, rot.h, erodeFine) : dilate(rot.bits, rot.w, rot.h, halfGapFine);
        if (!dil.w || !areaOf(dil.bits)) continue;
        const rg = ring(dil.bits, dil.w, dil.h, Math.max(2, Math.round(2 * fineRes)));
        // coarse: majority resample of the dilated fine mask
        const co = majority(dil.bits, dil.w, dil.h, ratio);
        variants.push({
          angle: a,
          fine: { bits: dil.bits, w: dil.w, h: dil.h, pm: fineMask(dil, rot, erodeFine) }, cells: areaOf(dil.bits),
          solid: { bits: rot.bits, w: rot.w, h: rot.h, cx: rot.cx + halfGapFine - erodeFine, cy: rot.cy + halfGapFine - erodeFine },
          ringFine: packShifted(rg.bits, rg.w, rg.h), ringPad: Math.max(2, Math.round(2 * fineRes)),
          coarse: { pm: packShifted(co.bits, co.w, co.h), w: co.w, h: co.h }
        });
      }
      // footprintCells: what the piece occupies on the sheet grid (its eroded or grown mask) — the same measure the
      // occupancy readout uses, so the fill ceiling and "% full" agree. The solid silhouette (holes filled) stays for reports.
      const footprintCells = variants.length ? Math.min(...variants.map(v => v.cells)) : solidFineCells;
      prepared.push({ id: p.id, idx: i, order: p.order || p.id, orderDate: +p.orderDate || 0, areaPt2: p.areaPt2 || (solidFineCells / (fineRes * fineRes)), solidFineCells, footprintCells, variants, pinned: p.pinned || null, meta: p.meta || null, ...pairKeys(p) });
      if (cb.onStage) cb.onStage("prepare", i + 1, pieces.length);
      await yieldNow();
    }

    const maxFill0 = job.maxFill > 0 && job.maxFill < 1 ? job.maxFill : 1;
    let maxFill = maxFill0;   // hard ceiling on fill (solid cells / usable cells); raised by the area of the saved charms an unjam seats again
    /* ── partial Rose Gold sheet: the next green line's envelope ───────────
       The contour keeps, on each line of its axis, everything up to the
       farthest charm. frontier[i] is where free stock starts on line i now;
       an envelope adds each placed mask's far edge. Its area is the stock the
       next green line would remove, which layouts on such sheets minimise
       once the queue is known to leave room (fitLine, set below).            */
    const roseAxis = job.sheet.remnant ? job.sheet.remnant.axis : null;
    const frontier = roseAxis ? (() => { const n = roseAxis === "x" ? FH : FW, D = roseAxis === "x" ? FW : FH, f = new Int32Array(n); for (let i = 0; i < n; i++) { let d = 0; while (d < D && (roseAxis === "x" ? baseFine.get(d, i) : baseFine.get(i, d))) d++; f[i] = d; } return f; })() : null;
    const envelopeOf = rec => { const E = Int32Array.from(frontier); for (const r of rec) { const far = lineProfile(r.v.fine, roseAxis), base = roseAxis === "x" ? r.y : r.x, off = roseAxis === "x" ? r.x : r.y; for (let j = 0; j < far.length; j++) if (far[j] >= 0 && off + far[j] + 1 > E[base + j]) E[base + j] = off + far[j] + 1; } return E; };
    const envelopePt2 = rec => { if (!fitLine || !rec) return undefined; const E = envelopeOf(rec); let a = 0; for (let i = 0; i < E.length; i++) a += E[i] - frontier[i]; return a / (fineRes * fineRes); };
    const envelopeStrip = rec => { const fine = envelopeOf(rec), coarse = new Int32Array(Math.ceil(fine.length / ratio)); for (let i = 0; i < fine.length; i++) { const c = Math.floor(i / ratio), d = Math.ceil(fine[i] / ratio); if (d > coarse[c]) coarse[c] = d; } return { axis: roseAxis, fine, coarse }; };
    const withEnvelope = layout => layout && layout.rec ? { ...layout, envelopePt2: envelopePt2(layout.rec) } : layout;
    // Every published best carries its envelope, so parallel workers compare alike.
    if (roseAxis && cb.onBest) { const publish = cb.onBest; cb = { ...cb, onBest: (layout, info) => publish(fitLine && layout && best?.rec && layout.placements?.length === best.rec.length ? { ...layout, envelopePt2: envelopePt2(best.rec) } : layout, info) }; }
    // (TIGHT, Paul 14 Nov 2026: 10K, 14K and Rose Gold: every published layout carries its dead space, so the page keeps the one that wastes least)
    if (job.tight && cb.onBest) { const publish = cb.onBest; cb = { ...cb, onBest: (layout, info) => publish(layout && best?.grids?.fine && layout.placements?.length === best.placements?.length ? { ...layout, deadPt2: deadSpacePt2(best.grids.fine, best.placements, fineRes) } : layout, info) }; }
    let fitLine = false, fitNow = false;
    const stripAxis = FW >= FH ? "x" : "y";
    let stripWeight = 4;
    const stripOf = rec => ({ weight:stripWeight, axis: stripAxis, end: rec.reduce((n, r) => Math.max(n, stripAxis === "x" ? r.x + r.v.fine.w : r.y + r.v.fine.h), wallFine), ...(fitNow ? { envelope: envelopeStrip(rec) } : {}) });
    const qualityOf = (rec, fine) => rec.length ? rec.reduce((n, r) => n + placementAt(r.v, fine, r.x, r.y).score, 0) / rec.length : 0;

    /* ── finishing push ─────────────────────────────────────────────────────
       A layout one or two pieces short gets a targeted search for exactly those
       pieces, at 5° steps, into that layout — instead of hoping a further blind
       restart lands the gap. Runs on every new best that qualifies; if it fails,
       the restarts simply continue.                                             */
    async function finishPush(best) {
      const missing = repairCandidates(best);
      if (!missing.length || missing.length > 2 || !best.grids || best.pushed) return;
      if (cb.shouldStop && cb.shouldStop()) return;
      best.pushed = true;
      const fine = best.grids.fine, coarse = best.grids.coarse;
      const total = prepared.length;
      for (const id of missing) {
        if (stopped()) break;
        const p = prepared.find(x => x.id === id); if (!p || p.pinned || multi(p)) continue;
        if ((best.placedCells + p.footprintCells) / usableCellsFine > maxFill) continue;
        if (cb.onStage) cb.onStage("finish", best.placements.length, total);
        const variants = p.variants.slice();
        const fineBase = resample(pieces[p.idx].bits, pieces[p.idx].w, pieces[p.idx].h, pieces[p.idx].scale, fineRes);
        for (let a = 0; a < 360; a += 5) {
          if (angles.includes(a)) continue;
          const rot = rotateBitmap(fineBase.bits, fineBase.w, fineBase.h, a); if (!rot.w) continue;
          const dil = erodeFine ? erode(rot.bits, rot.w, rot.h, erodeFine) : dilate(rot.bits, rot.w, rot.h, halfGapFine);
          if (!dil.w || !areaOf(dil.bits)) continue;
          const rg = ring(dil.bits, dil.w, dil.h, Math.max(2, Math.round(2 * fineRes)));
          const co = majority(dil.bits, dil.w, dil.h, ratio);
          variants.push({ angle: a, fine: { bits: dil.bits, w: dil.w, h: dil.h, pm: fineMask(dil, rot, erodeFine) }, cells: areaOf(dil.bits), solid: { bits: rot.bits, w: rot.w, h: rot.h, cx: rot.cx + halfGapFine - erodeFine, cy: rot.cy + halfGapFine - erodeFine }, ringFine: packShifted(rg.bits, rg.w, rg.h), ringPad: Math.max(2, Math.round(2 * fineRes)), coarse: { pm: packShifted(co.bits, co.w, co.h), w: co.w, h: co.h } });
        }
        const pos = await measuredSearch({ variants }, fine, coarse, ratio, 0.35, 0, random, 0, 0, best.stripPacked ? stripOf(best.rec) : null);
        if (!pos) continue;
        const { v, x, y } = pos;
        if ((best.placedCells + v.cells) / usableCellsFine > maxFill) continue;
        fine.stamp(v.fine.bits, v.fine.w, v.fine.h, x, y, p.id);
        for (let r = 0; r < v.fine.h; r++) for (let c = 0; c < v.fine.w; c++) if (v.fine.bits[r * v.fine.w + c]) { const gx = Math.floor((x + c) / ratio), gy = Math.floor((y + r) / ratio); if (gx >= 0 && gy >= 0 && gx < coarse.W && gy < coarse.H) coarse.set(gx, gy); }
        coarse.buildSAT();
        const pl = { id, angle: v.angle, cxPt: (x + v.solid.cx) / fineRes, cyPt: (y + v.solid.cy) / fineRes, xPt: (x + (v.fine.w - v.solid.w) / 2) / fineRes, yPt: (y + (v.fine.h - v.solid.h) / 2) / fineRes, wPt: v.solid.w / fineRes, hPt: v.solid.h / fineRes, contact: pos.contact || 0, finishing: true };
        best.rec.push({ p, v, x, y });
        best.placements.push(pl); best.rejects = best.rejects.filter(r => r !== id);
        best.placedCells += v.cells; best.placedPt2 = best.placedCells / (fineRes * fineRes);
        best.density = best.placedCells / usableCellsFine; best.contactQuality = qualityOf(best.rec, fine); best.freePt2 = fine.freeCells() / (fineRes * fineRes); best.pocket = pocketPt(coarse, coarseRes);
        if (cb.onPlaced) cb.onPlaced(pl, { trial: best.trial, placed: best.placements.length, total, freePt2: best.freePt2, usablePt2: usableCellsFine / (fineRes * fineRes), placedPt2: best.placedPt2, pocket: best.pocket, finishing: true });
        if (cb.onBest) cb.onBest(publicLayout(best), { trial: best.trial, placed: best.placements.length, total, rejects: best.rejects, density: best.density, elapsedMs: now() - t0, finishing: true });
        await yieldNow();
      }
    }

    /* ── ruin & recreate ─────────────────────────────────────────────────────
       Repair the best layout instead of discarding it: pull out the pieces around
       its largest gap (or a random neighbourhood), then re-insert them together
       with the missing pieces, missing pieces first, at 15° steps. Deterministic
       given the seed. Invoked when restarts stall and the best is a few short.  */
    const variantsFor = (p, list) => {
        if (!p._v15) { p._v15 = new Map(); for (const v of p.variants) p._v15.set(v.angle, v); }
        const out = [];
        for (const a of list) {
          if (!p._v15.has(a)) {
            const src = p.src || pieces[p.idx], fb = resample(src.bits, src.w, src.h, src.scale, fineRes);
            const rot = rotateBitmap(fb.bits, fb.w, fb.h, a); if (!rot.w) { p._v15.set(a, null); continue; }
            const dil = erodeFine ? erode(rot.bits, rot.w, rot.h, erodeFine) : dilate(rot.bits, rot.w, rot.h, halfGapFine);
            if (!dil.w || !areaOf(dil.bits)) { p._v15.set(a, null); continue; }
            const rg = ring(dil.bits, dil.w, dil.h, Math.max(2, Math.round(2 * fineRes)));
            const co = majority(dil.bits, dil.w, dil.h, ratio);
            p._v15.set(a, { angle: a, fine: { bits: dil.bits, w: dil.w, h: dil.h, pm: fineMask(dil, rot, erodeFine) }, cells: areaOf(dil.bits), solid: { bits: rot.bits, w: rot.w, h: rot.h, cx: rot.cx + halfGapFine - erodeFine, cy: rot.cy + halfGapFine - erodeFine }, ringFine: packShifted(rg.bits, rg.w, rg.h), ringPad: Math.max(2, Math.round(2 * fineRes)), coarse: { pm: packShifted(co.bits, co.w, co.h), w: co.w, h: co.h } });
          }
          const v = p._v15.get(a); if (v) out.push(v);
        }
        return out;
      };

    // Grow a winning FIFO layout in place, one whole oldest order at a time.
    // A failed group rolls back locally; it never replaces the saved winner.
    async function extendOldest(best) {
      if (!fifo || best.extended || !best.rec?.length) return false;
      best.extended = true; let improved = false;
      while (!stopped()) {
        const missing = repairCandidates(best).map(id => prepared.find(p => p.id === id));
        if (!missing.length || missing.some(p => !p || p.pinned) || (best.placedCells + missing.reduce((n,p)=>n+p.footprintCells,0))/usableCellsFine > maxFill) break;
        const rec = best.rec.slice(), grids = rebuildGrids(rec); let cells = best.placedCells, ok = true;
        for (const p of missing.sort((a,b)=>guidedOrderScore(b,rec,job.packingHints)-guidedOrderScore(a,rec,job.packingHints) || b.areaPt2-a.areaPt2)) {
          if (stopped()) { ok = false; break; }
          const variants = variantsFor(p, [...new Set(angles.concat(Array.from({length:72},(_,i)=>i*5)))]);
          const pos = await measuredSearch({...p,variants}, grids.fine, grids.coarse, ratio, .35, 0, random, 0, 0, null, true);
          if (!pos || (cells+pos.v.cells)/usableCellsFine > maxFill) { ok = false; break; }
          rec.push({p,v:pos.v,x:pos.x,y:pos.y}); cells += pos.v.cells;
          Object.assign(grids, rebuildGrids(rec));
        }
        if (!ok) break;
        const placements = rec.map(r=>({id:r.p.id,angle:r.v.angle,cxPt:(r.x+r.v.solid.cx)/fineRes,cyPt:(r.y+r.v.solid.cy)/fineRes,xPt:(r.x+(r.v.fine.w-r.v.solid.w)/2)/fineRes,yPt:(r.y+(r.v.fine.h-r.v.solid.h)/2)/fineRes,wPt:r.v.solid.w/fineRes,hPt:r.v.solid.h/fineRes}));
        const ids = new Set(placements.map(p=>p.id));
        Object.assign(best,{placements,rec,grids,placedCells:cells,placedPt2:cells/(fineRes*fineRes),density:cells/usableCellsFine,freePt2:grids.fine.freeCells()/(fineRes*fineRes),pocket:pocketPt(grids.coarse,coarseRes),contactQuality:qualityOf(rec,grids.fine),rejects:prepared.filter(p=>!ids.has(p.id)).map(p=>p.id)});
        improved = true; lastBetterAt = now();
        cb.onBest?.(publicLayout(best),{trial:best.trial,placed:placements.length,total:prepared.length,rejects:best.rejects.slice(),density:best.density,elapsedMs:now()-t0,finishing:true});
        await yieldNow();
      }
      return improved;
    }

    async function ruinRecreate(best, attempts, perimeter = null) {
      let missingIds = repairCandidates(best);
      if(perimeter && !fifo && missingIds.length){
        const groups=new Map();
        for(const id of missingIds){const p=prepared.find(p=>p.id===id);if(p){if(!groups.has(p.order))groups.set(p.order,[]);groups.get(p.order).push(p);}}
        const eligible=[...groups.values()].filter(ps=>ps.length<=3 && !ps.some(p=>p.pinned)).sort((a,b)=>a.reduce((n,p)=>n+p.footprintCells,0)-b.reduce((n,p)=>n+p.footprintCells,0));
        missingIds=(eligible[0] || []).map(p=>p.id);
      }
      if (!best?.rec?.length || !missingIds.length || missingIds.length > 3) return false;
      const outOfTime=()=>stopped() || (perimeter && now()>=perimeter.deadline);
      const corners=perimeter ? cornerPockets(best.grids.coarse,Math.max(2,Math.round(12*72/25.4*coarseRes))) : null;
      const total = prepared.length;
      const repairAngles = perimeter ? angles : Array.from({length:24},(_,i)=>i*15);
      for (let att = 0; att < attempts; att++) {
        if (outOfTime()) return false;
        // Target the emptiest corners during the final pass; ordinary repairs
        // alternate between the largest gap and a random neighbourhood.
        const rec = best.rec;
        let anchor;
        const corner=corners?.[att%corners.length];
        if(corner)anchor={x:corner.x*ratio,y:corner.y*ratio};
        else if (att % 2 === 0) { const pk = best.grids.coarse.largestPocket(); anchor = { x: (pk.x + pk.w / 2) * ratio, y: (pk.y + pk.h / 2) * ratio }; }
        else { const r = rec[Math.floor(random() * rec.length)]; anchor = { x: r.x + r.v.fine.w / 2, y: r.y + r.v.fine.h / 2 }; }
        const k = perimeter ? 2+Math.floor(att/4) : 2 + Math.floor(random() * 3); // bounded corner neighbourhoods
        const byDist = rec.slice().sort((a, b) => Math.hypot(a.x + a.v.fine.w / 2 - anchor.x, a.y + a.v.fine.h / 2 - anchor.y) - Math.hypot(b.x + b.v.fine.w / 2 - anchor.x, b.y + b.v.fine.h / 2 - anchor.y));
        const removed = perimeter ? byDist.filter(r=>!r.p.pinned).slice(0,k) : byDist.slice(0, k).filter(r => !r.p.pinned);
        if(!removed.length)continue;
        const keep = rec.filter(r => !removed.includes(r));
        // rebuild grids from the kept pieces
        const fine = baseFine.clone(), coarse = baseCoarse.clone();
        for (const r of keep) { fine.stamp(r.v.fine.bits, r.v.fine.w, r.v.fine.h, r.x, r.y, r.p.id); for (let yy = 0; yy < r.v.fine.h; yy++) for (let xx = 0; xx < r.v.fine.w; xx++) if (r.v.fine.bits[yy * r.v.fine.w + xx]) { const gx = Math.floor((r.x + xx) / ratio), gy = Math.floor((r.y + yy) / ratio); if (gx >= 0 && gy >= 0 && gx < coarse.W && gy < coarse.H) coarse.set(gx, gy); } }
        coarse.buildSAT();
        // Reinsert the complete missing order before its removed neighbours.
        // Corner repair uses the normal rotation set and shape guidance.
        const missing = missingIds.map(id => prepared.find(x => x.id === id)).filter(Boolean);
        if (missing.some(p => p.pinned)) continue;
        const queue = missing.concat(removed.map(r => r.p).sort((a, b) => guidedOrderScore(b,keep,job.packingHints)-guidedOrderScore(a,keep,job.packingHints) || b.areaPt2 - a.areaPt2));
        const newRec = keep.slice(); let ok = true, cells = keep.reduce((n,r) => n + r.v.cells, 0);
        for (const p of queue) {
          if (outOfTime()) { ok = false; break; }
          const pos = await measuredSearch({ ...p, variants: variantsFor(p, repairAngles) }, fine, coarse, ratio, 0.35, perimeter ? 0 : 0.02, random, corner?.right || 0, corner?.bottom || 0, best.stripPacked ? stripOf(newRec) : null);
          if (!pos) { ok = false; break; }
          const { v, x, y } = pos;
          if ((cells + v.cells) / usableCellsFine > maxFill) { ok = false; break; }
          cells += v.cells;
          fine.stamp(v.fine.bits, v.fine.w, v.fine.h, x, y, p.id);
          for (let yy = 0; yy < v.fine.h; yy++) for (let xx = 0; xx < v.fine.w; xx++) if (v.fine.bits[yy * v.fine.w + xx]) { const gx = Math.floor((x + xx) / ratio), gy = Math.floor((y + yy) / ratio); if (gx >= 0 && gy >= 0 && gx < coarse.W && gy < coarse.H) coarse.set(gx, gy); }
          coarse.buildSAT();
          newRec.push({ p, v, x, y });
        }
        if (cb.onStage) cb.onStage("repair", att + 1, attempts);
        await yieldNow();
        if (!ok) continue;
        // success: everything placed — rebuild the public layout from newRec
        const placements = newRec.map(r => ({ id: r.p.id, angle: r.v.angle, cxPt: (r.x + r.v.solid.cx) / fineRes, cyPt: (r.y + r.v.solid.cy) / fineRes, xPt: (r.x + (r.v.fine.w - r.v.solid.w) / 2) / fineRes, yPt: (r.y + (r.v.fine.h - r.v.solid.h) / 2) / fineRes, wPt: r.v.solid.w / fineRes, hPt: r.v.solid.h / fineRes, repaired: true }));
        const placedCells = newRec.reduce((n, r) => n + r.v.cells, 0);
        const placedIds = new Set(placements.map(p => p.id));
        const rejects = prepared.filter(p => !placedIds.has(p.id)).map(p => p.id);
        if(!betterLayout({placements,density:placedCells/usableCellsFine,contactQuality:qualityOf(newRec,fine),envelopePt2:envelopePt2(newRec)},withEnvelope(best),job.sheet))continue;
        Object.assign(best, { placements, rejects, capped: (best.capped || []).filter(id => !placedIds.has(id)), density: placedCells / usableCellsFine, placedCells, placedPt2: placedCells / (fineRes * fineRes), freePt2: fine.freeCells() / (fineRes * fineRes), pocket: pocketPt(coarse, coarseRes), grids: { fine, coarse }, rec: newRec, contactQuality:qualityOf(newRec,fine), repaired: true });
        if(perimeter)best.cornerRepairs=(best.cornerRepairs || 0)+1;
        if (cb.onBest) cb.onBest(publicLayout(best), { trial: best.trial, placed: placements.length, total, rejects, density: best.density, elapsedMs: now() - t0, repaired: true, removed: removed.length });
        return true;
      }
      return false;
    }

    /* ── trials ─────────────────────────────────────────────────────────── */
    best = null; let trials = 0, endedBy = "budget", failStreak = 0, lastRejects = [], lastAdvice = null, guidedTrials = 0;
    const fifo = prepared.some(p => p.orderDate > 0);
    const dates = new Map(); for (const p of prepared) dates.set(p.order, Math.min(dates.get(p.order) ?? Infinity, p.orderDate));
    const rank = new Map([...dates].sort((a, b) => a[1] - b[1] || String(a[0]).localeCompare(String(b[0]))).map(([id], i) => [id, i]));
    // Dates choose sheet membership, never the geometric placement sequence.
    // Admit a whole chronological prefix under the area cap, then let shapes interlock.
    let capOrders = rank.size, admittedCells = 0;
    if (fifo) for (const [id, r] of rank) {
      const cells = prepared.filter(p => p.order === id).reduce((n,p) => n + p.footprintCells, 0);
      if ((admittedCells + cells) / usableCellsFine > maxFill) { capOrders = r; break; }
      admittedCells += cells;
    }
    // A partial sheet that the admitted queue leaves room on follows its green
    // line. A queue that fills the sheet keeps the plain search and ranking.
    fitLine = !!roseAxis && prepared.filter(p => !fifo || rank.get(p.order) < capOrders).reduce((n, p) => n + p.footprintCells, 0) / usableCellsFine < maxFill * 0.9;
    function repairCandidates(layout) {
      if (!layout?.rejects?.length) return [];
      if (!fifo) return layout.rejects.filter(id => !(layout.capped || []).includes(id));
      const next = Math.min(...layout.rejects.map(id => rank.get(prepared.find(p => p.id === id).order)));
      if (next >= capOrders) return [];
      // No repair may let a younger order jump over the first waiting order.
      return prepared.filter(p => rank.get(p.order) === next).map(p => p.id);
    }
    const byAreaDesc = prepared.slice().sort((a, b) => b.areaPt2 - a.areaPt2);
    // orders: pieces sharing `order` travel together — a sheet never holds part of a multi-piece order
    const orderSize = new Map(); for (const p of prepared) orderSize.set(p.order, (orderSize.get(p.order) || 0) + 1);
    const multi = (p) => (orderSize.get(p.order) || 1) > 1;
    const rebuildGrids = (rec) => {
      const fine = baseFine.clone(), coarse = baseCoarse.clone();
      for (const r of rec) { fine.stamp(r.v.fine.bits, r.v.fine.w, r.v.fine.h, r.x, r.y, r.p.id); for (let yy = 0; yy < r.v.fine.h; yy++) for (let xx = 0; xx < r.v.fine.w; xx++) if (r.v.fine.bits[yy * r.v.fine.w + xx]) { const gx = Math.floor((r.x + xx) / ratio), gy = Math.floor((r.y + yy) / ratio); if (gx >= 0 && gy >= 0 && gx < coarse.W && gy < coarse.H) coarse.set(gx, gy); } }
      coarse.buildSAT(); return { fine, coarse };
    };
    // A re-nest may start from an existing layout, but only after rebuilding and
    // validating it against this job's current shapes, pins, dates and fill cap.
    if (job.initialLayout?.length && prepared.length === pieces.length) {
      const rec = [], ids = new Set(); let valid = true;
      for (const pl of job.initialLayout) {
        const p = prepared.find(p => p.id === pl.id);
        if (!p || ids.has(pl.id) || ![pl.cxPt,pl.cyPt,pl.angle].every(Number.isFinite)) { valid = false; break; }
        if (p.pinned && (pl.cxPt !== p.pinned.cxPt || pl.cyPt !== p.pinned.cyPt || pl.angle !== p.pinned.angle)) { valid = false; break; }
        const v = variantsFor(p, [((pl.angle % 360) + 360) % 360])[0];
        if (!v) { valid = false; break; }
        const x = Math.round(pl.cxPt * fineRes - v.solid.cx), y = Math.round(pl.cyPt * fineRes - v.solid.cy);
        const grids = rebuildGrids(rec);
        if (!(p.pinned ? grids.fine.fitsPinned(v.fine.pm,x,y) : grids.fine.fits(v.fine.pm,x,y))) { valid = false; break; }
        ids.add(p.id); rec.push({p,v,x,y});
      }
      const rejects = prepared.filter(p => !ids.has(p.id));
      const cells = rec.reduce((n,r) => n+r.v.cells,0);
      const cutoff = fifo && rejects.length ? Math.min(...rejects.map(p=>rank.get(p.order))) : Infinity;
      if (prepared.some(p=>p.pinned && !ids.has(p.id)) || rec.some(r => rank.get(r.p.order) >= cutoff || rejects.some(p=>p.order===r.p.order)) || cells/usableCellsFine > maxFill) valid = false;
      if (valid && rec.length) {
        const grids = rebuildGrids(rec), placements = rec.map(r=>({id:r.p.id,angle:r.v.angle,cxPt:(r.x+r.v.solid.cx)/fineRes,cyPt:(r.y+r.v.solid.cy)/fineRes,xPt:(r.x+(r.v.fine.w-r.v.solid.w)/2)/fineRes,yPt:(r.y+(r.v.fine.h-r.v.solid.h)/2)/fineRes,wPt:r.v.solid.w/fineRes,hPt:r.v.solid.h/fineRes}));
        best = {placements,rejects:rejects.map(p=>p.id),capped:rejects.filter(p=>fifo && rank.get(p.order)>=capOrders).map(p=>p.id),density:cells/usableCellsFine,contactQuality:qualityOf(rec,grids.fine),trial:-1,stripPacked:cells/usableCellsFine<maxFill*.9,usablePt2:usableCellsFine/(fineRes*fineRes),freePt2:grids.fine.freeCells()/(fineRes*fineRes),placedPt2:cells/(fineRes*fineRes),placedCells:cells,pocket:pocketPt(grids.coarse,coarseRes),grids,rec,retainedInitial:true};
        if (cb.onBest) cb.onBest(publicLayout(best),{trial:-1,placed:placements.length,total:prepared.length,rejects:best.rejects,density:best.density,elapsedMs:now()-t0});
      }
    }
    /* ── careful append ─────────────────────────────────────────────────────
       A few new charms joining a saved sheet (the live Gold and Silver flow). Restarts of the whole construction
       rarely change anything there, and each one pushed the charm into the leftmost gap it fitted, however poorly,
       leaving slivers no later charm could use (the lotus and the sausage dog, 23 Sep). Here the charm's resting
       spots in every gap it fits, at every angle, are graded once (see spotsFor: tight slots and voids far back
       included, 24 Sep), and the charm goes where it leaves the least unusable space:
         waste   what the free space around it loses beyond the charm's own area. Free space is worth the share of
                 the shop's charms that fit the pocket it lies in (see PROBES): an open area is worth all of it, a
                 sliver nothing. So a charm that closes off a pocket most charms could still use pays for it, and one
                 that fills a pocket few could use gains (the dead pockets and the feathers, 24 Sep),
         around  the empty space just outside its outline: each step along the outline adds the free distance to the
                 nearest charm or edge, up to AROUND_MM, so a charm touching its neighbours all round scores near nothing,
         growth  how far it widens the occupied part of the sheet, and a little for lying further along it.
       The best spots are then nudged: slid left against their neighbour, then up or down to the nearer charm or
       edge, and kept there when that grades no worse. Charms join best fit first. One that fits nowhere is set aside
       with its order and reported at once (see pass). cb.onProbe reports the spot being graded, so the page can draw
       the charm turning and moving while it searches.                                                           */
    // one charm at a time, graded spot by spot: on any sheet, empty or not, Rose Gold past its green line included
    const carefulOn = !!job.careful;
    async function carefulAppend() {
      // dated charms wait oldest first, so the window below always holds the oldest orders still waiting
      const byAge = (a, b) => (rank.get(a.order) ?? -1) - (rank.get(b.order) ?? -1) || a.idx - b.idx;
      let admitted = fifo ? prepared.filter(p => rank.get(p.order) < capOrders).sort(byAge) : prepared.slice();
      if (admitted.some(p => p.pinned)) return null;
      /* GOLDOPT (Paul, 12 Nov 2026: 10K / 14K solid gold, "nest the pieces the most efficient possible way"): searches run side by side, each
         placing the same admitted pieces in its own order (job.orderVariant): 0 oldest first, 1 largest first, 2 longest first, then largest
         first shaken by the search's own seed. Which pieces the sheet holds is still decided by age (capOrders); only the sequence changes.
         The tightest layout of them wins (betterLayout). A piece of a multi-piece order still travels with its order: its siblings follow it. */
      if (job.orderVariant) {
        const v = +job.orderVariant, len = p => { const s = p.variants && p.variants[0] && p.variants[0].solid; return s ? Math.max(s.w, s.h) : Math.sqrt(p.areaPt2 || 0); };
        const key = new Map(admitted.map(p => [p, v === 1 ? p.areaPt2 : v === 2 ? len(p) : p.areaPt2 * (1 + 0.45 * (random() * 2 - 1))]));
        const lead = new Map(); for (const p of admitted) lead.set(p.order, Math.max(lead.get(p.order) || -Infinity, key.get(p)));
        admitted = admitted.slice().sort((a, b) => lead.get(b.order) - lead.get(a.order) || String(a.order).localeCompare(String(b.order)) || key.get(b) - key.get(a));
      }
      const MM_PX = fineRes * 72 / 25.4, cellMm2 = 1 / (MM_PX * MM_PX);
      const sliverMm = +job.sliverMm || SLIVER_MM, weights = { ...FIT_WEIGHTS, ...(job.block ? BLOCK_WEIGHTS(baseFine, wallFine, MM_PX, (roseAxis || stripAxis) === "x") : {}), ...(job.fitWeights || {}) };
      /* Gold-filled and Sterling Silver (job.blockEase, Paul 11 Oct: "a somewhat straight vertical line front exactly like we already do with the RG 14/20 sheet"):
         the same block weights, so the front stays straight while the sheet fills, and no cavern opens behind it; but a sheet is judged by how full it
         closes, and the whole strip of stock per mm is a price for a cut sheet, not for one nothing is cut from. Once the front has gone far enough
         along the sheet (job.blockEase = { from, to, scale }: the share of its length where the easing starts and where it ends, and the share of the
         strip's price left at its end) a mm of growth costs less, so the last third of a sheet is fitted for density, as before (measured on 6 seeds:
         the full price closed sheets at 72.7%, against 73.9% without the block; eased 73.8%, fronts as straight as the full price in the first half). */
      let frontNow = 0;
      const gw = () => {
        const e = job.blockEase; if (!e || !job.block) return weights.growth;
        const len = (axisX ? baseFine.W : baseFine.H) - 2 * wallFine, f = Math.max(0, frontNow - wallFine) / Math.max(1, len);
        const k = f <= e.from ? 1 : f >= e.to ? e.scale : 1 + (e.scale - 1) * (f - e.from) / (e.to - e.from);
        return weights.growth * k;
      };
      const rPx = sliverMm * MM_PX / 2, rU = Math.round(3 * rPx), reach = Math.ceil(2 * rPx) + 2, margin = Math.max(reach, Math.ceil(POCKET_MM * MM_PX));
      const aroundU = Math.round(3 * (+job.aroundMm || AROUND_MM) * MM_PX);
      /* Thickness (see THICK): a free cell a disc of TH.mm[k] covers is worth TH.worth[k + 1], one only the sliver disc
         covers TH.worth[0], a sliver nothing, capped by the share of its region as before. Measured on a grid thF times
         coarser than the fine one, where a coarse cell is taken when all its fine cells are.                          */
      const TH = job.thick || THICK, thF = TH.f || 2, thW = TH.worth;
      const thR = TH.mm.map(d => Math.max(1, Math.round(3 * d * MM_PX / 2 / thF)));
      const Dmax = Math.max(...TH.mm), bigMargin = Math.max(margin, Math.ceil(Dmax * MM_PX)), thReach = Math.ceil(Dmax * MM_PX) + 2 * thF;
      const thick2 = (occ2, W2, H2, A2, B2, M2, T2) => {
        const n = W2 * H2;
        chamfer(occ2, W2, H2, A2);
        for (let i = 0; i < n; i++) T2[i] = occ2[i] ? 0 : thW[0];
        for (let k = 0; k < thR.length; k++) {
          const r = thR[k]; let any = 0;
          for (let i = 0; i < n; i++) { const c = A2[i] >= r ? 1 : 0; M2[i] = c; any |= c; }
          if (!any) break;
          chamfer(M2, W2, H2, B2);
          const w = thW[k + 1];
          for (let i = 0; i < n; i++) if (B2[i] <= r && !occ2[i]) T2[i] = w;
        }
      };
      const FW2 = Math.ceil(baseFine.W / thF), FH2 = Math.ceil(baseFine.H / thF);
      const all2 = { occ: new Uint8Array(FW2 * FH2), A: new Int32Array(FW2 * FH2), B: new Int32Array(FW2 * FH2), M: new Uint8Array(FW2 * FH2), T: new Float32Array(FW2 * FH2) };
      let big = null;
      // the second search takes the angles halfway between the first one's, so the two together try twice as many
      const turn = job.exploreRotations && angles.length > 1 ? 180 / angles.length : 0;
      for (const p of admitted) p.careful = variantsFor(p, angles.map(a => (a + turn) % 360));
      const FW = baseFine.W, FH = baseFine.H, axisX = (roseAxis || stripAxis) === "x";
      /* The space the charms have claimed (Paul, 25 Sep: charms tried in a big hole among the charms went "everywhere
         else except inside", and partial Rose Gold sheets spread along the edges). Along each line of the sheet (a row
         when it fills from the left), the charms claim everything up to the farthest one: env[i]. A hole among them
         is claimed space and costs nothing to fill; a charm that reaches past the line claims new space, all of it,
         the gap it leaves behind included. So a charm is charged, at `env`, for the new space it claims less its own
         area: filling a hole earns its area, a snug charm at the open end costs about nothing, and one that leaves a
         gap behind it pays for the gap. That only moves charms toward holes; which spot in a hole is still graded as
         before.                                                                                                      */
      const envAxis = axisX ? "x" : "y", envN = axisX ? FH : FW, envD = axisX ? FW : FH, env = new Int32Array(envN);
      const envelope = () => {
        for (let i = 0; i < envN; i++) {
          let d = 0; while (d < envD && (axisX ? fine.get(d, i) : fine.get(i, d))) d++;
          let e = d;
          for (let k = envD - 1; k >= d; k--) { const gx = axisX ? k : i, gy = axisX ? i : k; if (fine.get(gx, gy) && !edgeFine[gy * FW + gx]) { e = k + 1; break; } }
          env[i] = e;
        }
      };
      /** New space claimed by a charm at (x, y), less its own area, in cells (see env). */
      const envAt = (v, x, y) => envelopeGrowth(env, lineProfile(v.fine, envAxis), x, y, envAxis) - v.cells;
      let fine = baseFine.clone(), coarse = baseCoarse.clone();
      let rec = [], cells = 0, lastProbe = -Infinity, graded = 0;
      let lastStage = null, unjamOn = false;   // (unjamOn: the charms seen moving are an unjam's, see below)
      /* Pairs (Paul, 9 Oct 2026: a mismatched pair, a left and a right of two different charms, goes on one sheet, and "ideally near each
         other"). A piece that asks to be near its group (`near`) is charged `weights.mate` mm² for each mm between it and the nearest
         seated piece of its group, up to MATE_CAP_MM: the second body goes by the first when it costs the sheet little, never at any
         price (in the Rose Gold block the growth of the block costs more than the whole cap). Nothing is charged to any other piece, so
         singles, matching pairs and discs grade exactly as before. The group's saved pieces (job.sheet.fixedPieces) count as seated. */
      const nearGroups = new Set(job.pairNear === false ? [] : prepared.filter(p => p.near && p.group != null).map(p => p.group)), mateOn = nearGroups.size > 0;
      let mateOff = new Set();   // saved charms an unjam attempt has lifted: their old places are not a mate's
      const fixedMates = [];
      if (mateOn) for (const e of job.sheet.fixedPieces || []) {
        if (!e.piece || e.piece.group == null || !nearGroups.has(String(e.piece.group))) continue;
        const v = prepareVariant(e.piece, e.placement.angle, clearancePt, fineRes); if (!v) continue;
        const x0 = Math.round(e.placement.cxPt * fineRes - v.solid.cx), y0 = Math.round(e.placement.cyPt * fineRes - v.solid.cy);
        fixedMates.push({ id: e.placement.id, group: String(e.piece.group), box: [x0, y0, x0 + v.fine.w, y0 + v.fine.h] });
      }
      const mateBoxes = p => {
        const out = [];
        for (const r of rec) if (r.p !== p && r.p.group === p.group) out.push([r.x, r.y, r.x + r.v.fine.w, r.y + r.v.fine.h]);
        for (const f of fixedMates) if (f.group === p.group && f.id !== p.id && !mateOff.has(f.id)) out.push(f.box);
        return out;
      };
      const boxGapMm = (a, b) => Math.hypot(Math.max(0, a[0] - b[2], b[0] - a[2]), Math.max(0, a[1] - b[3], b[1] - a[3])) / MM_PX;
      /** Sets t.mate (mm to the nearest seated mate, capped) and t.mateHas on a spot of piece p; nothing for a piece that is not near. */
      const markMate = (t, p) => {
        if (!mateOn || !p || !p.near || p.group == null) return t;
        const boxes = mateBoxes(p); t.mateHas = boxes.length > 0; t.mate = 0;
        if (boxes.length) { const me = [t.x, t.y, t.x + t.v.fine.w, t.y + t.v.fine.h]; let g = Infinity; for (const b of boxes) g = Math.min(g, boxGapMm(me, b)); t.mate = Math.min(MATE_CAP_MM, g); }
        return t;
      };
      // at most one probe every 40 ms, but always the first of each stage, so every step of the search is shown
      const probe = (p, v, x, y, stage, force) => {
        const t = now(); if (!cb.onProbe || (!force && stage === lastStage && t - lastProbe < 40)) return; lastProbe = t; lastStage = stage;
        cb.onProbe({ id: p.id, angle: v.angle, cxPt: (x + v.solid.cx) / fineRes, cyPt: (y + v.solid.cy) / fineRes, stage, graded, ...(unjamOn ? { unjam: true, saved: !!p.locked } : {}) });
      };
      // what the free space on the whole sheet is worth before this charm (see PROBES), summed so any window reads it at once
      const all = { sh: new Float32Array(FW * FH), occ: new Uint8Array(FW * FH), A: new Int32Array(FW * FH), B: new Int32Array(FW * FH), out: new Uint8Array(FW * FH), label: new Int32Array(FW * FH), stack: new Int32Array(FW * FH), val: new Float32Array(FW * FH), regions: [] }, valSAT = new Float64Array((FW + 1) * (FH + 1)), valSATL = new Float64Array((FW + 1) * (FH + 1));
      let exactN = 0, lastBonus = 0;
      const valueInL = (x0, y0, x1, y1) => { x0 = Math.max(0, x0); y0 = Math.max(0, y0); x1 = Math.min(FW, x1); y1 = Math.min(FH, y1); if (x1 <= x0 || y1 <= y0) return 0; const W1 = FW + 1; return valSATL[y1 * W1 + x1] - valSATL[y0 * W1 + x1] - valSATL[y1 * W1 + x0] + valSATL[y0 * W1 + x0]; };
      const probes = probeVariants(fineRes, erodeFine, halfGapFine), padCells = Math.round(MM_PX), openU = OPEN_MM * MM_PX * 1.5;
      const valueIn = (x0, y0, x1, y1) => { x0 = Math.max(0, x0); y0 = Math.max(0, y0); x1 = Math.min(FW, x1); y1 = Math.min(FH, y1); if (x1 <= x0 || y1 <= y0) return 0; const W1 = FW + 1; return valSAT[y1 * W1 + x1] - valSAT[y0 * W1 + x1] - valSAT[y1 * W1 + x0] + valSAT[y0 * W1 + x0]; };
      /** Label the regions of free cells a SLIVER_MM disc sweeps (4-connected) inside [x0, x1) × [y0, y1) of a domain;
          each gets its size, box, widest free circle (in chamfer units) and whether it runs into the edge of the box. */
      const regionsOf = (occ, out, A, label, stack, W, x0, y0, x1, y1, visit) => {
        const regions = [];
        for (let y = y0; y < y1; y++) for (let x = x0; x < x1; x++) {
          const i0 = y * W + x; if (occ[i0] || out[i0] || label[i0] >= 0) continue;
          const id = regions.length, r = { size: 0, bb: [x, y, x + 1, y + 1], maxA: 0, edge: false, kept: 0, same: -2 };
          // (SEARCHFAST: a cell on the stack is its row and column together, so neither is worked out again by a division; the same cells in the same order)
          let sp = 0, size = 0, bx0 = x, by0 = y, bx1 = x + 1, by1 = y + 1, maxA = 0, edge = false; stack[sp++] = y << 14 | x; label[i0] = id;
          while (sp) {
            const at = stack[--sp], cx = at & 16383, cy = at >> 14, i = cy * W + cx, av = A[i];
            size++; if (av > maxA) maxA = av;
            if (cx < bx0) bx0 = cx; if (cx >= bx1) bx1 = cx + 1; if (cy < by0) by0 = cy; if (cy >= by1) by1 = cy + 1;
            if (cx === x0 || cy === y0 || cx === x1 - 1 || cy === y1 - 1) edge = true;
            if (visit) visit(r, i, cx, cy);
            if (cx > x0 && !occ[i - 1] && !out[i - 1] && label[i - 1] < 0) { label[i - 1] = id; stack[sp++] = at - 1; }
            if (cx < x1 - 1 && !occ[i + 1] && !out[i + 1] && label[i + 1] < 0) { label[i + 1] = id; stack[sp++] = at + 1; }
            if (cy > y0 && !occ[i - W] && !out[i - W] && label[i - W] < 0) { label[i - W] = id; stack[sp++] = at - 16384; }
            if (cy < y1 - 1 && !occ[i + W] && !out[i + W] && label[i + W] < 0) { label[i + W] = id; stack[sp++] = at + 16384; }
          }
          r.size = size; r.maxA = maxA; r.edge = edge; r.bb[0] = bx0; r.bb[1] = by0; r.bb[2] = bx1; r.bb[3] = by1;
          regions.push(r);
        }
        return regions;
      };
      const sheetValue = () => {
        for (let y = 0; y < FH; y++) for (let x = 0; x < FW; x++) all.occ[y * FW + x] = fine.get(x, y);
        sliverCells(all.occ, FW, FH, rU, all.A, all.B, all.out);
        all.label.fill(-1);
        all.regions = regionsOf(all.occ, all.out, all.A, all.label, all.stack, FW, 0, 0, FW, FH);
        const D = { W: FW, H: FH, occ: all.occ, label: all.label };
        for (let id = 0; id < all.regions.length; id++) { const r = all.regions[id]; r.share = r.maxA >= openU ? 1 : regionShare(D, id, r.bb, probes, padCells); }
        for (let y2 = 0; y2 < FH2; y2++) for (let x2 = 0; x2 < FW2; x2++) {
          let o = 1;
          for (let dy = 0; dy < thF && o; dy++) for (let dx = 0; dx < thF; dx++) { const gx = x2 * thF + dx, gy = y2 * thF + dy, gi = gy * FW + gx; if (gx < FW && gy < FH && (!all.occ[gi] || edgeFine[gi])) { o = 0; break; } }
          all2.occ[y2 * FW2 + x2] = o;
        }
        thick2(all2.occ, FW2, FH2, all2.A, all2.B, all2.M, all2.T);
        for (let y = 0; y < FH; y++) for (let x = 0; x < FW; x++) {
          const i = y * FW + x, sh = all.label[i] >= 0 ? all.regions[all.label[i]].share : 0, t = all2.T[((y / thF) | 0) * FW2 + ((x / thF) | 0)];
          all.sh[i] = sh; all.val[i] = sh < t ? sh : t;
        }
        for (let y = 1; y <= FH; y++) { let row = 0; for (let x = 1; x <= FW; x++) { row += all.val[(y - 1) * FW + x - 1]; valSAT[y * (FW + 1) + x] = valSAT[(y - 1) * (FW + 1) + x] + row; } }
        for (let y = 1; y <= FH; y++) { let row = 0; for (let x = 1; x <= FW; x++) { row += all.sh[(y - 1) * FW + x - 1]; valSATL[y * (FW + 1) + x] = valSATL[(y - 1) * (FW + 1) + x] + row; } }
        envelope();
      };
      /* How far the charms already reach along the sheet: the block's front, past which each mm costs a whole strip (BLOCK_WEIGHTS).
         Only charms count, never edgeFine: the inset band, the corner keep-outs or stock a green line already cut away.
         (STR1, Paul 11 Nov 2026: a Rose Gold sheet "doesn't follow the rule of keeping things straight ... they should be added as straight
         as practical while keeping things efficient". The far corners' keep-out triangles (CRN1, 9 Nov) reach past the inset, so they read as
         a charm at the sheet's far end: the front was the whole sheet from the first charm, growth cost nothing, and charms spread to the far
         edge on every sheet. And on a cut sheet the stock cut away read as charms, so every bay of a ragged old line was "behind the front" at
         no cost, and new charms followed the old staircase instead of levelling it. Counting only charms, the deepest bays fill first.) */
      const reachOf = () => {
        if (axisX) { for (let x = FW - wallFine - 1; x >= wallFine; x--) for (let y = wallFine; y < FH - wallFine; y++) if (fine.get(x, y) && !edgeFine[y * FW + x]) return x + 1; }
        else { for (let y = FH - wallFine - 1; y >= wallFine; y--) for (let x = wallFine; x < FW - wallFine; x++) if (fine.get(x, y) && !edgeFine[y * FW + x]) return y + 1; }
        return wallFine;
      };
      /** Occupied cells under a packed ring at (x, y); cells off the sheet count as occupied, each once. */
      const ringOccupied = (pm, x, y) => {
        const bits = pm.variants[x & 31], wx = x >> 5, gw = fine.words, mw = pm.words, g = fine.occ; let n = 0;
        for (let r = 0; r < pm.h; r++) {
          const gy = y + r, mi = r * mw;
          if (gy < 0 || gy >= fine.H) { for (let k = 0; k < mw; k++) n += popcount32(bits[mi + k]); continue; }
          const gi = gy * gw + wx;
          for (let k = 0; k < mw; k++) { const gk = wx + k, a = (gk < 0 || gk >= gw ? 0xFFFFFFFF : g[gi + k]) & bits[mi + k]; if (a) n += popcount32(a); }
        }
        return n;
      };
      let local = null;
      /** What a charm at (x, y) costs the free space around it beyond its own area, in cells: the worth of the space
          it covers and of the space it leaves in pockets no longer open to the rest, less its own area. Filling
          space few charms could use costs less than nothing; closing off a pocket costs what the pocket was worth. */
      const lossLive = (v, x, y) => {
        const cx0 = x - margin, cy0 = y - margin, cx1 = x + v.fine.w + margin, cy1 = y + v.fine.h + margin;
        const X0 = Math.max(0, cx0 - reach), Y0 = Math.max(0, cy0 - reach), X1 = Math.min(FW, cx1 + reach), Y1 = Math.min(FH, cy1 + reach);
        const W = X1 - X0, H = Y1 - Y0, n = W * H;
        if (!local || local.n < n) local = { n, occ: new Uint8Array(n), A: new Int32Array(n), B: new Int32Array(n), out: new Uint8Array(n), label: new Int32Array(n), stack: new Int32Array(n) };
        const { occ } = local, words = fine.words, g = fine.occ;
        for (let yy = 0; yy < H; yy++) { const row = (Y0 + yy) * words; for (let xx = 0, i = yy * W; xx < W; xx++, i++) { const gx = X0 + xx; occ[i] = (g[row + (gx >> 5)] >>> (gx & 31)) & 1; } }
        const bits = v.fine.bits, mw = v.fine.w;
        for (let r = 0; r < v.fine.h; r++) { const yy = y + r - Y0; if (yy < 0 || yy >= H) continue; for (let c = 0; c < mw; c++) if (bits[r * mw + c]) { const xx = x + c - X0; if (xx >= 0 && xx < W) occ[yy * W + xx] = 1; } }
        sliverCells(occ, W, H, rU, local.A, local.B, local.out);
        const ax0 = Math.max(cx0, X0) - X0, ay0 = Math.max(cy0, Y0) - Y0, ax1 = Math.min(cx1, X1) - X0, ay1 = Math.min(cy1, Y1) - Y0;
        local.label.fill(-1, 0, n);
        const regions = regionsOf(occ, local.out, local.A, local.label, local.stack, W, ax0, ay0, ax1, ay1, (r, i, cx, cy) => {
          const gi = (Y0 + cy) * FW + X0 + cx, gl = all.label[gi];
          r.kept += all.sh[gi]; r.same = r.same === -2 ? gl : r.same === gl ? gl : -1;
        });
        let after = 0;
        const D = { W, H, occ, label: local.label };
        for (let id = 0; id < regions.length; id++) {
          const r = regions[id];
          if (r.edge) after += r.kept;
          else if (r.same >= 0 && all.regions[r.same].size === r.size) { after += r.size * all.regions[r.same].share; r.keep = true; }
          else after += r.size * (r.maxA >= openU ? 1 : regionShare(D, id, r.bb, probes, padCells));
        }
        // the bound: share less thickness worth over the cells whose worth the charm can take (covered, sliver, changed pocket)
        let bonus = 0;
        for (let yy = ay0; yy < ay1; yy++) for (let xx = ax0, i = yy * W + ax0, gi = (Y0 + yy) * FW + X0 + ax0; xx < ax1; xx++, i++, gi++) {
          const d = all.sh[gi] - all.val[gi]; if (d <= 0) continue;
          if (occ[i] || local.out[i]) { bonus += d; continue; }
          const id = local.label[i]; if (id < 0) { bonus += d; continue; }
          const r = regions[id]; if (!r.edge && !r.keep) bonus += d;
        }
        lastBonus = bonus;
        return valueInL(X0 + ax0, Y0 + ay0, X0 + ax1, Y0 + ay1) - after - v.cells;
      };
      const lossAt = (v, x, y) => {
        const cx0 = x - margin, cy0 = y - margin, cx1 = x + v.fine.w + margin, cy1 = y + v.fine.h + margin;
        const X0 = Math.max(0, cx0 - reach), Y0 = Math.max(0, cy0 - reach), X1 = Math.min(FW, cx1 + reach), Y1 = Math.min(FH, cy1 + reach);
        const W = X1 - X0, H = Y1 - Y0, n = W * H;
        if (!local || local.n < n) local = { n, occ: new Uint8Array(n), A: new Int32Array(n), B: new Int32Array(n), out: new Uint8Array(n), label: new Int32Array(n), stack: new Int32Array(n) };
        const { occ } = local, words = fine.words, g = fine.occ;
        for (let yy = 0; yy < H; yy++) { const row = (Y0 + yy) * words; for (let xx = 0, i = yy * W; xx < W; xx++, i++) { const gx = X0 + xx; occ[i] = (g[row + (gx >> 5)] >>> (gx & 31)) & 1; } }
        const bits = v.fine.bits, mw = v.fine.w;
        for (let r = 0; r < v.fine.h; r++) { const yy = y + r - Y0; if (yy < 0 || yy >= H) continue; for (let c = 0; c < mw; c++) if (bits[r * mw + c]) { const xx = x + c - X0; if (xx >= 0 && xx < W) occ[yy * W + xx] = 1; } }
        sliverCells(occ, W, H, rU, local.A, local.B, local.out);
        const ax0 = Math.max(cx0, X0) - X0, ay0 = Math.max(cy0, Y0) - Y0, ax1 = Math.min(cx1, X1) - X0, ay1 = Math.min(cy1, Y1) - Y0;
        local.label.fill(-1, 0, n);
        // regions that run out of the window are still part of the space beyond it and keep their worth cell by cell;
        // one inside it is a pocket: worth what it was if it is a region the sheet already had, else what PROBES say
        const regions = regionsOf(occ, local.out, local.A, local.label, local.stack, W, ax0, ay0, ax1, ay1, (r, i, cx, cy) => {
          const gi = (Y0 + cy) * FW + X0 + cx, gl = all.label[gi];
          r.kept += all.val[gi]; r.same = r.same === -2 ? gl : r.same === gl ? gl : -1;
        });
        const D = { W, H, occ, label: local.label };
        const cap = new Float32Array(regions.length);
        for (let id = 0; id < regions.length; id++) {
          const r = regions[id];
          cap[id] = r.edge ? -1 : r.same >= 0 && all.regions[r.same].size === r.size ? all.regions[r.same].share : r.maxA >= openU ? 1 : regionShare(D, id, r.bb, probes, padCells);
        }
        // the bigger counting window (thickness reaches further), aligned to the coarse grid, and its coarse domain
        const bx0 = Math.max(0, x - bigMargin), by0 = Math.max(0, y - bigMargin), bx1 = Math.min(FW, x + v.fine.w + bigMargin), by1 = Math.min(FH, y + v.fine.h + bigMargin);
        const qx0 = Math.floor(Math.max(0, bx0 - thReach) / thF), qy0 = Math.floor(Math.max(0, by0 - thReach) / thF), qx1 = Math.ceil(Math.min(FW, bx1 + thReach) / thF), qy1 = Math.ceil(Math.min(FH, by1 + thReach) / thF);
        const W2 = qx1 - qx0, H2 = qy1 - qy0, n2 = W2 * H2;
        if (!big || big.n < n2) big = { n: n2, occ: new Uint8Array(n2), A: new Int32Array(n2), B: new Int32Array(n2), M: new Uint8Array(n2), T: new Float32Array(n2) };
        const occ2 = big.occ;
        for (let y2 = 0; y2 < H2; y2++) for (let x2 = 0; x2 < W2; x2++) {
          let o = 1;
          for (let dy = 0; dy < thF && o; dy++) for (let dx = 0; dx < thF; dx++) {
            const gx = (qx0 + x2) * thF + dx, gy = (qy0 + y2) * thF + dy;
            if (gx >= FW || gy >= FH) continue;
            if (((g[gy * words + (gx >> 5)] >>> (gx & 31)) & 1) && !edgeFine[gy * FW + gx]) continue;
            const mx = gx - x, my = gy - y;
            if (mx >= 0 && my >= 0 && mx < mw && my < v.fine.h && bits[my * mw + mx]) continue;
            o = 0; break;
          }
          occ2[y2 * W2 + x2] = o;
        }
        thick2(occ2, W2, H2, big.A, big.B, big.M, big.T);
        const T2 = big.T, lab = local.label, sx0 = X0 + ax0, sy0 = Y0 + ay0, sx1 = X0 + ax1, sy1 = Y0 + ay1;
        let after = 0;
        for (let gy = by0; gy < by1; gy++) {
          const trow = (((gy / thF) | 0) - qy0) * W2 - qx0, inY = gy >= sy0 && gy < sy1;
          for (let gx = bx0; gx < bx1; gx++) {
            if ((g[gy * words + (gx >> 5)] >>> (gx & 31)) & 1) continue;
            const t = T2[trow + ((gx / thF) | 0)];
            let c;
            if (inY && gx >= sx0 && gx < sx1) {
              const i = (gy - Y0) * W + gx - X0; if (occ[i]) continue;
              const id = lab[i]; if (id < 0) continue;
              c = cap[id] < 0 ? all.sh[gy * FW + gx] : cap[id];
            } else { const gi = gy * FW + gx; if (all.out[gi]) continue; c = all.sh[gi]; }
            after += c < t ? c : t;
          }
        }
        return valueIn(bx0, by0, bx1, by1) - after - v.cells;
      };
      /** Empty space around a charm at (x, y), in cells: the free distance beyond each outline cell to the nearest charm
          or edge on the sheet as it stands, up to aroundU. Off the sheet is the edge. */
      const aroundAt = (v, x, y) => {
        const e = v.outline || (v.outline = (() => { const r = ring(v.fine.bits, v.fine.w, v.fine.h, 1), at = []; for (let yy = 0; yy < r.h; yy++) for (let xx = 0; xx < r.w; xx++) if (r.bits[yy * r.w + xx]) at.push(xx - 1, yy - 1); return Int16Array.from(at); })());
        const A = all.A; let s = 0;
        for (let k = 0; k < e.length; k += 2) { const gx = x + e[k], gy = y + e[k + 1]; if (gx < 0 || gy < 0 || gx >= FW || gy >= FH) continue; const d = A[gy * FW + gx]; s += d < aroundU ? d : aroundU; }
        return s / 3;
      };
      /** The grade of a spot: higher is better, in mm² of space given up. */
      const grade = (v, x, y, front, p) => {
        const waste = lossAt(v, x, y) * cellMm2;
        const around = aroundAt(v, x, y) * cellMm2;
        const far = axisX ? x + v.fine.w : y + v.fine.h, growth = Math.max(0, far - front) / MM_PX;
        const along = (axisX ? x + v.fine.w / 2 : y + v.fine.h / 2) / MM_PX, claim = envAt(v, x, y) * cellMm2;
        const mated = markMate({ v, x, y }, p);
        graded++;
        return { waste, around, growth, along, claim, far, ...(mated.mateHas !== undefined ? { mate: mated.mate, mateHas: mated.mateHas } : {}), fit: -(waste + weights.around * around + gw() * growth + weights.along * along + weights.env * claim + weights.mate * (mated.mate || 0)) };
      };
      /* Where a charm can go, exactly. At each angle every position on the fine grid is legal or not; the positions
         are taken 4×4 at a time: a block is out when even the part of the charm all 16 positions share hits
         something, in when everything any of them covers is clear, and only the rest are tested one by one. So a
         spot the charm fits with no room to spare, which the coarse scan could not see, is found like any other.
         The legal positions form regions, one for each gap, pocket or open area the charm fits in at that angle.
         A region's corners (positions stopped both across and along the sheet) are where the charm rests against
         its neighbours; the snuggest few corners of every region are kept, so no gap, however far back or however
         tight, goes untried, and the snuggest corners at each angle are kept on top of those.                     */
      const cropped = (bits, W, H) => {
        let x0 = W, y0 = H, x1 = -1, y1 = -1;
        for (let y = 0; y < H; y++) for (let x = 0; x < W; x++) if (bits[y * W + x]) { if (x < x0) x0 = x; if (x > x1) x1 = x; if (y < y0) y0 = y; if (y > y1) y1 = y; }
        if (x1 < 0) return null;
        const w = x1 - x0 + 1, h = y1 - y0 + 1, out = new Uint8Array(w * h);
        for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) out[y * w + x] = bits[(y + y0) * W + x + x0];
        return { pm: packShifted(out, w, h), x: x0, y: y0 };
      };
      /** What all positions of a ratio×ratio block cover (core) and what any of them covers (hull). */
      const blockMasks = v => {
        const w = v.fine.w, h = v.fine.h, b = v.fine.bits, B = ratio, W2 = w + B - 1, H2 = h + B - 1;
        const rAll = new Uint8Array(W2 * h), rAny = new Uint8Array(W2 * h), core = new Uint8Array(W2 * H2), hull = new Uint8Array(W2 * H2);
        for (let y = 0; y < h; y++) for (let x = 0; x < W2; x++) {
          let all = 1, any = 0;
          for (let o = 0; o < B; o++) { const mx = x - o; if (mx >= 0 && mx < w && b[y * w + mx]) any = 1; else all = 0; }
          rAll[y * W2 + x] = all; rAny[y * W2 + x] = any;
        }
        for (let y = 0; y < H2; y++) for (let x = 0; x < W2; x++) {
          let all = 1, any = 0;
          for (let o = 0; o < B; o++) { const my = y - o; if (my >= 0 && my < h) { if (rAny[my * W2 + x]) any = 1; if (!rAll[my * W2 + x]) all = 0; } else all = 0; }
          core[y * W2 + x] = all; hull[y * W2 + x] = any;
        }
        return { core: cropped(core, W2, H2), hull: cropped(hull, W2, H2) };
      };
      /** What any of 16×16 positions covers (the hull of blockMasks, four blocks wide): on an empty sheet nearly every
          position is legal, and at 2° the 4×4 blocks alone took a third of a charm's time (24 Sep). */
      const wideHull = v => {
        const w = v.fine.w, h = v.fine.h, b = v.fine.bits, S = ratio * 4, W2 = w + S - 1, H2 = h + S - 1;
        const rAny = new Uint8Array(W2 * h), out = new Uint8Array(W2 * H2);
        for (let y = 0; y < h; y++) for (let x = 0; x < W2; x++) { for (let o = 0; o < S; o++) { const mx = x - o; if (mx >= 0 && mx < w && b[y * w + mx]) { rAny[y * W2 + x] = 1; break; } } }
        for (let y = 0; y < H2; y++) for (let x = 0; x < W2; x++) { for (let o = 0; o < S; o++) { const my = y - o; if (my >= 0 && my < h && rAny[my * W2 + x]) { out[y * W2 + x] = 1; break; } } }
        return cropped(out, W2, H2);
      };
      /** Whether every position of a block clears the Rose Gold stock already cut away (see clearOfRemnant): the block
          masks carry no outline, so the charm's own is tested at the block's positions nearest the cut. */
      const blockClear = (v, bx, by, ex, ey) => {
        const rem = fine.remnant, u = v.fine.pm.outline;
        if (!rem || !u) return true;
        if (rem.axis === "x") { for (let y = by; y < ey; y++) if (!clearOfRemnant(rem, u, bx, y)) return false; }
        else for (let x = bx; x < ex; x++) if (!clearOfRemnant(rem, u, x, by)) return false;
        return true;
      };
      let legal = null;
      /** Every legal position of one variant on the sheet as it stands: L[y * PW + x] for the mask's corner at (x, y). */
      const legalMap = v => {
        const pm = v.fine.pm, PW = FW - pm.w + 1, PH = FH - pm.h + 1;
        if (PW <= 0 || PH <= 0) return null;
        const n = PW * PH;
        if (!legal || legal.n < n) legal = { n, L: new Uint8Array(n), C: new Int32Array(n), S: new Int32Array(n) };
        const L = legal.L; L.fill(0, 0, n);
        const { core, hull } = v.blocks || (v.blocks = blockMasks(v)), B = ratio;
        // open space is taken 16×16 positions at a time first: everything any of them covers is clear, so all are legal
        const wide = v.wide === undefined ? (v.wide = fastSpots ? null : wideHull(v)) : v.wide, SB = B * 4;   // (an unjam attempt works on a crowded sheet, where open space to skip is rare)
        for (let sy = 0; sy < PH; sy += SB) for (let sx = 0; sx < PW; sx += SB) {
          const sx1 = Math.min(PW, sx + SB), sy1 = Math.min(PH, sy + SB);
          if (wide && fine.fits(wide.pm, sx + wide.x, sy + wide.y) && blockClear(v, sx, sy, sx1, sy1)) { for (let y = sy; y < sy1; y++) L.fill(1, y * PW + sx, y * PW + sx1); continue; }
          for (let by = sy; by < sy1; by += B) for (let bx = sx; bx < sx1; bx += B) {
            if (core && !fine.fits(core.pm, bx + core.x, by + core.y)) continue;
            const ex = Math.min(PW, bx + B), ey = Math.min(PH, by + B);
            if (hull && fine.fits(hull.pm, bx + hull.x, by + hull.y) && blockClear(v, bx, by, ex, ey)) { for (let y = by; y < ey; y++) L.fill(1, y * PW + bx, y * PW + ex); continue; }
            for (let y = by; y < ey; y++) for (let x = bx; x < ex; x++) if (fine.fits(pm, x, y)) L[y * PW + x] = 1;
          }
        }
        return { L, C: legal.C, S: legal.S, PW, PH, n };
      };
      /** Candidate spots for one charm at every angle: the snuggest corners of every region of legal positions, and
          the snuggest corners at each angle overall. Each spot carries its touch and the gap it sits in. */
      const SEP = 6;
      /** Keep the k snuggest spots in `list`, one of any few that lie within SEP cells of each other. */
      const keep = (list, c, k) => {
        if (list.length === k && c.touch <= list[k - 1].touch) return;
        for (let i = 0; i < list.length; i++) { const o = list[i]; if (Math.abs(o.x - c.x) <= SEP && Math.abs(o.y - c.y) <= SEP) { if (c.touch > o.touch) { list[i] = c; list.sort((a, b) => b.touch - a.touch); } return; } }
        if (list.length < k) list.push(c); else list[k - 1] = c;
        list.sort((a, b) => b.touch - a.touch);
      };
      async function spotsFor(p) {
        const out = [], PER = 3, TOP = 10;
        for (const v of p.careful) {
          if (stopped()) return out;
          const map = legalMap(v); if (!map) continue;
          const { L, C, S, PW, PH, n } = map, top = [], here = [];
          C.fill(-1, 0, n);
          let regions = 0;
          for (let i0 = 0; i0 < n; i0++) {
            if (!L[i0] || C[i0] >= 0) continue;
            const id = regions++, best = []; let sp = 0; S[sp++] = i0; C[i0] = id;
            while (sp) {
              const i = S[--sp], x = i % PW, y = (i - x) / PW;
              const l = x > 0 && L[i - 1], r = x < PW - 1 && L[i + 1], u = y > 0 && L[i - PW], d = y < PH - 1 && L[i + PW];
              if (l && C[i - 1] < 0) { C[i - 1] = id; S[sp++] = i - 1; }
              if (r && C[i + 1] < 0) { C[i + 1] = id; S[sp++] = i + 1; }
              if (u && C[i - PW] < 0) { C[i - PW] = id; S[sp++] = i - PW; }
              if (d && C[i + PW] < 0) { C[i + PW] = id; S[sp++] = i + PW; }
              if ((l && r) || (u && d)) continue;   // free to move both ways along one axis: not resting on anything there
              metrics.positions++;
              const c = { v, x, y, touch: ringOccupied(v.ringFine, x - v.ringPad, y - v.ringPad) };
              keep(best, c, PER); keep(top, c, TOP);
            }
            here.push(...best);
          }
          const seen = new Set(here.map(c => c.x + ":" + c.y));
          for (const c of top) if (!seen.has(c.x + ":" + c.y)) here.push(c);
          for (const c of here) out.push(c);
          if (top[0]) probe(p, v, top[0].x, top[0].y, "turn");
          reportMetrics();
          await yieldNow();
        }
        return out;
      }
      /** Slide left against the neighbour, then up or down to the nearer charm or edge, until it stops moving. */
      const nudge = (p, v, x, y) => {
        const fits = (a, b) => fine.fits(v.fine.pm, a, b);
        for (let round = 0; round < 4; round++) {
          let moved = false;
          if (axisX) { while (fits(x - 1, y)) { x--; moved = true; probe(p, v, x, y, "nudge"); } }
          else { while (fits(x, y - 1)) { y--; moved = true; probe(p, v, x, y, "nudge"); } }
          let a = 0, b = 0;
          if (axisX) { while (fits(x, y - a - 1)) a++; while (fits(x, y + b + 1)) b++; }
          else { while (fits(x - a - 1, y)) a++; while (fits(x + b + 1, y)) b++; }
          const step = a || b ? (a <= b ? -a : b) : 0;
          if (step) { if (axisX) y += step; else x += step; moved = true; probe(p, v, x, y, "nudge"); }
          if (!moved) break;
        }
        return { x, y };
      };
      /** Every candidate spot of one charm, graded on the sheet as it stands; null when stopped. */
      let fastSpots = 0, homeOf = null;   // inside an unjam attempt: only this many of the snuggest spots (by touch) are graded, and a lifted charm's own place stays one of them while it is free
      async function gradeAll(p, front) {
        const spots = await spotsFor(p);
        if (stopped()) return null;
        if (fastSpots && spots.length > fastSpots) { spots.sort((a, b) => b.touch - a.touch); spots.length = fastSpots; }
        const home = homeOf && homeOf.get(p);
        if (home && fine.fits(home.v.fine.pm, home.x, home.y) && !spots.some(s => s.v === home.v && s.x === home.x && s.y === home.y)) spots.push({ v: home.v, x: home.x, y: home.y, touch: ringOccupied(home.v.ringFine, home.x - home.v.ringPad, home.y - home.v.ringPad) });
        for (let i = 0; i < spots.length; i++) {
          const s = spots[i], v = s.v;
          const lb = (lossLive(v, s.x, s.y) - lastBonus) * cellMm2, around = aroundAt(v, s.x, s.y) * cellMm2;
          const far = axisX ? s.x + v.fine.w : s.y + v.fine.h, growth = Math.max(0, far - front) / MM_PX, along = (axisX ? s.x + v.fine.w / 2 : s.y + v.fine.h / 2) / MM_PX, claim = envAt(v, s.x, s.y) * cellMm2;
          markMate(s, p);
          Object.assign(s, { waste: lb, around, growth, along, claim, far, fit: -(lb + weights.around * around + gw() * growth + weights.along * along + weights.env * claim + weights.mate * (s.mate || 0)), staleWaste: true });
          graded++;
          probe(p, s.v, s.x, s.y, "try");
          if ((i & 63) === 63) { if (stopped()) return null; reportMetrics(); await yieldNow(); }
        }
        // exact thickness waste from the best bound down, until no bound left can reach the LEADERS best exact fits
        spots.sort((a, b) => b.fit - a.fit);
        const tops = [];
        for (let i = 0; i < spots.length; i++) {
          const s = spots[i];
          const lead = fastSpots ? FAST_LEADERS : LEADERS;
          if (tops.length >= lead && s.fit <= tops[lead - 1]) break;
          s.waste = lossAt(s.v, s.x, s.y) * cellMm2; s.fit = fitOf(s); s.staleWaste = false; exactN++;
          let k = tops.length; tops.push(s.fit); while (k > 0 && tops[k - 1] < s.fit) { tops[k] = tops[k - 1]; k--; } tops[k] = s.fit;
          if ((i & 63) === 63) { if (stopped()) return null; await yieldNow(); }
        }
        return spots;
      }
      /** The best of a charm's graded spots: the leaders nudged and graded again. */
      const bestOf = (p, spots, front, quiet) => {
        if (!spots.length) return null;
        const scored = spots.slice().sort((a, b) => b.fit - a.fit);
        if (cb.onGrades && !quiet) cb.onGrades(p.id, scored.map(s => ({ angle: s.v.angle, cxPt: (s.x + s.v.solid.cx) / fineRes, cyPt: (s.y + s.v.solid.cy) / fineRes, waste: s.waste, around: s.around, growth: s.growth, fit: s.fit })), scored.length);
        let best = null;
        for (const s of scored.slice(0, 6)) {
          const n = nudge(p, s.v, s.x, s.y), g = n.x === s.x && n.y === s.y ? s : { v: s.v, x: n.x, y: n.y, ...grade(s.v, n.x, n.y, front, p) };
          const pick = g.fit >= s.fit - .5 ? g : s;
          if (!best || pick.fit > best.fit) best = pick;
        }
        return best;
      };
      /** The best `n` of a charm's graded spots that lie well apart, each nudged (an unjam weighs a missed charm's several places). */
      const topDistinct = (p, spots, front, n) => {
        const scored = spots.slice().sort((a, b) => b.fit - a.fit), picks = [];
        for (const s of scored) {
          const far = Math.max(8, Math.round(.35 * Math.min(s.v.fine.w, s.v.fine.h)));
          if (picks.every(q => Math.abs(q.x - s.x) > far || Math.abs(q.y - s.y) > far)) picks.push(s);
          if (picks.length >= n) break;
        }
        return picks.map(s => { const m = nudge(p, s.v, s.x, s.y), g = m.x === s.x && m.y === s.y ? s : { v: s.v, x: m.x, y: m.y, ...grade(s.v, m.x, m.y, front, p) }; return g.fit >= s.fit - .5 ? g : s; });
      };
      /* Look-ahead (Paul, 24 Sep: "look ahead for as many charms as you have available to choose the best one for the
         current situation"). Every waiting charm's spots are graded once on the sheet as it stands, and after each
         placement only what that placement changed is graded again: spots it covers are dropped, spots whose grading
         reaches it or the free space whose worth it changed are graded again, and the charm's resting spots against
         the newly placed charm are added. So every waiting charm, however many, is weighed at every step, not only
         when four or fewer wait. Before a move is made, the best few are each tried ahead: every other waiting charm
         takes the best of its graded spots that the move leaves free, and the move that leaves them the best spots
         goes in, so a charm is not put where it takes the only good spot of another. Trying a move ahead only checks
         which spots it takes, so it costs next to nothing and the charms keep coming one after another.            */
      const AHEAD = job.lookAhead === false ? 0 : 6, STRANDS = 1000;   // moves tried ahead; mm² charged for each charm a move leaves no spot
      const WINDOW = 12;   // the oldest charms weighed together; the next join as these go in, so each step stays quick
      const userStop = () => !!(cb.shouldStop && cb.shouldStop());
      const aheadStats = { rounds: 0, changed: 0 };
      const boxOf = (v, x, y) => [x, y, x + v.fine.w, y + v.fine.h];
      const meets = (a, b, pad) => a[0] - pad < b[2] && b[0] < a[2] + pad && a[1] - pad < b[3] && b[1] < a[3] + pad;
      const lossPad = bigMargin + thReach + 1, aroundPad = Math.ceil(aroundU / 3) + 2;
      /** The box of the cells whose worth differs between two sheetValue fields, joined with `box`. */
      const changedBox = (before, after, box) => {
        let x0 = box[0], y0 = box[1], x1 = box[2], y1 = box[3];
        for (let y = 0; y < FH; y++) for (let x = 0, i = y * FW; x < FW; x++, i++) if (before[i] !== after[i]) { if (x < x0) x0 = x; if (x >= x1) x1 = x + 1; if (y < y0) y0 = y; if (y >= y1) y1 = y + 1; }
        return [x0, y0, x1, y1];
      };
      /** The legal positions of a variant with the mask's corner in [x0, x1) × [y0, y1), taken 4×4 as in legalMap. */
      const legalIn = (v, x0, y0, x1, y1) => {
        const w = x1 - x0, h = y1 - y0, L = new Uint8Array(w * h), pm = v.fine.pm, B = ratio;
        const { core, hull } = v.blocks || (v.blocks = blockMasks(v));
        for (let by = y0; by < y1; by += B) for (let bx = x0; bx < x1; bx += B) {
          if (core && !fine.fits(core.pm, bx + core.x, by + core.y)) continue;
          const ex = Math.min(x1, bx + B), ey = Math.min(y1, by + B);
          if (hull && fine.fits(hull.pm, bx + hull.x, by + hull.y) && blockClear(v, bx, by, ex, ey)) { for (let y = by; y < ey; y++) L.fill(1, (y - y0) * w + bx - x0, (y - y0) * w + ex - x0); continue; }
          for (let y = by; y < ey; y++) for (let x = bx; x < ex; x++) if (fine.fits(pm, x, y)) L[(y - y0) * w + x - x0] = 1;
        }
        return L;
      };
      /** The snuggest k resting spots of a variant within a cell of box m: corners of its legal positions there. */
      const restingNear = (v, m, k) => {
        const pm = v.fine.pm, PW = FW - pm.w + 1, PH = FH - pm.h + 1;
        if (PW <= 0 || PH <= 0) return [];
        const x0 = Math.max(0, m[0] - pm.w - 2), y0 = Math.max(0, m[1] - pm.h - 2), x1 = Math.min(PW, m[2] + 2), y1 = Math.min(PH, m[3] + 2);
        if (x1 <= x0 || y1 <= y0) return [];
        const w = x1 - x0, L = legalIn(v, x0, y0, x1, y1), list = [];
        // a neighbour off the sheet is blocked; one inside the sheet but outside the window is unknown (-1)
        const at = (x, y) => x < 0 || y < 0 || x >= PW || y >= PH ? 0 : x < x0 || y < y0 || x >= x1 || y >= y1 ? -1 : L[(y - y0) * w + x - x0];
        for (let y = y0; y < y1; y++) for (let x = x0; x < x1; x++) {
          if (!L[(y - y0) * w + x - x0]) continue;
          const l = at(x - 1, y), r = at(x + 1, y), u = at(x, y - 1), d = at(x, y + 1);
          if (l < 0 || r < 0 || u < 0 || d < 0 || (l && r) || (u && d)) continue;
          keep(list, { v, x, y, touch: ringOccupied(v.ringFine, x - v.ringPad, y - v.ringPad) }, k);
        }
        return list;
      };
      /** One charm's graded spots brought up to date with the placements made since ({box, chg} each): a new list, the
          cached spots are not changed. Spots a placement covers are dropped, and the snuggest few spots resting
          against it, over all angles, are added and graded. A spot whose grade a placement changes is only marked:
          grades are brought up to date from the top of the list down until its leaders are all current, since only
          the leaders are ever picked, and a marked spot is graded when it rises among them. So each placement costs
          the other waiting charms a few dozen grades, not hundreds.                                               */
      const LEADERS = 16, RESTING = 24, FAST_LEADERS = 6;
      const fitOf = t => -(t.waste + weights.around * t.around + gw() * t.growth + weights.along * t.along + weights.env * t.claim + weights.mate * (t.mate || 0));
      const refresh = (p, spots, events, front) => {
        const out = [], seen = new Set(), key = c => c.v.angle + ":" + c.x + ":" + c.y;
        for (const s of spots) {
          const b = boxOf(s.v, s.x, s.y);
          if (events.some(e => meets(b, e.box, 1)) && !fine.fits(s.v.fine.pm, s.x, s.y)) continue;
          const t = { ...s };
          if (events.some(e => meets(b, e.chg, lossPad))) t.staleWaste = true;
          if (events.some(e => meets(b, e.box, aroundPad))) t.staleAround = true;
          t.growth = Math.max(0, t.far - front) / MM_PX; t.claim = envAt(t.v, t.x, t.y) * cellMm2; markMate(t, p); t.fit = fitOf(t);
          out.push(t); seen.add(key(t));
        }
        for (const e of events) {
          const near = [];
          for (const v of p.careful) for (const c of restingNear(v, e.box, 2)) if (!seen.has(key(c))) near.push(c);
          near.sort((a, b) => b.touch - a.touch);
          for (const c of near.slice(0, RESTING)) { if (seen.has(key(c))) continue; seen.add(key(c)); out.push(Object.assign(c, grade(c.v, c.x, c.y, front, p))); metrics.positions++; }
        }
        for (let changed = true; changed;) {
          out.sort((a, b) => b.fit - a.fit); changed = false;
          for (let i = 0; i < Math.min(fastSpots ? FAST_LEADERS : LEADERS, out.length); i++) {
            const t = out[i]; if (!t.staleWaste && !t.staleAround) continue;
            if (t.staleWaste) { t.waste = lossAt(t.v, t.x, t.y) * cellMm2; t.staleWaste = false; }
            if (t.staleAround) { t.around = aroundAt(t.v, t.x, t.y) * cellMm2; t.staleAround = false; }
            t.fit = fitOf(t); graded++; changed = true;
          }
        }
        return out;
      };
      /* A charm with no legal spot at any angle has none later either: each charm placed after it only takes room. It is
         set aside with the rest of its order, since a sheet never holds part of an order, and so is a charm that would
         take the sheet past its fill ceiling; the others go on, and the pass ends when every charm is placed or set
         aside. The usual search used to run its whole budget for such a charm, and a sheet with no room left searched
         for minutes at every later order (Paul, 24 Sep). A charm that fitted the sheet as it was, but lost its spot to a
         charm placed before it, gets a second pass that seats it first; the pass seating more charms is kept.      */
      const hadRoom = new Set();
      const fitsOn = (p, grid) => {
        const keep = fine; fine = grid;
        try { return p.careful.some(v => { const m = legalMap(v); if (!m) return false; for (let i = 0; i < m.n; i++) if (m.L[i]) return true; return false; }); }
        finally { fine = keep; }
      };
      /* A pocket pass (refill = { rec, pool }) goes on from the layout it is given instead of starting from the saved sheet:
         the charms already seated stay where they are, and the pool, the orders the passes before turned away, is tried
         against what is left, the oldest order first (see POCKET_MS). */
      async function pass(first, refill) {
        if (!refill) for (const r of rec) probe(r.p, r.v, r.x, r.y, "lift", true);
        if (refill) { rec = refill.rec.slice(); ({ fine, coarse } = rebuildGrids(rec)); cells = rec.reduce((n, r) => n + r.v.cells, 0); }
        else { fine = baseFine.clone(); coarse = baseCoarse.clone(); rec = []; cells = 0; }
        const left = refill ? refill.pool.slice() : admitted.slice(), noRoom = [], over = [], stranded = [], liftedOrders = new Set();
        // p and the rest of its order leave; true when charms already placed were lifted, so the sheet changed. The room
        // they leave may now seat a charm set aside before, so those wait again, except the charms of an order lifted
        // once: an order is never lifted twice, so this ends.
        const setAside = (p, list) => {
          const order = multi(p) ? p.order : null;
          for (const q of left.slice()) if (q === p || (order != null && q.order === order)) { left.splice(left.indexOf(q), 1); list.push(q); }
          const lifted = order == null ? [] : rec.filter(r => r.p.order === order);
          if (!lifted.length) return false;
          rec = rec.filter(r => !lifted.includes(r)); cells = rec.reduce((n, r) => n + r.v.cells, 0);
          ({ fine, coarse } = rebuildGrids(rec));
          for (const r of lifted) { list.push(r.p); probe(r.p, r.v, r.x, r.y, "lift", true); }
          liftedOrders.add(order);
          for (const l of [noRoom, over]) for (let i = l.length - 1; i >= 0; i--) if (!liftedOrders.has(l[i].order)) left.push(...l.splice(i, 1));
          if (fifo) left.sort(byAge);
          return true;
        };
        if (cb.onStage) cb.onStage("careful", 0, left.length);
        // each waiting charm's graded spots and how many of the placements since the start they have seen
        const cache = new Map(), events = [];
        // a charm whose known spots were all taken is searched afresh, so "no spot" always means none on the sheet
        const current = async (p, front) => {
          let c = cache.get(p);
          if (c && c.at < events.length) { const spots = refresh(p, c.spots, events.slice(c.at), front); c = spots.length ? { spots, at: events.length } : null; }
          if (!c) { const spots = await gradeAll(p, front); if (!spots) return null; c = { spots, at: events.length }; }
          cache.set(p, c);
          return c.spots;
        };
        /** What a move leaves the other waiting charms: its own grade and, for each of them, the best of its graded
            spots the move leaves free, less STRANDS for each one it leaves none. */
        const ahead = (mv, others) => {
          const box = boxOf(mv.v, mv.x, mv.y), keepFine = fine;
          fine = fine.clone(); fine.stamp(mv.v.fine.bits, mv.v.fine.w, mv.v.fine.h, mv.x, mv.y, mv.p.id);
          probe(mv.p, mv.v, mv.x, mv.y, "try", true);
          let score = mv.fit;
          try {
            for (const q of others) {
              const c = cache.get(q); if (!c || c.at < events.length) continue;
              let best = -Infinity;
              // (the mate of a near piece: its spots count what the move does to its distance from the piece the move seats)
              const mateQ = mateOn && q.near && mv.p.near && q.group != null && q.group === mv.p.group;
              if (!mateQ) { for (const s of c.spots) if (s.fit > best && (!meets(boxOf(s.v, s.x, s.y), box, 1) || fine.fits(s.v.fine.pm, s.x, s.y))) best = s.fit; }
              else for (const s of c.spots) {
                if (meets(boxOf(s.v, s.x, s.y), box, 1) && !fine.fits(s.v.fine.pm, s.x, s.y)) continue;
                const d = Math.min(MATE_CAP_MM, boxGapMm(boxOf(s.v, s.x, s.y), box)), f = s.fit - weights.mate * (s.mateHas ? Math.min(0, d - (s.mate || 0)) : d);
                if (f > best) best = f;
              }
              if (best === -Infinity && !mv.strand) mv.strand = q;
              score += best > -Infinity ? best : -STRANDS;
            }
          } finally { fine = keepFine; }
          return score;
        };
        // out of time, the charms placed so far are kept and the rest wait; stopped by the operator, nothing is kept
        let timedOut = false, mustFailed = null;
        sheetValue();
        while (left.length) {
          if (stopped()) { if (userStop()) return null; timedOut = true; break; }
          const front = reachOf(); frontNow = front;
          // best fit first over every waiting charm: each finds its best spot on the sheet as it is
          const firsts = left.filter(p => first.has(p)), moves = [];
          let lifted = false;
          // a pocket pass takes the oldest waiting order, every piece of it, before any younger one
          // (an unjam weighs several places of the missed charm against what each leaves the lifted ones, so those are graded too)
          // the charm to place now: the ones named first, then (focus "big") the biggest left, each weighed at several places
          const focus = firsts.length ? firsts : refill && refill.multi && refill.focus === "big" && left.length ? [left.reduce((a, q) => q.footprintCells > a.footprintCells ? q : a)] : [];
          const multi = refill && refill.multi && focus.length ? refill.multi : 0;
          for (const p of focus.length ? (multi ? focus.concat(left.filter(q => !focus.includes(q))) : focus) : refill ? (refill.all ? left.slice(0, WINDOW) : left.filter(q => q.order === left[0].order)) : left.slice(0, WINDOW)) {
            if (!left.includes(p)) continue;
            const spots = await current(p, front);
            if (!spots || stopped()) { if (userStop()) return null; timedOut = true; break; }
            if (multi && !focus.includes(p)) { if (spots.length) continue; mustFailed = p; break; }
            if (multi) { const list = topDistinct(p, spots, front, multi); if (list.length) { hadRoom.add(p); for (const g of list) moves.push({ p, ...g }); continue; } }
            const s = multi ? null : bestOf(p, spots, front);
            if (s) { hadRoom.add(p); moves.push({ p, ...s }); continue; }
            if (!refill && rec.length && (hadRoom.has(p) || fitsOn(p, baseFine))) stranded.push(p);
            // an unjam attempt that must seat this charm cannot: it is over, nothing else is worth grading
            if (refill && refill.must && refill.must.has(p)) { mustFailed = p; break; }
            cache.delete(p);
            // lifted charms free their space: every charm's spots are graded afresh
            if (setAside(p, noRoom)) { lifted = true; break; }
          }
          if (timedOut || mustFailed) break;
          if (lifted) { cache.clear(); events.length = 0; sheetValue(); continue; }
          const live = moves.filter(m => left.includes(m.p)).sort((a, b) => b.fit - a.fit);
          if (!live.length) continue;
          // the best few moves tried ahead against the other waiting charms
          let move = live[0];
          if (AHEAD && left.length > 1 && live.length > 1) {
            let top = -Infinity;
            for (const mv of live.slice(0, multi || AHEAD)) {
              const score = ahead(mv, left.filter(q => q !== mv.p));
              if (score > top) { top = score; move = mv; }
            }
            aheadStats.rounds++; if (move !== live[0]) aheadStats.changed++;
          }
          // an unjam attempt whose best move leaves a charm it must seat without a spot is over (that charm's spots were all graded)
          if (multi && refill.must && move.strand && refill.must.has(move.strand)) { mustFailed = move.strand; break; }
          const { p, v, x, y } = move;
          if (!fine.fits(v.fine.pm, x, y)) return null;
          if ((cells + v.cells) / usableCellsFine > maxFill + 1e-9) { if (setAside(p, over)) { cache.clear(); events.length = 0; sheetValue(); } continue; }
          const before = all.val.slice();
          fine.stamp(v.fine.bits, v.fine.w, v.fine.h, x, y, p.id);
          for (let yy = 0; yy < v.fine.h; yy++) for (let xx = 0; xx < v.fine.w; xx++) if (v.fine.bits[yy * v.fine.w + xx]) { const gx = Math.floor((x + xx) / ratio), gy = Math.floor((y + yy) / ratio); if (gx >= 0 && gy >= 0 && gx < coarse.W && gy < coarse.H) coarse.set(gx, gy); }
          coarse.buildSAT();
          rec.push({ p, v, x, y, fit: move.fit, waste: move.waste }); cells += v.cells;
          left.splice(left.indexOf(p), 1); cache.delete(p);
          sheetValue();
          const box = boxOf(v, x, y); events.push({ box, chg: changedBox(before, all.val, box) });
          probe(p, v, x, y, "place", true);
          const pl = { id: p.id, angle: v.angle, cxPt: (x + v.solid.cx) / fineRes, cyPt: (y + v.solid.cy) / fineRes, xPt: (x + (v.fine.w - v.solid.w) / 2) / fineRes, yPt: (y + (v.fine.h - v.solid.h) / 2) / fineRes, wPt: v.solid.w / fineRes, hPt: v.solid.h / fineRes, careful: { waste: +move.waste.toFixed(2), around: +move.around.toFixed(2), growth: +move.growth.toFixed(2), claim: +move.claim.toFixed(2) } };
          if (cb.onPlaced) cb.onPlaced(pl, { trial: 0, placed: rec.length, total: prepared.length, careful: true });
          if (cb.onStage) cb.onStage("careful", rec.length, admitted.length);
        }
        /* A sheet never holds part of an order, nor, with dated orders, an order younger than one it leaves out: the page
           lifts those off (oldest first, 23 Sep). Charms are placed best fit first whatever their dates, so a younger
           order can take the only spot an older one had. Such orders are lifted here, and the older charm, which had
           room, is seated first in the second pass; the pass that keeps more charms wins. */
        /* Out of time, a charm still waiting was never tried, so no order was left out for it: the charms placed stay,
           except the rest of an order it belongs to (24 Sep: a 60 s ceiling at 2° lifted all 17 charms of a sheet,
           since the oldest order had not had its turn). */
        const shown = noRoom.concat(over), waiting = shown.concat(timedOut ? left : []);
        if (waiting.length) {
          // (a pocket pass lifts only whole orders: a younger order that fits a pocket the older ones did not is its to keep)
          const whole = new Set(waiting.map(q => q.order)), cutoff = fifo && shown.length && !refill ? Math.min(...shown.map(q => rank.get(q.order))) : Infinity;
          const seated = refill ? new Set(refill.rec) : null, off = rec.filter(r => !(seated && seated.has(r)) && (whole.has(r.p.order) || rank.get(r.p.order) > cutoff));
          if (off.length) {
            rec = rec.filter(r => !off.includes(r)); cells = rec.reduce((n, r) => n + r.v.cells, 0);
            ({ fine, coarse } = rebuildGrids(rec));
            // they wait for the reason the oldest order left out waits (out of time, only part of an order was placed)
            const to = [noRoom, over, left].find(l => l.some(q => rank.get(q.order) === cutoff)) || left;
            for (const r of off) { to.push(r.p); probe(r.p, r.v, r.x, r.y, "lift", true); }
          }
        }
        return { rec, fine, coarse, cells, noRoom, over, stranded: stranded.filter(q => !rec.some(r => r.p === q)), timedOut, failed: !!mustFailed, failedPiece: mustFailed || null, fit: rec.reduce((n, r) => n + r.fit, 0) };
      }
      let out = await pass(new Set()), passes = 1;
      if (out && out.stranded.length && !out.timedOut) {
        passes = 2;
        const again = await pass(new Set(out.stranded));
        // stopped during the second pass, the finished first one stands
        if (again && (again.rec.length > out.rec.length || (again.rec.length === out.rec.length && again.fit > out.fit))) out = again;
        else { for (const r of again ? again.rec : rec) probe(r.p, r.v, r.x, r.y, "lift", true); for (const r of out.rec) probe(r.p, r.v, r.x, r.y, "place", true); }
      }
      if (!out) return null;
      ({ rec, fine, coarse, cells } = out);
      /* Pocket pass (Paul, 7 Oct 2026: "The nesting process did not do a good job of filling this sheet before it moved onto
         the next sheet. It needs to be more methodical to fit in the small charms into tight spaces."). A sheet is judged
         full by the orders it turned away, but the passes above turn an order away, and lift every younger one with it,
         while their own spots were still open: the oldest order that misses takes every younger order that fitted off the
         sheet (a sheet holds no order younger than one it leaves out), a small one that fitted a pocket included, and the
         sheet closes with the pocket open. So once the passes are done, every order turned away or lifted is tried once
         more against the layout that stands, oldest first, whole orders only: each charm at every angle, every position of
         the sheet (spotsFor), graded like any other; the first pass at the angles of the search, a second at the half steps
         between them for the orders that still fit nowhere, since a tight pocket can take a charm at an angle the 2° steps
         skip. Nothing seated moves. The orders it seats are job-wide facts, reported as pocketFilled: the page keeps them
         on the sheet as it keeps any order seated by the search. It runs only when an order was turned away, at most
         POCKET_MS, and never past the fill ceiling.                                                                  */
      const pocketFilled = [], pocketStages = []; let pocketMs = 0, pocketTried = 0, settleStats = null;
      if (job.pocketFill !== false && !out.timedOut && !userStop() && prepared.some(p => !out.rec.some(r => r.p === p))) {
        const t1 = now(), half = angles.length > 1 ? 180 / angles.length : 0;
        softUntil = t1 + (+job.pocketMs || POCKET_MS);
        try {
          // (undated orders, a sheet filling its gaps, are never lifted for a younger one, so the first pass has nothing to add there)
          for (const shift of half ? (fifo ? [0, half] : [half]) : [0]) {
            const placedNow = new Set(out.rec.map(r => r.p.id));
            // an order that cannot be seated whole under the fill ceiling, or in the free space left, is not tried
            const free = out.fine.freeCells(), waiting = new Map();
            for (const p of prepared) if (!p.pinned && !placedNow.has(p.id)) waiting.set(p.order, (waiting.get(p.order) || []).concat(p));
            const pool = [];
            for (const group of waiting.values()) {
              const need = group.reduce((n, p) => n + p.footprintCells, 0);
              if (need > free || (out.cells + need) / usableCellsFine > maxFill + 1e-9) continue;
              pool.push(...group);
            }
            if (!pool.length) break;
            // (a sheet filling its gaps, job.singlesFirst: the single-charm orders take the pockets before a multi-piece order that was turned away,
            // which goes on to the next sheet whole; Paul, 13 Oct 2026: single-charm orders fill the small remaining gaps of nearly finished sheets)
            pool.sort(fifo ? byAge : job.singlesFirst ? (a, b) => (multi(a) - multi(b)) || a.idx - b.idx : (a, b) => a.idx - b.idx);
            for (const p of pool) if (!p.careful) p.careful = variantsFor(p, angles.map(a => (a + turn) % 360));
            const kept = pool.map(p => p.careful);
            if (shift) pool.forEach(p => { p.careful = variantsFor(p, angles.map(a => (a + turn + shift) % 360)); });
            let again; const ts = now(), stage = { step: shift || 0, orders: new Set(pool.map(p => p.order)).size, added: 0, ms: 0 };
            try { again = await pass(new Set(), { rec: out.rec, pool }); } finally { pool.forEach((p, i) => { p.careful = kept[i]; }); }
            pocketTried += new Set(pool.map(p => p.order)).size;
            pocketStages.push(stage);
            if (again) {
              const had = new Set(out.rec.map(r => r.p.id)), added = again.rec.filter(r => !had.has(r.p.id));
              if (added.length) {
                const placed = new Set(again.rec.map(r => r.p.id));
                out = { ...out, rec: again.rec, fine: again.fine, coarse: again.coarse, cells: again.cells, fit: out.fit + added.reduce((n, r) => n + r.fit, 0), noRoom: out.noRoom.filter(q => !placed.has(q.id)), over: out.over.filter(q => !placed.has(q.id)) };
                for (const r of added) pocketFilled.push(r.p.id);
                stage.added = added.length;
              }
            }
            ({ rec, fine, coarse, cells } = out);
            stage.ms = Math.round(now() - ts);
            if (!again || again.timedOut) break;
          }
        } finally { softUntil = Infinity; pocketMs = now() - t1; }
      }
      /* ── Unjam (Paul, 9 Oct 2026) ───────────────────────────────────────────────────────────────────────────────────
         "The system should have been smart enough to re-arrange some of the most recent placements near the edge of the
         sheet to better expose usable space on the sheet for 2-3 more pieces ... a lot of surface area remaining but due to
         poor placement decisions this remaining area is not accessible due to being too thin or awkwardly shaped."
         The passes above and the pocket pass seat charms without moving any. Here an order that is still turned away from
         a sheet whose free space would hold it by area (UNJAM_RATIO) is the bottleneck the detector looks for: the free
         space is measured against the missed charm's own size (its widest inscribed circle, the distance to the nearest
         charm or edge, as the thickness grade does), and the few most recent charms around it are found: whole orders only,
         at most UNJAM_MAX charms out of the last UNJAM_WINDOW, never a pinned one or one the green line holds (solveAppend
         hands over only the others, `movable`). Every waiting order is screened on light copies of the grid (the sets of the
         newest charms whose lifting opens a circle as wide as its thickest part, and a spot of its shape); the likeliest,
         the one needing the fewest charms lifted, goes first. An attempt lifts a set and seats the missed order first, weighing
         UNJAM_MOVES of its places by what each leaves the lifted charms (every one needs a spot of its own, and the attempt
         is over the moment a place leaves one without), then the lifted charms, each graded like any other at UNJAM_STEP degrees
         with its old place among the candidates; they are seated best fit first ('fit') or, if that fails, biggest first ('big'),
         since each wins on sheets the other loses. A set that fails grows by the next newest order. The result is committed only
         when every lifted charm and the whole missed order are seated again; the best of the attempts by charms seated, then by
         the worth of the free space left (the same worth the grade reads), wins; otherwise the sheet stays exactly as it was.
         Rounds go on while orders still wait, each followed by a pocket pass that seats whatever now fits without moving
         anything. All of it runs on the page's worker: nothing is read, written or called.                                  */
      const unjamStats = { rounds: 0, attempts: 0, moved: [], filled: [], ms: 0, reason: null, tries: [] };
      const movedSaved = new Set();      // saved charms already lifted and seated again (they are in rec now)
      const savedRecs = new Map();       // id → rec-like entry of a movable saved charm, prepared on first use
      const savedEntry = e => {
        const id = e.placement.id; let r = savedRecs.get(id); if (r) return r;
        const piece = e.piece, p = { id, idx: -1, src: piece, order: piece.order || id, orderDate: +piece.orderDate || 0, areaPt2: piece.areaPt2 || 0, solidFineCells: 0, footprintCells: 0, variants: [], pinned: null, meta: null, locked: true, ...pairKeys(piece) };
        const v = variantsFor(p, [((e.placement.angle % 360) + 360) % 360])[0]; if (!v) return null;
        p.solidFineCells = p.footprintCells = v.cells; p.careful = [v];
        r = { p, v, x: Math.round(e.placement.cxPt * fineRes - v.solid.cx), y: Math.round(e.placement.cyPt * fineRes - v.solid.cy), fit: 0, waste: 0, saved: true };
        savedRecs.set(id, r); return r;
      };
      // the sheet without the saved charms in `off` (the static part, and the other movable ones stamped on it)
      const baseWithout = off => {
        if (!staticBase) return { fine: baseFine, coarse: baseCoarse };   // no saved charm to lift: the sheet as it is
        const f = staticBase.fine.clone(), c = staticBase.coarse.clone();
        for (const e of movableFixed) {
          if (off.has(e.placement.id)) continue; const r = savedRecs.get(e.placement.id) || savedEntry(e); if (!r) continue;
          f.stamp(r.v.fine.bits, r.v.fine.w, r.v.fine.h, r.x, r.y);
          for (let yy = 0; yy < r.v.fine.h; yy++) for (let xx = 0; xx < r.v.fine.w; xx++) if (r.v.fine.bits[yy * r.v.fine.w + xx]) { const gx = Math.floor((r.x + xx) / ratio), gy = Math.floor((r.y + yy) / ratio); if (gx >= 0 && gy >= 0 && gx < c.W && gy < c.H) c.set(gx, gy); }
        }
        c.buildSAT(); f.trackMaterial(true); c.trackMaterial(); c.material.buildSAT();
        return { fine: f, coarse: c };
      };
      const savedCells = off => { let n = 0; for (const e of movableFixed) if (off.has(e.placement.id)) { const r = savedRecs.get(e.placement.id) || savedEntry(e); if (r) n += r.v.cells; } return n; };
      // a light copy of a sheet grid for the questions below: occupied cells, free flags and the cut stock (what Grid.fits reads)
      const liteOf = g => { const c = new Grid(FW, FH); c.occ.set(g.occ); c.free.set(g.free); c.remnant = g.remnant; c.corners = g.corners; c.cornerOnly = g.cornerOnly; return c; };
      const clearEntries = (g, list) => {
        for (const r of list) { const b = r.v.fine.bits, w = r.v.fine.w, h = r.v.fine.h; for (let rr = 0; rr < h; rr++) for (let cc = 0; cc < w; cc++) if (b[rr * w + cc]) { const gx = r.x + cc, gy = r.y + rr; g.occ[gy * g.words + (gx >> 5)] &= ~(1 << (gx & 31)); g.free[gy * FW + gx] = 1; } }
        return g;
      };
      const occBuf = new Uint8Array(FW * FH), aBuf = new Int32Array(FW * FH), bBuf = new Int32Array(FW * FH), sBuf = new Uint8Array(FW * FH);
      const readOcc = g => { for (let y = 0; y < FH; y++) for (let x = 0, i = y * FW; x < FW; x++, i++) occBuf[i] = (g.occ[y * g.words + (x >> 5)] >>> (x & 31)) & 1; };
      /** The widest free circle on a grid: distance from its middle to the nearest occupied cell, in thirds of a cell. */
      const widestFree = g => { readOcc(g); chamfer(occBuf, FW, FH, aBuf); let m = 0; for (let i = 0; i < occBuf.length; i++) if (!occBuf[i] && aBuf[i] > m) m = aBuf[i]; return m; };
      /** The widest circle inside a charm's own mask, in the same units: what its thickest part needs of the free space. */
      const thickestOf = v => {
        const W2 = v.fine.w + 2, H2 = v.fine.h + 2, o = new Uint8Array(W2 * H2).fill(1);
        for (let y = 0; y < v.fine.h; y++) for (let x = 0; x < v.fine.w; x++) if (v.fine.bits[y * v.fine.w + x]) o[(y + 1) * W2 + x + 1] = 0;
        const D = chamfer(o, W2, H2, new Int32Array(W2 * H2)); let r = 0; for (let i = 0; i < D.length; i++) if (!o[i] && D[i] > r) r = D[i]; return r;
      };
      /** Whether a charm fits anywhere on a grid at every `k`-th of its angles (the fit test of the unjam's screening). */
      const fitsSome = (p, g, k) => { const keep = p.careful; p.careful = keep.filter((v, i) => i % k === 0); try { return fitsOn(p, g); } finally { p.careful = keep; } };
      /** The orders waiting (turned away or lifted), whole, oldest first, that the ceiling lets in and whose area the free space covers `ratio` times. */
      const waitingGroups = (cur, ratio) => {
        const placed = new Set(cur.rec.map(r => r.p.id)), by = new Map();
        for (const p of prepared) if (!p.pinned && !placed.has(p.id)) by.set(p.order, (by.get(p.order) || []).concat(p));
        if (!by.size) return [];
        // all the free cells count, slivers too: gaps that are thin between charms as they lie are what moving charms closes up
        const usable = ratio ? cur.fine.freeCells() : Infinity, groups = [];
        for (const [order, pieces] of by) {
          const need = pieces.reduce((n, p) => n + p.footprintCells, 0);
          if ((cur.cells + need) / usableCellsFine > maxFill + 1e-9 || need * ratio > usable) continue;
          groups.push({ order, pieces, need });
        }
        // the pocket pass takes the oldest first; an unjam the smallest first (the likeliest to be seated, and the most charms for the room made)
        return groups.sort((a, b) => ratio ? a.need - b.need || byAge(a.pieces[0], b.pieces[0]) : byAge(a.pieces[0], b.pieces[0]));
      };
      const outWith = (cur, again) => {
        const placed = new Set(again.rec.map(r => r.p.id));
        return { ...cur, rec: again.rec, fine: again.fine, coarse: again.coarse, cells: again.cells, fit: again.rec.reduce((n, r) => n + r.fit, 0), noRoom: cur.noRoom.filter(q => !placed.has(q.id)), over: cur.over.filter(q => !placed.has(q.id)) };
      };
      /** Orders waiting that now fit without anything moving, seated like the pocket pass does (after a round has changed the sheet). */
      async function seatWithoutMoving(cur) {
        const groups = waitingGroups(cur, 0); if (!groups.length) return cur;
        const pool = groups.flatMap(g => g.pieces); for (const p of pool) if (!p.careful) p.careful = variantsFor(p, angles.map(a => (a + turn) % 360));
        const again = await pass(new Set(), { rec: cur.rec, pool });
        ({ rec, fine, coarse, cells } = cur);
        if (!again || again.timedOut) return cur;
        const had = new Set(cur.rec.map(r => r.p.id)), added = again.rec.filter(r => !had.has(r.p.id));
        if (!added.length) return cur;
        for (const r of added) { pocketFilled.push(r.p.id); unjamStats.filled.push(r.p.id); }
        return outWith(cur, again);
      }
      /** Screening of one waiting order: the missed charm, the bottleneck and the sets of the newest charms that would let it in, or why none can (all on light copies of the grid). */
      function screen(cur, G) {
        const M = G.pieces.slice().sort((a, b) => b.footprintCells - a.footprintCells)[0];
        for (const p of G.pieces) if (!p.careful) p.careful = variantsFor(p, angles.map(a => (a + turn) % 360));
        if (!M.careful.length) return { why: 'no variants' };
        const need = thickestOf(M.careful[0]);
        // the charms of the window, oldest first: the saved ones still in place, then this search's own; whole orders only
        const saved = movableFixed.map(savedEntry).filter(r => r && !movedSaved.has(r.p.id)), chron = [...saved, ...cur.rec], win = chron.slice(-(+job.unjamWindow || UNJAM_WINDOW));
        const inWin = new Set(win.map(r => r.p.id)), onSheet = new Map();
        for (const e of job.sheet.fixedPieces || []) if (e.piece) { const o = e.piece.order || e.piece.id; (onSheet.get(o) || onSheet.set(o, new Set()).get(o)).add(e.placement.id); }
        for (const r of cur.rec) (onSheet.get(r.p.order) || onSheet.set(r.p.order, new Set()).get(r.p.order)).add(r.p.id);
        const byOrder = new Map(); for (const r of win) byOrder.set(r.p.order, (byOrder.get(r.p.order) || []).concat(r));
        const units = [];
        for (const [order, entries] of byOrder) { const all = onSheet.get(order); if (all && [...all].every(id => inWin.has(id))) units.push({ order, entries, age: Math.max(...entries.map(r => chron.indexOf(r))) }); }
        units.sort((a, b) => b.age - a.age);   // the newest first
        const maxK = Math.min(+job.unjamMax || UNJAM_MAX, win.length);
        if (!units.length) return { why: 'no whole order in the window' };
        // screening: what lifting charms does to the free space, on light copies of the grid, never the sheet itself
        const g0 = liteOf(cur.fine), w0 = widestFree(g0);
        const lifted = (g, list) => clearEntries(liteOf(g), list);
        const count = list => list.reduce((n, u) => n + u.entries.length, 0), keyOf = list => list.flatMap(u => u.entries.map(r => r.p.id)).sort().join('|');
        // the smallest set, taken in `order`, that lets the missed charm in (its widest circle and its shape, on light copies of the grid)
        const grow = order => {
          let g = g0; const chosen = [];
          for (const u of order) {
            if (count(chosen) + u.entries.length > maxK) continue;
            chosen.push(u); g = lifted(g, u.entries);
            if (widestFree(g) >= need && fitsSome(M, g, 3)) return { units: chosen.slice(), order };
          }
          return null;
        };
        const gain = new Map(units.map(u => [u, widestFree(lifted(g0, u.entries))]));
        const byGain = units.slice().sort((a, b) => gain.get(b) - gain.get(a) || b.age - a.age);
        const queue = [], seen = new Set();
        for (const order of [units, byGain]) { const s = grow(order); if (s && !seen.has(keyOf(s.units))) { seen.add(keyOf(s.units)); queue.push(s); } }
        if (!queue.length) return { why: 'the missed charm does not fit even with the last ' + win.length + ' lifted' };
        queue.sort((a, b) => count(a.units) - count(b.units));
        return { G, M, need, w0, maxK, count, keyOf, queue };
      }
      async function unjamOne(cur, G, P) {
        const t0u = now(), { M, need, w0, maxK, count, keyOf, queue } = P;
        const tryNote = { order: String(G.order), pieces: G.pieces.length, k: 0, ok: false, why: null, ms: 0 }; unjamStats.tries.push(tryNote);
        const done = (why, res) => { tryNote.why = why; tryNote.ok = !!res; tryNote.ms = Math.round(now() - t0u); return res || null; };
        // the bottleneck in mm: the widest circle of free space on the sheet as it lies, and the one the missed charm's thickest part needs (twice the radius)
        tryNote.needMm = +(2 * need / 3 / MM_PX).toFixed(1); tryNote.widestMm = +(2 * w0 / 3 / MM_PX).toFixed(1);
        // an attempt: lift, seat the missed order first and the lifted charms after it
        // the missed charm is tried every UNJAM_STEP degrees, a lifted one (which has its own place to return to) every UNJAM_STEP_LIFTED
        const keepCareful = new Map(), stepOf = deg => Math.max(1, Math.round(deg / (360 / angles.length))), step = stepOf(+job.unjamStep || UNJAM_STEP), stepL = stepOf(+job.unjamStepLifted || UNJAM_STEP_LIFTED);
        const reduce = (p, around, k) => { if (!keepCareful.has(p)) keepCareful.set(p, p.careful); p.careful = p.careful.filter((v, i) => i % k === 0 || v.angle === around); };
        const attempt = async (units, mode) => {
          const U = units.flatMap(u => u.entries), uOwn = U.filter(r => !r.saved), uSaved = U.filter(r => r.saved);
          const off = new Set([...movedSaved, ...uSaved.map(r => r.p.id)]), b = baseWithout(off), recKeep = cur.rec.filter(r => !uOwn.includes(r));
          mateOff = new Set(off);   // (a lifted saved charm's old place is no mate's)
          const keep = { fine: baseFine, coarse: baseCoarse, maxFill };
          for (const r of U) probe(r.p, r.v, r.x, r.y, 'lift', true);
          baseFine = b.fine; baseCoarse = b.coarse; maxFill = Math.min(1, maxFill0 + savedCells(off) / usableCellsFine);
          const pool = [...G.pieces.slice().sort((a, c) => c.footprintCells - a.footprintCells), ...U.map(r => r.p).sort((a, c) => c.footprintCells - a.footprintCells)];
          for (const r of U) { if (r.saved) { const l = angles.filter((a, i) => i % stepL === 0).concat(r.v.angle); r.p.careful = variantsFor(r.p, [...new Set(l)]); } else reduce(r.p, r.v.angle, stepL); }
          for (const p of G.pieces) reduce(p, -1, step);
          let again = null;
          fastSpots = +job.unjamSpots || UNJAM_SPOTS; homeOf = new Map(U.map(r => [r.p, { v: r.v, x: r.x, y: r.y }]));
          // the missed order first in both; then best fit first ('fit') or the biggest first ('big')
          try { again = await pass(new Set(G.pieces), { rec: recKeep, pool, all: true, must: new Set(pool), multi: +job.unjamMoves || UNJAM_MOVES, focus: mode === 'big' ? 'big' : null }); }
          finally {
            fastSpots = 0; homeOf = null; baseFine = keep.fine; baseCoarse = keep.coarse; maxFill = keep.maxFill; mateOff = new Set(movedSaved);
            for (const [p, c] of keepCareful) p.careful = c; keepCareful.clear();
            for (const r of U) if (r.saved) r.p.careful = [r.v];
          }
          const good = again && !again.timedOut && !again.failed && pool.every(p => again.rec.some(r => r.p === p)) && recKeep.every(r => again.rec.includes(r));
          let J = 0;
          if (good) { sheetValue(); J = valSAT[FH * (FW + 1) + FW] * cellMm2; }
          ({ rec, fine, coarse, cells } = cur);
          if (!good) { for (const r of U) probe(r.p, r.v, r.x, r.y, 'place', true); return { failedPiece: again && again.failedPiece, timedOut: !!(again && again.timedOut) }; }
          return { again, U, uSaved, off, b, maxFillNew: Math.min(1, maxFill0 + savedCells(off) / usableCellsFine), J, seated: again.rec.length };
        };
        /* The sets are tried smallest first. One whose charms do not all find a place again grows by the next newest charm of its
           own order (the missed charm fitting is not enough: the lifted ones need room too); the best arrangement of those that
           work, by charms seated and then by the worth of the free space left, is kept. */
        let best = null, left = +job.unjamAttempts || UNJAM_ATTEMPTS, more = UNJAM_MORE;   // (more: attempts on other sets after the first that works, to take the better arrangement)
        const t3 = now(), cap = +job.unjamMs || UNJAM_MS, spent = () => (now() - t3) > cap * .5, over = () => (now() - t3) > cap * (unjamStats.rounds ? .35 : .7);   // (a group may take 70% of the time, so the next waiting order still has some; after a win, 35%)
        const modes = String(job.unjamModes || 'fit,big').split(','), tried = new Set(queue.map(s => keyOf(s.units)));
        while (queue.length && left > 0 && !stopped() && !over()) {
          const s = queue.shift(); let r = null;
          // one set, the lifted charms seated after the missed one best fit first ('fit') and, if that fails, biggest first ('big'): each wins on sheets the other loses
          for (const mode of modes) {
            if (left <= 0 || stopped() || over()) break;
            left--; tryNote.k = count(s.units); unjamStats.attempts++;
            r = await attempt(s.units, mode); (tryNote.seq || (tryNote.seq = [])).push(`${mode[0]}${count(s.units)}${r.again ? '+' : r.timedOut ? 't' : '-'}`);
            if (r.again) break;
          }
          if (r && r.again) { if (!best || r.seated > best.seated || r.seated === best.seated && r.J > best.J) best = r; if (spent() || --more < 0) break; continue; }
          if (best) { if (--more < 0) break; continue; }
          // a set that fails grows by the next newest charm of its own order
          const nextUnit = s.order.find(u => !s.units.includes(u) && count(s.units) + u.entries.length <= maxK);
          if (nextUnit) { const grown = { units: [...s.units, nextUnit], order: s.order }; if (!tried.has(keyOf(grown.units))) { tried.add(keyOf(grown.units)); queue.push(grown); queue.sort((a, b) => count(a.units) - count(b.units)); } }
        }
        if (!best) return done(stopped() ? 'out of time' : 'no arrangement seats them all');
        // commit: the lifted saved charms now live in rec, on a sheet without their saved places
        baseFine = best.b.fine; baseCoarse = best.b.coarse; maxFill = best.maxFillNew;
        for (const id of best.off) movedSaved.add(id);
        mateOff = new Set(movedSaved);
        const had = new Set(cur.rec.map(r => r.p.id)), added = best.again.rec.filter(r => !had.has(r.p.id) && !r.p.locked);
        for (const r of added) { pocketFilled.push(r.p.id); unjamStats.filled.push(r.p.id); }
        const next = outWith(cur, best.again);
        ({ rec, fine, coarse, cells } = next);
        tryNote.k = best.U.length;
        return done('seated ' + G.pieces.length + ' with ' + best.U.length + ' lifted', next);
      }
      async function unjamRun(cur) {
        let wins = 0, fails = 0; const skip = new Set();
        // whatever goes wrong here (a bug is the only thing that can), the sheet stays as the last committed step left it: the search must never fail for this
        try {
          while (wins < UNJAM_ROUNDS && fails < 2 && !stopped()) {
            const groups = waitingGroups(cur, +job.unjamRatio || UNJAM_RATIO).filter(g => !skip.has(g.order)).slice(0, 6);
            if (!groups.length) { unjamStats.reason = unjamStats.reason || (wins ? null : 'nothing waiting that the free space covers'); break; }
            if (cb.onStage) cb.onStage('unjam', wins, UNJAM_ROUNDS);
            // every waiting order is screened first (cheap); the likeliest goes first: the fewest charms to lift, then the smallest
            const found = [];
            for (const g of groups) {
              const P = screen(cur, g);
              if (P.why) { unjamStats.tries.push({ order: String(g.order), pieces: g.pieces.length, k: 0, ok: false, why: P.why, ms: 0 }); skip.add(g.order); } else found.push({ g, P });
            }
            if (!found.length) { fails++; continue; }
            found.sort((a, b) => a.P.count(a.P.queue[0].units) - b.P.count(b.P.queue[0].units) || a.g.need - b.g.need);
            const { g, P } = found[0], next = await unjamOne(cur, g, P);
            if (next) { cur = next; wins++; unjamStats.rounds = wins; cur = await seatWithoutMoving(cur); }
            else { fails++; skip.add(g.order); }
          }
        } catch (e) { unjamStats.error = String(e && e.message || e).slice(0, 200); }
        if (cb.onStage) cb.onStage('careful', cur.rec.length, admitted.length);
        return cur;
      }
      if (job.unjam && !out.timedOut && !userStop() && prepared.some(p => !out.rec.some(r => r.p === p))) {
        const t2 = now(); softUntil = t2 + (+job.unjamMs || UNJAM_MS); unjamOn = true;
        ceiling = Math.max(ceiling, (t2 - t0) + (+job.unjamMs || UNJAM_MS) + 1000);   // (the passes may have used the search's ceiling: the unjam has its own time)
        try { out = await unjamRun(out); }
        finally { softUntil = Infinity; unjamOn = false; unjamStats.ms = Math.round(now() - t2); ({ rec, fine, coarse, cells } = out); }
        unjamStats.moved = [...movedSaved];
      }
      /* SETTLE (Paul, 12 Nov 2026: a piece left floating with dead pockets around it): every piece this search seated slides, in order
         of increasing x, as far left as it goes, then toward the nearer long edge, then left again, with the grid's own collision test,
         until no piece moves. Saved charms (the walls of baseFine) never move; nothing leaves the usable area or overlaps. */
      if (job.block && job.settle !== false && rec.length && !userStop()) {
        const G = new Grid(fine.W, fine.H); G.occ.set(fine.occ); G.remnant = fine.remnant; G.corners = fine.corners;
        const paint = (r, on) => { const b = r.v.fine.bits, w = r.v.fine.w; for (let yy = 0; yy < r.v.fine.h; yy++) for (let xx = 0; xx < w; xx++) if (b[yy * w + xx]) { const gx = r.x + xx, gy = r.y + yy, i = gy * G.words + (gx >> 5), m = (1 << (gx & 31)) >>> 0; if (on) G.occ[i] |= m; else G.occ[i] &= ~m; } };
        const along = axisX ? [-1, 0] : [0, -1], H2 = axisX ? FH / 2 : FW / 2;
        let moves = 0;
        for (let sweep = 0; sweep < 8; sweep++) {
          let movedNow = 0;
          for (const r of rec.slice().sort((a, b) => (axisX ? a.x - b.x : a.y - b.y))) {
            if (r.p.pinned) continue;
            paint(r, false);
            const pm = r.v.fine.pm, centre = axisX ? r.y + r.v.fine.h / 2 : r.x + r.v.fine.w / 2, side = centre < H2 ? -1 : 1, across = axisX ? [0, side] : [side, 0];
            let x = r.x, y = r.y;
            for (let round = 0; round < 6; round++) {
              let m = false;
              while (G.fits(pm, x + along[0], y + along[1])) { x += along[0]; y += along[1]; m = true; }
              while (G.fits(pm, x + across[0], y + across[1])) { x += across[0]; y += across[1]; m = true; }
              if (!m) break;
            }
            if (x !== r.x || y !== r.y) { r.x = x; r.y = y; movedNow++; }
            paint(r, true);
          }
          moves += movedNow; if (!movedNow) break;
        }
        if (moves) ({ fine, coarse } = rebuildGrids(rec));
        settleStats = { moves };
      }
      /* Room for later orders (Paul, 24 Sep): a nearly full Gold or Silver sheet lets the next 35 orders try its gaps
         before it is released, unless not even one of the shop's smallest charms (see SMALL_PROBES) fits it. Each is
         tried at 15° steps over the whole sheet, 4×4 positions at a time as in legalMap. */
      const smallRoom = !job.roomCheck ? undefined : (() => {
        for (const v of smallProbeVariants(fineRes, erodeFine, halfGapFine)) {
          const pm = v.fine.pm, PW = FW - pm.w + 1, PH = FH - pm.h + 1;
          if (PW <= 0 || PH <= 0) continue;
          const { core, hull } = v.blocks || (v.blocks = blockMasks(v)), B = ratio;
          for (let by = 0; by < PH; by += B) for (let bx = 0; bx < PW; bx += B) {
            if (core && !fine.fits(core.pm, bx + core.x, by + core.y)) continue;
            const ex = Math.min(PW, bx + B), ey = Math.min(PH, by + B);
            if (hull && fine.fits(hull.pm, bx + hull.x, by + hull.y) && blockClear(v, bx, by, ex, ey)) return true;
            for (let y = by; y < ey; y++) for (let x = bx; x < ex; x++) if (fine.fits(pm, x, y)) return true;
          }
        }
        return false;
      })();
      const placements = rec.map(r => ({ id: r.p.id, angle: r.v.angle, cxPt: (r.x + r.v.solid.cx) / fineRes, cyPt: (r.y + r.v.solid.cy) / fineRes, xPt: (r.x + (r.v.fine.w - r.v.solid.w) / 2) / fineRes, yPt: (r.y + (r.v.fine.h - r.v.solid.h) / 2) / fineRes, wPt: r.v.solid.w / fineRes, hPt: r.v.solid.h / fineRes }));
      const ids = new Set(placements.map(p => p.id)), capped = (fifo ? prepared.filter(p => rank.get(p.order) >= capOrders).map(p => p.id) : []).concat(out.over.map(p => p.id)).filter(id => !ids.has(id));
      metrics.layouts++; reportMetrics(true);
      return { placements, rejects: prepared.filter(p => !ids.has(p.id)).map(p => p.id), capped, noRoom: out.noRoom.map(p => p.id), density: cells / usableCellsFine, contactQuality: qualityOf(rec, fine), trial: 0, stripPacked: false,
        usablePt2: usableCellsFine / (fineRes * fineRes), freePt2: fine.freeCells() / (fineRes * fineRes), placedPt2: cells / (fineRes * fineRes), placedCells: cells, pocket: pocketPt(coarse, coarseRes),
        grids: { fine, coarse }, rec, fitScore: out.fit, wastePt2: rec.reduce((n, r) => n + r.waste, 0) * MM_PX * MM_PX / (fineRes * fineRes), timedOut: out.timedOut, smallRoom, pocketFilled, ...(job.unjam ? { unjam: { ...unjamStats, moved: [...movedSaved], committed: unjamStats.rounds > 0 } } : {}), settle: settleStats, careful: { graded, exact: exactN, angles: angles.length, turn, passes, ahead: aheadStats, pocket: { filled: pocketFilled.length, orders: pocketTried, ms: Math.round(pocketMs), stages: pocketStages } } };
    }
    let carefulDone = false;
    if (carefulOn && !best) {
      const careful = await carefulAppend(), overran = now() - t0 > budget;
      // every charm is placed, held back by the fill ceiling, or shown to have no spot at any angle: nothing is left to search
      // (and past the usual ceiling, no time is left for a search either)
      if (careful && (careful.timedOut || overran || careful.rejects.every(id => careful.capped.includes(id) || careful.noRoom.includes(id)))) {
        best = careful; carefulDone = true; endedBy = cb.shouldStop && cb.shouldStop() ? "stopped" : careful.timedOut ? "budget" : !careful.rejects.length ? "complete" : careful.noRoom.length ? "no-room" : "cap";
        if (cb.onBest) cb.onBest(publicLayout(best), { trial: 0, placed: best.placements.length, total: prepared.length, rejects: best.rejects.slice(), density: best.density, elapsedMs: now() - t0, careful: true });
      }
    }
    ceiling = budget;   // a search after it keeps the usual ceiling
    const refinementReserve = Math.min(10000,budget*.2);
    while (!carefulDone && trials < maxTrials) {
      if (job.packingHints && job.packingHints !== lastAdvice) { lastAdvice = job.packingHints; lastBetterAt = now(); }
      if (stopped()) { endedBy = cb.shouldStop && cb.shouldStop() ? "stopped" : stalled ? "stalled" : "budget"; break; }
      if (best?.placements.length && now()-t0 >= budget-refinementReserve) break;
      const trial = trials++;
      stripWeight = job.exploreRotations ? [4, .15, .04, .5][trial % 4] : 4;
      // ordering: trial 0 = pure largest-first; later trials add noise growing with the streak
      const sigma = trial === 0 ? 0 : Math.min(0.6, 0.15 + 0.05 * Math.min(failStreak, 8));
      // pieces the previous trial could not place go first (most of the time), so the layout is built around them
      const front = trial > 0 && lastRejects.length && random() < 0.75 ? new Set(lastRejects) : new Set();
      const targetOrders = capOrders;
      const candidates = fifo ? byAreaDesc.filter(p => rank.get(p.order) < targetOrders) : byAreaDesc;
      // Sparse queues consume a strip from one edge. Alternate construction
      // seeds escape contact-only local optima; final ranking and refinement
      // always measure contact against the actual silhouettes, never the walls.
      const setCells = candidates.reduce((n, p) => n + p.footprintCells, 0), sparse = setCells / usableCellsFine < maxFill * 0.9;
      // A queue that fills most of the sheet leaves no offcut to keep, and a left-to-right build can fail to seat it
      // where a build from the contacts seats every charm (real charms, 23 Sep: 3 of 4 sets whose last order missed
      // fitted only this way). Such a queue alternates the two builds; of two complete layouts the ranking keeps the
      // more compact one. Rose Gold keeps its left-to-right build for the stock its green line leaves.
      const contactBuild = !!job.nearFullContact && sparse && !roseAxis && setCells / usableCellsFine >= maxFill * 0.75 && trial % 2 === 1;
      fitNow = fitLine && trial % 2 === 0;
      const stripPacked = !contactBuild && (fitNow || sparse || ((job.exploreRotations ? trial % 3 === 2 : trial > 0) && best?.density < maxFill * 0.9));
      const advice = job.packingHints || {}, priorities = new Map((advice.priority || []).map((id,i,a) => [id, 1 - i / Math.max(1,a.length)]));
      const shaped = !!advice.profiles && candidates.every(p => advice.profiles[p.id]);
      const guided = shaped || (trial % 3 === 1 && priorities.size);
      for (const p of prepared) p.guidance = shaped ? advice : null;
      if (guided) guidedTrials++;
      // Offset the angle lattice between restarts. Imported artwork already has
      // arbitrary orientations: repeating 0/30/60 forever can exclude good fits.
      const angleOffset = job.exploreRotations && angles.length < 180 ? (trial % Math.max(2, Math.round(360/angles.length/5))) * 5 : 0;
      for (const p of candidates) if (!p.pinned) p.variants = variantsFor(p, angles.map(a=>(a+angleOffset)%360));
      if (guided) for (const p of candidates) if (!p.pinned && advice.angles?.[p.id]) p.variants = variantsFor(p, [...new Set(angles.concat(advice.angles[p.id].filter(Number.isFinite).slice(0,3).map(a => ((a % 360) + 360) % 360)))]);
      // Some constructions seat complete oldest orders first. A largest-first
      // full-sheet trial can otherwise fill with younger pieces, fail one old
      // order, then throw most of the occupied sheet away to enforce FIFO.
      const chronological = fifo && trial % 3 === 1;
      const order = candidates.map(p => ({ p, k: (front.has(p.id) ? 1e9 : 0) + p.areaPt2 * (1 + sigma * (random() * 2 - 1) + (guided ? .8 * (priorities.get(p.id) || 0) : 0)) })).sort((a, b) => (chronological ? rank.get(a.p.order) - rank.get(b.p.order) : 0) || b.k - a.k).map(o => o.p);
      const pinnedFirst = order.filter(p => p.pinned).concat(order.filter(p => !p.pinned));
      const gravW = trial === 0 ? 0.35 : 0.1 + random() * 0.8;
      const noise = trial === 0 ? 0 : random() * 0.15;
      const cornerX = trial === 0 ? 0 : (random() < 0.7 ? 0 : 1), cornerY = trial === 0 ? 0 : (random() < 0.7 ? 0 : 1);
      let fine = baseFine.clone(), coarse = baseCoarse.clone();
      let placements = [], placedRec = []; const capped = fifo ? prepared.filter(p => rank.get(p.order) >= capOrders).map(p => p.id) : [], rejects = capped.slice();
      let placedCells = 0, groupMoves = [], trialInterrupted = false;
      const useGroups = !!gpu && !!cb.groupSearch && trial % 2 === 1;
      const deadOrders = new Set();
      // a piece of a multi-piece order failed: the order leaves this sheet whole — its placed siblings are lifted back off
      const dropOrder = (p, why) => {
        if (!multi(p)) return;
        groupMoves = [];
        deadOrders.add(p.order);
        const lifted = placedRec.filter(r => r.p.order === p.order);
        if (!lifted.length) return;
        placedRec = placedRec.filter(r => r.p.order !== p.order);
        placements = placements.filter(pl => !lifted.some(r => r.p.id === pl.id));
        for (const r of lifted) { placedCells -= r.v.cells; rejects.push(r.p.id); if (why === "cap") capped.push(r.p.id); if (cb.onReject) cb.onReject(r.p.id, trial, "order"); }
        ({ fine, coarse } = rebuildGrids(placedRec));
      };

      for (let pi = 0; pi < pinnedFirst.length; pi++) {
        if (shaped && !pinnedFirst[pi].pinned) {
          // Guidance chooses the next charm on EVERY construction, not just one
          // occasional restart. Randomness only breaks equal guidance scores.
          const tail=pinnedFirst.slice(pi).sort((a,b)=>(chronological ? rank.get(a.order)-rank.get(b.order) : 0) || guidedOrderScore(b,placedRec,advice)-guidedOrderScore(a,placedRec,advice));
          pinnedFirst.splice(pi,tail.length,...tail);
        }
        if (stopped() || (trial > 0 && best?.placements.length && now()-t0 >= budget-refinementReserve)) { trialInterrupted = true; break; }
        if(useGroups && gpu && !pinnedFirst[pi].pinned && !groupMoves.length){
          const remaining=pinnedFirst.slice(pi).filter(p=>!p.pinned&&!deadOrders.has(p.order));
          try{groupMoves=await cb.groupSearch({gpu,pieces:remaining,remaining,fine,coarse,ratio,placedCells,maxCells:usableCellsFine*maxFill,strip:stripPacked?stripOf(placedRec):null,deadline:Math.min(t0+budget-refinementReserve,now()+1200),shouldStop:stopped,metrics,report:reportMetrics,seed:job.seed});}
          catch(e){gpu?.destroy?.();gpu=null;groupMoves=[];cb.onGPU?.({active:false,reason:'CPU fallback: '+String(e.message||e)});}
        }
        if(groupMoves.length){const target=pinnedFirst.findIndex((p,i)=>i>=pi&&p.id===groupMoves[0].p.id);if(target<0)groupMoves=[];else [pinnedFirst[pi],pinnedFirst[target]]=[pinnedFirst[target],pinnedFirst[pi]];}
        const p = pinnedFirst[pi];
        if(stopped()){trialInterrupted=true;break;}
        let bestPos = null;
        if (deadOrders.has(p.order)) { rejects.push(p.id); if (capped.some(id => prepared.find(x => x.id === id && x.order === p.order))) capped.push(p.id); if (cb.onReject) cb.onReject(p.id, trial, "order"); continue; }
        if (!p.pinned && (placedCells + p.footprintCells) / usableCellsFine > maxFill) {
          rejects.push(p.id); capped.push(p.id);
          if (cb.onReject) cb.onReject(p.id, trial, "cap");
          dropOrder(p, "cap");
          await yieldNow(); continue;
        }
        if (p.pinned) {
          const v = p.variants[0];
          const x = Math.round(p.pinned.cxPt * fineRes - v.solid.cx), y = Math.round(p.pinned.cyPt * fineRes - v.solid.cy);
          if (fine.fitsPinned(v.fine.pm, x, y)) bestPos = { v, x, y, score: Infinity };
          metrics.positions++;reportMetrics();
        } else {
          if(groupMoves[0]?.p.id===p.id){const proposed=groupMoves.shift();metrics.positions++;if(fine.fits(proposed.v.fine.pm,proposed.x,proposed.y))bestPos=proposed;else groupMoves=[];}
          if(!bestPos)bestPos = await measuredSearch(p, fine, coarse, ratio, gravW, noise, random, stripPacked ? 0 : cornerX, stripPacked ? 0 : cornerY, stripPacked ? stripOf(placedRec) : null, sparse ? trial % 3 === 2 : (job.exploreRotations ? trial % 3 === 0 : trial === 0));
          if(!bestPos&&stopped()){trialInterrupted=true;break;}
        }
        if (bestPos && !p.pinned && (placedCells + bestPos.v.cells) / usableCellsFine > maxFill) {
          rejects.push(p.id); capped.push(p.id); dropOrder(p, "cap"); await yieldNow(); continue;
        }
        if (!bestPos) {
          rejects.push(p.id);
          if (cb.onReject) cb.onReject(p.id, trial, "nofit");
          dropOrder(p, "nofit");
        } else {
          const { v, x, y } = bestPos;
          fine.stamp(v.fine.bits, v.fine.w, v.fine.h, x, y, p.id);
          const cx0 = Math.floor(x / ratio), cy0 = Math.floor(y / ratio);
          // coarse: mark every coarse cell touched by the fine mask (conservative)
          for (let r = 0; r < v.fine.h; r++) for (let c = 0; c < v.fine.w; c++) if (v.fine.bits[r * v.fine.w + c]) {
            const gx = Math.floor((x + c) / ratio), gy = Math.floor((y + r) / ratio);
            if (gx >= 0 && gy >= 0 && gx < coarse.W && gy < coarse.H) coarse.set(gx, gy);
          }
          void cx0; void cy0;
          coarse.buildSAT();
          placedCells += v.cells;
          placedRec.push({ p, v, x, y });
          const pl = {
            id: p.id, angle: v.angle,
            cxPt: (x + v.solid.cx) / fineRes, cyPt: (y + v.solid.cy) / fineRes,   // rotation centre, sheet pt, y-down
            xPt: (x + (v.fine.w - v.solid.w) / 2) / fineRes, yPt: (y + (v.fine.h - v.solid.h) / 2) / fineRes,
            wPt: v.solid.w / fineRes, hPt: v.solid.h / fineRes,
            contact: bestPos.contact || 0
          };
          placements.push(pl);
          // Publish completed legal prefixes during construction, not only at
          // restart boundaries. Speculative/partial orders never reach the UI.
          if (placements.length > (best?.placements.length || 0)) {
            const ids = new Set(placements.map(p => p.id));
            const incomplete = prepared.filter(p => !ids.has(p.id));
            const cutoff = fifo && incomplete.length ? Math.min(...incomplete.map(p => rank.get(p.order))) : Infinity;
            const bad = new Set(incomplete.map(p => p.order));
            const valid = placedRec.filter(r => !bad.has(r.p.order) && rank.get(r.p.order) < cutoff);
            if (valid.length > (best?.placements.length || 0)) {
              const grids = rebuildGrids(valid), cells = valid.reduce((n,r) => n+r.v.cells,0);
              const validIds = new Set(valid.map(r => r.p.id));
              if (cells / usableCellsFine <= maxFill) {
                best = { placements: placements.filter(p => validIds.has(p.id)), rejects: prepared.filter(p => !validIds.has(p.id)).map(p => p.id), capped: capped.slice(), density: cells/usableCellsFine, contactQuality: qualityOf(valid,grids.fine), trial, stripPacked, usablePt2: usableCellsFine/(fineRes*fineRes), freePt2: grids.fine.freeCells()/(fineRes*fineRes), placedPt2: cells/(fineRes*fineRes), placedCells: cells, pocket: pocketPt(grids.coarse,coarseRes), grids, rec: valid.slice() };
                lastBetterAt = now(); failStreak = 0;
                cb.onBest?.(publicLayout(best), { trial, placed: best.placements.length, total: prepared.length, rejects: best.rejects.slice(), density: best.density, elapsedMs: now()-t0, incremental: true });
              }
            }
          }
          if (cb.onPlaced) {
            const pocket = coarse.largestPocket();
            cb.onPlaced(pl, {
              trial, placed: placements.length, total: prepared.length,
              freePt2: fine.freeCells() / (fineRes * fineRes),
              usablePt2: usableCellsFine / (fineRes * fineRes),
              placedPt2: placedCells / (fineRes * fineRes),
              pocket: { wPt: pocket.w / coarseRes, hPt: pocket.h / coarseRes, xPt: pocket.x / coarseRes, yPt: pocket.y / coarseRes }
            });
          }
        }
        await yieldNow();
        if (chronological && rejects.some(id => rank.get(prepared.find(p => p.id === id).order) < capOrders)) break;
      }

      // A budget/stop during a trial must not make the unvisited pieces disappear.
      for (const p of prepared) if (!placements.some(pl => pl.id === p.id) && !rejects.includes(p.id)) rejects.push(p.id);
      // A deadline can interrupt an order before its remaining pieces are even
      // tried. Remove incomplete orders BEFORE comparing/publishing this trial;
      // otherwise final cleanup can turn the selected "best" into a worse one.
      for (const id of rejects.slice()) {
        const p = prepared.find(p => p.id === id);
        if (p) dropOrder(p, "unfinished");
      }
      // Pinned pieces are placed first geometrically, but younger orders must not bypass an older rejection.
      if (fifo && rejects.length) {
        const cutoff = Math.min(...rejects.map(id => rank.get(prepared.find(p => p.id === id).order)));
        const lifted = placedRec.filter(r => rank.get(r.p.order) >= cutoff);
        if (lifted.length) {
          placedRec = placedRec.filter(r => !lifted.includes(r));
          placements = placements.filter(pl => !lifted.some(r => r.p.id === pl.id));
          for (const r of lifted) { placedCells -= r.v.cells; if (!rejects.includes(r.p.id)) rejects.push(r.p.id); }
          ({ fine, coarse } = rebuildGrids(placedRec));
        }
      }
      lastRejects = rejects.filter(id => !capped.includes(id));
      if(!trialInterrupted)metrics.layouts++;reportMetrics(true);
      const summary = {
        completedTrials:metrics.layouts, completed:!trialInterrupted, groupTrial:useGroups, trial, placed: placements.length, total: prepared.length, rejects,
        density: placedCells / usableCellsFine,
        elapsedMs: now() - t0, gravW, noise
      };
      const contactQuality = qualityOf(placedRec, fine);
      const better = betterLayout({ placements, density: summary.density, contactQuality, envelopePt2: envelopePt2(placedRec) }, withEnvelope(best), job.sheet);
      if (better) {
        failStreak = 0; lastBetterAt = now();
        best = { placements, rejects, capped: capped.slice(), density: summary.density, contactQuality, trial, stripPacked, usablePt2: usableCellsFine / (fineRes * fineRes),
          freePt2: fine.freeCells() / (fineRes * fineRes), placedPt2: placedCells / (fineRes * fineRes), placedCells,
          pocket: pocketPt(coarse, coarseRes), grids: { fine, coarse }, rec: placedRec.slice() };
        if (cb.onBest) cb.onBest(publicLayout(best), summary);
        // one or two short (and not because of the cap): targeted push into this very layout
        if (!fifo && repairCandidates(best).length <= 2) await finishPush(best);
      } else failStreak++;
      if (best && await extendOldest(best)) failStreak = 0;
      if (cb.onTrial) cb.onTrial(Object.assign({ better }, summary));
      if (best && best.placements.length === prepared.length) {
        endedBy = "complete";
        // Seating every piece is not enough on a partial sheet: spend a few
        // bounded restarts shortening the occupied strip before publishing it.
        // A requested full optimization keeps searching through its budget.
        if (!job.fullBudget && trials >= 8 && now()-lastBetterAt >= Math.min(stallMs || 15000,15000)) break;
      }
      // restarts stalling while the best is a few short → repair the best layout instead
      if (best && now()-t0 < budget-refinementReserve && repairCandidates(best).length > 0 && repairCandidates(best).length <= 3 && failStreak >= 4) {
        failStreak = 0;
        if (cb.onStage) cb.onStage("repair", 0, 6);
        const fixed = await ruinRecreate(best, 6);
        if (fixed) { lastBetterAt = now(); if (best.placements.length === prepared.length) endedBy = "complete"; }
      }
      if (best && best.rejects.length && best.rejects.every(id => best.capped.includes(id))) { endedBy = "cap"; if (!job.fullBudget && trials >= 8 && now()-lastBetterAt >= Math.min(stallMs || 15000,15000)) break; }   // only the ceiling holds pieces back
      await yieldNow();
    }
    if (trials >= maxTrials && endedBy === "budget") endedBy = "trials";
    // Make room in the emptiest corners without exposing temporary removals.
    // Only a fully rebuilt layout containing more complete orders can win.
    if(best?.rejects?.length && best.rec?.length && !stopped() && !carefulDone) {
      await ruinRecreate(best,8,{deadline:Math.min(t0+budget,now()+refinementReserve*.5)});
    }
    // Construction heuristics propose layouts; neighbour and edge contact judge
    // them. Reinsert unpinned pieces across rotations, retaining the best layout
    // by the same count/offcut/contact ordering used by the worker pool. A careful
    // append is already graded and nudged: this polish, which pulls pieces to the
    // left end of the strip, would undo it.
    if (best?.rec?.length && !carefulDone && !(cb.shouldStop && cb.shouldStop())) {
      stripWeight = 4; fitNow = fitLine;
      best.contactQuality = qualityOf(best.rec, best.grids.fine);
      best.contactQualityBefore = best.contactQuality;
      const movable = best.rec.filter(r=>!r.p.pinned);
      const extent = r => stripAxis === "x" ? r.x+r.v.fine.w : r.y+r.v.fine.h;
      const perimeterBand = Math.max(1,Math.round(2*72/25.4*fineRes)); // 2 mm inside the usable cut boundary
      const loose = [...new Set([
        ...movable.filter(r=>placementAt(r.v,best.grids.fine,r.x,r.y).edge>0).sort((a,b)=>straightEdgeAt(a.v.fine,best.grids.fine,a.x,a.y,a.v.ringPad)-straightEdgeAt(b.v.fine,best.grids.fine,b.x,b.y,b.v.ringPad)).slice(0,8),
        ...movable.slice().sort((a,b)=>extent(b)-extent(a)).slice(0,8),
        ...movable.slice().sort((a,b)=>b.p.areaPt2-a.p.areaPt2).slice(0,6),
        ...movable.slice().sort((a,b)=>placementAt(a.v,best.grids.fine,a.x,a.y).score-placementAt(b.v,best.grids.fine,b.x,b.y).score).slice(0,12)
      ])];
      for (const original of loose) {
        if (now() - t0 > budget || (cb.shouldStop && cb.shouldStop())) break;
        const r = best.rec.find(x => x.p.id === original.p.id), keep = best.rec.filter(x => x !== r);
        const grids = rebuildGrids(keep);
        const policy=best.density >= maxFill*.9 ? {band:perimeterBand,minCells:edgeBandCells(r.v.fine,grids.fine,r.x,r.y,perimeterBand)} : null;
        const pos = await measuredSearch({...r.p,variants:variantsFor(r.p,[...new Set(angles.concat(angles.length < 180 ? angles.map(a=>(a+15)%360) : [],r.v.angle))])}, grids.fine, grids.coarse, ratio, .1, 0, random, 0, 0, best.density < maxFill * .9 ? stripOf(keep) : null,false,policy);
        if (!pos || (pos.x === r.x && pos.y === r.y && pos.v.angle === r.v.angle)) continue;
        // On a full sheet, a one-piece polish must not trade occupied edge
        // space for interior neighbour contact. Sparse sheets still compact
        // freely into a strip to preserve their reusable offcut.
        if (best.density >= maxFill*.9 && edgeBandCells(pos.v.fine,grids.fine,pos.x,pos.y,perimeterBand) < edgeBandCells(r.v.fine,grids.fine,r.x,r.y,perimeterBand)) continue;
        const moved = {...r,v:pos.v,x:pos.x,y:pos.y}, rec = best.rec.map(x => x === r ? moved : x);
        const placements = best.placements.map(p => p.id !== r.p.id ? p : {...p,angle:pos.v.angle,cxPt:(pos.x+pos.v.solid.cx)/fineRes,cyPt:(pos.y+pos.v.solid.cy)/fineRes,xPt:(pos.x+(pos.v.fine.w-pos.v.solid.w)/2)/fineRes,yPt:(pos.y+(pos.v.fine.h-pos.v.solid.h)/2)/fineRes,wPt:pos.v.solid.w/fineRes,hPt:pos.v.solid.h/fineRes});
        const nextGrids = rebuildGrids(rec), contactQuality = qualityOf(rec,nextGrids.fine);
        const placedCells = best.placedCells-r.v.cells+pos.v.cells;
        const candidate = {...best,placements,rec,grids:nextGrids,contactQuality,placedCells,placedPt2:placedCells/(fineRes*fineRes),density:placedCells/usableCellsFine};
        if (candidate.density <= maxFill && betterLayout(withEnvelope(candidate),withEnvelope(best),job.sheet)) {
          if (pos.v.angle !== r.v.angle) candidate.rotationRefinements = (best.rotationRefinements || 0)+1;
          best = candidate; best.contactRefinements = (best.contactRefinements || 0) + 1;
          best.extended = false; // Moving an edge piece may have opened a slot for the next whole order.
          best.pocket = pocketPt(nextGrids.coarse,coarseRes);
          best.freePt2 = nextGrids.fine.freeCells()/(fineRes*fineRes);
          if (cb.onBest) cb.onBest(publicLayout(best),{trial:best.trial,placed:placements.length,total:prepared.length,rejects:best.rejects,density:best.density,elapsedMs:now()-t0,refining:true});
          await extendOldest(best);
        }
        await yieldNow();
      }
    }
    if (best && best.rec && fitLine) best.envelopePt2 = envelopePt2(best.rec);
    if (job.tight && best?.grids?.fine) best.deadPt2 = deadSpacePt2(best.grids.fine, best.placements, fineRes);
    if (best && best.grids) delete best.grids;
    if (best && best.rec) delete best.rec;
    if (!best) best = { placements: [], rejects: prepared.map(p => p.id), density: 0, trial: -1, usablePt2: usableCellsFine / (fineRes * fineRes), freePt2: usableCellsFine / (fineRes * fineRes), placedPt2: 0, pocket: pocketPt(baseCoarse, coarseRes) };
    const placedIds = new Set(best.placements.map(p => p.id));
    best.rejects = pieces.filter(p => !placedIds.has(p.id)).map(p => p.id);
    // safety: no sheet holds part of a multi-piece order — any order with a rejected piece leaves whole
    {
      const rej = new Set(best.rejects || []); const badOrders = new Set();
      for (const id of rej) { const p = prepared.find(x => x.id === id); if (p && multi(p)) badOrders.add(p.order); }
      if (badOrders.size) {
        const lifted = best.placements.filter(pl => { const p = prepared.find(x => x.id === pl.id); return p && badOrders.has(p.order); });
        if (lifted.length) {
          best.placements = best.placements.filter(pl => !lifted.includes(pl));
          best.rejects = (best.rejects || []).concat(lifted.map(pl => pl.id));
          const cells = lifted.reduce((n, pl) => { const p = prepared.find(x => x.id === pl.id); return n + (p ? p.footprintCells : 0); }, 0);
          best.placedCells = Math.max(0, (best.placedCells || 0) - cells); best.placedPt2 = best.placedCells / (fineRes * fineRes); best.density = best.placedCells / usableCellsFine;
          best.liftedForOrders = lifted.map(pl => pl.id);
        }
      }
    }
    if (best.placements.length === pieces.length && endedBy !== "stopped") endedBy = "complete";
    // what the pieces the ceiling held back would add, so the console can say the arithmetic plainly
    const cappedPt2 = (best.capped || []).reduce((n, id) => { const p = prepared.find(x => x.id === id); return n + (p ? p.footprintCells / (fineRes * fineRes) : 0); }, 0);
    reportMetrics(true);
    // pairs: where each group of two or more stands (never in part; see pairingOf)
    const pairing = (() => { const byId = new Map(best.placements.map(p => [p.id, p])); return pairingOf(pieces, new Set(byId.keys()), id => placementBox(byId.get(id))); })();
    return Object.assign({}, best, pairing ? { pairing } : {}, {
      endedBy, trials:metrics.layouts, metrics:{...metrics}, elapsedMs: now() - t0, cappedPt2,
      params: { exploreRotations: !!job.exploreRotations, contactScoring: "silhouette-neighbors-and-edges", edgeWeight: EDGE_WEIGHT, straightEdgeWeight: STRAIGHT_EDGE_WEIGHT, perimeterCandidates: true, compactPartial: !!best.stripPacked, packingAxis: best.stripPacked ? stripAxis : null, packingGuided: guidedTrials > 0, shapeGuided: !!job.packingHints?.profiles, guidedTrials, seed: job.seed == null ? 1 : job.seed, angles, clearancePt, insetPt, fineRes, coarseRes, maxFill, pieceOrder: byAreaDesc.map(p => p.id) }
    });
  }

  /** Farthest occupied cell of a mask along each line of the Rose Gold cut
   *  axis: rows for axis "x", columns for axis "y". Cached per mask. */
  function lineProfile(mask, axis) {
    const key = axis === "x" ? "rowsFar" : "colsFar"; if (mask[key]) return mask[key];
    const bits = mask.bits || unpack(mask.pm), w = mask.w, h = mask.h, far = new Int32Array(axis === "x" ? h : w).fill(-1);
    for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) if (bits[y * w + x]) {
      const line = axis === "x" ? y : x, d = axis === "x" ? x : y;
      if (far[line] < d) far[line] = d;
    }
    return mask[key] = far;
  }
  // Per coarse cell of mean line advance, against 1 for each cell the strip front grows.
  const LINE_FIT_WEIGHT = .5;
  /** Cells a mask at (x, y) adds beyond the envelope E, the depth already consumed on each line. */
  function envelopeGrowth(E, far, x, y, axis) {
    let g = 0; const base = axis === "x" ? y : x, off = axis === "x" ? x : y;
    for (let j = 0; j < far.length; j++) { if (far[j] < 0) continue; const d = off + far[j] + 1 - E[base + j]; if (d > 0) g += d; }
    return g;
  }
  /** Verification tolerance for a negative clearance, in pixels at `res`: what the
   *  solver eroded at its own resolution, plus one cell of the solver grid (the
   *  masks are conservative by up to one fine cell) and one pixel of raster slack. */
  function erosionPx(clearancePt, res, fineRes) {
    fineRes = fineRes || 2;
    const erodeFine = (+clearancePt || 0) < 0 ? Math.round(-clearancePt / 2 * fineRes) : 0;
    return erodeFine ? Math.ceil((erodeFine + 1) / fineRes * res) + 1 : 0;
  }
  function pocketPt(coarse, coarseRes) {
    const p = coarse.largestPocket();
    return { wPt: p.w / coarseRes, hPt: p.h / coarseRes, xPt: p.x / coarseRes, yPt: p.y / coarseRes };
  }

  /* ── slivers: free space no charm can use ────────────────────────────────
     A free cell is usable when a disc SLIVER_MM wide fits over it without touching a charm or the inset band; a
     charm narrower than that has no body to put there (the thickest part of the shop's charms is 5.4 mm across
     at the median, 3.3 mm for the thinnest 5%). The rest are slivers: gaps between charms and along the edges
     that stay empty for good. Distances are 3-4 chamfer steps, in thirds of a cell.                      */
  const SLIVER_MM = 5;
  // a careful append's grade, in mm² given up: slivers count in full, the empty band around the charm at `around`,
  // each mm the occupied part of the sheet grows at `growth`, and each mm further along it at `along`
  // and each mm² of new space it claims beyond its own area at `env` (see env in carefulAppend)
  const FIT_WEIGHTS = { around: .5, growth: 1.5, along: .02, env: .5, mate: 1 };
  // a piece asked to be near its group (the two bodies of a mismatched pair) pays `mate` mm² per mm from the nearest seated piece of its group, at most this many mm
  const MATE_CAP_MM = 40;
  /* Rose Gold (job.block): the charms go on as one tight block from the sheet's start, the way a jeweller cuts a
     rectangle off the sheet (Paul, 25 Sep: "perfect rectangular ... not given part of the sheet without spreading
     along the edges and leaving gaps"). Each mm the block grows costs the whole strip of stock across the sheet, so
     it grows only when no charm fits behind its edge, and new space claimed costs what it is, stock.            */
  const BLOCK_WEIGHTS = (grid, wall, mmPx, axisX) => ({ growth: Math.max(1, ((axisX ? grid.H : grid.W) - 2 * wall) / mmPx), env: 1 });
  // how far out from a charm's outline the empty space around it counts
  const AROUND_MM = 3;
  // free space by the widest disc that fits over it (mm): worth[0] for a cell only the SLIVER_MM disc covers, worth[k + 1]
  // for one a disc of mm[k] covers. The shop's charms are 5.4 to 11.6 mm at their narrowest (8.3 median) and need a
  // circle of 9 to 16 mm (12.4 median): a gap a 7 mm disc fills takes few of them, one a 13 mm disc fills nearly all.
  const THICK = { mm: [7, 9, 11, 13], worth: [0.05, 0.2, 0.45, 0.75, 1], f: 2 };

  /* ── what free space is worth ──────────────────────────────────────────────
     A gap is worth what later charms can do with it. The free space a disc SLIVER_MM wide can sweep splits into
     regions: pockets, voids, the open end of the sheet. Each cell of a region is worth the share of PROBES that fit
     in it; slivers are worth nothing and the open sheet 1. PROBES are 24 of the shop's library charms, the middle
     one of each 24th of the library ordered by area (27 to 117 mm², 5 to 11 mm at their narrowest), each drawn at
     1 px/pt, one bit per px, rows first, in base64, and tried at 45° steps.                                    */
  const PROBES = [
    [29, 20, "AAAAAAAAfgAA/D+A4f8H+P7/AP//D8D//4H//w/+/3/A//8D+P8/AP//AcD/DwDw/wMAAPwAAIAfAADwAwAAfgAAgAcAAAAAAA=="],
    [19, 31, "AAAAPwD4A8B/AP4D/D/w/4H/D/5/8H+A/wP8D+B/AP8D8B8A/ADgBwA/APgDwJ8D/j/w/4H/D/wf4H8A/wP4H8D/AP4H4D8AAAA="],
    [29, 29, "AAAAADwAAIAHAADwAQAAfgAA/A8AgP8DAPD/AAD+n9/P////8f//H/7/P4D//wPw/z8A/P8DgP8/AMD/BwDg/wAA+A8AgP8BAPAfAAD/AADgDwAA/AEAwD8AAPgDAAA/AAAAAAAAAAAAAA=="],
    [21, 28, "AAAA8AMA/wDwPwD+B8D/APgfAP8D4H8A/AfAfwD8D8D/H/j/h///8f9//v/P///5/z///wf+/8D/H/j/Af4/wP8D8HgADAIAAAA="],
    [29, 24, "AAAAgA8AAPgBAAB/AADgDwAA/AEAgB8AAPDBHwD+/h+A//9/4P//H/j//wf+//8A//8fwP//A/z/P8D//wH8/z/A//8H+P3/A5//f8Djvw84/GcAAAAA"],
    [26, 29, "AAAAAPwAAPwHAPgfAOD/AOD/A+D/D4D/PwD+fwDg/wEA/D8O+P9/8P//wf//B///H/z/P/D//8D//wP//wf4/w/A/x8A/B8A/B8A8P8AwP8DAP4HAAAfAAA4AAAAAAA="],
    [31, 34, "AAAAAADgBwAA+AcAAPwDAAD+AQAA/wAAgH8AAOAfAADwDwAA/AcAAP8HAMD/A8D//z/w//9/+P//f/z//3/+//8//P//D/D//wHw/z8A8P8PAPD/AwD4/wAA+B8AAPgHAADwAQAAeAAAAHgAAAD8AAAA/AEAAPwBAAD4AAAAcAAAAAAA"],
    [25, 39, "AAAA8AMA8B8A4D8AgP8AAP8DAP8PAP8/AP5/APz/Afj/B/D/D8D3HwDAfwKA/w8A/z/A/n+A//+B//8D/v8H/P8PwP8PgP8fAP8ZAP4DAP4HAPwHAPwPAPgPAPgfAPAfAOAfAOAfAOA/AOA/AMB/AAA/AAAaAAAAAAA="],
    [24, 25, "AAAA8MEP+MMf/Oc//v9//v9//v9//v9//v9//P8/+P8f8P8P4P8H8P8P+P8f/P8//v8//v9//v9//v9//v9//Oc/+MMf8MEPAAAA"],
    [29, 29, "AAAAAID/BwD4/wAA/z8A/P9/wP//D/j//4H//z/4//8H////wP//P/j//wP+/3/A//8P/v//4P//A/z/P8D//w/4//8B/38e4P+HA/z/AIDnHwAA+AEAAD4AAIAHAABgAAAAAAAAAAAAAA=="],
    [26, 26, "AAAAAP4PAPz/APz/B/j/P+D//8H//wf//z/+///4///j//+f//9//v//+f//5///n///P/7///j//8P//wf+/x/4/z/A/38A/v8A4P8AAHwAAAAAAA=="],
    [36, 30, "AAAAAAAA+AEAAIA/AAAA/AMAAMA/AAAA/AMAAID/AQAA+B9gAID/wAcA/Ad+AP9/8AP+/wM/+P8/+MP//78//v///+P///8f/v///+H///8f/v///4H///8/8P//4wP+/x8+gP8/AAPg/wEAAPwfAADA/wEAAHg/AACAxwMAAGAAAAAAAAAA"],
    [31, 23, "AAAAAP4O/4f/j//H/+f/5//3//P////5/////P//f/7//x////8P////h////4H//3+A//8/4P//H/D//w/4//8H+P//A/z//wD8/38A/PMfAHzgAwAAAAAA"],
    [27, 28, "AAAA8AMAjx9//Pz+7+f3fz/+///x///H//8/vv//8f1/n+//+3z+z+f/fz/////x//+H//8/8P//4P//D///f/z//+f/5z////75//fP/78//P75wPMHAAAeAAAAAAA="],
    [21, 48, "AAAA4AMA/gDAHwD8AwB/gP//8f9//v/P///5/z/+/wf8B4D/APAfwP8P+P8D/3/g/w/8/4H/P/D/B/7/wP8f+P8D/3/g/w/8/4H/P/D/B/7/wP8f+P8D/3/g/wf4/wD/D8D/AMAHAHgAAA8A4AEAPACABwDwAAAeAMABAAAA"],
    [37, 36, "AAAAAAAAAABwAAAAwB8AAAD8AwAAwP8AABz4HwDgh/8DAPz9PwDA//8HAPj//wAA//8PAMD//wAA8P8PAAD8/wEAgP8fAAD4/wEAgP8/AOD//wMA/v8/AMD//wMA+P8/AAD4/wcAgP8/AAD8//8BwP//PwD8//8HwP///wD8//8f4P9//wP8/8M/gP8/8APw/wAAAP4HAAAAPwAAAIAAAAAAAAAAAAA="],
    [34, 31, "AAAAAAA/AAAA/gAAAPgHAADgHwAAgH+AAQD+AT8A8Pf/AcDv7wcA//8fAPj/PwDg//8AgP//AwD8/wcA8P8fAID/fwAA/v8AAPj/A0Dg/w+Az/9/fv7////5////4////w////8f/P//f/D////h////n////3/+/X/+wMP/+AAAAAAA"],
    [29, 36, "AAAAAAA+AADgDwAA/AEAgH8AAPAHAAD/AADwPwAA/g8AwP8BAPw/AID/B8Dz/zz4/t8Pv//7wff/H/D+/wD+/x/4//87////5/7///z//5/////z//9//P//B///f8D//wf+///B//9/+P/3Dw//4OH9/T28v78H9/d3AD74AAAAAAA="],
    [29, 37, "AAAAAAA/AADwBwAA/gEAwD8AAPgHAAD/HwD+/x/g//8H////8P//H/7//+P//3/8//8P////4f//H/j/fwP+/x/A//8DwP8/APj/BwD+fwDA/wcA/P8BwP8/APj/B4D//wDw/x8A//8D7P9/gP//D/D//wH8/38A//8PgP//AQB+DAAAAAAA"],
    [24, 44, "AAAAfAAA/gAA/gEA/gEA/gEA/gAA/AAA/AEA/AEA/AEe/AE//AE//AF//AF//IE/+P8/+P8/+P8/+P8/+P8/+P8//P8//P8//v8//v8//v8//v8//v8//v8//v8//P8f/P8f/P8f+P8f8P8P4P8P4P8PwP8HwP8HwP8HgP8HgP8HAAAA"],
    [30, 35, "AAAAAAD8AACAPwAA4B8AAPgHAAD+AQCAPwAA8D8AAP4fAID/BwDw/wMA//8P+P//B////+P////4//9//v//n////+f////5//9//v//n////8P//3/g//8P8P//B/z//wH//3/A//8f8P//B/z//wD+/z+A//8HwP//AOAPDwAAAAAA"],
    [32, 35, "AAAAAAAA/AAAAPwBAAD+AQAA/gEAAP4BAAD8AQAA/gEAD/8DwD//A+B//wfgf/8H4H//B/D//wfw//8P8P//D/D//w/4//8P+P//D/j//x/4//8f+P//H/z//x/8//8//P//P/z//z/+//8//v//P/7//z/+//8//v+/P/7/Bxz+/wEAPPgAAAAAAAA="],
    [31, 36, "AAAAAADwAQAA/AEAAP8AAIB/AADAPwAA8H8AAP7/AMD//wDw//8B/P//Af///4D////g////8P//f/z//3/+//8/////n////8/////n////8/////n////8//9//v//P////x////+H////g////8D//z/A//8fwP//B8D//wCA/z8AAP8HAAAAAAA="],
    [35, 42, "AAAAAAAAfgAAAPAHAADAPwAAAP4BAADwDwAAgP8AAID/HwAA//8DAPz/PwDw//8HwP//fwD///8D/P//P+D///+D////H/z////x////j////3/8////5////z//////+f///8////9//v////P///+f//////z////n////H//////w////h////x/4////wP///wP8//8fwP//fwD+//8BwP//BwD8/x8AwP8/AADwfwAAAAAAAA=="],
  ];
  // a region with a free circle this wide (mm) takes nearly every library charm, so it is not tried with PROBES
  const OPEN_MM = 14;
  // how far from a new charm (mm) a pocket it closes off may reach and still be seen
  const POCKET_MM = 9;
  function bitsFromBase64(s, n) {
    const T = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/", out = new Uint8Array(n);
    let acc = 0, bits = 0, k = 0;
    for (let i = 0; i < s.length && k < n; i++) {
      const c = T.indexOf(s[i]); if (c < 0) continue;
      acc = ((acc & 0x3ff) << 6) | c; bits += 6;
      if (bits >= 8) { bits -= 8; const byte = (acc >> bits) & 255; for (let b = 0; b < 8 && k < n; b++) out[k++] = (byte >> b) & 1; }
    }
    return out;
  }
  const probeCache = new Map(), smallCache = new Map();
  /** One PROBE on a grid of `fineRes` px/pt: each 1 px/pt pixel fills its fineRes × fineRes cells (resample only thins
      a bitmap: going up it left 3 cells in 4 empty). */
  function probeBits([w, h, b], fineRes) {
    const src = bitsFromBase64(b, w * h), f = { w: Math.round(w * fineRes), h: Math.round(h * fineRes) };
    f.bits = new Uint8Array(f.w * f.h);
    for (let y = 0; y < f.h; y++) for (let x = 0; x < f.w; x++) f.bits[y * f.w + x] = src[Math.min(h - 1, (y / fineRes) | 0) * w + Math.min(w - 1, (x / fineRes) | 0)];
    return f;
  }
  // the first SMALL_PROBES of PROBES lie in the smallest 7% of the library by area (the middles of its first two 24ths)
  const SMALL_PROBES = 2;
  /* Placing charms one at a time always ends: each step seats a charm or sets one aside. Its time ceiling is only a
     guard, so it grows with the charms waiting: a big first batch at 2° on an empty sheet ran past the 60 s and 12 s
     ceilings of two tests on a busy machine and was cut short (24 Sep). A charm takes a few seconds; this allows 30. */
  const CAREFUL_MS = 30000;
  /* The pocket pass (see carefulAppend) is given this long, at most, on a sheet that turned an order away: a few seconds
     in practice (one scan of the sheet per order it tries), a ceiling for a busy machine and a long waiting list.     */
  const POCKET_MS = 15000;
  /* Unjam (Paul, 9 Oct 2026: "The system should have been smart enough to re-arrange some of the most recent placements near the
     edge of the sheet to better expose usable space ... for 2-3 more pieces"). When an order is turned away from a sheet that still has
     room by area (the free space, slivers included, is at least UNJAM_RATIO times the order's), the free space is measured for the missed charm's own
     size, the few most recently placed charms around the bottleneck (at most UNJAM_MAX of the last UNJAM_WINDOW, whole orders only)
     are lifted, and they are seated again with the missed order first. Committed only if every lifted charm and the missed order
     are seated; otherwise the sheet stays exactly as it was. At most UNJAM_MS (job.unjamMs), UNJAM_ATTEMPTS attempts per order, and
     UNJAM_ROUNDS orders per search. An attempt grades only the UNJAM_SPOTS snuggest spots of a charm, the way a search grades all.   */
  const UNJAM_MS = 60000, UNJAM_WINDOW = 10, UNJAM_MAX = 7, UNJAM_ROUNDS = 3, UNJAM_RATIO = 1.5, UNJAM_ATTEMPTS = 28, UNJAM_MORE = 1, UNJAM_MOVES = 8, UNJAM_SPOTS = 32, UNJAM_STEP = 6, UNJAM_STEP_LIFTED = 6;
  /** The library's smallest charms (see SMALL_PROBES) as variants on a grid of `fineRes` px/pt, grown or shrunk like
      the pieces, at 15° steps: { angle, fine: { bits, w, h, pm } } like a piece's. */
  function smallProbeVariants(fineRes, erodeFine, halfGapFine) {
    const key = fineRes + ":" + erodeFine + ":" + halfGapFine;
    if (!smallCache.has(key)) smallCache.set(key, PROBES.slice(0, SMALL_PROBES).flatMap(probe => {
      const f = probeBits(probe, fineRes), out = [];
      for (let a = 0; a < 360; a += 15) {
        const rot = rotateBitmap(f.bits, f.w, f.h, a); if (!rot.w) continue;
        const m = erodeFine ? erode(rot.bits, rot.w, rot.h, erodeFine) : dilate(rot.bits, rot.w, rot.h, halfGapFine);
        if (m.w && areaOf(m.bits)) out.push({ angle: a, fine: { bits: m.bits, w: m.w, h: m.h, pm: packShifted(m.bits, m.w, m.h) } });
      }
      return out;
    }));
    return smallCache.get(key);
  }
  /** The PROBES as packed masks on a grid of `fineRes` px/pt, grown or shrunk like the pieces, at 45° steps. */
  function probeVariants(fineRes, erodeFine, halfGapFine) {
    const key = fineRes + ":" + erodeFine + ":" + halfGapFine;
    if (!probeCache.has(key)) probeCache.set(key, PROBES.map(probe => {
      const f = probeBits(probe, fineRes), out = [];
      for (let a = 0; a < 360; a += 45) {
        const rot = rotateBitmap(f.bits, f.w, f.h, a); if (!rot.w) continue;
        const m = erodeFine ? erode(rot.bits, rot.w, rot.h, erodeFine) : dilate(rot.bits, rot.w, rot.h, halfGapFine);
        if (m.w && areaOf(m.bits)) {
          const W2 = m.w + 2, H2 = m.h + 2, o = new Uint8Array(W2 * H2).fill(1);
          for (let y = 0; y < m.h; y++) for (let x = 0; x < m.w; x++) if (m.bits[y * m.w + x]) o[(y + 1) * W2 + x + 1] = 0;
          const D = chamfer(o, W2, H2, new Int32Array(W2 * H2)); let r = -1, bi = 0;
          for (let i = 0; i < W2 * H2; i++) if (D[i] > r) { r = D[i]; bi = i; }
          out.push({ pm: packShifted(m.bits, m.w, m.h), w: m.w, h: m.h, cells: areaOf(m.bits), ax: (bi % W2) - 1, ay: ((bi / W2) | 0) - 1, r });
        }
      }
      return out;
    }));
    return probeCache.get(key);
  }
  /** Share of the probes that fit in region `id` of a domain {W, H, occ, label}: the region's own cells, and free
      cells of no region (slivers) within `pad` steps of it, are open; everything else is solid. */
  function regionShare(D, id, bb, probes, pad) {
    const x0 = Math.max(0, bb[0] - pad), y0 = Math.max(0, bb[1] - pad), x1 = Math.min(D.W, bb[2] + pad), y1 = Math.min(D.H, bb[3] + pad);
    const w = x1 - x0, h = y1 - y0, n = w * h, dist = new Int16Array(n).fill(-1), q = new Int32Array(n);
    let head = 0, tail = 0, open = 0;
    for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) if (D.label[(y + y0) * D.W + x + x0] === id) { dist[y * w + x] = 0; q[tail++] = y * w + x; }
    while (head < tail) {
      const i = q[head++], d = dist[i]; open++;
      if (d >= pad) continue;
      const x = i % w, y = (i - x) / w;
      for (let k = 0; k < 4; k++) {
        const j = k === 0 ? (x > 0 ? i - 1 : -1) : k === 1 ? (x < w - 1 ? i + 1 : -1) : k === 2 ? (y > 0 ? i - w : -1) : (y < h - 1 ? i + w : -1);
        if (j < 0 || dist[j] >= 0) continue;
        const g = (((j / w) | 0) + y0) * D.W + (j % w) + x0;
        if (D.occ[g] || D.label[g] >= 0) continue;
        dist[j] = d + 1; q[tail++] = j;
      }
    }
    const grid = new Grid(w, h), oc = new Uint8Array(n);
    for (let i = 0; i < n; i++) if (dist[i] < 0) { grid.set(i % w, (i / w) | 0); oc[i] = 1; }
    grid.buildSAT();
    const Dp = chamfer(oc, w, h, new Int32Array(n)); let deep = 0;
    for (let i = 0; i < n; i++) if (!oc[i] && Dp[i] > deep) deep = Dp[i];
    let fit = 0;
    for (const vs of probes) {
      let ok = false;
      for (const v of vs) {
        if (v.w > w || v.h > h || v.cells > open || v.r > deep) continue;
        for (let y = 0; y + v.h <= h && !ok; y++) for (let x = 0, a = (y + v.ay) * w + v.ax; x + v.w <= w; x++, a++) {
          if (Dp[a] < v.r) continue;
          if (v.w * v.h - grid.boxSum(x, y, x + v.w, y + v.h) < v.cells) continue;
          if (grid.fits(v.pm, x, y)) { ok = true; break; }
        }
        if (ok) break;
      }
      if (ok) fit++;
    }
    return fit / probes.length;
  }
  /* (SEARCHFAST, 11 Dec 2026: the same distances, cell for cell; a row's three cells of the row before are carried along it, so each is read once, and the first and last cell of a row are
     taken apart from the rest, which need no test of the edge) */
  function chamfer(src, W, H, D) {
    const INF = 1 << 28, n = W * H;
    if (W < 2 || H < 1) return chamferPlain(src, W, H, D);
    {
      let d = src[0] ? 0 : INF; D[0] = d;
      for (let i = 1; i < W; i++) { if (src[i]) d = 0; else { d += 3; if (d > INF) d = INF; } D[i] = d; }
    }
    for (let y = 1; y < H; y++) {
      let i = y * W, j = i - W, b = D[j], c = D[j + 1], a = 0, d;
      if (src[i]) d = 0; else { d = b + 3; if (c + 4 < d) d = c + 4; if (d > INF) d = INF; }
      D[i] = d;
      const end = i + W - 1;
      for (i++, j++; i < end; i++, j++) {
        a = b; b = c; c = D[j + 1];
        if (src[i]) d = 0;
        else { d += 3; let m = a < c ? a + 4 : c + 4; if (b + 3 < m) m = b + 3; if (m < d) d = m; if (d > INF) d = INF; }
        D[i] = d;
      }
      a = b; b = c;
      if (src[i]) d = 0; else { d += 3; if (b + 3 < d) d = b + 3; if (a + 4 < d) d = a + 4; if (d > INF) d = INF; }
      D[i] = d;
    }
    {
      let d = D[n - 1];
      for (let i = n - 2; i >= n - W; i--) { const o = D[i]; d += 3; if (o < d) d = o; D[i] = d; }
    }
    for (let y = H - 2; y >= 0; y--) {
      let i = y * W + W - 1, j = i + W, b = D[j], c = D[j - 1], a = 0, d = D[i];
      if (d) { if (b + 3 < d) d = b + 3; if (c + 4 < d) d = c + 4; D[i] = d; }
      const end = y * W;
      for (i--, j--; i > end; i--, j--) {
        a = b; b = c; c = D[j - 1];
        const o = D[i];
        if (!o) { d = 0; continue; }
        d += 3; if (o < d) d = o;
        const m = a < c ? a + 4 : c + 4; if (m < d) d = m; if (b + 3 < d) d = b + 3;
        D[i] = d;
      }
      a = b; b = c;
      const o = D[i];
      if (o) { d += 3; if (o < d) d = o; if (b + 3 < d) d = b + 3; if (a + 4 < d) d = a + 4; D[i] = d; }
    }
    return D;
  }
  function chamferPlain(src, W, H, D) {
    const INF = 1 << 28, n = W * H;
    for (let i = 0; i < n; i++) D[i] = src[i] ? 0 : INF;
    for (let y = 0; y < H; y++) for (let x = 0, i = y * W; x < W; x++, i++) {
      let d = D[i]; if (!d) continue;
      if (x > 0 && D[i - 1] + 3 < d) d = D[i - 1] + 3;
      if (y > 0) { const j = i - W; if (D[j] + 3 < d) d = D[j] + 3; if (x > 0 && D[j - 1] + 4 < d) d = D[j - 1] + 4; if (x < W - 1 && D[j + 1] + 4 < d) d = D[j + 1] + 4; }
      D[i] = d;
    }
    for (let y = H - 1; y >= 0; y--) for (let x = W - 1, i = y * W + W - 1; x >= 0; x--, i--) {
      let d = D[i]; if (!d) continue;
      if (x < W - 1 && D[i + 1] + 3 < d) d = D[i + 1] + 3;
      if (y < H - 1) { const j = i + W; if (D[j] + 3 < d) d = D[j] + 3; if (x < W - 1 && D[j + 1] + 4 < d) d = D[j + 1] + 4; if (x > 0 && D[j - 1] + 4 < d) d = D[j - 1] + 4; }
      D[i] = d;
    }
    return D;
  }
  /** out[i] = 1 for a free cell that no disc of radius rU (thirds of a cell) clear of occupied cells covers. */
  function sliverCells(occ, W, H, rU, A, B, out) {
    const n = W * H;
    chamfer(occ, W, H, A);
    for (let i = 0; i < n; i++) out[i] = A[i] >= rU ? 1 : 0;
    chamfer(out, W, H, B);
    for (let i = 0; i < n; i++) out[i] = !occ[i] && B[i] > rU ? 1 : 0;
    return out;
  }

  /** (TIGHT, Paul 14 Nov 2026) Dead space of a layout, pt²: free cells of the sheet no SLIVER_MM disc can reach, the gaps
   *  between charms and along the plate's edge included (the grid marks the edge band as occupied). Open stock is not dead. */
  const deadMemo = new WeakMap();
  function deadSpacePt2(fine, placements, fineRes) {
    const hit = placements && deadMemo.get(placements); if (hit && hit.fine === fine) return hit.v;
    const W = fine.W, H = fine.H, n = W * H, res = fineRes || fine.fineRes || 2, occ = new Uint8Array(n);
    for (let y = 0; y < H; y++) for (let x = 0; x < W; x++) occ[y * W + x] = fine.get(x, y);
    const out = sliverCells(occ, W, H, Math.round(3 * SLIVER_MM * (res * 72 / 25.4) / 2), new Int32Array(n), new Int32Array(n), new Uint8Array(n));
    let c = 0; for (let i = 0; i < n; i++) c += out[i];
    const v = c / (res * res); if (placements) deadMemo.set(placements, { fine, v }); return v;
  }
  /** Stock a layout takes, pt²: the strip a straight cut frees, or for a Rose Gold sheet the area up to the next green line. */
  function stockPt2(l, sheet, reachFirst) {
    if (!reachFirst && Number.isFinite(l.envelopePt2)) return l.envelopePt2;
    return stripFraction(l.placements, sheet) * sheet.wPt * sheet.hPt;
  }
  /** Fraction consumed before a straight cut frees a full-width/height offcut.
   * Compare identical counts by usable leftover stock, not tiny raster-area gains. */
  function stripFraction(pl, sheet) {
    if (!pl.length || !sheet?.wPt || !sheet?.hPt) return Infinity;
    let x0 = Infinity, y0 = Infinity, x1 = 0, y1 = 0;
    for (const p of pl) {
      if (![p.xPt,p.yPt,p.wPt,p.hPt].every(Number.isFinite)) return Infinity;
      x0 = Math.min(x0, p.xPt); y0 = Math.min(y0, p.yPt);
      x1 = Math.max(x1, p.xPt + p.wPt); y1 = Math.max(y1, p.yPt + p.hPt);
    }
    return Math.min(x1 / sheet.wPt, (sheet.wPt - x0) / sheet.wPt, y1 / sheet.hPt, (sheet.hPt - y0) / sheet.hPt);
  }
  const TIGHT_STOCK = .015, TIGHT_DEAD = .001;   // of the sheet's area: stock within 1.5 % counts as equal; dead space must differ by 0.1 % to decide
  function betterLayout(candidate, incumbent, sheet, o = {}) {
    if (!incumbent) return true;
    if (candidate.placements.length !== incumbent.placements.length) return candidate.placements.length > incumbent.placements.length;
    // (TIGHT, Paul 14 Nov 2026: "some of the nesting is actually better on the first and second try ... then it chooses the worst one": 10K, 14K and Rose Gold
    //  are judged by the space they waste. A layout taking clearly less stock still wins (GOLDOPT); within TIGHT_STOCK of the sheet, less dead space wins)
    if (o.tight && Number.isFinite(candidate.deadPt2) && Number.isFinite(incumbent.deadPt2) && sheet?.wPt && sheet?.hPt) {
      const area = sheet.wPt * sheet.hPt, sa = stockPt2(candidate, sheet, o.reachFirst), sb = stockPt2(incumbent, sheet, o.reachFirst);
      if (Number.isFinite(sa) && Number.isFinite(sb) && Math.abs(sa - sb) > TIGHT_STOCK * area) return sa < sb;
      if (Math.abs(candidate.deadPt2 - incumbent.deadPt2) > TIGHT_DEAD * area) return candidate.deadPt2 < incumbent.deadPt2;
    }
    // (GOLDOPT, Paul 12 Nov 2026: 10K / 14K solid gold: of two complete layouts the one that uses less stock wins, the shorter strip; the grade decides only a tie)
    if (o.reachFirst) { const ra = stripFraction(candidate.placements, sheet), rb = stripFraction(incumbent.placements, sheet); if (Math.abs(ra - rb) > 1e-4) return ra < rb; }
    // A careful append is judged by the space its charms leave unusable, not by how short the strip stays (that
    // squeezed each new charm into the first gap it fitted); with equal counts it also beats a layout without a grade.
    if (Number.isFinite(candidate.fitScore) || Number.isFinite(incumbent.fitScore)) {
      if (!Number.isFinite(incumbent.fitScore)) return true;
      if (!Number.isFinite(candidate.fitScore)) return false;
      if (candidate.fitScore !== incumbent.fitScore) return candidate.fitScore > incumbent.fitScore;
    }
    const a = stripFraction(candidate.placements, sheet), b = stripFraction(incumbent.placements, sheet);
    // Strict ordering prevents epsilon ties from cycling and gradually consuming
    // an offcut as asynchronous workers report higher contact scores.
    if (a !== b) return a < b;
    // Partial Rose Gold sheets: at an equal front, less stock inside the next green line wins.
    if (Number.isFinite(candidate.envelopePt2) && Number.isFinite(incumbent.envelopePt2) && candidate.envelopePt2 !== incumbent.envelopePt2) return candidate.envelopePt2 < incumbent.envelopePt2;
    const contact = x => Number.isFinite(x.contactQuality) ? x.contactQuality : -Infinity;
    if (contact(candidate) !== contact(incumbent)) return contact(candidate) > contact(incumbent);
    const density = x => Number.isFinite(x.density) ? x.density : -Infinity;
    return density(candidate) > density(incumbent);
  }

  /** Majority-resample a fine mask to the coarse grid. */
  function majority(bits, w, h, k) {
    const W = Math.ceil(w / k), H = Math.ceil(h / k), cnt = new Uint16Array(W * H), tot = new Uint16Array(W * H);
    for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) {
      const i = ((y / k) | 0) * W + ((x / k) | 0); tot[i]++; if (bits[y * w + x]) cnt[i]++;
    }
    const out = new Uint8Array(W * H);
    for (let i = 0; i < out.length; i++) if (cnt[i] * 2 >= tot[i] && cnt[i]) out[i] = 1;
    return { bits: out, w: W, h: H };
  }

  function unpack(pm) {
    const bits = new Uint8Array(pm.w * pm.h), words = pm.variants[0];
    for (let y = 0; y < pm.h; y++) for (let x = 0; x < pm.w; x++) bits[y * pm.w + x] = (words[y * pm.words + (x >> 5)] >>> (x & 31)) & 1;
    return bits;
  }
  /** Contact against actual silhouette pixels, with distinct piece identities.
   * The one-cell ring rewards minimal remaining clearance more strongly than
   * the wider neighbourhood. Neither sheet walls nor bounding boxes add score. */
  function contactAt(v, fine, x, y) {
    if (!v.touchFine) { const r = ring(v.fine.bits, v.fine.w, v.fine.h, 1); v.touchFine = packShifted(r.bits, r.w, r.h); }
    const material = fine.material;
    if (!material) return {contact:0, close:0, neighbors:0, score:0};
    const pad = v.ringPad;
    let neighbors = 0;
    for (const part of fine.parts || []) {
      if (part.x >= x + v.fine.w + pad || part.x + part.w <= x - pad || part.y >= y + v.fine.h + pad || part.y + part.h <= y - pad) continue;
      if (part.grid.overlap(v.ringFine, x - pad - part.x, y - pad - part.y, 0)) neighbors++;
    }
    if (!neighbors) return {contact:0, close:0, neighbors:0, score:0};
    const contact = material.overlap(v.ringFine, x - pad, y - pad, 1e9) / Math.max(1,v.ringFine.cells);
    const close = material.overlap(v.touchFine, x - 1, y - 1, 1e9) / Math.max(1,v.touchFine.cells);
    return {contact, close, neighbors, score:contact + .5 * close + .05 * neighbors};
  }

  // Edge alignment supports neighbour packing at 0.35 of its contact
  // weight. Snapshot walls exclude charms; boundary contact counts only actual
  // ring pixels, so corner credit stays bounded. Strip growth outranks contact.
  const EDGE_WEIGHT = .35;
  function edgeContact(pm, walls, x, y) {
    if (!walls) return 0;
    let cells = walls.overlap(pm, x, y, 1e9);
    // Count only actual ring pixels beyond the physical stock boundary.
    // Grid.overlap's collision padding deliberately overestimates those rows.
    if (x < 0 || y < 0 || x + pm.w > walls.W || y + pm.h > walls.H) {
      const bits = pm.variants[0];
      for (let r = 0; r < pm.h; r++) {
        const outsideRow = y + r < 0 || y + r >= walls.H;
        if (!outsideRow && x >= 0 && x + pm.w <= walls.W) continue;
        for (let c = 0; c < pm.w; c++) if (outsideRow || x + c < 0 || x + c >= walls.W) cells += (bits[r * pm.words + (c >> 5)] >>> (c & 31)) & 1;
      }
    }
    return cells / Math.max(1, pm.cells);
  }
  // Shape-aware wall fit: a long side running close to a straight cut edge
  // earns more than a protruding hoop or one pointed tip touching that edge.
  // Profiles are cached per rotated mask; no extra AI requests or raster copies.
  const STRAIGHT_EDGE_WEIGHT = .15;
  function sheetBounds(grid) {
    const walls=grid.walls;if(!walls)return {left:0,top:0,right:grid.W,bottom:grid.H};
    if(walls.edgeBounds)return walls.edgeBounds;
    let left=0,top=0,right=grid.W,bottom=grid.H;
    const mx=Math.floor(grid.W/2),my=Math.floor(grid.H/2);
    while(left<right && walls.get(left,my))left++;
    while(right>left && walls.get(right-1,my))right--;
    while(top<bottom && walls.get(mx,top))top++;
    while(bottom>top && walls.get(mx,bottom-1))bottom--;
    return walls.edgeBounds={left,top,right,bottom};
  }
  function cornerPockets(grid,span) {
    const b=sheetBounds(grid),w=Math.min(span,Math.max(1,Math.ceil((b.right-b.left)/2))),h=Math.min(span,Math.max(1,Math.ceil((b.bottom-b.top)/2)));
    grid.buildSAT();
    return [[0,0],[1,0],[0,1],[1,1]].map(([right,bottom])=>{
      const x=right?b.right-w:b.left,y=bottom?b.bottom-h:b.top;
      return {right,bottom,x:right?b.right-1:b.left,y:bottom?b.bottom-1:b.top,free:w*h-grid.boxSum(x,y,x+w,y+h)};
    }).sort((a,b)=>b.free-a.free);
  }
  function straightEdgeAt(mask,grid,x,y,band) {
    const bounds=sheetBounds(grid),gaps=[x-bounds.left,y-bounds.top,bounds.right-x-mask.w,bounds.bottom-y-mask.h];
    if(gaps.every(g=>g>band || g<0))return 0;
    if(!mask.edgeProfile || mask.edgeProfile.band!==band){
      const {w,h}=mask,bits=mask.bits || unpack(mask.pm),depth=[[],[],[],[]];
      for(let row=0;row<h;row++){
        let a=0,b=w-1;while(a<w&&!bits[row*w+a])a++;while(b>=a&&!bits[row*w+b])b--;
        if(a<w){depth[0].push(a);depth[2].push(w-1-b);}
      }
      for(let col=0;col<w;col++){
        let a=0,b=h-1;while(a<h&&!bits[a*w+col])a++;while(b>=a&&!bits[b*w+col])b--;
        if(a<h){depth[1].push(a);depth[3].push(h-1-b);}
      }
      mask.edgeProfile={band,sides:depth.map(ds=>ds.reduce((n,d)=>n+Math.max(0,1-d/(band+1)),0)/Math.max(1,w,h))};
    }
    return Math.max(...gaps.map((gap,i)=>gap<0 || gap>band ? 0 : mask.edgeProfile.sides[i]*(1-gap/(band+1))));
  }
  function edgeBandCells(mask,grid,x,y,band) {
    const {left,top,right,bottom}=sheetBounds(grid);
    if(x>=left+band && y>=top+band && x+mask.w<=right-band && y+mask.h<=bottom-band)return 0;
    const bits=mask.bits || unpack(mask.pm);let cells=0;
    for(let row=0;row<mask.h;row++)for(let col=0;col<mask.w;col++){
      if(bits[row*mask.w+col] && (x+col<left+band || y+row<top+band || x+col>=right-band || y+row>=bottom-band))cells++;
    }
    return cells;
  }
  function placementAt(v, fine, x, y) {
    const adjacency = contactAt(v, fine, x, y), walls = fine.walls;
    const edge = edgeContact(v.ringFine, walls, x - v.ringPad, y - v.ringPad);
    const edgeClose = edgeContact(v.touchFine, walls, x - 1, y - 1);
    const straightEdge=straightEdgeAt(v.fine,fine,x,y,v.ringPad);
    return {...adjacency, neighborScore:adjacency.score, edge, edgeClose, straightEdge, score:adjacency.score + EDGE_WEIGHT * (edge + .5 * edgeClose) + STRAIGHT_EDGE_WEIGHT*straightEdge};
  }

  /** Candidate search for one piece across all its angles. */
  function search(p, fine, coarse, ratio, gravW, noise, random, cornerX, cornerY, strip = null, boundarySeed = false, perimeterPolicy = null, shortlists = null, metrics = null, reportMetrics = null, shortlistOnly = false) {
    const K = 28, TOL = 2;
    // Keep the original construction seed as a competing proposal. Stronger
    // edge alignment is explored on the other trials and on the retained best;
    // it must never force a lower-count layout to replace a denser one.
    const straightWeight = boundarySeed ? 0 : STRAIGHT_EDGE_WEIGHT;
    let best = null;
    const CW = coarse.W, CH = coarse.H, bounds=sheetBounds(coarse);
    const profile=p.guidance?.profiles?.[p.id];
    const partners=profile ? (fine.parts || []).map(part=>({part,weight:packingCompatibility(p.id,part.id,p.guidance)})).filter(x=>x.weight>0).sort((a,b)=>b.weight-a.weight).slice(0,4) : [];
    const pairContact=(v,x,y)=>partners.reduce((n,{part,weight})=>{
      if(part.x>=x+v.fine.w+v.ringPad || part.x+part.w<=x-v.ringPad || part.y>=y+v.fine.h+v.ringPad || part.y+part.h<=y-v.ringPad)return n;
      return Math.max(n,weight*part.grid.overlap(v.ringFine,x-v.ringPad-part.x,y-v.ringPad-part.y,1e9)/Math.max(1,v.ringFine.cells));
    },0);
    const edgeFit=(x,y,w,h)=>{
      if(!profile || profile.edgeRole==="interior")return 0;
      const dx=Math.min(x,fine.W-x-w),dy=Math.min(y,fine.H-y-h),longHorizontal=fine.W>=fine.H;
      const alongLong=longHorizontal ? dy : dx,alongShort=longHorizontal ? dx : dy;
      const gap=profile.edgeRole==="long-edge"?alongLong:profile.edgeRole==="short-edge"?alongShort:profile.edgeRole==="corner"?Math.max(dx,dy):Math.min(dx,dy);
      const parallel=profile.edgeRole==="long-edge" ? (longHorizontal ? w>=h : h>=w) : profile.edgeRole==="short-edge" ? (longHorizontal ? h>=w : w>=h) : true;
      const alignment=parallel ? 1 : Math.min(w,h)/Math.max(1,w,h);
      return profile.edgeAffinity/100*alignment/(1+Math.max(0,gap)/ratio);
    };
    const pairNear=(x,y,w,h)=>partners.reduce((n,{part,weight})=>{const dx=Math.max(0,part.x-x-w,x-part.x-part.w),dy=Math.max(0,part.y-y-h,y-part.y-part.h);return Math.max(n,weight/(1+Math.hypot(dx,dy)/ratio));},0);
    for (const [vi,v] of p.variants.entries()) {
      if(shortlistOnly && !shortlists?.[vi]?.length)continue;
      // ── coarse exhaustive scan ──
      const cands = [], edgeCands=[null,null,null,null];
      reportMetrics?.();
      const cw = v.coarse.w, ch = v.coarse.h, maskCells = v.coarse.pm.cells, boxCells = cw * ch;
      if (!v.coarse.contactRing) { const r = ring(v.coarse.bits || unpack(v.coarse.pm), cw, ch, 1); v.coarse.contactRing = packShifted(r.bits, r.w, r.h); }
      if(shortlists)cands.push(...(shortlists[vi]||[]));
      else for (let y = 0; y + ch <= CH; y++) {
        if((y&7)===0)reportMetrics?.();
        for (let x = 0; x + cw <= CW; x++) {
          if(metrics)metrics.positions++;
          // O(1) box tests first: the mask cannot fit if the box lacks free cells;
          // an empty box needs no bit test at all.
          const inner = coarse.boxSum(x, y, x + cw, y + ch);
          if (boxCells - inner < maskCells - TOL) continue;
          let ov = 0;
          if (inner > 0) { ov = coarse.overlap(v.coarse.pm, x, y, TOL); if (ov > TOL) continue; }
          const near = coarse.material?.boxSum(x - 1, y - 1, x + cw + 1, y + ch + 1);
          const contact = boundarySeed ? (coarse.boxSum(x - 1, y - 1, x + cw + 1, y + ch + 1) - inner) / (2 * (cw + ch) + 4) : near ? coarse.material.overlap(v.coarse.contactRing, x - 1, y - 1, 1e9) / Math.max(1,v.coarse.contactRing.cells) : 0;
          const gx = cornerX ? (CW - x - cw) : x, gy = cornerY ? (CH - y - ch) : y;
          const growth = strip ? Math.max(strip.end / ratio, strip.axis === "x" ? x + cw : y + ch) + (strip.envelope ? LINE_FIT_WEIGHT * envelopeGrowth(strip.envelope.coarse, lineProfile(v.coarse.bits ? v.coarse : Object.assign(v.coarse, { bits: unpack(v.coarse.pm) }), strip.envelope.axis), x, y, strip.envelope.axis) / Math.sqrt(Math.max(1, maskCells)) : 0) : 0;
          const edge = boundarySeed ? 0 : edgeContact(v.coarse.contactRing, coarse.walls, x - 1, y - 1);
          const nearWall=x<=bounds.left+1 || y<=bounds.top+1 || x+cw>=bounds.right-1 || y+ch>=bounds.bottom-1;
          const s = contact + EDGE_WEIGHT * edge + (straightWeight && nearWall ? straightWeight*straightEdgeAt(v.coarse,coarse,x,y,1) : 0) + (profile ? 1.2*pairNear(x*ratio,y*ratio,cw*ratio,ch*ratio)+.15*profile.edgeAffinity/100*edge+.25*edgeFit(x*ratio,y*ratio,cw*ratio,ch*ratio) : 0) - (strip?.weight ?? 4) * growth - gravW * ((gx + gy) / (CW + CH)) - 0.05 * ov + (noise ? noise * random() : 0);
          // Keep the best legal coarse proposal from each wall, even when
          // interior neighbours occupy every slot in the overall shortlist.
          if(!boundarySeed && nearWall){const edgeGaps=[x-bounds.left,y-bounds.top,bounds.right-x-cw,bounds.bottom-y-ch];
            for(let side=0;side<4;side++)if(edgeGaps[side]>=-1 && edgeGaps[side]<=1 && (!edgeCands[side] || s>edgeCands[side].s))edgeCands[side]={x,y,s};
          }
          if (cands.length < K) { cands.push({ x, y, s }); if (cands.length === K) cands.sort((a, b) => b.s - a.s); }
          else if (s > cands[K - 1].s) { cands[K - 1] = { x, y, s }; cands.sort((a, b) => b.s - a.s); }
        }
      }
      cands.push(...edgeCands.filter(Boolean));
      // ── fine refinement around each candidate ──
      const pm = v.fine.pm, FW = fine.W, FH = fine.H, rc = Math.max(1, v.ringFine.cells), pad = v.ringPad;
      const seen = new Set();
      const consider=(x,y)=>{
          if (x < 0 || y < 0 || x + pm.w > FW || y + pm.h > FH) return;
          const key = y * FW + x; if (seen.has(key)) return; seen.add(key);
          if(metrics)metrics.positions++;
          if (!fine.fits(pm, x, y)) return;
          if(perimeterPolicy?.minCells && edgeBandCells(v.fine,fine,x,y,perimeterPolicy.band)<perimeterPolicy.minCells)return;
          const adjacency = placementAt(v, fine, x, y), contact = adjacency.contact;
          const gx = cornerX ? (FW - x - pm.w) : x, gy = cornerY ? (FH - y - pm.h) : y;
          const growth = strip ? Math.max(strip.end, strip.axis === "x" ? x + pm.w : y + pm.h) / ratio + (strip.envelope ? LINE_FIT_WEIGHT * envelopeGrowth(strip.envelope.fine, lineProfile(v.fine, strip.envelope.axis), x, y, strip.envelope.axis) / (ratio * Math.sqrt(Math.max(1, v.cells))) : 0) : 0;
          const s = (boundarySeed ? fine.overlap(v.ringFine, x - pad, y - pad, 1e9) / rc : adjacency.score) + (profile ? 1.2*pairContact(v,x,y)+.15*profile.edgeAffinity/100*adjacency.edge+.25*edgeFit(x,y,pm.w,pm.h) : 0) - (strip?.weight ?? 4) * growth - gravW * ((gx + gy) / (FW + FH)) + (noise ? noise * random() : 0);
          if (!best || s > best.score) best = { v, x, y, score: s, contact, neighbors:adjacency.neighbors, closeContact:adjacency.close };
      };
      for (const c of cands) {
        const x0 = c.x * ratio - ratio, y0 = c.y * ratio - ratio;
        for (let y = y0; y <= y0 + 2 * ratio; y++) for (let x = x0; x <= x0 + 2 * ratio; x++) consider(x,y);
      }
      // A thin, valid edge slot can vanish entirely at coarse resolution.
      // Check every fine-grid position flush with each usable wall directly.
      // Score the ends of each legal run: these nest against its neighbours.
      // Avoid expensive contact grading at thousands of equivalent positions
      // along an empty edge; the coarse shortlist still supplies interior fits.
      const fb=sheetBounds(fine),right=fb.right-pm.w,bottom=fb.bottom-pm.h;
      if(!shortlistOnly && (!boundarySeed || !best) && right>=fb.left && bottom>=fb.top){
        const scanWall=(start,end,fixed,horizontal)=>{
          let run=-1;
          const at=t=>consider(horizontal?t:fixed,horizontal?fixed:t);
          for(let t=start;t<=end+1;t++){
            if(metrics && t<=end)metrics.positions++;
            const legal=t<=end && fine.fits(pm,horizontal?t:fixed,horizontal?fixed:t);
            if(legal && run<0)run=t;
            if(!legal && run>=0){at(run);if(t-1!==run)at(t-1);run=-1;}
          }
        };
        scanWall(fb.left,right,fb.top,true);
        if(bottom!==fb.top)scanWall(fb.left,right,bottom,true);
        scanWall(fb.top,bottom,fb.left,false);
        if(right!==fb.left)scanWall(fb.top,bottom,right,false);
      }
    }
    if (best || shortlistOnly) return best;
    // ── fallback: widen the coarse tolerance so a tight fit is never missed ──
    for (const v of p.variants) {
      const pm = v.fine.pm, FW = fine.W, FH = fine.H, cw = v.coarse.w, ch = v.coarse.h, rc = Math.max(1, v.ringFine.cells), pad = v.ringPad;
      for (let cy = 0; cy + ch <= CH; cy++) {
        if((cy&7)===0)reportMetrics?.();
        for (let cx = 0; cx + cw <= CW; cx++) {
          if(metrics)metrics.positions++;
          if (cw * ch - coarse.boxSum(cx, cy, cx + cw, cy + ch) < v.coarse.pm.cells - 6) continue;
          if (coarse.overlap(v.coarse.pm, cx, cy, 6) > 6) continue;
          for (let y = cy * ratio - ratio; y <= cy * ratio + ratio; y++) for (let x = cx * ratio - ratio; x <= cx * ratio + ratio; x++) {
            if (x < 0 || y < 0 || x + pm.w > FW || y + pm.h > FH) continue;
            if(metrics)metrics.positions++;
            if (!fine.fits(pm, x, y)) continue;
            if(perimeterPolicy?.minCells && edgeBandCells(v.fine,fine,x,y,perimeterPolicy.band)<perimeterPolicy.minCells)continue;
            const adjacency = placementAt(v, fine, x, y), contact = adjacency.contact;
            const growth = strip ? Math.max(strip.end, strip.axis === "x" ? x + pm.w : y + pm.h) / ratio + (strip.envelope ? LINE_FIT_WEIGHT * envelopeGrowth(strip.envelope.fine, lineProfile(v.fine, strip.envelope.axis), x, y, strip.envelope.axis) / (ratio * Math.sqrt(Math.max(1, v.cells))) : 0) : 0;
            const s = (boundarySeed ? fine.overlap(v.ringFine, x - pad, y - pad, 1e9) / rc : adjacency.score) + (profile ? 1.2*pairContact(v,x,y)+.15*profile.edgeAffinity/100*adjacency.edge+.25*edgeFit(x,y,pm.w,pm.h) : 0) - (strip?.weight ?? 4) * growth - gravW * ((x + y) / (FW + FH));
            if (!best || s > best.score) best = { v, x, y, score: s, contact, neighbors:adjacency.neighbors, closeContact:adjacency.close };
          }
        }
      }
    }
    return best;
  }

  /* ── independent verification ──────────────────────────────────────────
     Re-rasterises every placed silhouette (undilated) at `res` px/pt from
     the solver's own placements and checks pairwise overlap, sheet bounds
     and the minimum gaps. The browser additionally re-renders the written
     PDF (see charm-nest-pdf.js); this is the geometric half that both the
     browser and the Node fallback share.                                   */
  function verify(job, placements, res, erodeOverride, opts) {
    res = res || 6;
    const erodePx = erodeOverride != null ? erodeOverride : erosionPx(job.clearancePt, res, job.fineRes || 2);
    const FW = Math.round(job.sheet.wPt * res), FH = Math.round(job.sheet.hPt * res);
    const ids = new Int16Array(FW * FH).fill(-1);
    const byId = new Map(job.pieces.map(p => [p.id, p]));
    let overlapPx = 0, outsidePx = 0, removedPx = 0, cornerPx = 0; const cornerIds = [];
    if(job.sheet.remnant)Rose.validate(job.sheet.remnant,job.sheet.wPt,job.sheet.hPt);
    const tris = cornerTriangles(job.sheet), reach = tris.length ? Math.max(...tris.map(t => t.c)) : 0;   // (CORNERS: the charm's own outline, whole, in no corner triangle)
    const locked=new Map([...(job.protectedRose?.placements||[]),...(job.lockedPlacements||[])].map(p=>[p.id,p]));
    let protectedMoved=0;
    if(job.protectedRose)Rose.validate(job.protectedRose.profile,job.sheet.wPt,job.sheet.hPt);
    for(const p of locked.values()){const actual=placements.filter(x=>x.id===p.id);if(actual.length!==1||['cxPt','cyPt','angle'].some(k=>!Number.isFinite(actual[0][k])||Math.abs(actual[0][k]-p[k])>.001)||Math.abs((actual[0]?.scale||1)-(p.scale||1))>.00001)protectedMoved++;}
    const pairs = new Set();
    const masks = [];
    placements.forEach((pl, i) => {
      const p = byId.get(pl.id); if (!p) return;
      // (25 Oct 2026: at the size written — job.writeScale, the shrink about the centre the page applies after the nest; see shrinkUnion.
      //  Not pl.scale: that also holds a Manual Control size, which the job's piece already carries)
      const sc = p.scale / writeScaleOf(job) / (pl.fixScale > 0 && pl.fixScale < 1 ? pl.fixScale : 1);   // (and the overlap fix's own shrink, pl.fixScale: OVERLAPFIX 25 Oct 2026)
      // (MCINSTANT, 28 Oct 2026: opts.cache, Manual Control's check: the mask of one charm at one size and angle is made once, not on every check of every pose)
      const { rot0, rot } = verifyMask(p, sc, pl.angle, res, erodePx, !!(opts && opts.cache));
      const remnant=locked.has(pl.id)?job.sheet.remnant:job.protectedRose?.profile||job.sheet.remnant;
      if(remnant){
        const rx=Math.round(pl.cxPt*res-rot0.cx),ry=Math.round(pl.cyPt*res-rot0.cy);
        for(let y=0;y<rot0.h;y++)for(let x=0;x<rot0.w;x++)if(rot0.bits[y*rot0.w+x]&&Rose.intersects(remnant,(rx+x)/res,(ry+y)/res,1/res,1/res))removedPx++;
      }
      if (tris.length) {
        const rx = Math.round(pl.cxPt * res - rot0.cx), ry = Math.round(pl.cyPt * res - rot0.cy), bx0 = rx / res, by0 = ry / res, bx1 = (rx + rot0.w) / res, by1 = (ry + rot0.h) / res;
        if (tris.some(t => Math.min(Math.abs(bx0 - t.x), Math.abs(bx1 - t.x)) < reach + 1 || (bx0 <= t.x && bx1 >= t.x)) && tris.some(t => Math.min(Math.abs(by0 - t.y), Math.abs(by1 - t.y)) < reach + 1 || (by0 <= t.y && by1 >= t.y))) {
          let n = 0;
          for (let y = 0; y < rot0.h; y++) { const gy = (ry + y) / res; for (let x = 0; x < rot0.w; x++) if (rot0.bits[y * rot0.w + x] && boxInCorner(tris, (rx + x) / res, gy, (rx + x + 1) / res, gy + 1 / res, 0)) n++; }
          if (n) { cornerPx += n; cornerIds.push(pl.id); }
        }
      }
      const x0 = Math.round(pl.cxPt * res - rot.cx), y0 = Math.round(pl.cyPt * res - rot.cy);
      masks.push({ i, id: pl.id, bits: rot.bits, w: rot.w, h: rot.h, x0, y0 });
      for (let y = 0; y < rot.h; y++) for (let x = 0; x < rot.w; x++) if (rot.bits[y * rot.w + x]) {
        const gx = x0 + x, gy = y0 + y;
        if (gx < 0 || gy < 0 || gx >= FW || gy >= FH) { outsidePx++; continue; }
        const k = gy * FW + gx;
        if (ids[k] >= 0 && ids[k] !== i) { overlapPx++; pairs.add(ids[k] < i ? ids[k] + ":" + i : i + ":" + ids[k]); }
        ids[k] = i;
      }
    });
    // min gap: chamfer distance to the nearest *other* piece, sampled at the boundary (opts.noGap: not asked for, Manual Control reads only overlap and edge)
    let minGapPt = Infinity, minEdgePt = Infinity;
    const near = opts && opts.noGap ? null : nearestOther(ids, FW, FH, masks);
    for (const m of masks) {
      if (near) minGapPt = Math.min(minGapPt, near.get(m.i) / res);
      minEdgePt = Math.min(minEdgePt, m.x0 / res, m.y0 / res, (FW - m.x0 - m.w) / res, (FH - m.y0 - m.h) / res);
    }
    return {
      ok: overlapPx === 0 && outsidePx === 0 && removedPx === 0 && protectedMoved === 0 && cornerPx === 0,
      overlapPx, outsidePx, removedPx, protectedMoved, res, cornerPx, cornerIds,
      overlappingPairs: [...pairs].map(s => s.split(":").map(n => placements[+n].id)),
      minGapPt: masks.length > 1 && near ? +minGapPt.toFixed(3) : null,
      minEdgePt: masks.length ? +minEdgePt.toFixed(3) : null,
      // (OVERLAPFIX, 25 Oct 2026: each charm's checked outline in page pixels, on request: the page's overlap fix plans its nudge so that this check passes too)
      ...(opts && opts.masks ? { masks: masks.map(m => ({ id: m.id, x0: m.x0, y0: m.y0, w: m.w, h: m.h, bits: m.bits })) } : {})
    };
  }

  /* MCINSTANT (Paul, 28 Oct 2026: "every interaction with a given charm on this sheet manual mode is very slow ... I need this editor to be as responsive as Photoshop"). verify() made each
     charm's mask again on every call: resampled to 6 px/pt, turned (2 x 2 samples a pixel) and eroded by the shop's allowance (7 px: ~160 tests a pixel), 20-60 ms a charm, for every pose
     Manual Control checked. With cache, one mask per (bits, size, angle, res, erosion), kept beside the charm's own bits (dropped with them), the last 96 per charm. Same arithmetic. */
  const VMASK = new WeakMap();
  function verifyMask(p, sc, angle, res, erodePx, cache) {
    const make = () => {
      const r = resample(p.bits, p.w, p.h, sc, res), rot0 = rotateBitmap(r.bits, r.w, r.h, angle);
      return { rot0, rot: erodePx ? Object.assign(erode(rot0.bits, rot0.w, rot0.h, erodePx), { cx: rot0.cx - erodePx, cy: rot0.cy - erodePx }) : rot0 };
    };
    if (!cache || !p.bits || typeof p.bits !== "object") return make();
    let m = VMASK.get(p.bits); if (!m) VMASK.set(p.bits, m = new Map());
    const k = p.w + "x" + p.h + "|" + sc + "|" + angle + "|" + res + "|" + erodePx;
    let hit = m.get(k);
    if (!hit) { hit = make(); m.set(k, hit); if (m.size > 96) m.delete(m.keys().next().value); }
    return hit;
  }
  /** For each piece, the smallest distance from its cells to any other piece's cells. */
  function nearestOther(ids, W, H, masks) {
    const out = new Map();
    // boundary pixels per piece
    const bounds = new Map();
    for (const m of masks) {
      const pts = [];
      for (let y = 0; y < m.h; y++) for (let x = 0; x < m.w; x++) if (m.bits[y * m.w + x]) {
        const e = x === 0 || y === 0 || x === m.w - 1 || y === m.h - 1 || !m.bits[y * m.w + x - 1] || !m.bits[y * m.w + x + 1] || !m.bits[(y - 1) * m.w + x] || !m.bits[(y + 1) * m.w + x];
        if (e) pts.push(m.x0 + x, m.y0 + y);
      }
      bounds.set(m.i, pts);
    }
    for (const m of masks) {
      const mine = bounds.get(m.i); let bestD2 = Infinity;
      for (const o of masks) {
        if (o.i === m.i) continue;
        // quick box reject beyond the current best
        const gap = boxGap(m, o); if (gap * gap > bestD2) continue;
        const theirs = bounds.get(o.i);
        for (let a = 0; a < mine.length; a += 2) for (let b = 0; b < theirs.length; b += 2) {
          const dx = mine[a] - theirs[b], dy = mine[a + 1] - theirs[b + 1], d2 = dx * dx + dy * dy;
          if (d2 < bestD2) bestD2 = d2;
        }
      }
      out.set(m.i, Math.sqrt(bestD2));
    }
    return out;
  }
  function boxGap(a, b) {
    const dx = Math.max(0, Math.max(a.x0, b.x0) - Math.min(a.x0 + a.w, b.x0 + b.w));
    const dy = Math.max(0, Math.max(a.y0, b.y0) - Math.min(a.y0 + a.h, b.y0 + b.h));
    return Math.sqrt(dx * dx + dy * dy);
  }

  function now() { return (typeof performance !== "undefined" && performance.now) ? performance.now() : Date.now(); }

  /* ── tools for the AI placer: exact collision grid + one mask per (piece, angle) ── */
  function makeSheetGrid(sheet, clearancePt, fineRes) {
    fineRes = fineRes || 2;
    const FW = Math.round(sheet.wPt * fineRes), FH = Math.round(sheet.hPt * fineRes);
    const insetPt = sheet.insetPt == null ? 1.5 : +sheet.insetPt;
    const halfGap = clearancePt >= 0 ? Math.ceil(clearancePt / 2 * fineRes) : 0;
    const erodeFine = clearancePt < 0 ? Math.round(-clearancePt / 2 * fineRes) : 0;
    const wall = Math.round(insetPt * fineRes) + halfGap;
    const g = new Grid(FW, FH);
    for (let y = 0; y < FH; y++) for (let x = 0; x < FW; x++) { if (x < wall || y < wall || x >= FW - wall || y >= FH - wall) g.set(x, y); else g.free[y * FW + x] = 1; }
    if(sheet.remnant){const pad=Math.max(insetPt,halfGap/fineRes);Rose.stamp(g,sheet.remnant,fineRes,pad);g.remnant=remnantFront(sheet.remnant,fineRes,outlinePad(pad,erodeFine,fineRes),FW,FH);}
    { const tris = cornerTriangles(sheet); stampCorners(g, tris, fineRes, cornerPadPt(halfGap, fineRes)); g.corners = gridCorners(tris, fineRes); }   // (CORNERS)
    stampFixed(g,sheet.fixedPieces,clearancePt,fineRes);
    g.buildSAT(); g.fineRes = fineRes; g.usableCells = g.freeCells();
    return g;
  }
  function stampFixed(grid,entries,clearancePt,res){
    for(const {piece,placement:p} of entries||[]){
      const v=prepareVariant(piece,p.angle,clearancePt,res);
      if(v)grid.stamp(v.fine.bits,v.fine.w,v.fine.h,Math.round(p.cxPt*res-v.solid.cx),Math.round(p.cyPt*res-v.solid.cy));
    }
  }
  function prepareVariant(piece, angle, clearancePt, fineRes) {
    fineRes = fineRes || 2;
    const halfGap = clearancePt >= 0 ? Math.ceil(clearancePt / 2 * fineRes) : 0;
    const erodeFine = clearancePt < 0 ? Math.round(-clearancePt / 2 * fineRes) : 0;
    const fine = resample(piece.bits, piece.w, piece.h, piece.scale, fineRes);
    const rot = rotateBitmap(fine.bits, fine.w, fine.h, ((angle % 360) + 360) % 360);
    if (!rot.w) return null;
    const dil = erodeFine ? erode(rot.bits, rot.w, rot.h, erodeFine) : dilate(rot.bits, rot.w, rot.h, halfGap);
    if (!dil.w || !areaOf(dil.bits)) return null;
    return { angle, fine: { bits: dil.bits, w: dil.w, h: dil.h, pm: fineMask(dil, rot, erodeFine) }, solid: { w: rot.w, h: rot.h, cx: rot.cx + halfGap - erodeFine, cy: rot.cy + halfGap - erodeFine }, cells: areaOf(rot.bits) };
  }
  /** Try a requested centre (pt, y-down); if it collides, slide to the nearest legal spot within snapPt. */
  function tryPlace(grid, v, cxPt, cyPt, snapPt) {
    const res = grid.fineRes;
    const x0 = Math.round(cxPt * res - v.solid.cx), y0 = Math.round(cyPt * res - v.solid.cy);
    if (grid.fits(v.fine.pm, x0, y0)) return { ok: true, x: x0, y: y0, snapped: 0 };
    const R = Math.round((snapPt || 0) * res);
    let best = null;
    for (let r = 1; r <= R; r++) {                       // rings outward: nearest legal spot wins
      for (let dy = -r; dy <= r; dy++) for (let dx = -r; dx <= r; dx++) {
        if (Math.max(Math.abs(dx), Math.abs(dy)) !== r) continue;
        const d = dx * dx + dy * dy; if (best && d >= best.d) continue;
        if (grid.fits(v.fine.pm, x0 + dx, y0 + dy)) best = { x: x0 + dx, y: y0 + dy, d };
      }
      if (best) break;
    }
    if (best) return { ok: true, x: best.x, y: best.y, snapped: Math.sqrt(best.d) / res };
    // why it failed: off the sheet, or how many cells collide at the requested spot
    const off = x0 < 0 || y0 < 0 || x0 + v.fine.w > grid.W || y0 + v.fine.h > grid.H;
    const overlap = off ? null : grid.overlap(v.fine.pm, x0, y0, 1e9);
    return { ok: false, x: x0, y: y0, off, overlapPt2: overlap == null ? null : overlap / (res * res) };
  }
  function stampVariant(grid, v, x, y) { grid.stamp(v.fine.bits, v.fine.w, v.fine.h, x, y); grid.buildSAT(); }
  /** Coarse copy of a fine grid (any occupied fine cell → occupied coarse cell). */
  function coarseFromFine(fine, ratio) {
    const CW = Math.ceil(fine.W / ratio), CH = Math.ceil(fine.H / ratio), g = new Grid(CW, CH);
    for (let y = 0; y < fine.H; y++) for (let x = 0; x < fine.W; x++) { if (fine.get(x, y)) g.set(Math.floor(x / ratio), Math.floor(y / ratio)); }
    for (let y = 0; y < CH; y++) for (let x = 0; x < CW; x++) if (!g.get(x, y)) g.free[y * CW + x] = 1;
    g.buildSAT(); return g;
  }
  /** Measurement for the AI placer: the tightest legal spot for a piece at each angle, best first.
   *  One exhaustive evaluation of the current sheet per angle — a ruler, not a trial. */
  function bestSpots(fine, variantsByAngle, K, opts) {
    opts = opts || {}; const ratio = opts.ratio || 4, res = fine.fineRes;
    const coarse = coarseFromFine(fine, ratio);
    const out = [];
    for (const v of variantsByAngle) {
      if (!v) continue;
      const ringR = Math.max(2, Math.round(2 * res));
      const rg = ring(v.fine.bits, v.fine.w, v.fine.h, ringR);
      const co = majority(v.fine.bits, v.fine.w, v.fine.h, ratio);
      const pv = { angle: v.angle, fine: v.fine, solid: v.solid, ringFine: packShifted(rg.bits, rg.w, rg.h), ringPad: ringR, coarse: { pm: packShifted(co.bits, co.w, co.h), w: co.w, h: co.h } };
      const pos = search({ variants: [pv] }, fine, coarse, ratio, 0.35, 0, () => 0.5, 0, 0);
      if (pos) out.push({ angle: v.angle, x: pos.x, y: pos.y, cxPt: (pos.x + v.solid.cx) / res, cyPt: (pos.y + v.solid.cy) / res, contact: pos.contact || 0 });
    }
    out.sort((a, b) => b.contact - a.contact);
    return out.slice(0, K || 3);
  }
  /** Within snapPt of the requested centre, the legal spot with the most contact (tight, and close to what was asked). */
  function tryPlaceTight(grid, v, cxPt, cyPt, snapPt) {
    const res = grid.fineRes;
    const x0 = Math.round(cxPt * res - v.solid.cx), y0 = Math.round(cyPt * res - v.solid.cy);
    const R = Math.round((snapPt || 0) * res);
    const ringR = Math.max(2, Math.round(2 * res));
    if (!v._ring) { const rg = ring(v.fine.bits, v.fine.w, v.fine.h, ringR); v._ring = packShifted(rg.bits, rg.w, rg.h); }
    const rc = Math.max(1, v._ring.cells);
    let best = null;
    for (let dy = -R; dy <= R; dy++) for (let dx = -R; dx <= R; dx++) {
      const d2 = dx * dx + dy * dy; if (d2 > R * R) continue;
      const x = x0 + dx, y = y0 + dy;
      if (!grid.fits(v.fine.pm, x, y)) continue;
      const contact = grid.overlap(v._ring, x - ringR, y - ringR, 1e9) / rc;
      const score = contact - 0.15 * Math.sqrt(d2) / Math.max(1, R);
      if (!best || score > best.score) best = { x, y, score, contact, d: Math.sqrt(d2) };
    }
    if (best) return { ok: true, x: best.x, y: best.y, snapped: best.d / res, contact: best.contact };
    const off = x0 < 0 || y0 < 0 || x0 + v.fine.w > grid.W || y0 + v.fine.h > grid.H;
    const overlap = off ? null : grid.overlap(v.fine.pm, x0, y0, 1e9);
    return { ok: false, x: x0, y: y0, off, overlapPt2: overlap == null ? null : overlap / (res * res) };
  }
  const solverAPI = { CORNER_DEFAULT_PT, cornerLegPt, cornerTriangles, boxInCorner, sliverCells, SLIVER_MM, FIT_WEIGHTS, AROUND_MM, search, solve, publicLayout, bestResult, normalizePackingPlan, shapeKey, packingCompatibility, guidedOrderScore, verify, withWriteShrink, shrinkUnion, contactAt, placementAt, straightEdgeAt, edgeBandCells, sheetBounds, cornerPockets, betterLayout, stripFraction, deadSpacePt2, erosionPx, rotateBitmap, dilate, erode, ring, resample, packShifted, Grid, rng, popcount32, makeSheetGrid, prepareVariant, tryPlace, tryPlaceTight, stampVariant, bestSpots, coarseFromFine, PROBES, SMALL_PROBES, probeVariants, smallProbeVariants, bitsFromBase64, pairFields, linkGroups, pairingOf, laidOutline, MATE_CAP_MM };
  return solverAPI;
});
