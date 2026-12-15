/*  charm-nest-pdf.js — everything that touches the PDF side of a charm sheet.
 *  ═══════════════════════════════════════════════════════════════════════
 *  Browser only. Depends on the vendored pdf-lib (window.PDFLib) for
 *  reading and writing, and on pdf.js (window.pdfjsLib) for the independent
 *  render-based verification of the written file.
 *
 *    parseSource(bytes, name)      → { pageW, pageH, mediaBox, segments, … }
 *    groupCharms(parsed, opts)     → { charms, frame, orphans }
 *    buildSilhouettes(parsed, charms, scale) → fills in bits/area/hash/thumb
 *    buildSheet(spec)              → { bytes, labelledBytes, report }
 *    buildSingleCharm(charm)       → bytes (one charm, alone, own artboard)
 *    verifyRendered(bytes, spec)   → render each optional-content layer alone
 *
 *  ONE PARSER, ONE INDEX SPACE. The same tokenizer that finds the charm
 *  geometry also records every top-level drawing segment's byte range in the
 *  page content, so the writer blanks non-member segments byte-for-byte —
 *  construction operators included — and there is nothing to keep aligned
 *  between two different readers. Form XObjects are one segment each at the
 *  top level (so their `Do` is kept or blanked as a unit) and are also walked
 *  for geometry, so an outline living inside one is still found.
 *  ═══════════════════════════════════════════════════════════════════════ */
(function (root) {
  "use strict";

  /* ═══ 1 · content-stream lexer ═════════════════════════════════════════ */
  const WS = new Set([0x00, 0x09, 0x0A, 0x0C, 0x0D, 0x20]);
  const DELIM = new Set("()<>[]{}/%".split("").map(c => c.charCodeAt(0)));
  const isRegular = c => !WS.has(c) && !DELIM.has(c);

  /** Tokenise a content stream (Uint8Array) into instructions {op, args, start, end}. */
  function lex(bytes) {
    const n = bytes.length, out = [];
    let i = 0, operands = [], opStart = -1;
    const num = (s) => { const v = parseFloat(s); return Number.isFinite(v) ? v : 0; };
    function skipWs() { while (i < n && WS.has(bytes[i])) i++; }
    function readName() { let s = ""; i++; while (i < n && isRegular(bytes[i])) s += String.fromCharCode(bytes[i++]); return s.replace(/#([0-9A-Fa-f]{2})/g, (_, h) => String.fromCharCode(parseInt(h, 16))); }
    function readString() { // (…) with nesting; escapes decoded, so the result is the string's bytes as latin1 chars
      let depth = 0, s = "";
      const ESC = { n: 10, r: 13, t: 9, b: 8, f: 12, "(": 40, ")": 41, "\\": 92 };
      for (; i < n; i++) {
        const c = bytes[i];
        if (c === 0x5C) {
          i++; const e = bytes[i];
          if (e === 0x0A || e === 0x0D) { if (e === 0x0D && bytes[i + 1] === 0x0A) i++; continue; }   // line continuation
          if (e >= 0x30 && e <= 0x37) { let oct = ""; let k = 0; while (k < 3 && bytes[i] >= 0x30 && bytes[i] <= 0x37) { oct += String.fromCharCode(bytes[i]); i++; k++; } i--; s += String.fromCharCode(parseInt(oct, 8) & 255); continue; }
          const ch = String.fromCharCode(e || 0); s += String.fromCharCode(ESC[ch] != null ? ESC[ch] : (e || 0)); continue;
        }
        if (c === 0x28) { depth++; if (depth === 1) continue; }
        if (c === 0x29) { depth--; if (depth === 0) { i++; break; } }
        s += String.fromCharCode(c);
      }
      return s;
    }
    function readHex() { // <…> → the string's bytes as latin1 chars (same shape as a literal string)
      let h = ""; i++; while (i < n && bytes[i] !== 0x3E) { const c = bytes[i++]; if (!WS.has(c)) h += String.fromCharCode(c); } i++;
      if (h.length % 2) h += "0";
      let s = ""; for (let k = 0; k < h.length; k += 2) { const v = parseInt(h.slice(k, k + 2), 16); s += String.fromCharCode(Number.isFinite(v) ? v : 0); }
      return s;
    }
    function readObject() { // returns a JS value for one operand
      skipWs(); if (i >= n) return undefined;
      const c = bytes[i];
      if (c === 0x2F) return { name: readName() };
      if (c === 0x28) return { str: readString() };
      if (c === 0x3C) { if (bytes[i + 1] === 0x3C) { i += 2; const d = {}; for (;;) { skipWs(); if (bytes[i] === 0x3E && bytes[i + 1] === 0x3E) { i += 2; break; } if (i >= n) break; const k = readObject(); const v = readObject(); if (k && k.name != null) d[k.name] = v; } return { dict: d }; } return { str: readHex() }; }
      if (c === 0x5B) { i++; const a = []; for (;;) { skipWs(); if (bytes[i] === 0x5D) { i++; break; } if (i >= n) break; a.push(readObject()); } return { arr: a }; }
      if (c === 0x25) { while (i < n && bytes[i] !== 0x0A && bytes[i] !== 0x0D) i++; return readObject(); }
      if ((c >= 0x30 && c <= 0x39) || c === 0x2B || c === 0x2D || c === 0x2E) { let s = ""; while (i < n && isRegular(bytes[i])) s += String.fromCharCode(bytes[i++]); return num(s); }
      // operator
      let s = ""; while (i < n && isRegular(bytes[i])) s += String.fromCharCode(bytes[i++]);
      if (s === "true") return true; if (s === "false") return false; if (s === "null") return null;
      return { op: s || String.fromCharCode(bytes[i++]) };
    }
    while (i < n) {
      skipWs(); if (i >= n) break;
      const start = i;
      const v = readObject();
      if (v === undefined) break;
      if (v && typeof v === "object" && v.op !== undefined) {
        let op = v.op, end = i;
        if (op === "BI") { // inline image: BI … ID <data> EI
          let j = i; // find ID
          for (; j < n - 1; j++) if (bytes[j] === 0x49 && bytes[j + 1] === 0x44 && WS.has(bytes[j + 2] || 0x20) && (j === 0 || !isRegular(bytes[j - 1]))) { j += 3; break; }
          for (; j < n - 1; j++) if (WS.has(bytes[j - 1] || 0x20) && bytes[j] === 0x45 && bytes[j + 1] === 0x49 && (j + 2 >= n || WS.has(bytes[j + 2]))) { j += 2; break; }
          i = end = j;
        }
        out.push({ op, args: operands, start: opStart >= 0 ? opStart : start, end });
        operands = []; opStart = -1;
      } else {
        if (opStart < 0) opStart = start;
        operands.push(v);
      }
    }
    return out;
  }

  /* ═══ 2 · interpreter → drawing segments ═══════════════════════════════ */
  const mul = (m, k) => [ // m × k  (apply m first, then k)
    m[0] * k[0] + m[1] * k[2], m[0] * k[1] + m[1] * k[3],
    m[2] * k[0] + m[3] * k[2], m[2] * k[1] + m[3] * k[3],
    m[4] * k[0] + m[5] * k[2] + k[4], m[4] * k[1] + m[5] * k[3] + k[5]];
  const ap = (m, x, y) => [m[0] * x + m[2] * y + m[4], m[1] * x + m[3] * y + m[5]];
  const scaleOf = m => Math.sqrt(Math.abs(m[0] * m[3] - m[1] * m[2])) || 1;
  const cmyk = (c, m, y, k) => [(1 - c) * (1 - k), (1 - m) * (1 - k), (1 - y) * (1 - k)];
  const lum = c => c ? (0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2]) : 0;
  /** TRUESIZE 2: the box of what is drawn, on the curves themselves (each cubic's turning points, never its control points), as the Charm Editor measures W and H. members: segs with
   *  subpaths [["m", p] | ["l", p] | ["c", c1, c2, p] | ["h"]]; one with no subpaths (words) counts by its own box. → [x0, y0, x1, y1] | null */
  const trueBoxOf = members => {
    let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
    const add = (x, y) => { if (x < x0) x0 = x; if (x > x1) x1 = x; if (y < y0) y0 = y; if (y > y1) y1 = y; };
    const bez = (a, b, c, d, t) => { const u = 1 - t; return u * u * u * a + 3 * u * u * t * b + 3 * u * t * t * c + t * t * t * d; };
    const turns = (a, b, c, d, f) => { const d0 = b - a, d1 = c - b, d2 = d - c, A = d0 - 2 * d1 + d2, B = 2 * (d1 - d0), C = d0;
      if (Math.abs(A) < 1e-12) { if (Math.abs(B) > 1e-12) { const t = -C / B; if (t > 0 && t < 1) f(t); } return; }
      const D = B * B - 4 * A * C; if (D < 0) return; const q = Math.sqrt(D); for (const t of [(-B + q) / (2 * A), (-B - q) / (2 * A)]) if (t > 0 && t < 1) f(t); };
    for (const m of members || []) {
      const sps = m && Array.isArray(m.subpaths) ? m.subpaths : null;
      if (!sps || !sps.length) { if (m && m.bbox) { add(m.bbox[0], m.bbox[1]); add(m.bbox[2], m.bbox[3]); } continue; }
      for (const sub of sps) {
        let cur = null, start = null;
        for (const op of sub || []) {
          const k = op && op[0];
          if (k === "m" || k === "l") { add(op[1][0], op[1][1]); cur = op[1]; if (k === "m") start = op[1]; }
          else if (k === "c") {
            const p1 = op[1], p2 = op[2], p3 = op[3]; add(p3[0], p3[1]);
            if (cur) { const a = cur, at = t => add(bez(a[0], p1[0], p2[0], p3[0], t), bez(a[1], p1[1], p2[1], p3[1], t)); turns(a[0], p1[0], p2[0], p3[0], at); turns(a[1], p1[1], p2[1], p3[1], at); }
            else { add(p1[0], p1[1]); add(p2[0], p2[1]); }
            cur = p3;
          } else if (k === "h") cur = start;
        }
      }
    }
    return x0 <= x1 ? [x0, y0, x1, y1] : null;
  };
  const bboxOf = pts => { let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity; for (const p of pts) { if (p[0] < x0) x0 = p[0]; if (p[0] > x1) x1 = p[0]; if (p[1] < y0) y0 = p[1]; if (p[1] > y1) y1 = p[1]; } return pts.length ? [x0, y0, x1, y1] : null; };
  const bbUnion = (a, b) => !a ? b : !b ? a : [Math.min(a[0], b[0]), Math.min(a[1], b[1]), Math.max(a[2], b[2]), Math.max(a[3], b[3])];
  const bbArea = b => b ? Math.max(0, b[2] - b[0]) * Math.max(0, b[3] - b[1]) : 0;
  const bbInter = (a, b) => { const r = [Math.max(a[0], b[0]), Math.max(a[1], b[1]), Math.min(a[2], b[2]), Math.min(a[3], b[3])]; return r[2] > r[0] && r[3] > r[1] ? r : null; };

  /** Operators that change the graphics state a later object paints with (colour, line style, extended state). */
  const STATE_OPS = new Set(["g", "G", "rg", "RG", "k", "K", "cs", "CS", "sc", "scn", "SC", "SCN", "w", "J", "j", "M", "d", "ri", "i", "gs"]);
  function colorFrom(args, space, spaces) {
    const nums = args.filter(a => typeof a === "number");
    if (args.some(a => a && a.name)) return [0.5, 0.5, 0.5];      // pattern → unknown mid-grey
    const sp = spaces[space] || space;
    if (typeof sp === "string" && /^Separation|^DeviceN/.test(sp)) return nums.length ? [1 - nums[0], 1 - nums[0], 1 - nums[0]] : [0, 0, 0];
    if (nums.length === 1) return [nums[0], nums[0], nums[0]];
    if (nums.length === 3) return nums.slice(0, 3);
    if (nums.length >= 4) return cmyk(nums[0], nums[1], nums[2], nums[3]);
    return [0, 0, 0];
  }

  /**
   * Walk one content stream. `resolve` looks up resources through pdf-lib.
   * Top-level segments get byte ranges; nested (form XObject) paths are
   * returned in `inner` with `parent` = the index of their Do segment.
   */
  function interpret(bytes, resolve, ctm0, depth, spacesIn, layersIn, fontsIn, clipsIn) {
    const ins = lex(bytes);
    const segs = [], inner = [];
    const fonts = fontsIn || {}; let fontName = null, textRaw = "", textStrs = [];
    const layerNames = layersIn || {}; const mc = [];   // marked-content stack: the innermost /OC layer name applies to every segment
    const curLayer = () => { for (let k = mc.length - 1; k >= 0; k--) if (mc[k]) return mc[k]; return null; };
    // Remember the editor's /aeL resource independently of the displayed layer.
    // The source master can itself contain ENGRAVE paths on this very charm.
    let editorDepth = 0;
    const push = (list, seg) => { seg.layer = curLayer(); if (editorDepth && seg.kind === "path") seg.editorArt = true; list.push(seg); };
    let ctm = ctm0.slice(), stack = [];
    let fill = [0, 0, 0], stroke = [0, 0, 0], lw = 1, fillSpace = "DeviceGray", strokeSpace = "DeviceGray";
    const spaces = spacesIn || {};
    let path = null, pathStart = -1, pendingClip = false, clipBox = null;
    // CLIPS (Paul, 11 Nov 2026: "Export stopped: This artwork uses a clipping mask"). The clipping paths in force, outermost first, each { subpaths, rule }: saved and
    // restored with q / Q and handed into a form, so every path, text and image segment says what hides part of it (seg.clips, absent when nothing does). The export
    // cuts the art to them (charm-nest-export.js leaves); nothing else reads them.
    let clips = clipsIn || [], clipRule = "nonzero";
    let inText = false, textStart = -1, tm = null, tlm = null, fontSize = 1, textPts = [], textChars = 0;
    let fsS = 1; const tst = { tc: 0, tw: 0, tz: 1, ts: 0, tr: 0 };   // (the text state a drawn glyph needs: signed size, character and word spacing, horizontal scale, rise, render mode; section 3c)
    let textPieces = [], piece = null;
    // Graphics-state operators written INSIDE a segment's own byte range (Illustrator opens a layer with a text run that
    // carries `/CS0 cs 0 0 1 scn` for every object after it). The writer blanks that range for every charm that does not
    // own the segment, so the ranges are recorded on the segment and written back (see isolate): without them the
    // layer's colour is lost and a blue hatching fill is read back as the default black.
    let held = [];
    const startPath = (i) => { if (!path) { path = { sub: [], cur: null, start: null, pts: [] }; pathStart = ins[i].start; } };
    const addPt = (p) => path.pts.push(p);
    for (let i = 0; i < ins.length; i++) {
      const { op, args } = ins[i];
      if ((inText || path) && STATE_OPS.has(op)) held.push(ins[i].start, ins[i].end);
      switch (op) {
        case "q": stack.push({ ctm: ctm.slice(), fill, stroke, lw, fillSpace, strokeSpace, clipBox, clips, txt: Object.assign({}, tst) }); break;
        case "Q": { const s = stack.pop(); if (s) { ctm = s.ctm; fill = s.fill; stroke = s.stroke; lw = s.lw; fillSpace = s.fillSpace; strokeSpace = s.strokeSpace; clipBox = s.clipBox; clips = s.clips || []; if (s.txt) Object.assign(tst, s.txt); } break; }
        case "Tc": tst.tc = +args[0] || 0; break;
        case "Tw": tst.tw = +args[0] || 0; break;
        case "Tz": tst.tz = (+args[0] || 100) / 100; break;
        case "Ts": tst.ts = +args[0] || 0; break;
        case "Tr": tst.tr = +args[0] || 0; break;
        case "cm": if (args.length >= 6) ctm = mul(args.slice(0, 6).map(Number), ctm); break;
        case "w": lw = +args[0] || 0; break;
        case "g": fill = [+args[0], +args[0], +args[0]]; break;
        case "G": stroke = [+args[0], +args[0], +args[0]]; break;
        case "rg": fill = args.slice(0, 3).map(Number); break;
        case "RG": stroke = args.slice(0, 3).map(Number); break;
        case "k": fill = cmyk(...args.slice(0, 4).map(Number)); break;
        case "K": stroke = cmyk(...args.slice(0, 4).map(Number)); break;
        case "cs": fillSpace = args[0] && args[0].name || "DeviceGray"; break;
        case "CS": strokeSpace = args[0] && args[0].name || "DeviceGray"; break;
        case "sc": case "scn": fill = colorFrom(args, fillSpace, spaces); break;
        case "SC": case "SCN": stroke = colorFrom(args, strokeSpace, spaces); break;
        // ── path construction ──
        case "m": { startPath(i); const p = ap(ctm, +args[0], +args[1]); path.cur = { segs: [["m", p]], first: p, last: p, closed: false }; path.sub.push(path.cur); addPt(p); break; }
        case "l": { startPath(i); if (!path.cur) { const p0 = ap(ctm, +args[0], +args[1]); path.cur = { segs: [["m", p0]], first: p0, last: p0, closed: false }; path.sub.push(path.cur); } const p = ap(ctm, +args[0], +args[1]); path.cur.segs.push(["l", p]); path.cur.last = p; addPt(p); break; }
        case "c": case "v": case "y": {
          startPath(i); if (!path.cur) break;
          let c1, c2, p;
          if (op === "c") { c1 = ap(ctm, +args[0], +args[1]); c2 = ap(ctm, +args[2], +args[3]); p = ap(ctm, +args[4], +args[5]); }
          else if (op === "v") { c1 = path.cur.last; c2 = ap(ctm, +args[0], +args[1]); p = ap(ctm, +args[2], +args[3]); }
          else { c1 = ap(ctm, +args[0], +args[1]); p = ap(ctm, +args[2], +args[3]); c2 = p; }
          path.cur.segs.push(["c", c1, c2, p]); path.cur.last = p; addPt(c1); addPt(c2); addPt(p); break;
        }
        case "h": if (path && path.cur) { path.cur.closed = true; path.cur.segs.push(["h"]); path.cur.last = path.cur.first; } break;
        case "re": {
          startPath(i); const [x, y, w, h] = args.slice(0, 4).map(Number);
          const a = ap(ctm, x, y), b = ap(ctm, x + w, y), c = ap(ctm, x + w, y + h), d = ap(ctm, x, y + h);
          path.cur = { segs: [["m", a], ["l", b], ["l", c], ["l", d], ["h"]], first: a, last: a, closed: true, rect: true };
          path.sub.push(path.cur); addPt(a); addPt(b); addPt(c); addPt(d); break;
        }
        case "BDC": { const tag = args[0] && args[0].name, pr = args[1]; const key = pr && pr.name;
          if (!editorDepth && tag === "OC" && /^aeL\d+$/.test(key)) editorDepth = mc.length + 1;
          mc.push(tag === "OC" && key ? (layerNames[key] || key) : (pr && pr.dict && pr.dict.Title ? String(pr.dict.Title.str || pr.dict.Title) : null)); break; }
        case "BMC":
          if (!editorDepth && args[0]?.name === "BritesEditorArt") editorDepth = mc.length + 1;
          mc.push(null); break;
        case "EMC": if (mc.length === editorDepth) editorDepth = 0; mc.pop(); break;
        case "W": case "W*": pendingClip = true; clipRule = op === "W*" ? "evenodd" : "nonzero"; break;
        // ── painting ──
        case "S": case "s": case "f": case "F": case "f*": case "B": case "B*": case "b": case "b*": case "n": {
          if (!path) { pendingClip = false; break; }
          const closes = op === "s" || op === "b" || op === "b*";
          if (closes && path.cur) { path.cur.closed = true; path.cur.segs.push(["h"]); }
          const doStroke = /S|s|B|b/.test(op), doFill = /f|F|B|b/.test(op);
          const bbox = bboxOf(path.pts);
          const allClosed = path.sub.length > 0 && path.sub.every(s => s.closed || (s.first && s.last && Math.hypot(s.first[0] - s.last[0], s.first[1] - s.last[1]) < 0.05));
          const seg = {
            kind: pendingClip && op === "n" ? "clip" : (op === "n" ? "noop" : "path"),
            start: pathStart, end: ins[i].end, paintOp: op,
            stroke: doStroke, fill: doFill, strokeRGB: stroke.slice(), fillRGB: fill.slice(), lwPt: lw * scaleOf(ctm),
            closed: allClosed, subpaths: path.sub.map(s => s.segs), bbox, depth, ctm: ctm.slice()   // (ctm: where a replacement written in this segment's place must undo the page's matrix)
          };
          if (held.length) seg.held = held;
          held = [];
          if (clips.length && seg.kind === "path") seg.clips = clips;   // (the clip this op sets applies to what is painted after it)
          if (pendingClip) { clipBox = bbox; clips = clips.concat([{ subpaths: seg.subpaths, rule: clipRule }]); }
          if (seg.kind === "clip") { seg.clipBox = bbox; }
          push(depth === 0 ? segs : inner, seg);
          path = null; pathStart = -1; pendingClip = false; break;
        }
        // ── text ──
        case "BT": inText = true; held = []; textStart = ins[i].start; tm = [1, 0, 0, 1, 0, 0]; tlm = tm; textPts = []; textChars = 0; textRaw = ""; textStrs = []; textPieces = []; piece = null; break;
        case "Tf": fontSize = Math.abs(+args[1]) || 1; fsS = +args[1] || 1; fontName = args[0] && args[0].name || null; break;
        case "Tm": if (args.length >= 6) { tm = args.slice(0, 6).map(Number); tlm = tm; } piece = null; break;
        case "Td": case "TD": tlm = mul([1, 0, 0, 1, +args[0], +args[1]], tlm); tm = tlm; piece = null; break;
        case "T*": tlm = mul([1, 0, 0, 1, 0, -fontSize * 1.2], tlm); tm = tlm; piece = null; break;
        case "Tj": case "TJ": case "'": case "\"": {
          const str = op === "TJ" ? (args[0] && args[0].arr || []).filter(a => a && a.str != null).map(a => a.str).join("") : (args[args.length - 1] && args[args.length - 1].str) || "";
          const font = fontName && fonts[fontName];
          // a TJ array that moves the pen 200/1000 em or more to the left between two strings is a word space written as a gap ([(Hello) -400 (World_1)] TJ is "Hello World_1", never "HelloWorld_1"):
          // each stretch is decoded on its own and the words are joined with a space (kerning is a few tens of thousandths and never reaches it)
          let words = null;
          if (op === "TJ") { const parts = [""]; for (const a of (args[0] && args[0].arr || [])) { if (a && a.str != null) parts[parts.length - 1] += a.str; else if (typeof a === "number" && a <= -200 && parts[parts.length - 1] !== "") parts.push(""); } const keep = parts.filter(x => x !== ""); if (keep.length > 1) words = keep; }
          const dec = font ? (words ? (() => { const ds = words.map(w => font.decode(w)); return { text: ds.map(d => d.text).join(" "), ok: ds.every(d => d.ok) }; })() : font.decode(str)) : null;   // { text, ok } or null when the font is unknown
          const glyphs = font && !font.simple ? Math.ceil(str.length / 2) : str.length;
          const wEm = font && font.widthOf ? font.widthOf(str) : glyphs * 0.55;   // advance in em, from /Widths when the font has them
          const m = mul(tm, ctm);
          const p0 = ap(m, 0, 0), p1 = ap(m, Math.max(0.55, wEm) * fontSize, fontSize), pDesc = ap(m, 0, -0.22 * fontSize);
          textPts.push(p0, p1, pDesc); textChars += glyphs;
          textRaw += str; textStrs.push(dec ? dec : { text: null, ok: false });
          // every newly positioned string is its own piece: Illustrator writes a whole sheet of labels in one BT…ET block
          if (op === "'" || op === "\"") piece = null;
          if (!piece) { piece = { pts: [], chars: 0, raw: "", strs: [], font: fontName }; textPieces.push(piece); }
          piece.pts.push(p0, p1, pDesc); piece.chars += glyphs; piece.raw += str; piece.strs.push(dec ? dec : { text: null, ok: false });
          // a big glyph of an embedded font is kept with the matrix it was drawn under, so section 3c can draw it as an outline when it turns out to be the design
          if (font && (op === "Tj" || op === "TJ") && scaleOf(m) * fontSize >= LIVE_PRE_MIN_PT) { const gl = shownGlyphs(font, op, args, tm, ctm, fsS, tst, fill); if (gl.length) GLYPH_RUNS.set(piece, (GLYPH_RUNS.get(piece) || []).concat(gl)); }
          if (op === "'" || op === "\"") { tlm = mul([1, 0, 0, 1, 0, -fontSize * 1.2], tlm); tm = tlm; piece = null; }
          tm = mul([1, 0, 0, 1, wEm * fontSize, 0], tm); break;
        }
        case "ET": {
          if (inText) {
            const bbox = bboxOf(textPts);
            const decoded = textStrs.every(t => t && t.ok) ? textStrs.map(t => t.text).join("") : null;
            const pieces = textPieces.length > 1 ? textPieces.map(p => { const d = p.strs.every(t => t && t.ok) ? p.strs.map(t => t.text).join("") : null; return { bbox: bboxOf(p.pts), chars: p.chars, str: d, raw: p.raw, font: p.font, undecodable: d == null && p.chars > 0 }; }) : null;
            const tseg = { kind: "text", start: textStart, end: ins[i].end, bbox, chars: textChars, fillRGB: fill.slice(), depth, str: decoded, raw: textRaw, font: fontName, undecodable: decoded == null && textChars > 0, pieces, held: held.length ? held : undefined };
            if (clips.length) tseg.clips = clips;
            if (pieces) pieces.forEach((pc, k) => { const r = GLYPH_RUNS.get(textPieces[k]); if (r) GLYPH_RUNS.set(pc, r); });
            else if (textPieces.length === 1 && GLYPH_RUNS.has(textPieces[0])) GLYPH_RUNS.set(tseg, GLYPH_RUNS.get(textPieces[0]));
            push(depth === 0 ? segs : inner, tseg);
          }
          held = [];
          inText = false; break;
        }
        case "BI": push(depth === 0 ? segs : inner, { kind: "image", start: ins[i].start, end: ins[i].end, bbox: bboxOf([ap(ctm, 0, 0), ap(ctm, 1, 0), ap(ctm, 1, 1), ap(ctm, 0, 1)]), depth, ...(clips.length ? { clips } : {}) }); break;
        case "sh": push(depth === 0 ? segs : inner, { kind: "shading", start: ins[i].start, end: ins[i].end, bbox: clipBox, depth }); break;
        case "Do": {
          const name = args[0] && args[0].name;
          const x = resolve && name ? resolve(name) : null;
          const seg = { kind: "xobj", start: ins[i].start, end: ins[i].end, name, matrix: ctm.slice(), bbox: null, depth, children: [], layer: curLayer() };
          if (x && x.subtype === "Image") {
            seg.bbox = bboxOf([ap(ctm, 0, 0), ap(ctm, 1, 0), ap(ctm, 1, 1), ap(ctm, 0, 1)]);
          } else if (x && x.subtype === "Form" && x.bytes && depth < 6) {
            const m = mul(x.matrix || [1, 0, 0, 1, 0, 0], ctm);
            // A Form clips to its own BBox, in form coordinates, even without a W operator.
            // Preserve the four transformed corners. The axis-aligned bounds of a turned form are larger.
            if (x.bbox && x.bbox.length === 4) {
              const [x0, y0, x1, y1] = x.bbox;
              const q = [ap(m, x0, y0), ap(m, x1, y0), ap(m, x1, y1), ap(m, x0, y1)];
              seg.bbox = bboxOf(q);
              seg.formFrame = q;
            }
            // a form's own colour spaces (a Separation "All" cut line, say) must not fall back to the page's
            const sub = interpret(x.bytes, x.resolve || resolve, m, depth + 1, x.spaces || spaces, x.layers || layerNames, x.fonts || fonts, clips);
            for (const k of sub.segs.concat(sub.inner)) if (!k.layer) k.layer = seg.layer;
            // flatten grandchildren too: a form that only invokes another form still carries that form's paths
            const flat = (list) => list.flatMap(k => k.kind === "xobj" && k.children && k.children.length ? [k].concat(flat(k.children)) : [k]);
            const kids = flat(sub.segs.concat(sub.inner));
            let bb = null; for (const k of kids) { k.parentTop = true; bb = bbUnion(bb, k.bbox); }
            seg.children = kids; if (bb) seg.bbox = bb;
          }
          (depth === 0 ? segs : inner).push(seg);
          break;
        }
        default: break;
      }
    }
    return { segs, inner };
  }

  /* ═══ 3 · pdf-lib plumbing ═════════════════════════════════════════════ */
  const L = () => root.PDFLib;
  /** Before a source page is copied into an output: Illustrator's private data (its native document, in 64 KB chunks),
      the thumbnail and annotations are not drawing and are never copied — a per-SKU file is the charm, not the master. */
  function stripSourceExtras(doc) {
    const { PDFName } = L();
    try { const node = doc.getPages()[0].node; for (const k of ["PieceInfo", "Thumb", "Annots", "Metadata", "AF"]) node.delete(PDFName.of(k)); } catch (_) { /* a page without them */ }
  }
  /** pdf-lib writes every object its context holds, reachable or not; after copyPages the copied page's original content
      stream and anything else no longer referenced would still be written. Delete what the catalog cannot reach. */
  /** The font and form names a content stream actually names. */
  function usedFontsAndForms(bytes) {
    const t = new TextDecoder("latin1").decode(bytes);
    const grab = re => { const set = new Set(); let m; while ((m = re.exec(t))) set.add(m[1]); return set; };
    return { Font: grab(/\/([^\s/<>\[\](){}]+)\s+[\d.+-]+\s+Tf\b/g), XObject: grab(/\/([^\s/<>\[\](){}]+)\s+Do\b/g) };
  }
  /** A copy of a page's Resources holding only the fonts and forms these bytes draw. A single charm draws neither text
      nor most of the master's forms, but the dict it inherited named every one of them, so each per-SKU file carried the
      whole master's fonts. Everything else (colour spaces, states, patterns, shadings, properties) is kept as it was. */
  function trimResources(doc, resDict, bytes, depth) {
    const { PDFName, PDFDict } = L();
    if (!(resDict instanceof PDFDict)) return null;
    const need = usedFontsAndForms(bytes);
    const xod = (() => { const v = resDict.get(PDFName.of("XObject")); const d = v ? doc.context.lookup(v) : null; return d instanceof PDFDict ? d : null; })();
    // a form that carries no Resources of its own reads this dict, so whatever it draws is needed here too
    if (xod && (depth || 0) < 4) {
      for (const n of [...need.XObject]) {
        const st = doc.context.lookup(xod.get(PDFName.of(n)));
        if (!st || !st.dict || st.dict.get(PDFName.of("Resources"))) continue;
        let sub = null; try { sub = decodeStream(st); } catch (_) { sub = null; }
        if (!sub) continue;
        const more = usedFontsAndForms(sub);
        for (const v of more.Font) need.Font.add(v);
        for (const v of more.XObject) if (!need.XObject.has(v)) need.XObject.add(v);
      }
    }
    const res = doc.context.obj({});
    for (const [key, val] of resDict.entries()) {
      const k = key.encodedName.slice(1);
      if (k !== "Font" && k !== "XObject") { res.set(key, val); continue; }
      const d = doc.context.lookup(val);
      if (!(d instanceof PDFDict)) { res.set(key, val); continue; }
      const kept = doc.context.obj({}); let n = 0;
      for (const [nk, nv] of d.entries()) if (need[k].has(nk.encodedName.slice(1))) { kept.set(nk, nv); n++; }
      if (n) res.set(key, kept);
    }
    return doc.context.register(res);
  }
  function pruneUnreachable(doc) {
    const { PDFDict, PDFArray, PDFRef, PDFStream } = L();
    const ctx = doc.context, seen = new Set(), stack = [];
    const push = v => { if (v instanceof PDFRef) { const key = v.toString(); if (!seen.has(key)) { seen.add(key); const o = ctx.lookup(v); if (o) stack.push(o); } } else if (v instanceof PDFDict) { for (const [, val] of v.entries()) push(val); } else if (v instanceof PDFArray) { for (const val of v.asArray()) push(val); } else if (v instanceof PDFStream) push(v.dict); };
    const t = ctx.trailerInfo; for (const k of ["Root", "Info", "Encrypt", "ID"]) if (t[k]) push(t[k]);
    while (stack.length) push(stack.pop());
    let removed = 0; for (const [ref] of ctx.enumerateIndirectObjects()) if (!seen.has(ref.toString())) { ctx.delete(ref); removed++; }
    return removed;
  }

  function decodeStream(stream) {
    const { decodePDFRawStream, PDFRawStream } = L();
    if (stream instanceof PDFRawStream) return decodePDFRawStream(stream).decode();
    if (stream && typeof stream.getContents === "function") return stream.getContents();
    return new Uint8Array(0);
  }
  /** Concatenated, decoded page content — identical for parse and write. */
  function pageContentBytes(doc, page) {
    const { PDFArray, PDFName } = L();
    const node = page.node;
    const raw = node.get(PDFName.of("Contents"));
    const obj = raw ? doc.context.lookup(raw) : null;
    const parts = [];
    if (obj instanceof PDFArray) for (const r of obj.asArray()) { const s = doc.context.lookup(r); if (s) parts.push(decodeStream(s)); }
    else if (obj) parts.push(decodeStream(obj));
    const total = parts.reduce((n, p) => n + p.length + 1, 0), out = new Uint8Array(total);
    let o = 0; for (const p of parts) { out.set(p, o); o += p.length; out[o++] = 0x0A; }
    return out;
  }
  function numsOf(arr) { return arr && arr.asArray ? arr.asArray().map(n => (n && n.asNumber) ? n.asNumber() : +n) : null; }
  /** Resource resolver for `Do` and colour spaces. */
  function makeResolver(doc, resources) {
    const { PDFName, PDFDict } = L();
    const cache = new Map();
    const lookupDict = (d, key) => { if (!(d instanceof PDFDict)) return null; const v = d.get(PDFName.of(key)); return v ? doc.context.lookup(v) : null; };
    const spaces = {};
    // Illustrator layers: /OC /MC0 BDC … EMC, where Properties/MC0 is an OCG with a /Name
    const layers = {};
    const propDict = lookupDict(resources, "Properties");
    if (propDict instanceof PDFDict) for (const [k, v] of propDict.entries()) {
      try { const g = doc.context.lookup(v); const nm = g && g.get ? doc.context.lookup(g.get(PDFName.of("Name"))) : null; layers[k.decodeText()] = nm && nm.decodeText ? nm.decodeText() : k.decodeText(); } catch (_) { layers[k.decodeText()] = k.decodeText(); }
    }
    const csDict = lookupDict(resources, "ColorSpace");
    if (csDict instanceof PDFDict) for (const [k, v] of csDict.entries()) {
      const cs = doc.context.lookup(v); const arr = cs && cs.asArray ? cs.asArray() : null;
      if (arr && arr[0] && arr[0].encodedName) spaces[k.decodeText()] = arr[0].encodedName.slice(1);
    }
    // fonts: one decoder per resource name, so a text run's string can be read back (SKU labels under charms)
    const fonts = {};
    const fontDict = lookupDict(resources, "Font");
    if (fontDict instanceof PDFDict) for (const [k, v] of fontDict.entries()) {
      try { const fd = doc.context.lookup(v); if (fd instanceof PDFDict) fonts[k.decodeText()] = makeFontDecoder(doc, fd); } catch (_) { /* an unreadable font just leaves its text undecoded */ }
    }
    const resolve = (name) => {
      if (cache.has(name)) return cache.get(name);
      let out = null;
      try {
        const xd = lookupDict(resources, "XObject");
        const x = xd ? lookupDict(xd, name) : null;
        if (x && x.dict) {
          const sub = x.dict.get(PDFName.of("Subtype")); const subtype = sub && sub.encodedName ? sub.encodedName.slice(1) : "";
          out = { subtype };
          if (subtype === "Form") {
            out.bytes = decodeStream(x);
            out.bbox = numsOf(doc.context.lookup(x.dict.get(PDFName.of("BBox"))));
            out.matrix = numsOf(doc.context.lookup(x.dict.get(PDFName.of("Matrix"))));
            const r = doc.context.lookup(x.dict.get(PDFName.of("Resources")));
            if (r) { const sub = makeResolver(doc, r); out.resolve = sub.resolve; out.spaces = sub.spaces; out.layers = sub.layers; out.fonts = sub.fonts; }
          }
        }
      } catch (_) { out = null; }
      cache.set(name, out); return out;
    };
    return { resolve, spaces, layers, fonts };
  }

  /* ═══ 3b · font decoding — text runs back to strings ═══════════════════
     A simple font (Type1 / TrueType / Type3) is one byte per glyph, read through its /Encoding (a base encoding plus
     /Differences of glyph names) or its /ToUnicode CMap. A composite font (Type0, what Illustrator writes) is two bytes
     per glyph and is readable only through /ToUnicode; without one the run is kept raw and flagged `undecodable`, which
     is what sends the master's labels to the vision fallback. Nothing is guessed. */
  const GLYPH_NAMES = { space: " ", hyphen: "-", minus: "-", endash: "–", emdash: "—", period: ".", periodcentered: "·", bullet: "•", middot: "·", underscore: "_", slash: "/", backslash: "\\", colon: ":", semicolon: ";", comma: ",", parenleft: "(", parenright: ")", bracketleft: "[", bracketright: "]", braceleft: "{", braceright: "}", plus: "+", equal: "=", asterisk: "*", numbersign: "#", ampersand: "&", percent: "%", quotesingle: "'", quotedbl: "\"", question: "?", exclam: "!", at: "@", dollar: "$", less: "<", greater: ">", bar: "|", tilde: "~", asciicircum: "^", grave: "`", zero: "0", one: "1", two: "2", three: "3", four: "4", five: "5", six: "6", seven: "7", eight: "8", nine: "9" };
  const LIGATURES = { fi: "fi", fl: "fl", ff: "ff", ffi: "ffi", ffl: "ffl", f_f: "ff", f_i: "fi", f_l: "fl", f_f_i: "ffi", f_f_l: "ffl", longs: "s", quoteright: "\u2019", quoteleft: "\u2018", quotedblleft: "\u201c", quotedblright: "\u201d", ellipsis: "\u2026", degree: "\u00b0", multiply: "\u00d7", registered: "\u00ae", copyright: "\u00a9", trademark: "\u2122" };
  function glyphNameToChar(name) {
    if (!name) return null;
    if (name.length === 1) return name;
    if (GLYPH_NAMES[name] != null) return GLYPH_NAMES[name];
    let m = /^uni([0-9A-Fa-f]{4})/.exec(name); if (m) return String.fromCharCode(parseInt(m[1], 16));
    m = /^u([0-9A-Fa-f]{4,6})$/.exec(name); if (m) return String.fromCodePoint(parseInt(m[1], 16));
    if (LIGATURES[name]) return LIGATURES[name];
    if (/^[A-Za-z](_[A-Za-z])+$/.test(name)) return name.replace(/_/g, "");   // f_f_l and friends: the letters, joined
    return null;                                                  // gXX / cidXX / anything else: unknown on purpose
  }
  /** Parse a ToUnicode CMap (text) → { map: Map(code → string), bytes: 1|2 }. */
  function parseCMap(text) {
    const map = new Map(); let bytes = 0;
    const hexNum = h => parseInt(h, 16);
    const utf16 = h => { let s = ""; for (let i = 0; i + 4 <= h.length; i += 4) s += String.fromCharCode(parseInt(h.slice(i, i + 4), 16)); try { return decodeURIComponent(encodeURIComponent(s)); } catch (_) { return s; } };
    const cs = /begincodespacerange([\s\S]*?)endcodespacerange/g; let m;
    while ((m = cs.exec(text))) { const hs = m[1].match(/<([0-9A-Fa-f]+)>/g) || []; for (const h of hs) { const L = (h.length - 2) / 2; if (L === 1 || L === 2) { bytes = Math.max(bytes, L); } } }
    const bc = /beginbfchar([\s\S]*?)endbfchar/g;
    while ((m = bc.exec(text))) { const hs = m[1].match(/<([0-9A-Fa-f]*)>/g) || []; for (let i = 0; i + 1 < hs.length; i += 2) { const src = hs[i].slice(1, -1), dst = hs[i + 1].slice(1, -1); if (!bytes) bytes = src.length / 2; map.set(hexNum(src), utf16(dst)); } }
    const br = /beginbfrange([\s\S]*?)endbfrange/g;
    while ((m = br.exec(text))) {
      const body = m[1]; const re = /<([0-9A-Fa-f]+)>\s*<([0-9A-Fa-f]+)>\s*(<([0-9A-Fa-f]*)>|\[([^\]]*)\])/g; let r;
      while ((r = re.exec(body))) {
        const lo = hexNum(r[1]), hi = hexNum(r[2]); if (!bytes) bytes = r[1].length / 2;
        if (r[4] != null) { const base = r[4]; const bl = base.length; for (let c = lo; c <= hi && c - lo < 65536; c++) { const last = parseInt(base.slice(bl - 4), 16) + (c - lo); map.set(c, utf16(base.slice(0, bl - 4) + last.toString(16).padStart(4, "0"))); } }
        else { const arr = (r[5].match(/<([0-9A-Fa-f]*)>/g) || []).map(h => utf16(h.slice(1, -1))); arr.forEach((s, i) => { if (lo + i <= hi) map.set(lo + i, s); }); }
      }
    }
    return { map, bytes: bytes || 1 };
  }
  function makeFontDecoder(doc, fd) {
    const { PDFName, PDFDict } = L();
    const get = (d, key) => { if (!(d instanceof PDFDict)) return null; const v = d.get(PDFName.of(key)); return v ? doc.context.lookup(v) : null; };
    const nameOf = v => (v && v.encodedName ? v.encodedName.slice(1) : null);
    const subtype = nameOf(get(fd, "Subtype")) || "";
    const simple = subtype !== "Type0";
    let toUni = null;
    try { const tu = get(fd, "ToUnicode"); if (tu && (tu.getContents || tu.contents)) toUni = parseCMap(new TextDecoder("latin1").decode(decodeStream(tu))); } catch (_) { toUni = null; }
    // one-byte encodings: latin1 base, /Differences on top
    const enc = new Array(256); for (let c = 0; c < 256; c++) enc[c] = String.fromCharCode(c);
    // a one-byte font's codes 0x80-0x9F are Windows-1252 characters (an en dash is 0x96, a curly apostrophe 0x92), never the C1 control characters a latin-1 reading gives: a label typed "Spider – Web_1" read as "SPIDER \x96 WEB_1" and was no SKU
    for (const [k, v] of Object.entries({ 0x80: "\u20ac", 0x82: "\u201a", 0x83: "\u0192", 0x84: "\u201e", 0x85: "\u2026", 0x86: "\u2020", 0x87: "\u2021", 0x88: "\u02c6", 0x89: "\u2030", 0x8a: "\u0160", 0x8b: "\u2039", 0x8c: "\u0152", 0x8e: "\u017d", 0x91: "\u2018", 0x92: "\u2019", 0x93: "\u201c", 0x94: "\u201d", 0x95: "\u2022", 0x96: "\u2013", 0x97: "\u2014", 0x98: "\u02dc", 0x99: "\u2122", 0x9a: "\u0161", 0x9b: "\u203a", 0x9c: "\u0153", 0x9e: "\u017e", 0x9f: "\u0178" })) enc[+k] = v;
    const diffNames = {};                                              // (code → the glyph name /Differences gives it: section 3c picks an outline by it when a font has no cmap to use)
    if (simple) {
      const e = get(fd, "Encoding");
      if (e instanceof PDFDict) {
        const diff = get(e, "Differences"); const arr = diff && diff.asArray ? diff.asArray() : null;
        if (arr) { let code = 0; for (const it of arr) { const v = doc.context.lookup(it); if (v && v.asNumber) code = v.asNumber(); else if (v && v.encodedName) { diffNames[code] = v.encodedName.slice(1); const ch = glyphNameToChar(v.encodedName.slice(1)); if (ch != null) enc[code] = ch; else if (code < 32 || code > 126) enc[code] = null; code++; } } }
      }
    }
    // widths, in em: simple fonts from /FirstChar + /Widths; composite from the descendant's /W and /DW
    let widthOf = null, widthCode = null;
    try {
      if (simple) {
        const first = get(fd, "FirstChar"), W = get(fd, "Widths");
        const warr = W && W.asArray ? W.asArray().map(x => { const v = doc.context.lookup(x); return v && v.asNumber ? v.asNumber() : 0; }) : null;
        const f0 = first && first.asNumber ? first.asNumber() : 0;
        if (warr && warr.length) widthCode = c => { const v = warr[c - f0]; return v ? v / 1000 : null; };
        if (warr && warr.length) widthOf = s => { let w = 0; for (let i = 0; i < s.length; i++) { const c = s.charCodeAt(i) - f0; w += (c >= 0 && c < warr.length && warr[c] ? warr[c] : 500) / 1000; } return w; };
      } else {
        const desc = get(fd, "DescendantFonts"); const d0 = desc && desc.asArray ? doc.context.lookup(desc.asArray()[0]) : null;
        const dw = (get(d0, "DW") || {}).asNumber ? get(d0, "DW").asNumber() : 1000;
        const Wa = get(d0, "W"); const w = new Map();
        if (Wa && Wa.asArray) { const a = Wa.asArray().map(x => doc.context.lookup(x)); for (let i = 0; i < a.length;) { const c = a[i] && a[i].asNumber ? a[i].asNumber() : 0; const nx = a[i + 1]; if (nx && nx.asArray) { nx.asArray().forEach((x, j) => { const v = doc.context.lookup(x); w.set(c + j, v && v.asNumber ? v.asNumber() : dw); }); i += 2; } else { const c2 = nx && nx.asNumber ? nx.asNumber() : c; const v = a[i + 2] && a[i + 2].asNumber ? a[i + 2].asNumber() : dw; for (let k = c; k <= c2 && k - c < 65536; k++) w.set(k, v); i += 3; } } }
        widthCode = cid => (w.has(cid) ? w.get(cid) : dw) / 1000;
        widthOf = s => { let t = 0; for (let i = 0; i + 1 < s.length; i += 2) { const cid = (s.charCodeAt(i) << 8) | s.charCodeAt(i + 1); t += (w.has(cid) ? w.get(cid) : dw) / 1000; } return t; };
      }
    } catch (_) { widthOf = null; }
    function decode(str) {
      const out = []; let ok = true;
      if (simple) {
        for (let i = 0; i < str.length; i++) { const c = str.charCodeAt(i); const u = toUni && toUni.map.has(c) ? toUni.map.get(c) : enc[c]; if (u == null) { ok = false; out.push("�"); } else out.push(u); }
      } else {
        if (!toUni) return { text: null, ok: false };
        const B = toUni.bytes === 1 ? 1 : 2;
        for (let i = 0; i + B - 1 < str.length; i += B) { const c = B === 1 ? str.charCodeAt(i) : ((str.charCodeAt(i) << 8) | str.charCodeAt(i + 1)); if (toUni.map.has(c)) out.push(toUni.map.get(c)); else { ok = false; out.push("�"); } }
      }
      return { text: out.join(""), ok };
    }
    // what section 3c (live text drawn as outlines) needs of this font; the font program is read only when a piece of text is a candidate
    const baseFont = (nameOf(get(fd, "BaseFont")) || "").replace(/^[A-Z]{6}\+/, "");
    const descFont = simple ? fd : (() => { try { const dd = get(fd, "DescendantFonts"); return dd && dd.asArray ? doc.context.lookup(dd.asArray()[0]) : null; } catch (_) { return null; } })();
    const descr = get(descFont, "FontDescriptor");
    const fileKey = descr instanceof PDFDict ? ["FontFile2", "FontFile3", "FontFile"].find(k => descr.get(PDFName.of(k))) || null : null;
    const flagsSymbolic = (() => { const f = get(descr, "Flags"); return !!(f && f.asNumber && (f.asNumber() & 4)); })();
    const namesFor = code => {
      const out = []; if (diffNames[code]) out.push(diffNames[code]);
      const ch = enc[code];
      if (ch && ch.length === 1) {
        if (/[A-Za-z]/.test(ch)) out.push(ch); else if (/[0-9]/.test(ch)) out.push(GLYPH_DIGITS[+ch]);
        for (const [n, c] of Object.entries(GLYPH_NAMES)) if (c === ch) out.push(n);
        out.push("uni" + ch.charCodeAt(0).toString(16).toUpperCase().padStart(4, "0"));
      }
      return out;
    };
    let prog = null;
    const program = () => prog || (prog = loadFontProgram({ simple, subtype, fd, descFont, descr, fileKey, flagsSymbolic, hasEncoding: !!get(fd, "Encoding"), enc, namesFor, widthOfCode: widthCode, get, nameOf }));
    return { simple, subtype, decode, widthOf, widthOfCode: widthCode, hasToUnicode: !!toUni, baseFont, embedded: !!fileKey && subtype !== "Type3", program };
  }
  const GLYPH_DIGITS = ["zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine"];

  function isPdfBytes(bytes) {
    const head = new TextDecoder("latin1").decode(bytes.subarray(0, 1400));
    return head.indexOf("%PDF-") >= 0;
  }

  /** The same design file drawn k times its size (SIZEFIT, 15 Oct 2026: a round disc the library holds at 14 mm is cut at the 12 mm the buyer chose). The first page is wrapped in `q k 0 0 k 0 0 cm … Q` and its
   *  page boxes are scaled with it, so the reader sees an ordinary file of that size (outline, holes, strokes: every length scales, a cut line's width too, as any transform of the app's does). Nothing else is
   *  touched: the file is not simplified, no point is moved. Rejects for bytes that are not a PDF, a file with no page, or a factor outside 0.05 to 20. */
  async function scaleSource(bytes, k) {
    const { PDFDocument, PDFName, PDFArray } = L();
    k = +k; if (!(k > 0.05 && k < 20)) throw new Error("the size factor is out of range");
    if (!bytes || !isPdfBytes(bytes)) throw new Error("not a PDF-compatible .ai or .pdf file.");
    const doc = await PDFDocument.load(bytes, { ignoreEncryption: true, updateMetadata: false });
    if (!doc.getPageCount()) throw new Error("no pages.");
    const page = doc.getPage(0), node = page.node, f = n => String(Math.round(n * 1e6) / 1e6);
    const pre = doc.context.register(doc.context.stream(`q ${f(k)} 0 0 ${f(k)} 0 0 cm\n`)), post = doc.context.register(doc.context.stream("\nQ\n"));
    const raw = node.get(PDFName.of("Contents")), cur = raw ? doc.context.lookup(raw) : null;
    node.set(PDFName.of("Contents"), doc.context.obj([pre].concat(cur instanceof PDFArray ? cur.asArray() : raw ? [raw] : [], [post])));
    const mb = page.getMediaBox();
    node.set(PDFName.of("MediaBox"), doc.context.obj([mb.x * k, mb.y * k, (mb.x + mb.width) * k, (mb.y + mb.height) * k]));
    for (const name of ["CropBox", "BleedBox", "TrimBox", "ArtBox"]) {
      const b = numsOf(node.lookup(PDFName.of(name)));
      if (b && b.length === 4 && b.every(Number.isFinite)) node.set(PDFName.of(name), doc.context.obj(b.map(v => v * k)));
    }
    return await doc.save({ useObjectStreams: false });
  }

  /* ═══ 3c · live text that IS the design (MONOGRAMFILE, Paul 15 Oct 2026) ═════════════════════════════════════════
     Paul's alphabet file "SKUs_MONOGRAM_2024-1015.ai" has no vector path in it: 78 letters of three embedded fonts (MASTER CIRCLE
     LEFT / MIDDLE / RIGHT) set as live text, one text object per letter, and a SKU label in small Myriad under each ("Monogram_Left_A"
     ...). "You need to update the system so it can correctly interpret this file in its current form." Until now a text object was a
     label or a note and never a drawing, so that file read as 0 charms and 3 orphans.
     RULE (what becomes outlines, and nothing else): a text piece is DESIGN when ALL of these hold:
       1 · it shows exactly ONE glyph (a word, a number or a note is never design: engraving text and sample names stay live text),
       2 · that glyph is set at LIVE_TEXT_MIN_PT (20 pt) or larger, its ink is at least LIVE_INK_MIN_PT tall, and it is painted in an
           achromatic dark ink (a coloured note, a white or a grey one is not the design),
       3 · its font is EMBEDDED and its program can be read (TrueType, OpenType/CFF, bare CFF "Type1C", CID or not), and the glyph chosen
           for the char code is the one the PDF's own /Widths say (a wrong-letter outline is worse than live text),
       4 · a SKU label (parseSkuLabel) stands directly BENEATH it, small beside it, and that label is not already under a closed
           vector cut outline (then it belongs to that charm, and the letter is sample text on it),
       5 · the glyph does not sit ON a closed vector outline of the page (sample text on a piece).
     Each qualifying glyph becomes one closed path per contour (the outer edge, and every counter as a separate closed path), drawn as the
     shop's black hairline cut line, exactly like the other designs; its label is linked to it (`textLabel`) because a label under a narrow
     letter is not centred under it. The live text object stays in the file but is marked `outlined`: it is not charm material and not a
     label. A master with vector paths whose live text fails any test is read exactly as before. A font that cannot be read leaves the text
     as it is and is said (`textDesign.kept`): "live text could not be drawn as outlines: font X". Not touched: READER_VERSION (no earlier
     entry can have been written from a letter, since no earlier read produced one). */
  const LIVE_TEXT_MIN_PT = 20, LIVE_INK_MIN_PT = 8, LIVE_PRE_MIN_PT = 12, LIVE_LABEL_GAP_PT = 24;
  /** The font reader: the page loads vendor/opentype-1.3.4.min.js (window.opentype; the compute worker imports it too); node requires it. null = not available. */
  const fontParser = () => {
    if (root.opentype) return root.opentype;
    if (typeof module === "object" && module && typeof require === "function") { try { return require("./vendor/opentype-1.3.4.min.js"); } catch (_) { return null; } }
    return null;
  };
  /** The glyph runs interpret() saw for a text piece / object (kept off the segments: they are not data, and a parse is sent between threads). */
  const GLYPH_RUNS = new WeakMap();
  const u16 = (b, o) => (b[o] << 8) | b[o + 1], u32 = (b, o) => ((b[o] << 24) | (b[o + 1] << 16) | (b[o + 2] << 8) | b[o + 3]) >>> 0;
  const tag4 = (b, o) => String.fromCharCode(b[o], b[o + 1], b[o + 2], b[o + 3]);
  /** The glyphs a text-showing operator draws, one entry each: { code, m (text space → page, at the glyph's origin), fs, th, rise, fill }. Only for a font that is embedded and a size that could be design. */
  function shownGlyphs(font, op, args, tm, ctm, fsS, st, fill) {
    const out = [];
    let gm = tm;
    const items = op === "TJ" ? (args[0] && args[0].arr || []) : [args[args.length - 1]];
    const step = font.simple ? 1 : 2;
    for (const it of items) {
      if (typeof it === "number") { gm = mul([1, 0, 0, 1, -it / 1000 * fsS * st.tz, 0], gm); continue; }
      if (!it || it.str == null) continue;
      const s = it.str;
      for (let i = 0; i + step - 1 < s.length; i += step) {
        const code = step === 1 ? s.charCodeAt(i) : ((s.charCodeAt(i) << 8) | s.charCodeAt(i + 1));
        out.push({ code, m: mul(gm, ctm), fs: fsS, th: st.tz, rise: st.ts, fill: fill.slice(), tr: st.tr, font });
        const w = font.widthOfCode ? font.widthOfCode(code) : null;
        gm = mul([1, 0, 0, 1, ((w == null ? 0.5 : w) * fsS + st.tc + (step === 1 && code === 32 ? st.tw : 0)) * st.tz, 0], gm);
      }
    }
    return out;
  }

  /* ── font programs ── */
  /** The Top DICT facts of a bare CFF font that opentype.js (which reads only OpenType files) needs: its glyph count, its charset (glyph → SID or CID), whether it is CID-keyed. */
  function cffInfo(b) {
    const hdr = b[2]; let o = hdr;
    const index = (at) => { const n = u16(b, at); if (!n) return { n: 0, end: at + 2, items: [] }; const os = b[at + 2]; const off = i => { let v = 0; for (let k = 0; k < os; k++) v = v * 256 + b[at + 3 + i * os + k]; return v; }; const base = at + 3 + (n + 1) * os - 1; const items = []; for (let i = 0; i < n; i++) items.push([base + off(i), base + off(i + 1)]); return { n, end: base + off(n), items }; };
    const names = index(o), top = index(names.end);
    if (!top.n) throw new Error("no Top DICT");
    const dict = {}; { let p = top.items[0][0]; const e = top.items[0][1], ops = [];
      while (p < e) { const b0 = b[p]; if (b0 <= 21) { let op = b0; p++; if (b0 === 12) op = 1200 + b[p++]; dict[op] = ops.slice(); ops.length = 0; } else if (b0 === 28) { ops.push((b[p + 1] << 8 | b[p + 2]) << 16 >> 16); p += 3; } else if (b0 === 29) { ops.push((b[p + 1] << 24) | (b[p + 2] << 16) | (b[p + 3] << 8) | b[p + 4]); p += 5; } else if (b0 === 30) { p++; for (;;) { const v = b[p++]; if ((v & 15) === 15 || (v >> 4) === 15 || p >= e) break; } ops.push(0); } else if (b0 >= 32 && b0 <= 246) { ops.push(b0 - 139); p++; } else if (b0 >= 247 && b0 <= 250) { ops.push((b0 - 247) * 256 + b[p + 1] + 108); p += 2; } else if (b0 >= 251 && b0 <= 254) { ops.push(-(b0 - 251) * 256 - b[p + 1] - 108); p += 2; } else p++; } }
    const csOff = dict[17] && dict[17][0]; if (!csOff) throw new Error("no CharStrings");
    const nGlyphs = u16(b, csOff);
    const charset = new Uint16Array(nGlyphs); const cOff = dict[15] && dict[15][0];
    if (cOff > 2) { let p = cOff; const fmt = b[p++]; let g = 1; if (fmt === 0) { while (g < nGlyphs) { charset[g++] = u16(b, p); p += 2; } } else { while (g < nGlyphs) { let first = u16(b, p); p += 2; const left = fmt === 1 ? b[p++] : (p += 2, u16(b, p - 2)); for (let k = 0; k <= left && g < nGlyphs; k++) charset[g++] = first + k; } } }
    else for (let g = 1; g < nGlyphs; g++) charset[g] = g;      // predefined charsets: ISOAdobe (SID = glyph index); Expert sets are not read
    return { nGlyphs, charset, isCID: dict[1230] !== undefined };
  }
  /** A bare CFF font program (what a PDF calls FontFile3 /Type1C) inside the smallest OpenType file opentype.js will read. */
  function wrapCff(cff, nGlyphs) {
    const be = (n, w) => { const a = []; for (let i = w - 1; i >= 0; i--) a.push(Math.floor(n / Math.pow(256, i)) & 255); return a; };
    const head = [].concat(be(0x00010000, 4), be(0x00010000, 4), be(0, 4), be(0x5F0F3CF5, 4), be(0, 2), be(1000, 2), be(0, 8), be(0, 8), be(0, 2), be(0, 2), be(1000, 2), be(1000, 2), be(0, 2), be(8, 2), be(2, 2), be(0, 2), be(0, 2));   // head: unitsPerEm 1000
    const hhea = [].concat(be(0x00010000, 4), be(800, 2), be(-200, 2), be(0, 2), be(1000, 2), be(0, 2), be(0, 2), be(1000, 2), be(1, 2), be(0, 2), be(0, 2), be(0, 8), be(0, 2), be(1, 2));   // numberOfHMetrics 1
    const maxp = [].concat(be(0x00005000, 4), be(nGlyphs, 2));
    const hmtx = [].concat(be(500, 2), be(0, 2), new Array(Math.max(0, nGlyphs - 1) * 2).fill(0));
    const cmap = [].concat(be(0, 2), be(1, 2), be(3, 2), be(1, 2), be(12, 4), be(4, 2), be(24, 2), be(0, 2), be(2, 2), be(2, 2), be(0, 2), be(0, 2), be(0xFFFF, 2), be(0, 2), be(0xFFFF, 2), be(1, 2), be(0, 2));
    const tables = [["CFF ", cff], ["cmap", Uint8Array.from(cmap)], ["head", Uint8Array.from(head)], ["hhea", Uint8Array.from(hhea)], ["hmtx", Uint8Array.from(hmtx)], ["maxp", Uint8Array.from(maxp)]];
    return buildSfnt("OTTO", tables);
  }
  function buildSfnt(sig, tables) {
    tables = tables.slice().sort((a, b) => (a[0] < b[0] ? -1 : 1));
    const n = tables.length; let off = 12 + 16 * n; const dir = [];
    for (const [t, d] of tables) { dir.push([t, off, d.length]); off += (d.length + 3) & ~3; }
    const out = new Uint8Array(off); const dv = new DataView(out.buffer);
    for (let i = 0; i < 4; i++) out[i] = sig.charCodeAt(i);
    dv.setUint16(4, n); let sr = 1, es = 0; while (sr * 2 <= n) { sr *= 2; es++; } dv.setUint16(6, sr * 16); dv.setUint16(8, es); dv.setUint16(10, n * 16 - sr * 16);
    tables.forEach(([t, d], i) => { const o = 12 + 16 * i; for (let k = 0; k < 4; k++) out[o + k] = t.charCodeAt(k); dv.setUint32(o + 8, dir[i][1]); dv.setUint32(o + 12, d.length); out.set(d, dir[i][1]); });
    return out;
  }
  /** The tables of an sfnt file: tag → { off, len }, or null when it is no sfnt. */
  function sfntTables(b) {
    if (b.length < 12) return null; const sig = tag4(b, 0);
    if (!(u32(b, 0) === 0x00010000 || sig === "true" || sig === "OTTO")) return null;
    const n = u16(b, 4), t = {}; if (12 + 16 * n > b.length) return null;
    for (let i = 0; i < n; i++) { const o = 12 + 16 * i; t[tag4(b, o)] = { off: u32(b, o + 8), len: u32(b, o + 12) }; }
    return t;
  }
  /** Every cmap subtable of a TrueType/OpenType font as { pid, eid, get(code) } (formats 0, 4, 6 and 12): the PDF says which one a char code uses, and opentype.js reads only one of them (and none at all when the font has just a Macintosh one). */
  function readCmaps(b, tables) {
    const out = []; const c = tables && tables.cmap; if (!c) return out;
    try {
      const n = u16(b, c.off + 2);
      for (let i = 0; i < n; i++) {
        const pid = u16(b, c.off + 4 + 8 * i), eid = u16(b, c.off + 6 + 8 * i), at = c.off + u32(b, c.off + 8 + 8 * i), fmt = u16(b, at);
        let get = null;
        if (fmt === 0) get = code => (code >= 0 && code < 256 ? b[at + 6 + code] : 0);
        else if (fmt === 6) { const first = u16(b, at + 6), cnt = u16(b, at + 8); get = code => (code >= first && code < first + cnt ? u16(b, at + 10 + 2 * (code - first)) : 0); }
        else if (fmt === 4) {
          const sc = u16(b, at + 6) / 2, endO = at + 14, startO = endO + 2 * sc + 2, deltaO = startO + 2 * sc, rangeO = deltaO + 2 * sc;
          get = code => { for (let s = 0; s < sc; s++) { if (code > u16(b, endO + 2 * s)) continue; const st = u16(b, startO + 2 * s); if (code < st) return 0; const ro = u16(b, rangeO + 2 * s), dl = u16(b, deltaO + 2 * s); if (!ro) return (code + dl) & 0xFFFF; const g = u16(b, rangeO + 2 * s + ro + 2 * (code - st)); return g ? (g + dl) & 0xFFFF : 0; } return 0; };
        } else if (fmt === 12) {
          const ng = u32(b, at + 12);
          get = code => { for (let g = 0; g < ng; g++) { const o = at + 16 + 12 * g, s = u32(b, o), e = u32(b, o + 4); if (code >= s && code <= e) return u32(b, o + 8) + (code - s); if (code < s) return 0; } return 0; };
        }
        if (get) out.push({ pid, eid, fmt, get });
      }
    } catch (_) { /* a cmap that cannot be read is no cmap */ }
    return out;
  }
  /** Parse a font program stream into { ot (an opentype.js font), cmaps, cff } or throw. */
  function openFontProgram(raw) {
    const OT = fontParser(); if (!OT) throw new Error("the font reader is not loaded");
    const toBuf = u8 => u8.buffer.slice(u8.byteOffset, u8.byteOffset + u8.byteLength);
    let bytes = raw, cff = null;
    if (bytes.length > 4 && bytes[0] === 1 && bytes[1] === 0 && bytes[2] >= 4 && bytes[2] < 16) { cff = cffInfo(bytes); bytes = wrapCff(bytes, cff.nGlyphs); }       // a bare CFF
    else if (bytes[0] === 0x25 && bytes[1] === 0x21) throw new Error("a Type 1 (PostScript) font program");
    const tables = sfntTables(bytes); if (!tables) throw new Error("not a TrueType, OpenType or CFF font program");
    const cmaps = cff ? [] : readCmaps(bytes, tables);
    let ot; try { ot = OT.parse(toBuf(bytes)); }
    catch (e) {
      // opentype.js refuses a font whose only cmap is a Macintosh (1,0) one, a font with no cmap and a subset with no name table: the PDF picks glyphs by its own rules, so the cmap it would read is replaced by an empty Unicode one and a name table is supplied
      const list = []; for (const t of Object.keys(tables)) if (t !== "cmap") list.push([t, bytes.subarray(tables[t].off, tables[t].off + tables[t].len)]);
      if (!tables.name) list.push(["name", Uint8Array.from([0, 0, 0, 0, 0, 6])]);
      list.push(["cmap", Uint8Array.from([0, 0, 0, 1, 0, 3, 0, 1, 0, 0, 0, 12, 0, 4, 0, 24, 0, 0, 0, 2, 0, 2, 0, 0, 0, 0, 255, 255, 0, 0, 255, 255, 0, 1, 0, 0])]);
      ot = OT.parse(toBuf(buildSfnt(tag4(bytes, 0), list)));
    }
    return { ot, cmaps, cff };
  }
  /** The glyph (opentype.js) a char code draws, by the PDF's own rules, or null. `x` is the font facts makeFontDecoder gathered. */
  function loadFontProgram(x) {
    try {
      if (x.subtype === "Type3") return { ok: false, why: "a Type 3 font" };
      if (!x.fileKey) return { ok: false, why: "the font is not embedded" };
      const stream = x.get(x.descr, x.fileKey);
      let raw; try { raw = stream ? decodeStream(stream) : null; } catch (_) { raw = null; }
      if (!raw || raw.length < 16) return { ok: false, why: "the font file is empty or unreadable" };
      const { ot, cmaps, cff } = openFontProgram(raw);
      const upem = ot.unitsPerEm || 1000;
      let byName = null;                                         // glyph name → index: a CFF font carries its names on the glyphs, a TrueType one in its post table
      const nameGid = name => {
        if (!byName) { byName = new Map(); try { for (let i = 0; i < ot.numGlyphs; i++) { let n = null; try { n = ot.glyphNames && ot.glyphNames.glyphIndexToName ? ot.glyphNames.glyphIndexToName(i) : null; } catch (_) { n = null; } if (!n) { const g = ot.glyphs.get(i); n = g && g.name; } if (n && !byName.has(n)) byName.set(n, i); } } catch (_) { /* the names that could be read are all there are */ } }
        return byName.get(name) || 0;
      };
      const cmap = (p, e) => cmaps.find(c => c.pid === p && c.eid === e);
      const uniCmaps = cmaps.filter(c => (c.pid === 3 && (c.eid === 1 || c.eid === 10)) || c.pid === 0);
      let gidOf;                                                    // code → glyph index (0 = none)
      if (!x.simple) {
        // composite font: the code is a CID; a TrueType descendant maps it with /CIDToGIDMap, a CFF one by its charset (or CID = glyph index in a plain OpenType file)
        const sub = x.nameOf(x.get(x.descFont, "Subtype")) || ""; const m = x.get(x.descFont, "CIDToGIDMap");
        let map = null; if (m && m.dict) { try { map = decodeStream(m); } catch (_) { map = null; } }
        const enc = x.nameOf(x.get(x.fd, "Encoding")); if (enc && !/^Identity-[HV]$/.test(enc)) return { ok: false, why: `the character map ${enc}` };
        if (sub === "CIDFontType2") gidOf = cid => (map ? (2 * cid + 1 < map.length ? (map[2 * cid] << 8) | map[2 * cid + 1] : 0) : cid);
        else if (cff && cff.isCID) { const inv = new Map(); for (let g = 0; g < cff.nGlyphs; g++) inv.set(cff.charset[g], g); gidOf = cid => inv.get(cid) || 0; }
        else gidOf = cid => cid;
      } else if (cff || !cmaps.length) {
        // CFF (names) or a TrueType file with no cmap to use: the glyph name the PDF's encoding gives the code
        gidOf = code => { for (const n of x.namesFor(code)) { const g = nameGid(n); if (g) return g; } return 0; };
      } else {
        gidOf = code => {
          const ch = x.enc[code], cp = ch && ch.length ? ch.codePointAt(0) : null;
          const tries = x.flagsSymbolic && !x.hasEncoding
            ? [() => { const c = cmap(3, 0); return c ? (c.get(code) || c.get(0xF000 + code) || c.get(0xF100 + code) || c.get(0xF200 + code)) : 0; }, () => { const c = cmap(1, 0); return c ? c.get(code) : 0; }, () => { for (const c of uniCmaps) { const g = cp != null ? c.get(cp) : 0; if (g) return g; } return 0; }]
            : [() => { for (const c of uniCmaps) { const g = cp != null ? c.get(cp) : 0; if (g) return g; } return 0; }, () => { const c = cmap(1, 0); return c ? c.get(code) : 0; }, () => { const c = cmap(3, 0); return c ? (c.get(0xF000 + code) || c.get(code)) : 0; }];
          for (const t of tries) { const g = t(); if (g) return g; }
          for (const n of x.namesFor(code)) { const g = nameGid(n); if (g) return g; }
          return 0;
        };
      }
      return {
        ok: true, ot, upem, cff: !!cff, kind: cff ? "CFF" : tag4(raw, 0) === "OTTO" ? "OpenType" : "TrueType",
        // the glyph for a code, or { why }: and only when the PDF's own width for that code agrees with the glyph's advance (a different letter has a different width)
        glyphFor(code) {
          const gid = gidOf(code); if (!gid) return { why: `no glyph for character code ${code}` };
          const glyph = ot.glyphs.get(gid); if (!glyph) return { why: `glyph ${gid} is missing` };
          const w = x.widthOfCode ? x.widthOfCode(code) : null;
          if (!cff && w != null && w > 0 && glyph.advanceWidth != null) {       // (a bare CFF's widths live in its charstrings, which the wrapper does not carry: its glyphs are chosen by name or CID, which is exact)
            const mine = glyph.advanceWidth / upem * 1000, theirs = w * 1000;
            if (Math.abs(mine - theirs) > Math.max(2.5, 0.02 * theirs)) return { why: `glyph ${gid} is ${Math.round(mine)} wide and the PDF says ${Math.round(theirs)} for code ${code}` };
          }
          return { glyph, gid, w };
        }
      };
    } catch (e) { return { ok: false, why: String(e && e.message || e).slice(0, 120) }; }
  }

  /* ── outlines ── */
  /** A glyph's contours as path subpaths in page space (quadratic curves raised to cubic), with G = glyph units → page. */
  function glyphSubpaths(glyph, G) {
    const P = (x, y) => ap(G, x, y), subs = [];
    let cur = null, lx = 0, ly = 0, sx = 0, sy = 0;
    const done = () => { if (cur && cur.length > 2) { if (cur[cur.length - 1][0] !== "h") cur.push(["h"]); subs.push(cur); } cur = null; };
    for (const c of glyph.path.commands) {
      if (c.type === "M") { done(); cur = [["m", P(c.x, c.y)]]; lx = sx = c.x; ly = sy = c.y; }
      else if (!cur) continue;
      else if (c.type === "L") { cur.push(["l", P(c.x, c.y)]); lx = c.x; ly = c.y; }
      else if (c.type === "Q") { cur.push(["c", P(lx + 2 / 3 * (c.x1 - lx), ly + 2 / 3 * (c.y1 - ly)), P(c.x + 2 / 3 * (c.x1 - c.x), c.y + 2 / 3 * (c.y1 - c.y)), P(c.x, c.y)]); lx = c.x; ly = c.y; }
      else if (c.type === "C") { cur.push(["c", P(c.x1, c.y1), P(c.x2, c.y2), P(c.x, c.y)]); lx = c.x; ly = c.y; }
      else if (c.type === "Z") { cur.push(["h"]); lx = sx; ly = sy; done(); }
    }
    done();
    return subs;
  }
  /** The lowest y a subpath's lines and cubic curves reach (the curve's own extremum, not its control points). */
  function subLowestY(sub) {
    let low = Infinity, cur = null;
    for (const o of sub) {
      if (o[0] === "m" || o[0] === "l") { cur = o[1]; if (cur[1] < low) low = cur[1]; }
      else if (o[0] === "c" && cur) {
        const y0 = cur[1], y1 = o[1][1], y2 = o[2][1], y3 = o[3][1]; low = Math.min(low, y3);
        // dy/dt = 3[(y1-y0)(1-t)^2 + 2(y2-y1)(1-t)t + (y3-y2)t^2] = 0
        const a = (y1 - y0) - 2 * (y2 - y1) + (y3 - y2), b = 2 * ((y2 - y1) - (y1 - y0)), c = y1 - y0, ts = [];
        if (Math.abs(a) < 1e-12) { if (Math.abs(b) > 1e-12) ts.push(-c / b); }
        else { const d = b * b - 4 * a * c; if (d >= 0) { const q = Math.sqrt(d); ts.push((-b + q) / (2 * a), (-b - q) / (2 * a)); } }
        for (const t of ts) if (t > 0 && t < 1) { const u = 1 - t; low = Math.min(low, u * u * u * y0 + 3 * u * u * t * y1 + 3 * u * t * t * y2 + t * t * t * y3); }
        cur = o[3];
      }
    }
    return low;
  }
  const signedArea = poly => { let a = 0; for (let i = 0; i < poly.length; i++) { const p = poly[i], q = poly[(i + 1) % poly.length]; a += p[0] * q[1] - q[0] * p[1]; } return a / 2; };
  /** The outer edges and counters of a glyph: each contour is an outer edge when it turns the way the glyph's largest one does, a counter when it turns the other way (a nonzero-winding font, which is every TrueType and CFF font). */
  function glyphContours(subs) {
    const polys = subs.map(s => flatten({ subpaths: [s] }, 8)[0] || []);
    const areas = polys.map(signedArea); let big = 0; areas.forEach((a, i) => { if (Math.abs(a) > Math.abs(areas[big] || 0)) big = i; });
    const outerSign = Math.sign(areas[big] || 1);
    const items = [];
    subs.forEach((s, i) => { if (polys[i].length < 3 || Math.abs(areas[i]) < 0.02) return; items.push({ sub: s, poly: polys[i], area: Math.abs(areas[i]), hole: Math.sign(areas[i]) !== outerSign, bbox: bboxOf(polys[i]) }); });
    return items;
  }

  /* ── the lift ── */
  const inkDark = c => !!c && (Math.max(c[0], c[1], c[2]) - Math.min(c[0], c[1], c[2])) <= 0.15 && lum(c) <= 0.6;
  /** Draw the design text of a parsed page as outlines (see section 3c). Mutates `segs` (new path segments are appended, the text is marked `outlined`) and returns { converted, glyphs, kept, captions } or null when nothing qualified. */
  function liftTextDesigns(segs, nested, pageW, pageH) {
    const all = segs.concat(nested);
    const texts = all.filter(s => s.kind === "text");
    if (!texts.length) return null;
    const units = [];
    for (const s of texts) { if (s.pieces && s.pieces.length > 1) for (const p of s.pieces) units.push({ seg: s, o: p }); else units.push({ seg: s, o: s }); }
    // 1 · candidates by the cheap tests: one glyph, big, dark ink, an embedded font
    const cands = [];
    for (const u of units) {
      const run = GLYPH_RUNS.get(u.o); if (!run || run.length !== 1 || u.o.chars !== 1 || !u.o.bbox) continue;
      const g = run[0]; if (g.tr === 3 || g.tr >= 4 || g.code === 32) continue;
      const eff = scaleOf(g.m) * Math.abs(g.fs); if (!(eff >= LIVE_PRE_MIN_PT)) continue;
      if (!inkDark(g.fill) || !g.font) continue;
      // (12-20 pt is too small to be a design of its own: such a glyph only ever goes to the inlay pool of step 5b, never to the steps that make a letter a charm)
      cands.push({ u, g, eff, inlayOnly: !(eff >= LIVE_TEXT_MIN_PT) });
    }
    if (!cands.length) return null;
    // 2 · outlines (each font read once)
    const kept = new Map();                                            // font name → { why, n }: text that passed the tests and could not be drawn
    const note = (cd, why) => { const f = cd.g.font.baseFont || "unnamed font"; const k = f + "|" + why; const e = kept.get(k) || { font: f, why, n: 0 }; e.n++; kept.set(k, e); };
    for (const cd of cands) {
      const prog = cd.g.font.program ? cd.g.font.program() : { ok: false, why: "the font cannot be read" };
      const b = cd.u.o.bbox;
      cd.pieceInk = [b[0], b[1] + 0.22 * cd.eff, b[2], b[3]];          // (the reader's box for a piece reaches 0.22 em under the baseline)
      if (!prog.ok) { cd.fail = prog.why; continue; }
      const r = prog.glyphFor(cd.g.code); if (!r.glyph) { cd.fail = r.why; continue; }
      const G = mul([cd.g.fs * cd.g.th / prog.upem, 0, 0, cd.g.fs / prog.upem, 0, cd.g.rise], cd.g.m);   // glyph units → page
      let subs; try { subs = glyphSubpaths(r.glyph, G); } catch (e) { cd.fail = "its outline could not be read"; continue; }
      const items = glyphContours(subs);
      if (!items.length) { cd.fail = "the glyph has no outline"; continue; }
      cd.items = items; cd.ink = items.reduce((a, it) => bbUnion(a, it.bbox), null);
      // the letter's typographic metrics, for the per-SKU file (MONOGRAMFILE follow-up, Paul 15 Oct 2026: the left and right letters came out at different heights). Only for text set upright.
      // baselinePt = the baseline's y minus the lowest y of the letter's ink (all its contours), y up, in points: > 0 when the ink reaches below the baseline, 0 when it sits on it, < 0 when it floats above it.
      // emPt = the font size as drawn (the page's own scale after the text matrix); advancePt = the glyph's advance as drawn (null for a bare CFF whose /Widths are missing); font = BaseFont without its subset tag.
      if (Math.abs(G[1]) < 1e-6 && Math.abs(G[2]) < 1e-6 && G[0] > 0 && G[3] > 0) {
        let low = Infinity; for (const it of items) low = Math.min(low, subLowestY(it.sub));       // (the exact lowest point of the curves, not of a polyline)
        const adv = r.w != null && r.w > 0 ? r.w : (!prog.cff && r.glyph.advanceWidth != null ? r.glyph.advanceWidth / prog.upem : null), r4 = v => Math.round(v * 1e4) / 1e4;
        cd.metrics = { baselinePt: r4(G[5] - low), emPt: r4(G[3] * prog.upem), advancePt: adv == null ? null : r4(adv * G[0] * prog.upem), font: cd.g.font.baseFont || null };
      }
      if (cd.ink[3] - cd.ink[1] < LIVE_INK_MIN_PT) { cd.items = null; cd.small = true; }
    }
    // 3 · labels and vector outlines on the page
    const isLabel = new Set(cands.filter(c => !c.inlayOnly).map(c => c.u.o));
    const labels = [];
    for (const u of units) {
      const o = u.o; if (isLabel.has(o) || o.undecodable || o.str == null || !o.bbox) continue;
      const lab = parseSkuLabel(o.str); if (!lab) continue;
      labels.push({ u, bbox: o.bbox, cx: (o.bbox[0] + o.bbox[2]) / 2, h: o.bbox[3] - o.bbox[1], w: o.bbox[2] - o.bbox[0], sku: lab.sku });
    }
    const vectors = all.filter(s => s.kind === "path" && !s.synthetic && s.closed && s.bbox && (s.bbox[2] - s.bbox[0]) >= 6 && (s.bbox[3] - s.bbox[1]) >= 6 && bbArea(s.bbox) < 0.5 * pageW * pageH && isCutLine(s));
    const ownedByVector = (lb, gap) => vectors.some(v => { const vg = v.bbox[1] - lb.bbox[3]; const w = v.bbox[2] - v.bbox[0]; return vg >= -1 && vg <= 18 && vg < gap + 0.5 && lb.cx >= v.bbox[0] - 0.25 * w && lb.cx <= v.bbox[2] + 0.25 * w; });
    // 4 · pair each glyph with the label beneath it (nearest first; a label belongs to one glyph)
    const pairs = [];
    for (const cd of cands) {
      if (cd.small || cd.inlayOnly) continue;
      const ink = cd.items ? cd.ink : cd.pieceInk, iw = ink[2] - ink[0], ih = ink[3] - ink[1], cx = (ink[0] + ink[2]) / 2;
      if (cd.items && vectors.some(v => bbArea(v.bbox) <= 30 * bbArea(ink) && overlapFrac(ink, v.bbox) >= 0.5)) { cd.onVector = true; continue; }
      for (const lb of labels) {
        const gap = ink[1] - lb.bbox[3];
        if (gap < -LABEL_OVERLAP_PT || gap > LIVE_LABEL_GAP_PT) continue;
        if (lb.h > 0.5 * ih) continue;
        const dx = Math.abs(cx - lb.cx); if (dx > Math.max(iw, lb.w) / 2 + 1) continue;
        if (ownedByVector(lb, gap)) continue;
        pairs.push({ cd, lb, cost: dx + 0.25 * Math.max(0, gap) });
      }
    }
    pairs.sort((a, b) => a.cost - b.cost);
    const takenLab = new Set(), takenCand = new Set();
    for (const p of pairs) { if (takenLab.has(p.lb) || takenCand.has(p.cd)) continue; takenLab.add(p.lb); takenCand.add(p.cd); p.cd.label = p.lb; }
    // 5 · draw the paired glyphs; say the ones a font could not give
    const made = []; let glyphs = 0, keySeq = 0;
    for (const cd of cands) {
      if (!cd.label) continue;
      if (!cd.items) { if (cd.fail) note(cd, cd.fail); continue; }
      const char = cd.u.o.str != null ? String(cd.u.o.str) : "", key = ++keySeq;
      for (const it of cd.items) {
        const seg = {
          kind: "path", synthetic: true, textGlyph: true, manufacturingRole: "cut", paintOp: "S", stroke: true, fill: false, strokeRGB: [0, 0, 0], fillRGB: [0, 0, 0],
          lwPt: CUT_HAIRLINE_PT, closed: true, subpaths: [it.sub], bbox: it.bbox.slice(), depth: 0, layer: cd.u.seg.layer || null, start: -1, end: -1,
          ordAt: cd.u.seg.start + (cd.u.o.bbox[0] / Math.max(1, pageW)) * 0.5, glyphHole: it.hole, glyphChar: char, glyphKey: key
        };
        if (!it.hole) seg.textLabel = cd.label.bbox.slice();
        if (cd.metrics) seg.glyphMetrics = cd.metrics;
        made.push(seg);
      }
      cd.u.o.outlined = true; glyphs++;
    }
    // a text object whose every piece was drawn is out of the page's text; a block with letters and labels together keeps its labels
    for (const s of texts) { if (s.pieces && s.pieces.length > 1) { if (s.pieces.every(p => p.outlined)) s.outlined = true; } }
    /* 5b · letters set INSIDE a piece (HEARTKEY_NECKLACE_A…Z, Paul 15 Oct 2026: a bold letter in the heart of each key, live text on the LABELS layer). Rule 5 keeps such a glyph as text, because on every other master a glyph
       on a closed cut outline is sample text for the piece (the initial on a disc), and a glyph under 20 pt is no design of its own (these are 16.4 pt). The outline of every dark single glyph of 12 pt or more that no label
       claimed is kept here as DATA, no segment is made, and nothing changes for a master that does not use it: labelCharms hands it to the charm whose SKU ends in that very character AND that holds the glyph inside its
       outline, and only then does integrateRings weld it into the cut line (section 6c). */
    const inlays = [];
    for (const cd of cands) {
      if (!cd.items || cd.label) continue;
      const ch = cd.u.o.str != null ? String(cd.u.o.str).trim() : ""; if (!/^[A-Za-z0-9]$/.test(ch)) continue;
      inlays.push({ char: ch, ink: cd.ink.slice(), items: cd.items.map(it => ({ sub: it.sub, bbox: it.bbox.slice(), hole: !!it.hole })) });
    }
    if (!glyphs && !kept.size && !inlays.length) return null;
    for (const seg of made) { seg.index = segs.length; segs.push(seg); }
    // 6 · captions: a word over a row of the drawn glyphs names the row ("LEFT", "MIDDLE", "RIGHT"); it is no SKU and no charm
    const captions = [];
    const drawn = cands.filter(c => c.label && c.items);
    if (drawn.length >= 3) try { for (const lb of labels) {
      if (takenLab.has(lb) || lb.u.o.outlined) continue;
      const row = drawn.filter(c => { const gap = lb.bbox[1] - c.ink[3]; return gap >= -2 && gap <= 40; });
      if (row.length < 3 || lb.h > 0.5 * (row[0].ink[3] - row[0].ink[1])) continue;
      const x0 = Math.min(...row.map(c => c.ink[0])), x1 = Math.max(...row.map(c => c.ink[2]));
      if (lb.cx < x0 || lb.cx > x1 || ownedByVector(lb, 0)) continue;
      lb.u.o.caption = true; captions.push({ str: String(lb.u.o.str).trim(), bbox: lb.bbox.slice() });
    } } catch (_) { /* a caption that cannot be told is left as the text it is */ }
    return { converted: glyphs, contours: made.length, kept: [...kept.values()].sort((a, b) => b.n - a.n), captions, inlays };
  }

  /** What a run says about the live text of a master (the same words in the Master tab, the server job and the local script): [{ kind: "info" | "warn", text }]. */
  function liveTextNotes(parsed) {
    const td = parsed && parsed.textDesign, out = [];
    if (!td) return out;
    if (td.converted) out.push({ kind: "info", text: `${td.converted} letter(s) drawn as live text (a font, one glyph per text object, a SKU label under each) were read as outlines: ${td.contours} cut line(s), every counter a hole of its own letter` });
    for (const k of td.kept || []) out.push({ kind: "warn", text: `live text could not be drawn as outlines: font ${k.font}${k.why ? " (" + k.why + ")" : ""}${k.n ? `, ${k.n} piece(s) stay text` : ""}` });
    if ((td.captions || []).length) out.push({ kind: "info", text: `${td.captions.length} word(s) written over the rows of letters name the row and are no SKU: ${td.captions.slice(0, 8).map(c => "“" + c.str + "”").join(", ")}` });
    return out;
  }
  /** What the Master tab, the server route and the local indexer say about labelCharms' `onDesign` (words written on a design that has its own SKU), the same words on every route; null when there are none. */
  function onDesignNote(onDesign, max) {
    const list = onDesign || []; if (!list.length) return null;
    const by = new Map(); for (const w of list) { if (!by.has(w.on)) by.set(w.on, []); by.get(w.on).push(w.str); }
    const shown = [...by].slice(0, max || 12).map(([sku, ws]) => `“${ws.join(" ").slice(0, 40)}” on ${sku}`).join(", ");
    return `${list.length} word(s) written on ${by.size} design(s) with a SKU of their own are its live text, not SKUs: as sample text they are left out of its library file (outline them in Illustrator if they are part of the design): ${shown}${by.size > (max || 12) ? " …" : ""}`;
  }

  /* ═══ 4 · parseSource ══════════════════════════════════════════════════ */
  async function parseSource(bytes, name) {
    const { PDFDocument, PDFName } = L();
    if (!isPdfBytes(bytes)) {
      const head = new TextDecoder("latin1").decode(bytes.subarray(0, 64));
      const legacy = /^%!PS-Adobe/.test(head);
      throw new Error(legacy
        ? `${name}: this .ai was saved without PDF compatibility (PostScript-only). Re-save in Illustrator with "Create PDF Compatible File" on.`
        : `${name}: not a PDF-compatible .ai or .pdf file.`);
    }
    let doc;
    try { doc = await PDFDocument.load(bytes, { ignoreEncryption: true, updateMetadata: false }); }
    catch (e) { throw new Error(`${name}: could not read the PDF structure (${e.message || e}).`); }
    if (!doc.getPageCount()) throw new Error(`${name}: no pages.`);
    const page = doc.getPage(0);
    const mb = page.getMediaBox();
    const ab = (() => { try { return page.getArtBox(); } catch (_) { return null; } })();
    const content = pageContentBytes(doc, page);
    const resNode = page.node.Resources();
    const { resolve, spaces, layers, fonts } = makeResolver(doc, resNode);
    const { segs, inner } = interpret(content, resolve, [1, 0, 0, 1, 0, 0], 0, spaces, layers, fonts);
    segs.forEach((s, i) => { s.index = i; });
    // Flatten form children for detection/grouping with a pointer to their top-level segment
    const nested = [];
    segs.forEach(s => { if (s.kind === "xobj" && s.children) s.children.forEach(k => { k.parent = s.index; nested.push(k); }); });
    closeNearlyClosed(segs); closeNearlyClosed(nested);
    let glyph = null; try { const sj = doc.getSubject(); if (sj && sj.charCodeAt(0) === 123 && sj.indexOf('"glyph"') > 0) { const o = JSON.parse(sj); if (o && o.glyph && typeof o.glyph === "object") glyph = o.glyph; } } catch (_) { /* an ordinary file has no such Subject */ }
    const counts = { paths: segs.filter(s => s.kind === "path").length + nested.filter(s => s.kind === "path").length, top: segs.length, xobjects: segs.filter(s => s.kind === "xobj").length, text: segs.filter(s => s.kind === "text").length };
    // live text that is the design (a glyph per text object with its SKU label under it) is drawn as outlines here, once, and only then (section 3c); a page without such text is returned exactly as it always was
    let textDesign = null; try { textDesign = liftTextDesigns(segs, nested, mb.width, mb.height); } catch (e) { textDesign = { converted: 0, contours: 0, kept: [{ font: "the page", why: String(e && e.message || e).slice(0, 120), n: 0 }], captions: [] }; }
    return {
      name, bytes, doc, page,
      pageCount: doc.getPageCount(), pageW: mb.width, pageH: mb.height, mediaBox: [mb.x, mb.y, mb.x + mb.width, mb.y + mb.height],
      artBox: ab ? [ab.x, ab.y, ab.x + ab.width, ab.y + ab.height] : null,
      rotate: (() => { try { return page.getRotation().angle || 0; } catch (_) { return 0; } })(),
      content, segments: segs, nested, inner,
      counts,
      ...(textDesign ? { textDesign } : {}),
      ...(glyph ? { glyph } : {})                                    // (a per-SKU file of a letter drawn from live text says where its baseline is; the page's copy of a parse has no doc, so it is here too)
    };
  }

  /* ═══ 4b · a cut line drawn closed, but never closed ═══════════════════
     Illustrator writes a closed path with `h`. A path the artist drew by clicking back on its first point, or one that a
     tool left with its ends a hair apart, has no `h`, and the interpreter only calls it closed when the ends meet within
     0.05 pt. DACHSHUND_88528 (HUGGIE) is the case: its black body on CUT ends 0.09 pt (0.03 mm) from where it starts. It was
     not a closed stroke, so it was no cut line and no outline candidate; the charm group was its cyan jump ring alone, the
     body fell out as an orphan (it is more than three times the ring's box) and the engraving drawn on it hung loose around
     the ring ("0 holes", a ring and a few red strokes). The same drawing in the plain Dachshund had no outline at all and its
     label found no charm, so that SKU was never indexed. 32 strokes of that kind are in the three masters (18 of them bodies).
     Rule: a stroked, unfilled path on a cut layer (or with no layer role) whose every subpath is closed, or ends within
     NEAR_CLOSED_MAX_PT of its start and within NEAR_CLOSED_FRAC of its own length, is closed. The gap stays recorded in
     `nearClosed`; the subpath gets its `h`, so nesting, silhouettes and holes read it as the closed outline it was drawn as.
     The same goes for the open subpaths of one compound path whose ends meet each other (an open run of the body and its closing
     chord as the next subpath): they are joined into one closed subpath. The bytes of the master are untouched (the per-SKU
     writer copies the original operators). A larger gap is a real opening and stays open (the indexer reports it as "open
     outline"). Engraving layers are never touched. */
  const NEAR_CLOSED_MAX_PT = 1.0, NEAR_CLOSED_FRAC = 0.05;
  function subpathEnds(sub) {
    if (!sub || !sub.length || sub[0][0] !== "m") return null;
    const first = sub[0][1]; let last = first, len = 0;
    for (const o of sub) {
      if (o[0] === "l") { len += Math.hypot(o[1][0] - last[0], o[1][1] - last[1]); last = o[1]; }
      else if (o[0] === "c") {   // the control polygon bounds the curve from above; it is only the scale of the 5 % test
        len += Math.hypot(o[1][0] - last[0], o[1][1] - last[1]) + Math.hypot(o[2][0] - o[1][0], o[2][1] - o[1][1]) + Math.hypot(o[3][0] - o[2][0], o[3][1] - o[2][1]); last = o[3];
      }
    }
    return { first, last, len, gap: Math.hypot(first[0] - last[0], first[1] - last[1]), closed: sub.some(o => o[0] === "h") };
  }
  /** The same subpath drawn the other way round (Béziers keep their shape: handles swap). */
  function reverseSub(sub) {
    const segs = sub.filter(o => o[0] !== "h"), pts = [segs[0][1]];
    for (let i = 1; i < segs.length; i++) pts.push(segs[i][0] === "c" ? segs[i][3] : segs[i][1]);
    const out = [["m", pts[pts.length - 1]]];
    for (let i = segs.length - 1; i >= 1; i--) out.push(segs[i][0] === "c" ? ["c", segs[i][2], segs[i][1], pts[i - 1]] : ["l", pts[i - 1]]);
    return out;
  }
  /** Loops made of the open subpaths of ONE compound path whose ends meet each other (the body is an open run and its closing
      chord is the next subpath: the chicken of RUNNING_73848 and the bars of the customs master). Returns the joined, closed
      subpaths and the widest join, or null when any open subpath does not end up in a closed loop. */
  function joinOpenSubpaths(open) {
    const pts = []; open.forEach((o, i) => { pts.push({ i, k: 0, p: o.e.first }, { i, k: 1, p: o.e.last }); });
    const mate = pt => { let best = null, bd = NEAR_CLOSED_MAX_PT; for (const q of pts) { if (q.i === pt.i) continue; const d = Math.hypot(q.p[0] - pt.p[0], q.p[1] - pt.p[1]); if (d <= bd) { bd = d; best = q; } } return best; };
    const done = new Set(), loops = []; let widest = 0;
    for (let i0 = 0; i0 < open.length; i0++) {
      if (done.has(i0)) continue;
      const chain = [{ i: i0, rev: false }]; const seen = new Set([i0]); let enterK = 0, cur = i0, closedAt = null;
      for (;;) {
        const exit = pts.find(q => q.i === cur && q.k !== enterK), m = exit && mate(exit);
        if (!m) return null;
        if (m.i === i0) { closedAt = Math.hypot(m.p[0] - open[i0].e.first[0], m.p[1] - open[i0].e.first[1]); if (m.k !== 0 || closedAt > NEAR_CLOSED_MAX_PT) return null; widest = Math.max(widest, Math.hypot(exit.p[0] - m.p[0], exit.p[1] - m.p[1])); break; }
        if (seen.has(m.i)) return null;
        widest = Math.max(widest, Math.hypot(exit.p[0] - m.p[0], exit.p[1] - m.p[1]));
        seen.add(m.i); chain.push({ i: m.i, rev: m.k === 1 }); cur = m.i; enterK = m.k;
      }
      if (chain.length < 2) return null;
      let joined = null;
      for (const c of chain) {
        const sub = open[c.i].sub, part = c.rev ? reverseSub(sub) : sub.filter(o => o[0] !== "h");
        if (!joined) joined = part.slice(); else { const end = joined[joined.length - 1], at = end[0] === "c" ? end[3] : end[1]; if (Math.hypot(at[0] - part[0][1][0], at[1] - part[0][1][1]) > 1e-6) joined.push(["l", part[0][1]]); joined.push(...part.slice(1)); }
      }
      joined.push(["h"]); loops.push({ at: Math.min(...chain.map(c => open[c.i].i)), sub: joined }); chain.forEach(c => done.add(c.i));
    }
    return { loops, widest };
  }
  function closeNearlyClosed(list) {
    let n = 0;
    for (const s of list || []) {
      if (!s || s.kind !== "path" || s.closed || !s.stroke || s.fill || !s.subpaths || !s.subpaths.length) continue;
      if (pathRole(s) === "artwork") continue;
      const ends = s.subpaths.map(subpathEnds);
      if (ends.some(e => !e)) continue;
      const nearly = e => e.closed || (e.gap <= NEAR_CLOSED_MAX_PT && e.gap <= NEAR_CLOSED_FRAC * e.len);
      const open = []; s.subpaths.forEach((sub, i) => { if (!nearly(ends[i])) open.push({ i, sub, e: ends[i] }); });
      let gap = Math.max(0, ...ends.filter((e, i) => nearly(e) && !e.closed).map(e => e.gap)), subs = s.subpaths.map((sub, i) => ({ at: i, sub }));
      // An open subpath that only RETRACES the edge of a closed subpath of the same path draws nothing the closed one does not: it is no opening. The "Tiny Bar_7427" of the 14 Oct 2026
      // SKU file is one path of a closed bar with its two ring holes AND a straight 40 pt run along the bar's top edge; that one open run made the whole path "not closed", so the bar was
      // no outline, had no charm, and its label was an orphan (the bar's lines even went into the charm nearest to it). The retracing run is set aside (in memory only: the writer copies the master's own operators).
      const retraced = new Set();
      if (open.length && open.length < s.subpaths.length) {
        const closedSubs = s.subpaths.filter((sub, i) => nearly(ends[i])), polys = flatten({ subpaths: closedSubs }, 12);
        for (const o of open) if (retracesEdge(o.sub, polys)) retraced.add(o.i);
        if (retraced.size) { for (let k = open.length - 1; k >= 0; k--) if (retraced.has(open[k].i)) open.splice(k, 1); subs = subs.filter(x => !retraced.has(x.at)); }
      }
      if (open.length) {
        if (open.length < 2) continue;                                       // one run whose ends are really apart is an opening, not a loop
        const j = joinOpenSubpaths(open); if (!j) continue;
        const openAt = new Set(open.map(o => o.i)); subs = subs.filter(x => !openAt.has(x.at)).concat(j.loops).sort((x, y) => x.at - y.at);
        gap = Math.max(gap, j.widest);
      }
      const out = subs.map(x => x.sub);
      out.forEach((sub, i) => { if (!sub.some(o => o[0] === "h")) sub.push(["h"]); });
      s.subpaths = out; s.nearClosed = gap; s.closed = true; if (retraced.size) s.retraced = retraced.size; n++;
    }
    return n;
  }
  /** An open subpath whose every point (its vertices and the middle of each run) lies within `tol` pt of the edge polygons `polys`. */
  function retracesEdge(sub, polys, tol) {
    tol = tol || 0.4; if (!polys.length) return false;
    const mine = flatten({ subpaths: [sub] }, 8); if (!mine.length) return false;
    for (const poly of mine) for (let i = 0; i < poly.length; i++) {
      if (distToPolys(poly[i][0], poly[i][1], polys) > tol) return false;
      if (i + 1 < poly.length && distToPolys((poly[i][0] + poly[i + 1][0]) / 2, (poly[i][1] + poly[i + 1][1]) / 2, polys) > tol) return false;
    }
    return true;
  }

  /* ═══ 5 · grouping ═════════════════════════════════════════════════════ */
  /* Geometry helpers: flatten a segment's subpaths to polylines, test points
     against them (even-odd), and measure point-to-outline distance. Bounding
     boxes are only a last resort — a small charm parked in the empty corner
     of a round charm's box is NOT inside it, and a jump ring drawn beside a
     body IS part of it. */
  function flatten(seg, steps) {
    steps = steps || 8; const polys = [];
    for (const sub of seg.subpaths || []) {
      let poly = [], cur = null;
      for (const sg of sub) {
        if (sg[0] === "m") { if (poly.length > 1) polys.push(poly); poly = [sg[1]]; cur = sg[1]; }
        else if (sg[0] === "l") { poly.push(sg[1]); cur = sg[1]; }
        else if (sg[0] === "c" && cur) { const [a, b, c] = [sg[1], sg[2], sg[3]]; for (let i = 1; i <= steps; i++) { const t = i / steps, u = 1 - t; poly.push([u * u * u * cur[0] + 3 * u * u * t * a[0] + 3 * u * t * t * b[0] + t * t * t * c[0], u * u * u * cur[1] + 3 * u * u * t * a[1] + 3 * u * t * t * b[1] + t * t * t * c[1]]); } cur = c; }
      }
      if (poly.length > 1) polys.push(poly);
    }
    return polys;
  }
  function pointInPolys(x, y, polys) { // even-odd across all closed subpaths
    let inside = false;
    for (const poly of polys) for (let i = 0, j = poly.length - 1; i < poly.length; j = i++) {
      const xi = poly[i][0], yi = poly[i][1], xj = poly[j][0], yj = poly[j][1];
      if ((yi > y) !== (yj > y) && x < (xj - xi) * (y - yi) / (yj - yi) + xi) inside = !inside;
    }
    return inside;
  }
  function distToPolys(x, y, polys) {
    let best = Infinity;
    for (const poly of polys) for (let i = 0, j = poly.length - 1; i < poly.length; j = i++) {
      const ax = poly[j][0], ay = poly[j][1], bx = poly[i][0], by = poly[i][1];
      const dx = bx - ax, dy = by - ay, L = dx * dx + dy * dy;
      const t = L ? Math.max(0, Math.min(1, ((x - ax) * dx + (y - ay) * dy) / L)) : 0;
      const px = ax + t * dx - x, py = ay + t * dy - y; const d = px * px + py * py; if (d < best) best = d;
    }
    return Math.sqrt(best);
  }
  /** Sample points that represent a segment: its own polyline points, or box corners+centre. */
  function samples(seg, polysCache) {
    if (seg.kind === "path") { const polys = polysCache.get(seg) || flatten(seg, 4); polysCache.set(seg, polys); const pts = polys.flat(); if (pts.length > 60) { const step = Math.ceil(pts.length / 60); return pts.filter((_, i) => i % step === 0); } return pts; }
    const b = seg.bbox; return [[(b[0] + b[2]) / 2, (b[1] + b[3]) / 2], [b[0], b[1]], [b[2], b[1]], [b[2], b[3]], [b[0], b[3]]];
  }
  const insideFrac = (pts, polys) => pts.length ? pts.filter(p => pointInPolys(p[0], p[1], polys)).length / pts.length : 0;
  const minDist = (pts, polys) => { let d = Infinity; for (const p of pts) { const v = distToPolys(p[0], p[1], polys); if (v < d) d = v; } return d; };

  /* ═══ 5-marker · marker content: what the artist drew BESIDE a charm, not ON it ═════════════════════════════════
     A master carries notes for people next to each charm: a size badge (a gradient chip with the hoop size written on it,
     LABELS layer), a dimension callout (a grey "12 mm" with the two thin grey bracket lines that measure it), a remark
     ("necklace + choker", "FRONT", "OPTION A"), an example name beside a font choice. None of it is on the piece: it can
     never be cut or engraved. The grouping used to take whatever sat within a few points of an outline as that charm's
     detail, and the viewers have no font or gradient to paint, so each such object was drawn as a grey placeholder box,
     stretched the charm's size and silhouette, took room on the sheet and was written into the per-SKU file and the sheet.
     The rule: a text, gradient (`sh`) or image object whose box lies wholly outside the piece (the outline's box joined with
     its closed cut-outs and attached rings) is a marker, and so is such an object that only grazes the piece (under half of
     its own box over it) when it is a measurement, a grey or pale-cyan note, on the LABELS layer, or too long to be written on it; a thin grey open bracket outside
     the piece is a dimension line. Text and drawings that are on the piece (engraving text, an image engraved inside) stay. */
  const MEASURE = /\d\s*(?:mm|cm)(?![a-z])|(?:^|[\s(])\d+(?:\.\d+)?\s*(?:in|inch|inches)(?![a-z])/i;
  const greyRGB = c => !!c && (Math.max(c[0], c[1], c[2]) - Math.min(c[0], c[1], c[2])) <= 0.03;
  /** The colours these masters write notes in: mid and light greys, and the pale cyan of the ring marks (engraving text is blue or black). */
  const noteRGB = c => !!c && ((greyRGB(c) && c[0] >= 0.4 && c[0] <= 0.92) || (c[0] >= 0.25 && c[0] <= 0.45 && c[1] >= 0.74 && c[1] <= 0.9 && c[2] >= 0.78 && c[2] <= 0.92));
  function overlapFrac(a, b) {          // share of box a that lies over box b (a box with no area counts by its centre)
    const w = a[2] - a[0], h = a[3] - a[1];
    if (w <= 1e-6 || h <= 1e-6) { const cx = (a[0] + a[2]) / 2, cy = (a[1] + a[3]) / 2; return cx >= b[0] && cx <= b[2] && cy >= b[1] && cy <= b[3] ? 1 : 0; }
    const iw = Math.min(a[2], b[2]) - Math.max(a[0], b[0]), ih = Math.min(a[3], b[3]) - Math.max(a[1], b[1]);
    return iw > 0 && ih > 0 ? (iw * ih) / (w * h) : 0;
  }
  /** A dimension line: one thin, grey, open stroke of at most four straight segments (a bracket or a tick), short sided. */
  function isDimensionLine(s) {
    if (s.kind !== "path" || !s.stroke || s.fill || s.closed || !s.subpaths || s.subpaths.length !== 1 || !s.bbox) return false;
    const sub = s.subpaths[0]; if (sub.some(x => x[0] === "c" || x[0] === "h") || sub.filter(x => x[0] !== "m").length > 4) return false;
    const c = s.strokeRGB; if (!greyRGB(c) || c[0] < 0.4 || c[0] > 0.95) return false;
    return (s.lwPt || 0) <= 0.4 && Math.min(s.bbox[2] - s.bbox[0], s.bbox[3] - s.bbox[1]) <= 6;
  }
  /** Why a member of a charm is marker content, or null when it belongs to the piece. `piece` is the box of the piece and
      `polys` the flattened outline, which decides a dimension line (it lies against the edge of the box, never inside). */
  function markerReason(m, piece, polys) {
    if (!m.bbox) return null;
    const grazing = overlapFrac(m.bbox, piece), onLabels = /^labels?$/i.test(String(m.layer || ""));
    if (m.kind === "text") {
      const str = String(m.str || ""), measure = MEASURE.test(str);
      const note = measure || onLabels || noteRGB(m.fillRGB);
      const longer = Math.max(m.bbox[2] - m.bbox[0], m.bbox[3] - m.bbox[1]) > 1.5 * Math.max(piece[2] - piece[0], piece[3] - piece[1]);   // too long to be written on the piece
      if (grazing < 0.1 || (grazing < 0.5 && (note || longer))) return measure ? "dimension text" : onLabels && /^[\d\s.]*$/.test(str) ? "size badge text" : "note text";
      return null;
    }
    if (m.kind === "shading") return grazing < 0.5 ? (onLabels ? "size badge (gradient)" : "gradient object") : null;
    if (m.kind === "image" || (m.kind === "xobj" && !(m.children && m.children.length))) return grazing < 0.5 ? "image or form object" : null;
    if (isDimensionLine(m)) { const pts = samples(m, new Map()); if (!polys || insideFrac(pts, polys) < 0.5) return "dimension line"; }
    // Outlined lettering: a note or size badge whose letters were converted to shapes ("Cut/&Solid", "2") on the LABELS layer
    // and stands beside the piece. The far fallback pulled such letters into the nearest charm, which then drew them.
    if (onLabels && m.kind === "path" && m.fill && !m.stroke && grazing < 0.1) return "note lettering";
    return null;
  }
  /** Take every marker out of a charm's members and out of its box; returns the markers taken. */
  function takeMarkers(c) {
    const b = c.outline.bbox; let piece = b.slice();
    for (const m of c.members) if (m !== c.outline && m.kind === "path" && m.closed && m.bbox && isCutLine(m)) piece = bbUnion(piece, m.bbox);
    const polys = flatten(c.outline, 8), taken = [], keep = [];
    for (const m of c.members) { const why = m === c.outline ? null : markerReason(m, piece, polys); if (why) { m.marker = why; taken.push({ seg: m, charm: c.index, why }); } else keep.push(m); }
    if (taken.length) {
      c.members = keep; c.extras = (c.extras || []).filter(x => keep.includes(x));
      c.bbox = keep.reduce((a, m) => bbUnion(a, m.bbox), null) || c.outline.bbox.slice();
    }
    return taken;
  }

  /**
   * opts: { minPt (default 6), darkMax (0.35 luminance), framePct (0.8), touchPt (2.5) }
   * A charm = one outline segment + every other segment assigned to it.
   */
  function groupCharms(parsed, opts) {
    opts = Object.assign({ minPt: 6, darkMax: 0.35, framePct: 0.8, touchPt: 2.5, nearPt: 6, ringMaxPt: 13 }, opts || {});
    // Illustrator writes a group's objects contiguously, so the content-stream order is the artist's grouping.
    // Every drawable gets a stream position; a form's children take their Do's position (kept in child order).
    const ordOf = new Map();
    for (const s of parsed.segments) if (s.bbox) ordOf.set(s, s.ordAt != null ? s.ordAt : s.start);   // (a letter drawn from live text has no bytes: it stands where its text object stood)
    for (const s of parsed.segments) if (s.kind === "xobj" && s.children && s.children.length) { const n = s.children.length; s.children.forEach((k, i) => ordOf.set(k, s.start + (i + 1) / (n + 1))); }
    const ord = s => (ordOf.has(s) ? ordOf.get(s) : (s.start || 0));
    const pageArea = parsed.pageW * parsed.pageH;
    const all = parsed.segments.concat(parsed.nested);
    // Frames are never charm material: page-sized paths of any colour, and any closed
    // rectangle that encloses two or more outline candidates (a sheet box drawn into a
    // larger artboard). The design document's "never draw the sheet outline into a
    // silhouette probe" trap — the first live sheet hit it.
    const preDrawable = all.filter(s => s.bbox && s.kind !== "clip" && s.kind !== "noop" && !s.outlined && !(s.kind === "xobj" && s.children && s.children.length));   // (a text object drawn as outlines is the outlines now: section 3c)
    const achromatic0 = c => c && (Math.max(c[0], c[1], c[2]) - Math.min(c[0], c[1], c[2])) <= 0.15;
    // An outline drawn as several open strokes whose ends meet (a bar from a U-shape plus a line) is one closed outline.
    // Chain single-subpath achromatic open strokes by coincident endpoints; a fully closed chain becomes a synthetic
    // outline whose real parts stay the charm's members (the writer copies the parts; the synthetic path is geometry only).
    const chainable = s => s.kind === "path" && s.stroke && !s.closed && pathRole(s) !== "artwork" && (pathRole(s) === "cut" || achromatic0(s.strokeRGB)) && s.subpaths;
    const chain1 = chainOpenStrokes(preDrawable.filter(s => chainable(s) && s.subpaths.length === 1), 1.0);
    // Second pass, only for strokes the first pass left alone: an outline cut in two open pieces whose ends are a hair too far apart for the first
    // pass, or whose piece also holds a closed hole (see "an outline drawn in two open pieces"). It never touches a chain the first pass made.
    const taken1 = new Set(); for (const ch of chain1) for (const part of ch.parts) taken1.add(part);
    const chain2 = chainOpenStrokes(preDrawable.filter(s => chainable(s) && !taken1.has(s) && openSubOf(s) >= 0), SPLIT_OUTLINE_TOL_PT, { openSub: openSubOf, minSide: opts.minPt, maxParts: SPLIT_OUTLINE_MAX_PARTS });
    const chained = chain1.concat(chain2);
    const partOf = new Map(); for (const ch of chained) for (const part of ch.parts) partOf.set(part, ch);
    const cand0 = preDrawable.concat(chained).filter(s => s.kind === "path" && isCutLine(s) && (s.bbox[2] - s.bbox[0]) >= opts.minPt && (s.bbox[3] - s.bbox[1]) >= opts.minPt);
    const isRectLike = s => s.kind === "path" && s.closed && s.subpaths.length === 1 && s.subpaths[0].filter(x => x[0] !== "h").length <= 5 && !s.subpaths[0].some(x => x[0] === "c");
    const encloses = (box, s) => s.bbox[0] >= box[0] - 0.5 && s.bbox[1] >= box[1] - 0.5 && s.bbox[2] <= box[2] + 0.5 && s.bbox[3] <= box[3] + 0.5;
    const frames = preDrawable.filter(s => s.kind === "path" && (bbArea(s.bbox) >= pageArea * opts.framePct ||
      (isRectLike(s) && cand0.filter(c => c !== s && encloses(s.bbox, c)).length >= 2)));
    const drawable = preDrawable.filter(s => !frames.includes(s));
    for (const ch of chained) ordOf.set(ch, Math.min(...ch.parts.map(ord)));
    const drawableWithChains = drawable.concat(chained.filter(ch => !frames.includes(ch)));
    // An outline is a closed, achromatic stroke (black, grey OR white — the reference
    // sheet strokes one charm in white). Coloured strokes are engraving detail.
    const achromatic = c => c && (Math.max(c[0], c[1], c[2]) - Math.min(c[0], c[1], c[2])) <= 0.15;
    // A solid dark shape with no stroke (an anchor, a star) is cut along its fill edge: it is an outline too.
    // Largest-first containment below turns a dark fill that sits inside a stroked outline back into a detail.
    /* A body thinner than minPt that carries its hoop at one end is still the charm's body (Rune_Huggie_Charm-10, 15 Oct 2026: a straight bar 5.7 pt wide with its ring on top). Left under minPt it was no outline,
       so the 9 pt ring became the charm's outline, the bar a member hanging 21 pt below it, and the SKU label under the bar was "no charm above". The rule is narrow on purpose: a closed CUT line, at least half of minPt
       wide and three times minPt long, with a ring-sized closed cut line (one or two subpaths, wider than the body) touching it at one end. Any other thin path stays what it was. */
    let hoopBoxes = null;
    const hoopsOnPage = () => hoopBoxes || (hoopBoxes = preDrawable.filter(r => r.kind === "path" && r.closed && r.bbox && isCutLine(r) && r.subpaths && r.subpaths.length <= 2 && r.subpaths.every(sp => sp.length <= 20) &&
      Math.min(r.bbox[2] - r.bbox[0], r.bbox[3] - r.bbox[1]) >= opts.minPt && Math.max(r.bbox[2] - r.bbox[0], r.bbox[3] - r.bbox[1]) <= opts.ringMaxPt).map(r => r.bbox));
    const thinBodyWithHoop = s => {
      const b = s.bbox, w = b[2] - b[0], h = b[3] - b[1], lo = Math.min(w, h), hi = Math.max(w, h);
      if (!(lo >= opts.minPt / 2 && lo < opts.minPt && hi >= 3 * opts.minPt) || !isCutLine(s)) return false;
      const tall = h >= w;
      return hoopsOnPage().some(r => {
        const rw = r[2] - r[0], rh = r[3] - r[1]; if (rw <= lo && rh <= lo) return false;
        if (r[2] < b[0] - 1 || r[0] > b[2] + 1 || r[3] < b[1] - 1 || r[1] > b[3] + 1) return false;
        const mid = tall ? (r[1] + r[3]) / 2 : (r[0] + r[2]) / 2, lo0 = tall ? b[1] : b[0], hi0 = tall ? b[3] : b[2], span = tall ? rh : rw;
        return mid >= hi0 - span || mid <= lo0 + span;
      });
    };
    const isOutline = s => s.kind === "path" && s.closed && ((s.bbox[2] - s.bbox[0]) >= opts.minPt && (s.bbox[3] - s.bbox[1]) >= opts.minPt || thinBodyWithHoop(s)) &&
      (isCutLine(s) || (pathRole(s) !== "artwork" && !s.stroke && s.fill && lum(s.fillRGB) <= opts.darkMax));
    let frame = frames.length ? frames.reduce((a, b) => bbArea(b.bbox) > bbArea(a.bbox) ? b : a) : null;
    const polysCache = new Map();
    const polysOf = s => { let p = polysCache.get(s); if (!p) { p = flatten(s, 8); polysCache.set(s, p); } return p; };
    // A red outline left on the CUT layer INSIDE a black cut outline is engraving, not a hole. The laser engraves the red pen,
    // and the master draws it so: the bars of a cross, a tulip's petal line, a basketball's seams, a gear. The layer outranks
    // paint everywhere else (a red CUT outline that nothing black encloses is still a cut), so this is decided here, where the
    // enclosing cut line is known, and recorded as the shop's own engrave role: the cut list, the holes and the drawing all
    // follow it. A path the shop gave a role keeps it.
    {
      const redPen = c => !!c && c.length >= 3 && c[0] >= 0.7 && c[0] - Math.max(c[1], c[2]) >= 0.5;
      const reds = drawable.filter(s => s.kind === "path" && s.closed && s.stroke && !s.fill && !s.manufacturingRole && redPen(s.strokeRGB) && pathRole(s) === "cut" && s.bbox);
      if (reds.length) {
        const black = drawableWithChains.filter(s => isOutline(s) && !reds.includes(s) && !redPen(s.strokeRGB) && !(s.fill && !s.stroke && !achromatic(s.fillRGB)));
        for (const s of reds) {
          const pts = samples(s, polysCache);
          const around = black.filter(o => bbArea(o.bbox) > bbArea(s.bbox) && bbInter(s.bbox, o.bbox) && insideFrac(pts, polysOf(o)) >= 0.9);
          if (!around.length) continue;
          s.manufacturingRole = "engrave";
          // the edge of thin strips that run across the whole charm (a basketball's seams) is the edge of a hatched area: blue hatching, not a drawn line (see hatchStripOf)
          if (hatchStripOf(s, around.reduce((a, b) => bbArea(b.bbox) > bbArea(a.bbox) ? b : a), polysOf(s))) { s.manufacturingRole = "hatch"; s.hatchBlue = true; s.hatchStrip = true; }
        }
      }
    }
    // A body drawn on an engraving layer. Some masters keep a charm's black cut line on HATCH or ENGRAVE, with only its
    // jump ring on CUT, or nothing on CUT at all. Labelled artwork alone left such a charm as its 2 mm ring, which the
    // nest packed its neighbours over while the sheet drew the whole body, or with no outline. A closed black, grey or
    // white stroke on an artwork layer that no cut line holds, and that dwarfs every cut line it meets, is that body: it
    // takes the outline role (its ring then joins it as usual). An engraving border drawn around a cut body of about its
    // own size is not one, and neither is a straight-sided box.
    {
      const cut0 = drawableWithChains.filter(isOutline), bodies = [];
      const art = drawable.filter(s => s.kind === "path" && s.closed && s.stroke && achromatic(s.strokeRGB) && pathRole(s) === "artwork" &&
        (s.bbox[2] - s.bbox[0]) >= opts.minPt && (s.bbox[3] - s.bbox[1]) >= opts.minPt && bbArea(s.bbox) < pageArea * opts.framePct && !isRectLike(s))
        .sort((a, b) => bbArea(b.bbox) - bbArea(a.bbox));
      for (const s of art) {
        const pts = samples(s, polysCache);
        if (cut0.concat(bodies).some(c => bbInter(s.bbox, c.bbox) && insideFrac(pts, polysOf(c)) >= 0.6)) continue;
        if (cut0.some(c => bbInter(s.bbox, c.bbox) && bbArea(c.bbox) * 3 > bbArea(s.bbox))) continue;
        s.manufacturingRole = "outline"; bodies.push(s);
      }
    }
    let cands = drawableWithChains.filter(isOutline);
    let rule = "stroked-dark-closed";
    if (!cands.length) {
      rule = "filled-dark-closed";
      cands = drawable.filter(s => s.kind === "path" && pathRole(s) !== "artwork" && s.fill && s.closed && lum(s.fillRGB) <= opts.darkMax && bbArea(s.bbox) < pageArea * opts.framePct && (s.bbox[2] - s.bbox[0]) >= opts.minPt && (s.bbox[3] - s.bbox[1]) >= opts.minPt);
    }
    // 1 · outlines vs details: largest first; a candidate geometrically inside an
    //     accepted outline is a detail (hole, engraving frame, inner ring); a small
    //     candidate touching an accepted outline's stroke is an attached ring.
    // stroked outlines first (largest first), then solid dark shapes: a fill only stands alone when no stroked
    // outline holds or overlaps it (a compass's black fill can spill past its own stroked outline's box)
    const isFillCand = s => !s.stroke && s.fill;
    cands.sort((a, b) => (isFillCand(a) - isFillCand(b)) || (bbArea(b.bbox) - bbArea(a.bbox)));
    const outlines = [], merged = new Map();
    const largestArea = cands.length ? bbArea(cands[0].bbox) : 0;
    /* An attached ring: ring-sized, one simple subpath, and written next to its charm in the stream. Returns the outline it
       belongs to among `among`, or null. Used when the ring is met (against the outlines accepted so far) and again once every
       outline is known (a ring met before its host: a solid black body is only accepted after every stroked outline). */
    const ringHostOf = (s, pts, among) => {
      const maxDim = Math.max(s.bbox[2] - s.bbox[0], s.bbox[3] - s.bbox[1]);
      // (one or two subpaths, or three concentric circles: a washer drawn with its hole and the same ring written again: integrateRings' ringLike takes up to three, so a ring this reader let go as a charm of its own - the cyan 6.5 pt rings of the sneaker and the ballet shoe of the 14 Oct 2026 SKU file - was never welded)
      const ringLike = maxDim <= opts.ringMaxPt && (s.subpaths.length <= 2 || (s.subpaths.length === 3 && concentricCircles(s))) && s.subpaths.every(sp => sp.length <= 20);
      const small = ringLike && (bbArea(s.bbox) <= 0.12 * largestArea || maxDim <= 30);
      if (!small) return null;
      let bestD = Infinity, bestO = null, secondD = Infinity;
      for (const o of among) { const g = Math.max(opts.touchPt, opts.nearPt); const grown = [s.bbox[0] - g, s.bbox[1] - g, s.bbox[2] + g, s.bbox[3] + g]; if (!bbInter(grown, o.bbox)) continue; const d = minDist(pts, polysOf(o)); if (d < bestD) { secondD = bestD; bestD = d; bestO = o; } else if (d < secondD) secondD = d; }
      const touch = opts.touchPt + (s.lwPt || 0) / 2 + ((bestO && bestO.lwPt) || 0) / 2;
      // touching wins outright; a ring that merely floats near two outlines (an already-nested sheet fed back
      // in) attaches only when it is clearly closer to one of them — never to whichever neighbour is a hair nearer
      if (bestO && (bestD <= touch || (bestD <= Math.max(opts.touchPt, opts.nearPt) + touch && (secondD === Infinity || secondD >= 2 * Math.max(bestD, 0.5))))) {
        /* On a nested sheet fed back in, a ring can touch a neighbour's charm as well as its own: then the artist's
           order decides, and it belongs to the outline written beside it. But that gate must not run when there is
           nothing to disambiguate. A master drawn in layers writes every body, then every ring: a ring's stream
           neighbours are other rings, and gating on them detached every ring in the shop's library (entries came
           back with one member and no holes, and the nester packed bodies through rings it could not see). So:
           one outline within reach, geometry decides; two within touch, the stream decides. */
        const ambiguous = secondD <= touch;                    // only an outline that touches the ring as well competes with the one it sits on
        const big = cands.filter(c => Math.max(c.bbox[2] - c.bbox[0], c.bbox[3] - c.bbox[1]) > opts.ringMaxPt).sort((a, b) => ord(a) - ord(b));
        const o = ord(s); let prev = null, next = null; for (const c of big) { if (ord(c) < o) prev = c; else if (!next) next = c; }
        if (!ambiguous || bestO === prev || bestO === next || (!prev && !next)) return bestO;
        // the stream names neither (every ring is written after every body): the outline that holds more of the ring wins, then the nearer one
        let pick = null, pickF = -1, pickD = Infinity;
        for (const o2 of among) { const g = Math.max(opts.touchPt, opts.nearPt); if (!bbInter([s.bbox[0] - g, s.bbox[1] - g, s.bbox[2] + g, s.bbox[3] + g], o2.bbox)) continue; const d = minDist(pts, polysOf(o2)); if (d > touch) continue; const f = insideFrac(pts, polysOf(o2)); if (f > pickF + 0.05 || (Math.abs(f - pickF) <= 0.05 && d < pickD)) { pick = o2; pickF = f; pickD = d; } }
        return pick;
      }
      return null;
    };
    for (const s of cands) {
      const pts = samples(s, polysCache);
      let host = null;
      // innermost container wins: iterate smallest → largest among accepted outlines
      const byAreaAsc = outlines.slice().sort((a, b) => bbArea(a.bbox) - bbArea(b.bbox));
      for (const o of byAreaAsc) { if (!bbInter(s.bbox, o.bbox)) continue; if (insideFrac(pts, polysOf(o)) >= 0.6) { host = o; break; } }
      if (!host && isFillCand(s)) {
        // a solid shape overlapping a stroked outline is that charm's fill, not a charm of its own
        let bestO = null, bestR = 0;
        for (const o of outlines) { if (isFillCand(o) || !bbInter(s.bbox, o.bbox)) continue; const f = insideFrac(pts, polysOf(o)); if (f > bestR) { bestR = f; bestO = o; } }   // by real containment only: on a dense sheet boxes overlap, shapes do not
        if (bestO && bestR >= 0.3) host = bestO;
      }
      if (!host && s.glyphKey != null) host = outlines.find(o => o.glyphKey === s.glyphKey) || null;   // one letter drawn from live text is one charm: a piece of it that stands apart (a flourish, the tail of a Q) belongs to the letter's body (section 3c)
      if (!host) host = ringHostOf(s, pts, outlines);
      if (host) merged.set(s, host); else outlines.push(s);
    }
    // A ring met before its host: stroked outlines are all accepted before the solid black bodies, so a jump ring drawn
    // beside a solid body was kept as a charm of its own (the hoop then had nothing to weld to). Now that every outline is
    // known, a ring-sized outline that touches a body accepted after it joins that body.
    for (let i = 0; i < outlines.length; i++) {
      const s = outlines[i];
      if (Math.max(s.bbox[2] - s.bbox[0], s.bbox[3] - s.bbox[1]) > opts.ringMaxPt) continue;
      const later = outlines.slice(i + 1).filter(o => Math.max(o.bbox[2] - o.bbox[0], o.bbox[3] - o.bbox[1]) > opts.ringMaxPt && isFillCand(o));
      if (!later.length) continue;
      const host = ringHostOf(s, samples(s, polysCache), later);
      if (!host) continue;
      merged.set(s, host);
      for (const [k, v] of merged) if (v === s) merged.set(k, host);
      outlines.splice(i, 1); i--;
    }
    // 2 · every other drawable segment → the outline whose polygon holds most of its
    //     points; ties → smaller outline; then contact distance; then box overlap;
    //     then nearest centre within 24 pt; else orphan.
    const charms = outlines.map((o, i) => ({ index: i, outline: o, members: [], bbox: o.bbox.slice(), extras: [], layer: o.layer || null }));
    const byOutline = new Map(charms.map(c => [c.outline, c]));
    const orphans = [];
    // stream neighbours: the charms whose outlines were written just before and just after a segment
    const outlineByOrd = charms.slice().sort((a, b) => ord(a.outline) - ord(b.outline));
    const streamNeighbours = (s) => { const o = ord(s); let prev = null, next = null; for (const c of outlineByOrd) { if (ord(c.outline) < o) prev = c; else { next = c; break; } } return [prev, next].filter(Boolean); };
    const relation = (s, pts, c) => { const f = insideFrac(pts, polysOf(c.outline)); if (f >= 0.5) return { f, d: 0 }; const d = minDist(pts, polysOf(c.outline)); return { f, d }; };
    for (const s of drawable) {
      if (s === frame) continue;
      if (byOutline.has(s)) { byOutline.get(s).members.push(s); continue; }
      if (partOf.has(s)) { const ch = partOf.get(s); const c = byOutline.get(ch) || (merged.has(ch) ? byOutline.get(merged.get(ch)) : null); if (c) { c.members.push(s); c.bbox = bbUnion(c.bbox, s.bbox); continue; } }
      if (merged.has(s)) { const c = byOutline.get(merged.get(s)); c.members.push(s); c.bbox = bbUnion(c.bbox, s.bbox); continue; }
      if (s.glyphKey != null) { const gc = charms.find(c => c.outline.glyphKey === s.glyphKey); if (gc) { gc.members.push(s); gc.bbox = bbUnion(gc.bbox, s.bbox); continue; } }   // (a piece of a letter too small to be a charm of its own: section 3c)
      const pts = samples(s, polysCache);
      // 2a · the artist's grouping first: a detail belongs to the charm it was drawn with (the outline before or after
      //      it in the stream) whenever it sits inside or against that outline. Only when neither stream neighbour
      //      holds it does pure geometry decide — that is what stops a dense sheet's touching charms swapping details.
      {
        const nb = streamNeighbours(s).filter(c => bbInter([s.bbox[0] - opts.nearPt, s.bbox[1] - opts.nearPt, s.bbox[2] + opts.nearPt, s.bbox[3] + opts.nearPt], c.outline.bbox));
        let pick = null, pr = null;
        for (const c of nb) { const r = relation(s, pts, c); if (!pick || r.f > pr.f || (r.f === pr.f && r.d < pr.d)) { pick = c; pr = r; } }
        // by containment, or by touch when the detail fits within that outline's box (a 30 mm bar can touch a 13 mm charm; it is not part of it)
        const fitsIn = (c) => { const b = c.outline.bbox, g = opts.nearPt; return s.bbox[0] >= b[0] - g && s.bbox[1] >= b[1] - g && s.bbox[2] <= b[2] + g && s.bbox[3] <= b[3] + g; };
        if (pick && (pr.f >= 0.5 || (pr.d <= opts.touchPt + (s.lwPt || 0) / 2 && fitsIn(pick)))) { pick.members.push(s); pick.bbox = bbUnion(pick.bbox, s.bbox); continue; }
      }
      // something far bigger than any outline it could belong to is not a detail of it (a guide, a stray frame)
      const biggestNear = charms.filter(c => bbInter(s.bbox, c.outline.bbox)).reduce((m, c) => Math.max(m, bbArea(c.outline.bbox)), 0);
      if (bbArea(s.bbox) > 3 * biggestNear && biggestNear > 0) { orphans.push(s); continue; }
      const near = charms.filter(c => bbInter([s.bbox[0] - opts.touchPt, s.bbox[1] - opts.touchPt, s.bbox[2] + opts.touchPt, s.bbox[3] + opts.touchPt], c.outline.bbox));
      let best = null, bestF = 0;
      for (const c of near) { const f = insideFrac(pts, polysOf(c.outline)); if (f > bestF || (f === bestF && f > 0 && best && bbArea(c.outline.bbox) < bbArea(best.outline.bbox))) { best = c; bestF = f; } }
      if (!best || bestF < 0.5) {
        let bestD = Infinity, bestC = null;
        for (const c of near) { const d = minDist(pts, polysOf(c.outline)); if (d < bestD) { bestD = d; bestC = c; } }
        if (bestC && bestD <= opts.touchPt + (s.lwPt || 0) / 2) { best = bestC; bestF = 1; }
      }
      if (!best || bestF <= 0) {
        const a = bbArea(s.bbox); let bestR = 0;
        for (const c of near) { const it = bbInter(s.bbox, c.outline.bbox); const r = it ? (a > 1e-6 ? bbArea(it) / a : 1) : 0; if (r > bestR) { bestR = r; best = c; } }
        if (bestR <= 0) best = null;
      }
      if (best) { best.members.push(s); best.bbox = bbUnion(best.bbox, s.bbox); continue; }
      const cx = (s.bbox[0] + s.bbox[2]) / 2, cy = (s.bbox[1] + s.bbox[3]) / 2;
      let nearC = null, nd = 24;
      for (const c of charms) { const d = distToPolys(cx, cy, polysOf(c.outline)); if (d < nd) { nd = d; nearC = c; } }
      if (nearC) { nearC.members.push(s); nearC.bbox = bbUnion(nearC.bbox, s.bbox); nearC.extras.push(s); } else orphans.push(s);
    }
    // Marker content (size badges, dimension callouts, notes) lies beside a charm, never on it: not a member, not in its box.
    const markers = [];
    if (!opts.keepMarkers) for (const c of charms) for (const t of takeMarkers(c)) markers.push(t);
    // Sample text on a piece (live text and its outlined letters) is not the design: not a member, not in the charm's box.
    const sampleText = [];
    if (!opts.keepSampleText) for (const c of charms) for (const t of takeSampleText(c)) sampleText.push(t);
    // Loose ink OUTSIDE the piece (outlined letters of a sample name, specks, text beside it) is not the design: not a member, not in the charm's box.
    const stray = [];
    if (!opts.keepStray) {
      const ctx = { attached: new Set(merged.keys()), cache: polysCache, drawable, charms, runs: null, touchPt: opts.touchPt };
      for (const c of charms) for (const t of takeStrayInk(c, ctx)) stray.push(t);
    }
    // Top-level membership: a nested segment brings its whole Do; a Do goes to the charm holding most of its children
    for (const c of charms) {
      const tops = new Map();
      for (const m of c.members) { const t = m.parent != null ? m.parent : m.index; if (t != null) tops.set(t, (tops.get(t) || 0) + 1); }
      c.topIndices = [...tops.keys()];
    }
    const claim = new Map();
    for (const c of charms) for (const t of c.topIndices) { const seg = parsed.segments[t]; if (seg && seg.kind === "xobj") { const n = c.members.filter(m => m.parent === t).length; const cur = claim.get(t); if (!cur || n > cur.n) claim.set(t, { c, n }); } }
    for (const c of charms) c.topIndices = c.topIndices.filter(t => { const seg = parsed.segments[t]; return !(seg && seg.kind === "xobj") || claim.get(t).c === c; });
    if (opts.blackFill !== false) classifyBlackFills(charms);   // a black FILL inside a charm is blue hatching, never a hole or a black body (section "a black FILL is blue hatching")
    if (opts.blackFill !== false && opts.blackArt !== false) classifyBlackArt(charms);   // black LINE ART inside a charm (open lines, the closed shapes on them, black ink on an engraving layer) is blue hatching too (section "black LINE ART is blue hatching")
    charms.forEach(c => { c.strokePt = Math.max(0.5, c.outline.lwPt || 0.5); });
    parsed._frames = frames.filter(s => bbArea(s.bbox) < pageArea * opts.framePct);   // drawn plate frames, for detectWorkArea (page-sized ones are not plates)
    return { charms, frame, frames, orphans, markers, sampleText, stray, rule, outlineCount: outlines.length, mergedCount: merged.size };
  }

  /* ═══ 5a″ · CUSTOMBACK: a charm's back drawn above it in a custom order's file ═══
     Paul, 26 Nov 2026: "The back engraving portion of a given charm will always be above the main charm and will have the words back engraving underneath the back engraving silhouette which will always
     be above the primary charm. The system will have to be intelligent enough to recognize this and effectively add the back engraving on that particular charm ... and then will need back engraving
     approval, just like any other engraving approval". So, from top to bottom: the BACK (the charm's outline as seen from the back, its back engraving drawn inside it), the words "Back Engraving"
     (typed), the CHARM. customBacks(parsed, g) reads a grouping (groupCharms) of such a file: every back outline leaves g.charms (it is never a piece, never cut), and what is drawn inside it becomes the
     back engraving of the charm under it: charm.fileBack, its paths in that charm's own points as seen from the FRONT (the frame a back's added parts are kept in, charm.artBack: buildBackFile turns
     them over with the cut), so the drawing is mirrored about the charm's vertical middle (it was drawn as seen from the back). A back a little smaller or larger than its charm is fitted to it (its
     outline's box, one scale); one far from its size, or words with no outline above or below them, are said in `notes` and nothing is attached. A charm that shares a drawn group with its back
     redraws that group from its own geometry (as an edited piece does: dropIndices, artRedraw), so the back's outline is never copied into the charm's laser file.
     → { backs: [{ charm, back, label, parts, scale }], notes: [text] }. A file without the words is read exactly as before (nothing changes). */
  const BACK_LABEL = /back\s*[-_.]?\s*engrav/i;
  function customBacks(parsed, g, opts) {
    const out = { backs: [], notes: [] };
    if (!parsed || !g || !Array.isArray(g.charms) || g.charms.length < 2) return out;
    const tol = (opts && +opts.sizeTol) || 0.25;
    // the words as typed: one run, or a line of runs (Illustrator may write each word, or each letter, as its own run)
    const texts = [].concat(parsed.segments || [], parsed.nested || []).filter(s => s && s.kind === "text" && Array.isArray(s.bbox) && s.bbox.every(Number.isFinite));
    const lines = [];
    for (const t of texts.slice().sort((a, b) => a.bbox[0] - b.bbox[0])) {
      const th = t.bbox[3] - t.bbox[1];
      const ln = lines.find(L => { const lh = L.bbox[3] - L.bbox[1], oy = Math.min(L.bbox[3], t.bbox[3]) - Math.max(L.bbox[1], t.bbox[1]); return oy >= 0.5 * Math.min(th, lh) && t.bbox[0] - L.bbox[2] <= 1.5 * Math.max(th, lh); });
      if (ln) { ln.parts.push(t); ln.str += " " + String(t.str || ""); ln.bbox = [Math.min(ln.bbox[0], t.bbox[0]), Math.min(ln.bbox[1], t.bbox[1]), Math.max(ln.bbox[2], t.bbox[2]), Math.max(ln.bbox[3], t.bbox[3])]; }
      else lines.push({ parts: [t], str: String(t.str || ""), bbox: t.bbox.slice() });
    }
    const labels = lines.filter(L => BACK_LABEL.test(L.str.replace(/\s+/g, " ")));
    const boxOf = c => (c.outline && Array.isArray(c.outline.bbox) ? c.outline.bbox : c.bbox), W = b => b[2] - b[0], H = b => b[3] - b[1], mid = b => [(b[0] + b[2]) / 2, (b[1] + b[3]) / 2];
    /* the outline of `a` against `b` turned over (mirrored about its vertical middle), both brought to the same box: the share of a 24 × 24 grid inside both (1: the same shape) */
    const shapeMatch = (a, b, mirror) => {
      try {
        const G = geometry(); if (!G || !G.flatten || !G.pointInPolys) return 0;
        const pa = G.flatten(a.outline, 8), pb = G.flatten(b.outline, 8), ba = boxOf(a), bb = boxOf(b), n = 24; let both = 0, any = 0;
        for (let i = 0; i < n; i++) for (let j = 0; j < n; j++) {
          const u = (i + 0.5) / n, v = (j + 0.5) / n;
          const ina = G.pointInPolys(ba[0] + u * W(ba), ba[1] + v * H(ba), pa), inb = G.pointInPolys(bb[0] + (mirror ? 1 - u : u) * W(bb), bb[1] + v * H(bb), pb);
          if (ina && inb) both++; if (ina || inb) any++;
        }
        return any ? both / any : 0;
      } catch (_) { return 0; }
    };
    const sameSize = (a, b, t) => { const x = boxOf(a), y = boxOf(b); return Math.abs(W(x) / W(y) - 1) < t && Math.abs(H(x) / H(y) - 1) < t; };
    const overCharm = (back, charm) => { const x = boxOf(back), y = boxOf(charm), gap = x[1] - y[3]; return gap > 0 && gap < 3 * H(y) && Math.abs(mid(x)[0] - mid(y)[0]) < 0.5 * W(y); };
    // (CUSTOMBACK, an outlined label: the words turned into shapes in Illustrator can not be read, so a back is known by its shape instead: the charm's outline turned over, its size, right above it,
    //  and one line of small filled letter shapes between the two ("Back Engraving": 10 to 45 outlines, holes counted, about one to four charms wide). A charm and its mirror image with no such row (the two ears of a pair) are never read as a back)
    {
      const smalls = [].concat(g.orphans || [], (g.stray || []).map(t => (t && t.seg ? t.seg : t))).filter(m => m && m.kind === "path" && m.fill && Array.isArray(m.bbox));   // (letter shapes are loose ink, or "stray": { seg, charm, why }, outlined letters the grouping set aside)
      const labelled = new Set();   // (a charm or back a typed label already names is not looked at again)
      for (const L of labels) for (const c of g.charms) { const b = boxOf(c); if (Math.abs(mid(b)[0] - mid(L.bbox)[0]) < W(b) && (b[1] >= L.bbox[3] - 3 || b[3] <= L.bbox[1] + 3) && Math.min(Math.abs(b[1] - L.bbox[3]), Math.abs(L.bbox[1] - b[3])) < 2 * H(b)) labelled.add(c); }
      for (const back of g.charms) for (const charm of g.charms) {
        if (back === charm || labelled.has(back) || labelled.has(charm) || !overCharm(back, charm) || !sameSize(back, charm, 0.12)) continue;
        const x = boxOf(back), y = boxOf(charm), inGap = m => m && m.kind === "path" && m.fill && Array.isArray(m.bbox) && m.bbox[1] >= y[3] - 1 && m.bbox[3] <= x[1] + 1 && H(m.bbox) < 0.5 * H(y) && Math.abs(mid(m.bbox)[0] - mid(y)[0]) < 1.5 * W(y);
        // (and letters the grouping took into one of the two as its ink (all of them one compound shape, near enough to it): they lie between the two outlines, never inside either)
        const row = [...new Set(smalls.filter(inGap).concat(back.members.filter(m => m !== back.outline && inGap(m)), charm.members.filter(m => m !== charm.outline && inGap(m))))];
        const letters = row.reduce((n, m) => n + (Array.isArray(m.subpaths) ? m.subpaths.length : 1), 0), rw = row.length ? Math.max(...row.map(m => m.bbox[2])) - Math.min(...row.map(m => m.bbox[0])) : 0;
        if (letters < 10 || letters > 45 || rw < 0.6 * W(y) || rw > 4 * W(y)) continue;   // (each letter its own shape, or all of them one compound shape: their outlines are counted, holes too)
        const top = Math.min(...row.map(m => m.bbox[3])), bot = Math.max(...row.map(m => m.bbox[1])); if (bot > top) continue;   // (one line of letters: they all share a band)
        if (shapeMatch(back, charm, true) < 0.85) continue;
        const bx = row.reduce((a, m) => [Math.min(a[0], m.bbox[0]), Math.min(a[1], m.bbox[1]), Math.max(a[2], m.bbox[2]), Math.max(a[3], m.bbox[3])], [Infinity, Infinity, -Infinity, -Infinity]);
        labels.push({ parts: row, str: "Back Engraving (outlined)", bbox: bx, outlined: true }); labelled.add(back); labelled.add(charm);
        for (const c of [back, charm]) if (c.members.some(m => row.includes(m))) { c.members = c.members.filter(m => !row.includes(m)); const keep = new Set(c.members.map(m => (m.parent != null ? m.parent : m.index)).filter(v => v != null)); if (Array.isArray(c.topIndices)) c.topIndices = c.topIndices.filter(t => keep.has(t) || t === (c.outline.parent != null ? c.outline.parent : c.outline.index)); c.bbox = c.members.reduce((a, m) => (m && m.bbox ? [Math.min(a[0], m.bbox[0]), Math.min(a[1], m.bbox[1]), Math.max(a[2], m.bbox[2]), Math.max(a[3], m.bbox[3])] : a), c.outline.bbox.slice()); }   // (the label's letters leave the piece that took them, its box with them)
        g.orphans = (g.orphans || []).filter(m => !row.includes(m)); if (Array.isArray(g.stray)) g.stray = g.stray.filter(t => !row.includes(t && t.seg ? t.seg : t));   // (the label's letters are not ink of any piece)
      }
    }
    // (no label at all: a charm drawn right above another of its size, its mirror image, is said: it would be cut as a charm of its own)
    {
      const named = new Set(); for (const L of labels) for (const c of g.charms) { const b = boxOf(c); if (Math.abs(mid(b)[0] - mid(L.bbox)[0]) < W(b) && Math.min(Math.abs(b[1] - L.bbox[3]), Math.abs(L.bbox[1] - b[3])) < 2 * H(b)) named.add(c); }
      for (const back of g.charms) for (const charm of g.charms) {
        if (back === charm || named.has(back) || named.has(charm) || !overCharm(back, charm) || !sameSize(back, charm, 0.08) || shapeMatch(back, charm, true) < 0.9) continue;
        const sym = shapeMatch(back, charm, false) >= 0.9;
        out.notes.push(`A charm is drawn right above another of its size${sym ? "" : ", turned over"}: if it is meant as that charm's back, type the words "Back Engraving" between them. As it is, it is cut as a charm of its own`);
        break;
      }
      if (!labels.length) return out;
    }
    const taken = new Set(), pairs = [], backOutlines = new Set();   // (every outline read as a back leaves the charms, attached or not: it is never a piece)
    for (const L of labels.sort((a, b) => b.bbox[1] - a.bbox[1])) {
      const lh = Math.max(1, H(L.bbox)), lx = mid(L.bbox)[0];
      const across = c => { const b = boxOf(c); return lx >= b[0] - lh && lx <= b[2] + lh; };
      // (PDF points, y up: the back's outline lies wholly above the words, the charm's wholly below them; the nearest of each)
      const back = g.charms.filter(c => !taken.has(c) && across(c) && boxOf(c)[1] >= L.bbox[3] - 0.6 * lh).sort((a, b) => boxOf(a)[1] - boxOf(b)[1])[0];
      const charm = g.charms.filter(c => !taken.has(c) && c !== back && across(c) && boxOf(c)[3] <= L.bbox[1] + 0.6 * lh).sort((a, b) => boxOf(b)[3] - boxOf(a)[3])[0];
      const where = `"${L.str.trim().slice(0, 40)}"`;
      if (!back || !charm) { out.notes.push(`The words ${where} have no outline ${!back ? "above" : "below"} them: no back engraving was taken from them`); continue; }
      const bb = boxOf(back), bc = boxOf(charm), sw = W(bc) / Math.max(1e-6, W(bb)), sh = H(bc) / Math.max(1e-6, H(bb));
      if (!(sw > 1 - tol && sw < 1 + tol && sh > 1 - tol && sh < 1 + tol)) { taken.add(back); backOutlines.add(back); out.notes.push(`The back drawn above a charm (${(W(bb) * 25.4 / 72).toFixed(1)} × ${(H(bb) * 25.4 / 72).toFixed(1)} mm) is not the size of the charm under it (${(W(bc) * 25.4 / 72).toFixed(1)} × ${(H(bc) * 25.4 / 72).toFixed(1)} mm): it is left out, and that charm has no back engraving from the file`); continue; }
      taken.add(back); taken.add(charm); backOutlines.add(back); pairs.push({ back, charm, label: L, scale: (sw + sh) / 2 });
    }
    if (!backOutlines.size) return out;
    const cutLike = m => { try { return m === undefined ? false : (geometry() && geometry().isCutLine ? geometry().isCutLine(m) : false); } catch (_) { return false; } };
    const mapPt = (p, from, to, k) => [to[0] - k * (p[0] - from[0]), to[1] + k * (p[1] - from[1])];   // (turned over: mirrored about the charm's vertical middle)
    for (const pr of pairs) {
      const from = mid(boxOf(pr.back)), to = mid(boxOf(pr.charm)), k = pr.scale, parts = [], lost = [];
      pr.back.members.forEach((m, i) => {
        if (!m || m === pr.back.outline) return;
        if (m.kind === "text") { lost.push("typed words"); return; }
        if (m.kind !== "path" || !Array.isArray(m.subpaths) || !(m.fill || m.stroke)) { if (m.kind === "xobj" || m.kind === "image") lost.push("a picture"); return; }
        if (!m.fill && cutLike(m)) return;   // (the back's own cut lines, a hole drawn on it: the charm's cut, not its engraving)
        const subpaths = m.subpaths.map(sub => sub.map(o => o[0] === "h" ? ["h"] : [o[0]].concat(o.slice(1).map(p => mapPt(p, from, to, k)))));
        let b = null; for (const sub of subpaths) for (const o of sub) for (let j = 1; j < o.length; j++) { const q = o[j]; b = b ? [Math.min(b[0], q[0]), Math.min(b[1], q[1]), Math.max(b[2], q[0]), Math.max(b[3], q[1])] : [q[0], q[1], q[0], q[1]]; }
        if (!b) return;
        parts.push({ kind: "path", subpaths, bbox: b, closed: !!m.closed, depth: 0, start: -1, end: -1, synthetic: true, artRedraw: true, fileBack: true, artMemberId: `fb${i}`,
          artRole: m.fill ? "hatch" : "line", stroke: !!m.stroke, fill: !!m.fill, strokeRGB: (m.strokeRGB || [0, 0, 0]).slice(0, 3), fillRGB: (m.fillRGB || [0, 0, 0]).slice(0, 3),
          lwPt: (+m.lwPt || 0.25) * k, paintOp: m.paintOp || (m.fill && m.stroke ? "B" : m.fill ? "f" : "S"), ...(m.artGrey ? { artGrey: true } : {}) });
      });
      { const bb = boxOf(pr.back); if (texts.some(t => t.bbox[0] >= bb[0] - 0.5 && t.bbox[2] <= bb[2] + 0.5 && t.bbox[1] >= bb[1] - 0.5 && t.bbox[3] <= bb[3] + 0.5 && String(t.str || "").trim())) lost.push("typed words"); }   // (the grouping keeps typed words out of every piece: looked for in the back's box)
      if (lost.length) out.notes.push(`The back of a charm holds ${[...new Set(lost)].join(" and ")}: outline them in Illustrator (Type ▸ Create Outlines, Object ▸ Image Trace) so they are engraved`);
      if (!parts.length) { if (!lost.length) out.notes.push("A back drawn above a charm has nothing drawn inside its outline: that charm has no back engraving from the file"); continue; }
      // (the back's engraving, kept where every reader of a back's engraving looks: artBack, as the Charm Editor's back additions are; fileBack marks the file's own, which an edit never takes off)
      pr.charm.fileBack = parts; pr.charm.artBack = parts.slice(); pr.charm.fileBackMeta = { count: parts.length, scale: +k.toFixed(4) };
      // a group of the drawing that holds this charm AND its back (or its words) is not copied whole: the charm's own parts in it are written from their geometry (buildSheet, artOps)
      const backTops = new Set(pr.back.members.concat(pr.label.parts).map(m => m && (m.parent != null ? m.parent : m.index)).filter(v => v != null));
      const shared = (pr.charm.topIndices || []).filter(t => backTops.has(t));
      if (shared.length) {
        const own = pr.charm.members.filter(m => m && shared.includes(m.parent != null ? m.parent : m.index));
        if (own.some(m => m.kind !== "path")) out.notes.push("A charm is grouped with its back in the file along with words or a picture of its own: ungroup the back from the charm in Illustrator");
        else { pr.charm.dropIndices = new Set([...(pr.charm.dropIndices || []), ...shared]); for (const m of own) { m.synthetic = true; m.artRedraw = true; } }
      }
      out.backs.push({ charm: pr.charm, back: pr.back, label: pr.label, parts, scale: k });
    }
    g.charms = g.charms.filter(c => !backOutlines.has(c));
    g.customBacks = out;
    return out;
  }

  /* ═══ 5a′ · sample text ON a piece ════════════════════════════════════
     A master is also the artists' workbook: beside and ON a charm they type the customer's example words (a belt's
     "Taekwondo Black Belt 2015", "Aun así nos levantamos", "Summerfest Milwaukee, WI", a "Your Name" placeholder, a jersey
     name), as live text, usually one text object per letter along a curve, and then outline it and keep the live copy.
     Both copies were taken for the charm's own detail: the live copy drew as a grey placeholder box (a smear of overlapping
     boxes along the curve, "blurred writing"), every outlined letter on the CUT layer counted as a through-cut (a belt
     "had 22 holes", and the hanging-hole search took the letter nearest the edge, so the card said "up 103°"), the boxes
     stretched the charm's size and silhouette, and the per-SKU file and every sheet carried the text, the letters to be cut.
     Rule: a live text object is an editable sample or note, never the design; a charm's design that is words is outlined
     artwork. So a live text object ON a piece, and the outlined letters on the same layer that sit in its box (its twin,
     closed and letter-sized, never a hoop ring), are sample text and are taken out of the piece. Words that exist only
     as outlined artwork (a script "Cheer", a monogram) have no live copy, are not touched and keep their text. */
  /** Why a member of a charm is sample text (a live text object, or the outlined twin of one), or null. */
  function sampleTextOf(c) {
    // ON the piece = at least half of the text's own box lies over the outline's box. Text beside it, or only grazing it, is a
    // callout, a badge, a note or a label: the marker and label rules take those.
    const ob = c.outline.bbox, onPiece = t => {
      const b = t.bbox, w = b[2] - b[0], h = b[3] - b[1];
      if (w <= 1e-6 || h <= 1e-6) return (b[0] + b[2]) / 2 >= ob[0] && (b[0] + b[2]) / 2 <= ob[2] && (b[1] + b[3]) / 2 >= ob[1] && (b[1] + b[3]) / 2 <= ob[3];
      const iw = Math.min(b[2], ob[2]) - Math.max(b[0], ob[0]), ih = Math.min(b[3], ob[3]) - Math.max(b[1], ob[1]);
      return iw > 0 && ih > 0 && iw * ih >= 0.5 * w * h;
    };
    const live = c.members.filter(m => m.kind === "text" && m.bbox && onPiece(m));
    const why = new Map();
    for (const t of live) why.set(t, "live text");
    if (!live.length) return why;
    const boxesOf = t => (t.pieces && t.pieces.length > 1 ? t.pieces.map(p => p.bbox).filter(Boolean) : [t.bbox]);
    for (const m of c.members) {
      if (m === c.outline || m.kind !== "path" || !m.closed || !m.bbox || why.has(m) || ringLike(m)) continue;
      const mw = m.bbox[2] - m.bbox[0], mh = m.bbox[3] - m.bbox[1], cx = (m.bbox[0] + m.bbox[2]) / 2, cy = (m.bbox[1] + m.bbox[3]) / 2;
      twin: for (const t of live) {
        if ((t.layer || null) !== (m.layer || null)) continue;
        for (const b of boxesOf(t)) {
          const h = Math.max(Math.min(b[2] - b[0], b[3] - b[1]), 3), pad = 0.8 * h;     // the box of a rotated string is only its baseline's box
          if (cx < b[0] - pad || cx > b[2] + pad || cy < b[1] - pad || cy > b[3] + pad) continue;
          if (Math.max(mw, mh) > 1.6 * h) continue;                                  // letter-sized only
          why.set(m, "outlined letter of live text"); break twin;
        }
      }
    }
    return why;
  }
  /** Take every sample text out of a charm's members and out of its box; returns what was taken. */
  function takeSampleText(c) {
    const why = sampleTextOf(c), taken = [];
    if (!why.size) return taken;
    const keep = [];
    for (const m of c.members) { const w = why.get(m); if (w) { m.sample = w; taken.push({ seg: m, charm: c.index, why: w }); } else keep.push(m); }
    c.members = keep; c.extras = (c.extras || []).filter(x => keep.includes(x));
    c.bbox = keep.reduce((a, m) => bbUnion(a, m.bbox), null) || c.outline.bbox.slice();
    return taken;
  }

  /* ═══ 5a″ · loose ink OUTSIDE the piece ═══════════════════════════════════
     Paul, 10 Oct 2026, on the BAR_3290 card: "There should be no text here beside the bar necklace". A blue "So" stood right of
     the bar and the card said "3 holes" (a bar has two). The master's artists type a customer's sample name beside a charm, outline
     it, and leave the outlined letters on the CUT layer as closed black-filled shapes with no live text behind them (13 letters,
     the first 2.9 mm from the bar's end). The grouping gives every piece of ink to a charm: inside it, touching it, or, as a last
     resort, the nearest one within 24 pt of its centre. The first two letters were that near, the other eleven were not (orphans),
     so the bar carried "So": the S as blue hatching (a black fill inside a charm), the o as a hoop-sized closed shape on CUT, which
     is a cut-out, which is the third "hole". None of the marker, sample-text or label rules dropped them: those take live text,
     gradients and images, or text with a live twin ON the piece.
     Rule: ink that lies wholly OUTSIDE the piece's cut outline and does not touch it is on no metal and is not part of the charm.
     It is not a member, not in the charm's box (so not in its size), not a hole, not in the per-SKU file and not on a sheet. What
     stays, so that nothing real is lost: anything with a point on the piece (engraving inside the cut outline, even words;
     cut-outs; an engraving that runs over the edge), anything within a touch of the outline (a bail, a loop, a ring against the
     body), a jump ring the grouping welded on, and a real hoop that the weld (integrateRings) will join. A ring-sized shape that
     is one letter of a row of outlined letters (an "o", a "0") is a letter, not a hoop. */
  // (touch: the pen's half width plus 0.3 pt. A sample name typed at the edge of a bar sits 0.5 to 0.8 pt off it (the digits beside the
  //  VERTICAL_6607 bars), a bail or a ring against the body has no gap at all.)
  const STRAY_GLYPH_MAX_PT = 20, STRAY_TINY_PT = 3, STRAY_TOUCH_PT = 0.3;
  /** Runs of outlined lettering: closed letter-sized paths that stand side by side and are on no charm's outline (the letters
      of a word, the digits of a date). Returns a Map(segment → number of letters in its run) for runs of 2 or more. */
  function letterRunsOf(drawable, charms, cache) {
    const sized = s => { if (s.kind !== "path" || !s.closed || !s.bbox) return false; const big = Math.max(s.bbox[2] - s.bbox[0], s.bbox[3] - s.bbox[1]); return big <= STRAY_GLYPH_MAX_PT && big >= 0.8; };
    const onBody = s => {
      const cx = (s.bbox[0] + s.bbox[2]) / 2, cy = (s.bbox[1] + s.bbox[3]) / 2;
      for (const c of charms) {
        const b = c.outline.bbox; if (cx < b[0] || cx > b[2] || cy < b[1] || cy > b[3]) continue;
        let p = cache.get(c.outline); if (!p) { p = flatten(c.outline, 8); cache.set(c.outline, p); }
        if (p.some(poly => pointInPolys(cx, cy, [poly]))) return true;
      }
      return false;
    };
    // the letters of one word are drawn alike: on one layer, all filled or all stroked (a writer's blue copy of a black fill is still a fill)
    const sameInk = (a, b) => (a.layer || null) === (b.layer || null) && !!a.fill === !!b.fill && !!a.stroke === !!b.stroke;
    const outlines = new Set(charms.map(c => c.outline));                                    // a body is no letter (a bow's centre can lie outside its own outline)
    const gl = drawable.filter(s => sized(s) && !outlines.has(s) && !onBody(s)).sort((a, b) => a.bbox[0] - b.bbox[0]);
    // letters stand side by side: a shape inside another's box (the two circles of a jump ring) or one that covers a good part of it is a drawing, not a word
    const lapped = (a, b) => { const w = Math.min(a[2], b[2]) - Math.max(a[0], b[0]), h = Math.min(a[3], b[3]) - Math.max(a[1], b[1]); if (w <= 0 || h <= 0) return false; const small = Math.max(0.01, Math.min((a[2] - a[0]) * (a[3] - a[1]), (b[2] - b[0]) * (b[3] - b[1]))); return w * h / small > 0.25; };
    const parent = gl.map((_, i) => i), find = i => { while (parent[i] !== i) { parent[i] = parent[parent[i]]; i = parent[i]; } return i; };
    for (let i = 0; i < gl.length; i++) {
      const a = gl[i].bbox, ha = a[3] - a[1];
      for (let j = i + 1; j < gl.length; j++) {
        const b = gl[j].bbox, hb = b[3] - b[1], gap = Math.max(1.5, 0.4 * Math.max(ha, hb));
        if (b[0] > a[2] + gap) { if (b[0] > a[2] + 4 * gap) break; continue; }
        if (b[1] > a[3] + gap || b[3] < a[1] - gap) continue;
        if (Math.max(ha, hb) / Math.max(0.01, Math.min(ha, hb)) > 4 || !sameInk(gl[i], gl[j]) || lapped(a, b)) continue;     // a letter next to a letter of the same ink, not next to a drawing
        parent[find(j)] = find(i);
      }
    }
    const size = new Map(); for (let i = 0; i < gl.length; i++) { const r = find(i); size.set(r, (size.get(r) || 0) + 1); }
    const out = new Map(); for (let i = 0; i < gl.length; i++) { const n = size.get(find(i)); if (n >= 2) out.set(gl[i], n); }
    return out;
  }
  /** Why a member of a charm is loose ink outside its piece (a short reason), or null when it belongs to the piece. `body` is the
      outline's flattened subpaths (a point is on the piece when it is inside any one of them), `hoopSet()` the rings the weld will join. */
  function strayReason(c, m, ctx, body, hoopSet) {
    if (m === c.outline || !m.bbox || ctx.attached.has(m)) return null;
    const pts = samples(m, ctx.cache);
    if (!pts.length || pts.some(p => body.some(poly => pointInPolys(p[0], p[1], [poly])))) return null;       // a point on the piece: engraving on the metal, a cut-out, an overlap
    const touch = (m.stroke ? (m.lwPt || 0) / 2 : 0) + (c.outline.stroke ? (c.outline.lwPt || 0) / 2 : 0) + STRAY_TOUCH_PT;
    if (minDist(pts, body) <= touch) return null;                                                           // against the body: a bail, a loop, a ring on it
    if (m.kind === "text") return "text outside the piece";
    if (m.kind !== "path") return null;                                                                      // gradients, images and forms beside a piece are the marker rule's
    const big = Math.max(m.bbox[2] - m.bbox[0], m.bbox[3] - m.bbox[1]);
    if (!ctx.runs) ctx.runs = letterRunsOf(ctx.drawable, ctx.charms, ctx.cache);
    const run = ctx.runs.get(m) || 0;
    if (run < 3 && hoopSet().has(m)) return null;                                                                // a ring the weld joins stays, unless it is a letter of a row ("o", "0")
    if (big <= STRAY_TINY_PT) return "mark outside the piece";
    if (run >= 2) return "outlined letter outside the piece";
    return null;
  }
  /** The members of a charm that are loose ink outside its piece: Map(member → reason). */
  function strayInkOf(c, ctx) {
    const why = new Map(); if (!c || !c.outline || !c.outline.bbox) return why;
    const body = flatten(c.outline, 8); if (!body.length) return why;
    // the rings the weld will join (a real ring beside the body, within reach), not the "o" of a word: found only when something stands outside
    let hoops = null;
    const hoopSet = () => {
      if (hoops) return hoops;
      hoops = new Set(); const V = vec();
      if (!V) { for (const m of c.members) if (m !== c.outline && ringLike(m)) hoops.add(m); return hoops; }     // no vector library: every ring-sized shape counts as a hoop
      try {
        for (const hp of findHoops(c, V)) {
          const near = nearestOnPolys(hp.cx, hp.cy, body); if (!near.p) continue;
          if (near.d - hp.outer.r <= (hp.aperture ? HOOP_REACH_PT : HOOP_LONE_REACH_PT)) for (const m of hp.members) hoops.add(m);
        }
      } catch (_) { for (const m of c.members) if (m !== c.outline && ringLike(m)) hoops.add(m); }
      return hoops;
    };
    for (const m of c.members) { const r = strayReason(c, m, ctx, body, hoopSet); if (r) why.set(m, r); }
    return why;
  }
  /** Take every loose ink member out of a charm's members and out of its box; returns what was taken. */
  function takeStrayInk(c, ctx) {
    const why = strayInkOf(c, ctx), taken = [];
    if (!why.size) return taken;
    const keep = [];
    for (const m of c.members) { const w = why.get(m); if (w) { m.stray = w; taken.push({ seg: m, charm: c.index, why: w }); } else keep.push(m); }
    c.members = keep; c.extras = (c.extras || []).filter(x => keep.includes(x));
    c.bbox = keep.reduce((a, m) => bbUnion(a, m.bbox), null) || c.outline.bbox.slice();
    return taken;
  }

  /* ═══ an outline drawn in two open pieces ══════════════════════════════════════════════════════════════════════════
     The first chaining pass (1 pt, single-subpath strokes) joins a body drawn as a U-shape plus a line. LIVING #721 (the
     grenade shared by ARMY_83276, ENGRAVED_71405, GRENADE_45535, SOLDIER_63845, TACTICAL_27863, TACTICAL_76428) has, above the
     finished grenade, a second unlabelled drawing of it whose cut line is two open pieces (the top: lever, handle and the top
     of the body, which also holds the handle's closed hole; the bottom: half the body). They end 1.13 pt from each other on
     the two sides of a red stripe band, so the first pass skipped them (1 pt; one piece has two subpaths), the lower piece fell
     to the grenade as a loose "detail" and the card showed a half circle floating above it (10.4 x 18.5 mm).
     The second pass chains what the first left: strokes with exactly ONE open subpath (any others are closed holes), ends
     within SPLIT_OUTLINE_TOL_PT, at most SPLIT_OUTLINE_MAX_PARTS pieces, the same layer, colour and pen width, a loop at least
     as big as a charm (minPt each way) and a simple polygon (it does not cross itself). Nothing else changes. */
  const SPLIT_OUTLINE_TOL_PT = 1.25, SPLIT_OUTLINE_MAX_PARTS = 4;
  /** The index of the one open subpath of a stroked path whose other subpaths are all closed; -1 when there is not exactly one. */
  function openSubOf(s) {
    let at = -1;
    for (let i = 0; i < (s.subpaths || []).length; i++) { const sub = s.subpaths[i]; if (sub.some(o => o[0] === "h")) continue; if (at >= 0 || !sub.length || sub[0][0] !== "m") return -1; at = i; }
    return at;
  }
  /** A closed polygon (points, last joins first) that no two of its edges cross. */
  function isSimpleLoop(poly) {
    const n = poly.length; if (n < 3) return false;
    const o = (a, b, c) => (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0]);
    const eps = 1e-9;
    for (let i = 0; i < n; i++) {
      const a = poly[i], b = poly[(i + 1) % n];
      for (let j = i + 2; j < n; j++) {
        if (i === 0 && j === n - 1) continue;
        const c = poly[j], d = poly[(j + 1) % n];
        const d1 = o(a, b, c), d2 = o(a, b, d), d3 = o(c, d, a), d4 = o(c, d, b);
        if (((d1 > eps && d2 < -eps) || (d1 < -eps && d2 > eps)) && ((d3 > eps && d4 < -eps) || (d3 < -eps && d4 > eps))) return false;
      }
    }
    return true;
  }
  /** Chain open strokes by coincident endpoints into closed synthetic outlines. */
  function chainOpenStrokes(segs, tolPt, o) {
    const subOf = s => (o ? s.subpaths[o.openSub(s)] : s.subpaths[0]);
    const ends = s => { const sub = subOf(s); const first = sub[0] && sub[0][0] === "m" ? sub[0][1] : null; let last = null; for (const o of sub) { if (o[0] === "m" || o[0] === "l") last = o[1]; else if (o[0] === "c") last = o[3]; } return first && last ? [first, last] : null; };
    const pts = []; segs.forEach((s, i) => { const e = ends(s); if (!e) return; if (Math.hypot(e[0][0] - e[1][0], e[0][1] - e[1][1]) <= tolPt) return; pts.push({ s, i, k: 0, p: e[0] }, { s, i, k: 1, p: e[1] }); });
    const mate = new Map();
    for (const a of pts) { if (mate.has(a)) continue; let best = null, bd = tolPt; for (const b of pts) { if (b.s === a.s || mate.has(b)) continue; const d = Math.hypot(a.p[0] - b.p[0], a.p[1] - b.p[1]); if (d <= bd) { bd = d; best = b; } } if (best) { mate.set(a, best); mate.set(best, a); } }
    const seen = new Set(), out = [];
    for (const start of pts) {
      if (seen.has(start.s) || !mate.has(start)) continue;
      // walk: leave `start.s` from its other end, cross to the mate, and so on until back at start
      const parts = [], poly = []; let cur = start.s, enterK = start.k, closed = false; const visited = new Set();
      while (cur && !visited.has(cur)) {
        visited.add(cur); parts.push(cur);
        const flat = (o ? flatten({ subpaths: [subOf(cur)] }, 16)[0] : flatten(cur, 16)[0]) || []; const pl = enterK === 0 ? flat : flat.slice().reverse(); poly.push(...pl);
        const exit = pts.find(q => q.s === cur && q.k !== enterK); const m = exit && mate.get(exit);
        if (!m) break; if (m.s === start.s) { closed = true; break; } cur = m.s; enterK = m.k;
      }
      if (!closed || parts.length < 2) continue;
      if (o) {   // the second pass is narrower: few pieces, one look, charm-sized, and a loop that does not cross itself
        const look = (a, b) => a.layer === b.layer && Math.abs((a.lwPt || 0) - (b.lwPt || 0)) <= 0.02 && (a.strokeRGB || []).every((v, k) => Math.abs(v - ((b.strokeRGB || [])[k] || 0)) <= 0.02);
        const bb0 = parts.reduce((a, pp) => bbUnion(a, pp.bbox), null);
        if (parts.length > o.maxParts || !parts.every(pp => look(pp, parts[0])) || (bb0[2] - bb0[0]) < o.minSide || (bb0[3] - bb0[1]) < o.minSide || !isSimpleLoop(poly)) continue;
      }
      parts.forEach(pp => seen.add(pp.s || pp));
      const bb = parts.reduce((a, pp) => bbUnion(a, pp.bbox), null);
      const sub = poly.map((pt, i) => [i ? "l" : "m", pt]); sub.push(["h"]);
      // the chain is on the layer its parts are on: without it a green plate drawn on CUT in open strokes was no cut line at all
      // (a chromatic stroke counts only by its layer), so the plate had no outline and its ink went to the next charm
      const sameLayer = parts.every(pp => pp.layer === parts[0].layer), sameRole = parts.every(pp => pp.manufacturingRole === parts[0].manufacturingRole);
      out.push({ kind: "path", synthetic: true, parts, ...(sameLayer && parts[0].layer != null ? { layer: parts[0].layer } : {}), ...(sameRole && parts[0].manufacturingRole ? { manufacturingRole: parts[0].manufacturingRole } : {}), stroke: true, fill: false, closed: true, strokeRGB: parts[0].strokeRGB, lwPt: Math.max(...parts.map(pp => pp.lwPt || 0)), paintOp: "S", subpaths: [sub], bbox: bb, start: Math.min(...parts.map(pp => pp.start)), end: Math.max(...parts.map(pp => pp.end)), depth: parts[0].depth, parent: parts[0].parent, ...(o ? { splitOutline: true } : {}) });
      parts.forEach(pp => seen.add(pp));
    }
    return out;
  }

  /* ═══ 5a · SKU labels under charms (master files) ═════════════════════
     Each charm in a master file has its SKU as a text object directly under it. The rule, precisely (design §6.1):
     a text segment whose decoded string matches the SKU pattern (after trim + upper-case; an optional size suffix
     after a middle dot or a space), whose bounding-box TOP edge is at most `gapPt` below the charm outline's bottom
     edge, and whose horizontal centre lies within the outline's horizontal extent widened by `widen` on each side.
     Two qualifying outlines → the nearer bottom edge wins. A label that no outline is cleanly above (and no list holds) may poke up to
     `overlapPt` (3 pt) into the bottom of an outline's box and still stand under it (a font's box is taller than its letters).
     Deeper than that, the line is measured against the outline's own lower edge over the line's width (lowEdgeOver), not its box: a path's
     box is taken from its Bézier control points, which reach past the curve (a round ornament's box ends 3.4 pt below the circle), and a
     label set between a horse's legs is inside the box but under the body. The same `overlapPt` holds against the edge, and the line must
     end below it. Labels are never part of the charm: they are dropped from
     every charm's members (and top-level indices) so a SKU string can never be cut or written into a per-SKU file. */
  // The shop's SKUs are free text ("T-Rex_84495", "Huggie Hoops- Umbrella", "Cheer 1 - Megaphone(CHEER)"): a label is any
  // one-line string of the characters SKUs use, 2–60 long, read in upper case. Anything stricter is a setting (skuPattern).
  /** The version of what this reader makes of a master (MASTER3, Paul 15 Oct 2026). Every index entry carries the one that wrote it (`readerV`); a master added again rebuilds the designs of ITS OWN earlier indexing that an older
   *  reader wrote, so a fix to the reader (a plug drawn into the Circle, a hoop welded, a bar's retraced edge) reaches designs that were already held. Raise it whenever the reader's drawing of a design changes. 2: pieces in a plate's window are drawn in. 3: a letter set inside a design is welded into its cut line, and a thin body with its hoop is the charm's outline. 4: a design drawn as two outlines that share a seam, with one ring between them, is one charm with one cut line (absorbLooseParts rule 4). 5: a body longer than the standard size (11.5 mm) is drawn at it, its ring at its own size (fitCharmSize). */
  const READER_VERSION = 5;
  /** The reader that first welded a letter set inside a design (HEARTKEY_NECKLACE_A…Z) into its cut line: a held design written by an older one, whose sheet carries such a letter, is built again (the indexers' `held` test). */
  const LETTERS_READER_VERSION = 3;
  const SKU_PATTERN_DEFAULT = /^[A-Z0-9][A-Z0-9 _.,'&()+\-]{1,60}$/;
  const SKU_PATTERN_LEGACY = "^[A-Z]{2,4}-[A-Z0-9]{2,6}(-[A-Z0-9]{1,4})?$";
  /** A string an artist writes beside a charm that is not its SKU: a measurement ("11.4 mm", "1 in", "14MM") or a view / option
      word ("FRONT", "BACK", "FRONT BACK", "OPTION A", "ORIGINAL SIZE"). The SKU pattern is free text, so each such callout was read
      as the SKU of the charm it stood under: 136 of the 412 labelled charms of the customs master carry only one, and each became a
      junk library entry ("11.4 MM", "OPTION B", "FRONT") whose card shows the callout's own box, bracket lines and sample text. */
  const NOT_SKU = /^(?:[\d.,]+\s*(?:mm|cm|in|inch|inches|")|(?:front|back)(?:\s*(?:\/|&|AND)?\s*(?:front|back))?|option(?:\s+[a-z])?|orig(?:inal)?\s*size)$/i;
  /** A callout with a slash that is not a SKU either: a fraction or a date ("1/2", "3/4 in", "10/14"), or "N/A". */
  const NOT_SKU_SLASH = /^(?:[\d.,]+\s*\/\s*[\d.,]+\s*(?:mm|cm|in|inch|inches|")?|n\s*\/\s*a)$/i;
  /** "BR-CMP-01 · S" → { sku, size } or null. A size rides after " · " (or "•"); with a strict pattern a plain space works too.
   *  A SLASH in a label ("Masks Happy/Sad", "Spider / Web_1", "Cute Triceratops w/ hearts": the shop's real Etsy SKUs have them) is read as a hyphen: the SKU is the
   *  library's document id and file name, which cannot hold a "/", and the order side already finds a master SKU spelled with other punctuation (charm-nest-orders.js
   *  looseKey: spacing and punctuation set aside, one master SKU only), so "MASKS HAPPY/SAD" on an order reaches the master "MASKS HAPPY-SAD". `slash: true` says it was read that way. */
  const labelText = str => String(str == null ? "" : str).replace(/\ufffd/g, "").replace(/[\u2010-\u2015\u2212\ufe58\ufe63\uff0d]/g, "-").replace(/[\u2018\u2019\u02bc\u2032]/g, "'").replace(/[\u2044\u2215\uff0f]/g, "/").replace(/\s+/g, " ").trim().toUpperCase();
  function parseSkuLabel(str, pattern) {
    pattern = pattern || SKU_PATTERN_DEFAULT;
    // Typed or pasted labels carry look-alikes of the plain characters (MASTER2): an en or em dash ("Spider – Web_1"), a minus sign, a non-breaking hyphen, a curly apostrophe ("Mother’s Day"), a fraction slash. A SKU is
    // the library's document name and the shop's Etsy SKUs use the plain ones, so they are read as the plain ones: the label is the SKU it looks like, not a charm without one.
    let s = labelText(str);
    if (!s || NOT_SKU.test(s) || NOT_SKU_SLASH.test(s)) return null;               // a measurement or a view word is a callout, never a SKU
    const slash = s.indexOf("/") >= 0;
    if (slash) { if (s[0] === "/" || s[s.length - 1] === "/") return null; s = s.replace(/\//g, "-"); }
    const sep = /^(.+?)\s*[·•]\s*([A-Z0-9]{1,3})$/.exec(s);
    if (sep && pattern.test(sep[1])) return Object.assign({ sku: sep[1], size: sep[2] }, slash ? { slash: true } : {});
    if (pattern.test(s)) return Object.assign({ sku: s, size: null }, slash ? { slash: true } : {});
    const m = /^(.+?)(?:\s*[·•]\s*|\s+)([A-Z0-9]{1,3})$/.exec(s);
    if (m && pattern.test(m[1])) return Object.assign({ sku: m[1], size: m[2] }, slash ? { slash: true } : {});
    return null;
  }
  /** How far (pt) a label's box may poke into the bottom of the outline's box and still stand under that charm (labelCharms `overlapPt`). */
  const LABEL_OVERLAP_PT = 3;
  /** How high (share of the outline's height) a label may stand inside the outline's box and still be measured against its lower edge (labelCharms, lowEdgeOver): a label
   *  up among the drawing is no label of it. */
  const LABEL_NOTCH_SHARE = 0.35;
  /** The lowest point of an outline's edge over x0…x1 (a vertical line at each of `n` places across, wherever it crosses the outline), or null when no line crosses it. */
  function lowEdgeOver(polys, x0, x1, n) {
    n = n || 12; let low = Infinity;
    for (let k = 0; k <= n; k++) {
      const x = x0 + (x1 - x0) * k / n;
      for (const p of polys) for (let i = 0; i < p.length; i++) {
        const a = p[i], b = p[(i + 1) % p.length];
        if (a[0] === b[0] || (a[0] - x) * (b[0] - x) > 0) continue;
        const y = a[1] + (b[1] - a[1]) * (x - a[0]) / (b[0] - a[0]); if (y < low) low = y;
      }
    }
    return low === Infinity ? null : low;
  }
  /** How far (pt) above a charm's top a name may stand and still be the title of that charm (labelCharms `titles`: about 10 mm; the zodiac names stand 4 mm above theirs). */
  const TITLE_GAP_PT = 30;
  /** The one character a SKU ends in after a separator ("HeartKey_Necklace_B" is "B"), upper case; "" when it ends in a longer word or has no separator. */
  const skuLetter = s => { const m = /(?:^|[^A-Za-z0-9])([A-Za-z0-9])$/.exec(String(s || "").trim()); return m ? m[1].toUpperCase() : ""; };
  /** A label written in several text runs on one baseline (a slash or a word in another style, a run broken where the artist changed the font) is read whole when the pieces together are a SKU and one of them
   *  stops at a connector ("Spider /" + "Web_1" is SPIDER - WEB_1, never the SKU WEB_1 with "Spider /" left behind as drawing). Pieces that are each a SKU stay separate labels (two SKUs under one charm, or the
   *  labels of two charms), a lone mark ("L", "R") beside a label is not half of it, a callout ("FRONT", "14 mm", "1/2") is never joined to anything, and runs further than about one letter-height apart are not one label. `texts` is changed in place:
   *  the joined runs are replaced by one text whose `segs` lists every run it came from; `out` gets { from: [the pieces], sku }. MASTER2 (Paul, 14 Oct 2026). */
  function joinLabelRuns(texts, pattern, out) {
    const box = t => t && !t.undecodable && t.str != null && t.bbox && t.bbox[3] > t.bbox[1];
    const callout = t => { const s = labelText(t.str); return !s || NOT_SKU.test(s) || NOT_SKU_SLASH.test(s); };
    const dangling = t => { const s = labelText(t.str); return /^[-+&\/]|[-+&\/]$/.test(s); };
    const cand = texts.filter(box);
    const near = (a, b) => { const h = Math.max(1, a.bbox[3] - a.bbox[1]); return Math.abs(b.bbox[1] - a.bbox[1]) <= 0.25 * h && Math.abs((b.bbox[3] - b.bbox[1]) - h) <= 0.35 * h; };
    const gapOf = (l, r) => r.bbox[0] - l.bbox[2];
    const used = new Set();
    for (const f of cand) {
      if (used.has(f) || callout(f) || !dangling(f)) continue;                  // only a piece that stops at a connector (a trailing or leading / - + &) starts a join: a lone "L" or "R" beside a label is a mark, not half of it
      const h = Math.max(1, f.bbox[3] - f.bbox[1]);
      const side = cand.filter(x => x !== f && !used.has(x) && !callout(x) && near(f, x));
      const right = side.filter(x => gapOf(f, x) >= -1 * h && gapOf(f, x) <= 1 * h).sort((a, b) => a.bbox[0] - b.bbox[0])[0] || null;
      const left = side.filter(x => gapOf(x, f) >= -1 * h && gapOf(x, f) <= 1 * h).sort((a, b) => b.bbox[2] - a.bbox[2])[0] || null;
      const tries = [[f, right], [left, f], [left, f, right]].map(c => c.filter(Boolean)).filter((c, i) => c.length > 1 && (i < 2 || (left && right)));
      for (const chain of tries) {
        // the runs are put together as they are written: a space inside a run stays, and where neither side carries one a space goes between them (the label is read with the spacing it was typed with, "Spider / Web_1")
        let str = String(chain[0].str); for (let i = 1; i < chain.length; i++) { const b = String(chain[i].str); str += (/\s$/.test(str) || /^\s/.test(b) ? "" : " ") + b; }
        str = str.replace(/\s+/g, " ").trim();
        if (!parseSkuLabel(str, pattern) || dangling({ str })) continue;
        const bbox = chain.reduce((a, x) => [Math.min(a[0], x.bbox[0]), Math.min(a[1], x.bbox[1]), Math.max(a[2], x.bbox[2]), Math.max(a[3], x.bbox[3])], chain[0].bbox.slice());
        const one = Object.assign({}, chain[0], { str, bbox, segs: chain.map(x => x.seg), joinedFrom: chain.map(x => String(x.str).trim()) });
        for (const x of chain) { used.add(x); const k = texts.indexOf(x); if (k >= 0) texts[k] = null; }
        texts.push(one); cand.push(one); used.add(one);
        out.push({ from: one.joinedFrom, sku: parseSkuLabel(str, pattern).sku });
        break;
      }
    }
    for (let i = texts.length - 1; i >= 0; i--) if (texts[i] == null) texts.splice(i, 1);
  }
  function labelCharms(parsed, charms, opts) {
    opts = Object.assign({ pattern: SKU_PATTERN_DEFAULT, gapPt: 18, widen: 0.25, overlapPt: LABEL_OVERLAP_PT }, opts || {});
    const runs = parsed.segments.concat(parsed.nested).filter(s => s.kind === "text");
    // a block that positions several strings is read string by string, each with its own box; the block stays the segment
    const texts = []; for (const r of runs) { if (r.pieces && r.pieces.length > 1) { for (const p of r.pieces) if (!p.outlined) texts.push(Object.assign({}, p, { seg: r })); } else if (!r.outlined) texts.push(Object.assign({}, r, { seg: r })); }   // (a letter drawn as outlines from live text is a drawing, not a label: section 3c)
    const labels = new Map(), unlabelled = [], orphans = [], duplicates = [], undecodable = [], labelSegs = new Set(), joinedRuns = [], skipped = [], captions = [];
    const live = charms.filter(c => c.mergedInto == null);
    joinLabelRuns(texts, opts.pattern, joinedRuns);
    // The lines under a charm are its SKUs, one per line: the first line sits within gapPt of the outline's bottom edge,
    // and every further line hangs directly under the line before it (a stacked list). Only the charm directly above the
    // list owns it; a charm without a list is reported unlabelled, and one SKU under two charms is reported, not shared.
    const lines = []; for (const t of texts) {
      if (t.undecodable || t.str == null) { if (t.chars > 0) undecodable.push({ bbox: t.bbox, chars: t.chars, font: t.font || null }); continue; }
      if (t.caption) { captions.push({ str: String(t.str).trim(), bbox: t.bbox && t.bbox.slice() }); continue; }   // (the word over a row of drawn letters: "LEFT", "MIDDLE", "RIGHT" names the row and is no SKU)
      const lab = parseSkuLabel(t.str, opts.pattern); if (!lab || !t.bbox) { if (!lab && t.bbox && String(t.str).trim()) skipped.push({ str: String(t.str).trim().slice(0, 60), bbox: t.bbox.slice() }); continue; }   // (text that is no SKU is kept by what it says and where, so a charm left without one can be explained)
      lines.push({ t, lab, cx: (t.bbox[0] + t.bbox[2]) / 2, top: t.bbox[3], bottom: t.bbox[1], h: Math.max(1, t.bbox[3] - t.bbox[1]) });
    }
    lines.sort((a, b) => b.top - a.top);                                 // top of the page first, so a list is met first line first
    const attached = [];                                                 // { line, charm }
    const edgeCache = new Map();                                         // outline → its flattened edge, for the lines measured against it
    const owner = new Map();                                             // "SKU" or "SKU__SIZE" → first charm index
    const under = (cx, c) => { const b = c.outline.bbox, w = b[2] - b[0]; return cx >= b[0] - w * opts.widen && cx <= b[2] + w * opts.widen; };
    // a letter drawn from live text is joined to its label when it is read (section 3c): the label of a narrow letter is not centred under it, and the letter's SKU is the one printed for it
    const sameBox = (a, b) => !!a && !!b && a.length === 4 && b.length === 4 && a.every((v, i) => Math.abs(v - b[i]) < 0.01);
    const drawnLetters = live.filter(c => c.outline && c.outline.textLabel);      // (none in a master with paths: the search below costs nothing there)
    for (const L of lines) {
      const linked = drawnLetters.length ? drawnLetters.find(c => sameBox(c.outline.textLabel, L.t.bbox)) || null : null;
      let best = linked, bestGap = linked ? linked.outline.bbox[1] - L.top : Infinity, bestDx = Infinity;
      for (const c of (linked ? [] : live)) {
        const gap = c.outline.bbox[1] - L.top;                          // outline bottom (y-up) minus label top
        if (gap < -1 || gap > opts.gapPt) continue;
        if (!under(L.cx, c)) continue;
        // the nearest outline above wins; within half a point the one whose middle the label is nearest does (a wide charm's widened strip reaches a small neighbour's label: WIDE_ONE_1 took SMALL_TWO_2)
        const dxc = Math.abs(L.cx - (c.outline.bbox[0] + c.outline.bbox[2]) / 2);
        if (best === null || gap < bestGap - 0.5 || (gap <= bestGap + 0.5 && dxc < bestDx)) { bestGap = Math.min(gap, bestGap); best = c; bestDx = dxc; }
      }
      if (!best) {                                                       // no outline right above: a line of a list already attached?
        let chain = null, chainGap = Infinity;
        for (const a of attached) { const gap = a.line.bottom - L.top; if (gap < -0.5 * L.h || gap > 1.8 * L.h) continue; if (!under(L.cx, a.charm)) continue; if (Math.abs(a.line.cx - L.cx) > Math.max(a.line.t.bbox[2] - a.line.t.bbox[0], L.t.bbox[2] - L.t.bbox[0])) continue; if (gap < chainGap) { chainGap = gap; chain = a.charm; } }
        if (!chain) {
          // A label whose box pokes a hair into the outline's own box still stands under that charm: a font's box is taller than its letters, and a mortarboard's tassel or a
          // crescent's horn hangs a point or two below the box the label is measured from (GRAD CAP 1 sat 1.2 pt inside it, Crescent_50058 1.3 pt). Only when no outline is
          // cleanly above the line and no list holds it; the label's lower edge must still be below the outline's, its middle under the outline as always, the nearest wins.
          // Deeper than overlapPt into the box, the line is measured against the outline's own lower edge over the line's width (SKUs_BEADY_2026-1023): Joy_53599 stood 3.3 pt
          // into the box of its round ornament and is 0.2 pt clear of the circle itself (the box is the curve's control points); Jumping_35230 stands between the horse's legs,
          // 4.3 pt up inside the box, 2 pt clear of the belly above it.
          let ov = null, ovDepth = Infinity;
          for (const c of live) {
            const b = c.outline.bbox, gap = b[1] - L.top; if (gap >= -1 || !under(L.cx, c)) continue;
            let depth = -gap;
            if (gap < -opts.overlapPt || L.bottom > b[1]) {
              if (L.top > b[1] + LABEL_NOTCH_SHARE * (b[3] - b[1])) continue;
              let polys = edgeCache.get(c.outline); if (!polys) { polys = flatten(c.outline, 8); edgeCache.set(c.outline, polys); }
              const low = lowEdgeOver(polys, L.t.bbox[0], L.t.bbox[2]); if (low == null || L.bottom > low) continue;
              depth = L.top - low; if (depth > opts.overlapPt) continue;
            }
            if (depth < ovDepth) { ovDepth = depth; ov = c; }
          }
          if (!ov) { orphans.push({ sku: L.lab.sku, size: L.lab.size, str: L.t.str, bbox: L.t.bbox }); continue; }
          best = ov; bestGap = -ovDepth;
        } else { best = chain; bestGap = chainGap; }
      }
      for (const sg of L.t.segs || [L.t.seg]) labelSegs.add(sg); attached.push({ line: L, charm: best });
      const key = L.lab.size ? `${L.lab.sku}__${L.lab.size}` : L.lab.sku;
      if (!owner.has(key)) owner.set(key, []);
      const prev = labels.get(best.index);
      if (prev) { if (!prev.extra.some(x => x.sku === L.lab.sku && x.size === L.lab.size)) { const x = Object.assign({ sku: L.lab.sku, size: L.lab.size, str: L.t.str, bbox: L.t.bbox }, L.lab.slash ? { slash: true } : {}); prev.extra.push(x); owner.get(key).push({ charm: best, ref: x, primary: false }); } continue; }
      const l = Object.assign({ sku: L.lab.sku, size: L.lab.size, seg: L.t.seg, gap: bestGap, str: L.t.str, bbox: L.t.bbox, extra: [] }, L.lab.slash ? { slash: true } : {});
      labels.set(best.index, l); owner.get(key).push({ charm: best, ref: l, primary: true });
      best.label = L.t.seg; best.sku = L.lab.sku; best.skuSize = L.lab.size;
    }
    // One SKU written under more than one charm is reported, and the first one keeps it. A size belongs to a SKU only
    // when the sheet says so, in the label itself (" · S"): the shop sells one thing per SKU unless its listing offers a
    // size, so reading two drawings of a design as two sizes held every order for them against a size nobody asked for.
    const dim = c => { const b2 = c.outline.bbox; return Math.max(b2[2] - b2[0], b2[3] - b2[1]); };
    const drop = (charm, ref) => { const l = labels.get(charm.index); if (!l) return; if (ref === l) { if (l.extra.length) { const nx = l.extra.shift(); l.sku = nx.sku; l.size = nx.size; l.str = nx.str; l.bbox = nx.bbox; charm.sku = nx.sku; charm.skuSize = nx.size; } else { labels.delete(charm.index); charm.sku = null; charm.skuSize = null; charm.label = null; } } else l.extra = l.extra.filter(x => x !== ref); };
    for (const [, uses] of owner) {
      if (uses.length < 2) continue;
      const byCharm = new Map(); for (const u of uses) if (!byCharm.has(u.charm.index)) byCharm.set(u.charm.index, u);
      const list = [...byCharm.values()]; if (list.length < 2) continue;
      for (const u of list.slice(1)) {
        const toMm = 25.4 / 72, mm = (dim(u.charm) * toMm).toFixed(1), keptMm = (dim(list[0].charm) * toMm).toFixed(1);
        duplicates.push({ sku: u.ref.sku, size: u.ref.size || null, also: `charm #${list[0].charm.index}`, charmIndex: u.charm.index, firstIndex: list[0].charm.index, mm: +mm, keptMm: +keptMm });
        drop(u.charm, u.ref);
      }
    }
    for (const [index, l] of labels) { const c = live.find(x => x.index === index); if (c) c.extraSkus = l.extra; }
    /* A name written ABOVE a charm that already has its own SKU under it is a title, not "a SKU with no charm above it" (the 12 zodiac signs of the 15 Oct 2026 master: "ARIES" in cyan over the charm
       whose label, under it, is Zodiac_Huggie-0: all 12 were listed in red as orphans). It must stand over the middle of that charm, close above its top (TITLE_GAP_PT), with the charm's own label under it.
       A line that fits no charm that way stays an orphan, and a title is never silent: `titles` names each one and the charm it stands over. */
    const titles = [];
    for (let i = orphans.length - 1; i >= 0; i--) {
      const o = orphans[i]; if (!o.bbox) continue;
      const cx = (o.bbox[0] + o.bbox[2]) / 2; let host = null, hostGap = Infinity;
      for (const c of live) {
        const l2 = labels.get(c.index); if (!l2 || !l2.bbox) continue;
        const b = c.outline.bbox, top = Math.max(b[3], c.bbox ? c.bbox[3] : b[3]), w = b[2] - b[0], gap = o.bbox[1] - top;
        if (gap < -1 || gap > TITLE_GAP_PT || cx < b[0] - 0.25 * w || cx > b[2] + 0.25 * w || l2.bbox[3] > b[1] + 3) continue;   // (its own label is under it)
        if (gap < hostGap) { hostGap = gap; host = l2; }
      }
      if (host) { titles.unshift({ str: String(o.str).trim(), sku: o.sku, over: host.sku, bbox: o.bbox.slice() }); orphans.splice(i, 1); }
    }
    /* Words written ON a design that has its own SKU under it (live text inside its cut outline: "The Martins" on a cottage, the days of a calendar, "Best Artist" on a crayon) are no SKU
       with no charm above them: 43 of the 45 "orphan labels" of SKUs_BEADY_2026-1023 were. They are the design's live text, which the grouping takes out of the piece as sample text
       (sampleTextOf), so they are said as that: `onDesign` names each one and the SKU of the design it is written on. A line inside a charm WITHOUT a SKU stays an orphan (it may be its label). */
    const onDesign = [];
    for (let i = orphans.length - 1; i >= 0; i--) {
      const o = orphans[i]; if (!o.bbox) continue;
      const cx = (o.bbox[0] + o.bbox[2]) / 2, cy = (o.bbox[1] + o.bbox[3]) / 2; let host = null, hostArea = Infinity;
      for (const c of live) {
        const l2 = labels.get(c.index), b = c.outline.bbox; if (!l2 || cx < b[0] || cx > b[2] || cy < b[1] || cy > b[3] || bbArea(b) >= hostArea) continue;
        let polys = edgeCache.get(c.outline); if (!polys) { polys = flatten(c.outline, 8); edgeCache.set(c.outline, polys); }
        if (pointInPolys(cx, cy, polys)) { host = l2; hostArea = bbArea(b); }
      }
      if (host) { onDesign.unshift({ str: String(o.str).trim(), on: host.sku, bbox: o.bbox.slice() }); orphans.splice(i, 1); }
    }
    /* Letters set inside a design (liftTextDesigns `inlays`): a single glyph lying inside a charm's outline whose SKU ends in that very character after a separator ("HeartKey_Necklace_B" and the B in its
       key) is that design's own letter. It goes on the charm as `inlayLetters`, and integrateRings welds it into the cut line. A letter that is not the last word of a SKU stays what it always was: sample
       text on a piece (the initial on a disc). `inlays` names each one that was picked, so the run can say so. */
    const inlays = [], inlayPool = parsed && parsed.textDesign && parsed.textDesign.inlays, inlayTaken = new Set();   // (the pool stays as it was: a second labelCharms on the same page picks the same letters)
    if (inlayPool && inlayPool.length) for (const c of live) {
      const l = labels.get(c.index); if (!l || !c.outline || !c.outline.bbox) continue;
      const want = new Set([l].concat(l.extra || []).map(x => skuLetter(x.sku)).filter(Boolean)); if (!want.size) continue;
      const b = c.outline.bbox, cxm = (b[0] + b[2]) / 2, cym = (b[1] + b[3]) / 2;
      const hits = inlayPool.filter(g => g && g.ink && want.has(String(g.char).toUpperCase()) && overlapFrac(g.ink, b) >= 0.9 && !inlayTaken.has(g))
        .sort((x, y) => Math.hypot((x.ink[0] + x.ink[2]) / 2 - cxm, (x.ink[1] + x.ink[3]) / 2 - cym) - Math.hypot((y.ink[0] + y.ink[2]) / 2 - cxm, (y.ink[1] + y.ink[3]) / 2 - cym));
      if (!hits.length) continue;
      inlayTaken.add(hits[0]); c.inlayLetters = [{ char: hits[0].char, items: hits[0].items }]; inlays.push({ sku: l.sku, char: hits[0].char, index: c.index });
    }
    // text written under a charm that does have a SKU and is no part of it ("Spider /" over "WEB_1") is said: a half label must not vanish without a word
    const ignoredText = [];
    for (const t of skipped) {
      const s2 = labelText(t.str); if (!s2 || NOT_SKU.test(s2) || NOT_SKU_SLASH.test(s2)) continue;
      const cx = (t.bbox[0] + t.bbox[2]) / 2;
      for (const c of live) { const l2 = labels.get(c.index); if (!l2) continue; const b = c.outline.bbox, w = b[2] - b[0]; if (cx >= b[0] - 0.25 * w && cx <= b[2] + 0.25 * w && t.bbox[3] <= b[1] + 3 && t.bbox[3] >= b[1] - 22) { ignoredText.push({ str: t.str, sku: l2.sku }); break; } }
    }
    // parts of a charm that the grouping left as charms of their own (a loose hoop, the same outline drawn twice, a piece nested in a hole) join it before anything is counted as unlabelled
    const parts = opts.absorb === false ? { absorbed: [], looseRings: [] } : absorbLooseParts(charms, labels);
    // a label text is never charm material, whichever charm the grouping attached it to
    for (const c of charms) {
      const before = c.members.length;
      c.members = c.members.filter(m => !labelSegs.has(m));
      if (c.members.length !== before) { recomputeTopIndices(c, parsed); c.bbox = c.members.reduce((a, m) => bbUnion(a, m.bbox), null) || c.outline.bbox.slice(); }   // the label's box never widens the charm
      if (c.mergedInto == null && !labels.has(c.index)) unlabelled.push(c.index);
    }
    let skuCount = 0; for (const l of labels.values()) skuCount += 1 + l.extra.length;
    return { labels, unlabelled, orphans, duplicates, undecodable, skuCount, absorbed: parts.absorbed, looseRings: parts.looseRings, joined: joinedRuns, skipped: skipped.slice(0, 5000), ignoredText: ignoredText.slice(0, 200), captions, titles, inlays, onDesign };
  }
  /* ═══ 5a″ · parts of a charm that came out of the grouping as charms of their own ═════════════════════
     groupCharms makes a charm of every closed cut outline that is no detail and no attached ring. Three kinds of part still stood alone, and each was counted as "a charm with no SKU
     under it" and left out of the design it belongs to (Paul's SKU file of 14 Oct 2026: 4 of its 10 "unlabelled charms" were such parts; its two cyan hoops are taken by ringHostOf now, see concentricCircles):
       · a hoop (a 6.5 or 9.35 pt washer, one path or two circles) drawn beside its charm that the grouping did not take, so integrateRings (which only sees a charm's own members) never welded it;
       · the same outline written twice at the same place (the hummingbird's outline is in the file twice): one cut line, not a second charm;
       · a piece that sits inside the outer edge of a LABELLED charm, in the hole of its plate (the plug of the Circle_4432 / Circle_4443 rings): a part of that design, drawn into it (a cut line in a window of the plate is no hanging hole: charm-nest-geom.js holeUpAngle).
     A part is set against the charm it belongs to (a loose hoop also joins its members and box); it keeps its place in the charm list marked `mergedInto` (the mark every reader of the charms already honours), so nothing is deleted.
     Only a charm that no label claimed is ever absorbed. A hoop that cannot be attached (no charm within reach of it, or two charms as near) stays as it was and is reported in `looseRings`
     with the nearest SKU, so it is neither dropped nor guessed. Reach is integrateRings' own (HOOP_REACH_PT for a washer, HOOP_LONE_REACH_PT for a lone circle, measured from the hoop's rim). */
  function absorbLooseParts(charms, labels) {
    const out = { absorbed: [], looseRings: [] };
    const alive = () => charms.filter(c => c.mergedInto == null && c.outline && c.outline.bbox && c.outline.subpaths);
    const cache = new Map(), polysOf = c => { let p = cache.get(c.outline); if (!p) { p = flatten(c.outline, 8); cache.set(c.outline, p); } return p; };
    const skuOf = c => { const l = c && labels.get(c.index); return l ? l.sku : null; };
    // draw: the part's own lines go into the charm (a loose hoop: integrateRings then welds it). A part that is already drawn by its charm (the same outline written twice), or that is a piece of its
    // own (a piece in a plate's hole, the plug of a ring, is drawn into the charm: Paul, 15 Oct 2026, "the circle is missing the inside smaller circle") is joined or set aside as `draw` says.
    const join = (u, h, why, draw, more) => {
      if (draw) { for (const m of u.members) if (!h.members.includes(m)) h.members.push(m); h.bbox = bbUnion(h.bbox, u.bbox); h.topIndices = [...new Set((h.topIndices || []).concat(u.topIndices || []))]; }
      u.mergedInto = h.index; u.absorbedAs = why;
      out.absorbed.push(Object.assign({ index: u.index, into: h.index, sku: skuOf(h), why, drawn: !!draw, bbox: u.outline.bbox.slice() }, more || {}));
    };
    const sameOutline = (a, b) => {
      for (let k = 0; k < 4; k++) if (Math.abs(a.bbox[k] - b.bbox[k]) > 0.05) return false;
      const A = a.subpaths, B = b.subpaths; if (!A.length || A.length !== B.length) return false;
      for (let i = 0; i < A.length; i++) { if (A[i].length !== B[i].length) return false; for (let j = 0; j < A[i].length; j++) { const p = A[i][j], q = B[i][j]; if (p[0] !== q[0] || p.length !== q.length) return false; for (let k = 1; k < p.length; k++) if (Math.abs(p[k][0] - q[k][0]) > 0.05 || Math.abs(p[k][1] - q[k][1]) > 0.05) return false; } }
      return true;
    };
    const loose = () => alive().filter(c => !labels.has(c.index)).sort((a, b) => a.index - b.index);
    // 1 · the same outline written twice: set against the first one (charms are looked up by where their box starts: a master holds thousands)
    { const byX = new Map(), key = c => Math.round(c.outline.bbox[0] * 10);
      for (const c of alive()) { const k = key(c); if (!byX.has(k)) byX.set(k, []); byX.get(k).push(c); }
      for (const u of loose()) {
        const k = key(u), near = [].concat(byX.get(k - 1) || [], byX.get(k) || [], byX.get(k + 1) || []);
        const h = near.filter(c => c !== u && c.index < u.index && c.mergedInto == null).sort((a, b) => (labels.has(b.index) - labels.has(a.index)) || a.index - b.index).find(c => sameOutline(u.outline, c.outline));
        if (h) join(u, h, "same outline drawn twice", false);
      } }
    // 2 · a loose hoop: the nearest charm within the hoop's reach takes it, and integrateRings welds it with the charm's own hoops
    let V = null; try { V = vec(); } catch (_) {}
    const hosts = alive();
    if (V) for (const u of loose()) {
      let hoops; try { hoops = findHoops({ outline: null, members: [u.outline] }, V); } catch (_) { continue; }
      const hoop = hoops.length === 1 ? hoops[0] : null;
      if (!hoop || !hoop.members.includes(u.outline) || u.members.some(m => m !== u.outline && !hoop.members.includes(m))) continue;
      const ro = hoop.outer.r, reach = hoop.aperture ? HOOP_REACH_PT : HOOP_LONE_REACH_PT;
      const near = [];
      for (const h of hosts) {
        if (h === u || h.mergedInto != null || Math.max(h.outline.bbox[2] - h.outline.bbox[0], h.outline.bbox[3] - h.outline.bbox[1]) <= HOOP_OUTER_MAX_PT) continue;     // a host is a charm, not another ring or speck
        const polys = polysOf(h), d = distToPolys(hoop.cx, hoop.cy, polys);
        if (pointInPolys(hoop.cx, hoop.cy, polys) && d >= ro - 0.01) continue;                                                              // a circle enclosed by a charm is that charm's cut-out, not a hoop
        near.push({ h, gap: d - ro });
      }
      near.sort((a, b) => a.gap - b.gap);
      const best = near[0], second = near[1], where = { index: u.index, bbox: u.outline.bbox.slice(), nearSku: best ? skuOf(best.h) : null };
      if (!best || best.gap > reach) { out.looseRings.push(Object.assign(where, { why: best ? `no charm within ${reach} pt of the ring (the nearest is ${best.gap.toFixed(1)} pt away)` : "no charm for it to hang on" })); continue; }
      if (second && second.gap <= reach && second.gap - best.gap < 1) { out.looseRings.push(Object.assign(where, { why: `the ring is as near charm #${second.h.index} as charm #${best.h.index}: a person says which one it hangs on` })); continue; }
      join(u, best.h, "loose hoop", true, { gapPt: +best.gap.toFixed(2) });
    }
    // 3 · a piece inside the outer edge of a labelled charm (in the hole of its plate): the smallest such charm takes it
    const labelled = hosts.filter(h => labels.has(h.index));
    for (const u of loose()) {
      const pts = samples(u.outline, cache), ub = bbArea(u.outline.bbox); if (!pts.length) continue;
      let host = null, hostArea = Infinity;
      for (const h of labelled) {
        if (h === u || h.mergedInto != null) continue;
        const a = bbArea(h.outline.bbox); if (a <= ub * 1.5 || a >= hostArea || !bbInter(u.outline.bbox, h.outline.bbox)) continue;
        const rim = polysOf(h).reduce((m, p) => (!m || bbArea(polyBox(p)) > bbArea(polyBox(m)) ? p : m), null);
        if (rim && pts.every(q => pointInPolys(q[0], q[1], [rim]))) { host = h; hostArea = a; }
      }
      if (host) join(u, host, "piece inside the charm's own outline", true);          // drawn into the design: the plug of the Circle_4432 ring is cut with it (the hanging-hole rule ignores a cut line in a window of the plate)
    }
    // 4 · the other half of a design drawn as two outlines that share a seam (PHOENIX_30705 in SKUs_BEADY_2026-1023: a yin-yang of two birds, each bird its own closed cut line, the two meeting
    //     along an S, ONE ring for the whole): the label stood under the half without the ring, so the library got half a phoenix with no hanging hole and the half with the ring was "a charm
    //     with no SKU". The halves are one charm and one cut line: the two outlines are united (the seam is not cut: it would leave the ringless half loose). Only when it surely is one piece:
    //     a long shared seam, no material drawn twice, one lump together, the boxes over each other (not a row of two pieces side by side: charm-nest-pair.js rowsOf), and exactly ONE ring
    //     between them. Two halves that each carry a ring are two pieces (the BEST FRIENDS broken heart) and stay as they are.
    if (V) for (const u of loose()) {
      const ub = u.outline.bbox, uPolys = polysOf(u);
      let best = null;
      for (const h of labelled) {
        if (h === u || h.mergedInto != null || !h.outline.subpaths) continue;
        const hb = h.outline.bbox, iw = Math.min(ub[2], hb[2]) - Math.max(ub[0], hb[0]), ih = Math.min(ub[3], hb[3]) - Math.max(ub[1], hb[1]);
        if (iw < SEAM_BOX_OVERLAP * Math.min(ub[2] - ub[0], hb[2] - hb[0]) || ih < SEAM_BOX_OVERLAP * Math.min(ub[3] - ub[1], hb[3] - hb[1])) continue;
        const hPolys = polysOf(h); let seam = 0, perU = 0, perH = 0;
        for (const p of uPolys) for (let i = 0; i < p.length; i++) { const a = p[i], b = p[(i + 1) % p.length], len = Math.hypot(b[0] - a[0], b[1] - a[1]); perU += len; if (distToPolys((a[0] + b[0]) / 2, (a[1] + b[1]) / 2, hPolys) <= SEAM_PT) seam += len; }
        for (const p of hPolys) for (let i = 0; i < p.length; i++) { const a = p[i], b = p[(i + 1) % p.length]; perH += Math.hypot(b[0] - a[0], b[1] - a[1]); }
        if (seam < SEAM_SHARE * Math.min(perU, perH) || (best && seam <= best.seam)) continue;
        best = { h, seam };
      }
      if (!best) continue;
      const h = best.h, ringsOf = c => { try { return findHoops(c, V).length; } catch (_) { return -1; } }, ru = ringsOf(u), rh = ringsOf(h);
      if (ru < 0 || rh < 0 || ru + rh !== 1) continue;
      const weld = seamWeld(h, u, V); if (!weld) continue;
      join(u, h, "other half of the design (its cut line shares a seam with this one: welded into one)", true, { seamPt: +best.seam.toFixed(1) });
      weld();
    }
    return out;
  }
  /** Seam welding (absorbLooseParts rule 4): a long stretch (SEAM_SHARE of the shorter outline) within SEAM_PT of the other outline, the boxes over each other by SEAM_BOX_OVERLAP both ways. */
  const SEAM_PT = 0.4, SEAM_SHARE = 0.2, SEAM_BOX_OVERLAP = 0.3;
  /** The weld of two outlines that share a seam into one cut line (the halves' union), or null when they are not one lump or are drawn over each other. Returns a function that
   *  replaces h's outline (and the other half's) with the union, written as a hairline stroke the way weldInlays and integrateRings write theirs; nothing is changed until it is called. */
  function seamWeld(h, u, V) {
    const a = h.outline, b = u.outline, pts = sp => V.flatten(sp).points, A = a.subpaths.map(pts), B = b.subpaths.map(pts);
    const area = list => list.reduce((s, p) => s + (p.hole ? -1 : 1) * polyArea(p.points), 0);
    const ua = area(V.boolean(A, [], "union", "evenodd")), ub = area(V.boolean(B, [], "union", "evenodd")), united = V.boolean(A, B, "union", "evenodd", "evenodd");
    const exteriors = united.filter(p => !p.hole), holes = united.filter(p => p.hole && polyArea(p.points) >= .1);
    if (exteriors.length !== 1 || ua + ub - area(united) > 0.05 * Math.min(ua, ub)) return null;   // one piece, and no material drawn twice
    const replaced = new Set([a, ...(a.parts || []), b, ...(b.parts || [])].filter(Boolean)), parents = new Set([...replaced].map(p => p.parent).filter(i => i != null));
    if (h.members.concat(u.members).some(m => !replaced.has(m) && parents.has(m.parent) && m.kind !== "path")) return null;   // (a text in the outlines' own group could not be redrawn)
    return () => {
      const base = { kind: "path", manufacturingRole: "cut", synthetic: true, paintOp: "S", stroke: true, fill: false, strokeRGB: [0, 0, 0], fillRGB: [0, 0, 0], lwPt: a.stroke ? (a.lwPt || CUT_HAIRLINE_PT) : CUT_HAIRLINE_PT, closed: true, depth: a.depth || 0, layer: a.layer || null, start: -1, end: -1 };
      const outline = { ...a, ...base, subpaths: exteriors.concat(holes).map(p => V.subpath(p.points)), bbox: bboxOf(exteriors.flatMap(p => p.points)), parts: [...replaced], welded: (a.welded || 0) + 1 };
      h.dropIndices = new Set([...(h.dropIndices || []), ...[...replaced].map(p => p.parent ?? p.index).filter(i => i != null)]);
      for (const m of h.members) if (!replaced.has(m) && parents.has(m.parent)) m.synthetic = true;
      h.members = h.members.filter(m => !replaced.has(m)); h.members.push(outline); h.outline = outline;
      h.bbox = h.members.reduce((acc, m) => bbUnion(acc, m.bbox), null);
    };
  }
  const polyBox = poly => poly.reduce((b, q) => b ? [Math.min(b[0], q[0]), Math.min(b[1], q[1]), Math.max(b[2], q[0]), Math.max(b[3], q[1])] : [q[0], q[1], q[0], q[1]], null);
  /** Top-level indices a charm's writer keeps, from its current members (a Do stays while any of its children is a member). */
  function recomputeTopIndices(c, parsed) {
    const tops = new Set();
    for (const m of c.members) { const t = m.parent != null ? m.parent : m.index; if (t != null) tops.add(t); }
    c.topIndices = (c.topIndices || []).filter(t => tops.has(t)).concat([...tops].filter(t => !(c.topIndices || []).includes(t)));
    void parsed;
    return c.topIndices;
  }
  /* A grouping worked out in a worker names the worker's copies of the page's segments, and the page matches labels,
     frames and stray marks to charms by identity. Each segment is marked with its place in the page's lists before the
     grouping, and the page swaps every marked copy for its own object. Without that a SKU label was never taken off its
     charm: it went into the charm's design file, onto every sheet beside it, and stopped the sheet's .dxf. */
  function groupForTransfer(parsed, opts) {
    parsed.segments.forEach((s, i) => { s.pageRef = "s" + i; });
    (parsed.nested || []).forEach((s, i) => { s.pageRef = "n" + i; });
    const g = groupCharms(parsed, opts);
    g.pageFrames = parsed._frames || [];
    return g;
  }
  /** What the grouping decides ABOUT a segment and writes on it: the shop role (`manufacturingRole`: the red engraving inside a cut line, a body drawn on an engraving
   *  layer, hatching), the black-fill and thin-strip hatching flags, and the notes of what it took out of a charm. The browser groups in a worker, on a copy of the page's
   *  segments, so these exist only on the copy; adoptGrouping carries them back to the page's own segment. Without that the page read a design differently from the server,
   *  the audit and the catalogue index: the BASKETBALL's seams (a red outline on the CUT layer, engraving by the role rule) were a cut line in the app, drawn as black double lines
   *  on the Back engraving card and as cut-out strips on the sheet. */
  const GROUPING_STAMPS = ["manufacturingRole", "hatchBlue", "hatchStrip", "hatchLine", "marker", "sample", "stray"];
  function adoptGrouping(g, parsed) {
    const own = v => { const r = v.pageRef; if (typeof r !== "string") return null; const m = (r[0] === "s" ? parsed.segments : parsed.nested || [])[+r.slice(1)]; return m && m.kind === v.kind ? m : null; };
    const seen = new Map();
    const walk = v => {
      if (!v || typeof v !== "object" || ArrayBuffer.isView(v) || v instanceof ArrayBuffer || v instanceof Map || v instanceof Set) return v;
      if (seen.has(v)) return seen.get(v);
      const mine = own(v); seen.set(v, mine || v);
      if (mine) { if (mine !== v) for (const k of GROUPING_STAMPS) if (v[k] !== undefined && mine[k] !== v[k]) mine[k] = v[k]; return mine; }
      if (Array.isArray(v)) for (let i = 0; i < v.length; i++) v[i] = walk(v[i]);
      else for (const k of Object.keys(v)) v[k] = walk(v[k]);
      return v;
    };
    walk(g);
    if (g.pageFrames) { parsed._frames = g.pageFrames; delete g.pageFrames; }
    return g;
  }
  const geometry = () => root.CharmNestGeom || (typeof require === "function" ? require("./charm-nest-geom.js") : null);
  const pathRole = m => geometry().pathRole(m);
  const isCutLine = m => geometry().isCutLine(m);
  /** Only manufacturing cut paths remove material; engraving colours never do. */
  function cutLinesOf(c) { return c.members.filter(m => m !== c.outline && isCutLine(m)); }
  /** A segment with every point and Bézier handle mapped through M (points and control points alike). */
  function transformSegment(seg, M) {
    const P = p => ap(M, p[0], p[1]);
    const subpaths = (seg.subpaths || []).map(sub => sub.map(s => s[0] === "m" || s[0] === "l" ? [s[0], P(s[1])] : s[0] === "c" ? ["c", P(s[1]), P(s[2]), P(s[3])] : s.slice()));
    const pts = []; for (const sub of subpaths) for (const s of sub) for (let i = 1; i < s.length; i++) pts.push(s[i]);
    return Object.assign({}, seg, { subpaths, bbox: bboxOf(pts), lwPt: (seg.lwPt || 0) * scaleOf(M), transformed: true, original: seg.original || seg });
  }

  /* ═══ 5b · work area ═══════════════════════════════════════════════════
     The plate the charms were laid out on. Priority: a drawn frame (a rectangle enclosing ≥ 2 charms), then the
     artboard if it is plate-sized, then the tight extent of the largest cluster of charms (charms within `gapPt`
     of one another). Matched to the given plates with a tolerance, since a nested block never fills its plate exactly. */
  function detectWorkArea(parsed, charms, plates, opts) {
    opts = Object.assign({ gapPt: 20, tolMm: 6 }, opts || {});
    const MM = 25.4 / 72;
    const matchPlate = (wPt, hPt) => {
      let best = null;
      for (const p of plates || []) { const dw = Math.abs(wPt * MM - p.wMm), dh = Math.abs(hPt * MM - p.hMm); const fits = wPt * MM <= p.wMm + opts.tolMm && hPt * MM <= p.hMm + opts.tolMm; const score = dw + dh; if (fits && (!best || score < best.score)) best = { id: p.id, wMm: p.wMm, hMm: p.hMm, score }; }
      // a block must fill most of the plate it is matched to, or it is just a few charms and tells us nothing
      if (best && (wPt * MM) * (hPt * MM) < 0.5 * best.wMm * best.hMm) best = null;
      return best;
    };
    const frames = (parsed._frames || []);
    if (frames.length) { const f = frames[0].bbox; const w = f[2] - f[0], h = f[3] - f[1]; return { source: "frame", wPt: w, hPt: h, bbox: f, count: charms.length, match: matchPlate(w, h), outside: 0 }; }
    const ab = matchPlate(parsed.pageW, parsed.pageH);
    if (ab) return { source: "artboard", wPt: parsed.pageW, hPt: parsed.pageH, bbox: [0, 0, parsed.pageW, parsed.pageH], count: charms.length, match: ab, outside: 0 };
    // clusters by bbox proximity (single-link)
    const n = charms.length, parent = charms.map((_, i) => i);
    const find = i => parent[i] === i ? i : (parent[i] = find(parent[i]));
    const near = (a, b, g) => !(a[2] + g < b[0] || b[2] + g < a[0] || a[3] + g < b[1] || b[3] + g < a[1]);
    for (let i = 0; i < n; i++) for (let j = i + 1; j < n; j++) if (near(charms[i].bbox, charms[j].bbox, opts.gapPt)) parent[find(i)] = find(j);
    const groups = new Map(); charms.forEach((c, i) => { const r = find(i); if (!groups.has(r)) groups.set(r, []); groups.get(r).push(c); });
    let best = null;
    for (const list of groups.values()) { const bb = list.reduce((a, c) => a ? [Math.min(a[0], c.bbox[0]), Math.min(a[1], c.bbox[1]), Math.max(a[2], c.bbox[2]), Math.max(a[3], c.bbox[3])] : c.bbox.slice(), null); const area = (bb[2] - bb[0]) * (bb[3] - bb[1]); if (!best || area > best.area) best = { bb, list, area }; }
    if (!best) return { source: "none", wPt: parsed.pageW, hPt: parsed.pageH, bbox: [0, 0, parsed.pageW, parsed.pageH], count: 0, match: null, outside: 0 };
    const w = best.bb[2] - best.bb[0], h = best.bb[3] - best.bb[1];
    return { source: "cluster", wPt: w, hPt: h, bbox: best.bb, count: best.list.length, match: matchPlate(w, h), outside: n - best.list.length };
  }

  /* ═══ 6 · silhouettes + thumbnails ═════════════════════════════════════ */
  function pathToCanvas(ctx, seg, tx) {
    const P = (p) => tx(p[0], p[1]);
    for (const sub of seg.subpaths) for (const s of sub) {
      if (s[0] === "m") { const p = P(s[1]); ctx.moveTo(p[0], p[1]); }
      else if (s[0] === "l") { const p = P(s[1]); ctx.lineTo(p[0], p[1]); }
      else if (s[0] === "c") { const a = P(s[1]), b = P(s[2]), c = P(s[3]); ctx.bezierCurveTo(a[0], a[1], b[0], b[1], c[0], c[1]); }
      else if (s[0] === "h") ctx.closePath();
    }
  }
  function makeCanvas(w, h) {
    if (typeof OffscreenCanvas !== "undefined") return new OffscreenCanvas(w, h);
    const c = document.createElement("canvas"); c.width = w; c.height = h; return c;
  }
  /** Flood from the border over `open` cells (1 = passable). Returns reached mask. */
  function floodFromBorder(open, w, h) {
    const seen = new Uint8Array(w * h), stack = new Int32Array(w * h);
    let sp = 0;
    const push = (i) => { if (!seen[i] && open[i]) { seen[i] = 1; stack[sp++] = i; } };
    for (let x = 0; x < w; x++) { push(x); push((h - 1) * w + x); }
    for (let y = 0; y < h; y++) { push(y * w); push(y * w + w - 1); }
    while (sp) { const i = stack[--sp]; const x = i % w, y = (i - x) / w; if (x > 0) push(i - 1); if (x < w - 1) push(i + 1); if (y > 0) push(i - w); if (y < h - 1) push(i + w); }
    return seen;
  }
  function fnv(str) { let h = 0x811c9dc5; for (let i = 0; i < str.length; i++) { h ^= str.charCodeAt(i); h = Math.imul(h, 0x01000193) >>> 0; } return h.toString(16).padStart(8, "0"); }

  /**
   * For each charm: rasterise ONLY the outline path, flood from the border,
   * everything unreached + the stroke itself is the silhouette. Adds
   * bits/w/h/scale/areaPt2/open/hash/thumb to each charm.
   */
  async function buildSilhouettes(parsed, charms, scale, onProgress) {
    scale = scale || 6;
    for (let ci = 0; ci < charms.length; ci++) {
      const c = charms[ci], o = c.outline;
      const pad = Math.max(c.strokePt / 2, ...c.members.map(m => (m.lwPt || 0) / 2)) + 1;
      // canvas covers the whole charm (outline + every member), so ink outside the outline still counts as material
      const bx0 = c.bbox[0] - pad, by0 = c.bbox[1] - pad, bx1 = c.bbox[2] + pad, by1 = c.bbox[3] + pad;
      const w = Math.max(2, Math.ceil((bx1 - bx0) * scale)), h = Math.max(2, Math.ceil((by1 - by0) * scale));
      const cv = makeCanvas(w, h), ctx = cv.getContext("2d", { willReadFrequently: true });
      ctx.clearRect(0, 0, w, h);
      const tx = (x, y) => [(x - bx0) * scale, (by1 - y) * scale];
      ctx.beginPath(); pathToCanvas(ctx, o, tx);
      ctx.lineWidth = Math.max(c.strokePt * scale, 1.5); ctx.strokeStyle = "#000"; ctx.lineJoin = "round"; ctx.lineCap = "round";
      ctx.stroke();
      if (o.fill) { ctx.fillStyle = "#000"; ctx.fill(o.paintOp.endsWith("*") ? "evenodd" : "nonzero"); }
      const img = ctx.getImageData(0, 0, w, h).data;
      const open = new Uint8Array(w * h); let inkN = 0;
      for (let i = 0, j = 3; i < w * h; i++, j += 4) { if (img[j] > 40) inkN++; else open[i] = 1; }
      const reached = floodFromBorder(open, w, h);
      const bits = new Uint8Array(w * h); let n = 0, interior = 0;
      for (let i = 0; i < w * h; i++) { if (!reached[i]) { bits[i] = 1; n++; if (open[i]) interior++; } }
      // Final silhouette: outline + every member (rings, details, text, engraving), flood-filled
      // together so that a jump ring's hole is solid material — nothing may nest inside a ring —
      // exactly what the render verifier will see when it floods the written layer.
      const others = c.members.filter(m => m !== o);
      if (others.length) {
        drawSegments(ctx, others, tx, scale, true);           // on top of the stroked/filled outline already drawn
        const img2 = ctx.getImageData(0, 0, w, h).data;
        const open2 = new Uint8Array(w * h);
        for (let i = 0, j = 3; i < w * h; i++, j += 4) if (img2[j] <= 40) open2[i] = 1;
        const reached2 = floodFromBorder(open2, w, h);
        n = 0; for (let i = 0; i < w * h; i++) { bits[i] = reached2[i] ? 0 : 1; n += bits[i]; }
      }
      c.bits = bits; c.w = w; c.h = h; c.scale = scale;
      c.bboxOuter = [bx0, by0, bx1, by1];
      c.areaPt2 = n / (scale * scale);
      // an outline is open when the border flood leaks into it (little unreached empty interior). A solid shape has
      // no empty interior at all — it is closed by construction — so the test applies to stroked outlines only.
      c.open = !o.fill && interior < 0.03 * w * h && inkN > 0;
      c.hash = fnv(signature(bits, w, h) + "|" + Math.round((bx1 - bx0) * 2) + "x" + Math.round((by1 - by0) * 2) + "|" + c.members.length);
      c.thumb = await thumbnail(c, 168);
      c.widthPt = bx1 - bx0; c.heightPt = by1 - by0;
      // TRUESIZE (Paul, 22 Nov 2026: "I had to set the size to 8.1 mm in order for the system to recognize it as 9 mm ... They must be considered the same size"): widthPt / heightPt are the
      // silhouette's frame (the shape plus half its line and 1 pt on every side, for its picture and the nest), not the charm's size. drawnPt is the shape as drawn, the size Illustrator and the
      // Charm Editor's W and H give (the line the laser follows): the size every person reads.
      // (TRUESIZE 2, Paul 22 Nov 2026: "still ... 9.2 mm when I put 9.0": a path's bbox here holds its curves' control points, which stand outside a circle the Charm Editor wrote; the size is
      //  measured on the curves themselves, where each one turns, as the Charm Editor's own W and H are (charm-nest-charm-editor.js bboxOf, cubicExt))
      { const tb = trueBoxOf(c.members && c.members.length ? c.members : [c.outline]) || c.bbox; c.drawnPt = [+(tb[2] - tb[0]).toFixed(3), +(tb[3] - tb[1]).toFixed(3)]; }
      c.centerPt = [(bx0 + bx1) / 2, (by0 + by1) / 2];   // rotation centre, PDF user space
      if (onProgress) onProgress(ci + 1, charms.length);
      await new Promise(r => setTimeout(r, 0));
    }
    return charms;
  }
  function signature(bits, w, h) {
    const G = 24, cnt = new Uint16Array(G * G), tot = new Uint16Array(G * G);
    for (let y = 0; y < h; y++) { const gy = Math.min(G - 1, (y * G / h) | 0); for (let x = 0; x < w; x++) { const g = gy * G + Math.min(G - 1, (x * G / w) | 0); tot[g]++; if (bits[y * w + x]) cnt[g]++; } }
    let s = ""; for (let i = 0; i < G * G; i++) s += cnt[i] * 2 >= tot[i] ? "1" : "0"; return s;
  }
  /** The operator and AI see the same assembled charm: black cuts, original artwork colours. */
  async function thumbnail(c, size) {
    // a mismatched pair design (two different bodies under one SKU): both bodies side by side at one scale, Left / Right chips under them
    // (charm-nest-pair-thumb.js, the one picture of it). Every other charm falls through to the drawing below, unchanged.
    const PT = root.CharmNestPairThumb, pairCv = PT ? PT.canvasFor({ drawCharm }, c, { size, padPt: 2, bg: "#ece7dc", makeCanvas }) : null;
    if (pairCv) return pairCv.convertToBlob ? await blobToDataUrl(await pairCv.convertToBlob({ type: "image/png" })) : pairCv.toDataURL("image/png");
    const b = c.bbox, pad = 2;
    const w = b[2] - b[0] + pad * 2, h = b[3] - b[1] + pad * 2, s = size / Math.max(w, h);
    const W = Math.max(8, Math.round(w * s)), H = Math.max(8, Math.round(h * s));
    const cv = makeCanvas(W, H), ctx = cv.getContext("2d");
    ctx.fillStyle = "#ece7dc"; ctx.fillRect(0, 0, W, H);
    const tx = (x, y) => [(x - b[0] + pad) * s, (b[3] + pad - y) * s];
    drawCharm(ctx, c, tx, s);
    return cv.convertToBlob ? await blobToDataUrl(await cv.convertToBlob({ type: "image/png" })) : cv.toDataURL("image/png");
  }
  function drawCharm(ctx, c, tx, scale) {
    // a cut silhouette that the master drew as a FILL (text turned to outlines, an expanded shape) is shown as the cut line it is.
    // A cut-line member's pen is the cut black, but a light fill it carries stays as drawn: the white lettering knocked out of
    // a blue plate ("POLICE") is white in the master, not black.
    drawSegments(ctx, c.members.map(m => isCutSilhouetteFill(c, m) ? cutLineOf(m)
      : m.hatchBlue && m.fill && !m.stroke ? {...m, fillRGB: HATCH_BLUE}      // a black fill inside the charm is blue hatching (see "a black FILL is blue hatching")
      : m.hatchStrip && m.hatchBlue && m.stroke && !m.fill ? {...m, fill: true, stroke: false, fillRGB: HATCH_BLUE, paintOp: "f*"}      // the red edge of thin strips is the hatched strip itself (see "thin strips outlined in red are hatching")
      : m.hatchLine && m.hatchBlue && m.stroke && !m.fill ? {...m, strokeRGB: HATCH_BLUE}      // black line art is blue hatching: the same line in blue (see "black LINE ART is blue hatching")
      : m === c.outline || isCutLine(m) ? {...m, strokeRGB:[0,0,0], fillRGB:m !== c.outline && m.fill && m.fillRGB && lum(m.fillRGB) > 0.35 ? m.fillRGB : [0,0,0]} : m), tx, scale);
    ctx.beginPath(); pathToCanvas(ctx, c.outline, tx);
    ctx.strokeStyle = "#000"; ctx.lineWidth = Math.max(.6, (isCutSilhouetteFill(c, c.outline) ? CUT_HAIRLINE_PT : c.outline.lwPt || .25) * scale); ctx.stroke();
    drawFaceArt(ctx, c.artFront, tx, scale);
  }
  /* FRONTLIKEBACK (Paul, 25 Nov 2026: "there is no difference between back or front engraving it should be exactly the same"): a charm drawn as seen from the front shows what a person added to its
     FRONT in the Charm Editor (its artFront: that face's engraving, written in the front's engraving file as a back's parts are in the back's), painted as the file engraves it (backArtPaint: the
     hatching blue, a traced image's grey in its grey, a pen a person chose in its colour). Those parts used to be the charm's own members, so every front picture drew them; it still does. */
  function drawFaceArt(ctx, list, tx, scale) {
    if (!Array.isArray(list) || !list.length || !ctx) return;
    const css = c => `rgb(${c.slice(0, 3).map(v => Math.round(Math.max(0, Math.min(1, +v || 0)) * 255)).join(",")})`;
    ctx.save(); ctx.lineJoin = "round"; ctx.lineCap = "round";
    for (const s of list) {
      if (!s || !Array.isArray(s.subpaths) || !s.subpaths.length) continue;
      const paint = backArtPaint(s), lw = Math.max(.6, (+s.lwPt || .25) * scale);
      if (paint.fill) { ctx.beginPath(); pathToCanvas(ctx, s, tx); ctx.fillStyle = css(paint.fill); ctx.fill(String(s.paintOp || "").endsWith("*") ? "evenodd" : "nonzero"); }
      if (paint.area || paint.stroke) { ctx.beginPath(); pathToCanvas(ctx, s, tx); ctx.strokeStyle = css(paint.stroke || BACK_INK); ctx.lineWidth = lw; ctx.stroke(); }
    }
    ctx.restore();
  }
  /* SHIPPEDSTAYS (Paul, 24 Nov 2026: "grey them out" with red outlines): a shipped piece, over its own drawing: a grey wash and a red line along its cut edge. On screens and pictures only, never in a laser file. */
  function shippedMark(ctx, c, tx, width) {
    const bodies = [c.outline].concat(cutLinesOf(c));
    ctx.save();
    ctx.beginPath(); for (const m of bodies) pathToCanvas(ctx, m, tx);
    ctx.fillStyle = "rgba(196,193,188,.74)"; ctx.fill("evenodd");
    ctx.strokeStyle = "#d61f1f"; ctx.lineWidth = width; ctx.lineJoin = "round"; ctx.stroke();
    ctx.restore();
  }
  /* A master can draw a charm's cut silhouette as a black FILL with no stroke on its cut layer: text converted to outlines
     (every letter earring, LETTER_EARRING-0 …), an expanded shape (CELESTIAL15 - CRESCENT). The grouping rightly takes
     that fill as the charm's outline, but a fill is ink: drawn as one it reads as a solid black engraving on a charm that
     has none, and a DXF writes it as a SOLID hatch with no cut line. A fill-only outline, and a fill-only dark cut path that
     is the same silhouette again (a stroked outline with its filled twin on CUT), are cut lines: shown and exported as a
     line, never as a fill. Other paths keep their paint: real black engraving stays solid. */
  const CUT_HAIRLINE_PT = 0.25;
  function isCutSilhouetteFill(c, m) {
    if (!c || !c.outline || !m || m.kind !== "path" || !m.fill || m.stroke || !m.closed) return false;
    if (m === c.outline) return true;
    if (!isCutLine(m) || !m.fillRGB || !c.outline.bbox || !m.bbox) return false;
    const f = m.fillRGB; if (Math.max(f[0], f[1], f[2]) - Math.min(f[0], f[1], f[2]) > 0.15 || 0.2126 * f[0] + 0.7152 * f[1] + 0.0722 * f[2] > 0.35) return false;
    const a = c.outline.bbox, b = m.bbox, tol = Math.max(0.5, 0.02 * Math.max(a[2] - a[0], a[3] - a[1]));
    return Math.abs(a[0] - b[0]) <= tol && Math.abs(a[1] - b[1]) <= tol && Math.abs(a[2] - b[2]) <= tol && Math.abs(a[3] - b[3]) <= tol;
  }
  /** The cut line a filled cut silhouette stands for: the same path, stroked black at the cut hairline, not filled. */
  const cutLineOf = m => ({ ...m, fill: false, stroke: true, paintOp: "S", strokeRGB: [0, 0, 0], fillRGB: [0, 0, 0], lwPt: CUT_HAIRLINE_PT });

  /* ═══ thin strips outlined in red are hatching ════════════════════════════════════════════════════════════════════
     Paul, 10 Oct 2026: "The basketball should have blue hatching engravings in place of the black lines." BASKETBALL_9338 draws its
     seams as ONE closed red outline of thin strips on the CUT layer, inside the black cut circle; the master's own siblings
     (BASKETBALL_99143, _70779) draw the same strips as blue HATCH fills. A red outline on CUT inside a black cut line is engraving
     (the role rule above); when that outline is the edge of strips that are everywhere thin and run across the whole charm, the
     strips are the hatched area, so the path is read as hatching (hatchStrip, role "hatch"): drawn as a blue fill, written as a
     blue fill (hatchCopies), never a cut-out and never a drawn line. Anything else the role rule engraves (a cross's inner line,
     a flag's star, a lattice, short details) stays an engraved line. */
  const STRIP_MAX_WIDTH_MM = 0.6;      // mean width of the strips: 2 x area / perimeter. The basketball's seams are 0.3 mm; an engraved outline of a real shape is wider
  const STRIP_MIN_SPAN = 0.8;          // the strips run across at least this share of the cut outline's short side (the seams: 0.95)
  const STRIP_MIN_LONG = 0.6;          // and at least this share of its long side (a hoop welded into the outline makes it taller; a long charm's short details stay engraving)
  const STRIP_MIN_LEN_MM = 6;          // and are at least this long (a small detail is not a pattern)
  const STRIP_MAX_SUBPATHS = 3;        // one outline of a connected strip network (a lattice of separate cells is not this)
  function hatchStripOf(s, outline, polys) {
    if (!s || s.kind !== "path" || !s.closed || s.fill || !s.stroke || !outline || !outline.bbox || !s.bbox || !(s.subpaths || []).length || s.subpaths.length > STRIP_MAX_SUBPATHS) return false;
    const filled = fillFacts({ subpaths: s.subpaths, paintOp: "f*" }).filled; let perimeter = 0;
    for (const p of polys || []) for (let i = 0; i < p.length; i++) { const q = p[(i + 1) % p.length]; perimeter += Math.hypot(q[0] - p[i][0], q[1] - p[i][1]); }
    if (!(filled > 0) || !(perimeter > 0)) return false;
    // (across the body: at least STRIP_MIN_SPAN of the cut outline's short side and STRIP_MIN_LONG of its long side. The short side keeps the answer the same in the master, where the hoop is a ring
    //  beside the body, and in a per-SKU file, where the hoop is welded into the outline and makes it taller; the long side keeps a long charm's short details out)
    const mm = 25.4 / 72, sb = s.bbox, ob = outline.bbox, longS = Math.max(sb[2] - sb[0], sb[3] - sb[1]), shortO = Math.min(ob[2] - ob[0], ob[3] - ob[1]), longO = Math.max(ob[2] - ob[0], ob[3] - ob[1]);
    return 2 * filled / perimeter * mm <= STRIP_MAX_WIDTH_MM && longS * mm >= STRIP_MIN_LEN_MM && longS >= STRIP_MIN_SPAN * shortO && longS >= STRIP_MIN_LONG * longO;
  }

  /* ═══ a black FILL is blue hatching ═══════════════════════════════════════════════════════════════════════════════
     Paul's rule for the master drawings: black means a cut LINE and nothing else. A black FILLED area is never a real black
     area; it is engraving drawn in the wrong colour, and the right colour is the blue of hatching (0,0,255). So:
       1. a black fill inside a charm (dark achromatic, filled, not stroked, not the charm's outline) is HATCHING: painted
          blue in every picture and the DXF, never counted as a hole or a cut line, never a black body. (Candy_20812
          (Huggie)'s stripes, the BIRTHFLOWER flowers, the black bars of CHEVRON_7834 (Huggie), black fills on HATCH and
          ENGRAVE layers.) The one exception is the twin of the outline: a black fill with the outline's own box that
          covers at least 85 % of the cut silhouette's area (the outline with its windows) is the charm's silhouette again, in the master and in a welded per-SKU file alike (WOLF_89694: stroked outline plus its
          filled twin) and stays a cut line (isCutSilhouetteFill).
       2. a charm that is ONLY a black fill (no other outline: WOLF + MOON, MAPLE_4007, MALE SYMBOL, every letter) is a plain
          charm: the fill is its cut silhouette, drawn as a hairline, no engraving (the earlier decision, adfa46dd). A fill
          is not a silhouette, though, when it is a round disc with art in it: its outer boundary is one perfect circle and it
          has at least two inner holes (the white strips between the bars of CHEVRON_7834 and CHEVRON_9294, the mountain
          disc, the moon and stars disc). Then the circle is the cut outline and the whole fill is hatching on the disc.
       3. a thick black RING stays what it was: a ring-sized washer drawn as one filled path of two circles that is not wholly
          inside the outline is a hoop (the huggie ring, welded by integrateRings), not hatching. A ring that is wholly
          inside the outline is art on the disc, so it is hatching.
     The decision is stamped on the segment (`hatchBlue`, role "hatch") when the charm is grouped, so every consumer that
     groups the same drawing (a per-SKU file read back, a sheet, the DXF) reaches the same answer; the master's own
     operators in the files are not touched. */
  const HATCH_BLUE = [0, 0, 1];
  const BLACK_SILHOUETTE_COVER = 0.85;         // a black twin that covers this share of the cut silhouette's area is the silhouette again (a welded hoop adds a little area the fill never had)
  const BLACK_DISC_MIN_HOLES = 2;              // a round black fill with at least this many inner holes is art on a disc
  const isBlackFill = m => !!m && m.kind === "path" && !!m.fill && !m.stroke && !!m.fillRGB &&     // (a fill closes its subpaths itself: a path painted `f` with no closepath is a filled area too)
    (Math.max(m.fillRGB[0], m.fillRGB[1], m.fillRGB[2]) - Math.min(m.fillRGB[0], m.fillRGB[1], m.fillRGB[2])) <= 0.15 && lum(m.fillRGB) <= 0.35;
  /** What a closed filled path covers, by its own fill rule: area filled, area inside its outer boundary, inner holes, outer subpaths. */
  function fillFacts(m) {
    const subs = (m.subpaths || []).map(sp => flatten({ subpaths: [sp] }, 8)[0] || []);
    const n = subs.length, signed = subs.map(p => p.length > 2 ? p.reduce((v, q, i) => v + q[0] * p[(i + 1) % p.length][1] - q[1] * p[(i + 1) % p.length][0], 0) / 2 : 0), area = signed.map(Math.abs);
    const holds = subs.map((p, i) => { const out = []; if (p.length > 2) for (let j = 0; j < n; j++) if (j !== i && area[j] > area[i] && subs[j].length > 2 && pointInPolys(p[0][0], p[0][1], [subs[j]])) out.push(j); return out; });
    const parent = holds.map(h => h.length ? h.reduce((a, b) => area[b] < area[a] ? b : a) : -1), even = String(m.paintOp || "").endsWith("*");
    let filled = 0, outer = 0, holes = 0; const outers = [];
    for (let i = 0; i < n; i++) {
      if (!(area[i] > 0)) continue;
      const wind = Math.sign(signed[i]) + holds[i].reduce((v, j) => v + Math.sign(signed[j]), 0), on = even ? holds[i].length % 2 === 0 : wind !== 0;
      let kids = 0; for (let k = 0; k < n; k++) if (parent[k] === i) kids += area[k];
      if (on) filled += Math.max(0, area[i] - kids);
      if (!holds[i].length) { outer += area[i]; outers.push(i); } else if (holds[i].length === 1 && !on) holes++;
    }
    return { filled, outer, holes, outers };
  }
  /** A round body drawn only as a black fill with art in it (see rule 2): the circle's subpath index, else -1. */
  function engravedDiscOf(c) {
    const o = c && c.outline;
    if (!isBlackFill(o) || (o.subpaths || []).length < 1 + BLACK_DISC_MIN_HOLES || /^labels?$/i.test(String(o.layer || "").trim())) return -1;   // (a note or badge on the LABELS layer is not a charm)
    const f = fillFacts(o); if (f.outers.length !== 1 || f.holes < BLACK_DISC_MIN_HOLES) return -1;
    const V = vec(); if (!V) return -1;
    let disc = null; try { disc = circleOf(o.subpaths[f.outers[0]], V); } catch (_) { disc = null; }
    return disc ? f.outers[0] : -1;
  }
  /** Stamp every black fill of every charm: hatching (blue, role "hatch") or the silhouette it already was. Returns the stamped members. */
  function classifyBlackFills(charms) {
    const stamped = [], cache = new Map();
    for (const c of charms || []) {
      if (!c || !c.outline || !Array.isArray(c.members) || !c.outline.bbox) continue;
      const disc = engravedDiscOf(c); let discFill = null;
      if (disc >= 0) {                                         // rule 2: the circle is the cut outline, the fill becomes hatching below
        discFill = c.outline;
        const o = c.outline, sp = o.subpaths[disc], pts = []; for (const s of sp) for (let i = 1; i < s.length; i++) pts.push(s[i]);
        // (no index, parent or byte range: the writer keeps the master's fill by its own index and adds this line, and a later weld cannot drop that fill)
        const ring = { kind: "path", layer: o.layer || null, subpaths: [sp], bbox: bboxOf(pts), closed: true, stroke: true, fill: false, strokeRGB: [0, 0, 0], fillRGB: [0, 0, 0], lwPt: CUT_HAIRLINE_PT, paintOp: "S", depth: o.depth || 0, manufacturingRole: "cut", synthetic: true, start: -1, end: -1, discOf: true };
        c.members.push(ring); c.outline = ring;
      }
      // The cut silhouette's own area: the outline with the windows cut in it. A master draws the windows as the outline's own subpaths; a per-SKU file that was welded
      // (a hoop joined to the body) carries them as separate cut lines, so both are counted, or the same wolf would be a twin in the master and hatching in its file.
      const o = c.outline, cutSubs = []; for (const k of c.members) if (k !== o && k.kind === "path" && k.stroke && !k.fill && isCutLine(k)) for (const sp of k.subpaths) cutSubs.push(sp);
      const body = fillFacts({ subpaths: o.subpaths.concat(cutSubs), paintOp: "f*" }).filled, polys = flatten(o, 8), ob = o.bbox, tol = Math.max(0.5, 0.02 * Math.max(ob[2] - ob[0], ob[3] - ob[1]));
      for (const m of c.members) {
        if (m === o || m.synthetic || m.manufacturingRole || !isBlackFill(m) || !m.bbox || /^labels?$/i.test(String(m.layer || "").trim())) continue;
        // the silhouette again: inside the outline's box (a welded hoop makes the outline taller than the fill) and covering the cut silhouette's area; never the disc fill of rule 2
        const twin = m !== discFill && m.bbox[0] >= ob[0] - tol && m.bbox[1] >= ob[1] - tol && m.bbox[2] <= ob[2] + tol && m.bbox[3] <= ob[3] + tol;
        if (twin && body > 0 && fillFacts(m).filled >= BLACK_SILHOUETTE_COVER * body) continue;
        if (ringLike(m) && insideFrac(samples(m, cache), polys) < 0.95) continue;                  // rule 3: a hoop drawn as a filled washer
        m.hatchBlue = true; m.manufacturingRole = "hatch"; stamped.push(m);
      }
    }
    return stamped;
  }
  /* ═══ black LINE ART is blue hatching ═══════════════════════════════════════════════════════════════════════════
     Paul, 10 Oct 2026, the oblong bar BIRTH_3611 (a poppy and a morning glory drawn as hairlines): "All of these engravings should be
     Blue hatching". The black-fill rule only looks at black FILLS; these flowers are black STROKES on the CUT layer, so they were left
     as the master drew them: black in every picture, black line art in the stored file, and the closed ones (a leaf, a petal) counted as
     cut-outs ("5 holes" on a bar with 2 hoop holes, and candidates for the hanging hole that decides the up angle). Black means a cut line
     and nothing else, so black ink that is a drawing is blue hatching, drawn blue and written as a blue filled area (the line's own width):
       1. a black OPEN line inside the charm is line art: nothing is cut out by a line that does not close. Three kinds of open line are
          not: the charm's own outline drawn in pieces, a hoop drawn as an open ring, and a cut that DIVIDES the charm (a line, or pieces
          joined end to end, whose two ends both stop on the outline: BEST FRIENDS_2505's heart is cut in two along its zigzag).
       2. a black CLOSED shape on the CUT layer that touches that line art is part of the same drawing (the leaves the veins end on).
          A closed shape that touches no line art stays a cut-out: a hoop hole, a window, a letter, the openwork of a cut-out design; and a hoop's
          hole (a hoop-sized circle at the body's edge) stays a cut-out even where a flower's tip touches it.
     (Black ink on an ENGRAVE or HATCH layer is not decided here: the three such shapes in the masters are the jump-ring holes of charms
     the artist drew wholly on an engraving layer.) Stamped like the black-fill rule (`hatchBlue`, role "hatch") plus `hatchLine` (a
     stroke: drawn blue as the same line, written as the blue area the line covers). */
  const ART_TOUCH_PT = 1.5;                    // a closed shape whose line comes this close to the line art is part of the drawing; a line's end this close to the outline stops on it
  const ART_JOIN_PT = 0.6;                     // two lines whose ends are this close are joined end to end
  const ART_MAX_SHARE = 0.3;                   // a closed shape covering this share of the charm's box is a window beside the art, not a part of it
  const isBlackStroke = m => !!m && m.kind === "path" && !!m.stroke && !m.fill && !!m.strokeRGB &&
    (Math.max(m.strokeRGB[0], m.strokeRGB[1], m.strokeRGB[2]) - Math.min(m.strokeRGB[0], m.strokeRGB[1], m.strokeRGB[2])) <= 0.15 && lum(m.strokeRGB) <= 0.35;
  /** An open path that is a nearly complete circle (a hoop drawn as an arc, not a drawing): { cx, cy, r } or null. */
  function openRingOf(m) {
    if (!m || m.closed || (m.subpaths || []).length !== 1) return null;
    const V = vec(); if (!V) return null; let c = null; try { c = circleOf(m.subpaths[0], V); } catch (_) { c = null; }
    if (!c) return null;
    const pts = flatten(m, 8)[0] || []; if (pts.length < 3) return null;
    return Math.hypot(pts[0][0] - pts[pts.length - 1][0], pts[0][1] - pts[pts.length - 1][1]) <= 0.35 * 2 * c.r ? c : null;
  }
  const polyDist = (a, b) => {                 // closest approach of two polylines (open: no closing edge), their own points to the other's segments
    const one = (p, q) => { let best = Infinity; for (let i = 0; i + 1 < q.length; i++) { const ax = q[i][0], ay = q[i][1], dx = q[i + 1][0] - ax, dy = q[i + 1][1] - ay, L = dx * dx + dy * dy, t = L ? Math.max(0, Math.min(1, ((p[0] - ax) * dx + (p[1] - ay) * dy) / L)) : 0, ex = ax + t * dx - p[0], ey = ay + t * dy - p[1], d = ex * ex + ey * ey; if (d < best) best = d; } return Math.sqrt(best); };
    let best = Infinity; for (const p of a) best = Math.min(best, one(p, b)); for (const p of b) best = Math.min(best, one(p, a)); return best;
  };
  /** A hoop's hole: a hoop-sized circle (ringLike + circleOf, like findHoops) whose rim is at the body's edge (within HOOP_LONE_REACH_PT of the outline, or across it).
   *  A bar's end hole can lie within 1.5 pt of a flower's tip (FLOWER_1317, BRIDESMAID_2408): touching the drawing does not make it a part of it, it stays a cut-out. */
  function isHoopCircle(m, polys) {
    if (!ringLike(m)) return false;
    const V = vec(); if (!V) return false;
    let big = null; for (const sp of m.subpaths) { let k = null; try { k = circleOf(sp, V); } catch (_) { k = null; } if (!k) return false; if (!big || k.r > big.r) big = k; }
    return !!big && distToPolys(big.cx, big.cy, polys) - big.r <= HOOP_LONE_REACH_PT;
  }
  /** Stamp the black line art of every charm: hatching (blue, role "hatch", hatchLine). Returns the stamped members. */
  function classifyBlackArt(charms) {
    const stamped = [], pcache = new Map();
    for (const c of charms || []) {
      if (!c || !c.outline || !Array.isArray(c.members) || !c.outline.bbox) continue;
      const o = c.outline, parts = new Set(o.parts || []), ob = o.bbox, boxArea = bbArea(ob);
      const pool = c.members.filter(m => m !== o && !parts.has(m) && !m.synthetic && !m.manufacturingRole && isBlackStroke(m) && m.bbox && !/^labels?$/i.test(String(m.layer || "").trim()) && pathRole(m) !== "artwork");
      const opens = pool.filter(m => !m.closed && (m.subpaths || []).length === 1 && !openRingOf(m));
      if (!opens.length) continue;
      const polys = flatten(o, 8), lines = new Map(), line = m => { let p = lines.get(m); if (!p) { const ps = flatten(m, 4); p = ps.length === 1 && m.closed ? ps[0].concat([ps[0][0]]) : ps.flat(); lines.set(m, p); } return p; };
      // 1 · open lines inside the charm, joined end to end into chains; a chain that is a plain line with both ends on the outline is a cut that divides the charm
      const inside = opens.filter(m => insideFrac(samples(m, pcache), polys) >= 0.5 || (m.bbox[0] >= ob[0] - 1 && m.bbox[1] >= ob[1] - 1 && m.bbox[2] <= ob[2] + 1 && m.bbox[3] <= ob[3] + 1));
      const ends = inside.map(m => { const p = line(m); return [p[0], p[p.length - 1]]; }), up = inside.map((_, i) => i), find = i => { while (up[i] !== i) i = up[i] = up[up[i]]; return i; };
      const join = (p, q) => Math.hypot(p[0] - q[0], p[1] - q[1]) <= ART_JOIN_PT;
      for (let i = 0; i < inside.length; i++) for (let j = i + 1; j < inside.length; j++) if (ends[i].some(p => ends[j].some(q => join(p, q)))) up[find(i)] = find(j);
      const groups = new Map(); inside.forEach((m, i) => { const r = find(i); (groups.get(r) || groups.set(r, []).get(r)).push(i); });
      const art = [];
      for (const idx of groups.values()) {
        const all = idx.flatMap(i => ends[i]); let free = [], simple = true;
        for (const i of idx) for (const p of ends[i]) { const deg = all.filter(q => join(p, q)).length; if (deg === 1) free.push(p); else if (deg > 2) simple = false; }
        const divides = simple && free.length === 2 && free.every(p => distToPolys(p[0], p[1], polys) <= ART_TOUCH_PT);
        if (!divides) for (const i of idx) art.push(inside[i]);
      }
      // 2 · closed shapes on the CUT layer that touch the line art are part of the drawing (and shapes that touch those)
      if (art.length) {
        const rest = pool.filter(m => m.closed && !art.includes(m) && bbArea(m.bbox) < ART_MAX_SHARE * boxArea && !isHoopCircle(m, polys));
        const near = (a, b) => bbInter([a.bbox[0] - ART_TOUCH_PT, a.bbox[1] - ART_TOUCH_PT, a.bbox[2] + ART_TOUCH_PT, a.bbox[3] + ART_TOUCH_PT], b.bbox) && polyDist(line(a), line(b)) <= ART_TOUCH_PT;
        for (let grew = rest.length > 0; grew;) { grew = false; for (const m of rest) if (!art.includes(m) && art.some(a => near(a, m))) { art.push(m); grew = true; } }
      }
      for (const m of art) { m.hatchBlue = true; m.hatchLine = true; m.manufacturingRole = "hatch"; stamped.push(m); }
    }
    return stamped;
  }
  /** The area a stroked line covers, as filled subpaths (the same page space as the line): every subpath's polyline widened to the line's own width, at least LINE_ART_MIN_PT
   *  (0.1 mm, the master's hairline). An open line is one closed polygon (one side out, the other back); a closed line is two rings (outer and inner, so it fills even-odd). This is
   *  what a blue hatching copy of black line art is written as (hatchCopies) and exported as (the DXF hatch): the laser hatches an area, never a hairline. */
  /* ═══ BLUEBACK · back engraving is blue hatching ═══════════════════════════════════════════════════════════════════
     Paul, 12 Nov 2026: "All back engraving is the wrong color. Letters/numbers, all back engraving, unless otherwise chosen, needs to be blue, the same blue we already have an option for in the
     editor, which stands for hatching when using our laser system ... It must be saved on all the sheets as blue hatching when downloading DXF or AI files." A back's words are written in BACK_INK
     (the hatching blue, HATCH_BLUE), and what a person added to a back in the Charm Editor (the charm's artBack) is painted by backArtPaint, the one rule the back file (buildBackFile) and every
     picture of a back (charm-nest-bridge.js backArtInk, charm-nest-sheetwin.js drawBackArt, charm-nest-engrave-preview.js) read:
       fill    a traced image's grey part keeps its grey (artGrey, a power of its own); every other fill is the hatching blue
       stroke  a coloured pen a person chose (the editor's red line, any colour that is not the hatching blue) stays that line in that colour (`stroke`); a black, grey or blue line is
               hatching: the area its line covers, filled blue (`area`: lineAreaOf), as "black LINE ART is blue hatching" writes a front's
     → { fill: rgb | null, stroke: rgb | null, area: boolean } */
  const BACK_INK = HATCH_BLUE;
  const hatchBlueRGB = c => !!c && c.length >= 3 && c[2] >= 0.5 && c[2] - Math.max(c[0], c[1]) >= 0.4;   // (charm-nest-geom.js hatchBlue)
  const chosenPen = c => Array.isArray(c) && c.length >= 3 && Math.max(c[0], c[1], c[2]) - Math.min(c[0], c[1], c[2]) > 0.15 && !hatchBlueRGB(c);
  function backArtPaint(s) {
    const out = { fill: null, stroke: null, area: false };
    if (!s) return out;
    if (s.fill) out.fill = s.artGrey && Array.isArray(s.fillRGB) && s.fillRGB.length >= 3 ? s.fillRGB.slice(0, 3) : BACK_INK.slice();
    if (s.stroke) { if (chosenPen(s.strokeRGB)) out.stroke = s.strokeRGB.slice(0, 3); else out.area = true; }
    return out;
  }
  const LINE_ART_MIN_PT = 0.283;
  function lineAreaOf(m) {
    const w = Math.max(+m.lwPt || 0, LINE_ART_MIN_PT) / 2, out = [], f = v => Math.round(v * 1000) / 1000;
    const ring = pts => { const sp = pts.map((p, i) => [i ? "l" : "m", [f(p[0]), f(p[1])]]); sp.push(["h"]); return sp; };
    for (const sub of m.subpaths || []) {
      const poly = flatten({ subpaths: [sub] }, 6)[0] || [], pts = [];
      for (const p of poly) { const q = pts[pts.length - 1]; if (!q || Math.hypot(p[0] - q[0], p[1] - q[1]) > 1e-6) pts.push([p[0], p[1]]); }
      const closed = sub.some(o => o[0] === "h") || (pts.length > 2 && Math.hypot(pts[0][0] - pts[pts.length - 1][0], pts[0][1] - pts[pts.length - 1][1]) <= 1e-6);
      if (closed && pts.length > 1 && Math.hypot(pts[0][0] - pts[pts.length - 1][0], pts[0][1] - pts[pts.length - 1][1]) <= 1e-6) pts.pop();
      if (pts.length < 2) { if (pts.length === 1) out.push(ring([[pts[0][0] - w, pts[0][1] - w], [pts[0][0] + w, pts[0][1] - w], [pts[0][0] + w, pts[0][1] + w], [pts[0][0] - w, pts[0][1] + w]])); continue; }
      const n = pts.length, left = [], right = [];
      for (let i = 0; i < n; i++) {
        const a = pts[closed ? (i + n - 1) % n : Math.max(i - 1, 0)], b = pts[i], c = pts[closed ? (i + 1) % n : Math.min(i + 1, n - 1)];
        let dx0 = b[0] - a[0], dy0 = b[1] - a[1], dx1 = c[0] - b[0], dy1 = c[1] - b[1]; const l0 = Math.hypot(dx0, dy0), l1 = Math.hypot(dx1, dy1);
        if (l0 > 0) { dx0 /= l0; dy0 /= l0; } if (l1 > 0) { dx1 /= l1; dy1 /= l1; }
        if (!(l0 > 0)) { dx0 = dx1; dy0 = dy1; } if (!(l1 > 0)) { dx1 = dx0; dy1 = dy0; }
        let nx = -(dy0 + dy1), ny = dx0 + dx1; const nl = Math.hypot(nx, ny);                     // the corner's normal: the sum of the two segments' normals
        if (nl < 1e-9) { nx = -dy0; ny = dx0; } else { nx /= nl; ny /= nl; }
        const k = w / Math.max(0.35, nx * -dy0 + ny * dx0);                                       // mitre length, limited so a hairpin does not spike
        left.push([b[0] + nx * k, b[1] + ny * k]); right.push([b[0] - nx * k, b[1] - ny * k]);
      }
      if (closed) { out.push(ring(left)); out.push(ring(right)); } else out.push(ring(left.concat(right.reverse())));
    }
    return out;
  }
  /** Draw segments; `solid` paints everything opaque black (for silhouettes) instead of in colour. */
  function drawSegments(ctx, segs, tx, s, solid) {
    for (const seg of segs) {
      if (seg.kind === "path") {
        ctx.beginPath(); pathToCanvas(ctx, seg, tx);
        if (seg.fill) { ctx.fillStyle = solid ? "#000" : css(seg.fillRGB); ctx.fill(seg.paintOp.endsWith("*") ? "evenodd" : "nonzero"); }
        if (seg.stroke) { ctx.strokeStyle = solid ? "#000" : (isPaperWhite(seg.strokeRGB) ? "#2a2724" : css(seg.strokeRGB)); ctx.lineWidth = Math.max(solid ? 1.5 : 0.6, (seg.lwPt || 0.5) * s); ctx.stroke(); }
      } else if (seg.bbox && !seg.outlined) {                       // (live text drawn as outlines is those outlines: no grey box over the whole row)
        const a = tx(seg.bbox[0], seg.bbox[3]), b2 = tx(seg.bbox[2], seg.bbox[1]);
        ctx.fillStyle = solid ? "#000" : seg.kind === "text" ? "rgba(80,80,80,.55)" : "rgba(120,120,160,.25)";
        ctx.fillRect(a[0], a[1], Math.max(1, b2[0] - a[0]), Math.max(1, b2[1] - a[1]));
      }
    }
  }
  // a white-stroked cut line is invisible on a white preview; it is still a cut line, so it is shown in ink
  const isPaperWhite = c => c && Math.min(c[0] || 0, c[1] || 0, c[2] || 0) >= 0.92;
  const css = c => `rgb(${Math.round((c[0] || 0) * 255)},${Math.round((c[1] || 0) * 255)},${Math.round((c[2] || 0) * 255)})`;
  const blobToDataUrl = blob => new Promise((res, rej) => { const r = new FileReader(); r.onload = () => res(r.result); r.onerror = rej; r.readAsDataURL(blob); });

  /* ═══ 7 · writer ═══════════════════════════════════════════════════════ */
  /** Blank every top-level segment not in `keep` (byte range → spaces). */
  /** The page's own bytes with every other charm's drawing taken out. What is left is untouched: the kept charm's
      operators exactly as Illustrator wrote them, and everything between segments — the graphics state, the clips, and
      the layer markers (BDC/EMC) that carry the layer each piece belongs to.
      A removed range leaves one space behind, so tokens never run together; that is the same page to a reader as filling
      it with spaces was, only without carrying the whole sheet's coordinates in every per-SKU file. */
  function isolate(content, segments, keep, replace) {
    const keepSet = new Set(keep);
    // `held`: the graphics-state operators a removed segment wrote inside its own range (a layer's colour is set by the
    // text run that opens it). They stay, in order, so every kept object paints with the state it had in the master.
    const drop = segments
      .filter(s => !keepSet.has(s.index) && s.kind !== "clip" && s.kind !== "noop" && s.start >= 0 && s.end > s.start)
      .map(s => [s.start, s.end, s.held || null, replace && replace.get(s.index) || null]).sort((a, b) => a[0] - b[0]);
    // `replace` (index → text, ASCII): operators written where that dropped segment stood, after the state operators it held (the hatch copy of a black fill)
    const runs = [];
    for (const r of drop) {
      const last = runs[runs.length - 1];
      if (last && r[0] <= last[1]) { last[1] = Math.max(last[1], r[1]); if (r[2]) last[2] = last[2] ? last[2].concat(r[2]) : r[2]; if (r[3]) last[3] = (last[3] || "") + r[3]; }
      else runs.push([r[0], r[1], r[2], r[3]]);
    }
    let size = 0, pos = 0;
    for (const [a, b, held, text] of runs) {
      if (a > pos) size += a - pos; size += 1; pos = b;
      if (held) for (let k = 0; k < held.length; k += 2) size += held[k + 1] - held[k] + 1;
      if (text) size += text.length + 1;
    }
    size += Math.max(0, content.length - pos);
    const out = new Uint8Array(size); let o = 0; pos = 0;
    for (const [a, b, held, text] of runs) {
      if (a > pos) { out.set(content.subarray(pos, a), o); o += a - pos; }
      out[o++] = 0x20; pos = b;
      if (held) for (let k = 0; k < held.length; k += 2) { out.set(content.subarray(held[k], held[k + 1]), o); o += held[k + 1] - held[k]; out[o++] = 0x20; }
      if (text) { for (let k = 0; k < text.length; k++) out[o++] = text.charCodeAt(k) & 0x7f; out[o++] = 0x20; }
    }
    if (pos < content.length) out.set(content.subarray(pos), o);
    return out;
  }

  /** Operators that put something on the page or mark it up; everything else is state a Q puts back. */
  const PAINTS = new Set(["S", "s", "f", "F", "f*", "B", "B*", "b", "b*", "Do", "sh", "BI", "ID", "EI", "Tj", "TJ", "'", "\"", "BDC", "BMC", "EMC", "DP", "MP"]);
  /** Take out balanced q…Q blocks that draw nothing. Illustrator wraps every object in one, so a page of 22,000 objects
      leaves 22,000 empty wrappers behind once the other charms are gone. A block that paints, shows text, draws a form
      or carries a layer marker is never touched, and an unbalanced stream is left exactly as it is. */
  function stripEmptyBlocks(bytes) {
    const ins = lex(bytes);
    const stack = []; const cuts = [];
    let meaningful = false;
    for (const it of ins) {
      if (it.op === "q") { stack.push({ start: it.start, outer: meaningful }); meaningful = false; continue; }
      if (it.op === "Q") {
        const b = stack.pop();
        if (!b) { meaningful = true; continue; }
        if (!meaningful) cuts.push([b.start, it.end]);
        meaningful = b.outer || meaningful;
        continue;
      }
      if (PAINTS.has(it.op)) meaningful = true;
    }
    if (stack.length || !cuts.length) return bytes;
    cuts.sort((a, b) => a[0] - b[0] || b[1] - a[1]);
    const runs = [];
    for (const c of cuts) { const last = runs[runs.length - 1]; if (last && c[0] <= last[1]) last[1] = Math.max(last[1], c[1]); else runs.push([c[0], c[1]]); }
    let size = 0, pos = 0;
    for (const [a, b] of runs) { if (a > pos) size += a - pos; size += 1; pos = b; }
    size += Math.max(0, bytes.length - pos);
    const out = new Uint8Array(size); let o = 0; pos = 0;
    for (const [a, b] of runs) { if (a > pos) { out.set(bytes.subarray(pos, a), o); o += a - pos; } out[o++] = 0x20; pos = b; }
    if (pos < bytes.length) out.set(bytes.subarray(pos), o);
    return out;
  }

  /* What one charm's layer draws on a sheet: its own content bytes, its box, its place and turn, and the master it takes
     its resources from (one parsed master is one object for the page's life). verifyRendered reuses what it found for a
     layer while this fingerprint is unchanged. Two 32-bit hashes of the bytes with their length, next to the exact
     numbers, so two different drawings do not share one. */
  const masterTags = new WeakMap(); let masterTagNext = 0;
  const masterTag = parsed => { if (!parsed || typeof parsed !== "object") return "?"; let t = masterTags.get(parsed); if (!t) masterTags.set(parsed, t = ++masterTagNext); return t; };
  function fingerprint(bytes) {
    let a = 0x811c9dc5, b = 0x9e3779b9;
    for (let i = 0; i < bytes.length; i++) { const v = bytes[i]; a = Math.imul(a ^ v, 0x01000193); b = Math.imul(((b << 5) | (b >>> 27)) ^ v, 0x27d4eb2f); }
    return (a >>> 0).toString(36) + "." + (b >>> 0).toString(36) + "." + bytes.length;
  }

  function ocgOps(tag) {
    const { PDFOperator, PDFOperatorNames, PDFName } = L();
    return PDFOperator.of(PDFOperatorNames.BeginMarkedContentSequence, [PDFName.of("OC"), PDFName.of(tag)]);
  }

  /**
   * spec = {
   *   sheet: { wPt, hPt, name, strokeRGB },
   *   placements: [{ charm, angle, cxPt, cyPt, scale? }], cx/cy = sheet pt, y-down; scale = uniform shrink about the charm centre (1 = as drawn)
   *   sources: Map(sourceId → parsed),
   *   labelled: bool, title, meta: { … copied into the Info dict }
   * }
   * Returns Uint8Array. Charms are embedded as form XObjects whose content
   * is the ORIGINAL page content with every non-member segment blanked, so
   * the output carries exactly the original paths, nothing added.
   */
  async function buildSheet(spec) {
    const { PDFDocument, PDFName, PDFString, PDFDict, PDFRef, rgb, StandardFonts, pushGraphicsState, popGraphicsState, concatTransformationMatrix, drawObject, endMarkedContent, PDFArray } = L();
    const out = await PDFDocument.create();
    out.setTitle(spec.title || "Charm sheet"); out.setProducer("Brites Manager"); out.setCreator("Brites Manager");
    const page = out.addPage([spec.sheet.wPt, spec.sheet.hPt]);
    page.node.normalize();
    const res = page.node.Resources();
    const props = out.context.obj({}); res.set(PDFName.of("Properties"), props);
    const ocgRefs = [];
    const addOCG = (name, tag) => { const ocg = out.context.obj({ Type: "OCG", Name: PDFString.of(name) }); const ref = out.context.register(ocg); ocgRefs.push(ref); props.set(PDFName.of(tag), ref); return ref; };

    // sheet outline on its own layer
    addOCG("SHEET (do not cut)", "ocSheet");
    const sc = spec.sheet.strokeRGB || [1, 0, 0];
    page.pushOperators(ocgOps("ocSheet"));
    page.drawRectangle({ x: 0, y: 0, width: spec.sheet.wPt, height: spec.sheet.hPt, borderColor: rgb(sc[0], sc[1], sc[2]), borderWidth: spec.sheet.strokePt || 0.5 });
    page.pushOperators(endMarkedContent());

    // one copied page per source, so each charm's xobject shares its source resources
    const copies = new Map();
    for (const [sid, parsed] of spec.sources) {
      stripSourceExtras(parsed.doc);
      const [copied] = await out.copyPages(parsed.doc, [0]);
      const content = pageContentBytes(out, copied);
      const rawRes = copied.node.get(PDFName.of("Resources"));
      let resRef;
      if (rawRes instanceof PDFRef) resRef = rawRes;
      else if (rawRes instanceof PDFDict) resRef = out.context.register(rawRes);
      else resRef = out.context.register(out.context.obj({}));
      copies.set(sid, { copied, content, resRef, parsed });
    }
    // The optional-content key a layer name has in a source's resources: a MIRRORED piece (the Right earring) is drawn from its geometry, and is put inside the
    // same layer as the as-drawn one, so the .ai and the DXF name its cut and its engraving as the master does (pairs, 9 Oct). null: no such layer, nothing wrapped.
    const layerKeys = new Map(); let layerSeq = 0;
    const layerKeyOf = (src, name) => {
      if (!name) return null;
      let m = layerKeys.get(src);
      if (!m) {
        m = new Map(); layerKeys.set(src, m);
        try {
          const rd = out.context.lookup(src.resRef), pd = rd instanceof PDFDict ? out.context.lookup(rd.get(PDFName.of("Properties"))) : null;
          const nameOfOCG = v => { const g = out.context.lookup(v), nm = g && g.get ? out.context.lookup(g.get(PDFName.of("Name"))) : null; return nm && nm.decodeText ? nm.decodeText() : null; };
          if (pd instanceof PDFDict) for (const [k, v] of pd.entries()) { const text = nameOfOCG(v); if (text != null && !m.has(text)) m.set(text, PDFName.of(k.decodeText()).toString()); }
          // A per-SKU file this app wrote keeps CUT / ENGRAVE / HATCH in the Properties of the form its page draws, not on the page (ADVSTATION, 9 Oct: the Right ear of every real
          // per-SKU master landed on its own "... Right" layer, cut and engraving together). The layer found there is added to the page's Properties under a key of its own, which the
          // form written for a mirrored piece can name; nothing already in the file changes.
          const xo = rd instanceof PDFDict ? out.context.lookup(rd.get(PDFName.of("XObject"))) : null;
          if (xo instanceof PDFDict) for (const [, xv] of xo.entries()) {
            const form = out.context.lookup(xv), fr = form && form.dict ? out.context.lookup(form.dict.get(PDFName.of("Resources"))) : null, fp = fr instanceof PDFDict ? out.context.lookup(fr.get(PDFName.of("Properties"))) : null;
            if (!(fp instanceof PDFDict)) continue;
            for (const [, v] of fp.entries()) {
              const text = nameOfOCG(v); if (text == null || m.has(text)) continue;
              let target = pd; if (!(target instanceof PDFDict)) { target = out.context.obj({}); rd.set(PDFName.of("Properties"), target); }
              const key = "ocLayer" + (++layerSeq); target.set(PDFName.of(key), v); m.set(text, "/" + key);
            }
          }
        } catch (_) { /* a source with unreadable layers: the piece stays on its charm's layer */ }
      }
      if (m.has(name)) return m.get(name);
      // a per-SKU file keeps the master's layers (CUT, ENGRAVE, HATCH ...) in the Resources of the form that holds the charm, not on the page: find the layer there and
      // give the page's own Resources a key for it, so the mirrored piece goes back into the same layer as the as-drawn one (and the .dxf names it the same way)
      const nested = (() => {
        const rd = out.context.lookup(src.resRef); if (!(rd instanceof PDFDict)) return null;
        const seen = new Set(), look = (res, depth) => {
          if (!(res instanceof PDFDict) || depth > 3) return null;
          const pd = out.context.lookup(res.get(PDFName.of("Properties")));
          if (pd instanceof PDFDict) for (const [, v] of pd.entries()) { const g = out.context.lookup(v), nm = g && g.get ? out.context.lookup(g.get(PDFName.of("Name"))) : null; if (nm && nm.decodeText && nm.decodeText() === name) return v; }
          const xo = out.context.lookup(res.get(PDFName.of("XObject")));
          if (xo instanceof PDFDict) for (const [, v] of xo.entries()) { if (seen.has(v)) continue; seen.add(v); const f = out.context.lookup(v), hit = f && f.dict ? look(out.context.lookup(f.dict.get(PDFName.of("Resources"))), depth + 1) : null; if (hit) return hit; }
          return null;
        };
        const ref = look(rd, 0); if (!ref) return null;
        let props = out.context.lookup(rd.get(PDFName.of("Properties")));
        if (!(props instanceof PDFDict)) { props = out.context.obj({}); rd.set(PDFName.of("Properties"), props); }
        const key = "ocLayer" + m.size; props.set(PDFName.of(key), ref);
        return PDFName.of(key).toString();
      })();
      m.set(name, nested); return nested;
    };
    const font = spec.labelled ? await out.embedFont(StandardFonts.Helvetica) : null;
    const usedNames = new Set(["SHEET (do not cut)"]);
    spec.placements.forEach((pl, i) => {
      const c = pl.charm, src = copies.get(c.sourceId);
      if (!src) return;
      const tag = "ocCharm" + i;
      let name = (c.name || c.slug || `charm-${String(i + 1).padStart(2, "0")}`).replace(/[^\x20-\x7E]/g, "").slice(0, 60) || `charm-${i + 1}`;
      // a piece of a mismatched pair says which ear on its layer (so in the .ai and in the DXF: pairs, 9 Oct): " Left" / " Right" ends the name, inside the 60 characters
      if (c.side === "L" || c.side === "R") { const w = c.side === "L" ? "Left" : "Right"; if (!/(?:^|[\s_-])(?:Left|Right)$/i.test(name)) name = name.slice(0, 60 - w.length - 1).trimEnd() + " " + w; }
      if (usedNames.has(name)) { let k = 2; while (usedNames.has(name + "-" + k)) k++; name = name + "-" + k; }
      usedNames.add(name);
      addOCG(name, tag);
      const keep0 = c.dropIndices ? c.topIndices.filter(i => !c.dropIndices.has(i)) : c.topIndices;
      // a black fill inside the charm is hatching (the black-fill rule): its operators are written again in blue, in the same place, layer and order
      const hatch = hatchCopies(c, src.parsed, keep0), keep = hatch ? keep0.filter(i => !hatch.has(i)) : keep0;
      let bytes = stripEmptyBlocks(isolate(src.content, src.parsed.segments, keep, hatch));
      // a charm the size rule scaled (fitCharmSize): the source artwork is copied under its matrix; its members are already in the scaled place, so what is redrawn below is not
      if (c.sizeXform) { const f6 = v => String(Math.round(v * 1e6) / 1e6), enc = new TextEncoder(), pre = enc.encode(`q ${c.sizeXform.map(f6).join(" ")} cm\n`), post = enc.encode("\nQ"), all = new Uint8Array(pre.length + bytes.length + post.length); all.set(pre, 0); all.set(bytes, pre.length); all.set(post, pre.length + bytes.length); bytes = all; }
      // ART EDIT (Paul, 27 Oct 2026): a piece whose own artwork a person changed (charm-nest-art-edit.js apply) carries its parts marked `artRedraw`: the group of the master they were
      // drawn in is already out of the copied bytes (dropIndices above), and they are written here from their geometry, each in its master layer (artOps). Every other piece takes
      // the line it always took, byte for byte.
      // FRONTINSHEET (Paul, 26 Nov 2026: "The front engravings are not appearing on the downloaded .ai illustrator and .DXF files"): the parts a person ADDED to a piece's front in the Charm Editor
      // are kept as its artFront since 25 Nov (FRONTLIKEBACK) and no longer among its members, so this writer stopped drawing them and the sheet's .ai and .dxf lost them (a front with no
      // engraving job of its own has no file to bring them either). A front is engraved ON the piece in the cut run: they are drawn here with the piece's other redrawn parts, exactly as they
      // were drawn before that day (artOps, after the master's parts). The download leaves out of a front's file any part this drawing already holds (charm-nest-export.js planFronts).
      const frontArt = Array.isArray(c.artFront) ? c.artFront.filter(m => m && m.kind === "path" && Array.isArray(m.subpaths) && m.subpaths.length).map(m => (m.artRedraw ? m : Object.assign({}, m, { artRedraw: true }))) : [];
      const artLayers = (c.members || []).some(m => m && m.artRedraw) || frontArt.length ? artLayerKeys(out, src) : null;
      // members the source never held (a welded outline, a ring's hole) are written after the copied bytes, in the same space
      { const extra = artLayers ? syntheticOps((c.members || []).filter(m => !(m && m.artRedraw)), n => layerKeyOf(src, n)) + artOps((c.members || []).concat(frontArt), artLayers.keyOf) : syntheticOps(c.members || [], n => layerKeyOf(src, n)); if (extra) { const add = new TextEncoder().encode("\n" + extra); const joined = new Uint8Array(bytes.length + add.length); joined.set(bytes, 0); joined.set(add, bytes.length); bytes = joined; } }
      const pad = c.strokePt / 2 + 1;
      const bb = [c.bbox[0] - pad, c.bbox[1] - pad, c.bbox[2] + pad, c.bbox[3] + pad];
      let trimmed = trimResources(out, out.context.lookup(src.resRef), bytes, 0) || src.resRef;
      if (artLayers) trimmed = artLayers.into(trimmed);
      const xobj = out.context.flateStream(bytes, { Type: "XObject", Subtype: "Form", BBox: bb, Matrix: [1, 0, 0, 1, 0, 0], Resources: trimmed });
      const xref = out.context.register(xobj);
      const key = page.node.newXObject("Charm" + i, xref);
      // T(centre on sheet, y-up) · S(scale) · R(−θ) · T(−source centre)
      const sc = pl.scale || 1, th = -pl.angle * Math.PI / 180, cs = Math.cos(th) * sc, sn = Math.sin(th) * sc;
      const ox = pl.cxPt, oy = spec.sheet.hPt - pl.cyPt, cx = c.centerPt[0], cy = c.centerPt[1];
      const e = ox - (cs * cx - sn * cy), f = oy - (sn * cx + cs * cy);
      page.pushOperators(ocgOps(tag), pushGraphicsState(), concatTransformationMatrix(cs, sn, -sn, cs, e, f), drawObject(key), popGraphicsState(), endMarkedContent());
      pl.layerName = name;
      pl.layerSig = [c.sourceId, masterTag(src.parsed), fingerprint(bytes), bb.join(","), [cs, sn, e, f].join(",")].join("|");
    });
    if (spec.labelled) {
      addOCG("LABELS (do not cut)", "ocLabels");
      page.pushOperators(ocgOps("ocLabels"));
      spec.placements.forEach((pl, i) => {
        const x = pl.cxPt, y = spec.sheet.hPt - pl.cyPt, t = String(i + 1);
        page.drawCircle({ x, y, size: 7, color: rgb(1, 1, 1), borderColor: rgb(0.66, 0.51, 0.25), borderWidth: 0.6, opacity: 0.92 });
        page.drawText(t, { x: x - font.widthOfTextAtSize(t, 7) / 2, y: y - 2.5, size: 7, font, color: rgb(0.1, 0.09, 0.08) });
      });
      const foot = `${spec.title || "Charm sheet"} · ${spec.placements.length} charms · ${new Date().toISOString().slice(0, 16).replace("T", " ")}`;
      page.drawText(foot, { x: 4, y: 3, size: 5.5, font, color: rgb(0.45, 0.42, 0.38) });
      page.pushOperators(endMarkedContent());
    }
    // optional content: every layer ON, listed in order → Illustrator shows one layer per charm
    const order = out.context.obj(ocgRefs), on = out.context.obj(ocgRefs);
    out.catalog.set(PDFName.of("OCProperties"), out.context.obj({ OCGs: out.context.obj(ocgRefs), D: out.context.obj({ Order: order, ON: on, BaseState: "ON" }) }));
    void PDFArray;
    if (spec.meta) { try { out.setSubject(JSON.stringify(spec.meta).slice(0, 4000)); } catch (_) { /* ignore */ } }
    pruneUnreachable(out);
    return await out.save({ useObjectStreams: false });
  }

  /** One charm alone on its own artboard (for the permanent per-charm copy).
   *  opts.bodies (pairs, 9 Oct): the separate bodies of a mismatched pair that `charm` was folded from (each a charm of its own with its own members and
   *  topIndices, left to right). Each body is then written as a form of its own on the artboard, in its place, so that when the file is read again the
   *  bodies sit in different top-level groups and each can be written alone (a form of one body = one piece of the pair). Without opts nothing changes. */
  async function buildSingleCharm(charm, parsed, opts) {
    // the page around a lone charm is padded by an eighth of its larger side (at least the stroke plus 2 pt): a charm that
    // filled 80 % of its own page would read as an artboard frame when the per-SKU file is parsed again
    const bw = charm.bbox[2] - charm.bbox[0], bh = charm.bbox[3] - charm.bbox[1];
    const pad = Math.max((charm.strokePt || 0.5) / 2 + 2, 0.125 * Math.max(bw, bh));
    const w = charm.bbox[2] - charm.bbox[0] + pad * 2, h = charm.bbox[3] - charm.bbox[1] + pad * 2;
    // the rotation centre normally comes from buildSilhouettes (canvas); without one (server indexing, tests) the bbox centre is the same point
    const c = Object.assign({}, charm, { sourceId: "one", centerPt: charm.centerPt || [(charm.bbox[0] + charm.bbox[2]) / 2, (charm.bbox[1] + charm.bbox[3]) / 2], strokePt: charm.strokePt || Math.max(0.5, charm.outline.lwPt || 0.5) });
    const bodies = opts && Array.isArray(opts.bodies) && opts.bodies.length > 1 ? opts.bodies : null;
    const base = String(charm.name || charm.slug || "charm");
    const glyphMetrics = [charm.outline].concat(charm.members || []).map(m => m && m.glyphMetrics).find(Boolean) || null;
    return buildSheet({
      sheet: { wPt: w, hPt: h, strokeRGB: [1, 1, 1], strokePt: 0.01 },
      placements: bodies
        ? bodies.map((b, i) => ({ charm: Object.assign({}, b, { sourceId: "one", centerPt: c.centerPt, strokePt: b.strokePt || c.strokePt, name: base, side: bodies.length === 2 ? (i === 0 ? "L" : "R") : null }), angle: 0, cxPt: w / 2, cyPt: h / 2 }))
        : [{ charm: c, angle: 0, cxPt: w / 2, cyPt: h / 2 }],
      sources: new Map([["one", parsed]]),
      title: charm.name || charm.slug || "charm",
      // a letter drawn from live text carries where its baseline is (section 3c): the Subject of its file, {"glyph":{baselinePt,emPt,advancePt,font}}; every other charm writes no Subject, as before
      ...(glyphMetrics ? { meta: { glyph: { baselinePt: glyphMetrics.baselinePt, emPt: glyphMetrics.emPt, advancePt: glyphMetrics.advancePt, font: glyphMetrics.font } } } : {})
    });
  }

  /* ═══ 7b · back file: one engraved piece, mirrored, hoop-up ═══════════
     spec = {
       charm, parsed, cutMembers: [segments]      the outline + inner cut lines (the sorter's isCutLine rule)
       cx, cy                                      mirror axis x and rotation centre, source pt
       angleDeg                                    rotation applied AFTER the mirror, about (cx, cy), CCW y-up
       padPt                                       page margin around the piece (5 mm by default)
       glyphs: [{ cmds:[{type:"M"|"L"|"C"|"Q"|"Z", x, y, x1, y1, x2, y2}] }]   text outlines, back-frame pt, origin at (cx, cy), y-up
       view: "asSeenFromBack" | "frontCoordinates" | "asSeenFromFront" title, meta
       face: "front" (absent = "back": today's file, byte for byte)   a FRONT engraving (front + back engraving, 11 Oct 2026, CONTRACT section 9 and 11): the same builder
             with the mirror step skipped. The charm is drawn as it is, not turned over (M = identity), turned hoop-up by `angleDeg` (the caller's
             CharmNestGeom.backView(charm, { face: "front" }) already has no mirror), the words are in the front frame, and the file says so:
             view "asSeenFromFront" whatever the engraver setting for backs (backFileView) is, `face: "front"` in the subject, and `BritesFrontFrame`
             in the Info dictionary = the matrix that took the charm's source points onto this page, which CharmNestExport.compose reads to put
             the file ON its charm in the sheet. The layers keep their names (CUT OUTLINE (reference), ENGRAVE): the sheet document renames them
             "FRONT <poolId> / ..." when it takes the file in.
     }
     The CUT OUTLINE (reference) layer carries the ORIGINAL cut bytes under a mirror·rotate·translate matrix whenever
     the cut members are whole top-level segments of the source (nothing redrawn); when a cut line shares a form
     XObject with front detail, the exact transformed Béziers are written instead and `reference.redrawn` says so.
     The ENGRAVE layer is the text as filled paths — never a font reference. */
  async function buildBackFile(spec) {
    const { PDFDocument, PDFName, PDFString, PDFOperator, PDFOperatorNames, rgb, pushGraphicsState, popGraphicsState, concatTransformationMatrix, drawObject, endMarkedContent, moveTo, lineTo, appendBezierCurve, closePath, fill, setFillingRgbColor, setStrokingRgbColor, setLineWidth, stroke } = L();
    const c = spec.charm, parsed = spec.parsed, cut = spec.cutMembers, cx = spec.cx, cy = spec.cy, th = (spec.angleDeg || 0) * Math.PI / 180, pad = spec.padPt == null ? 5 / MMPT : spec.padPt;
    const isFront = spec.face === "front";                          // a front engraving: the charm as it is, not turned over
    const M = isFront ? [1, 0, 0, 1, 0, 0] : [-1, 0, 0, 1, 2 * cx, 0];
    const R = [Math.cos(th), Math.sin(th), -Math.sin(th), Math.cos(th), cx - cx * Math.cos(th) + cy * Math.sin(th), cy - cx * Math.sin(th) - cy * Math.cos(th)];
    const MR = mul(M, R);                                          // mirror first, then rotate
    const back = cut.map(m => transformSegment(m, MR));
    const bb = back.reduce((a, s) => bbUnion(a, s.bbox), null) || [cx - 10, cy - 10, cx + 10, cy + 10];
    const lw = Math.max(...cut.map(m => m.lwPt || 0.5), 0.5);
    const pw = bb[2] - bb[0] + 2 * pad + lw, ph = bb[3] - bb[1] + 2 * pad + lw;
    const T = [1, 0, 0, 1, pad + lw / 2 - bb[0], pad + lw / 2 - bb[1]];
    const out = await PDFDocument.create();
    out.setTitle(spec.title || (isFront ? "Front" : "Back")); out.setProducer("Brites Manager"); out.setCreator("Brites Manager");
    const page = out.addPage([pw, ph]); page.node.normalize();
    const res = page.node.Resources(); const props = out.context.obj({}); res.set(PDFName.of("Properties"), props);
    const ocgRefs = [];
    const addOCG = (name, tag) => { const ocg = out.context.obj({ Type: "OCG", Name: PDFString.of(name) }); const ref = out.context.register(ocg); ocgRefs.push(ref); props.set(PDFName.of(tag), ref); return ref; };
    const cm = m => concatTransformationMatrix(m[0], m[1], m[2], m[3], m[4], m[5]);
    const frontView = !isFront && spec.view === "frontCoordinates";   // (the engraver-flips setting is about backs: a front file is in front coordinates already)
    const Mp = [-1, 0, 0, 1, pw, 0];
    const cutSet = new Set(cut);
    const topOf = m => (m.parent != null ? m.parent : m.index);
    const tops = [...new Set(cut.map(topOf).filter(t => t != null))];
    const shared = c.members.some(m => !cutSet.has(m) && tops.includes(topOf(m)));
    const reference = { redrawn: shared || cut.some(m => m.synthetic) || !!spec.mirrored, tops };   // a mirrored piece (the Right earring) has no source bytes to copy: its cut is the mirrored geometry the caller passes, redrawn from the exact transformed paths
    // 1 · CUT OUTLINE (reference)
    addOCG("CUT OUTLINE (reference)", "ocCut");
    page.pushOperators(ocgOps("ocCut"), pushGraphicsState());
    if (frontView) page.pushOperators(cm(Mp));
    if (!reference.redrawn) {
      stripSourceExtras(parsed.doc);
      const [copied] = await out.copyPages(parsed.doc, [0]);
      const content = pageContentBytes(out, copied);
      const rawRes = copied.node.get(PDFName.of("Resources"));
      const { PDFRef, PDFDict } = L();
      const resRef = rawRes instanceof PDFRef ? rawRes : rawRes instanceof PDFDict ? out.context.register(rawRes) : out.context.register(out.context.obj({}));
      const bytes = isolate(content, parsed.segments, tops);
      const srcBB = cut.reduce((a, s) => bbUnion(a, s.bbox), null);
      const xobj = out.context.flateStream(bytes, { Type: "XObject", Subtype: "Form", BBox: [srcBB[0] - lw, srcBB[1] - lw, srcBB[2] + lw, srcBB[3] + lw], Matrix: [1, 0, 0, 1, 0, 0], Resources: resRef });
      const key = page.node.newXObject("Cut0", out.context.register(xobj));
      page.pushOperators(cm(T), cm(R), cm(M), drawObject(key));
    } else {
      page.pushOperators(cm(T), setStrokingRgbColor(0, 0, 0));
      for (const s of back) {
        page.pushOperators(setLineWidth(s.lwPt || lw));
        for (const sub of s.subpaths) for (const o of sub) {
          if (o[0] === "m") page.pushOperators(moveTo(o[1][0], o[1][1]));
          else if (o[0] === "l") page.pushOperators(lineTo(o[1][0], o[1][1]));
          else if (o[0] === "c") page.pushOperators(appendBezierCurve(o[1][0], o[1][1], o[2][0], o[2][1], o[3][0], o[3][1]));
          else if (o[0] === "h") page.pushOperators(closePath());
        }
        page.pushOperators(stroke());
      }
    }
    page.pushOperators(popGraphicsState(), endMarkedContent());
    // 2 · ENGRAVE: text as filled paths in the back frame (origin at the charm centre after mirror + rotation)
    addOCG("ENGRAVE", "ocEngrave");
    page.pushOperators(ocgOps("ocEngrave"), pushGraphicsState());
    if (frontView) page.pushOperators(cm(Mp));
    // (BLUEBACK, Paul, 12 Nov 2026: "all back engraving ... needs to be blue ... which stands for hatching when using our laser system": a BACK's words are filled in the hatching blue
    // [0, 0, 1], the colour the sheet's own hatching is written in (HATCH_BLUE), so the .ai keeps them blue and the DXF writes them as a blue SOLID hatch; FRONTBLUE: a front's words too)
    const ink = BACK_INK;   // (FRONTBLUE, Paul 23 Nov 2026, order 4241959899: "it should be blue hatching like the back engraving")
    page.pushOperators(cm([1, 0, 0, 1, cx + T[4], cy + T[5]]), setFillingRgbColor(ink[0], ink[1], ink[2]));
    let glyphCount = 0;
    for (const g of spec.glyphs || []) {
      let cur = null, first = null;
      for (const k of g.cmds) {
        if (k.type === "M") { page.pushOperators(moveTo(k.x, k.y)); cur = [k.x, k.y]; first = cur; }
        else if (k.type === "L") { page.pushOperators(lineTo(k.x, k.y)); cur = [k.x, k.y]; }
        else if (k.type === "C") { page.pushOperators(appendBezierCurve(k.x1, k.y1, k.x2, k.y2, k.x, k.y)); cur = [k.x, k.y]; }
        else if (k.type === "Q") { const c1 = [cur[0] + 2 / 3 * (k.x1 - cur[0]), cur[1] + 2 / 3 * (k.y1 - cur[1])], c2 = [k.x + 2 / 3 * (k.x1 - k.x), k.y + 2 / 3 * (k.y1 - k.y)]; page.pushOperators(appendBezierCurve(c1[0], c1[1], c2[0], c2[1], k.x, k.y)); cur = [k.x, k.y]; }
        else if (k.type === "Z") { page.pushOperators(closePath()); cur = first; }
      }
      page.pushOperators(PDFOperator.of(PDFOperatorNames.FillNonZero)); glyphCount++;
    }
    // ART EDIT (Paul, 27 Oct 2026): what a person added to this piece's BACK (charm-nest-art-edit.js, the charm's artBack, handed in as spec.artBack: in the charm's own points as
    // seen from the front) is engraved with the words, turned over with the cut reference (the same T · R · M). A file without it is written exactly as before.
    // FRONTLIKEBACK (Paul, 25 Nov 2026: "there is no difference between back or front engraving"): a FRONT's added parts (the charm's artFront, handed in as spec.artBack too) are its
    // engraving the same way, in its ENGRAVE layer, with the front's own T · R (its M turns nothing over). A front made only of them is no longer an empty file.
    const artBack = Array.isArray(spec.artBack) ? spec.artBack.filter(s => s && Array.isArray(s.subpaths) && s.subpaths.length && (s.fill || s.stroke)) : [];
    if (artBack.length) {
      page.pushOperators(popGraphicsState(), pushGraphicsState());
      if (frontView) page.pushOperators(cm(Mp));
      page.pushOperators(cm(T), cm(R), cm(M));
      const subs = list => { for (const sub of list) for (const o of sub) {
        if (o[0] === "m") page.pushOperators(moveTo(o[1][0], o[1][1]));
        else if (o[0] === "l") page.pushOperators(lineTo(o[1][0], o[1][1]));
        else if (o[0] === "c") page.pushOperators(appendBezierCurve(o[1][0], o[1][1], o[2][0], o[2][1], o[3][0], o[3][1]));
        else if (o[0] === "h") page.pushOperators(closePath());
      } };
      for (const s of artBack) {
        // (Design & Engrave, 28 Oct 2026: a traced image's grey part keeps its grey, so the operator gives each grey its own power. BLUEBACK, Paul, 12 Nov 2026: every other part is the
        // words' hatching blue, a fill filled blue and a black, grey or blue line as the blue area it covers (lineAreaOf); a coloured pen a person chose (the editor's red line) stays its line: backArtPaint)
        const paint = backArtPaint(s);
        if (paint.fill) { page.pushOperators(setFillingRgbColor(paint.fill[0], paint.fill[1], paint.fill[2])); subs(s.subpaths); page.pushOperators(PDFOperator.of(String(s.paintOp || "").endsWith("*") ? PDFOperatorNames.FillEvenOdd : PDFOperatorNames.FillNonZero)); }
        if (paint.area) { const area = lineAreaOf(s); if (area.length) { page.pushOperators(setFillingRgbColor(BACK_INK[0], BACK_INK[1], BACK_INK[2])); subs(area); page.pushOperators(PDFOperator.of(PDFOperatorNames.FillEvenOdd)); } }
        if (paint.stroke) { page.pushOperators(setStrokingRgbColor(paint.stroke[0], paint.stroke[1], paint.stroke[2]), setLineWidth(s.lwPt || 0.25)); subs(s.subpaths); page.pushOperators(stroke()); }
      }
    }
    page.pushOperators(popGraphicsState(), endMarkedContent());
    const order = out.context.obj(ocgRefs), on = out.context.obj(ocgRefs);
    out.catalog.set(PDFName.of("OCProperties"), out.context.obj({ OCGs: out.context.obj(ocgRefs), D: out.context.obj({ Order: order, ON: on, BaseState: "ON" }) }));
    if (spec.meta) { try { out.setSubject(JSON.stringify(Object.assign(isFront ? { view: "asSeenFromFront", face: "front", reference } : { view: spec.view || "asSeenFromBack", reference }, spec.meta)).slice(0, 4000)); } catch (_) { /* ignore */ } }
    // a front file also says where its page sits against the charm's source points (an Info entry of its own: the subject above is cut at 4000 characters)
    if (isFront) { try { out.getInfoDict().set(PDFName.of("BritesFrontFrame"), PDFString.of(JSON.stringify({ v: 1, face: "front", matrix: mul(MR, T) }))); } catch (_) { /* a file without it is laid above the sheet */ } }
    void fill; void rgb;
    pruneUnreachable(out);
    const bytes = await out.save({ useObjectStreams: false });
    return { bytes, wPt: pw, hPt: ph, reference, glyphCount, frame: { M, R, T, bbox: bb } };
  }
  const MMPT = 25.4 / 72;

  /* ═══ 8 · render-based verification (pdf.js, optional content) ═════════ */
  /**
   * Renders the written sheet once per charm layer with every other layer
   * hidden, at `res` px/pt, and checks: ink stays inside the sheet inset,
   * every charm layer has ink, and no two charm silhouettes overlap.
   * spec = { wPt, hPt, insetPt, res, onProgress(done,total), corners? }
   * corners (CORNERS, 9 Nov 2026): the sheet's corner keep-out triangles, [{ x, y, sx, sy, c }] in points
   * (CharmNestSolver.cornerTriangles): ink there counts as cornerPx, as ink in the inset does.
   */
  async function verifyRendered(bytes, spec) {
    const pdfjs = root.pdfjsLib;
    if (!pdfjs) throw new Error("pdf.js not loaded");
    const res = spec.res || 6;
    /* Warnings off: every charm carries its master's own layer markers, which pdf.js cannot find on the sheet and
       reported once per marker per render, about 30 000 console lines for each check of a full sheet (this setting of
       pdf.js holds for the whole page). */
    const doc = await pdfjs.getDocument({ data: bytes.slice(), isEvalSupported: false, verbosity: 0 }).promise;
    const page = await doc.getPage(1);
    const occ = await doc.getOptionalContentConfig();
    const flat = (o) => (o || []).flatMap(x => Array.isArray(x) ? flat(x) : (x && x.order) ? flat(x.order) : [x]);
    const ids = flat(occ.getOrder()).filter(id => typeof id === "string");
    const layers = ids.map(id => ({ id, name: (occ.getGroup(id) || {}).name || id }));
    const charmLayers = layers.filter(l => !/^SHEET|^LABELS/.test(l.name));
    const vp = page.getViewport({ scale: res });
    const W = Math.ceil(vp.width), H = Math.ceil(vp.height);
    let cv = null, ctx = null;
    const idGrid = new Int16Array(W * H).fill(-1);
    const inset = Math.floor((spec.insetPt || 0) * res * 0.999);
    const erodePx = spec.erodePt > 0 ? Math.ceil(spec.erodePt * res) + 1 : 0;   // negative clearance: strokes may overlap this much (+1 px raster slack)
    /* A layer draws the same pixels while its drawing is the same: buildSheet gives each charm a fingerprint of its own
       content, box, place, turn and master (layerSig). With spec.layerSigs (layer name → fingerprint) and spec.cache (a
       Map kept with the sheet), a layer found in the cache is not drawn again: after each new charm only the new charms
       are rendered. What each layer covers is kept, not the result, so the overlap and edge tests below run in full
       every time. Drawing every layer again made the check after each new charm grow with the sheet (3 s on a full one). */
    const sigs = spec.layerSigs instanceof Map ? spec.layerSigs : null, cache = spec.cache instanceof Map ? spec.cache : null;
    const keyOf = name => { const sig = sigs && cache ? sigs.get(name) : null; return sig ? [sig, W, H, res, inset, erodePx].join("|") : null; };
    const used = new Set(); let reused = 0;
    /* One layer alone: the material it covers inside its ink's box grown by a pixel, or { empty } when it has no ink. */
    async function covered(li) {
      if (!cv) { cv = makeCanvas(W, H); ctx = cv.getContext("2d", { willReadFrequently: true }); }
      for (const l of layers) occ.setVisibility(l.id, l.id === charmLayers[li].id);
      ctx.fillStyle = "#fff"; ctx.fillRect(0, 0, W, H);
      await page.render({ canvasContext: ctx, viewport: vp, optionalContentConfigPromise: Promise.resolve(occ), background: "rgba(255,255,255,1)" }).promise;
      const img = ctx.getImageData(0, 0, W, H).data, px = new Uint32Array(img.buffer, img.byteOffset, W * H);
      /* One charm inks a small part of the page. Its ink and the box around it are found in one pass (plain white paper,
         nearly all of it, is one comparison), and the rest works inside that box grown by a pixel: every pixel outside it
         is open paper with a straight run to the page's edge, so the flood from the box's own border reaches exactly what
         the flood from the page's edge reached, and nothing outside it is material. Flooding the whole page for every
         charm made the check after each new charm grow with the sheet, several seconds on a full one. */
      let ink = 0, bx0 = W, by0 = H, bx1 = -1, by1 = -1;
      for (let y = 0, i = 0, j = 0; y < H; y++) for (let x = 0; x < W; x++, i++, j += 4) {
        if (px[i] === 0xFFFFFFFF || img[j] + img[j + 1] + img[j + 2] >= 720) continue;
        ink++; if (x < bx0) bx0 = x; if (x > bx1) bx1 = x; if (y < by0) by0 = y; if (y > by1) by1 = y;
      }
      if (!ink) return { empty: true };
      const X0 = Math.max(0, bx0 - 1), Y0 = Math.max(0, by0 - 1), X1 = Math.min(W - 1, bx1 + 1), Y1 = Math.min(H - 1, by1 + 1), bw = X1 - X0 + 1, bh = Y1 - Y0 + 1;
      const open = new Uint8Array(bw * bh);
      for (let y = 0, b = 0; y < bh; y++) for (let x = 0, j = ((Y0 + y) * W + X0) * 4; x < bw; x++, b++, j += 4) if (img[j] + img[j + 1] + img[j + 2] >= 720) open[b] = 1;
      const reached = floodFromBorder(open, bw, bh);         // inside the box; everything outside it is reached
      let solid = reached;                                   // 1 = not material
      if (erodePx) {                                          // shrink the silhouette by erodePx before the overlap test
        /* A pixel stays material only when the whole (2·erodePx+1)² square around it is material: inside the box (all
           outside it is reached) and not reached. The square is tested as two runs of material, along each row and then
           down each column, so a pixel costs two steps instead of (2·erodePx+1)² look-ups (81 at the default clearance)
           and the result is the same pixel for pixel. This runs on the page's main thread once per charm layer, where the
           square test was the largest part of the work. */
        const span = 2 * erodePx + 1, rowOk = new Uint8Array(bw * bh), colRun = new Int32Array(bw);
        for (let y = 0; y < bh; y++) {
          const row = y * bw; let run = 0;
          for (let x = 0; x < bw; x++) { run = reached[row + x] ? 0 : run + 1; if (run >= span) rowOk[row + x - erodePx] = 1; }
        }
        solid = new Uint8Array(bw * bh).fill(1);
        for (let y = 0; y < bh; y++) {
          const row = y * bw;
          for (let x = 0; x < bw; x++) { const run = colRun[x] = rowOk[row + x] ? colRun[x] + 1 : 0; if (run >= span) solid[row - erodePx * bw + x] = 0; }
        }
      }
      // material that counts: not reached from outside, and not the eroded rim (allowed to overlap / enter the inset band)
      const core = new Uint8Array(bw * bh);
      for (let b = 0; b < core.length; b++) if (!reached[b] && !solid[b]) core[b] = 1;
      await new Promise(r => setTimeout(r, 0));
      return { X0, Y0, bw, bh, core };
    }
    let overlapPx = 0, outsidePx = 0, cornerPx = 0; const pairs = new Set(), empty = [], detail = {}, byName = new Map(), cornerLayers = new Set();
    // a pixel X, Y (res px a point) in a corner triangle: its cell nearest that corner is inside the triangle's long side
    const tris = Array.isArray(spec.corners) ? spec.corners.filter(t => t && t.c > 0) : [];
    const inCorner = (X, Y) => { for (const t of tris) { const u = ((t.sx > 0 ? X : X + 1) / res - t.x) * t.sx, v = ((t.sy > 0 ? Y : Y + 1) / res - t.y) * t.sy; if (u >= 0 && v >= 0 && u + v < t.c - 1e-9) return true; } return false; };
    for (let li = 0; li < charmLayers.length; li++) {
      const key = keyOf(charmLayers[li].name);
      let area = key ? cache.get(key) : null;
      if (area) reused++;
      else { area = await covered(li); if (key) cache.set(key, area); }
      if (key) used.add(key);
      if (area.empty) { empty.push(charmLayers[li].name); if (spec.onProgress) spec.onProgress(li + 1, charmLayers.length); continue; }
      byName.set(charmLayers[li].name, area);
      const { X0, Y0, bw, bh, core } = area;
      for (let y = 0, b = 0; y < bh; y++) for (let x = 0; x < bw; x++, b++) {
        if (!core[b]) continue;
        const X = X0 + x, Y = Y0 + y, i = Y * W + X;
        if (X < inset || Y < inset || X >= W - inset || Y >= H - inset) { outsidePx++; }
        if (tris.length && inCorner(X, Y)) { cornerPx++; cornerLayers.add(charmLayers[li].name); }
        if (idGrid[i] >= 0) { overlapPx++; const pair = charmLayers[idGrid[i]].name + " ↔ " + charmLayers[li].name; pairs.add(pair); const d = detail[pair] || (detail[pair] = { px: 0, x0: 1e9, y0: 1e9, x1: -1, y1: -1 }); d.px++; if (X < d.x0) d.x0 = X; if (Y < d.y0) d.y0 = Y; if (X > d.x1) d.x1 = X; if (Y > d.y1) d.y1 = Y; }
        idGrid[i] = li;
      }
      if (spec.onProgress) spec.onProgress(li + 1, charmLayers.length);
    }
    if (cache) for (const k of [...cache.keys()]) if (!used.has(k)) cache.delete(k);   // only this sheet's current charms are kept
    try { doc.destroy(); } catch (_) { /* ignore */ }
    const overlapDetail = Object.fromEntries(Object.entries(detail).map(([k, d]) => [k, { px: d.px, boxPt: [d.x0, d.y0, d.x1, d.y1].map(v => +(v / res).toFixed(1)) }]));
    const out = { ok: overlapPx === 0 && outsidePx === 0 && cornerPx === 0 && empty.length === 0, overlapPx, outsidePx, cornerPx, cornerLayers: [...cornerLayers], emptyLayers: empty, overlappingPairs: [...pairs], overlapDetail, layers: charmLayers.length, rendered: charmLayers.length - reused, res, erodePx };
    // (OVERLAPFIX, 25 Oct 2026) what each charm covers, by layer name, and the page in pixels: the overlap fixer (charm-nest-overlap-fix.js) plans its nudge on exactly these pixels.
    // Not enumerable: the verification saved with a sheet stays small.
    Object.defineProperty(out, 'areas', { value: byName, enumerable: false }); Object.defineProperty(out, 'page', { value: { W, H, inset }, enumerable: false });
    return out;
  }

  /* ═══ 6c · hoops welded into the cut line ════════════════════════════════════════════════════════════════
     A master draws a jump ring as its own small circle beside the body (cyan, usually), which the laser would cut as a
     loose washer. On a finished sheet the hoop is part of the cut line: one outline that runs around the body and over
     the top of the ring, and the ring's inner circle cut as a hole. That is what this does, for every small closed
     circle a charm carries: the ring is united with the body where it touches it and joined to it by a short neck where it does
     not (it is never moved), the outer circle is welded into the outline (curves are flattened within 0.002 mm), and the
     inner circle becomes a black cut line. All contacts are united and all resulting apertures are retained. */
  function circlePath(cx, cy, r) {
    const k = 0.5522847498 * r;
    return [["m", [cx + r, cy]], ["c", [cx + r, cy + k], [cx + k, cy + r], [cx, cy + r]], ["c", [cx - k, cy + r], [cx - r, cy + k], [cx - r, cy]], ["c", [cx - r, cy - k], [cx - k, cy - r], [cx, cy - r]], ["c", [cx + k, cy - r], [cx + r, cy - k], [cx + r, cy]], ["h"]];
  }
  const bez = (p0, p1, p2, p3, t) => { const u = 1 - t; return [u * u * u * p0[0] + 3 * u * u * t * p1[0] + 3 * u * t * t * p2[0] + t * t * t * p3[0], u * u * u * p0[1] + 3 * u * u * t * p1[1] + 3 * u * t * t * p2[1] + t * t * t * p3[1]]; };
  const insidePoly = (x, y, poly) => { let inside = false; for (let i = 0, j = poly.length - 1; i < poly.length; j = i++) { const a = poly[i], b = poly[j]; if ((a[1] > y) !== (b[1] > y) && x < (b[0] - a[0]) * (y - a[1]) / (b[1] - a[1]) + a[0]) inside = !inside; } return inside; };
  const nearestOnPolys = (x, y, polys) => { let best = { d: Infinity, p: null }; for (const poly of polys) for (let i = 0; i < poly.length; i++) { const a = poly[i], b = poly[(i + 1) % poly.length]; const dx = b[0] - a[0], dy = b[1] - a[1], L = dx * dx + dy * dy; const t = L ? Math.max(0, Math.min(1, ((x - a[0]) * dx + (y - a[1]) * dy) / L)) : 0; const q = [a[0] + t * dx, a[1] + t * dy]; const d = Math.hypot(q[0] - x, q[1] - y); if (d < best.d) best = { d, p: q }; } return best; };
  /** The outline subpath with the circle welded in, or null when the weld is not clean (crossings ≠ 2). */
  function weldCircle(sub, cx, cy, r) {
    const STEPS = 24; const ops = sub.filter(o => o[0] !== "h");
    if (!ops.length || ops[0][0] !== "m") return null;
    // every operator flattened, with its start point; a closing edge back to the start if the path did not draw it
    const pieces = []; let cur = ops[0][1], start = cur;
    for (let i = 1; i < ops.length; i++) { const o = ops[i]; let pts; if (o[0] === "l") pts = [o[1]]; else if (o[0] === "c") { pts = []; for (let k = 1; k <= STEPS; k++) pts.push(bez(cur, o[1], o[2], o[3], k / STEPS)); } else if (o[0] === "m") { cur = o[1]; continue; } else continue; pieces.push({ op: o, from: cur, pts }); cur = pts[pts.length - 1]; }
    if (Math.hypot(cur[0] - start[0], cur[1] - start[1]) > 1e-6) pieces.push({ op: ["l", start], from: cur, pts: [start], closing: true });
    const poly = [start].concat(pieces.flatMap(p => p.pts));
    const inC = p => Math.hypot(p[0] - cx, p[1] - cy) < r;
    const grown = r + 0.5;
    const touches = p => [p.from].concat(p.pts).some(q => Math.hypot(q[0] - cx, q[1] - cy) < grown) || p.pts.some((q, i) => { const a = i ? p.pts[i - 1] : p.from; return nearestOnPolys(cx, cy, [[a, q]]).d < grown; });
    // walk from a piece the circle does not touch, so the touched run never wraps the start
    let first = pieces.findIndex(p => !touches(p)); if (first < 0) return null;
    const order = pieces.slice(first).concat(pieces.slice(0, first));
    // the polyline of the walk, each vertex tagged with the piece it ends
    const verts = [{ p: order[0].from, piece: -1 }]; order.forEach((p, i) => p.pts.forEach(q => verts.push({ p: q, piece: i })));
    // where the walk crosses the circle: every edge is intersected properly, so a long straight edge that passes
    // through the circle with both ends outside (a kite, a bar) still counts its two crossings
    const cross = [];
    for (let i = 0; i < verts.length - 1; i++) {
      const a = verts[i].p, b = verts[i + 1].p; const dx = b[0] - a[0], dy = b[1] - a[1]; const fx = a[0] - cx, fy = a[1] - cy;
      const A = dx * dx + dy * dy, B = 2 * (fx * dx + fy * dy), C = fx * fx + fy * fy - r * r; if (A < 1e-12) continue;
      const disc = B * B - 4 * A * C; if (disc <= 0) continue; const sq = Math.sqrt(disc);
      for (const t of [(-B - sq) / (2 * A), (-B + sq) / (2 * A)]) if (t > 1e-9 && t <= 1) cross.push({ at: i, t, p: [a[0] + t * dx, a[1] + t * dy] });
    }
    if (cross.length !== 2) return null;
    const [en, ex] = cross;
    // the arc from the entry to the exit that stays outside the body
    const a0 = Math.atan2(en.p[1] - cy, en.p[0] - cx), a1 = Math.atan2(ex.p[1] - cy, ex.p[0] - cx);
    const arcPts = (from, to, ccw) => { let d = to - from; if (ccw && d < 0) d += 2 * Math.PI; if (!ccw && d > 0) d -= 2 * Math.PI; const n = Math.max(8, Math.ceil(Math.abs(d) / (Math.PI / 48))); const out = []; for (let k = 1; k < n; k++) { const t = from + d * k / n; out.push([cx + r * Math.cos(t), cy + r * Math.sin(t)]); } return out; };
    const ccw = arcPts(a0, a1, true), cw = arcPts(a0, a1, false);
    const mid = pts => pts[pts.length >> 1] || en.p;
    const arc = insidePoly(mid(ccw)[0], mid(ccw)[1], poly) ? cw : ccw;
    // rebuild: untouched operators as they were; the touched run as its flattened points with the arc in place of what fell inside
    const out = [["m", order[0].from]]; let vi = 0;
    for (let i = 0; i < order.length; i++) {
      const p = order[i], n = p.pts.length;
      if (!touches(p)) { if (!p.closing) out.push(p.op.slice()); else out.push(["l", p.pts[0]]); vi += n; continue; }
      for (let k = 0; k < n; k++) { const idx = vi + k; const q = p.pts[k];
        if (idx === en.at) { out.push(["l", en.p]); for (const a of arc) out.push(["l", a]); out.push(["l", ex.p]); }
        if (!inC(q) && !(idx >= en.at && idx < ex.at)) out.push(["l", q]);
      }
      vi += n;
    }
    out.push(["h"]);
    return out;
  }
  /* A hoop is found by its SHAPE, not by one size. The shop's masters draw it in two sizes and four ways:
       6.5 pt outside / 3.7 pt hole   (the standard ring)         9.35 pt outside / 5.85 pt hole   (the HUGGIE ring)
       one path holding both circles (cyan or black), or two separate circles (cyan or black), on CUT or LABELS.
     An earlier rule accepted only a circle of 3.5 to 8 pt. The standard ring passed it; the HUGGIE ring's 9.35 pt
     outside circle did not, so (a) a ring drawn as one path was never welded and stayed a loose, unattached washer, and
     (b) a ring drawn as two circles had its 5.85 pt HOLE taken for the whole ring: that hole was welded into the outline
     as a solid disc, and the real 9.35 pt outside circle was left behind as a big loose circle around it (and counted as
     a second "hole"). Concentric circles are therefore grouped first: the largest is the hoop, the next one inside it is
     its hole, an exact duplicate of either is the same hoop drawn twice. The hoop is then ALWAYS attached to the body:
     united with it where it overlaps or touches, and joined by a short neck to the nearest point of the body edge where
     it does not (the ring stays where the artist drew it; it is never moved). */
  const HOOP_OUTER_MAX_PT = 13.6, HOOP_LONE_MIN_PT = 3.5, HOOP_LONE_MAX_PT = 8, HOOP_REACH_PT = 14, HOOP_LONE_REACH_PT = 3;
  const vec = () => root.CharmNestVector || (typeof require === "function" ? require("./charm-nest-vector.js") : null);
  /** A closed subpath that is a circle (four Béziers, a polygon, anything round): { cx, cy, r }, or null. */
  function circleOf(sp, V) {
    let pts; try { pts = V.flatten(sp).points; } catch (_) { return null; }
    if (!pts || pts.length < 8) return null;
    let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
    for (const p of pts) { if (p[0] < x0) x0 = p[0]; if (p[0] > x1) x1 = p[0]; if (p[1] < y0) y0 = p[1]; if (p[1] > y1) y1 = p[1]; }
    const w = x1 - x0, h = y1 - y0, r = (w + h) / 4, cx = (x0 + x1) / 2, cy = (y0 + y1) / 2;
    if (!(r > 0) || Math.abs(w - h) > 0.08 * r + 0.1) return null;
    let dev = 0; for (const p of pts) dev = Math.max(dev, Math.abs(Math.hypot(p[0] - cx, p[1] - cy) - r));
    return dev <= 0.04 * r + 0.05 ? { cx, cy, r } : null;
  }
  /** A path that could be (part of) a hoop: closed, not artwork, hoop-sized and round by its box. Stroked circles (a circle
      drawn with eight Béziers is ten operators, not eight), or a washer drawn as ONE filled path of two circles on a cut
      layer (the black ring of a solid-black design: it was never welded and stayed a loose ring). */
  const ringLike = m => {
    if (!m || !m.bbox || m.kind !== "path" || pathRole(m) === "artwork" || !m.closed) return false;
    const w = m.bbox[2] - m.bbox[0], h = m.bbox[3] - m.bbox[1], subs = m.subpaths || [];
    if (!m.stroke && !(m.fill && subs.length === 2 && isCutLine(m))) return false;
    return Math.abs(w - h) < 1 && w >= HOOP_LONE_MIN_PT && w <= HOOP_OUTER_MAX_PT && subs.length >= 1 && subs.length <= 3 && subs.every(sp => sp.length <= 12);
  };
  /** A path of circles that all share one centre (a washer, or a washer with one circle written twice). false when the vector library is not there. */
  function concentricCircles(m) {
    try { const V = vec(); if (!V || !m || !m.subpaths || !m.subpaths.length) return false; const cs = m.subpaths.map(sp => circleOf(sp, V)); return cs.every(Boolean) && cs.every(c => Math.hypot(c.cx - cs[0].cx, c.cy - cs[0].cy) <= 0.5); } catch (_) { return false; }
  }
  /** Every hoop a charm carries, from its concentric circles: [{ outer, aperture|null, members, items }], largest first. */
  function findHoops(c, V) {
    const items = [];
    for (const m of c.members) {
      if (!m || m === c.outline || !ringLike(m)) continue;
      const cs = m.subpaths.map(sp => circleOf(sp, V)); if (cs.some(x => !x)) continue;   // one path holding anything but circles is not a hoop
      // a filled washer is a ring only where the fill leaves the middle open: even-odd, or two circles wound opposite ways
      if (!m.stroke) {
        const sa = sp => { const ps = V.flatten(sp).points; return ps.reduce((v, p, i) => v + p[0] * ps[(i + 1) % ps.length][1] - p[1] * ps[(i + 1) % ps.length][0], 0); };
        if (!String(m.paintOp || "").endsWith("*") && sa(m.subpaths[0]) * sa(m.subpaths[1]) > 0) continue;
      }
      cs.forEach((x, i) => items.push(Object.assign({ m, i }, x)));
    }
    items.sort((a, b) => b.r - a.r);
    const clusters = [];
    for (const it of items) {
      const g = clusters.find(k => Math.hypot(k.cx - it.cx, k.cy - it.cy) <= 0.5);
      if (g) g.items.push(it); else clusters.push({ cx: it.cx, cy: it.cy, items: [it] });
    }
    const same = (a, b) => Math.abs(a - b) <= Math.max(0.15, 0.03 * a);
    const hoops = [];
    for (const g of clusters) {
      const outer = g.items[0];
      const aperture = g.items.find(i => i !== outer && !same(i.r, outer.r) && i.r < outer.r * 0.92 && i.r > outer.r * 0.2) || null;
      const d = outer.r * 2;
      if (!aperture && g.items.some(i => !i.m.stroke)) continue;   // a lone filled disc is a dot, not a hoop
      if (aperture ? d < HOOP_LONE_MIN_PT : (d < HOOP_LONE_MIN_PT || d > HOOP_LONE_MAX_PT)) continue;   // a lone circle keeps the old size window; a pair may be the larger HUGGIE ring (9.35 pt)
      const used = g.items.filter(i => i === outer || i === aperture || same(i.r, outer.r) || (aperture && same(i.r, aperture.r)));
      const members = [...new Set(used.map(i => i.m))];
      // a path is replaced whole: every circle it holds must belong to this hoop
      if (members.some(m => g.items.filter(i => i.m === m).length !== used.filter(i => i.m === m).length || m.subpaths.length !== used.filter(i => i.m === m).length)) continue;
      hoops.push({ outer, aperture, members, cx: outer.cx, cy: outer.cy });
    }
    return hoops;
  }
  const polyArea = ps => Math.abs(ps.reduce((v, p, i) => v + p[0] * ps[(i + 1) % ps.length][1] - p[1] * ps[(i + 1) % ps.length][0], 0)) / 2;
  /** Letters set inside a design (liftTextDesigns `inlays`, given to the charm by labelCharms as `inlayLetters`) are welded into its cut line. HEARTKEY_NECKLACE_A…Z (Paul, 15 Oct 2026): "each letter must be combined
   *  with the actual key so that it gets cut out correctly", "outlines, not solid black". The letter's outline is united with the charm's material (the outline with its windows, even-odd): where the letter overlaps a window the
   *  cut line goes round the letter, a counter the letter closes off (the eyes of a B) stays a hole of its own, and a letter lying on the metal adds nothing. The result is the charm's ONE outline, hairline stroke and no fill,
   *  the windows still its own subpaths as the master drew them. Runs once per charm (`inlayWelded`). A failure goes on `res.left`; a letter that stands clear of the material (it would drop out when cut) on `res.islands`. */
  function weldInlays(c, V, res) {
    const letters = c.inlayLetters;
    if (!letters || !letters.length || c.inlayWelded || !c.outline || !c.outline.subpaths) return;
    const original = c.outline, pts = sp => V.flatten(sp).points;
    let paths = original.subpaths.map(pts);
    const lumps = ps => V.boolean(ps, [], "union", "evenodd").filter(p => !p.hole).length;
    const before = lumps(paths);
    for (const L of letters) {
      const items = L.items || [], outers = items.filter(i => !i.hole).map(i => pts(i.sub)), holes = items.filter(i => i.hole).map(i => pts(i.sub));
      if (!outers.length) { res.left.push(`the letter ${L.char} has no outline`); return; }
      const region = V.boolean(outers, holes, "difference", "nonzero", "nonzero");       // the letter's material: its outer edge less its counters
      if (!region.length) { res.left.push(`the letter ${L.char} has no material`); return; }
      const united = V.boolean(paths, region.map(p => p.points), "union", "evenodd", "evenodd");
      if (!united.length) { res.left.push(`the letter ${L.char} could not be united with the cut line`); return; }
      paths = united.filter(p => !p.hole || polyArea(p.points) >= .1).map(p => p.points);   // (a sliver the laser cannot cut is no hole: see integrateRings)
    }
    if (lumps(paths) > before) res.islands.push({ sku: c.sku || null, char: letters[0].char });
    const base = { kind: "path", manufacturingRole: "cut", synthetic: true, paintOp: "S", stroke: true, fill: false, strokeRGB: [0, 0, 0], fillRGB: [0, 0, 0], lwPt: original.stroke ? (original.lwPt || CUT_HAIRLINE_PT) : CUT_HAIRLINE_PT, closed: true, depth: original.depth || 0, layer: original.layer || null, start: -1, end: -1 };
    const outline = { ...original, ...base, subpaths: paths.map(p => V.subpath(p)), bbox: bboxOf(paths.flat()), welded: (original.welded || 0) + 1 };
    const replaced = new Set([original, ...(original.parts || [])].filter(Boolean));
    const parents = new Set([...replaced].map(p => p.parent).filter(i => i != null));
    c.dropIndices = new Set([...(c.dropIndices || []), ...[...replaced].map(p => p.parent ?? p.index).filter(i => i != null)]);
    for (const m of c.members) if (!replaced.has(m) && parents.has(m.parent)) { if (m.kind !== "path") throw new Error("Outline text and expand non-vector artwork before welding this letter."); m.synthetic = true; }
    c.members = c.members.filter(m => !replaced.has(m)); c.members.push(outline); c.outline = outline;
    c.bbox = c.members.reduce((a, m) => bbUnion(a, m.bbox), null); c.inlayWelded = true; res.letters += letters.length;
  }
  /** Boolean union handles every body/hoop contact, including separate lobes of a compound outline. A hoop keeps the
   * centre the artist gave it: where it overlaps the body it is united with it; where it only touches or stands clear a
   * neck is added from the hoop wall to the nearest point of the body edge. The aperture is subtracted after the union. */
  function integrateRings(c) {
    const res={welded:0,left:[],bridged:[],skipped:[],letters:0,islands:[]};if(!c?.outline?.subpaths)return res;
    const V=vec();
    if(!V)throw new Error("Vector geometry library is unavailable. Refresh the page.");
    if(c.inlayLetters&&c.inlayLetters.length){try{weldInlays(c,V,res);}catch(e){res.left.push("a letter could not be welded into the cut line: "+e.message);}}
    for(const hoop of findHoops(c,V)) {
      if(hoop.members.some(m=>!c.members.includes(m)))continue;
      const original=c.outline, polys=original.subpaths.map(sp=>V.flatten(sp).points);
      const ro=hoop.outer.r,cx=hoop.cx,cy=hoop.cy;
      const near=nearestOnPolys(cx,cy,polys);
      if(!near.p){res.left.push("ring has no body outline");continue;}
      // Already enclosed circles are cut-outs, not loose jump rings.
      const inside=pointInPolys(cx,cy,polys);
      if(inside&&near.d>=ro-.01)continue;
      // A circle that sits inside another piece of the same file (a plate beside the body, drawn with its own hole) is that
      // piece's hole, not a hoop. A closed piece is tested by its shape; a plate drawn as open strokes by its box.
      if(c.members.some(m=>{
        if(!m||m===original||hoop.members.includes(m)||m.kind!=="path"||!m.stroke||!m.bbox||pathRole(m)==="artwork")return false;
        const b=m.bbox;if(cx<b[0]+ro-.01||cx>b[2]-ro+.01||cy<b[1]+ro-.01||cy>b[3]-ro+.01)return false;
        const sp=m.subpaths.map(s=>V.flatten(s).points).filter(p=>p.length>3);
        if(!sp.length)return false;
        if(!m.closed&&sp.every(p=>Math.hypot(p[0][0]-p[p.length-1][0],p[0][1]-p[p.length-1][1])>=1.5))return b[2]-b[0]>=ro*5&&b[3]-b[1]>=ro*3;
        return pointInPolys(cx,cy,sp)&&nearestOnPolys(cx,cy,sp).d>=ro-.01;
      }))continue;
      // a circle well clear of the body is not this charm’s hoop (a plate’s hole, a stray mark): left as it is, never bridged across the sheet
      if(near.d-ro>(hoop.aperture?HOOP_REACH_PT:HOOP_LONE_REACH_PT)){res.skipped.push({gapPt:+(near.d-ro).toFixed(2),lone:!hoop.aperture});continue;}
      const outerPts=V.flatten(hoop.outer.m.subpaths[hoop.outer.i]).points;
      const ri=hoop.aperture?hoop.aperture.r:ro*.565;
      const innerPts=hoop.aperture?V.flatten(hoop.aperture.m.subpaths[hoop.aperture.i]).points:V.flatten(circlePath(cx,cy,ri)).points;
      const rule=original.fill&&!original.paintOp?.endsWith('*')?'nonzero':'evenodd';
      let united=V.boolean(polys,[outerPts],'union',rule);
      if(!united.length){res.left.push("ring union produced no material");continue;}
      // The hoop's exterior must hold body material as well: a lone disc means it is not attached.
      const attached=u=>{const e=u.filter(p=>!p.hole).find(p=>insidePoly(cx,cy,p.points));return !!e&&polyArea(e.points)>Math.PI*ro*ro*1.02+.5;};
      const wall=Math.max(ro-ri,.5);
      if(!inside&&(!attached(united)||2*Math.sqrt(Math.max(0,ro*ro-near.d*near.d))<1)) {
        // the hoop stands clear of the body or only grazes it: a neck from the middle of the hoop wall, along the line to the
        // nearest body-edge point, a little way into the body
        const ux=(near.p[0]-cx)/near.d,uy=(near.p[1]-cy)/near.d,vx=-uy,vy=ux,s=ri+wall/2;
        let done=false;
        for(const [w,pen] of [[Math.max(1.4,Math.min(wall,2.4)),.8],[2.8,2],[4,4]]) {
          const t=near.d+pen,h=w/2;
          const neck=[[cx+ux*s+vx*h,cy+uy*s+vy*h],[cx+ux*t+vx*h,cy+uy*t+vy*h],[cx+ux*t-vx*h,cy+uy*t-vy*h],[cx+ux*s-vx*h,cy+uy*s-vy*h]];
          const u2=V.boolean(united.map(p=>p.points),[neck],'union');
          if(!u2.length)continue;
          if(attached(u2)){united=u2;done=true;break;}
        }
        if(!done){res.left.push("ring could not be attached to its charm");continue;}
        res.bridged.push({gapPt:+(near.d-ro).toFixed(3),sku:c.sku||null});
      } else if(!attached(united)){res.left.push("ring could not be attached to its charm");continue;}
      const cut=V.boolean(united.map(p=>p.points),[innerPts],'difference');
      if(!cut.length){res.left.push("ring aperture removes the entire body");continue;}
      // a sliver the laser cannot cut (under 0.1 pt2, about 0.035 mm2) is not a hole: a hoop touching the body at a point leaves a
      // zero-area one, a body path that touches itself leaves hair-thin ones along its edge. Real pockets between hoop and body stay.
      const exteriors=cut.filter(p=>!p.hole),holes=cut.filter(p=>p.hole&&polyArea(p.points)>=.1);
      // a solid body drawn as a fill carries whatever pen width the graphics state held (1 mm in the masters): the welded cut line is a hairline
      const base={kind:'path',manufacturingRole:'cut',synthetic:true,paintOp:'S',stroke:true,fill:false,strokeRGB:[0,0,0],fillRGB:[0,0,0],lwPt:original.stroke?(original.lwPt||hoop.outer.m.lwPt||.25):CUT_HAIRLINE_PT,closed:true,depth:original.depth||0,layer:original.layer||null,start:-1,end:-1};
      const outline={...original,...base,subpaths:exteriors.map(p=>V.subpath(p.points)),bbox:bboxOf(exteriors.flatMap(p=>p.points)),welded:(original.welded||0)+1};
      const apertures=holes.map(p=>({...base,subpaths:[V.subpath(p.points)],bbox:bboxOf(p.points)}));
      const replaced=new Set([original,...hoop.members,...(original.parts||[])].filter(Boolean));
      // A replaced path inside a Form must suppress that Form, not a local
      // child index which may name unrelated top-level artwork. Redraw its
      // remaining vector members in their already-transformed coordinates.
      const parents=new Set([...replaced].map(p=>p.parent).filter(i=>i!=null));
      c.dropIndices=new Set([...(c.dropIndices||[]),...[...replaced].map(p=>p.parent ?? p.index).filter(i=>i!=null)]);
      for(const m of c.members) if(!replaced.has(m)&&parents.has(m.parent)) {
        if(m.kind!=="path")throw new Error("Outline text and expand non-vector artwork before joining this hoop.");
        m.synthetic=true;
      }
      c.members=c.members.filter(m=>!replaced.has(m));c.members.push(outline,...apertures);c.outline=outline;
      c.bbox=c.members.reduce((a,m)=>bbUnion(a,m.bbox),null);res.welded++;
    }
    c.ringGeometryVersion=3;return res;
  }
  /* ═══ STANDARD SIZE (Paul, 25 Oct 2026, on SKUs_BEADY_2026-1023): "Most charms should be approximately 10.5-11.5mm unless they are very long and narrow. Ensure the system adjusts the sizes when uploading this and
     future sheets." That master draws its bodies at about 12 mm (the median; 267 of its 306 charms that are not long and narrow were over 11.5 mm). Every indexer (the Master tab, the server route,
     scripts/index-master.cjs) calls this for a charm it builds, BEFORE its hoop is welded on (integrateRings):
       · the size is the BODY's: the longer side of its cut outline, measured on the curve itself (not the Bézier control points' box), without the hanging ring;
       · a body longer than maxMm (11.5) is scaled down about its own centre until that side is maxMm; a body at or under it is left as drawn (Paul: only the big ones shrink);
       · a long and narrow body (its longer side at least longRatio (1.6) times its shorter: a pencil, a ruler, a bar, a word in script) is left as drawn;
       · the ring keeps its real size, so a jump ring still goes through it: it moves with the point of the body it hangs from, and integrateRings welds it as it always did; a hanging hole
         punched inside the body keeps its size too and moves with its centre;
       · never touched: a design whose label names a size ("DISC · 14MM" is 14 mm), a letter set inside a design, a ring drawn in one group with the body, and a charm the caller names in opts.skip
         (a body touching one without a SKU: the pair layer may build both into one design, at the size drawn; neighbours that each have their own SKU are sized one by one).
     The members' geometry becomes the scaled one; the source artwork copied into a file is written under the same matrix (c.sizeXform, buildSheet), a redrawn member (a welded outline) in place.
     Returns { k, fromMm, toMm } when it scaled, else { skipped: why, fromMm }. maxMm 0 turns it off. */
  /* (SIZEOFF, Paul 14 Nov 2026: "I want the sizes to be exactly the same size as on the master Illustrator files": the standard size is OFF by default (maxMm 0): a charm is indexed at the size the master draws it. A person can still set a size in the settings.) */
  const SIZE_RULE = { maxMm: 0, longRatio: 1.6 };
  function fitCharmSize(c, opts) {
    const o = Object.assign({}, SIZE_RULE, opts || {}), maxMm = +o.maxMm, longRatio = +o.longRatio || SIZE_RULE.longRatio;
    if (!c || !c.outline || !Array.isArray(c.outline.subpaths) || !c.outline.subpaths.length) return { skipped: "no outline" };
    if (c.sizeXform) return { skipped: "already sized" };
    const polys = flatten(c.outline, 16), pts = polys.flat(); if (!pts.length) return { skipped: "no outline" };
    const b = bboxOf(pts), L = Math.max(b[2] - b[0], b[3] - b[1]), S = Math.min(b[2] - b[0], b[3] - b[1]), fromMm = +(L * MMPT).toFixed(2), out = why => ({ skipped: why, fromMm });
    if (!(maxMm > 0)) return out("off");
    if (L * MMPT <= maxMm + 0.005) return out("fits");
    if (!(S > 0) || L / S >= longRatio) return out("long and narrow");
    if (o.skip && o.skip.has && o.skip.has(c.index)) return out("touches a body without a SKU (a possible pair)");
    if (o.sized || c.skuSize) return out("its label names a size");
    if (c.inlayLetters && c.inlayLetters.length) return out("a letter is set inside it");
    if (c.outline.textLabel || [c.outline].concat(c.members || []).some(m => m && m.glyphMetrics)) return out("a letter of a font");   // (an alphabet keeps one height; its font metrics are written into its file)
    const V = vec(); if (!V) return out("no vector library");
    let hoops; try { hoops = findHoops(c, V).filter(h => h.members.every(m => c.members.includes(m))); } catch (_) { return out("its ring could not be read"); }
    // every hoop keeps its size: a ring beside the body, and a hanging hole punched inside it (EASTER_24934, SKULL_49072: a lone circle in the plate; scaled with the body it fell under the hoop size, 1.84 → 1.77 pt)
    const rings = hoops, inside = h => pointInPolys(h.cx, h.cy, polys) && nearestOnPolys(h.cx, h.cy, polys).d >= h.outer.r - 0.01;
    const ringOf = new Map(); for (const h of rings) for (const m of h.members) ringOf.set(m, h);
    if (ringOf.has(c.outline)) return out("the outline is its ring");
    const unit = m => m.parent != null ? m.parent : m.index, ringUnits = new Set([...ringOf.keys()].map(unit).filter(u => u != null));
    if (c.members.some(m => !ringOf.has(m) && ringUnits.has(unit(m)))) return out("its ring is drawn in one group with the body");
    const k = maxMm / (L * MMPT), cx = (b[0] + b[2]) / 2, cy = (b[1] + b[3]) / 2, M = [k, 0, 0, k, cx * (1 - k), cy * (1 - k)];
    const move = (m, T) => m.subpaths && m.subpaths.length ? transformSegment(m, T) : m.bbox ? Object.assign({}, m, { bbox: bboxOf([ap(T, m.bbox[0], m.bbox[1]), ap(T, m.bbox[2], m.bbox[3])]), transformed: true, original: m.original || m }) : m;
    // each ring goes where the point it hangs from goes (a hole: where its centre goes), at its own size, and is redrawn from its geometry (its source bytes are dropped: they would be scaled with the body)
    // (a hole inside the body is anchored at its nearest edge point too: moved with its centre the wall to the edge thinned, MERRY_31351 from 1.20 pt to 0.57 pt)
    const shift = new Map(); for (const h of rings) { const a = nearestOnPolys(h.cx, h.cy, polys).p || [h.cx, h.cy], a2 = ap(M, a[0], a[1]); shift.set(h, [1, 0, 0, 1, a2[0] - a[0], a2[1] - a[1]]); }
    const swapped = new Map();
    c.members = c.members.map(m => { const h = ringOf.get(m), n = h ? Object.assign(move(m, shift.get(h)), { synthetic: true }) : move(m, M); swapped.set(m, n); return n; });
    if (ringUnits.size) c.dropIndices = new Set([...(c.dropIndices || []), ...ringUnits]);
    c.outline = swapped.get(c.outline) || move(c.outline, M);
    if (Array.isArray(c.outline.parts)) c.outline.parts = c.outline.parts.map(p => swapped.get(p) || p);   // (a chained outline's parts are its scaled members now: integrateRings replaces them by them)
    if (Array.isArray(c.extras)) c.extras = c.extras.map(m => swapped.get(m) || m);
    c.bbox = c.members.reduce((a, m) => bbUnion(a, m.bbox), null) || c.outline.bbox.slice();
    if (c.centerPt) c.centerPt = ap(M, c.centerPt[0], c.centerPt[1]);
    c.sizeXform = M; c.sizedFrom = { fromMm, toMm: maxMm, k: +k.toFixed(4) };
    return { k, fromMm, toMm: maxMm };
  }
  /** One line for a run's log: what the size rule did to the charms of a sheet. results: [{ sku, r }] from fitCharmSize. null when nothing was over the size. */
  function sizeRuleNote(results, maxMm, max) {
    const list = results || [], done = list.filter(x => x.r && x.r.k), kept = list.filter(x => x.r && x.r.skipped && x.r.skipped !== "fits" && x.r.skipped !== "off" && x.r.fromMm > maxMm);
    if (!done.length && !kept.length) return null;
    const why = {}; for (const x of kept) why[x.r.skipped] = (why[x.r.skipped] || 0) + 1;
    return `${done.length} charm(s) longer than ${maxMm} mm were drawn at ${maxMm} mm (the body; the ring keeps its size)${done.length ? ": " + done.slice(0, max || 12).map(x => `${x.sku} ${x.r.fromMm.toFixed(1)}`).join(", ") + (done.length > (max || 12) ? " …" : "") : ""}`
      + (kept.length ? ` · ${kept.length} over it left as drawn (${Object.entries(why).map(([w, n]) => `${n} ${w}`).join(", ")})` : "");
  }
  /** The blue copy of each black fill the rule stamped as hatching (`hatchBlue`), as content-stream text keyed by the top-level segment it replaces: that segment's
   *  own path, painted `0 0 1 rg … f` under the matrix it was painted under, so it keeps its place in the stack and in its layer. Only a plain top-level path of
   *  this page is replaced (not one inside a Form, not a merged one, not one whose matrix is unknown): the rest stays as the master drew it. null: nothing to replace. */
  function hatchCopies(c, parsed, keep) {
    if (!c || !Array.isArray(c.members) || !parsed || !Array.isArray(parsed.segments)) return null;
    let byIndex = null, out = null; const keepSet = new Set(keep), f = v => (Math.round(v * 1000) / 1000).toString();
    for (const m of c.members) {
      const strip = !!m && !!m.hatchStrip, line = !!m && !!m.hatchLine, plain = x => line ? (x.stroke && !x.fill) : strip ? (x.stroke && !x.fill && x.closed) : (x.fill && !x.stroke);   // (a thin-strip outline is painted `S`; its blue copy is the area it edges. Black line art is painted `S` too: its blue copy is the area the line covers, lineAreaOf)
      if (!m || !m.hatchBlue || m.kind !== "path" || !plain(m) || m.synthetic || m.parent != null || m.index == null || m.parts || !keepSet.has(m.index)) continue;
      if (!byIndex) { byIndex = new Map(); for (const s of parsed.segments) if (s && s.index != null) byIndex.set(s.index, s); }
      const seg = byIndex.get(m.index), k = seg && seg.ctm;
      if (!seg || seg.kind !== "path" || !plain(seg) || seg.start !== m.start || !Array.isArray(k) || k.length < 6 || !Array.isArray(seg.subpaths)) continue;
      const det = k[0] * k[3] - k[1] * k[2]; if (!isFinite(det) || Math.abs(det) < 1e-12) continue;
      const inv = [k[3] / det, -k[1] / det, -k[2] / det, k[0] / det, (k[2] * k[5] - k[3] * k[4]) / det, (k[1] * k[4] - k[0] * k[5]) / det];   // the paths are stored in page space: undo the matrix they were written under
      let t = `q ${inv.map(v => (Math.round(v * 1e9) / 1e9).toString()).join(" ")} cm 0 0 1 rg `;
      for (const sp of line ? lineAreaOf(seg) : seg.subpaths) for (const o of sp) { if (o[0] === "m" || o[0] === "l") t += `${f(o[1][0])} ${f(o[1][1])} ${o[0]} `; else if (o[0] === "c") t += `${f(o[1][0])} ${f(o[1][1])} ${f(o[2][0])} ${f(o[2][1])} ${f(o[3][0])} ${f(o[3][1])} c `; else if (o[0] === "h") t += "h "; }
      t += (strip || line || String(seg.paintOp || "f").endsWith("*") ? "f*" : "f") + " Q";
      (out || (out = new Map())).set(m.index, t);
    }
    return out;
  }
  /** Content-stream operators for members that have no bytes in the source, in the source's own coordinates. */
  function syntheticOps(members, keyOf) {
    const f = v => (Math.round(v * 1000) / 1000).toString(); let out = "";
    for (const m of members) {
      if (!m || !m.synthetic) continue; const rgb = m.strokeRGB || [0, 0, 0], fill = m.fillRGB || [0, 0, 0];
      const lk = m.mirrored === true && keyOf && !(m.original && m.original.synthetic) ? keyOf(m.layer) : null;   // a mirrored member goes back into the layer it was drawn on (only those: a welded ring is written as before; and the mirror of a member the Left writes from its geometry stays on the piece's own layer, as the Left's does: both ears on the same footing)
      if (lk) out += `/OC ${lk} BDC `;
      out += `q ${f(rgb[0])} ${f(rgb[1])} ${f(rgb[2])} RG ${f(fill[0])} ${f(fill[1])} ${f(fill[2])} rg ${f(m.lwPt || 0.25)} w `;
      for (const sp of m.subpaths) for (const o of sp) { if (o[0] === "m" || o[0] === "l") out += `${f(o[1][0])} ${f(o[1][1])} ${o[0]} `; else if (o[0] === "c") out += `${f(o[1][0])} ${f(o[1][1])} ${f(o[2][0])} ${f(o[2][1])} ${f(o[3][0])} ${f(o[3][1])} c `; else if (o[0] === "h") out += "h "; }
      out += (m.fill ? (m.stroke ? "B" : "f") + (m.paintOp?.endsWith("*") ? "*" : "") : "S") + " Q" + (lk ? " EMC" : "") + "\n";
    }
    return out;
  }
  /* ── ART EDIT (Paul, 27 Oct 2026: "full control similar to Adobe Illustrator over each individual layer on any charm ... e.g. add a date inside a given calendar day square and update
     the month name located on top of the calendar charm"). One piece's own change to its master artwork is put over the master by charm-nest-art-edit.js (apply): its parts that are
     drawn again carry `artRedraw` (removed parts are gone from its members, changed ones carry their new geometry, new ones are added), and the group of the master they were drawn in
     is out of the copied bytes (dropIndices). buildSheet writes those parts here, after the copied bytes, in the charm's own points as the master's parts are:
       · a part the hatching rule reads as hatching (hatchBlue) is a BLUE fill, exactly as hatchCopies writes a black fill of the master (black line art: the area its line covers);
       · a traced image's part (artGrey, Design & Engrave 28 Oct 2026) is never hatchBlue: it is written below in its own grey fill, one laser layer a grey;
       · every other part is painted as it is drawn (a red line engraving, a black cut hairline);
       · each in its master layer (CUT, ENGRAVE, HATCH ...), found by name and named from this piece's own Resources (artLayerKeys), so the .ai and the DXF name it as the master does. ── */
  /** The layer keys an edited piece's form names for its redrawn parts. The master's layers are found by name in the source's resources (its page, or the forms it draws) and only READ:
   *  the keys go into this piece's own copy of its Resources (`into`), never into the shared ones, so no other piece's file changes. A layer the master does not have is not made: the
   *  part then stays on the piece's own layer. */
  function artLayerKeys(out, src) {
    const { PDFName, PDFDict } = L(), used = new Map(), byName = new Map();
    const nameOf = v => { const g = out.context.lookup(v), nm = g && g.get ? out.context.lookup(g.get(PDFName.of("Name"))) : null; return nm && nm.decodeText ? nm.decodeText() : null; };
    const find = name => {
      const seen = new Set();
      const look = (res, depth) => {
        if (!(res instanceof PDFDict) || depth > 3) return null;
        const pd = out.context.lookup(res.get(PDFName.of("Properties")));
        if (pd instanceof PDFDict) for (const [, v] of pd.entries()) if (nameOf(v) === name) return v;
        const xo = out.context.lookup(res.get(PDFName.of("XObject")));
        if (xo instanceof PDFDict) for (const [, v] of xo.entries()) { const k = String(v); if (seen.has(k)) continue; seen.add(k); const f = out.context.lookup(v), hit = f && f.dict ? look(out.context.lookup(f.dict.get(PDFName.of("Resources"))), depth + 1) : null; if (hit) return hit; }
        return null;
      };
      try { return look(out.context.lookup(src.resRef), 0); } catch (_) { return null; }
    };
    const keyOf = name => {
      if (!name) return null; name = String(name);
      if (!byName.has(name)) { const ref = find(name); if (ref) { const k = "aeL" + used.size; used.set(k, ref); byName.set(name, "/" + k); } else byName.set(name, null); }
      return byName.get(name);
    };
    const into = resRef => {
      if (!used.size) return resRef;
      const rd = out.context.lookup(resRef), own = out.context.obj({});
      if (rd instanceof PDFDict) for (const [k, v] of rd.entries()) own.set(k, v);
      const p0 = out.context.lookup(own.get(PDFName.of("Properties"))), props = out.context.obj({});
      if (p0 instanceof PDFDict) for (const [k, v] of p0.entries()) props.set(k, v);
      for (const [k, ref] of used) props.set(PDFName.of(k), ref);
      own.set(PDFName.of("Properties"), props);
      return out.context.register(own);
    };
    return { keyOf, into };
  }
  /** Content-stream operators for the parts of an edited piece that are drawn again (`artRedraw`), in the source's own coordinates. */
  function artOps(members, keyOf) {
    const f = v => (Math.round(v * 1000) / 1000).toString(); let out = "";
    const path = subs => { let t = ""; for (const sp of subs) for (const o of sp) { if (o[0] === "m" || o[0] === "l") t += `${f(o[1][0])} ${f(o[1][1])} ${o[0]} `; else if (o[0] === "c") t += `${f(o[1][0])} ${f(o[1][1])} ${f(o[2][0])} ${f(o[2][1])} ${f(o[3][0])} ${f(o[3][1])} c `; else if (o[0] === "h") t += "h "; } return t; };
    for (const m of members || []) {
      if (!m || !m.artRedraw || m.kind !== "path" || !Array.isArray(m.subpaths) || !(m.stroke || m.fill)) continue;
      const lk = keyOf ? keyOf(m.layer) : null;
      out += lk ? `/OC ${lk} BDC ` : "/BritesEditorArt BMC ";
      if (m.hatchBlue) {
        const strip = !!m.hatchStrip, line = !!m.hatchLine && m.stroke && !m.fill;
        out += "q 0 0 1 rg " + path(line ? lineAreaOf(m) : m.subpaths) + (strip || line || String(m.paintOp || "f").endsWith("*") ? "f*" : "f") + " Q";
      } else {
        const s = m.strokeRGB || [0, 0, 0], fl = m.fillRGB || [0, 0, 0], even = String(m.paintOp || "").endsWith("*");
        out += `q ${f(s[0])} ${f(s[1])} ${f(s[2])} RG ${f(fl[0])} ${f(fl[1])} ${f(fl[2])} rg ${f(m.lwPt || 0.25)} w ` + path(m.subpaths) + (m.fill ? (m.stroke ? "B" : "f") + (even ? "*" : "") : "S") + " Q";
      }
      out += " EMC\n";
    }
    return out;
  }
  root.CharmNestPDF = { scaleSource, closeNearlyClosed, markerReason, isDimensionLine, integrateRings, syntheticOps, ringLike, weldCircle, parseSource, groupCharms, customBacks, detectWorkArea, buildSilhouettes, buildSheet, buildSingleCharm, buildBackFile, verifyRendered, isPdfBytes, lex, interpret, isolate, thumbnail, drawCharm, drawFaceArt, shippedMark, isCutSilhouetteFill, cutLineOf, drawSegments, pathToCanvas,
    takeSampleText, sampleTextOf, parseSkuLabel, READER_VERSION, LETTERS_READER_VERSION, labelCharms, recomputeTopIndices, groupForTransfer, adoptGrouping, isCutLine, cutLinesOf, transformSegment, flatten, parseCMap, glyphNameToChar, SKU_PATTERN_DEFAULT, SKU_PATTERN_LEGACY, mul, ap, signature, fnv };
  // the hoop finder, for the tests and the audit (kept off the long list above so a merge there never touches it)
  root.CharmNestPDF.findHoops = findHoops; root.CharmNestPDF.circleOf = circleOf;
  // live text drawn as outlines (section 3c; kept off the long list for the same reason)
  root.CharmNestPDF.liftTextDesigns = liftTextDesigns; root.CharmNestPDF.liveTextNotes = liveTextNotes; root.CharmNestPDF.LIVE_TEXT_MIN_PT = LIVE_TEXT_MIN_PT;
  // words written on a design with its own SKU (labelCharms `onDesign`), in the words every route says them with (kept off the long list for the same reason)
  root.CharmNestPDF.onDesignNote = onDesignNote;
  // one piece's own artwork, drawn again (ART EDIT; kept off the long list for the same reason)
  root.CharmNestPDF.artOps = artOps; root.CharmNestPDF.artLayerKeys = artLayerKeys;
  // the standard charm size every indexer applies before a ring is welded (kept off the long list for the same reason)
  root.CharmNestPDF.fitCharmSize = fitCharmSize; root.CharmNestPDF.sizeRuleNote = sizeRuleNote; root.CharmNestPDF.SIZE_RULE = SIZE_RULE;
  // the loose-ink-outside-the-piece rule (section 5a″; kept off the long list for the same reason)
  root.CharmNestPDF.takeStrayInk = takeStrayInk; root.CharmNestPDF.strayInkOf = strayInkOf;
  // the black-fill rule (kept off the long list for the same reason)
  // the thin-strip hatching rule and the stamp list the worker hand-back carries (kept off the long list for the same reason)
  root.CharmNestPDF.hatchStripOf = hatchStripOf; root.CharmNestPDF.GROUPING_STAMPS = GROUPING_STAMPS;
  // BLUEBACK (Paul, 12 Nov 2026): the back's ink, the rule for the parts added to a back, and a page's content bytes (charm-nest-export.js turns an older back file's black engraving blue)
  // Compare path commands, control points and paint type, including open strokes.
  // A bounding box alone cannot distinguish a triangle from a rectangle.
  root.CharmNestPDF.samePaintedPath = (a, b, tolerance = .003) =>
    !!a.fill === !!b.fill && !!a.stroke === !!b.stroke && !!a.subpaths?.length &&
    a.subpaths.length === b.subpaths?.length && a.subpaths.every((sub,i) => {
      const other = b.subpaths[i];
      return sub.length === other.length && sub.every((op,j) => {
        const q = other[j];
        return op.length === q.length && op[0] === q[0] && op.slice(1).every(([x,y],k) =>
          Math.abs(x - q[k+1][0]) <= tolerance && Math.abs(y - q[k+1][1]) <= tolerance);
      });
    });
  // Narrow candidates by the first point before comparing controls. Consume a
  // match once, even if the same path was painted twice or the writer reordered it.
  root.CharmNestPDF.pathMatcher = paths => {
    const bins = new Map(), position = p => p.subpaths?.[0]?.[0]?.[1] || [];
    const key = (x,y) => x * 1000003 + y;
    for (const p of paths) {
      const [x,y] = position(p), k = key(Math.floor(x*10), Math.floor(y*10));
      if (!bins.has(k)) bins.set(k,new Set());
      bins.get(k).add(p);
    }
    return part => {
      const [x,y] = position(part);
      if (!Number.isFinite(x) || !Number.isFinite(y)) return false;
      for (const dx of [0, -1, 1]) for (const dy of [0, -1, 1]) {
        const bin = bins.get(key(Math.floor(x*10)+dx, Math.floor(y*10)+dy));
        if (bin) for (const p of bin) if (root.CharmNestPDF.samePaintedPath(part,p)) {
          bin.delete(p);
          return p;
        }
      }
      return false;
    };
  };
  root.CharmNestPDF.BACK_INK = BACK_INK; root.CharmNestPDF.backArtPaint = backArtPaint; root.CharmNestPDF.pageContentBytes = pageContentBytes;
  root.CharmNestPDF.classifyBlackArt = classifyBlackArt; root.CharmNestPDF.lineAreaOf = lineAreaOf; root.CharmNestPDF.openRingOf = openRingOf; root.CharmNestPDF.classifyBlackFills = classifyBlackFills; root.CharmNestPDF.engravedDiscOf = engravedDiscOf; root.CharmNestPDF.isBlackFill = isBlackFill; root.CharmNestPDF.HATCH_BLUE = HATCH_BLUE; root.CharmNestPDF.hatchCopies = hatchCopies;
})(typeof window !== "undefined" ? window : self);
