/* Production exports: original vector AI pages, exact-copy backs, millimetre DXF.
 * DXF R2004: true colour (420), indexed fallback (62), named layers and closed
 * outline polylines. Filled PDF artwork stays filled using solid HATCH entities.
 * Curves are adaptively flattened to <= 0.002 mm, never resized to fit a page.
 *
 * FRONT + BACK ENGRAVING (11 Oct 2026, plans/front-back-1011/CONTRACT.md sections 9-11). A back file is laid ABOVE the cut sheet (layer "BACK <poolId>[ Left|Right] / ...").
 * A front file (CharmNestPDF.buildBackFile({ face: "front" }), unmirrored) is put ON its charm in the sheet: compose(front, sheet, backs, fronts) reads the matrix the file
 * says it was drawn with (Info entry BritesFrontFrame), takes the charm's own placement from the cut sheet, and writes the engraving paths under that placement in the layer
 * "FRONT <poolId>[ Left|Right] / ENGRAVE" (the Right ear's mirror is already in its view: nothing is flipped here). A front file that cannot be put on its charm is NEVER laid above the
 * sheet like a back (FRONTONCHARM, 25 Nov 2026): it is left out, and the layout says so (frontLayout[].placed = false, .leftOut, .reason) for the download's warning and IMPORT.txt.
 * A sheet with no front record composes, exports and indexes exactly as it did before: every front step below is behind `fronts.length`.
 */
(function(root) {
  'use strict';
  const MM = 25.4 / 72, GAP = 10 / MM, SPACE = 3 / MM;
  const pdf = () => root.CharmNestPDF, lib = () => root.PDFLib;
  const union = (a,b) => !a ? b.slice() : [Math.min(a[0],b[0]),Math.min(a[1],b[1]),Math.max(a[2],b[2]),Math.max(a[3],b[3])];
  /* CLIPS (Paul, 11 Nov 2026: the Library's .dxf stopped on "This artwork uses a clipping mask" for every full GF sheet of the day). A sheet draws each charm under the
   * clips of its own drawing: the frame its file was written in, and the crop of a picture traced in the Charm Editor (layer IMG). The parser now says which clips are
   * in force over each path (charm-nest-pdf.js interpret: seg.clips). A path that lies inside them is exported exactly as before; a path that crosses one is cut to it,
   * as real geometry (a fill becomes the filled area that shows, a line becomes the pieces of it that show); a path wholly hidden by its clip is not exported, as it is
   * not drawn. Nothing that shows is ever dropped, and no export stops for a clip. */
  const clipCache = new WeakMap(), CLIP_TOL = 0.01;   // (pt: a point this close to a clip's edge is on it)
  function clipShape(c) {
    let k = clipCache.get(c); if (k) return k;
    const polys = (c.subpaths || []).map(s => flatten(s).points).filter(p => p.length >= 3);
    const box = polys.flat().reduce((a, p) => union(a, [p[0], p[1], p[0], p[1]]), null);
    // (one convex outline: a path whose every point is inside it is inside it; any other clip (a hole, a dent, several outlines) is checked by cutting)
    const q = polys.length === 1 ? polys[0] : null, sgn = q && q.map((a, i) => { const b = q[(i+1) % q.length], c2 = q[(i+2) % q.length]; return (b[0]-a[0])*(c2[1]-b[1]) - (b[1]-a[1])*(c2[0]-b[0]); });
    const convex = !!q && (sgn.every(v => v >= -1e-9) || sgn.every(v => v <= 1e-9));
    k = {polys, box, convex, rule: c.rule === 'evenodd' ? 'evenodd' : 'nonzero'}; clipCache.set(c, k); return k;
  }
  function inClip(k, p) {
    if (!k.box || p[0] < k.box[0] - CLIP_TOL || p[0] > k.box[2] + CLIP_TOL || p[1] < k.box[1] - CLIP_TOL || p[1] > k.box[3] + CLIP_TOL) return false;
    let w = 0, near = false;
    for (const poly of k.polys) for (let i = 0; i < poly.length; i++) {
      const a = poly[i], b = poly[(i + 1) % poly.length], cr = (b[0]-a[0])*(p[1]-a[1]) - (b[1]-a[1])*(p[0]-a[0]);
      if (a[1] <= p[1]) { if (b[1] > p[1] && cr > 0) w++; } else if (b[1] <= p[1] && cr < 0) w--;
      if (!near) { const dx = b[0]-a[0], dy = b[1]-a[1], l = dx*dx + dy*dy, t = l ? Math.max(0, Math.min(1, ((p[0]-a[0])*dx + (p[1]-a[1])*dy) / l)) : 0; near = Math.hypot(p[0]-a[0]-t*dx, p[1]-a[1]-t*dy) <= CLIP_TOL; }
    }
    return near || (k.rule === 'evenodd' ? w % 2 !== 0 : w !== 0);
  }
  const subpathPts = path => (path.subpaths || []).map(s => flatten(s));
  const boxOf = loops => loops.reduce((a, pts) => pts.reduce((b, p) => union(b, [p[0], p[1], p[0], p[1]]), a), null);
  const V = {filled: p => vector().filled(p)};
  /** The area a set of loops covers (by the nonzero rule, as Clipper returns them). */
  const loopArea = loops => vector().boolean(loops, [], 'union').reduce((s, l) => { let a = 0; const q = l.points; for (let i = 0; i < q.length; i++) { const u = q[i], v = q[(i+1) % q.length]; a += u[0]*v[1] - v[0]*u[1]; } return s + Math.abs(a) / 2 * (l.hole ? -1 : 1); }, 0);
  const toSub = (pts, closed) => [['m', pts[0]], ...pts.slice(1).map(p => ['l', p]), ...(closed ? [['h']] : [])];
  /** The pieces of open lines that lie inside a clip (Clipper's open-path intersection). */
  function clipLines(lines, k) {
    const C = root.ClipperLib || (typeof require === 'function' ? require('./vendor/clipper-6.4.2.js') : null), S = vector().SCALE;
    if (!C) throw new Error('Vector geometry library is unavailable. Refresh the page.');
    const toInt = pts => pts.map(([x, y]) => ({X: Math.round(x * S), Y: Math.round(y * S)}));
    const engine = new C.Clipper(), tree = new C.PolyTree();
    for (const l of lines) if (l.length >= 2) engine.AddPath(toInt(l), C.PolyType.ptSubject, false);
    engine.AddPaths(k.polys.map(toInt), C.PolyType.ptClip, true);
    const rule = k.rule === 'evenodd' ? C.PolyFillType.pftEvenOdd : C.PolyFillType.pftNonZero;
    if (!engine.Execute(C.ClipType.ctIntersection, tree, C.PolyFillType.pftNonZero, rule)) return [];
    return C.Clipper.OpenPathsFromPolyTree(tree).map(p => p.map(q => [q.X / S, q.Y / S])).filter(p => p.length >= 2);
  }
  function insideFrame(q, path) {
    const [a,b,,d] = q, ux=b[0]-a[0], uy=b[1]-a[1], vx=d[0]-a[0], vy=d[1]-a[1], det=ux*vy-uy*vx;
    if (!det) return false;
    for (const sub of path.subpaths || []) for (const cmd of sub) for (let i=1;i<cmd.length;i++) {
      const dx=cmd[i][0]-a[0], dy=cmd[i][1]-a[1], u=(dx*vy-dy*vx)/det, v=(dy*ux-dx*uy)/det;
      if (u < -1e-9 || u > 1+1e-9 || v < -1e-9 || v > 1+1e-9) return false;
    }
    return true;
  }
  /** One path cut to the clips over it: [] when none of it shows, [path] (unchanged) when all of it does, else the parts that show. */
  function clipPath(path, frames) {
    // A convex frame containing every control point contains the curves too.
    // The common case needs no extra path copies or polygon intersections.
    let ks;
    for (const c of frames) if (!insideFrame(c.frame, path)) (ks ||= []).push(clipShape(c));
    if (!ks && !path.clips) return [path];
    const {clips, ...plain} = path;
    if (clips) for (const c of clips) (ks ||= []).push(clipShape(c));
    if (!ks) return [plain];
    const flat = subpathPts(plain);
    const inside = flat.every(f => f.points.every(p => ks.every(k => inClip(k, p))));
    if (inside && ks.every(k => k.convex)) return [plain];
    const out = []; let same = true;
    if (plain.fill) {
      let loops = flat.map(f => f.points).filter(p => p.length >= 3), rule = /\*/.test(plain.paintOp || '') ? 'evenodd' : 'nonzero';
      for (const k of ks) { if (!loops.length) break; loops = vector().boolean(loops, k.polys, 'intersection', rule, k.rule).map(r => r.points); rule = 'nonzero'; }
      loops = loops.filter(p => p.length >= 3);
      const before = loopArea(V.filled(plain).map(l => l.points), 'nonzero'), after = loopArea(loops, 'nonzero');
      if (Math.abs(before - after) > 1e-6 * Math.max(1, before)) same = false;
      if (loops.length) out.push({...plain, stroke: false, paintOp: 'f', subpaths: loops.map(p => toSub(p, true)), closed: true, bbox: boxOf(loops), clipped: true});
    }
    if (plain.stroke) {
      let lines = flat.filter(f => f.points.length >= 2).map(f => f.closed ? f.points.concat([f.points[0]]) : f.points);
      const total = ls => ls.reduce((n, l) => n + l.slice(1).reduce((m, p, i) => m + Math.hypot(p[0]-l[i][0], p[1]-l[i][1]), 0), 0), before = total(lines);
      for (const k of ks) { if (!lines.length) break; lines = clipLines(lines, k); }
      if (Math.abs(before - total(lines)) > 1e-6 * Math.max(1, before)) same = false;
      if (lines.length) out.push({...plain, fill: false, paintOp: 'S', subpaths: lines.map(p => toSub(p, false)), closed: false, bbox: boxOf(lines), clipped: true});
    }
    return same ? [plain] : out;   // (a clip that hides none of it: the path as drawn, curves and all)
  }
  function leaves(parsed) {
    const seen = new Set(), out = [];
    // (LASERSTAR, Paul 12 Nov 2026: "the layers of the engraving, the blue hatching and the red engraving lines are not saved in the file as layers under each individual charm"): every path keeps
    //  the charm it belongs to, the sheet's top-level placed form ("4229616128  GOLD_7478  1/2"), so the DXF can put its cut, engraving and hatching on that charm's own layers
    function visit(s, parent, owner, frames) {
      if (seen.has(s)) return; seen.add(s);
      const layer = s.layer || parent || 'Artwork', own = owner ? owner : (s.kind === 'xobj' && s.layer ? s.layer : null);   // (the first NAMED form from the top: a downloaded sheet (compose) wraps the whole sheet in one unnamed form)
      if (s.kind === 'xobj' && s.children?.length) {
        const q = s.formFrame;
        const nested = q ? frames.concat([{ frame:q, rule:'nonzero', subpaths:[[['m',q[0]],['l',q[1]],['l',q[2]],['l',q[3]],['h']]] }]) : frames;
        s.children.forEach(k => visit(k,layer,own,nested));
      } else if (s.kind === 'path') {
        const p = own ? {...s, layer, charm: own} : {...s, layer};
        out.push(...clipPath(p, frames));
      }
      else if (s.kind === 'clip' || s.kind === 'noop') return;
      else if (s.kind === 'xobj' && !s.children?.length && !s.bbox) return;   // (an empty form draws nothing)
      else throw new Error(`Cannot export ${s.kind === 'xobj' ? 'a picture (raster image)' : s.kind} on ${layer} to vector DXF. Outline text and trace or remove raster artwork first.`);
    }
    parsed.segments.forEach(s => visit(s,null,null,[]));
    return out;
  }
  function productionPaths(parsed) {
    const paths=leaves(parsed),front=paths.filter(p=>!/^BACK(?: |$)|CUT OUTLINE|^SHEET(?: |$)|^ROSE SEPARATION CUT$/i.test(p.layer||'')&&!FRONT_LAYER.test(p.layer||''));
    const groups=pdf().groupCharms({...parsed,segments:front,nested:[]});
    const drop=new Set(),extra=[];
    for(const charm of groups.charms) {
      const before=charm.members.slice(),result=pdf().integrateRings(charm);
      { const owner=charm.members.map(m=>m.charm).find(Boolean); if(owner)for(const m of charm.members)if(!m.charm)m.charm=owner; }   // (LASERSTAR: a hoop welded on stays its charm's)
      for(const m of charm.members)if(pdf().isCutSilhouetteFill(charm,m))m.cutSilhouette=m===charm.outline?'outline':'twin';
      if(result.left.length)throw new Error('A hoop could not join its charm: '+result.left.join('; '));
      if(!result.welded)continue;
      before.filter(p=>!charm.members.includes(p)).forEach(p=>drop.add(p));
      extra.push(...charm.members.filter(p=>!before.includes(p)));
    }
    return paths.filter(p=>!drop.has(p)).concat(extra);
  }
  /** The placed charm a record belongs to, found in the parsed cut sheet: { form (its xobj, with the matrix the sheet draws it under), placement, scale }.
   *  `what` names the record in the messages ("Back" for a back, as it always was; "Front engraving" for a front). */
  function parentForm(front, sheet, back, what) {
    what = what || 'Back';
    const charm = (sheet.charms || []).find(c => c.poolId === back.poolId);
    const placement = (sheet.placements || []).find(p => p.id === charm?.id || p.poolId === back.poolId);
    if (!placement) throw new Error(`${what} ${back.poolId}: no matching placed front charm.`);
    const forms = front.segments.filter(s => s.kind === 'xobj');
    const layer = placement.layer || placement.layerName;
    const candidates = layer ? forms.filter(s => s.layer === layer) : [];
    const form = candidates.length === 1 ? candidates[0] : forms.length === sheet.placements.length ? forms[(placement.n || sheet.placements.indexOf(placement)+1)-1] : null;
    if (!form?.matrix) throw new Error(`${what} ${back.poolId}: cannot verify its parent scale.`);
    const [a,b,c,d] = form.matrix, sx = Math.hypot(a,b), sy = Math.hypot(c,d);
    if (!(sx > 0) || Math.abs(sx-sy) > 1e-5 || Math.abs(a*c+b*d)>1e-5) throw new Error('Nonuniform parent scaling cannot be exported safely.');
    if (placement.scale && Math.abs(placement.scale-sx)>1e-5) throw new Error('Saved placement scale disagrees with the actual front artwork.');
    return {form, placement, scale: sx};
  }
  function parentScale(front, sheet, back) { return parentForm(front, sheet, back, 'Back').scale; }
  /* ── the FRONT face ── */
  const isFront = r => !!r && r.face === 'front';
  /** Layer names of the sheet document for one piece's record: "BACK 4171_9001_1 Left / ", "FRONT 4171_9001_1 / " (the file's own layer name follows). */
  const layerPrefix = (face, poolId, side) => (face === 'front' ? 'FRONT ' : 'BACK ') + poolId + (side ? ' ' + (side === 'L' ? 'Left' : 'Right') : '') + ' / ';
  /** A layer the front engravings made in the sheet document ("FRONT <poolId>[ Left|Right] / ENGRAVE", or the reference outline of one laid above the sheet): never charm art, never a cut. */
  const FRONT_LAYER = /^FRONT \S+(?: (?:Left|Right))? \/ /;
  /** a 2D matrix inverse and product in the PDF convention (x' = a x + c y + e, y' = b x + d y + f; mul(m, k) applies m first) */
  const inv = m => {const det=m[0]*m[3]-m[1]*m[2];if(!(Math.abs(det)>1e-12))return null;return [m[3]/det,-m[1]/det,-m[2]/det,m[0]/det,(m[2]*m[5]-m[3]*m[4])/det,(m[1]*m[4]-m[0]*m[5])/det];};
  const mulM = (m, k) => [m[0]*k[0]+m[1]*k[2], m[0]*k[1]+m[1]*k[3], m[2]*k[0]+m[3]*k[2], m[2]*k[1]+m[3]*k[3], m[4]*k[0]+m[5]*k[2]+k[4], m[4]*k[1]+m[5]*k[3]+k[5]];
  const apM = (m, x, y) => [m[0]*x+m[2]*y+m[4], m[1]*x+m[3]*y+m[5]];
  /** The matrix a front file says took the charm's source points onto its page (Info entry BritesFrontFrame, written by buildBackFile), or null (a file without it is laid above the sheet). */
  function frontFrame(parsed) {
    try {
      const L = lib(), info = parsed.doc.getInfoDict(), v = info && info.get(L.PDFName.of('BritesFrontFrame'));
      const text = v && v.decodeText ? v.decodeText() : null; if (!text) return null;
      const o = JSON.parse(text);
      return o && o.face === 'front' && Array.isArray(o.matrix) && o.matrix.length === 6 && o.matrix.every(Number.isFinite) && inv(o.matrix) ? o.matrix : null;
    } catch (_) { return null; }
  }
  /** The ear a back engraving is for ("L" | "R"), from the back's own record, else from the sheet's charm of that pool id; null for any other piece (pairs, 9 Oct). */
  const sideOfBack = (sheet, b) => { const s = b.side || ((sheet.charms || []).find(c => c.poolId === b.poolId) || {}).side; return s === 'L' || s === 'R' ? s : null; };
  const groupOfBack = b => { if (b.groupKey) return String(b.groupKey); const m = /^(\d{4,20})_([^_]*)_\d{1,3}$/.exec(String(b.poolId || '')); return m ? m[1] + ':' + m[2] : ''; };
  /** The front engravings of a sheet, each on its charm or (when that cannot be done) left out and named (FRONTONCHARM: never laid above the sheet). `fronts`: records with their file bytes.
   *  A front is put on its charm only when its file says how it sits on the charm (BritesFrontFrame), the sheet gives the charm's own placement, and the engraving lands
   *  inside that charm once placed; anything less and it is left out of the download, and the entry says why (leftOut). */
  async function planFronts(front, sheet, fronts) {
    const P = pdf(), onCharm = [], above = [], entries = [];
    for (const f of fronts) {
      const parsed = await P.parseSource(f.bytes, 'Front engraving '+f.poolId), paths = leaves(parsed);
      // (the engraving is what the file's ENGRAVE layer holds; the lines of its cut reference may carry the master's own layer name, so they are told apart by NOT being on ENGRAVE)
      let ink = paths.filter(p => (p.stroke || p.fill) && /^ENGRAVE$/i.test(p.layer || ''));
      const side = sideOfBack(sheet, f);
      /* FRONTLIKEBACK (Paul, 25 Nov 2026: "there is no difference between back or front engraving"). Before that day the parts a person added to a FRONT in the Charm Editor were put in the charm's own
         drawing, so a front made only of them (artOnly) had a file with nothing on ENGRAVE and this stopped the whole download ("Front engraving contains no engraving paths": three sheets of
         22 Nov). Such a front's parts are in the sheet's drawing: there is nothing in its file to lay on, and the download goes on. A front with words and no ENGRAVE paths is still an error. */
      if (!ink.length && f.artOnly) {
        const { form } = parentForm(front, sheet, f, 'Front engraving');
        if (!leaves({segments:[form]}).some(p => p.editorArt && p.kind === 'path' && (p.fill || p.stroke) && p.subpaths?.length && !/^CUT/i.test(p.layer || '')))
          throw new Error('Front engraving contains no engraving paths on this charm. Rebuild the engraving before exporting.');
        entries.push({poolId:f.poolId, face:'front', ...(side?{side,groupKey:groupOfBack(f)}:{}), placed:true, inDrawing:true, reason:'its Charm Editor parts are in the sheet drawing (approved before 25 Nov 2026)', parentSheetId:sheet.id || sheet.sheetId}); continue; }
      if (!ink.length) throw new Error('Front engraving contains no engraving paths.');
      const parent = parentForm(front, sheet, f, 'Front engraving');
      const entry = {poolId:f.poolId, face:'front', ...(side?{side,groupKey:groupOfBack(f)}:{}), scale:parent.scale, parentSheetId:sheet.id || sheet.sheetId};
      entries.push(entry);
      const frame = frontFrame(parsed), back = frame && inv(frame);
      let why = frame ? null : 'its file does not say how it sits on its charm', X = null, box = null;
      if (!why) {
        X = mulM(back, parent.form.matrix);
        for (const p of ink) for (const sub of p.subpaths || []) for (const o of sub) for (let i = 1; i < o.length; i++) {
          const q = apM(X, o[i][0], o[i][1]); box = union(box, [q[0], q[1], q[0], q[1]]);
        }
        const fb = parent.form.bbox, tol = 2;
        if (!box || !fb || box[0] < fb[0]-tol || box[1] < fb[1]-tol || box[2] > fb[2]+tol || box[3] > fb[3]+tol) why = 'its engraving does not fall on its charm once placed';
      }
      if (!why) {
        /* FRONTLIKEBACK: a front file written since 25 Nov 2026 carries the Charm Editor's parts with its words. On a sheet drawn before that day the same parts are in the charm's own drawing too:
           a part of the file drawn exactly where the sheet already draws one on this charm is left out, so the laser engraves it once. Words are never in a sheet's drawing, so they always stay. */
        const drawn = leaves({segments:[parent.form]}).filter(k => k && k.kind === 'path' && Array.isArray(k.bbox) && !/^CUT$|CUT OUTLINE|^SHEET(?: |$)/i.test(k.layer || ''));
        if (drawn.length) {
          const take = P.pathMatcher(drawn), kept = ink.filter(p => {
            const placed = { ...p, subpaths:p.subpaths.map(sub => sub.map(([op,...points]) => [op,...points.map(([x,y]) => apM(X,x,y))])) };
            return !take(placed);
          });
          if (kept.length < ink.length) { entry.inDrawing = ink.length - kept.length; ink = kept; }
        }
      }
      /* FRONTONCHARM (Paul, 25 Nov 2026: "Make sure that front engravings do not end up as a charm on top of the sheet like back engravings do ... all front engravings do not go to the top of the
         sheet because they're already engraved on the front"). A front is engraved ON its charm in the cut sheet, never laid above the sheet as a back is. One that cannot be put on its charm (its
         file does not say how it sits, or it would fall off the charm) is left out of the download, and the download names it with the reason (export-ui), never in silence. */
      if (why) { entry.placed = false; entry.leftOut = true; entry.reason = why; }
      else { entry.placed = true; entry.layer = layerPrefix('front', f.poolId, side) + 'ENGRAVE'; entry.boundsPt = box; onCharm.push({rec:f, ink, X, entry}); }
    }
    return {onCharm, above, entries};
  }
  /** Write one front's engraving paths into the sheet page under its charm's placement, in a layer of its own. */
  function writeFront(out, page, item, tag) {
    const L = lib(), res = page.node.Resources();
    const ref = out.context.register(out.context.obj({Type:'OCG',Name:L.PDFString.of(item.entry.layer)}));
    let props = res.lookup(L.PDFName.of('Properties'));
    if (!(props instanceof L.PDFDict)) { props = out.context.obj({}); res.set(L.PDFName.of('Properties'), props); }
    props.set(L.PDFName.of(tag), ref);
    page.pushOperators(L.PDFOperator.of('BDC',[L.PDFName.of('OC'),L.PDFName.of(tag)]), L.pushGraphicsState(), L.concatTransformationMatrix(...item.X));
    for (const p of item.ink) {
      const ops = [], even = /\*/.test(p.paintOp || '');
      for (const sub of p.subpaths || []) for (const o of sub) {
        if (o[0] === 'm') ops.push(L.moveTo(o[1][0], o[1][1]));
        else if (o[0] === 'l') ops.push(L.lineTo(o[1][0], o[1][1]));
        else if (o[0] === 'c') ops.push(L.appendBezierCurve(o[1][0], o[1][1], o[2][0], o[2][1], o[3][0], o[3][1]));
        else if (o[0] === 'h') ops.push(L.closePath());
        else throw new Error('Front engraving uses a path operator the export cannot place.');
      }
      if (!ops.length) continue;
      const fillRGB = p.fillRGB || [0,0,0], strokeRGB = p.strokeRGB || [0,0,0];
      if (p.fill) page.pushOperators(L.setFillingRgbColor(fillRGB[0], fillRGB[1], fillRGB[2]));
      if (p.stroke) page.pushOperators(L.setStrokingRgbColor(strokeRGB[0], strokeRGB[1], strokeRGB[2]), L.setLineWidth(p.lwPt || 0.5));
      page.pushOperators(...ops, L.PDFOperator.of(p.fill && p.stroke ? (even ? 'B*' : 'B') : p.fill ? (even ? 'f*' : 'f') : 'S'));
    }
    page.pushOperators(L.popGraphicsState(), L.PDFOperator.of('EMC',[]));
  }
  /* BLUEBACK (Paul, 12 Nov 2026: "All back engraving ... needs to be blue ... It must be saved on all the sheets as blue hatching when downloading DXF or AI files"). A back file written
   * since that day engraves in the hatching blue (charm-nest-pdf.js buildBackFile, BACK_INK). One written before engraves its words, and the parts added to its back, in black. So a back laid on a
   * sheet is made blue here, whenever it was written: inside its ENGRAVE layer's marked content (the builder's own `/OC /ocEngrave BDC ... EMC`), the black it set (`0 0 0 rg`, `0 0 0 RG`) becomes
   * `0 0 1`. A traced image's grey and a colour a person chose are other numbers and stay; the cut reference is not touched; a file that is blue already is laid on as it is. */
  const ENGRAVE_RUN = /(\/OC\s*\/ocEngrave\s+BDC)([\s\S]*?)(\sEMC\b)/g;
  function blueEngraving(text) {
    return text.replace(ENGRAVE_RUN, (all, open, body, close) => open + body.replace(/(^|\s)0(?:\.0+)?\s+0(?:\.0+)?\s+0(?:\.0+)?\s+(rg|RG)(?=\s)/g, (m, pre, op) => pre + '0 0 1 ' + op) + close);
  }
  function blueBack(out, page) {
    const L = lib(), P = pdf(); if (!P || !P.pageContentBytes) return false;
    const bytes = P.pageContentBytes(out, page); let text = '';
    for (let i = 0; i < bytes.length; i += 8192) text += String.fromCharCode.apply(null, bytes.subarray(i, i + 8192));
    const blue = blueEngraving(text); if (blue === text) return false;
    const b = new Uint8Array(blue.length); for (let i = 0; i < blue.length; i++) b[i] = blue.charCodeAt(i) & 255;
    page.node.set(L.PDFName.of('Contents'), out.context.register(out.context.flateStream(b)));
    return true;
  }
  async function compose(frontBytes, sheet, backs, fronts) {
    const P = pdf(), L = lib();
    fronts = fronts || [];
    const front = await P.parseSource(frontBytes, 'Front sheet');
    const plan = fronts.length ? await planFronts(front, sheet, fronts) : null;
    const inputs = [], layout = []; let x = SPACE, y = front.pageH + GAP, rowH = 0;
    // the backs are laid in rows above the cut sheet (FRONTONCHARM: a front never is: it is on its charm, or left out and named)
    const laid = backs.map(b => ({b})).concat(plan ? plan.above.map(a => ({b:a.rec, parsed:a.parsed, scale:a.scale, entry:a.entry})) : []);   // (plan.above is always empty)
    for (const it of laid) {
      const b = it.b, isF = !!it.entry, what = isF ? 'Front' : 'Back';
      const parsed = it.parsed || await P.parseSource(b.bytes, 'Back '+b.poolId), paths = leaves(parsed);
      if (!paths.some(p => (p.fill || p.stroke) && /^ENGRAVE$/i.test(p.layer || '')))
        throw new Error(what+' engraving contains no engraving paths. Rebuild the engraving before exporting.');
      const bounds = paths.reduce((a,s)=>union(a,s.bbox),null);
      if (!bounds) throw new Error(what+' engraving contains no vector paths.');
      const scale = isF ? it.scale : parentScale(front,sheet,b);
      const w = (bounds[2]-bounds[0])*scale, h = (bounds[3]-bounds[1])*scale;
      if (w > front.pageW+1e-5) throw new Error(what+' engraving is wider than its sheet; export would require resizing.');
      if (x>SPACE && x+w > front.pageW-SPACE) {x=SPACE;y+=rowH+SPACE;rowH=0;}
      if (x===SPACE && x+w > front.pageW) x=Math.max(0,(front.pageW-w)/2);
      const tx=x-bounds[0]*scale, ty=y-bounds[1]*scale;
      inputs.push({parsed, scale, x:tx, y:ty, back:b, face:isF?'front':'back'});
      const side=sideOfBack(sheet,b);
      if (isF) it.entry.boundsPt=[x,y,x+w,y+h];
      else layout.push({poolId:b.poolId, ...(side?{side,groupKey:groupOfBack(b)}:{}), scale, boundsPt:[x,y,x+w,y+h], parentSheetId:sheet.id || sheet.sheetId});
      x+=w+SPACE;rowH=Math.max(rowH,h);
    }
    const out = await L.PDFDocument.create();
    const page = out.addPage([front.pageW,inputs.length ? y+rowH+SPACE : front.pageH]);
    out.setTitle(sheet.fileBase || 'Charm production sheet');out.setProducer('Brites Manager');
    async function place(parsed, x, y, scale, prefix, back) {
      const [copy] = await out.copyPages(parsed.doc,[0]);
      if (back) blueBack(out, copy);   // (BLUEBACK: a back's engraving is the hatching blue on every sheet, an older back file's too)
      // copyPages preserves the page's OCG resource references. Register those
      // same references in the output catalogue so Illustrator retains layers.
      if (prefix) {
        const resources=copy.node.Resources();
        const seen=new Set();
        function walk(obj) {
          if (obj instanceof L.PDFRef) {if(seen.has(obj.toString()))return;seen.add(obj.toString());obj=out.context.lookup(obj);}
          if (obj instanceof L.PDFDict) {
            if(obj.get(L.PDFName.of('Type'))?.toString()==='/OCG') {
              const old=obj.get(L.PDFName.of('Name'));
              obj.set(L.PDFName.of('Name'),L.PDFString.of(prefix+(old?.decodeText?.() || 'Artwork')));
            }
            obj.entries().forEach(([,v])=>walk(v));
          } else if(obj instanceof L.PDFArray) obj.asArray().forEach(walk);
          else if(obj?.dict) walk(obj.dict);
        }
        walk(resources);
      }
      const embedded=await out.embedPage(copy);
      page.drawPage(embedded,{x,y,width:parsed.pageW*scale,height:parsed.pageH*scale});
    }
    await place(front,0,0,1,'');
    // front engravings ON their charm, in the layer "FRONT <poolId>[ Left|Right] / ENGRAVE", over the cut sheet (they are engraved in the cut run)
    if (plan) plan.onCharm.forEach((item,i) => { if (item.ink.length) writeFront(out, page, item, 'ocFront'+i); });   // (FRONTLIKEBACK: a front whose every part the sheet already draws adds no layer)
    // (a back for one ear of a mismatched pair says so on its layer: "BACK 4171450075_9001_1 Left / ...")
    for(const item of inputs){const side=sideOfBack(sheet,item.back);await place(item.parsed,item.x,item.y,item.scale,layerPrefix(item.face,item.back.poolId,side),item.face!=='front');}
    // History never enters production artwork. Only this layout's new contour
    // is cut, at 1:1 scale, on its own named laser layer.
    const rosePlan=sheet.rosePlanJson ? JSON.parse(sheet.rosePlanJson) : sheet.rosePlan;
    // (a sheet of a metal with a green line, Rose Gold, 10K or 14K, that holds a physical sheet has its separation contour in the file: its layer keeps the name the laser's template knows)
    const cutR=root.CharmNestRose;
    // (DLALWAYS, Paul 12 Nov 2026: "download should always be allowed even on partial incomplete sheets": a sheet whose separation contour is not prepared yet is downloaded without it, and says so)
    const contourMissing=(sheet.metal==='rose'||(cutR&&cutR.cuts(sheet.metal))) && sheet.roseStockId && !rosePlan ? ((cutR&&cutR.cutWord&&cutR.cutWord(sheet.metal))||'Rose Gold') : '';
    if(rosePlan){
      root.CharmNestRose.validate(rosePlan.profile,front.pageW,front.pageH);
      const ref=out.context.register(out.context.obj({Type:'OCG',Name:L.PDFString.of('ROSE SEPARATION CUT')}));
      const resources=page.node.Resources(),known=resources.lookup(L.PDFName.of('Properties'));   // (a sheet with front engravings on its charms already has its layer list here)
      if(known instanceof L.PDFDict)known.set(L.PDFName.of('RoseCut'),ref);else resources.set(L.PDFName.of('Properties'),out.context.obj({RoseCut:ref}));
      page.pushOperators(L.PDFOperator.of('BDC',[L.PDFName.of('OC'),L.PDFName.of('RoseCut')]),L.pushGraphicsState(),L.setStrokingRgbColor(0,.54,.45),L.setLineWidth(.1));
      for(const path of rosePlan.lines){
        page.pushOperators(...path.map(([x,y],i)=>i?L.lineTo(x,front.pageH-y):L.moveTo(x,front.pageH-y)),L.stroke());
      }
      page.pushOperators(L.popGraphicsState(),L.PDFOperator.of('EMC',[]));
    }
    const refs=out.context.enumerateIndirectObjects().filter(([,o])=>o instanceof L.PDFDict && o.get(L.PDFName.of('Type'))?.toString()==='/OCG').map(([r])=>r);
    if(refs.length) out.catalog.set(L.PDFName.of('OCProperties'),out.context.obj({OCGs:refs,D:{Order:refs,ON:refs}}));
    const ai=await out.save({useObjectStreams:false});
    return {ai,layout,...(plan?{frontLayout:plan.entries}:{}),...(contourMissing?{contourMissing}:{}),widthPt:front.pageW,heightPt:page.getHeight(),cutHeightPt:front.pageH};
  }
  const vector = () => root.CharmNestVector || (typeof require==='function' ? require('./charm-nest-vector.js') : null);
  const flatten = (...args) => vector().flatten(...args);
  // Empty R2004 drawing scaffold generated with ezdxf 1.4.4: standard tables,
  // blocks, layouts and dictionaries with their original ownership handles.
  // Dynamic handles start at 0x1000, above every reserved scaffold handle.
  const DXF_SCAFFOLD = "0\r\nSECTION\r\n2\r\nHEADER\r\n9\r\n$ACADVER\r\n1\r\nAC1018\r\n9\r\n$ACADMAINTVER\r\n70\r\n0\r\n9\r\n$DWGCODEPAGE\r\n3\r\nANSI_1252\r\n9\r\n$INSBASE\r\n10\r\n0.0\r\n20\r\n0.0\r\n30\r\n0.0\r\n9\r\n$EXTMIN\r\n10\r\n{{MINX}}\r\n20\r\n{{MINY}}\r\n30\r\n0\r\n9\r\n$EXTMAX\r\n10\r\n{{MAXX}}\r\n20\r\n{{MAXY}}\r\n30\r\n0\r\n9\r\n$LIMMIN\r\n10\r\n0.0\r\n20\r\n0.0\r\n9\r\n$LIMMAX\r\n10\r\n420.0\r\n20\r\n297.0\r\n9\r\n$ORTHOMODE\r\n70\r\n0\r\n9\r\n$REGENMODE\r\n70\r\n1\r\n9\r\n$FILLMODE\r\n70\r\n1\r\n9\r\n$LTSCALE\r\n40\r\n1.0\r\n9\r\n$CLAYER\r\n8\r\n0\r\n9\r\n$CELTYPE\r\n6\r\nByLayer\r\n9\r\n$CECOLOR\r\n62\r\n256\r\n9\r\n$LUNITS\r\n70\r\n2\r\n9\r\n$LUPREC\r\n70\r\n4\r\n9\r\n$HANDSEED\r\n5\r\n{{HANDSEED}}\r\n9\r\n$TILEMODE\r\n70\r\n1\r\n9\r\n$MEASUREMENT\r\n70\r\n1\r\n9\r\n$INSUNITS\r\n70\r\n4\r\n9\r\n$LWDISPLAY\r\n290\r\n1\r\n9\r\n$PSTYLEMODE\r\n290\r\n1\r\n0\r\nENDSEC\r\n0\r\nSECTION\r\n2\r\nCLASSES\r\n0\r\nCLASS\r\n1\r\nACDBDICTIONARYWDFLT\r\n2\r\nAcDbDictionaryWithDefault\r\n3\r\nObjectDBX Classes\r\n90\r\n0\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nSUN\r\n2\r\nAcDbSun\r\n3\r\nSCENEOE\r\n90\r\n1153\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nVISUALSTYLE\r\n2\r\nAcDbVisualStyle\r\n3\r\nObjectDBX Classes\r\n90\r\n4095\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nMATERIAL\r\n2\r\nAcDbMaterial\r\n3\r\nObjectDBX Classes\r\n90\r\n1153\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nSCALE\r\n2\r\nAcDbScale\r\n3\r\nObjectDBX Classes\r\n90\r\n1153\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nTABLESTYLE\r\n2\r\nAcDbTableStyle\r\n3\r\nObjectDBX Classes\r\n90\r\n4095\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nMLEADERSTYLE\r\n2\r\nAcDbMLeaderStyle\r\n3\r\nACDB_MLEADERSTYLE_CLASS\r\n90\r\n4095\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nDICTIONARYVAR\r\n2\r\nAcDbDictionaryVar\r\n3\r\nObjectDBX Classes\r\n90\r\n0\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nCELLSTYLEMAP\r\n2\r\nAcDbCellStyleMap\r\n3\r\nObjectDBX Classes\r\n90\r\n1152\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nMENTALRAYRENDERSETTINGS\r\n2\r\nAcDbMentalRayRenderSettings\r\n3\r\nSCENEOE\r\n90\r\n1024\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nACDBDETAILVIEWSTYLE\r\n2\r\nAcDbDetailViewStyle\r\n3\r\nObjectDBX Classes\r\n90\r\n1025\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nACDBSECTIONVIEWSTYLE\r\n2\r\nAcDbSectionViewStyle\r\n3\r\nObjectDBX Classes\r\n90\r\n1025\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nRASTERVARIABLES\r\n2\r\nAcDbRasterVariables\r\n3\r\nISM\r\n90\r\n0\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nLAYOUT\r\n2\r\nAcDbLayout\r\n3\r\nObjectDBX Classes\r\n90\r\n0\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nCLASS\r\n1\r\nACDBPLACEHOLDER\r\n2\r\nAcDbPlaceHolder\r\n3\r\nObjectDBX Classes\r\n90\r\n0\r\n91\r\n0\r\n280\r\n0\r\n281\r\n0\r\n0\r\nENDSEC\r\n0\r\nSECTION\r\n2\r\nTABLES\r\n0\r\nTABLE\r\n2\r\nVPORT\r\n5\r\n8\r\n330\r\n0\r\n100\r\nAcDbSymbolTable\r\n70\r\n1\r\n0\r\nVPORT\r\n5\r\n23\r\n330\r\n8\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbViewportTableRecord\r\n2\r\n*Active\r\n70\r\n0\r\n10\r\n0.0\r\n20\r\n0.0\r\n11\r\n1.0\r\n21\r\n1.0\r\n12\r\n{{CENTERX}}\r\n22\r\n{{CENTERY}}\r\n13\r\n0.0\r\n23\r\n0.0\r\n14\r\n0.5\r\n24\r\n0.5\r\n15\r\n0.5\r\n25\r\n0.5\r\n16\r\n0.0\r\n26\r\n0.0\r\n36\r\n1.0\r\n17\r\n0.0\r\n27\r\n0.0\r\n37\r\n0.0\r\n40\r\n{{VIEWHEIGHT}}\r\n41\r\n{{ASPECT}}\r\n42\r\n50.0\r\n43\r\n0.0\r\n44\r\n0.0\r\n50\r\n0.0\r\n51\r\n0.0\r\n71\r\n0\r\n72\r\n1000\r\n73\r\n1\r\n74\r\n3\r\n75\r\n0\r\n76\r\n0\r\n77\r\n0\r\n78\r\n0\r\n281\r\n0\r\n65\r\n0\r\n146\r\n0.0\r\n0\r\nENDTAB\r\n0\r\nTABLE\r\n2\r\nLTYPE\r\n5\r\n2\r\n330\r\n0\r\n100\r\nAcDbSymbolTable\r\n70\r\n3\r\n0\r\nLTYPE\r\n5\r\n24\r\n330\r\n2\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbLinetypeTableRecord\r\n2\r\nByBlock\r\n70\r\n0\r\n3\r\n\r\n72\r\n65\r\n73\r\n0\r\n40\r\n0.0\r\n0\r\nLTYPE\r\n5\r\n25\r\n330\r\n2\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbLinetypeTableRecord\r\n2\r\nByLayer\r\n70\r\n0\r\n3\r\n\r\n72\r\n65\r\n73\r\n0\r\n40\r\n0.0\r\n0\r\nLTYPE\r\n5\r\n26\r\n330\r\n2\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbLinetypeTableRecord\r\n2\r\nContinuous\r\n70\r\n0\r\n3\r\n\r\n72\r\n65\r\n73\r\n0\r\n40\r\n0.0\r\n0\r\nENDTAB\r\n0\r\nTABLE\r\n2\r\nLAYER\r\n5\r\n1\r\n330\r\n0\r\n100\r\nAcDbSymbolTable\r\n70\r\n{{LAYER_COUNT}}\r\n0\r\nLAYER\r\n5\r\n27\r\n330\r\n1\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbLayerTableRecord\r\n2\r\n0\r\n70\r\n0\r\n62\r\n7\r\n6\r\nContinuous\r\n370\r\n-3\r\n390\r\n13\r\n0\r\nLAYER\r\n5\r\n28\r\n330\r\n1\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbLayerTableRecord\r\n2\r\nDefpoints\r\n70\r\n0\r\n62\r\n7\r\n6\r\nContinuous\r\n290\r\n0\r\n370\r\n-3\r\n390\r\n13\r\n{{LAYERS}}0\r\nENDTAB\r\n0\r\nTABLE\r\n2\r\nSTYLE\r\n5\r\n5\r\n330\r\n0\r\n100\r\nAcDbSymbolTable\r\n70\r\n1\r\n0\r\nSTYLE\r\n5\r\n29\r\n330\r\n5\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbTextStyleTableRecord\r\n2\r\nStandard\r\n70\r\n0\r\n40\r\n0.0\r\n41\r\n1.0\r\n50\r\n0.0\r\n71\r\n0\r\n42\r\n2.5\r\n3\r\ntxt\r\n4\r\n\r\n0\r\nENDTAB\r\n0\r\nTABLE\r\n2\r\nVIEW\r\n5\r\n7\r\n330\r\n0\r\n100\r\nAcDbSymbolTable\r\n70\r\n0\r\n0\r\nENDTAB\r\n0\r\nTABLE\r\n2\r\nUCS\r\n5\r\n6\r\n330\r\n0\r\n100\r\nAcDbSymbolTable\r\n70\r\n0\r\n0\r\nENDTAB\r\n0\r\nTABLE\r\n2\r\nAPPID\r\n5\r\n3\r\n330\r\n0\r\n100\r\nAcDbSymbolTable\r\n70\r\n4\r\n0\r\nAPPID\r\n5\r\n2A\r\n330\r\n3\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbRegAppTableRecord\r\n2\r\nACAD\r\n70\r\n0\r\n0\r\nAPPID\r\n5\r\n2F\r\n330\r\n3\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbRegAppTableRecord\r\n2\r\nBRITES\r\n70\r\n0\r\n0\r\nAPPID\r\n5\r\n32\r\n330\r\n3\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbRegAppTableRecord\r\n2\r\nHATCHBACKGROUNDCOLOR\r\n70\r\n0\r\n0\r\nAPPID\r\n5\r\n33\r\n330\r\n3\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbRegAppTableRecord\r\n2\r\nEZDXF\r\n70\r\n0\r\n0\r\nENDTAB\r\n0\r\nTABLE\r\n2\r\nDIMSTYLE\r\n5\r\n4\r\n330\r\n0\r\n100\r\nAcDbSymbolTable\r\n70\r\n1\r\n100\r\nAcDbDimStyleTable\r\n0\r\nDIMSTYLE\r\n105\r\n2B\r\n330\r\n4\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbDimStyleTableRecord\r\n2\r\nStandard\r\n70\r\n0\r\n3\r\n\r\n4\r\n\r\n40\r\n1.0\r\n41\r\n2.5\r\n42\r\n0.625\r\n43\r\n3.75\r\n44\r\n1.25\r\n45\r\n0.0\r\n46\r\n0.0\r\n47\r\n0.0\r\n48\r\n0.0\r\n140\r\n2.5\r\n141\r\n2.5\r\n142\r\n0.0\r\n143\r\n0.03937007874\r\n144\r\n1.0\r\n145\r\n0.0\r\n146\r\n1.0\r\n147\r\n0.625\r\n148\r\n0.0\r\n71\r\n0\r\n72\r\n0\r\n73\r\n0\r\n74\r\n0\r\n75\r\n0\r\n76\r\n0\r\n77\r\n1\r\n78\r\n8\r\n79\r\n3\r\n170\r\n0\r\n171\r\n3\r\n172\r\n1\r\n173\r\n0\r\n174\r\n0\r\n175\r\n0\r\n176\r\n0\r\n177\r\n0\r\n178\r\n0\r\n179\r\n2\r\n271\r\n2\r\n272\r\n2\r\n273\r\n2\r\n274\r\n3\r\n275\r\n0\r\n276\r\n0\r\n277\r\n2\r\n278\r\n44\r\n279\r\n0\r\n280\r\n0\r\n281\r\n0\r\n282\r\n0\r\n283\r\n0\r\n284\r\n8\r\n285\r\n0\r\n286\r\n0\r\n288\r\n0\r\n289\r\n3\r\n371\r\n-2\r\n372\r\n-2\r\n0\r\nENDTAB\r\n0\r\nTABLE\r\n2\r\nBLOCK_RECORD\r\n5\r\n9\r\n330\r\n0\r\n100\r\nAcDbSymbolTable\r\n70\r\n2\r\n0\r\nBLOCK_RECORD\r\n5\r\n17\r\n330\r\n9\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbBlockTableRecord\r\n2\r\n*Model_Space\r\n340\r\n1A\r\n0\r\nBLOCK_RECORD\r\n5\r\n1B\r\n330\r\n9\r\n100\r\nAcDbSymbolTableRecord\r\n100\r\nAcDbBlockTableRecord\r\n2\r\n*Paper_Space\r\n340\r\n1E\r\n{{BLOCK_RECORDS}}0\r\nENDTAB\r\n0\r\nENDSEC\r\n0\r\nSECTION\r\n2\r\nBLOCKS\r\n0\r\nBLOCK\r\n5\r\n18\r\n330\r\n17\r\n100\r\nAcDbEntity\r\n8\r\n0\r\n100\r\nAcDbBlockBegin\r\n2\r\n*Model_Space\r\n70\r\n0\r\n10\r\n0.0\r\n20\r\n0.0\r\n30\r\n0.0\r\n3\r\n*Model_Space\r\n1\r\n\r\n0\r\nENDBLK\r\n5\r\n19\r\n330\r\n17\r\n100\r\nAcDbEntity\r\n8\r\n0\r\n100\r\nAcDbBlockEnd\r\n0\r\nBLOCK\r\n5\r\n1C\r\n330\r\n1B\r\n100\r\nAcDbEntity\r\n8\r\n0\r\n100\r\nAcDbBlockBegin\r\n2\r\n*Paper_Space\r\n70\r\n0\r\n10\r\n0.0\r\n20\r\n0.0\r\n30\r\n0.0\r\n3\r\n*Paper_Space\r\n1\r\n\r\n0\r\nENDBLK\r\n5\r\n1D\r\n330\r\n1B\r\n100\r\nAcDbEntity\r\n8\r\n0\r\n100\r\nAcDbBlockEnd\r\n{{BLOCKS}}0\r\nENDSEC\r\n0\r\nSECTION\r\n2\r\nENTITIES\r\n{{ENTITIES}}0\r\nENDSEC\r\n0\r\nSECTION\r\n2\r\nOBJECTS\r\n0\r\nDICTIONARY\r\n5\r\nA\r\n330\r\n0\r\n100\r\nAcDbDictionary\r\n281\r\n1\r\n3\r\nACAD_COLOR\r\n350\r\nB\r\n3\r\nACAD_GROUP\r\n350\r\nC\r\n3\r\nACAD_LAYOUT\r\n350\r\nD\r\n3\r\nACAD_MATERIAL\r\n350\r\nE\r\n3\r\nACAD_MLEADERSTYLE\r\n350\r\nF\r\n3\r\nACAD_MLINESTYLE\r\n350\r\n10\r\n3\r\nACAD_PLOTSETTINGS\r\n350\r\n11\r\n3\r\nACAD_PLOTSTYLENAME\r\n350\r\n12\r\n3\r\nACAD_SCALELIST\r\n350\r\n14\r\n3\r\nACAD_TABLESTYLE\r\n350\r\n15\r\n3\r\nACAD_VISUALSTYLE\r\n350\r\n16\r\n3\r\nEZDXF_META\r\n350\r\n2D\r\n0\r\nDICTIONARY\r\n5\r\nB\r\n330\r\nA\r\n100\r\nAcDbDictionary\r\n281\r\n1\r\n0\r\nDICTIONARY\r\n5\r\nC\r\n330\r\nA\r\n100\r\nAcDbDictionary\r\n281\r\n1\r\n0\r\nDICTIONARY\r\n5\r\nD\r\n330\r\nA\r\n100\r\nAcDbDictionary\r\n281\r\n1\r\n3\r\nModel\r\n350\r\n1A\r\n3\r\nLayout1\r\n350\r\n1E\r\n0\r\nDICTIONARY\r\n5\r\nE\r\n330\r\nA\r\n100\r\nAcDbDictionary\r\n281\r\n1\r\n3\r\nByBlock\r\n350\r\n1F\r\n3\r\nByLayer\r\n350\r\n20\r\n3\r\nGlobal\r\n350\r\n21\r\n0\r\nDICTIONARY\r\n5\r\nF\r\n330\r\nA\r\n100\r\nAcDbDictionary\r\n281\r\n1\r\n3\r\nStandard\r\n350\r\n2C\r\n0\r\nDICTIONARY\r\n5\r\n10\r\n330\r\nA\r\n100\r\nAcDbDictionary\r\n281\r\n1\r\n3\r\nStandard\r\n350\r\n22\r\n0\r\nDICTIONARY\r\n5\r\n11\r\n330\r\nA\r\n100\r\nAcDbDictionary\r\n281\r\n1\r\n0\r\nACDBDICTIONARYWDFLT\r\n5\r\n12\r\n330\r\nA\r\n100\r\nAcDbDictionary\r\n281\r\n1\r\n3\r\nNormal\r\n350\r\n13\r\n100\r\nAcDbDictionaryWithDefault\r\n340\r\n13\r\n0\r\nACDBPLACEHOLDER\r\n5\r\n13\r\n330\r\n12\r\n0\r\nDICTIONARY\r\n5\r\n14\r\n330\r\nA\r\n100\r\nAcDbDictionary\r\n281\r\n1\r\n0\r\nDICTIONARY\r\n5\r\n15\r\n330\r\nA\r\n100\r\nAcDbDictionary\r\n281\r\n1\r\n0\r\nDICTIONARY\r\n5\r\n16\r\n330\r\nA\r\n100\r\nAcDbDictionary\r\n281\r\n1\r\n0\r\nLAYOUT\r\n5\r\n1A\r\n330\r\nD\r\n100\r\nAcDbPlotSettings\r\n1\r\n\r\n4\r\nA3\r\n6\r\n\r\n40\r\n7.5\r\n41\r\n20.0\r\n42\r\n7.5\r\n43\r\n20.0\r\n44\r\n420.0\r\n45\r\n297.0\r\n46\r\n0.0\r\n47\r\n0.0\r\n48\r\n0.0\r\n49\r\n0.0\r\n140\r\n0.0\r\n141\r\n0.0\r\n142\r\n1.0\r\n143\r\n1.0\r\n70\r\n1024\r\n72\r\n1\r\n73\r\n0\r\n74\r\n5\r\n7\r\n\r\n75\r\n16\r\n76\r\n0\r\n77\r\n2\r\n78\r\n300\r\n147\r\n1.0\r\n148\r\n0.0\r\n149\r\n0.0\r\n100\r\nAcDbLayout\r\n1\r\nModel\r\n70\r\n1\r\n71\r\n0\r\n10\r\n0.0\r\n20\r\n0.0\r\n11\r\n420.0\r\n21\r\n297.0\r\n12\r\n0.0\r\n22\r\n0.0\r\n32\r\n0.0\r\n14\r\n{{MINX}}\r\n24\r\n{{MINY}}\r\n34\r\n0\r\n15\r\n{{MAXX}}\r\n25\r\n{{MAXY}}\r\n35\r\n0\r\n146\r\n0.0\r\n13\r\n0.0\r\n23\r\n0.0\r\n33\r\n0.0\r\n16\r\n1.0\r\n26\r\n0.0\r\n36\r\n0.0\r\n17\r\n0.0\r\n27\r\n1.0\r\n37\r\n0.0\r\n76\r\n1\r\n330\r\n17\r\n0\r\nLAYOUT\r\n5\r\n1E\r\n330\r\nD\r\n100\r\nAcDbPlotSettings\r\n1\r\n\r\n4\r\nA3\r\n6\r\n\r\n40\r\n7.5\r\n41\r\n20.0\r\n42\r\n7.5\r\n43\r\n20.0\r\n44\r\n420.0\r\n45\r\n297.0\r\n46\r\n0.0\r\n47\r\n0.0\r\n48\r\n0.0\r\n49\r\n0.0\r\n140\r\n0.0\r\n141\r\n0.0\r\n142\r\n1.0\r\n143\r\n1.0\r\n70\r\n0\r\n72\r\n1\r\n73\r\n0\r\n74\r\n5\r\n7\r\n\r\n75\r\n16\r\n76\r\n0\r\n77\r\n2\r\n78\r\n300\r\n147\r\n1.0\r\n148\r\n0.0\r\n149\r\n0.0\r\n100\r\nAcDbLayout\r\n1\r\nLayout1\r\n70\r\n1\r\n71\r\n1\r\n10\r\n0.0\r\n20\r\n0.0\r\n11\r\n420.0\r\n21\r\n297.0\r\n12\r\n0.0\r\n22\r\n0.0\r\n32\r\n0.0\r\n14\r\n1e+20\r\n24\r\n1e+20\r\n34\r\n1e+20\r\n15\r\n-1e+20\r\n25\r\n-1e+20\r\n35\r\n-1e+20\r\n146\r\n0.0\r\n13\r\n0.0\r\n23\r\n0.0\r\n33\r\n0.0\r\n16\r\n1.0\r\n26\r\n0.0\r\n36\r\n0.0\r\n17\r\n0.0\r\n27\r\n1.0\r\n37\r\n0.0\r\n76\r\n1\r\n330\r\n1B\r\n0\r\nMATERIAL\r\n5\r\n1F\r\n102\r\n{ACAD_REACTORS\r\n330\r\nE\r\n102\r\n}\r\n330\r\nE\r\n100\r\nAcDbMaterial\r\n1\r\nByBlock\r\n2\r\n\r\n70\r\n0\r\n40\r\n1.0\r\n71\r\n1\r\n41\r\n1.0\r\n91\r\n-1023410177\r\n42\r\n1.0\r\n72\r\n1\r\n3\r\n\r\n73\r\n1\r\n74\r\n1\r\n75\r\n1\r\n44\r\n0.5\r\n73\r\n0\r\n45\r\n1.0\r\n46\r\n1.0\r\n77\r\n1\r\n4\r\n\r\n78\r\n1\r\n79\r\n1\r\n170\r\n1\r\n48\r\n1.0\r\n171\r\n1\r\n6\r\n\r\n172\r\n1\r\n173\r\n1\r\n174\r\n1\r\n140\r\n1.0\r\n141\r\n1.0\r\n175\r\n1\r\n7\r\n\r\n176\r\n1\r\n177\r\n1\r\n178\r\n1\r\n143\r\n1.0\r\n179\r\n1\r\n8\r\n\r\n270\r\n1\r\n271\r\n1\r\n272\r\n1\r\n145\r\n1.0\r\n146\r\n1.0\r\n273\r\n1\r\n9\r\n\r\n274\r\n1\r\n275\r\n1\r\n276\r\n1\r\n42\r\n1.0\r\n72\r\n1\r\n3\r\n\r\n73\r\n1\r\n74\r\n1\r\n75\r\n1\r\n94\r\n63\r\n0\r\nMATERIAL\r\n5\r\n20\r\n102\r\n{ACAD_REACTORS\r\n330\r\nE\r\n102\r\n}\r\n330\r\nE\r\n100\r\nAcDbMaterial\r\n1\r\nByLayer\r\n2\r\n\r\n70\r\n0\r\n40\r\n1.0\r\n71\r\n1\r\n41\r\n1.0\r\n91\r\n-1023410177\r\n42\r\n1.0\r\n72\r\n1\r\n3\r\n\r\n73\r\n1\r\n74\r\n1\r\n75\r\n1\r\n44\r\n0.5\r\n73\r\n0\r\n45\r\n1.0\r\n46\r\n1.0\r\n77\r\n1\r\n4\r\n\r\n78\r\n1\r\n79\r\n1\r\n170\r\n1\r\n48\r\n1.0\r\n171\r\n1\r\n6\r\n\r\n172\r\n1\r\n173\r\n1\r\n174\r\n1\r\n140\r\n1.0\r\n141\r\n1.0\r\n175\r\n1\r\n7\r\n\r\n176\r\n1\r\n177\r\n1\r\n178\r\n1\r\n143\r\n1.0\r\n179\r\n1\r\n8\r\n\r\n270\r\n1\r\n271\r\n1\r\n272\r\n1\r\n145\r\n1.0\r\n146\r\n1.0\r\n273\r\n1\r\n9\r\n\r\n274\r\n1\r\n275\r\n1\r\n276\r\n1\r\n42\r\n1.0\r\n72\r\n1\r\n3\r\n\r\n73\r\n1\r\n74\r\n1\r\n75\r\n1\r\n94\r\n63\r\n0\r\nMATERIAL\r\n5\r\n21\r\n102\r\n{ACAD_REACTORS\r\n330\r\nE\r\n102\r\n}\r\n330\r\nE\r\n100\r\nAcDbMaterial\r\n1\r\nGlobal\r\n2\r\n\r\n70\r\n0\r\n40\r\n1.0\r\n71\r\n1\r\n41\r\n1.0\r\n91\r\n-1023410177\r\n42\r\n1.0\r\n72\r\n1\r\n3\r\n\r\n73\r\n1\r\n74\r\n1\r\n75\r\n1\r\n44\r\n0.5\r\n73\r\n0\r\n45\r\n1.0\r\n46\r\n1.0\r\n77\r\n1\r\n4\r\n\r\n78\r\n1\r\n79\r\n1\r\n170\r\n1\r\n48\r\n1.0\r\n171\r\n1\r\n6\r\n\r\n172\r\n1\r\n173\r\n1\r\n174\r\n1\r\n140\r\n1.0\r\n141\r\n1.0\r\n175\r\n1\r\n7\r\n\r\n176\r\n1\r\n177\r\n1\r\n178\r\n1\r\n143\r\n1.0\r\n179\r\n1\r\n8\r\n\r\n270\r\n1\r\n271\r\n1\r\n272\r\n1\r\n145\r\n1.0\r\n146\r\n1.0\r\n273\r\n1\r\n9\r\n\r\n274\r\n1\r\n275\r\n1\r\n276\r\n1\r\n42\r\n1.0\r\n72\r\n1\r\n3\r\n\r\n73\r\n1\r\n74\r\n1\r\n75\r\n1\r\n94\r\n63\r\n0\r\nMLINESTYLE\r\n5\r\n22\r\n102\r\n{ACAD_REACTORS\r\n330\r\n10\r\n102\r\n}\r\n330\r\n10\r\n100\r\nAcDbMlineStyle\r\n2\r\nStandard\r\n70\r\n0\r\n3\r\n\r\n62\r\n256\r\n51\r\n90.0\r\n52\r\n90.0\r\n71\r\n2\r\n49\r\n0.5\r\n62\r\n256\r\n6\r\nBYLAYER\r\n49\r\n-0.5\r\n62\r\n256\r\n6\r\nBYLAYER\r\n0\r\nMLEADERSTYLE\r\n5\r\n2C\r\n102\r\n{ACAD_REACTORS\r\n330\r\nF\r\n102\r\n}\r\n330\r\nF\r\n100\r\nAcDbMLeaderStyle\r\n179\r\n2\r\n170\r\n2\r\n171\r\n1\r\n172\r\n0\r\n90\r\n2\r\n40\r\n0.0\r\n41\r\n0.0\r\n173\r\n1\r\n91\r\n-1056964608\r\n92\r\n-2\r\n290\r\n1\r\n42\r\n2.0\r\n291\r\n1\r\n43\r\n8.0\r\n3\r\nStandard\r\n44\r\n4.0\r\n300\r\n\r\n342\r\n29\r\n174\r\n1\r\n175\r\n1\r\n176\r\n0\r\n178\r\n1\r\n93\r\n-1056964608\r\n45\r\n4.0\r\n292\r\n0\r\n297\r\n0\r\n46\r\n4.0\r\n94\r\n-1056964608\r\n47\r\n1.0\r\n49\r\n1.0\r\n140\r\n1.0\r\n294\r\n1\r\n141\r\n0.0\r\n177\r\n0\r\n142\r\n1.0\r\n295\r\n0\r\n296\r\n0\r\n143\r\n3.75\r\n271\r\n0\r\n272\r\n9\r\n273\r\n9\r\n0\r\nDICTIONARY\r\n5\r\n2D\r\n330\r\nA\r\n100\r\nAcDbDictionary\r\n280\r\n1\r\n281\r\n1\r\n3\r\nCREATED_BY_EZDXF\r\n350\r\n2E\r\n3\r\nWRITTEN_BY_EZDXF\r\n350\r\n34\r\n0\r\nDICTIONARYVAR\r\n5\r\n2E\r\n330\r\n2D\r\n100\r\nDictionaryVariables\r\n280\r\n0\r\n1\r\n1.4.4 @ 2026-09-20T16:35:49.480756+00:00\r\n0\r\nDICTIONARYVAR\r\n5\r\n34\r\n330\r\n2D\r\n100\r\nDictionaryVariables\r\n280\r\n0\r\n1\r\n1.4.4 @ 2026-09-20T16:35:49.481535+00:00\r\n0\r\nENDSEC\r\n0\r\nEOF\r\n";
  /* LASERSTAR (Paul, 12 Nov 2026, the LaserStar FiberStar software read our DXF with "most of the hatching missing", red engraving missing, and outlines in pink, red and black mixed up):
     the DXF is written for laser software, which reads lines and polylines and colour numbers, not AutoCAD's fills:
       · no HATCH entity: a filled area is its closed outline (LWPOLYLINE) plus the hatch itself as straight LINEs across it (holes left clear), every `hatchMm` (0.05 mm; window.CN_DXF_HATCH_MM)
       · one colour per job, as a colour number only (no RGB beside it to disagree): CUT 7 (black), ENGRAVE 1 (red), HATCH 5 (blue); reference layers keep their own (SHEET, CUT OUTLINE, ROSE SEPARATION CUT)
       · every charm is its OWN layer, "<charm>", and its cut, engraving and hatching are blocks under it, "<charm> - CUT" / "- ENGRAVE" / "- HATCH" (CHARMLAYER below; a back laid above the sheet: "BACK <poolId>")
       · no line widths and no extended data: a polyline is its centre line */
  const BACK_ENGRAVE = /^BACK \S+(?: (?:Left|Right))? \/ ENGRAVE$/, blueRGB = c => !!c && c.length >= 3 && c[2] >= 0.5 && c[2] - Math.max(c[0], c[1]) >= 0.4;
  const REF_LAYER = /^SHEET(?: |$)|CUT OUTLINE|^ROSE SEPARATION CUT$/i, FACE_OWNER = /^((?:BACK|FRONT) \S+(?: (?:Left|Right))?) \/ /;
  const ROLE_ACI = {CUT:7, ENGRAVE:1, HATCH:5}, JOIN_MM = 0.25;
  /* LWBOLD (Paul, 12 Nov 2026: "the black and red lines are too thin and they're barely visible"): the CUT and ENGRAVE lines carry a display line weight, 0.50 mm (DXF 370 = 50, and $LWDISPLAY on);
     it is how they are drawn on screen only, the laser still follows each line's centre (no polyline width). The hatch lines keep the default weight: they are dense already */
  const ROLE_LW = {CUT:50, ENGRAVE:70, HATCH:-3};   // (REDSOLID: red 0.70 mm, Paul 12 Nov: "The red lines are just much too thin" at 0.50 mm, "1 mm is too thick")   // (0.50 mm: Illustrator reads 0.30 mm as 0.85 pt, hardly more than its 0.71 pt default; Paul, 12 Nov: "still exactly the same")
  const grey = c => !c || Math.max(c[0],c[1],c[2]) - Math.min(c[0],c[1],c[2]) <= 0.15;
  /* AIDXF (Paul, 14 Nov 2026: "It is not producing files that are acceptable to our engraving software ... I need our files when exported to match this file exactly";
     "change whatever you have to change ... make it exactly like that export file I gave you"). The .dxf is written the way Adobe Illustrator writes one, from the file Paul gave
     (222.dxf), which the engraving software reads perfectly:
       · AutoCAD 2010 (AC1024), millimetres, and that file's own HEADER, CLASSES, TABLES, standard BLOCKS and OBJECTS (charm-nest-dxf-skeleton.js)
       · every line is a true curve: a SPLINE of degree 3, one per subpath, its Bezier points as they are drawn (a straight piece is a Bezier whose handles lie on its ends); nothing is flattened
       · every filled area is a real fill: a HATCH "SOLID" whose boundary is those same curves, with each boundary curve written before it, as Illustrator does
       · the real colour beside the colour number (420 and 62), and the line weight (370)
       · the working file's layers, shared by every charm: CUT, ENGRAVE, HATCH and BACK ENG (a back laid above the sheet); SHEET and ROSE SEPARATION CUT keep their own
     This replaces LASERSTAR's polylines, hatch lines and one layer per charm (12 Nov), by Paul's word above. Which paths are cut, engraving or hatching is decided as before. */
  const AI_LAYERS = ['Layer 1', 'Dimensions', 'ENGRAVE', 'HATCH', 'CUT', 'BACK ENGRAVING', 'LABELS', 'BACK ENG'];
  const AI_LW = [0,5,9,13,15,18,20,25,30,35,40,50,53,60,70,80,90,100,106,120,140,158,200,211];
  const ACI_RGB = (() => { const t = [[0,0,0],[255,0,0],[255,255,0],[0,255,0],[0,255,255],[0,0,255],[255,0,255],[255,255,255],[128,128,128],[192,192,192]];
    const V = [255,204,153,127,76];
    for (let n = 10; n < 250; n++) { const hue = Math.floor((n-10)/10)*15, v = V[Math.floor((n%10)/2)], odd = n%2 === 1, x = 1-Math.abs((hue/60)%2-1);
      const [r,g,b] = hue<60?[1,x,0]:hue<120?[x,1,0]:hue<180?[0,1,x]:hue<240?[0,x,1]:hue<300?[x,0,1]:[1,0,x];
      t.push([r,g,b].map(k => Math.round(v*(odd ? k*0.5+0.5 : k)))); }
    for (const g of [51,91,132,173,214,255]) t.push([g,g,g]);
    return t; })();
  /** The colour number Illustrator writes beside a colour: the nearest of 1-255 (black is 18, as in the working file). */
  function aciOf(c) { let best = 7, score = Infinity; for (let n = 1; n < 256; n++) { const k = ACI_RGB[n], d = (c[0]-k[0])**2 + (c[1]-k[1])**2 + (c[2]-k[2])**2; if (d < score) { best = n; score = d; } } return best; }
  function dxf(paths, declaredLayers=[], opts={}) {
    const hatchMm=Math.max(0.005,+(opts.hatchMm||root.CN_DXF_HATCH_MM||0.02));   // (kept in the answer for the callers that show it; no hatch lines are written any more)
    const rgb=v=>(v||[0,0,0]).map(n=>Math.max(0,Math.min(255,Math.round(n*255))));
    const ascii=s=>String(s).replace(/[^\x20-\x7e]/g,c=>'\\U+'+c.charCodeAt(0).toString(16).toUpperCase().padStart(4,'0'));
    const names=new Map(),used=new Set(['0','defpoints']),order=[],frontJobs=new Map();
    const layer=s=>{if(!names.has(s)){let n=ascii(String(s).replace(/[<>/\\":;?*|=]/g,'_')).replace(/\s+/g,' ').trim().slice(0,180)||'Artwork',i=2,base=n;while(used.has(n.toLowerCase()))n=base+'_'+i++;used.add(n.toLowerCase());names.set(s,n);order.push(n);}return names.get(s);};
    for(const n of AI_LAYERS)layer(n);
    const ownerOf=path=>{let ow=path.charm||null;{const f2=ow&&FACE_OWNER.exec(ow);if(f2)ow=f2[1];}const fo=FACE_OWNER.exec(path.layer||'');return ow||(fo&&fo[1])||null;};
    /** The layer of a path's job: CUT, ENGRAVE or HATCH; BACK ENG for a back laid above the sheet; a reference layer under its own name. */
    const target=(path,role)=>{
      const lay=path.layer||'Artwork',owner=ownerOf(path),back=!!owner&&/^BACK /.test(owner);
      if(REF_LAYER.test(lay))return layer(lay.split(' / ').pop()||lay);
      const job=layer(back?'BACK ENG':role);
      if (!opts.collectOnly && FRONT_LAYER.test(lay)) {
        if (!frontJobs.has(lay)) frontJobs.set(lay, new Set());
        frontJobs.get(lay).add(job);
      }
      return job;
    };
    /** A subpath as Bezier points: [P0, c1, c2, P1, c1, c2, P2, ...]; a straight piece has its handles on its ends. closed: it returns to its start. */
    const bez=(sub,forceClosed)=>{
      let pts=[],cur=null,closed=false;
      for(const op of sub){
        if(op[0]==='m'){if(pts.length)break;cur=op[1];pts.push(cur);}
        else if(op[0]==='l'){if(!cur)continue;pts.push(cur,op[1],op[1]);cur=op[1];}
        else if(op[0]==='c'){if(!cur)throw new Error('Invalid curve');pts.push(op[1],op[2],op[3]);cur=op[3];}
        else if(op[0]==='h')closed=true;
      }
      if(pts.length<4)return null;
      const a=pts[0],z=pts[pts.length-1],same=Math.hypot(a[0]-z[0],a[1]-z[1])<1e-8;
      if((closed||forceClosed)&&!same)pts.push(z,a,a);
      return {pts,closed:closed||forceClosed||same};
    };
    const polyBez=points=>{const pts=[points[0]];for(let i=1;i<points.length;i++)pts.push(points[i-1],points[i],points[i]);pts.push(points[points.length-1],points[0],points[0]);return {pts,closed:true};};
    const entities=[];   // { kind: 'spline', layer, b, rgb?, lw? } | { kind: 'fill', layer, loops: [b], rgb }
    const lwOf=path=>{const mm100=(+path.lwPt>0?+path.lwPt:0.25)*MM*100;let best=AI_LW[0];for(const v of AI_LW)if(Math.abs(v-mm100)<Math.abs(best-mm100))best=v;return best;};
    const fillOf=(loops,lay,c,path)=>{loops=loops.filter(Boolean);if(loops.length)entities.push({kind:'fill',layer:lay,loops,rgb:rgb(c),owner:path?ownerOf(path):null,src:path||null});};
    /* WHITEOUT (Paul, 16 Nov 2026: "The nut cracker soldier has not been saved correctly and appears with a white background on the charm. Please ensure this can not happen again"). A drawing
       made from a traced picture paints WHITE areas over its blue ones to open them. The file carried each white area as a solid fill of its own, on the HATCH layer: laser software fills
       every area of that layer, so the charm came out with its open areas filled in. White paint is no job for the laser: a white area is CUT OUT of every fill of the same charm drawn
       before it (the metal shows there, as the drawing means) and is itself never written, as a fill or as a line. */
    const white=c=>!!c&&c.length>=3&&Math.min(c[0],c[1],c[2])>=0.94;
    const polysOf=path=>(path.subpaths||[]).map(sub=>{try{return vector().flatten(sub).points;}catch(_){return null;}}).filter(q=>q&&q.length>=3);
    const boxOf=polys=>{let b=[Infinity,Infinity,-Infinity,-Infinity];for(const q of polys)for(const [x,y] of q){if(x<b[0])b[0]=x;if(y<b[1])b[1]=y;if(x>b[2])b[2]=x;if(y>b[3])b[3]=y;}return b;};
    const ringArea=q=>{let s=0;for(let k=0;k<q.length;k++){const a=q[k],b=q[(k+1)%q.length];s+=a[0]*b[1]-b[0]*a[1];}return Math.abs(s)/2;};
    const whiteOut=path=>{
      const clip=polysOf(path);if(!clip.length)return;
      const cb=boxOf(clip),owner=ownerOf(path),rule=String(path.paintOp||'').endsWith('*')?'evenodd':'nonzero';
      for(let i=entities.length-1;i>=0;i--){
        const e=entities[i];if(e.kind!=='fill'||e.owner!==owner)continue;
        if(!e.polys)e.polys=e.src?polysOf(e.src):e.loops.map(b=>b.pts.filter((_,k)=>k%3===0));
        if(!e.box)e.box=boxOf(e.polys);
        if(e.box[0]>cb[2]||cb[0]>e.box[2]||e.box[1]>cb[3]||cb[1]>e.box[3])continue;
        const left=vector().boolean(e.polys,clip,'difference',e.rule||(e.src&&String(e.src.paintOp||'').endsWith('*')?'evenodd':'nonzero'),rule).filter(r=>r.hole||ringArea(r.points)>=0.02).map(r=>r.points).filter(q=>q.length>=3);   // (a sliver the cut leaves, under 0.0025 mm², is no engraving)
        if(!left.length){entities.splice(i,1);continue;}
        e.polys=left;e.box=boxOf(left);e.loops=left.map(polyBez);e.src=null;e.rule='evenodd';   // (what Clipper answers: outer rings and their holes, each ring once)
      }
    };
    for(const path of paths) {
      // A charm's cut silhouette drawn as a FILL (productionPaths marks it) is a cut line: one closed curve, never a fill. Its filled twin beside a stroked outline adds nothing.
      const cutFill=!!path.cutSilhouette && path.fill && !path.stroke;
      if(cutFill && path.cutSilhouette==='twin')continue;
      // Black line art read as hatching (charm-nest-pdf.js), and a blue line on a back's ENGRAVE layer (BLUEBACK): the blue area the line covers, as a fill
      if((path.hatchLine && path.hatchBlue || BACK_ENGRAVE.test(path.layer||'') && blueRGB(path.strokeRGB)) && path.stroke && !path.fill) {
        fillOf(vector().filled({subpaths:pdf().lineAreaOf(path),paintOp:'f*'}).map(l=>l.points&&l.points.length>=3?polyBez(l.points):null),target(path,'HATCH'),[0,0,1]);
        continue;
      }
      if(path.fill && !cutFill) {
        // blue (and black or grey) filled art is hatching; any other colour is engraving. Either way it is the filled area Illustrator writes: its curves and a solid fill in its own colour
        if(!path.hatchBlue&&white(path.fillRGB)){whiteOut(path);if(!path.stroke||white(path.strokeRGB))continue;}
        else{
        const role=path.hatchBlue||blueRGB(path.fillRGB)||grey(path.fillRGB)?'HATCH':'ENGRAVE';
        fillOf((path.subpaths||[]).map(sub=>bez(sub,true)),target(path,role),path.hatchBlue?[0,0,1]:path.fillRGB,path);
        }
      }
      if((path.stroke && !(white(path.strokeRGB) && !cutFill)) || cutFill) {
        const c=cutFill?path.fillRGB:path.strokeRGB, role=cutFill||grey(c)?'CUT':blueRGB(c)?'HATCH':'ENGRAVE', lay=target(path,role);
        for(const sub of path.subpaths||[]){const b=bez(sub,cutFill);if(b)entities.push({kind:'spline',layer:lay,b,rgb:rgb(c),lw:lwOf(path)});}
      }
    }
    if(opts.collectOnly)return {entities,layers:[...order],hatchMm};   // (AIMATCH: the .ai is written from these very entities)
    // ── the file: Illustrator's own frame, the layers, then every curve and fill ──
    const out=[];let handle=0x1000,count=0;
    const H=()=>(handle++).toString(16).toUpperCase();
    const pad=(code,v)=>{const s=String(v);return (code>=60&&code<=79)||(code>=170&&code<=179)||(code>=270&&code<=289)||(code>=370&&code<=389)?s.padStart(6):(code>=90&&code<=99)||(code>=420&&code<=429)||(code>=440&&code<=459)?s.padStart(9):s;};
    const add=(...pairs)=>{for(let i=0;i<pairs.length;i+=2)out.push(String(pairs[i]).padStart(3),pad(+pairs[i],pairs[i+1]));};
    const num=v=>{const n=+(v*MM).toFixed(12);if(!Number.isFinite(n))throw new Error('DXF contains a non-finite coordinate.');return Number.isInteger(n)?n.toFixed(1):String(n);};
    const knots=b=>{const n=(b.pts.length-1)/3,k=[0,0,0,0];for(let i=1;i<n;i++)k.push(i,i,i);k.push(n,n,n,n);return k;};
    const colours=new Set();
    const spline=(e,owned)=>{
      const h=H(),k=knots(e.b);count++;
      add(0,'SPLINE',5,h,330,'70',100,'AcDbEntity',8,e.layer);
      if(owned){const v=(e.rgb[0]<<16)+(e.rgb[1]<<8)+e.rgb[2];colours.add(v);add(62,aciOf(e.rgb),420,v,370,e.lw);}
      add(100,'AcDbSpline',210,'0.0',220,'0.0',230,'1.0',70,e.b.closed?9:8,71,3,72,k.length,73,e.b.pts.length,74,0,42,'0.0000000001',43,'0.0000000001');
      for(const v of k)add(40,v.toFixed(1));
      for(const p of e.b.pts)add(10,num(p[0]),20,num(p[1]),30,'0.0');
      return h;
    };
    for(const e of entities){
      if(e.kind==='spline'){spline(e,true);continue;}
      const hs=e.loops.map(b=>spline({layer:e.layer,b},false)),v=(e.rgb[0]<<16)+(e.rgb[1]<<8)+e.rgb[2];colours.add(v);count++;
      add(0,'HATCH',5,H(),330,'70',100,'AcDbEntity',8,e.layer,62,aciOf(e.rgb),420,v,440,33554687,100,'AcDbHatch',10,'0.0',20,'0.0',30,'0.0',210,'0.0',220,'0.0',230,'1.0',2,'SOLID',70,1,71,1,91,e.loops.length);
      e.loops.forEach((b,i)=>{const k=knots(b);
        add(92,1,93,1,72,4,94,3,73,0,74,0,95,k.length,96,b.pts.length);
        for(const q of k)add(40,q.toFixed(1));
        for(const p of b.pts)add(10,num(p[0]),20,num(p[1]));
        add(97,0,97,1,330,hs[i]);});
      add(75,2,76,1,98,1,10,'0.0',20,'0.0',450,0,451,0,460,'0.0',461,'0.0',452,0,462,'0.0',453,0,470,'');
    }
    const entityText=out.length?out.join('\r\n')+'\r\n':'';
    out.length=0;
    for(const n of order)add(0,'LAYER',5,H(),330,'2',100,'AcDbSymbolTableRecord',100,'AcDbLayerTableRecord',2,n,70,0,62,7,6,'Continuous',370,0,390,'F',347,'21');
    const layerText=out.join('\r\n')+'\r\n';
    const sk=root.CharmNestDxfSkeleton||(typeof require==='function'?require('./charm-nest-dxf-skeleton.js'):null);
    if(!sk)throw new Error('The DXF frame (charm-nest-dxf-skeleton.js) is not loaded.');
    const values={LAYERS:layerText,ENTITIES:entityText,LAYER_COUNT:String(order.length+1).padStart(6),HANDSEED:handle.toString(16).toUpperCase()};
    const text=sk.text().replace(/\{\{(\w+)\}\}/g,(_,key)=>values[key]);
    const frontLayers=[...frontJobs].flatMap(([layer,jobs])=>[...jobs].map(dxfLayer=>({layer,dxfLayer})));
    return {text,entityCount:count,layers:[...names.entries()],colors:[...colours],hatchMm,...(frontLayers.length?{frontLayers}:{})};
  }
  /* AIMATCH (Paul, 17 Nov 2026: "The .ai file has to match the .dxf NOT the other way around" · "I need you to fix the missing layers in the .ai" · "both need the back engraving fixed"). The .dxf is the file the engraving software reads
     perfectly, so the .ai is made from the SAME entities the .dxf is written from (dxf() with collectOnly: every path's layer, colour, line weight, every fill and its holes, the back engravings laid above the sheet in BACK ENG):
     the same ten layers (Layer 1, Dimensions, ENGRAVE, HATCH, CUT, BACK ENGRAVING, LABELS, BACK ENG, SHEET (do not cut), CUT OUTLINE (reference)), each a real layer of the page, never a form inside the page
     (Illustrator lists the layers of a page, and shows none of the layers of a form drawn on it: the earlier .ai put the sheet and every back in embedded forms). Same coordinates, 1 pt = 1 pt, y up, on a page of the composed sheet's size. */
  function aiFrom(got, pageW, pageH, title) {
    const L = lib(), n6 = v => { const r = +(+v).toFixed(5); if (!Number.isFinite(r)) throw new Error('The .ai contains a non-finite coordinate.'); return String(r); };
    return (async () => {
      const doc = await L.PDFDocument.create(), page = doc.addPage([pageW, pageH]);
      doc.setTitle(title || 'Charm production sheet'); doc.setProducer('Brites Manager'); doc.setCreator('Brites Manager · production sheet');
      const props = doc.context.obj({}), refs = [], tag = new Map();
      page.node.Resources().set(L.PDFName.of('Properties'), props);
      for (const name of got.layers) { const ref = doc.context.register(doc.context.obj({ Type: 'OCG', Name: L.PDFString.of(String(name)) })); refs.push(ref); tag.set(name, 'L' + refs.length); props.set(L.PDFName.of(tag.get(name)), ref); }
      const byLayer = new Map(got.layers.map(l => [l, []]));
      for (const e of got.entities) (byLayer.get(e.layer) || byLayer.set(e.layer, []).get(e.layer)).push(e);
      for (const [name, list] of byLayer) if (!tag.has(name)) { const ref = doc.context.register(doc.context.obj({ Type: 'OCG', Name: L.PDFString.of(String(name)) })); refs.push(ref); tag.set(name, 'L' + refs.length); props.set(L.PDFName.of(tag.get(name)), ref); }
      const rgb1 = c => (c || [0, 0, 0]).map(v => n6(v / 255)).join(' ');
      const path = b => { let t = n6(b.pts[0][0]) + ' ' + n6(b.pts[0][1]) + ' m '; for (let i = 1; i + 2 < b.pts.length; i += 3) t += b.pts[i].map(n6).join(' ') + ' ' + b.pts[i + 1].map(n6).join(' ') + ' ' + b.pts[i + 2].map(n6).join(' ') + ' c '; return t + (b.closed ? 'h ' : ''); };
      let ops = '';
      for (const [name, list] of byLayer) {
        ops += '/OC /' + tag.get(name) + ' BDC\n';
        for (const e of list) {
          if (e.kind === 'spline') ops += 'q ' + rgb1(e.rgb) + ' RG ' + n6(Math.max(0.1, (e.lw || 0) / 100 / MM)) + ' w 1 J 1 j ' + path(e.b) + 'S Q\n';
          else if (e.kind === 'fill') {   // (exactly as the .dxf writes a fill: each boundary curve first, as a line of its own in the layer, then the filled area)
            for (const b of e.loops) ops += 'q 0 0 0 RG 0.25 w ' + path(b) + 'S Q\n';
            ops += 'q ' + rgb1(e.rgb) + ' rg ' + e.loops.map(path).join('') + 'f* Q\n';
          }
        }
        ops += 'EMC\n';
      }
      page.node.set(L.PDFName.of('Contents'), doc.context.register(doc.context.flateStream(new TextEncoder().encode(ops))));
      doc.catalog.set(L.PDFName.of('OCProperties'), doc.context.obj({ OCGs: refs, D: { Order: refs, ON: refs } }));
      return await doc.save({ useObjectStreams: false });
    })();
  }
  /** The production .ai of a composed sheet (compose's bytes): the .dxf's own entities, written as layers of one page. → Uint8Array */
  async function productionAi(bytes, title) {
    const parsed = await pdf().parseSource(bytes, 'Production sheet');
    return aiFrom(dxf(productionPaths(parsed), layerNames(parsed), { collectOnly: true }), parsed.pageW, parsed.pageH, title);
  }
  function layerNames(parsed) {
    const L=lib();return [...new Set(parsed.doc.context.enumerateIndirectObjects().filter(([,o])=>o instanceof L.PDFDict&&o.get(L.PDFName.of('Type'))?.toString()==='/OCG').map(([,o])=>o.get(L.PDFName.of('Name'))?.decodeText?.()).filter(Boolean))];
  }
  /** back/back-index.pdf: six engraved backs a page, each with its picture (PNG bytes, or null) and its lines of text.
   *  Drawn in the background worker; the page used to draw it on its own thread after every approval.
   *  face: "front" draws front/front-index.pdf the same way ("engraved fronts"); absent = the back index, byte for byte as before. */
  async function backIndexPdf({title, backs, face}) {
    const {PDFDocument, StandardFonts, rgb} = lib();
    const doc = await PDFDocument.create(), font = await doc.embedFont(StandardFonts.Helvetica), charset = new Set(font.getCharacterSet());
    const per = 6;
    for (let i = 0; i < backs.length; i += per) {
      const page = doc.addPage([612, 792]); page.drawText(`${title} · engraved ${face === 'front' ? 'fronts' : 'backs'} ${i + 1}–${Math.min(backs.length, i + per)} of ${backs.length}`, {x: 36, y: 756, size: 12, font});
      for (let j = 0; j < per && i + j < backs.length; j++) {
        const b = backs[i + j], col = j % 2, row = Math.floor(j / 2), x = 36 + col * 280, y = 720 - row * 230;
        try { if (b.png) { const img = await doc.embedPng(b.png), s = Math.min(150 / img.width, 150 / img.height); page.drawImage(img, {x, y: y - 150, width: img.width * s, height: img.height * s}); } } catch (_) { /* thumbnail optional */ }
        (b.lines || []).forEach((t, k) => page.drawText([...String(t)].map(c => charset.has(c.codePointAt(0)) ? c : '?').join('').slice(0, 60), {x, y: y - 165 - k * 12, size: 8, font, color: rgb(0.1, 0.1, 0.1)}));
      }
    }
    return doc.save({useObjectStreams: false});
  }
  /* ── the records of the two faces: file names, the index and the report (front-index.pdf, front-report.json) ── */
  /** Where a face's two files go: <folder>/back/<fileBase>_back_<poolId>_<approvedAt>.ai|.png (as ever) and <folder>/front/<fileBase>_front_<poolId>_<approvedAt>.ai|.png. */
  function faceFiles({folderPath, fileBase, poolId, approvedAt, face}) {
    const f = face === 'front' ? 'front' : 'back', name = `${fileBase}_${f}_${poolId}_${approvedAt}`;
    return {face: f, dir: `${folderPath}/${f}`, name, ai: `${folderPath}/${f}/${name}.ai`, png: `${folderPath}/${f}/${name}.png`, index: `${folderPath}/${f}/${f}-index.pdf`, report: `${folderPath}/${f}/${f}-report.json`};
  }
  /** The records of one face of a sheet's flat list (a record without `face` is a back). */
  const ofFace = (records, face) => (records || []).filter(r => r && (face === 'front' ? r.face === 'front' : r.face !== 'front'));
  /** One row of <face>-report.json: today's row for a back (no `face` key), the same row plus face:"front" for a front. */
  function reportRow(b, face) {
    return {poolId: b.poolId, ...(face === 'front' ? {face: 'front'} : {}), order: b.order, sku: b.sku, copy: b.copy, ...(b.side === 'L' || b.side === 'R' ? {side: b.side, groupKey: b.groupKey || undefined} : {}), ...(b.slot ? {slot: b.slot} : {}), text: b.text, font: b.font, weight: b.weight, sizePt: b.sizePt, capMm: b.capMm, box: b.box, centre: b.centre, angle: b.angle, flipChecks: b.flipChecks, verified: b.verified, review: b.review, approvedBy: b.approvedBy, approvedAt: b.approvedAt, file: b.outputs && b.outputs.ai && b.outputs.ai.path};
  }
  /** The four lines under a picture of the index. `x.pairWord(b)`: " · Left ear" style text the page already builds for pairs; `x.earWord(b)`: the ear/disc word of a slot. */
  function indexLines(b, face, x) {
    x = x || {}; const when = at => at ? new Date(at).toLocaleString() : '';
    return [`${b.order} · ${b.sku} · copy ${b.copy}${x.pairWord ? x.pairWord(b) : ''}${b.slot && !b.side && x.earWord ? ' · ' + x.earWord(b.slot) : ''}${face === 'front' ? ' · FRONT' : ''}`, `"${String(b.text).replace(/\n/g, ' / ')}"`, `${b.font} ${b.weight} · ${b.sizePt} pt · cap ${b.capMm} mm${b.angle ? ` · ${b.angle}°` : ''}${b.small ? ' · SMALL' : ''}`, `approved by ${b.approvedBy || '—'} ${when(b.approvedAt)}`];
  }
  /** front/front-index.pdf and front/front-report.json of a sheet: the same summary the back outputs are, for the front records of its flat backPool list.
   *  sh: { folderPath, fileBase, backPool }; deps: { assetBytes(url) -> bytes, upload(path, bytes, type, label) -> {path, url}, pairWord?, earWord? } (the page passes its own).
   *  Returns { index: {path, url}, report: {path, url}, count } (what the page keeps as sh.frontOutputs), or null when the sheet has no front record. */
  async function faceOutputs(sh, face, deps) {
    const records = ofFace(sh.backPool, face);
    if (!records.length || !sh.folderPath) return null;
    const names = faceFiles({folderPath: sh.folderPath, fileBase: sh.fileBase, poolId: '', approvedAt: '', face});
    const items = await Promise.all(records.map(async b => ({png: b.outputs && b.outputs.png && b.outputs.png.url ? await deps.assetBytes(b.outputs.png.url).catch(() => null) : null, lines: indexLines(b, face, deps)})));
    const pdfBytes = await api.backIndexPdf({title: sh.fileBase, backs: items, face});   // (through the exported name: on the page the background worker takes it over, so the drawing stays off the page's thread)
    const report = records.map(b => reportRow(b, face));
    const [idx, rep] = await Promise.all([deps.upload(names.index, pdfBytes, 'application/pdf', face === 'front' ? 'Saving front index' : 'Saving back index'), deps.upload(names.report, new TextEncoder().encode(JSON.stringify(report, null, 1)), 'application/json')]);
    return {index: {path: idx.path, url: idx.url}, report: {path: rep.path, url: rep.url}, count: records.length};
  }
  const api={productionAi,aiFrom,blueEngraving,compose,parentScale,parentForm,leaves,productionPaths,flatten,dxf,layerNames,backIndexPdf,faceFiles,ofFace,reportRow,indexLines,faceOutputs,layerPrefix,frontFrame,isFront,FRONT_LAYER,MM};
  root.CharmNestExport=api;
  if(typeof module==='object'&&module.exports)module.exports=api;
})(typeof window!=='undefined'?window:globalThis);
