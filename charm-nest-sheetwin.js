/* Charm Nest · the sheet window (Library).
   Paul, 25 Sep 18:01-18:27: the Library's sheet dialog "looks very beta". It is now one window built round the live
   sheet: the charms drawn as the Nest tab draws them, a fast hover naming each charm's order, a click opening that
   charm's order (its pieces here and on the set's other sheets, its back engraving with a way to approve it, its
   customer and team messages), the set's sheets as tabs lit by the order in hand, and the sheet's QR label and files.
   Everything that waits says what it is doing; views slide in from where they were asked for.
   The layout is drawn from the saved record: the sheet this page holds live when it is one of the open run's, else the
   master designs (Pool.masterCharm, shared with the run) placed where the record says. */
(() => {
  "use strict";
  try { window.__swBuild = "nb1"; } catch (_) { /* a marker only: the computers' reports say which sheet window code they run */ }
  const CODE = { gold: "GF", silver: "SS", rose: "RG", gold10k: "10K", gold14k: "14K" };
  const METAL_OF_CODE = Object.fromEntries(Object.entries(CODE).map(([k, v]) => [v, k]));
  const colorOf = m => (METALS.find(x => x.key === m) || {}).color || "#999";
  // the operator's name, as the bridge keeps it (its helpers are inside the bridge's own scope): the sorter's signed-in person only, never the
  // Design Station frame's own stored name (Paul, 18 Oct 2026: everything is recorded under the person signed in)
  const whoAmI = () => (window.CNEmployee && typeof CNEmployee.name === "function" && CNEmployee.name()) || (window.B && B.employee) || (() => { try { return localStorage.getItem("cn.employee") || ""; } catch (_) { return ""; } })();
  // the name that goes with each change, asked for in a small bar inside the window (never a browser pop-up over it);
  // once given, the change the person pressed carries on by itself
  // (EMPNUM, Paul 26 Oct 2026: "anyone can switch from one user to another without putting in their password": with the Account panel's gate a typed name signs
  //  nobody in; the change asks for the Employee Number through the small bar, CNEmployee.need, and carries on under the person it names)
  const empGated = () => { try { return !!(window.CNAccount && CNAccount.gated && CNAccount.gated()); } catch (_) { return false; } };
  function needName(retry) {
    const who = whoAmI(); if (who) return who;
    if (empGated()) { Promise.resolve(window.CNEmployee && CNEmployee.need ? CNEmployee.need("Kept with this change, and with your work today.") : "").then(n => { if (n && whoAmI() && retry) retry(); }, () => {}); return ""; }
    const bar = W.el.name; if (!bar) return "";
    bar.innerHTML = `<input type="text" maxlength="40" autocomplete="name" spellcheck="false" aria-label="Your name, kept with this change" placeholder="Your name, for the record"><button type="button" class="btn sage xs" data-nm="go">Continue</button><button type="button" class="swIcon" data-nm="x" title="Not now" aria-label="Not now">${ICON.close}</button>`;
    bar.hidden = false;
    const inp = bar.querySelector("input"); try { inp.value = (window.CNEmployee && CNEmployee.last && CNEmployee.last()) || ""; } catch (_) {}      // (the last name used on this computer is ready: Continue keeps it)
    const go = () => {
      const v = inp.value.trim(); if (!v) return inp.focus();
      if (!whoAmI()) { if (window.B) B.employee = v; else try { localStorage.setItem("cn.employee", v); } catch (_) {} }
      if (!whoAmI()) return;                     // (nobody was signed in by it: the change waits)   // (a sign-in only, through the one setter: the account chip and the sessions follow)
      hideName(); if (retry) retry();
    };
    inp.onkeydown = e => { if (e.key === "Enter") { e.preventDefault(); go(); } else if (e.key === "Escape") { e.preventDefault(); e.stopPropagation(); hideName(); } };
    bar.querySelector("[data-nm=go]").onclick = go; bar.querySelector("[data-nm=x]").onclick = hideName;
    requestAnimationFrame(() => inp.focus());
    return "";
  }
  // an order with pieces on another 10K/14K sheet that stays out: the choice is asked in the same bar (Paul, 28 Sep: the
  // person decides), resolving to the sheets to include, or null to leave things as they were
  function askSplit(sh, split) {
    const bar = W.el.name; if (!bar) return Promise.resolve([sh]);
    const nm = p => window.CharmNestSheetName ? CharmNestSheetName.name(p) : `${p.metal === "gold10k" ? "10K" : "14K"} Sheet ${p.page}`;
    const orders = [...new Set(split.flatMap(x => x.orders))], others = split.map(x => x.sheet);
    return new Promise(resolve => {
      bar.innerHTML = `<span class="swAsk">${orders.length === 1 ? `Order ${esc(orders[0])} is` : `${orders.length} orders are`} also on ${esc(others.map(nm).join(", "))}, which ${others.length > 1 ? "are" : "is"} not in the set; sheets that share an order go into the same set.</span><button type="button" class="btn sage xs" data-sp="all">Include ${others.length > 1 ? "all" : "both"}</button><button type="button" class="swIcon" data-sp="x" title="Cancel" aria-label="Cancel">${ICON.close}</button>`;
      bar.setAttribute("aria-label", "An order on two sheets"); bar.hidden = false;
      const done = v => { if (W.asked !== done) return; W.asked = null; bar.onkeydown = null; hideName(); bar.setAttribute("aria-label", "Your name"); resolve(v); };
      W.asked = done;   // Esc, or the window closing, is a Cancel
      bar.querySelector("[data-sp=all]").onclick = () => done([sh, ...others]);
      bar.querySelector("[data-sp=x]").onclick = () => done(null);
      bar.onkeydown = e => { if (e.key === "Escape") { e.preventDefault(); e.stopPropagation(); done(null); } };
      requestAnimationFrame(() => bar.querySelector("[data-sp=all]").focus());
    });
  }
  function hideName() { if (W.asked) return W.asked(null); const bar = W.el && W.el.name; if (bar && !bar.hidden) { bar.hidden = true; bar.innerHTML = ""; } }
  const still = () => matchMedia("(prefers-reduced-motion: reduce)").matches;
  const EASE = "cubic-bezier(.2,.8,.2,1)";
  const h = (tag, cls, html) => { const e = document.createElement(tag); if (cls) e.className = cls; if (html != null) e.innerHTML = html; return e; };
  // (SHEETFRESH, Paul 27 Nov 2026: a sheet's saved picture under the link of its version, previewAt or previewRev (charm-nest-1.html picUrl): the file is kept a year at one link, so the window showed
  //  whatever picture the browser had first; a list row names it `preview`, a whole record `outputs.preview.url`)
  const pvLink = r => { const u = r && (r.preview || (r.outputs && r.outputs.preview && r.outputs.preview.url)); if (!u || typeof u !== "string") return ""; return typeof window.picUrl === "function" ? window.picUrl({ preview: u, previewAt: r.previewAt, previewRev: r.previewRev }) : cors(u); };
  const animate = (el, frames, ms, opts) => { if (!el || still() || !el.animate) return Promise.resolve(); try { return el.animate(frames, Object.assign({ duration: ms, easing: EASE, fill: "both" }, opts || {})).finished.catch(() => {}); } catch (_) { return Promise.resolve(); } };
  const ICON = {
    pause: '<svg viewBox="0 0 16 16" aria-hidden="true"><path d="M6 4v8M10 4v8" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"/></svg>',
    fill: '<svg viewBox="0 0 16 16" aria-hidden="true"><rect x="2.5" y="2.5" width="11" height="11" rx="2.5" fill="none" stroke="currentColor" stroke-width="1.4" stroke-dasharray="2.6 2"/><path d="M8 5.5v5M5.5 8h5" stroke="currentColor" stroke-width="1.6" stroke-linecap="round"/></svg>',
    off: '<svg viewBox="0 0 16 16" aria-hidden="true"><path d="M3 4.5h10M6.5 4.5V3h3v1.5M4.5 4.5l.6 8.2c.05.7.6 1.3 1.3 1.3h3.2c.7 0 1.25-.6 1.3-1.3l.6-8.2" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/></svg>',
    back: '<svg viewBox="0 0 16 16" aria-hidden="true"><path d="M10 3 5 8l5 5" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"/></svg>',
    next: '<svg viewBox="0 0 16 16" aria-hidden="true"><path d="m6 3 5 5-5 5" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"/></svg>',
    close: '<svg viewBox="0 0 16 16" aria-hidden="true"><path d="M4 4l8 8M12 4l-8 8" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"/></svg>',
    more: '<svg viewBox="0 0 16 16" aria-hidden="true"><circle cx="3.5" cy="8" r="1.4" fill="currentColor"/><circle cx="8" cy="8" r="1.4" fill="currentColor"/><circle cx="12.5" cy="8" r="1.4" fill="currentColor"/></svg>',
    go: '<svg viewBox="0 0 16 16" aria-hidden="true"><path d="M3 8h9M8.5 4.5 12 8l-3.5 3.5" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/></svg>',
    check: '<svg viewBox="0 0 16 16" aria-hidden="true"><path d="m3.5 8.5 3 3 6-7" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/></svg>',
    add: '<svg viewBox="0 0 16 16" aria-hidden="true"><path d="M8 3.5v9M3.5 8h9" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"/></svg>',
    hand: '<svg viewBox="0 0 16 16" aria-hidden="true"><path d="M8 2v12M2 8h12M8 2 6.3 3.7M8 2l1.7 1.7M8 14l-1.7-1.7M8 14l1.7-1.7M2 8l1.7-1.7M2 8l1.7 1.7M14 8l-1.7-1.7M14 8l-1.7 1.7" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg>',
    turnL: '<svg viewBox="0 0 16 16" aria-hidden="true"><path d="M3.5 8a4.5 4.5 0 1 0 1.3-3.2M3.5 2.8v2.4h2.4" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/></svg>',
    turnR: '<svg viewBox="0 0 16 16" aria-hidden="true"><path d="M12.5 8a4.5 4.5 0 1 1-1.3-3.2M12.5 2.8v2.4h-2.4" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/></svg>',
    search: '<svg viewBox="0 0 16 16" aria-hidden="true"><circle cx="7" cy="7" r="4.3" fill="none" stroke="currentColor" stroke-width="1.5"/><path d="m10.3 10.3 3.2 3.2" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/></svg>',
    expand: '<svg viewBox="0 0 16 16" aria-hidden="true"><path d="M9.5 2.5h4v4M13.5 2.5 8.5 7.5M7 3.5H4.5a1 1 0 0 0-1 1v7a1 1 0 0 0 1 1h7a1 1 0 0 0 1-1V9" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/></svg>'
  };

  const STYLE = `
dialog.sheetWin{width:min(1480px,98vw);height:min(94vh,1000px);max-height:none;border-radius:16px;overflow:hidden;background:var(--card)}
dialog.sheetWin::backdrop{background:rgba(20,18,15,.5);animation:swFade .22s ease both}
dialog.sheetWin[open]{animation:swIn .26s ${EASE} backwards}
/* grown out of the sheet that was clicked (Paul, 28 Sep): the window keeps no lift of its own while it is open; while the
   sheet flies, the window's surface is a curtain growing from where it was clicked, the sheet flies above everything,
   and the panel waits, untouchable, until it comes in */
dialog.sheetWin.swGrow[open]:not(.closing){animation:none}
dialog.sheetWin.swGrow::backdrop{animation:swFade .42s ease both}
dialog.sheetWin.swFlying{background:transparent;box-shadow:none}
.swFlying .swStage{background:transparent}
.swFlying .swPlateBox{overflow:visible}
.swFlying .swPlate{z-index:3;transform-origin:0 0;background:transparent;box-shadow:none}
.swFlying .swVeil{opacity:0}
.swSide.swHush{pointer-events:none}
.swCurtain{position:absolute;inset:0;z-index:-1;border-radius:inherit;overflow:hidden;background:var(--paper);box-shadow:0 24px 80px rgba(0,0,0,.32);transform-origin:0 0;pointer-events:none;will-change:transform,opacity}
.swCurtain i{position:absolute;background:var(--card)}
.swCurtain b{position:absolute;inset:0;will-change:opacity}
.swShade{position:absolute;z-index:2;border-radius:10px;box-shadow:0 1px 2px rgba(30,26,20,.06),0 12px 34px rgba(30,26,20,.10);transform-origin:0 0;pointer-events:none;will-change:transform,opacity}
.swPlate canvas.swSnap{inset:auto;pointer-events:none}
.swSkel{position:absolute;inset:0;z-index:2;background:var(--card);overflow:hidden;pointer-events:none}
.swSkel[hidden]{display:none}
.swSkel i{display:block;background:var(--paper2);border-radius:6px;animation:swBreathe 1.4s ease-in-out .5s infinite alternate}
.swSkel .row{display:flex;align-items:center;gap:10px}
@keyframes swBreathe{to{opacity:.55}}
/* the order view in the window's place (Open order): the window stays open out of sight and its backdrop hands over to
   the order view's, on its timings (owBdIn, owBdOut) */
dialog.sheetWin.swAway::backdrop{animation:swFadeOut .42s ease both}
dialog.sheetWin.swReturn::backdrop{animation:swFade .42s ease .04s both}
dialog.sheetWin.swHidden{opacity:0}
dialog.sheetWin.closing{animation:swOut .17s ease both}
dialog.sheetWin.closing::backdrop{animation:swFadeOut .17s ease both}
dialog.sheetWin.swBack::backdrop{animation:swFadeOut .44s ease .04s both}
/* (the opening lift is not kept once done: a window left with a transform would be the frame of every copy that flies
   inside it, and the copies are placed where they stand on the screen) */
@keyframes swIn{from{opacity:0;transform:translateY(10px) scale(.985)}}
@keyframes swOut{to{opacity:0;transform:translateY(6px) scale(.99)}}
@keyframes swFade{from{opacity:0}}
@keyframes swFadeOut{to{opacity:0}}
.swBox{display:grid;grid-template-rows:auto minmax(0,1fr);height:100%;width:100%;flex:1 1 auto;min-width:0;outline:none}
.swHead{display:flex;align-items:center;gap:12px;padding:9px 12px 9px 16px;border-bottom:1px solid var(--line);min-width:0}
.swId{display:flex;align-items:center;gap:10px;min-width:0;flex:0 1 auto}
.swMetal{display:inline-grid;place-items:center;min-width:34px;height:24px;padding:0 7px;border-radius:7px;background:var(--c);color:#fff;font:700 11px var(--mono);letter-spacing:.04em;text-shadow:0 1px 0 rgba(0,0,0,.18)}
.swTitle{display:flex;flex-direction:column;min-width:0;line-height:1.2}
.swTitle h3{margin:0;font:21px var(--serif);font-weight:500;white-space:nowrap;color:var(--ink)}
.swTitle span{font:10.5px var(--mono);color:var(--ink45);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.swSheets{display:flex;align-items:center;gap:4px;min-width:0;overflow-x:auto;scrollbar-width:none;padding:2px 2px 2px 10px;margin-left:4px;border-left:1px solid var(--line)}
.swSheets::-webkit-scrollbar{display:none}
.swSheets[hidden]{display:none}
/* (the sheets as SheetMenu's pill: it keeps its own size, shows at every width, and the title beside it gives way first) */
.swSheets.swPill{flex:0 0 auto;overflow:visible;padding:0 0 0 10px}
.swChip{position:relative;display:inline-flex;align-items:center;gap:6px;border:1px solid var(--line);background:var(--card);border-radius:999px;padding:3px 10px 3px 6px;font:600 11.5px var(--sans);color:var(--ink70);cursor:pointer;white-space:nowrap;transition:background .15s,border-color .15s,color .15s,box-shadow .2s}
.swChip i{width:9px;height:9px;border-radius:50%;background:var(--c)}
.swChip:hover{background:var(--paper2)}
.swChip[aria-current=true]{background:var(--velvet);border-color:var(--velvet);color:#fff}
.swChip b{position:absolute;top:-6px;right:-5px;min-width:16px;height:16px;padding:0 4px;border-radius:8px;background:var(--gold2);color:#2a2013;font:700 9.5px/16px var(--mono);text-align:center;box-shadow:0 0 0 2px var(--card);transform:scale(0);transition:transform .22s ${EASE}}
.swChip.lit b{transform:scale(1)}
.swChip.lit{border-color:var(--gold2);box-shadow:0 0 0 3px rgba(202,168,97,.18)}
.swChip.lit[aria-current=true]{box-shadow:0 0 0 3px rgba(202,168,97,.35)}
.swHeadR{margin-left:auto;display:flex;align-items:center;gap:8px;flex:0 0 auto}
.swHeadFiles{display:inline-flex;gap:6px;align-items:center}.swHeadFiles:empty{display:none}
.swState{display:inline-flex;align-items:center;gap:6px;border-radius:999px;padding:3px 10px;font:700 9.5px var(--mono);letter-spacing:.08em;text-transform:uppercase;white-space:nowrap;background:var(--paper2);color:var(--ink70)}
.swState i{width:7px;height:7px;border-radius:50%;background:currentColor}
.swState.ready{background:var(--sageSoft);color:#3f5b3c}
.swState.done{background:var(--velvet);color:#f3ead7}
.swStateSeal{display:inline-flex;align-items:center;flex:0 0 auto;min-width:0}.swStateSeal:empty{display:none}
.swStateSeal .sealRow.sheetCutRow{margin:-6px 0}
.swIcon{display:inline-grid;place-items:center;width:32px;height:32px;border-radius:9px;border:1px solid transparent;background:transparent;color:var(--ink70);cursor:pointer}
.swIcon svg{width:16px;height:16px}
.swIcon:hover{background:var(--paper2);color:var(--ink)}
.swMenuWrap{position:relative}
.swMenu{position:absolute;right:0;top:calc(100% + 6px);z-index:5;min-width:230px;background:var(--card);border:1px solid var(--line);border-radius:12px;box-shadow:0 18px 50px rgba(30,26,20,.18);padding:6px;display:grid;gap:1px;transform-origin:top right}
.swMenu[hidden]{display:none}
.swMenu button,.swMenu a{display:flex;align-items:center;gap:8px;width:100%;text-align:left;border:0;background:transparent;border-radius:8px;padding:8px 10px;font:13px var(--sans);color:var(--ink);text-decoration:none;cursor:pointer}
.swMenu button:hover,.swMenu a:hover{background:var(--paper2)}
.swMenu button:disabled{color:var(--ink25);cursor:default;background:transparent}
.swMenu .sep{height:1px;background:var(--line);margin:4px 6px}
.swMenu .danger{color:var(--clay)}
.swMenu small{margin-left:auto;font:10px var(--mono);color:var(--ink45)}
.swMenu .swPass{display:flex;gap:6px;padding:6px}
.swMenu .swPass input{flex:1;min-width:0;border:1px solid var(--line);border-radius:8px;padding:6px 8px;font:12.5px var(--sans)}
.swBody{display:grid;grid-template-columns:minmax(0,1fr) 380px;min-height:0}
.swStage{display:grid;grid-template-rows:minmax(0,1fr) auto;min-width:0;min-height:0;background:var(--paper)}
.swPlateBox{position:relative;min-height:0;display:grid;place-items:center;padding:14px 16px 8px;overflow:hidden;perspective:1600px}
.swPlate{position:relative;border-radius:10px;box-shadow:0 1px 2px rgba(30,26,20,.06),0 12px 34px rgba(30,26,20,.10);background:#fffefb;overflow:hidden;touch-action:none}
.swPlate canvas,.swPlate img.swPv{position:absolute;inset:0;width:100%;height:100%;display:block}
.swPlate img.swPv{object-fit:fill;transition:opacity .35s ease}
.swPlate canvas.swBase{transition:opacity .35s ease}
.swPlate canvas.swFx{cursor:default}
.swPlate.onCharm canvas.swFx{cursor:pointer}
.swVeil{position:absolute;left:50%;bottom:14px;transform:translateX(-50%);display:inline-flex;align-items:center;gap:8px;background:rgba(34,31,27,.86);color:#f3efe6;border-radius:999px;padding:6px 13px 6px 10px;font:12px var(--sans);box-shadow:0 8px 24px rgba(0,0,0,.18);transition:opacity .2s,transform .2s;pointer-events:none;white-space:nowrap}
.swVeil[hidden]{display:inline-flex;opacity:0;transform:translate(-50%,6px)}
.swVeil .owSpin{border-color:rgba(255,255,255,.25);border-top-color:#fff}
.swTip{position:absolute;left:0;top:0;pointer-events:none;background:rgba(28,26,23,.94);color:#f6f1e6;border-radius:10px;padding:7px 10px 8px;min-width:120px;box-shadow:0 10px 28px rgba(0,0,0,.22);opacity:0;transition:opacity .08s linear;z-index:3}
.swTip.on{opacity:1}
.swTip b{display:block;font:600 15px var(--mono);letter-spacing:.02em}
.swTip span{display:block;font:11px var(--sans);color:#cdc4b2;margin-top:1px;white-space:nowrap}
.swTip em{display:flex;align-items:center;gap:6px;font:normal 10.5px var(--sans);color:#e8d9b0;margin-top:4px;white-space:nowrap}
.swTip em i{width:7px;height:7px;border-radius:50%;background:var(--c,#caa861)}
/* the strip on one line (Paul, 18 Oct 2026: "Remove the '1336 mm free' and condense some of this UI so that everything easily fits on
   one line"; the Back · engraving switch ran off its end): tighter gaps and smaller pills; the counts on the left, the engraving and the
   switches together on the right (.swStripR). A window too narrow for both takes them onto a second line whole, still to the right, and
   never clips a word. */
.swStrip{display:flex;flex-wrap:wrap;align-items:center;column-gap:10px;row-gap:5px;padding:6px 14px 8px;font:11px var(--sans);color:var(--ink45);min-width:0;white-space:nowrap;min-height:30px}
.swStripR{display:flex;flex-wrap:wrap;align-items:center;justify-content:flex-end;column-gap:8px;row-gap:5px;margin-left:auto;min-width:0}
.swStrip .swToggle{margin:-3px 0}
.swStrip .spin{width:10px;height:10px;flex:0 0 10px;border:2px solid var(--line);border-top-color:var(--gold2);border-radius:50%;animation:swSpin .8s linear infinite}
.swStrip b{font:600 11.5px var(--mono);color:var(--ink)}
.swLegend{display:inline-flex;align-items:center;gap:5px}
.swLegend i{width:8px;height:8px;border-radius:50%;background:var(--clay);box-shadow:0 0 0 2px #fff,0 0 0 3px rgba(0,0,0,.08)}
.swLegend i.ok{background:var(--sage)}
.swLegend i.freed{background:transparent;border:1.5px dashed var(--clay);box-shadow:none;border-radius:3px}
.swToggle{border:1px solid var(--line);background:var(--card);border-radius:999px;padding:2px 8px;font:600 10.5px var(--sans);color:var(--ink70);cursor:pointer}
.swToggle[aria-pressed=true]{background:var(--claySoft);border-color:#e7b9aa;color:#8a3a26}
.swSide{position:relative;border-left:1px solid var(--line);background:var(--card);min-width:0;min-height:0;overflow:hidden}
.swPane{position:absolute;inset:0;display:grid;grid-template-rows:auto minmax(0,1fr) auto;grid-template-columns:minmax(0,1fr);min-height:0}
.swPane[hidden]{display:none}
.swPane[data-pane=sheet]{grid-template-rows:auto auto auto minmax(72px,1fr) auto}
.swPane[data-pane=sheet]>.swPaneHead{grid-row:1}.swPane[data-pane=sheet]>[data-r=work]{grid-row:2}.swPane[data-pane=sheet]>[data-r=fill]{grid-row:3}.swPane[data-pane=sheet]>.swScroll{grid-row:4}.swPane[data-pane=sheet]>.swFoot{grid-row:5}
.swPaneHead{padding:12px 14px 10px;border-bottom:1px solid var(--line2);display:grid;gap:9px}
.swFind{position:relative}
.swFind svg{position:absolute;left:10px;top:50%;width:14px;height:14px;transform:translateY(-50%);color:var(--ink45)}
.swFind input{width:100%;border:1px solid var(--line);border-radius:9px;padding:7px 10px 7px 30px;font:13px var(--sans);background:var(--card2);color:var(--ink)}
.swFind input:focus{outline:2px solid rgba(74,107,120,.35);border-color:var(--slate);background:var(--card)}
.swSeg{display:flex;gap:3px;background:var(--paper2);border-radius:9px;padding:3px;min-width:0}
.swSeg[hidden]{display:none}
.swSeg button{flex:1 1 0;min-width:0;overflow:hidden;text-overflow:ellipsis;border:0;background:transparent;border-radius:7px;padding:5px 6px;font:600 11.5px var(--sans);color:var(--ink70);cursor:pointer;white-space:nowrap}
.swSeg button i{font-style:normal;font:600 10px var(--mono);color:var(--ink45);margin-left:4px}
.swSeg button[aria-pressed=true]{background:var(--card);color:var(--ink);box-shadow:0 1px 2px rgba(30,26,20,.10)}
.swScroll{overflow:auto;min-height:0;overscroll-behavior:contain}
.swOrders{list-style:none;margin:0;padding:6px 8px 10px}
.swOrd{display:grid;grid-template-columns:auto minmax(0,1fr) auto;align-items:center;gap:4px 10px;padding:8px 10px;border-radius:10px;cursor:pointer;transition:background .12s}
.swOrd:hover,.swOrd.hot{background:var(--goldSoft)}
.swOrd .no{font:600 13px var(--mono);color:var(--ink)}
.swOrd .what{font:11.5px var(--sans);color:var(--ink45);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.swOrd .tags{display:flex;align-items:center;gap:4px;justify-content:flex-end}
.swSeals{grid-column:1/-1;display:block;min-width:0}.swSeals .sealTravelSeal{padding:2px 6px 2px 2px}.swSeals .stWords{font-size:7.5px}.swSeals .stWords b{font-size:8.5px}
.swTag{display:inline-flex;align-items:center;gap:4px;border-radius:999px;padding:1px 7px;font:600 10px var(--mono);white-space:nowrap;background:var(--paper2);color:var(--ink70)}
.swTag i{width:7px;height:7px;border-radius:50%;background:var(--c)}
.swTag.eng{background:var(--claySoft);color:#8a3a26}
.swTag.engOk{background:var(--sageSoft);color:#3f5b3c}
.swTag.eng::before,.swTag.engOk::before{content:"";width:6px;height:6px;border-radius:50%;background:currentColor}
.swTag.cust{background:#efe8f6;color:#5d3f82}
.swNone{padding:28px 18px;text-align:center;color:var(--ink45);font-size:12.5px}
.swFoot{border-top:1px solid var(--line2);padding:10px 14px 12px;display:grid;gap:10px;background:var(--card2)}
.swFoot .row{display:flex;align-items:center;gap:10px;min-width:0}
.swFoot .fLabel{margin:0}
.swFiles{display:flex;flex-wrap:wrap;gap:6px}
.swFiles a.btn{text-decoration:none}
.swQr{position:relative;display:flex;align-items:center;gap:12px}
.swQr .qrTile{width:72px;height:72px}
.swQr .qrTile img{width:112px}
.swQr .cap{display:grid;gap:1px;font:11px var(--sans);color:var(--ink45)}
.swQr .cap b{font:600 12px var(--sans);color:var(--ink70)}
.swQr .busy{display:none;position:absolute;left:0;top:0;width:72px;height:72px;border-radius:6px;background:rgba(255,254,251,.82);place-items:center}
.swQr.remaking .busy{display:grid}
.swQr [data-r2=release]{margin-left:auto;flex:none}
.swNav{display:flex;align-items:center;gap:6px;padding:8px 10px;border-bottom:1px solid var(--line2)}
.swNav .swBackBtn{display:inline-flex;align-items:center;gap:4px;border:0;background:transparent;border-radius:8px;padding:5px 8px 5px 4px;font:600 12.5px var(--sans);color:var(--ink70);cursor:pointer}
.swNav .swBackBtn svg{width:15px;height:15px}
.swNav .swBackBtn:hover{background:var(--paper2);color:var(--ink)}
.swNav .pos{display:none}
.swNav .swPieceFind{flex:1;min-width:70px;max-width:190px;margin-left:auto}
.swNav .swPieceFind input{padding-top:4px;padding-bottom:4px;font-size:12px;background:transparent;border-color:transparent}
.swNav .swPieceFind input:focus{border-color:var(--line)}
.swOrd.orderMatch{background:var(--goldSoft);box-shadow:inset 2px 0 var(--gold2)}
.swNav .swIcon{width:28px;height:28px}
.swDetail{padding:14px 16px 18px;display:grid;gap:16px;align-content:start}
.swOrderHead{display:grid;gap:3px}
.swOrderHead .rid{font:600 22px var(--mono);letter-spacing:.01em;color:var(--ink)}
.swOrdTop{display:flex;align-items:center;gap:10px;min-width:0}
.swOrdTop .rid{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.swOrdTop .swOpenOrd{margin-left:auto;flex:none;display:inline-flex;align-items:center;gap:5px;padding:3px 8px 3px 9px}
.swOrdTop .swOpenOrd svg{width:13px;height:13px}
.swOrderHead .who{font:12px var(--sans);color:var(--ink45)}
.swSaid{margin-top:6px;font:13px/1.45 var(--serif);color:var(--ink70);border-left:2px solid var(--goldLine);padding:1px 0 1px 9px;white-space:pre-wrap;overflow-wrap:anywhere}
.swPiece{display:grid;grid-template-columns:92px minmax(0,1fr);gap:12px;align-items:center}
.swThumbBox{position:relative;display:block;width:92px;height:92px;box-sizing:border-box;border:1px solid var(--line);border-radius:11px;background:#fff;overflow:hidden}
.swThumb{width:100%;height:100%;display:block;object-fit:contain}
.swPiece .facts{display:grid;gap:3px;min-width:0}
.swPiece .facts b{font:600 13px var(--mono);overflow-wrap:anywhere}
.swPiece .facts span{font:12px var(--sans);color:var(--ink70)}
.swPiece .facts em{font-style:normal;font:12px var(--serif);color:var(--ink);background:var(--paper2);border-radius:6px;padding:2px 7px;justify-self:start;max-width:100%;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.swSection{display:grid;gap:8px}
.swSection>.fLabel{margin:0}
.swTrail{list-style:none;margin:0;padding:0;display:grid;gap:4px}
.swTrail li{display:grid;grid-template-columns:auto minmax(0,1fr) auto;align-items:center;gap:8px;border:1px solid var(--line2);border-radius:10px;padding:7px 9px;cursor:pointer;transition:background .12s,border-color .12s}
.swTrail li:hover{background:var(--paper2)}
.swTrail li.cur{border-color:var(--gold2);background:var(--goldSoft);cursor:default}
.swTrail li.off{cursor:default;opacity:.8}
.swTrail .sku{font:600 12px var(--mono);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.swTrail .sku small{font:11px var(--sans);color:var(--ink45);margin-left:6px}
.swTrail .where{display:inline-flex;align-items:center;gap:5px;font:11px var(--sans);color:var(--ink70);white-space:nowrap}
.swTrail .where i{width:8px;height:8px;border-radius:50%;background:var(--c)}
.swTrail .where svg{width:13px;height:13px;color:var(--ink45)}
.swTrail .n{font:600 10px var(--mono);color:var(--ink45);width:18px;text-align:center}
.swTrail .sku small.side{font:600 10px var(--mono);color:#6b5120;background:var(--goldSoft);border-radius:999px;padding:1px 7px;letter-spacing:.02em}
.swPairNote{display:grid;gap:3px;margin:0 0 7px;padding:7px 10px;border-radius:10px;border:1px solid var(--gold2);background:var(--goldSoft);font:12px/1.35 var(--sans);color:var(--ink)}
.swPairNote[hidden]{display:none}
.swPairNote .btn{justify-self:start;margin-top:3px}
.swMsgs{border:1px solid var(--line);border-radius:12px;overflow:hidden;display:flex;flex-direction:column;height:380px;background:var(--paper)}
.swMsgs .owTabs{background:var(--card)}
.swMsgs>div:not(.owTabs){flex:1 1 auto;min-height:0;display:flex;flex-direction:column}
.swMsgs>div[hidden]{display:none!important}
.swMsgs .cmEng{flex:1 1 auto;min-height:0}
.swWait{display:flex;align-items:center;gap:8px;font:12px var(--sans);color:var(--ink45)}
.swReturn{display:inline-flex;align-items:center;gap:6px;margin-left:8px;height:30px;flex:0 1 auto;min-width:0;background:var(--velvet);color:#f6f1e6;border-radius:999px;padding:3px 4px 3px 3px;box-shadow:0 6px 18px rgba(20,16,10,.22);font:12px var(--sans);animation:swDrop .34s ${EASE} both;white-space:nowrap}
.swReturn[hidden]{display:none}
@keyframes swDrop{from{opacity:0;transform:translateY(-8px) scale(.94)}}
.swReturn button{border:0;cursor:pointer;font:600 12px var(--sans)}
.swReturn .go{display:inline-flex;align-items:center;gap:5px;background:var(--gold2);color:#2a2013;border-radius:999px;padding:4px 11px 4px 7px;min-width:0}
.swReturn .go svg{width:13px;height:13px;flex:none}
.swReturn .st{display:inline-flex;align-items:center;gap:6px;color:#cdc4b2;min-width:0;overflow:hidden;text-overflow:ellipsis}
.swReturn .st i{width:7px;height:7px;border-radius:50%;background:var(--clay);flex:none;animation:swBeat 1.6s ease-in-out infinite}
@keyframes swBeat{50%{opacity:.35}}
.swReturn.ok .st{color:#cfe6c9}.swReturn.ok .st i{background:#7fb877;animation:none}
.swReturn .x{background:transparent;color:#ada393;width:24px;height:24px;border-radius:50%;display:grid;place-items:center;flex:none}
.swReturn .x:hover{background:rgba(255,255,255,.1);color:#fff}
.swReturn .x svg{width:12px;height:12px}
.swOffBtn{justify-self:start;display:inline-flex;align-items:center;gap:6px;border:1px solid var(--line);background:var(--card);color:var(--ink70);border-radius:999px;padding:4px 11px 4px 9px;font:500 12px var(--sans);cursor:pointer;transition:border-color .12s,color .12s,background .12s}
.swOffBtn:hover{border-color:#e7b9aa;color:#8a3a26;background:var(--claySoft)}
.swOffBtn svg{width:14px;height:14px}
.swOff{border:1px solid #e7b9aa;border-radius:12px;background:linear-gradient(0deg,rgba(244,227,220,.28),rgba(244,227,220,.28)),var(--card);padding:11px 12px;display:grid;gap:10px;animation:swDrop .22s cubic-bezier(.2,.8,.2,1) both}
.swOff h4{margin:0;font:600 13px var(--sans);color:var(--ink)}
.swOff .pick{display:grid;gap:6px}
.swOff label.opt{display:grid;grid-template-columns:auto minmax(0,1fr);gap:2px 9px;align-items:start;border:1px solid var(--line2);border-radius:10px;padding:8px 10px;background:var(--card);cursor:pointer;transition:border-color .12s,box-shadow .12s}
.swOff label.opt:has(input:checked){border-color:#c98a74;box-shadow:0 0 0 2px rgba(176,86,63,.12)}
.swOff label.opt input{margin:2px 0 0;accent-color:var(--clay)}
.swOff label.opt b{font:600 12.5px var(--sans)}
.swOff label.opt small{grid-column:2;font:11.5px/1.4 var(--sans);color:var(--ink45)}
.swOff .why{display:flex;flex-wrap:wrap;gap:6px;align-items:center}
.swOff .why .fLabel{margin:0 4px 0 0}
.swOff .why button{border:1px solid var(--line);background:var(--card);border-radius:999px;padding:3px 10px;font:12px var(--sans);color:var(--ink70);cursor:pointer}
.swOff .why button[aria-pressed=true]{border-color:#c98a74;background:var(--claySoft);color:#8a3a26}
.swOff .stay{font:11.5px/1.45 var(--sans);color:#8a3a26;background:rgba(255,255,255,.6);border-radius:8px;padding:6px 9px}
.swOff .note{font:11.5px/1.45 var(--sans);color:var(--ink45)}
.swOff .acts{display:flex;gap:8px;align-items:center}
.swOff .acts .btn{display:inline-flex;align-items:center;gap:6px}
.swWork{border:1px solid var(--line);border-radius:12px;background:var(--card);padding:10px 12px;display:grid;gap:7px;animation:swDrop .22s cubic-bezier(.2,.8,.2,1) both}
.swWork h4{margin:0;font:600 13px var(--sans);display:flex;align-items:center;gap:8px}
.swWork ol{list-style:none;margin:0;padding:0;display:grid;gap:5px}
.swWork li{display:grid;grid-template-columns:16px minmax(0,1fr);gap:8px;align-items:center;font:12px/1.4 var(--sans);color:var(--ink45)}
.swWork li i{width:14px;height:14px;border-radius:50%;border:1.5px solid var(--line);display:grid;place-items:center}
.swWork li.now{color:var(--ink)}
.swWork li.now i{border-color:var(--gold2);border-top-color:transparent;animation:swSpin .8s linear infinite}
.swWork li.ok{color:var(--ink70)}
.swWork li.ok i{border-color:var(--sage);background:var(--sage)}
.swWork li.ok i::after{content:"";width:6px;height:3px;border:solid #fff;border-width:0 0 1.5px 1.5px;transform:translateY(-1px) rotate(-45deg)}
.swWork li.bad{color:#8a3a26}
.swWork li.bad i{border-color:var(--clay);background:var(--clay)}
.swWork .note{font:11.5px/1.45 var(--sans);color:var(--ink45)}
.swWork.done{border-color:#b9cdb5;background:linear-gradient(0deg,rgba(221,233,218,.35),rgba(221,233,218,.35)),var(--card)}
.swWork.failed{border-color:#e7b9aa}
.swSheetMsg{margin:10px 14px 0}
.swSheetMsg[hidden]{display:none}
.swName{position:absolute;left:10px;right:10px;top:10px;z-index:6;display:flex;align-items:center;gap:6px;padding:6px;background:var(--card);border:1px solid var(--line);border-radius:12px;box-shadow:0 12px 30px rgba(0,0,0,.14);font:12px var(--sans);color:var(--ink70);animation:swDrop .22s ${EASE} both}
.swName[hidden]{display:none}
.swName input{flex:1;min-width:0;border:1px solid var(--line);border-radius:8px;padding:5px 8px;font:13px var(--sans);background:var(--card2);color:var(--ink)}
.swName input:focus{outline:2px solid rgba(74,107,120,.35);border-color:var(--slate);background:var(--card)}
.swName .swIcon{width:26px;height:26px}.swName .swIcon svg{width:12px;height:12px}
.swName .swAsk{flex:1;min-width:0;padding:0 4px;color:var(--ink);line-height:1.35}
/* a long step list or suggestion list scrolls in its own box: the orders list below always keeps room (1280×720 and the stacked layout) */
.swPane[data-pane=sheet]>.swSheetMsg{max-height:30vh;overflow:hidden auto;overscroll-behavior:contain;border-radius:12px}
.swPane[data-pane=sheet]:has(>[data-r=work]:not([hidden])):has(>[data-r=fill]:not([hidden]))>.swSheetMsg{max-height:21vh}
.swOff .then{display:flex;flex-wrap:wrap;gap:6px;align-items:center}
.swOff .then .fLabel{margin:0 4px 0 0}
.swOff .then button{display:inline-flex;align-items:center;gap:6px;border:1px solid var(--line);background:var(--card);border-radius:999px;padding:4px 11px 4px 9px;font:500 12px var(--sans);color:var(--ink70);cursor:pointer;transition:border-color .12s,background .12s,color .12s}
.swOff .then button svg{width:13px;height:13px}
.swOff .then button[data-then=hold][aria-checked=true]{border-color:var(--slate);background:var(--slateSoft);color:#2f4a55}
.swOff .then button[data-then=cancel][aria-checked=true]{border-color:#c98a74;background:var(--claySoft);color:#8a3a26}
.swOff .then button:disabled{opacity:.45;cursor:not-allowed}
.swOff .acts .btn svg{width:13px;height:13px}
.swNote{width:100%;box-sizing:border-box;border:1px solid var(--line);border-radius:9px;padding:6px 9px;font:12.5px var(--sans);background:var(--card);color:var(--ink)}
.swNote:focus{outline:2px solid rgba(74,107,120,.3);border-color:var(--slate)}
.swFill{border:1px solid #b9cdb5;border-radius:12px;background:linear-gradient(0deg,rgba(221,233,218,.28),rgba(221,233,218,.28)),var(--card);padding:8px 8px 7px 12px;display:grid;gap:6px;animation:swDrop .24s ${EASE} both}
.swFill h4{margin:0;display:flex;align-items:center;gap:7px;font:600 13px var(--sans);color:var(--ink);min-height:24px}
.swFill h4 svg{width:15px;height:15px;color:var(--sage);flex:none}
.swFill h4 small{font:500 10.5px var(--sans);color:var(--ink45)}
.swFill h4 .swIcon{margin-left:auto;width:24px;height:24px}
.swFill h4 .swIcon svg{width:12px;height:12px;color:var(--ink45)}
.swFill ol{list-style:none;margin:0 0 0 -8px;padding:0;display:grid;gap:2px}
.swFill li{display:grid;grid-template-columns:44px minmax(0,1fr) auto;gap:9px;align-items:center;padding:4px 4px 4px 4px;border-radius:9px;transition:background .12s;animation:swDrop .26s ${EASE} both;animation-delay:calc(var(--i) * 45ms)}
.swFill li:hover{background:rgba(95,122,91,.11)}
.swFill .th{width:44px;height:44px;border:1px solid var(--line2);border-radius:8px;background:#fff}
.swFill .t{display:grid;min-width:0;line-height:1.3}
.swFill .t b{font:600 12.5px var(--mono);color:var(--ink)}
.swFill .t small{font:11px var(--sans);color:var(--ink45);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.swFill .note{font:11.5px/1.45 var(--sans);color:var(--ink45)}
.swFill h4 [data-fl=all]{margin-left:auto;flex:none;animation:swDrop .24s ${EASE} both}.swFill h4 [data-fl=all]+.swIcon{margin-left:0}
.swHeld{display:grid;gap:5px;padding:9px 10px;border-radius:10px;border:1px solid var(--line2);margin:0 0 6px;background:var(--card);animation:swDrop .22s ${EASE} both}
.swHeld .top{display:flex;align-items:baseline;gap:8px;min-width:0}
.swHeld .no{font:600 13px var(--mono);color:var(--ink)}
.swHeld .what{font:11.5px var(--sans);color:var(--ink45);white-space:nowrap;overflow:hidden;text-overflow:ellipsis;min-width:0;flex:1}
.swHeld .when{font:10.5px var(--mono);color:var(--ink45);flex:none}
.swHeld .why{font:11.5px/1.4 var(--sans);color:var(--ink70);display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}
.swHeld .acts{display:flex;gap:6px;align-items:center;flex-wrap:wrap}
.swHeld .acts.confirm .swNote{flex:1 1 100%}
.swChip[data-freed]::after{content:"";position:absolute;left:-2px;bottom:-2px;width:7px;height:7px;border-radius:2px;border:1.5px dashed var(--clay);background:var(--card)}
/* (the Orders tab's Cancelled list is styled with the Orders tab, in charm-nest-1.html) */
.swFindRow{display:flex;gap:6px;align-items:center}.swFindRow .swFind{flex:1;min-width:0}.swFindRow .swIcon[hidden]{display:none}
.swFill .a{display:flex;align-items:center;gap:3px}
.swFill .a .swIcon{width:26px;height:26px;border-radius:8px}.swFill .a .swIcon svg{width:14px;height:14px}
.swFill .a .swWait svg{width:13px;height:13px;color:var(--sage)}
.swFill .miss{font:11px var(--sans);color:var(--clay);margin-right:2px}
.swFill li.on{background:rgba(95,122,91,.14)}
.swAdd .swFind input{padding:5px 9px 5px 28px;font-size:12.5px}
.swElse{display:grid;gap:5px;margin-top:10px;justify-items:center}.swElse .btn{gap:6px}.swElse .btn svg{width:12px;height:12px}.swElse small{color:var(--ink45);font-weight:400;margin-left:4px}
.swHand{position:absolute;left:50%;bottom:14px;transform:translateX(-50%);display:flex;align-items:center;gap:4px;background:rgba(34,31,27,.92);color:#f3efe6;border-radius:999px;padding:5px 6px 5px 14px;font:12px var(--sans);box-shadow:0 8px 24px rgba(0,0,0,.2);z-index:4;white-space:nowrap;max-width:calc(100% - 24px);animation:swHandIn .22s ${EASE} both}
@keyframes swHandIn{from{opacity:0;transform:translate(-50%,8px)}}
.swHand[hidden]{display:none}
.swHand .t{display:grid;line-height:1.2;margin-right:6px}.swHand .t b{font:600 12.5px var(--mono)}.swHand .t small{font:10.5px var(--sans);color:#cdc4b2}
.swHand .swIcon{width:28px;height:28px;color:#e9e2d4}.swHand .swIcon:hover{background:rgba(255,255,255,.12);color:#fff}
.swHand .k{color:#cdc4b2;font-size:11.5px;padding:0 6px;overflow:hidden;text-overflow:ellipsis;min-width:0}.swHand .k.bad{color:#f0a58e}
.swHand .btn{color:#f3efe6;border-color:rgba(255,255,255,.22);background:transparent}.swHand .btn:hover{background:rgba(255,255,255,.1)}
.swPlate.hand canvas.swFx{cursor:move}
/* Manual Control (Paul, 18 Oct 2026; 10K and 14K only): the switch in the header, and the bar on the plate while it is on (the by-hand bar's look) */
.swManual{display:inline-flex;align-items:center;gap:6px;height:28px;border:1px solid var(--line);background:var(--card);border-radius:999px;padding:0 12px 0 9px;font:600 12px var(--sans);color:var(--ink70);cursor:pointer;white-space:nowrap;transition:background .15s,border-color .15s,color .15s,box-shadow .2s}
.swManual svg{width:14px;height:14px;flex:none}
/* MCZOOM: the plate's zoom while Manual Control is on */
.swZoom{position:absolute;right:12px;top:10px;z-index:6;display:none;align-items:center;gap:2px;background:rgba(255,254,251,.95);border:1px solid var(--line);border-radius:999px;padding:2px;box-shadow:0 2px 8px rgba(30,26,20,.12);font:600 11.5px var(--sans);color:var(--ink)}
.swZoom.on{display:inline-flex}.swZoom button{all:unset;cursor:pointer;min-width:24px;height:24px;border-radius:999px;display:grid;place-items:center;padding:0 7px;box-sizing:border-box}
.swZoom button:hover{background:rgba(202,168,97,.2)}.swZoom button:focus-visible{outline:2px solid var(--gold2,#caa861)}.swZoom .pct{min-width:48px;text-align:center;font-variant-numeric:tabular-nums;color:var(--ink70);cursor:help}
.swPlate.canPan canvas{cursor:grab}.swPlate.panning canvas{cursor:grabbing!important}
.swManual:hover{background:var(--paper2);color:var(--ink)}
.swManual[aria-pressed=true]{background:var(--velvet);border-color:var(--velvet);color:#fff;box-shadow:0 0 0 3px rgba(202,168,97,.28)}
.swManual[aria-disabled=true]{color:var(--ink25);background:var(--card);cursor:default}
.swManual.busy svg{animation:swSpin .8s linear infinite}
.swManual[hidden]{display:none}
.swManual[data-unsaved]::after{content:attr(data-unsaved);margin-left:2px;font:500 10.5px var(--sans);opacity:.8}
.swHand.swMc{padding-left:12px}
.swHand.swMc .k.ok{color:#cfe6c9}
.swPlate.manual canvas.swFx{cursor:default}
.swPlate.mcDrag canvas.swFx{cursor:grabbing!important}
/* (MCFREE, Paul 20 Oct 2026: "Make it so these control vertices are always visible, even if they have to stick out beyond the bounds of the charm sheet"): the Manual
   Control tool (its frame, corner squares and turning knob) is drawn on its own layer over the whole stage, never clipped by the plate; and while a charm overlaps,
   the stage says so ("N charms overlap") */
.swMcTool{position:absolute;inset:0;width:100%;height:100%;display:block;pointer-events:none;z-index:6}
.swMcWarn{position:absolute;left:50%;bottom:8px;z-index:6;transform:translateX(-50%);display:inline-flex;align-items:center;gap:7px;max-width:min(560px,92%);padding:4px 12px 4px 9px;border:1px solid #e7b9aa;border-left:3px solid var(--clay,#b0563f);border-radius:999px;background:color-mix(in srgb,var(--card) 95%,transparent);box-shadow:0 4px 14px rgba(30,24,16,.12);font:600 11.5px/1.35 var(--sans);color:#8a3a26;pointer-events:none;-webkit-backdrop-filter:blur(8px);backdrop-filter:blur(8px)}
.swMcWarn::before{content:"";flex:0 0 9px;width:9px;height:9px;border-radius:50%;background:var(--clay,#b0563f)}
.swMcWarn small{font-weight:500;color:var(--ink70)}
.swMcWarn[hidden]{display:none}
/* (SIZECHIP, Paul 27 Oct 2026: "a persistent percentage of increase or reduction in size and a quick return to original size button near the Charm ... it cannot obstruct the view of the
   charm"): beside the frame of the charm in hand, outside it, while its size is not its original one */
.swMcSize{position:absolute;z-index:7;display:inline-flex;align-items:center;gap:1px;height:22px;padding:0 2px 0 7px;border:1px solid rgba(38,110,190,.5);border-radius:11px;background:rgba(255,254,251,.95);box-shadow:0 1px 3px rgba(31,25,18,.14);font:650 11px/1 var(--mono,ui-monospace,monospace);color:#1f5f9e;white-space:nowrap;pointer-events:auto;user-select:none}
.swMcSize[hidden]{display:none}
.swMcSize .r{display:inline-flex;align-items:center;justify-content:center;width:18px;height:18px;margin-left:3px;padding:0;border:0;border-radius:50%;background:transparent;color:inherit;font:600 13px/1 system-ui,sans-serif;cursor:pointer}
.swMcSize .r:hover,.swMcSize .r:focus-visible{background:rgba(38,110,190,.14);outline:none}
.swMcSize .r[hidden]{display:none}
.swPlate canvas.swFx:focus{outline:none}
/* motion (Paul, 27 Sep 20:09-20:24): the row about to leave is lit where it stands; a spot on the plate glows where a
   row lands (under the drawn charms); a flying candidate row keeps its panel's layout, as a card */
.swOrd.going{background:var(--goldSoft)}.swOrd.going.cancel{background:var(--claySoft)}
.swSpot{position:absolute;pointer-events:none;border-radius:50%;opacity:.6}
.mGhost.swFly{display:block;padding:0;border:0;border-radius:0;background:none;animation:none}.mGhost.swFly>li{background:var(--card);box-shadow:0 8px 22px rgba(40,30,20,.14);animation:none}
@keyframes swSpin{to{transform:rotate(360deg)}}
@media (max-width:980px){.swBody{grid-template-columns:minmax(0,1fr);grid-template-rows:minmax(300px,1fr) auto}.swSide{border-left:0;border-top:1px solid var(--line);min-height:46vh}.swBox{overflow:auto}.swSheets:not(.swPill){display:none}.swSheets.swPill{margin-left:0;padding-left:0;border-left:0}}
/* (a phone-width window with the sheets pill: the title and the pill cannot share a line with the status, the file menu and Close
   without one hiding the other, so the bar takes two lines: the title with its menu and Close, then the pill with the status; a sheet that was cut has its seal beside
   the status, which takes the same two lines, so the seal never pushes Close off the window) */
@media (max-width:600px){
.swHead:is(:has(>.swSheets.swPill:not([hidden])),:has(.swStateSeal:not(:empty))){flex-wrap:wrap;row-gap:6px;column-gap:8px}
.swHead:is(:has(>.swSheets.swPill:not([hidden])),:has(.swStateSeal:not(:empty)))::after{content:"";order:3;flex:0 0 100%;height:0}
.swHead:is(:has(>.swSheets.swPill:not([hidden])),:has(.swStateSeal:not(:empty)))>.swId{order:0;flex:1 1 0}
.swHead:is(:has(>.swSheets.swPill:not([hidden])),:has(.swStateSeal:not(:empty)))>.swHeadR{display:contents}
.swHead:is(:has(>.swSheets.swPill:not([hidden])),:has(.swStateSeal:not(:empty))) .swMenuWrap{order:1}
.swHead:is(:has(>.swSheets.swPill:not([hidden])),:has(.swStateSeal:not(:empty))) [data-r=close]{order:2}
.swHead:is(:has(>.swSheets.swPill:not([hidden])),:has(.swStateSeal:not(:empty)))>.swSheets{order:4}
.swHead:is(:has(>.swSheets.swPill:not([hidden])),:has(.swStateSeal:not(:empty))) .swState,.swHead:is(:has(>.swSheets.swPill:not([hidden])),:has(.swStateSeal:not(:empty))) .swStateSeal{order:5}
.swHead:is(:has(>.swSheets.swPill:not([hidden])),:has(.swStateSeal:not(:empty))) [data-r=done]{order:6}
}
@media (prefers-reduced-motion:reduce){dialog.sheetWin[open],dialog.sheetWin::backdrop{animation:swFade .16s ease backwards}dialog.sheetWin.closing,dialog.sheetWin.closing::backdrop{animation:swFadeOut .12s ease both}.swReturn,.swSkel i{animation:none}}
`;

  { const style = h("style"); style.textContent = STYLE; document.head.appendChild(style); }   // (the Orders tab's Cancelled list uses it too)

  /* ── state ── */
  const W = {
    dlg: null, el: {}, id: null, rec: null, live: null, st: null, pieces: [], byId: new Map(), byPool: new Map(), orders: new Map(),
    set: null, setSheets: [], sel: null, hover: null, view: "sheet", q: "", filter: "all", token: 0, geom: false, view0: null,
    k: 1, R: 0, dpr: 1, showBacks: true, face: "front", backs: null, backsAsked: false, backsWait: "", fx: [], raf: 0, pools: new Map(), trailFor: null, opAsked: new Set(), opMemo: null, opSub: null, opT: 0, from: null, ro: null, freed: [], work: null, fill: null, fillRun: 0, ghost: null, flow: null,
    // motion: orders leaving with the change in progress (rid → { how, keep }), orders drawn where they land until
    // their sheet is saved, the list's view last drawn, and how long a flight keeps the view it started from
    going: new Map(), landing: [], inbound: new Map(), listKey: null, listQ: null, stay: 0
  };

  function build() {
    if (W.dlg) return;
    const d = h("dialog", "sheetWin"); d.setAttribute("aria-label", "Sheet");
    d.innerHTML = `<div class="swBox" tabindex="-1" autofocus>
      <header class="swHead" data-r="headBar">
        <div class="swId"><span class="swMetal" data-r="metal"></span><div class="swTitle"><h3 data-r="title">Sheet</h3><span data-r="sub"></span></div></div>
        <nav class="swSheets" data-r="sheets" aria-label="Sheets in this set"></nav>
        <div class="swHeadR">
          <button type="button" class="swManual" data-r="manual" aria-pressed="false" hidden>${ICON.hand}<span>Manual Control</span></button>
          <span class="swState" data-r="state"><i></i><span></span></span><span class="swStateSeal" data-r="stateSeal"></span>
          <button class="btn ghost sm" data-r="done" hidden>Mark completed</button>
          <span class="swHeadFiles" data-r="headFiles"></span>
          <div class="swMenuWrap"><button class="swIcon" data-r="moreBtn" aria-haspopup="menu" aria-expanded="false" title="Files and more">${ICON.more}</button><div class="swMenu" data-r="menu" role="menu" hidden></div></div>
          <button class="swIcon" data-r="close" title="Close (Esc)" aria-label="Close">${ICON.close}</button>
        </div>
      </header>
      <div class="swBody">
        <section class="swStage" data-r="stage">
          <div class="swPlateBox" data-r="plateBox"><div class="swPlate" data-r="plate"><canvas class="swRule" data-r="rule"></canvas><img class="swPv" data-r="pv" alt="" crossorigin="anonymous"><canvas class="swBase" data-r="base"></canvas><canvas class="swFx" data-r="fx"></canvas><div class="swTip" data-r="tip"></div></div><canvas class="swMcTool" data-r="mcTool" aria-hidden="true"></canvas><div class="swMcWarn" data-r="mcWarn" role="status" aria-live="polite" hidden></div><div class="swMcSize" data-r="mcSize" hidden><span class="v" data-mcsz="v"></span><button type="button" class="r" data-mcsz="reset" title="Back to its original size (100%)" aria-label="Back to its original size, 100%">↺</button></div>
            <div class="swHand" data-r="hand" hidden></div><div class="swHand swMc" data-r="mcBar" role="status" hidden></div><div class="swVeil" data-r="veil" hidden><span class="owSpin"></span><span data-r="veilText">Opening the sheet…</span></div></div>
          <footer class="swStrip" data-r="strip"></footer>
        </section>
        <aside class="swSide" data-r="side">
          <div class="swName" data-r="name" role="group" aria-label="Your name" hidden></div>
          <div class="swSkel" data-r="skel" aria-hidden="true" hidden></div>
          <div class="swPane" data-pane="sheet">
            <div class="swPaneHead"><div class="swFindRow"><label class="swFind">${ICON.search}<input data-r="find" type="search" placeholder="Order # or SKU on this sheet" aria-label="Search orders on this sheet" autocomplete="off" spellcheck="false"></label><button type="button" class="swIcon" data-r="addBtn" title="Add an order to this sheet" aria-label="Add an order to this sheet" hidden>${ICON.add}</button></div><div class="swSeg" data-r="seg" role="group" aria-label="Show"></div></div>
            <div class="swSheetMsg rvhLine" data-r="hold" hidden></div>
            <div class="swSheetMsg" data-r="work" hidden></div>
            <div class="swSheetMsg" data-r="fill" hidden></div>
            <div class="swScroll"><ol class="swOrders" data-r="orders"></ol></div>
            <div class="swFoot" data-r="foot"></div>
          </div>
          <div class="swPane" data-pane="piece" hidden>
            <div class="swNav"><button class="swBackBtn" data-r="toSheet">${ICON.back}<span>All orders</span></button><label class="swFind swPieceFind">${ICON.search}<input data-r="findPiece" type="search" inputmode="numeric" placeholder="Order # on sheet" aria-label="Search order numbers on this sheet" autocomplete="off" spellcheck="false"></label><span class="pos" data-r="pos"></span><button class="swIcon" data-r="prev" title="Previous charm (←)" aria-label="Previous charm">${ICON.back}</button><button class="swIcon" data-r="next" title="Next charm (→)" aria-label="Next charm">${ICON.next}</button></div>
            <div class="swScroll" data-r="pieceScroll"><div class="swDetail" data-r="detail"></div></div>
            <div></div>
          </div>
        </aside>
      </div>
    </div>`;
    document.body.appendChild(d);
    W.dlg = d; d.querySelectorAll("[data-r]").forEach(n => { W.el[n.dataset.r] = n; });
    const E = W.el;
    E.close.onclick = () => close();
    // (Esc while the sheet is still flying in closes it: the view it was opening on has not been seen yet)
    d.addEventListener("cancel", e => { e.preventDefault(); if (closeSheetMenu()) return; if (!E.name.hidden) return hideName(); if (!E.menu.hidden) return menu(false); if (W.hand) return stopHand(); if (MC.on && (MC.drag || MC.sel)) return mcEsc(); if (W.add) return closeAdd(); if (window.CNZoomPan && tryDo(() => CNZoomPan.resetWithin(d))) return; if (W.view === "piece" && !(W.flip && !W.flip.landed)) return showSheetPane(); close(); });
    // (what was changed in here is read again by the order view: its copies of the saved sheets are dropped)
    d.addEventListener("close", () => { orderRecs.clear(); cleanup(); tryDo(() => window.CNLive && CNLive.close("laser")); });
    d.addEventListener("click", e => { if (e.target === d) close(); if (!E.menu.hidden && !e.target.closest(".swMenuWrap")) menu(false); });
    E.moreBtn.onclick = () => menu(E.menu.hidden);
    const search = input => {
      W.q=input.value.trim().toLowerCase();E.find.value=input.value;E.findPiece.value=input.value;
      W.hover=null;W.sel=null;W.fx=[];tip(null);
      if(W.view==='piece'){showSheetPane();E.find.focus({preventScroll:true});}
      else {renderOrders();paintFx();}
    };
    E.find.oninput=()=>search(E.find);
    E.findPiece.oninput=()=>search(E.findPiece);
    E.toSheet.onclick = () => showSheetPane();
    E.prev.onclick = () => step(-1);
    E.next.onclick = () => step(1);
    d.addEventListener("keydown", e => {
      if (e.target.closest("input,textarea,[contenteditable],.shmPanel")) return;
      if (MC.on && mcKey(e)) return;
      if (W.hand) {
        const turn = { "[": -10, "]": 10, "{": -2, "}": 2, r: 10, R: -10 }[e.key];
        if (turn) { e.preventDefault(); return handTurn(turn); }
        if (e.key === "Enter" && !e.target.closest(".swOpenOrd")) { e.preventDefault(); return handDrop(); }
      }
      if (W.view === "piece" && (e.key === "ArrowLeft" || e.key === "ArrowRight")) { e.preventDefault(); step(e.key === "ArrowLeft" ? -1 : 1); }
    });
    const fx = E.fx;
    fx.addEventListener("pointermove", e => { if (W.pan) { panMove(e); return; } W.pointer = e; if (!W.moveFrame) W.moveFrame = requestAnimationFrame(() => { W.moveFrame = 0; onMove(W.pointer); }); });
    fx.addEventListener("pointerleave", () => { if (!W.hand) { setHover(null); tip(null); } });
    fx.addEventListener("wheel", e => {
      if (!W.hand) { if (MC.on) mcWheel(e); return; }   // (MCZOOM, MIDPAN: in Manual Control Option + wheel zooms where the pointer is; the plain wheel moves a zoomed view)
      e.preventDefault();
      const h = W.hand; h.acc = (h.acc || 0) + (e.deltaY || e.deltaX);
      if (Math.abs(h.acc) >= 40 || e.deltaMode) { handTurn(Math.sign(h.acc) * (e.shiftKey ? 2 : 10)); h.acc = 0; }
    }, { passive: false });
    E.addBtn.onclick = () => openAdd("");
    // Manual Control: a press on a charm takes it (and moves it as the pointer moves), a press on its tool's handles turns or resizes it
    fx.addEventListener("pointerdown", e => { if (MC.on) { if (panStart(e)) return; mcDown(e); } });
    fx.addEventListener("pointerup", e => { if (W.pan) { panEnd(); return; } if (MC.drag) mcUp(e); });
    fx.addEventListener("pointercancel", () => { if (W.pan) { panEnd(); return; } if (MC.drag) mcCancel(); });
    // (MCZOOM: a double-click on a charm zooms to it; Space held lets a drag anywhere move the view)
    fx.addEventListener("dblclick", e => { if (!MC.on) return; const p = hitAt(e); if (p) { e.preventDefault(); zoomToPiece(p); } });
    const typing = t => !!t && (/^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName || "") || t.isContentEditable);
    window.addEventListener("keydown", e => { if (e.code !== "Space" || !MC.on || !zoomed() || !W.dlg || !W.dlg.open || typing(e.target)) return; e.preventDefault(); if (!W.space) { W.space = true; if (W.el.plate) W.el.plate.classList.add("canPan"); } }, true);
    window.addEventListener("keyup", e => { if (e.code === "Space" && W.space) { W.space = false; if (W.el.plate) W.el.plate.classList.toggle("canPan", zoomed() && !!MC.on); } }, true);
    // (MCFREE, Paul 20 Oct 2026: the tool's handles may stand outside the plate, over the stage round it, or over a dock: a press on one is taken here first, before the
    //  plate (and the sheet hop's own press on a charm) or a dock sees it; the drag then follows the plate's canvas, which holds the pointer, wherever it goes)
    E.plateBox.addEventListener("pointerdown", e => { if (MC.on && !MC.drag && !(e.button > 0) && mcHandleAt(e)) { e.stopPropagation(); mcDown(e); } }, true);
    // (MIDPAN, Paul 27 Nov 2026: "clicking the middle mouse scrolling button will engage panning irrespective of where the users mouse pointer is located on the sheet including on top of a charm"):
    //  the wheel button pressed anywhere over the plate, a charm, its tool's handles or the stage round it moves the zoomed view, taken here before the charm, the tool or the sheet hop sees it; never the browser's own autoscroll
    E.plateBox.addEventListener("pointerdown", e => { if (e.button !== 1 || !MC.on) return; e.preventDefault(); e.stopPropagation(); panStart(e); }, true);
    for (const ev of ["mousedown", "auxclick"]) E.plateBox.addEventListener(ev, e => { if (e.button === 1 && MC.on) e.preventDefault(); }, true);
    E.plateBox.addEventListener("pointermove", e => {
      if (!MC.on || MC.drag) return;
      const h = e.target === E.fx ? null : mcHandleAt(e), cur = h === "turn" ? "alias" : h === "size" ? "nwse-resize" : "";
      if (E.plateBox.style.cursor !== cur) E.plateBox.style.cursor = cur;
    });
    W.dlg.addEventListener("scroll", () => { if (MC.on && MC.sel) tryDo(mcToolPaint); }, true);
    E.manual.onclick = () => mcToggle();
    fx.addEventListener("click", e => { if (MC.on) return; if (W.hand) { onMove(e); return handDrop(); } const p = hitAt(e); if (p) selectPiece(p, { from: "canvas" }); else if (W.view === "piece") showSheetPane(); });
    // (not while the order view holds the window's place or it comes back: the plate is fitted once it is in place)
    W.ro = new ResizeObserver(() => { if (!W.dlg.open) return; if (W.away || W.coming) { W.refit = true; return; } fitPlate(); });
    W.ro.observe(E.plateBox);
  }

  /* ── motion (Paul, 27 Sep 20:09-20:24: "anytime things would disappear from my user screen due to clicking in action
     have to have a accompanied ... animation of what is actually happening and where things are being removed from and
     moved into ... fairly slow moving"). A row that leaves this window's lists is seen going where it went: a copy flies
     to the view that holds it now (On hold, All), or folds away where it stood when the order leaves the sorter; what
     stays glides into its room; a short note inside the window says what happened. An order placed on this sheet flies
     from its row onto the plate where it lands, and is drawn there until the sheet is saved with it. Only copies move:
     every change is saved at once, as before (charm-nest-motion.js). ── */
  const Mo = () => window.Motion || null;
  // (a note of the page would sit under this window, which is above the whole page: the window keeps its own)
  function swNote(anchor, spec) {
    const M = Mo(); if (!M || !W.dlg || !W.dlg.open) return null;
    const n = M.note(anchor, spec); if (!n) return null;
    if (n.parentNode !== W.dlg) W.dlg.appendChild(n);
    // (inside the window's edge: a note under something at the right would hang over the page beside it. Kept there
    // each time Motion places its notes again, as it does when another one closes)
    const ar = n.querySelector(".mNoteArrow");
    const fit = () => {
      if (!n.isConnected || !W.dlg.open) return;
      const d = W.dlg.getBoundingClientRect(), x = parseFloat(n.style.left) || 0, w = n.offsetWidth, over = Math.max(0, x + w - (d.right - 10));
      const v = over ? `${-over}px 0` : "", va = over && ar ? `${Math.max(0, Math.min(over, w - 20 - (parseFloat(ar.style.left) || 12)))}px 0` : "";
      if (n.style.translate !== v) n.style.translate = v;
      if (ar && ar.style.translate !== va) ar.style.translate = va;
    };
    new MutationObserver(fit).observe(n, { attributes: true, attributeFilter: ["style"] }); fit();
    return n;
  }
  // where a note about the whole list stands: under its first view, or under the search
  const listHead = () => (W.el.seg && !W.el.seg.hidden && W.el.seg.querySelector("[data-f]")) || (W.el.side && W.el.side.querySelector(".swFind svg"));
  const segBtn = f => () => (W.el.seg && !W.el.seg.hidden && W.el.seg.querySelector(`[data-f="${f}"]`)) || null;
  const rowFor = rid => W.el.orders.querySelector(`li[data-mkey="${CSS.escape("o:" + rid)}"],li[data-mkey="${CSS.escape("h:" + rid)}"]`);
  /** A still copy of a row where it stands (none while it is out of sight, or without Motion). */
  function copyOf(node) {
    const M = Mo(); if (!M || !node || !node.isConnected) return null;
    const r = node.getBoundingClientRect(); if (!r.width || !r.height) return null;
    const box = node.closest(".swScroll,.swSheetMsg"), c = box ? box.getBoundingClientRect() : null;
    if (c && (r.bottom <= c.top + 4 || r.top >= c.bottom - 4)) return null;
    return M.ghost(node, r, null, node);
  }
  /** The copy of a row whose order leaves the sorter folds shut where it stood, tinted clay, on the same curve as the
   *  rows below close up (so its lower edge meets the next row as it rises, instead of the rows sliding under it). */
  function fold(g, ms) {
    if (!g) return Promise.resolve();
    if (still() || !Mo()) { g.remove(); return Promise.resolve(); }
    ms = ms || Mo().T.slide;
    if (g._card) g._card.animate([{ backgroundColor: "#f4e3dc", offset: .18 }, { backgroundColor: "#f4e3dc" }], { duration: ms, fill: "forwards" });
    g.style.transformOrigin = "50% 0";
    const p = g.animate([{ opacity: 1, transform: "none", filter: "none" }, { opacity: .85, transform: "scale(.99,.5)", offset: .5 }, { opacity: 0, transform: "scale(.97,0)", filter: "blur(1px)" }], { duration: ms, easing: "cubic-bezier(.3,.1,.2,1)", fill: "forwards" }).finished.catch(() => {}).then(() => g.remove());
    // it moves with the list while a panel above it unfolds and pushes the list down
    const E = W.el, y0 = g._top0; let on = y0 != null;
    const tick = () => { if (!on) return; if (E.orders.getClientRects().length) g.style.translate = `0 ${E.orders.getBoundingClientRect().top - y0}px`; requestAnimationFrame(tick); };
    if (on) { requestAnimationFrame(tick); p.then(() => { on = false; }); }
    return p;
  }
  // what is above the orders list opens, closes or changes size without the list jumping: a panel (or the row of
  // views) that opens or grows unfolds to its height, pushing the list down as it goes; one that closes or shrinks
  // leaves the list where it stood, and the list glides up into the room (started before the rows' own glides are
  // measured, so the two add up)
  // (LOCAL, 28 Oct 2026: a window being opened afresh has no list to glide yet: nothing is measured, and no layout is forced while it is drawn; the page behind it is thousands of
  //  elements, and each forced layout of an opening cost 20 to 50 ms)
  function listTop() { const E = W.el; return W.view === "sheet" && !W.opening && W.dlg && W.dlg.open && Mo() && !still() && E.orders && E.orders.getClientRects().length ? E.orders.getBoundingClientRect().top : null; }
  function shiftFrom(t0) {
    if (t0 == null) return;
    const E = W.el; for (const a of E.orders.getAnimations()) if (a.id === "swShift") a.cancel();
    const dy = t0 - E.orders.getBoundingClientRect().top; if (Math.abs(dy) < 1) return;
    const a = E.orders.animate([{ transform: `translateY(${dy}px)` }, { transform: "none" }], { duration: Mo().T.slide, easing: "cubic-bezier(.3,.1,.2,1)" }); a.id = "swShift";
  }
  function steady(el, fn) {
    const t0 = listTop(); if (t0 == null || !el) return fn();
    const h0 = el.hidden ? 0 : el.getBoundingClientRect().height;
    fn();
    for (const a of el.getAnimations()) if (a.id === "swUnfold") a.cancel();
    const h1 = el.hidden ? 0 : el.getBoundingClientRect().height;
    if (h1 > h0 + 1) { const a = el.animate([{ height: h0 + "px", overflow: "hidden" }, { height: h1 + "px", overflow: "hidden" }], { duration: 620, easing: "cubic-bezier(.3,.1,.2,1)" }); a.id = "swUnfold"; }
    else shiftFrom(t0);
  }
  /** A row leaves a plain list now: the rows after it glide up into its room instead of jumping. */
  function closeGap(node) {
    const list = node.parentElement; if (!list) return;
    const rest = [...list.children].filter(n => n !== node), was = rest.map(n => n.getBoundingClientRect().top);
    node.remove(); if (still() || !Mo()) return;
    rest.forEach((n, i) => { const dy = was[i] - n.getBoundingClientRect().top; if (Math.abs(dy) > .5) n.animate([{ transform: `translateY(${dy}px)` }, { transform: "none" }], { duration: Mo().T.slide, easing: "cubic-bezier(.3,.1,.2,1)" }); });
  }
  /** The rows of the orders list, as one keyed update (Motion.reconcile): a row is named by its order, so a row drawn
   *  again under the same name glides to its new place instead of flashing; a row that left without a copy of its own
   *  fades where it stood; another view of the list fades in. */
  function putRows(html) {
    const E = W.el, t = document.createElement("template"); t.innerHTML = html;
    const nodes = [...t.content.children], key = W.id + "|" + W.filter, same = W.listKey === key && W.listQ === W.q;
    const swapped = !!W.listKey && W.listKey !== key && W.listKey.startsWith(W.id + "|");
    W.listKey = key; W.listQ = W.q;
    const M = Mo(); if (M) M.reconcile(E.orders, nodes, { animate: same, clip: E.orders.parentElement }); else E.orders.replaceChildren(...nodes);
    if (swapped) animate(E.orders, [{ opacity: 0 }, { opacity: 1 }], 300, { fill: "none" });
  }
  /** A take-off or a cancel: the order's row goes where the order went. From the charm's own pane the list slides back
   *  first with the row still in it, lit, and the row leaves once the list has settled; from the list it leaves at once.
   *  The note waits for both: the change is in (cue.done) and the copy has landed. */
  function offCue(rid, how, text) {
    if (!rid) return null;
    const fromPiece = W.view === "piece", cue = { rid, how, text, ok: false, down: false, said: false, dead: false, g: null };
    W.going.set(rid, { how, keep: fromPiece });
    if (!fromPiece) cue.g = lift(rid);
    cue.go = () => {
      if (!fromPiece) return send(cue);
      const li = rowFor(rid); if (li && W.view === "sheet") li.scrollIntoView({ block: "nearest" });
      setTimeout(() => {
        if (cue.dead) return;
        const e = W.going.get(rid); if (e) e.keep = false;
        if (W.dlg.open && W.view === "sheet" && W.rec) { cue.g = lift(rid); renderSheetPane(); }
        send(cue);
      }, still() ? 0 : 420);
    };
    cue.done = () => { cue.ok = true; say(cue); };
    // once the change has ended, what the lists say is the truth again
    cue.end = () => { const e = W.going.get(rid); if (e && e.how === how) W.going.delete(rid); };
    cue.fail = () => { cue.dead = cue.said = true; cue.end(); if (W.dlg && W.dlg.open && W.view === "sheet" && W.rec) renderSheetPane(); };
    return cue;
  }
  // the row of an order as it stands, copied; the row itself leaves with the list's next update when the order leaves
  // this list (a held order, or one with no piece left on this sheet), else it stays and only its copy goes
  function lift(rid) {
    const li = rowFor(rid), g = copyOf(li); if (!g) return null;
    g._leaves = li.classList.contains("swHeld") || !(W.orders.get(rid) || []).some(x => !x.gone);
    if (g._leaves) { li._mLeaving = true; li.style.visibility = "hidden"; g._top0 = W.el.orders.getBoundingClientRect().top; }
    // (the last one on hold: the list stays on On hold while it goes, and turns to All once it has gone)
    if (g._leaves && li.classList.contains("swHeld")) W.stay = Date.now() + 1600;
    return g;
  }
  function send(cue) {
    const g = cue.g, M = Mo(); cue.g = null;
    let p = Promise.resolve();
    if (cue.how === "hold") { const to = segBtn("hold"); if (g && M) p = M.fly(g, to, { plus: "+1" }); else if (M) M.pulse(to); }
    else if (g && g._leaves) p = fold(g);
    else if (g) g.remove();
    p.then(() => {
      if (W.stay) { W.stay = 0; if (W.dlg.open && W.view === "sheet" && W.rec && W.filter === "hold" && !heldOrders().length) renderSheetPane(); }
      cue.down = true; say(cue);
    });
  }
  function say(cue) {
    if (cue.said || !cue.ok || !cue.down) return; cue.said = true;
    const rid = cue.rid;
    if (cue.how === "hold") swNote(() => segBtn("hold")() || listHead(), { text: cue.text || `Order ${rid} is on hold`, actions: [{ label: "Show", title: "Show the orders on hold", fn: () => showFilter("hold") }] });
    else swNote(listHead, { text: `Order ${rid} cancelled · kept under Orders › Cancelled`, actions: window.Orders && Orders.showPile ? [{ label: "Show", title: "Open Orders › Cancelled", fn: () => close().then(() => { setMode("orders"); Orders.showPile("cancelled", rid); }) }] : [] });
  }
  function showFilter(f) { if (!W.dlg.open || !W.rec) return; W.filter = f; if (W.view !== "sheet") showSheetPane(); else renderSheetPane(); }
  /** A released order goes back in line: its row flies to All, and the note says what that means. The list stays on
   *  On hold until the copy has landed (the last one out then turns the list to All, where it landed). */
  function backInLine(li, rid) {
    const M = Mo(), g = W.view === "sheet" ? copyOf(li) : null, to = segBtn("all");
    const text = `Order ${rid} is back in line · the run places it on the next sheet that fits`;
    if (!g) { if (!swNote(listHead, { text })) toast(`Order ${rid} is back in line`, "ok", 5000); return; }
    li._mLeaving = true; li.style.visibility = "hidden";
    W.stay = Date.now() + M.T.fly + 600;
    M.fly(g, to, { plus: false }).then(() => {
      W.stay = 0; swNote(() => to() || listHead(), { text });
      if (W.dlg.open && W.view === "sheet" && W.rec && W.filter === "hold" && !heldOrders().length) renderSheetPane();
    });
  }
  /* an order placed on this sheet: its row flies onto the plate where it lands; the spot glows under the drawn charms,
     and the order is drawn there, in sage with a dashed edge, until the sheet is saved with it */
  function spotMark(spots) {
    if (!spots || !spots.length || !W.st || !W.dlg.open) return null;
    const k = W.k / W.dpr, R = OX() / W.dpr, RY = OY() / W.dpr; let x0 = 1e9, y0 = 1e9, x1 = -1e9, y1 = -1e9;
    for (const s of spots) { const c = s.c || {}, r = Math.max(+c.widthPt || 20, +c.heightPt || 20) / 2; x0 = Math.min(x0, s.cxPt - r); y0 = Math.min(y0, s.cyPt - r); x1 = Math.max(x1, s.cxPt + r); y1 = Math.max(y1, s.cyPt + r); }
    const m = h("i", "swSpot"); m.setAttribute("aria-hidden", "true");
    Object.assign(m.style, { left: R + (backFace() ? W.st.wPt - x1 : x0) * k + "px", top: RY + y0 * k + "px", width: Math.max(10, (x1 - x0) * k) + "px", height: Math.max(10, (y1 - y0) * k) + "px" });
    W.el.plate.insertBefore(m, W.el.fx); setTimeout(() => m.remove(), 6000);
    return m;
  }
  const ring = () => { if (still()) return paintFx(); W.fx.push({ kind: "land", t0: performance.now(), ms: 1100 }); fxLoop(); };
  // o.draw: drawn where it lands until saved (not when the nest picks the spot itself); o.now: drawn at once (it was
  // put there by hand); o.delay: several rows leave one after another
  function landRow(li, spots, rid, o = {}) {
    const l = o.draw ? { rid, sheet: W.id, spots, t0: performance.now(), shown: !!o.now } : null;
    if (l) { W.landing = W.landing.filter(x => x.rid !== rid).concat(l); if (l.shown) ring(); }
    const M = Mo(), m = spotMark(spots), g = m ? copyOf(li) : null;
    const down = () => { if (l && !l.shown && W.landing.includes(l)) { l.shown = true; l.t0 = performance.now(); ring(); } };
    if (!M || !g) { if (M && m) M.pulse(m); down(); return; }
    g.classList.add("swFill", "swFly");
    const f = { g, m }; W.inbound.set(rid, f);
    setTimeout(() => { if (f.off) return g.remove(); M.fly(g, m, { plus: false }).then(() => { if (W.inbound.get(rid) === f) W.inbound.delete(rid); down(); }); }, o.delay || 0);
  }
  // an order that did not go in: it is not drawn as landed, and a copy still on its way fades where it is
  function unland(rid) {
    const f = W.inbound.get(rid); if (f) { W.inbound.delete(rid); f.off = true; f.m && f.m.remove(); if (f.g.isConnected) f.g.animate([{ opacity: 0 }], { duration: 320, fill: "forwards" }); }
    const n = W.landing.length; W.landing = W.landing.filter(l => l.rid !== rid); if (n !== W.landing.length && W.dlg && W.dlg.open) paintFx();
  }
  function paintLanding(ctx, now) {
    if (!W.landing.length || !W.st) return;
    const k = W.k, t1 = now || performance.now();
    for (const l of W.landing) {
      if (!l.shown || l.sheet !== W.id) continue;
      const t = still() ? 1 : Math.min(1, (t1 - l.t0) / 1100);
      for (const s of l.spots) {
        const x = { p: { cxPt: s.cxPt, cyPt: s.cyPt, angle: s.angle, scale: 1 }, c: s.c }; if (!x.c) continue;
        withPiece(ctx, x, () => {
          ctx.globalAlpha = Math.min(1, .3 + t * 2);
          ctx.fillStyle = "rgba(95,122,91,.22)"; outlinePath(ctx, x, true); ctx.fill("evenodd");
          if (!backFace()) CharmNestPDF.drawCharm(ctx, x.c, tx0(x.c), k);
          ctx.setLineDash([4 * W.dpr, 3 * W.dpr]); outlinePath(ctx, x); ctx.strokeStyle = "#5f7a5b"; ctx.lineWidth = 1.5 * W.dpr; ctx.stroke(); ctx.setLineDash([]);
          if (t < 1) { const sc = 1 + .28 * t; ctx.scale(sc, sc); outlinePath(ctx, x); ctx.strokeStyle = `rgba(95,122,91,${.85 * (1 - t)})`; ctx.lineWidth = 3 * W.dpr / sc; ctx.stroke(); }
          ctx.globalAlpha = 1;
        });
      }
    }
  }

  /* ── open / close ──
     The window grows out of the sheet that was clicked and goes back into it (Paul, 28 Sep: "that sheet should expand as
     an animation to fill the screen, and then the options on the right hand side should fade in ... so the user can
     naturally understand what they clicked", landing on the charm clicked; the Library's sheets the same). What was
     clicked is the window's origin: the frame it was shown in, the sheet inside that frame, the frame's colour, and what
     the sheet shows there: a Nest card's live sheet (drawn here at the window's own size, so it stays sharp as it grows)
     or a Library card's own picture (the window's preview shows the very same picture); on a Library picture, the point
     clicked. While it opens, the window's surface grows out of the frame, opaque from the first frame, in the frame's
     colour and taking the window's own colours as it comes; the sheet grows from where it lay to the plate with its
     rulers; the panel grows with the surface, holding the shape of what it will show until it has it, then shows it
     part by part; the charm clicked is marked from the first frame and rings as the sheet comes to rest; the header
     settles last. Closing plays it back: the panel, header, rulers and highlights go first while the surface turns the
     frame's colour, then the sheet and the surface shrink into the frame together; where the frame is no longer on
     screen the window fades. Only transforms and opacity move, and nothing waits on them: a click, Esc or a close in
     flight is taken at once (a close turns the flight round from wherever it is). (Polished the same day after a review
     at real reading times: a growth that can be followed, not a pop.) */
  // what was pressed that opens a sheet: a Library card (the Sets view's and a set's in Completed too), a Completed
  // row, a Sets window tile, a sheet in the Sets menu's preview
  let pressed = null;
  document.addEventListener("pointerdown", e => {
    const t = e.target && e.target.closest && e.target.closest(".libCard[data-id], .ldItem[data-kind=sheet][data-id] > .ldLine, .hTile[data-sheet], .spPlate[data-sheet]"); if (!t) return;
    const id = t.dataset.id || t.dataset.sheet || (t.parentElement && t.parentElement.dataset.id); if (!id) return;
    pressed = { id, at: Date.now(), el: t, x: e.clientX, y: e.clientY };
  }, true);
  const tryDo = f => { try { return f ? f() : null; } catch (_) { return null; } };
  /* SHEETLIVE (Paul, 27 Nov 2026: "not being able to click the manual button"; "nothing can be on any computer. Everything must be grabbed from the cloud"): the sheet window and the order window's Sheet tab
     draw the page's ONE copy of the sheet (charm-nest-sheet-live.js) while their switch is on (window.CN_SHEETLIVE.sheetwin / .orderwin, read at use); off, as before. In CLOUD MODE (the cloud carries
     every run: CNViewer.on(); or this computer follows a run another carrier holds: the page is `followed`, Recall.follow) a page built on this computer is a copy, never what a window draws or
     Manual Control works on: the window draws the one copy's record, and Manual Control makes its sheet from that record and the window's own drawn pieces (mcStandalone), save a sheet Manual
     Control has just built here for itself (HOPLIVE: W.mcLive). The computer that CARRIES the run (its own B.run, mode off) goes on exactly as before. */
  const slOn = v => { const L = window.CNSheetLive; return L && typeof L.on === "function" && L.on(v) ? L : null; };
  const cloudPage = p => !!p && (!!tryDo(() => window.CNViewer && typeof CNViewer.on === "function" && CNViewer.on()) || p.followed === true);
  const onScreen = r => !!r && r.width > 1 && r.height > 1 && r.bottom > 0 && r.top < innerHeight && r.right > 0 && r.left < innerWidth;
  const shown = el => !!el && el.isConnected && el.getClientRects().length > 0;
  /** The largest box of aspect a (w/h) centred in r. */
  const fitIn = (r, a) => { let w = r.width, hh = a ? w / a : r.height; if (hh > r.height) { hh = r.height; w = hh * a; } return new DOMRect(r.left + (r.width - w) / 2, r.top + (r.height - hh) / 2, w, hh); };
  /** Where a picture is drawn inside its img box: its content box (a true-scale preview is padded inside its 100 × 50 mm
      frame), the picture fitted into it as object-fit: contain draws it. */
  function picBox(im) {
    const r = im.getBoundingClientRect(), cs = getComputedStyle(im), n = v => parseFloat(v) || 0;
    const l = n(cs.borderLeftWidth) + n(cs.paddingLeft), t = n(cs.borderTopWidth) + n(cs.paddingTop);
    const box = new DOMRect(r.left + l, r.top + t, r.width - l - n(cs.borderRightWidth) - n(cs.paddingRight), r.height - t - n(cs.borderBottomWidth) - n(cs.paddingBottom));
    return im.naturalWidth && im.naturalHeight ? fitIn(box, im.naturalWidth / im.naturalHeight) : box;
  }
  const loaded = im => !!im && im.complete && im.naturalWidth > 0;
  /** A copy of a picture at its own size, never stretched: the stand-in while the window's preview decodes it. */
  function imgSnap(im) {
    if (!loaded(im)) return null;
    const s = Math.min(1, 2400 / im.naturalWidth), c = document.createElement("canvas");
    c.width = Math.max(1, Math.round(im.naturalWidth * s)); c.height = Math.max(1, Math.round(im.naturalHeight * s));
    try { c.getContext("2d").drawImage(im, 0, 0, c.width, c.height); } catch (_) { return null; }
    return c;
  }
  /** A sheet shown turned over (a back drawn by drawOrder: a Library card's, a Sets window tile's, the Sets menu
      preview's) as what the window grows out of: the sheet alone, its rulers left out, where it is on screen and a copy
      of it (the window opens on its Back then, Paul 28 Sep: the side looked at is the side that opens). */
  function backPic(cv) {
    const G = cv && cv._order; if (!G || !(G.Wp > 1) || !(G.Hp > 1) || !cv.width || !cv.height) return null;
    return {
      // the sheet inside the canvas's box r (the canvas as it lay on screen): a box of another shape is not the canvas's
      within(r) { if (!r || !r.width || Math.abs(r.width / r.height - cv.width / cv.height) > .04 * cv.width / cv.height) return null; const sx = r.width / cv.width, sy = r.height / cv.height; return new DOMRect(r.left + G.R * sx, r.top + G.R * sy, G.Wp * sx, G.Hp * sy); },
      snap() {
        const c = document.createElement("canvas"); c.width = Math.max(1, Math.round(G.Wp)); c.height = Math.max(1, Math.round(G.Hp));
        try { c.getContext("2d").drawImage(cv, G.R, G.R, G.Wp, G.Hp, 0, 0, c.width, c.height); } catch (_) { return null; } return c;
      }
    };
  }
  /** The colour a frame shows: its own background, or the nearest one behind it. */
  function bgOf(el) {
    for (let n = el; n && n.nodeType === 1; n = n.parentElement) { const c = getComputedStyle(n).backgroundColor; if (c && c !== "transparent" && !/^rgba\(.*,\s*0\)$/.test(c)) return c; }
    return "";
  }
  /** A Library card as an origin: the card is the frame, its preview's picture the sheet; where it was pressed, on the
      sheet in points. Found again by its sheet when the card was drawn anew while the window was open. */
  function cardOrigin(id, card0, at) {
    const lib = (S.library.rows || []).find(r => r.id === id), st = lib && lib.stock ? stockOf(lib) : null;
    const cardNow = () => shown(card0) ? card0 : [...document.querySelectorAll(`.libCard[data-id="${CSS.escape(id)}"]`)].find(shown) || null;
    const pic = c => { const im = c && c.querySelector("img.pv"); return shown(im) ? { im, r: picBox(im) } : null; };
    // a card turned over (LibraryBacks) opens the window on its Back, growing out of the back it shows
    const backOf = c => { const t = c && c.querySelector(".pvTurn.back"); return t ? backPic(t.querySelector(".pvBack canvas")) : null; };
    const turned = !!(card0 && card0.querySelector(".pvTurn.back"));
    const o = {
      id, stock: st, tint: bgOf(card0), face: turned ? "back" : "front",
      rects() { const c = cardNow(); if (!c) return null; const p = pic(c); return { box: c.getBoundingClientRect(), sheet: p ? p.r : null }; },
      img() { const p = pic(card0) || pic(cardNow()); return p ? p.im : null; },
      back() { const b = backOf(card0) || backOf(cardNow()); return b ? b.snap() : null; }
    };
    const p = at && st && pic(card0);
    // (the back is the sheet mirrored about its middle: the point clicked on it is mirrored back onto the sheet)
    if (p && p.r.width > 2) { const u = (at.x - p.r.left) / p.r.width, v = (at.y - p.r.top) / p.r.height; if (u >= 0 && u <= 1 && v >= 0 && v <= 1) o.at = { xPt: (turned ? 1 - u : u) * st.wPt, yPt: v * st.hPt }; }
    return o;
  }
  function originOf(id, opts) {
    if (opts.origin) return Object.assign({ id }, opts.origin);
    const p = pressed && pressed.id === id && Date.now() - pressed.at < 1500 ? pressed : null;
    if (p && p.el.classList.contains("libCard")) return cardOrigin(id, p.el, p);
    // anything else: the rectangle it was opened from (a Completed row, a Sets window tile, the pill back from Engrave),
    // with its picture where it shows one; a row still on screen at the close takes the window back
    const img = p && p.el.querySelector && (p.el.querySelector("img.hThumb, img.pv") || p.el.querySelector(":scope.spPlate > img")), r0 = opts.fromRect && opts.fromRect.width ? opts.fromRect : null;
    if (!r0 && !(p && shown(p.el))) return null;
    // (its back, where it was shown turned over: what the window grows out of when it opens on its Back)
    const bcv = p && p.el.querySelector && p.el.querySelector(".hBack canvas, .spBack canvas"), bk = opts.face === "back" && bcv ? backPic(bcv) : null;
    let first = true;
    return {
      id, tint: p ? bgOf(p.el) : "",
      rects() {
        const was = first; first = false;
        if (p && shown(p.el) && (!r0 || !was)) return { box: p.el.getBoundingClientRect(), sheet: shown(img) && img.naturalWidth ? picBox(img) : null };
        return was && r0 ? { box: r0, sheet: bk ? bk.within(r0) || r0 : img && img.naturalWidth ? r0 : null } : null;
      },
      img: img ? () => img : null,
      back: bcv ? () => { const b = backPic(bcv); return b ? b.snap() : null; } : null
    };
  }
  /** What the plate shows before the sheet's record is read: a Nest card's own sheet (its placements and designs, held
      by the page), with the charm clicked; or, on a Library picture, the point clicked. */
  function preOf(o, opts) {
    const sh = o && o.sheet, pre = { pieces: null, sel: null, at: opts.select ? null : opts.at || (o && o.at) || null };
    if (sh && sh.placements && sh.placements.length && sh.charms && sh.charms.length) {
      const byId = new Map(sh.charms.map(c => [c.id, c]));
      const list = sh.placements.map(p => { const c = byId.get(p.id); return c && c.outline ? { id: p.id, poolId: c.poolId || null, p: { cxPt: +p.cxPt, cyPt: +p.cyPt, angle: +p.angle || 0, scale: +p.scale || 1, wPt: +p.wPt || 10, hPt: +p.hPt || 10 }, c } : null; });
      if (list.every(Boolean)) { pre.pieces = list; if (opts.select) pre.sel = list.find(x => x.poolId === opts.select || x.id === opts.select) || null; }
    }
    return pre.pieces || pre.at ? pre : null;
  }
  // an opacity set at once, not eased from the last opening's
  // (LOCAL, 28 Oct 2026: in a window not open yet nothing is eased, so nothing is read: the read forced the whole page's styles at every opening)
  const setNow = (el, v) => { if (!W.dlg || !W.dlg.open) { el.style.opacity = v; return; } el.style.transition = "none"; el.style.opacity = v; getComputedStyle(el).opacity; el.style.transition = ""; };
  /** The window as its surface: a curtain the window's own colours (its header band and its panel on the paper), laid
      over the window's box, that the opening grows and the closing shrinks; over them, the frame's own colour, which the
      opening fades away and the closing brings back. */
  function curtain(tint) {
    const d = W.dlg, D = d.getBoundingClientRect(), hb = W.el.headBar.getBoundingClientRect(), sb = W.el.side.getBoundingClientRect();
    const c = h("div", "swCurtain", `<i style="left:0;top:0;right:0;height:${Math.max(0, hb.bottom - D.top)}px"></i><i style="left:${sb.left - D.left}px;top:${sb.top - D.top}px;width:${sb.width}px;height:${sb.height}px"></i><b></b>`);
    c.lastChild.style.background = tint || "var(--card)";
    c.setAttribute("aria-hidden", "true"); d.prepend(c); return c;
  }
  /** The plate's lift while it flies (the plate itself is bare then, so that its rulers can come and go): its shadow, on
      its own box, under it. */
  function shade() {
    const E = W.el, s = h("i", "swShade"); s.setAttribute("aria-hidden", "true");
    Object.assign(s.style, { left: E.plate.offsetLeft + "px", top: E.plate.offsetTop + "px", width: (W.cssW || E.plate.offsetWidth) + "px", height: (W.cssH || E.plate.offsetHeight) + "px" });
    E.plateBox.insertBefore(s, E.plate); return s;
  }
  /** The shape of what the panel will show (a charm, or the orders), held until it has it. */
  function skeleton(piece) {
    const sk = W.el.skel, bar = (w, hh, more) => `<i style="width:${w};height:${hh}px${more ? ";" + more : ""}"></i>`, col = (gap, s) => `<div style="display:grid;gap:${gap}px;justify-items:start">${s}</div>`;
    sk.innerHTML = piece
      ? `<div class="swNav" style="min-height:45px">${bar("96px", 13)}<span style="margin-left:auto"></span>${bar("78px", 10)}${bar("16px", 16, "margin-left:14px")}${bar("16px", 16, "margin-left:12px;margin-right:6px")}</div>
         <div class="swDetail">${col(8, bar("44px", 9) + bar("168px", 24))}
           <div class="swPiece">${bar("92px", 92, "border-radius:11px")}${col(9, bar("112px", 13) + bar("86px", 11) + bar("64px", 11))}</div>
           ${bar("100%", 38, "border-radius:12px")}${col(8, bar("118px", 9) + bar("100%", 34, "border-radius:10px") + bar("100%", 34, "border-radius:10px"))}${col(8, bar("72px", 9) + bar("100%", 160, "border-radius:12px"))}</div>`
      : `<div class="swPaneHead">${bar("100%", 32, "border-radius:9px")}</div>
         <div style="display:grid;gap:4px;padding:8px 18px">${Array.from({ length: 9 }, (_, i) => `<div class="row" style="height:36px">${bar("98px", 12)}${bar(`${34 + (i * 23) % 44}%`, 10)}</div>`).join("")}</div>`;
    sk.hidden = false;
  }
  // the sheet inside the plate (the rulers left out), in the plate's own pixels
  const plateSheet = () => { const R = W.R / W.dpr; return { R, w: W.cssW - R, h: W.cssH - R }; };
  function placeSnap() { const s = W.snap; if (!s) return; const a = plateSheet(); Object.assign(s.style, { left: a.R + "px", top: a.R + "px", width: a.w + "px", height: a.h + "px" }); }
  function dropSnap(fade) {
    const s = W.snap; if (!s) return; W.snap = null;
    if (!fade || still() || !s.isConnected) { s.remove(); return; }
    s.animate([{ opacity: 1 }, { opacity: 0 }], { duration: 340, easing: "ease", fill: "forwards" }).finished.catch(() => {}).then(() => s.remove());
  }
  /** The transform that puts the plate, as laid out at P, with its sheet over S (origin at its top left). */
  function plateTo(P, S) {
    const a = plateSheet(), sx = S.width / a.w, sy = S.height / a.h;
    return `translate(${S.left - P.left - a.R * sx}px,${S.top - P.top - a.R * sy}px) scale(${sx},${sy})`;
  }
  const curtainTo = (D, B) => `translate(${B.left - D.left}px,${B.top - D.top}px) scale(${B.width / D.width},${B.height / D.height})`;
  // a timer that keeps the animations' time (it slows with them where they are slowed, as when they are inspected)
  const clock = (F, ms) => { const a = W.el.side.animate([], { duration: ms }); F.clocks.push(a); return a.finished.then(() => true, () => false); };
  // the growth: slow to leave, most of the way in the middle, a long settle (the surface a little ahead of the sheet)
  const GROW = "cubic-bezier(.3,0,.1,1)", GROW_MS = 650, SURFACE_MS = 600, CUE_MS = 420, PANEL_MS = 380, HEAD_MS = 560, HOLD_MS = 2000;
  const keyOf = x => x.poolId || x.id;

  function flipOpen(o, piece) {
    const d = W.dlg, E = W.el, got = tryDo(o.rects);
    if (!got || !got.box || !onScreen(got.box)) return false;
    fitPlate(true);
    const P = E.plate.getBoundingClientRect(), D = d.getBoundingClientRect();
    if (!W.st || P.width < 40 || P.height < 30 || !D.width) return false;
    const a = plateSheet(), B = got.box, S = got.sheet && got.sheet.width > 2 && got.sheet.height > 2 ? got.sheet : fitIn(B, a.w / a.h);
    const F = W.flip = { anims: [], clocks: [], landed: false, cued: false, onLand: [], onCue: [], ready: false, early: false, shown: false };
    const run = (el, frames, opts) => { const x = el.animate(frames, Object.assign({ duration: SURFACE_MS, easing: GROW, fill: "both" }, opts)); F.anims.push(x); return x; };
    // what the sheet shows as it grows: a Nest card's sheet is drawn on the plate already; a picture is the window's
    // preview, or, until the preview has decoded it, a copy of it at its own size; else the card's own drawing
    if (!(W.pre && W.pre.pieces)) {
      // (opening on its Back: the back it was shown with, never the front picture)
      const im = o.img && !backFace() ? tryDo(o.img) : null;
      const snap = backFace() ? tryDo(o.back) || tryDo(o.snap) : im ? (E.pv.getAttribute("src") && loaded(E.pv) ? null : imgSnap(im)) : tryDo(o.snap);
      if (snap) {
        snap.className = "swSnap"; W.snap = snap; placeSnap(); E.plate.insertBefore(snap, E.fx);
        if (im) E.pv.addEventListener("load", () => { if (W.snap === snap) dropSnap(false); }, { once: true });
      }
    }
    W.curtain = curtain(o.tint); W.shade = shade();
    const Dc = W.curtain.getBoundingClientRect(), C = curtainTo(Dc, B), T = plateTo(P, S);
    // the surface grows out of the frame, opaque, the frame's colour giving way to the window's; the sheet grows from
    // where it lay to the plate, its rulers and its lift coming with it
    run(W.curtain, [{ transform: C }, { transform: "none" }]);
    run(W.curtain.lastChild, [{ opacity: 1 }, { opacity: 0 }], { duration: 250, easing: "cubic-bezier(.4,0,.6,1)" });
    const fly = run(E.plate, [{ transform: T }, { transform: "none" }], { duration: GROW_MS });
    run(W.shade, [{ transform: T }, { transform: "none" }], { duration: GROW_MS });
    for (const el of [W.shade, E.rule]) run(el, [{ opacity: 0 }, { opacity: 1 }], { duration: 220, easing: "linear" });
    // the panel grows as part of the surface, holding the shape of what it will show
    const sb = E.side.getBoundingClientRect(), org = `${Dc.left - sb.left}px ${Dc.top - sb.top}px`;
    skeleton(piece); E.side.classList.add("swHush");
    run(E.side, [{ transform: C, transformOrigin: org }, { transform: "none", transformOrigin: org }]);
    run(E.side, [{ opacity: 0 }, { opacity: 1 }], { duration: 250, easing: "cubic-bezier(.4,0,.6,1)" });
    // the header and the plate's foot once the window has its size, so they never stand outside it
    run(E.headBar, [{ opacity: 0, transform: "translateY(-8px)" }, { opacity: 1, transform: "none" }], { duration: 320, delay: HEAD_MS, easing: EASE });
    run(E.strip, [{ opacity: 0 }, { opacity: 1 }], { duration: 320, delay: 480, easing: "ease" });
    // the panel's content comes as the sheet settles, once it is read (a slow read holds the shape a while longer)
    const go = () => { if (W.flip === F) reveal(F, run); };
    clock(F, PANEL_MS).then(ok => { if (!ok) return; F.early = true; if (F.ready) go(); });
    clock(F, HOLD_MS).then(ok => { if (ok) go(); });
    clock(F, CUE_MS).then(ok => { if (ok && W.flip === F) cue(F); });
    F.readyNow = () => { F.ready = true; if (F.early) go(); };
    fly.finished.then(() => { if (W.flip === F) landed(F); }, () => {});
    return true;
  }
  /** The panel shows what it has: while the window is still growing, the shape it held gives way as its parts come in
      one after another (the piece's heading and its sections, or the list's search, list and foot); once the window
      is at rest (a slow read), what was read simply takes the shape's place. */
  function reveal(F, run) {
    if (F.shown) return; F.shown = true;
    const E = W.el, sk = E.skel;
    E.side.classList.remove("swHush");
    if (F.landed) { sk.hidden = true; settle(F); return; }
    const pane = E.side.querySelector(".swPane:not([hidden])");
    const parts = !pane ? [] : pane.dataset.pane === "piece" ? [pane.querySelector(".swNav"), ...pane.querySelector(".swDetail").children] : [...pane.children];
    parts.filter(n => n && !n.hidden && n.getClientRects().length).slice(0, 10)
      .forEach((n, i) => run(n, [{ opacity: 0, transform: "translateY(10px)" }, { opacity: 1, transform: "none" }], { duration: 380, delay: 60 + Math.min(i, 5) * 45, easing: EASE }));
    if (!sk.hidden) run(sk, [{ opacity: 1 }, { opacity: 0 }], { duration: 200, easing: "ease-out" }).finished.then(() => { if (!W.flip || W.flip === F) sk.hidden = true; }, () => {});
    settle(F);
  }
  /** The sheet comes to rest: the charm clicked rings (drawn by then, from the page or from the record). */
  function cue(F) {
    F.cued = true;
    const x = W.geom && W.sel ? W.sel : W.pre && W.pre.sel ? W.pre.sel : null;
    if (x && W.rang !== keyOf(x)) { W.rang = keyOf(x); land(x); }
    for (const f of F.onCue.splice(0)) tryDo(f);
  }
  /** The sheet is home: the window is its own surface again, the plate its own size with its own lift. */
  function landed(F) {
    const E = W.el; F.landed = true; W.flying = false;
    const flight = [W.curtain, W.curtain && W.curtain.lastChild, W.shade, E.plate, E.rule, E.side];
    for (const x of F.anims) if (x.effect && flight.includes(x.effect.target)) x.cancel();
    F.anims = F.anims.filter(x => x.playState !== "idle");
    if (W.curtain) { W.curtain.remove(); W.curtain = null; }
    if (W.shade) { W.shade.remove(); W.shade = null; }
    W.dlg.classList.remove("swFlying");
    if (W.fitLater) refit();
    if (W.geom) dropSnap(true);
    for (const f of F.onLand.splice(0)) tryDo(f);
    settle(F);
  }
  // the opening is over once the sheet is home, the panel shown, and everything that came in has come
  function settle(F) {
    if (W.flip !== F || !F.landed || !F.shown) return;
    const live = F.anims.filter(a => a.playState === "running" || a.playState === "paused" || a.pending);
    if (live.length) { Promise.all(live.map(a => a.finished.catch(() => {}))).then(() => settle(F)); return; }
    endFlip(F);
  }
  function endFlip(F) {
    if (W.flip !== F) return; W.flip = null;
    for (const x of F.anims.concat(F.clocks)) x.cancel();
    W.el.side.classList.remove("swHush"); W.el.skel.hidden = true;
  }
  /** Stops an opening wherever it is (its animations let go, its curtain and lift, or a closing's, gone): the window as
      it is laid out. (keep: the panel's held shape stays, as the panel fades with it.) */
  function stopFlip(keep) {
    const F = W.flip; W.flip = null; W.flying = false;
    if (F) for (const x of F.anims.concat(F.clocks)) x.cancel();
    if (W.curtain) { W.curtain.remove(); W.curtain = null; }
    if (W.shade) { W.shade.remove(); W.shade = null; }
    W.dlg.classList.remove("swFlying"); W.el.side.classList.remove("swHush");
    if (!keep) W.el.skel.hidden = true;
  }
  // what waits on the sheet coming to rest runs then, or now when nothing is flying
  const afterCue = fn => { if (W.flip && !W.flip.cued) W.flip.onCue.push(fn); else fn(); };
  // the plate sized again when the box it sits in changed while it flew: it eases to its new size
  function refit() {
    W.fitLater = false; const plate = W.el.plate, r0 = plate.getBoundingClientRect(); fitPlate();
    const r1 = plate.getBoundingClientRect(); if (still() || !r1.width || (Math.abs(r0.width - r1.width) < 1 && Math.abs(r0.left - r1.left) < 1 && Math.abs(r0.top - r1.top) < 1)) return;
    animate(plate, [{ transformOrigin: "0 0", transform: `translate(${r0.left - r1.left}px,${r0.top - r1.top}px) scale(${r0.width / r1.width},${r0.height / r1.height})` }, { transformOrigin: "0 0", transform: "none" }], 260, { fill: "none" });
  }
  /** Back into the frame it came from, from wherever the opening had got to: first what belongs to the open window (the
      panel, the header and the foot, the rulers, the highlights, the plate's lift) goes while the surface takes the
      frame's colour; the sheet and the surface shrink into the frame together, and are gone as they arrive on it. */
  async function flipClose(home) {
    const d = W.dlg, E = W.el, F = W.flip;
    const now = el => { if (!el) return null; const cs = getComputedStyle(el); return { opacity: cs.opacity, transform: cs.transform, origin: cs.transformOrigin }; };
    const was = new Map([E.plate, E.headBar, E.side, E.strip, E.rule, E.fx, W.curtain, W.shade].filter(Boolean).map(el => [el, now(el)]));
    const hadCurtain = F && W.curtain ? was.get(W.curtain) : null, tint0 = hadCurtain ? now(W.curtain.lastChild) : null, shade0 = F && W.shade ? was.get(W.shade) : null;
    stopFlip(!!(F && !F.shown)); W.flying = true;
    const P = E.plate.getBoundingClientRect();
    if (P.width < 40 || !W.dlg.getBoundingClientRect().width) { W.flying = false; return false; }
    const B = home.box, a = plateSheet(), S = home.sheet && home.sheet.width > 2 ? home.sheet : fitIn(B, a.w / a.h);
    d.classList.add("swFlying", "swBack");
    W.curtain = curtain(W.origin && W.origin.tint); W.shade = shade();
    const D = W.curtain.getBoundingClientRect();
    const A = [], EZ = "cubic-bezier(.4,0,.2,1)", run = (el, frames, opts) => { const x = el.animate(frames, Object.assign({ fill: "both", easing: EZ, duration: 480 }, opts)); A.push(x); return x; };
    const v = (el, k, dflt) => { const x = was.get(el); return x ? x[k] : dflt; };
    const fade = { duration: 200, easing: "linear" }, C0 = hadCurtain ? hadCurtain.transform : "none", C1 = curtainTo(D, B);
    // the panel, the header and the foot go with the surface as they fade, so none of them is left outside it
    for (const [el, ms] of [[E.side, 180], [E.headBar, 180], [E.strip, 160]]) {
      const r = el.getBoundingClientRect(), org = `${D.left - r.left}px ${D.top - r.top}px`, t0 = el === E.side ? v(el, "transform", "none") : C0;
      run(el, [{ transform: t0, transformOrigin: org }, { transform: C1, transformOrigin: org }]);
      run(el, [{ opacity: v(el, "opacity", 1) }, { opacity: 0 }], { duration: ms, easing: "cubic-bezier(.4,0,1,1)" });
    }
    for (const el of [E.rule, E.fx]) run(el, [{ opacity: v(el, "opacity", 1) }, { opacity: 0 }], fade);
    run(W.shade, [{ opacity: shade0 ? shade0.opacity : 1 }, { opacity: 0 }], fade);
    run(W.curtain.lastChild, [{ opacity: tint0 ? tint0.opacity : 0 }, { opacity: 1 }], { duration: 200, easing: "ease" });
    const T0 = v(E.plate, "transform", "none"), T1 = plateTo(P, S);
    run(W.curtain, [{ transform: C0 }, { transform: C1 }]);
    run(E.plate, [{ transform: T0 }, { transform: T1 }]);
    run(W.shade, [{ transform: T0 }, { transform: T1 }]);
    for (const el of [W.curtain, E.plate]) run(el, [{ opacity: 1 }, { opacity: 1, offset: .8 }, { opacity: 0 }], { easing: "linear" });
    // (the window's closing never waits on frames that a hidden tab does not draw)
    await Promise.race([Promise.all(A.map(x => x.finished.catch(() => {}))), new Promise(r => setTimeout(r, 700))]);
    return true;
  }

  async function open(id, opts = {}) {
    if (W.id !== id) { W.zv = null; W.ox = W.oy = null; if (W.k0) W.k = W.k0; }   // (MCZOOM: another sheet opens at its whole size)
    build();
    // (another sheet: Manual Control ends here, and what was moved is saved; MOVEINSTANT, Paul 20 Oct 2026: unless it is another sheet of the same run and metal, where it carries on: mcCarry)
    if (MC.on && MC.id !== id && !mcCarry(id)) mcOff({ bg: true });   // (MOVEINSTANT 2: what was moved is saved in the background, the chip, no panel)
    const E = W.el, fresh = !W.dlg.open, tok = ++W.token;
    W.opening = fresh;   // (LOCAL: see listTop; cleared once the opening is drawn)
    const origin = fresh ? originOf(id, opts) : null;
    pressed = null;
    // (a fresh opening knows nothing of the last one's sheet: its stock, what it drew, what rang)
    if (fresh) { resetView(); W.st = null; W.rang = null; W.dimRamp = true; W.pre = preOf(origin, opts); }
    // (another sheet in the same window: the picture the window grew from is not this one's, and the frame to go back
    // into is this sheet's card where one is on screen)
    else { dropSnap(false); W.pre = null; if (W.origin && W.origin.id !== id) { const c = [...document.querySelectorAll(`.libCard[data-id="${CSS.escape(id)}"]`)].find(shown); W.origin = c ? cardOrigin(id, c, null) : null; } }
    W.id = id; W.rec = null; W.live = null; W.geom = false; W.pieces = []; W.byId = new Map(); W.byPool = new Map(); W.orders = new Map();
    W.offAsk = opts.off && opts.select ? String(opts.select) : null;   // (OWTAKEOFF: opened from the order window's Take off: that piece's Take off choice opens at once)
    W.sel = null; W.hover = null; W.fx = []; W.lit = null; W.litRid = ""; W.set = W.set && opts.keepSet ? W.set : null;
    // the side it opens on (Paul, 28 Sep): a sheet looked at from its Back (a turned Nest or Library card, Sets window
    // tile or Sets menu preview, the order view's Sheet tab) opens on its Back, its engraving asked for at once
    if (fresh && (opts.face || (origin && origin.face)) === "back") { W.face = W.shown = "back"; sheetBacksReady(); }
    if (!fresh && W.view === "piece") showPane("sheet", "back");
    if (W.flow) W.work = W.flow; else if (!opts.keepWork) W.work = null;
    W.freed = (FREED.get(id) || []).filter(g => Date.now() - (g.at || 0) < 12 * 3600e3).map(g => Object.assign(g, { t0: 0 }));
    W.fill = null; W.ghost = null; W.fillRun++; stopHand(true); W.add = null; E.addBtn.hidden = true;
    renderWork(); renderFill();
    const lib = (S.library.rows || []).find(r => r.id === id) || null;
    // (a sheet the page holds live, not in the Library list read here: its card says what it is until its record comes)
    const live0 = lib ? null : allSheets().find(p => p.sheetId === id) || null;
    head(lib || (live0 ? { id, metal: live0.metal, sheetIndex: live0.sheetIndex || null, page: live0.page, setId: live0.setId || null, setSeq: live0.seq || null, draft: !!live0.draft, cardStartedAt: live0.cardStartedAt || null } : { id, metal: "gold" }), true);
    // (read again after pieces came off it: the plate on screen stays until the saved sheet is drawn over it)
    const again = opts.keepWork && !fresh && W.dlg.open;
    const grow = fresh && !!origin && !still();
    /* LOCAL (Paul, 28 Oct 2026: "as responsive as Photoshop … leverage local storage … keep the API calls to the bare minimum"): a sheet this computer holds (read here, or before a
       reload, in the last 45 days: charm-nest-store.js) is drawn from its record at once, with no veil, and the cloud is asked behind it whether it moved (recheck: getSheet ifRev,
       one small read). A sheet never seen here is read as before. A read again after a change (keepWork) asks the cloud, unless it is the recheck's own (held). */
    // (SHEETLIVE: with the sheet window's switch on, the copy it draws at once is the page's ONE copy of the sheet (charm-nest-sheet-live.js), watched while the window shows it: the feed's names of this
    //  sheet, its set and its orders read it by revision, and a newer one is drawn in place; nothing else is kept)
    const SLw = slOn("sheetwin"); if (SLw) slWatch(SLw, id);
    const St = window.CharmNestStore, holding = SLw ? (!again || !!opts.held) && !!SLw.full(id) : !!St && (!again || !!opts.held) && St.holds("sheetFull", id);
    if (!again) {
      // the picture shown until the sheet is drawn: the very picture of the card it was opened from, else the saved one
      const im = origin && origin.img ? tryDo(origin.img) : null, src0 = loaded(im) ? im.currentSrc || im.src : "", url = pvLink(lib);   // (SHEETFRESH: the list row's picture under its version; a row names it `preview`)
      E.pv.removeAttribute("src"); E.pv.style.transitionDelay = ""; W.pvCard = !!src0;
      if (src0) E.pv.src = src0; else if (url) E.pv.src = url;
      if (fresh) {
        // (what the last opening drew is not shown again, even for a moment)
        setNow(E.pv, backFace() ? "0" : "1"); setNow(E.base, W.pre && W.pre.pieces ? "1" : "0");
        E.base.getContext("2d").clearRect(0, 0, E.base.width, E.base.height); E.fx.getContext("2d").clearRect(0, 0, E.fx.width, E.fx.height);
      } else { E.pv.style.opacity = "1"; E.base.style.opacity = "0"; }
      const st0 = lib?.stock ? stockOf(lib) : origin && origin.stock && origin.stock.wPt ? origin.stock : live0 ? stockFor(live0.metal, live0) : null;
      if (st0) { W.st = { wPt: +st0.wPt, hPt: +st0.hPt }; fitPlate(); }
      // (a window growing out of the sheet shows it already; its panel holds the shape of what it is reading; one this computer holds is drawn at once)
      if (!grow && !holding) veil("Opening the sheet…");
    }
    // (read again after a change here: the list stays where it is, still, until the saved sheet is drawn over it, and
    // then changes in place; it used to empty to "Reading the sheet…" and fill again, Paul 27 Sep)
    const still0 = [E.strip, E.foot, E.seg, E.orders];
    for (const n of still0) n.inert = again;
    if (!again) { W.listKey = null; E.strip.innerHTML = ""; E.orders.innerHTML = `<li class="swNone"><div class="swWait" style="justify-content:center"><span class="owSpin"></span>Reading the sheet…</div></li>`; E.foot.innerHTML = ""; E.seg.innerHTML = ""; }
    const unstill = () => { for (const n of still0) n.inert = false; };
    if (fresh) {
      W.dlg.classList.remove("closing", "swBack"); W.origin = origin;
      if (grow) { W.dlg.classList.add("swGrow", "swFlying"); W.flying = true; }
      try { W.dlg.showModal(); } catch (_) { W.dlg.setAttribute("open", ""); }
      // (nothing on screen to grow from: it opens as it did)
      if (grow && !flipOpen(origin, !!(opts.select || (W.pre && W.pre.at)))) { stopFlip(); W.flying = false; W.fitLater = false; W.dlg.classList.remove("swGrow", "swFlying"); fitPlate(); veil(W.rec || holding ? null : "Opening the sheet…"); }
    } else if (opts.slide) slidePlate(opts.slide);
    const ready = () => { if (W.flip && W.flip.readyNow) W.flip.readyNow(); };
    // MCINSTANT (Paul, 28 Oct 2026: "It takes a long time to load a sheet when moving between sheets ... Every sheet that opens must be instantaneous"): another sheet in the window is
    // drawn at once from what this page already holds (its record as last read here, else the live sheet of the run), and its record read behind it; the same layout read keeps the
    // pieces drawn (a charm taken in hand meanwhile stays in hand), a different one is drawn as before
    const early = !holding && !fresh && !again && !backFace() ? tryDo(() => openEarly(id, tok)) : null;
    try {
      const held = holding ? (SLw ? SLw.full(id) : St.get("sheetFull", id) || await St.load("sheetFull", id)) : null;
      if (tok !== W.token) return;
      if (held) for (const s0 of held.sources || []) keptGeom(s0);   // (its designs asked for now, read while the window is drawn: loadGeometry finds them)
      let r = held ? { sheet: held, rev: SLw ? SLw.rev(id) : St.rev("sheetFull", id), held: true } : await api("charmNestLibrary", { op: "getSheet", id }, { quiet: true, timeoutMs: 12000 });
      // (SHEETLIVE: the answer goes to the one copy; a newer whole record it already holds is drawn instead, never the answer read before it)
      if (SLw && r && r.sheet && !r.held) { const kept = SLw.put(id, r.sheet, { rev: r.rev || "", full: true, from: "sheetwin", why: "read" }); if (kept && kept !== r.sheet && SLw.full(id)) r = { sheet: SLw.full(id), rev: SLw.rev(id) }; else if (kept && kept !== r.sheet) SLw.refresh(id, { whole: true }); }
      else if (SLw && r && r.sheet === null && SLw.has(id)) tryDo(() => SLw.gone(id));
      // (LOCAL: kept under its revision for the next opening, here or after a reload. NEWERWINS, 27 Nov 2026: this computer already holds a NEWER copy (another read landed first: the order window's,
      //  the feed's): that one is drawn, never the answer that was read before it)
      if (!SLw && r && r.sheet && !r.held && St) { if (typeof St.older === "function" && St.older("sheetFull", id, r.sheet, r.rev || "") && St.get("sheetFull", id)) r = { sheet: St.get("sheetFull", id), rev: St.rev("sheetFull", id) }; else St.put("sheetFull", id, r.sheet, r.rev || ""); }
      if (tok !== W.token) return;
      // (MOVEINSTANT, Paul 20 Oct 2026: a sheet a move by hand is still saving is drawn with the move made, not as its record says until the save lands: hopOverlay)
      const rec = hopOverlay(r.sheet); if (!rec) throw new Error("This sheet is no longer in the Library.");
      if (window.LaserReview) LaserReview.record(r.sheet);
      // (STUCKSPIN, Paul 28 Oct 2026: the window said "14K Draft 2 · filling · joins a set when full · No QR yet" while its record held it in Set 3 with its QR label: the page follows the record
      //  it just read (Gate.followRecords: a sheet the record holds in an open set of the run while this page holds it in none takes that place back, nothing written), and the window is drawn again)
      if (!r.held || (SLw && !opts.held)) followRec(r.sheet, id);   // (LOCAL: a record held here is followed once the cloud has said it is current: recheck. SHEETLIVE: the one copy's record is the cloud's as last read)
      W.rec = SLw && rec === r.sheet ? Object.assign({}, rec) : rec; W.recBase = r.sheet; W.st = stockOf(W.rec); W.live = liveOf(id);   // (SHEETLIVE: recBase, the one copy's record the window is drawn from; W.rec its own copy: the window marks it (a laser press shown at once), the one copy's never)
      tryDo(() => roseLoad(rec));   // (RGWINDOW: the physical sheet's earlier cuts, read behind the drawing when this page does not hold them)
      if (r.rev) { FOLLOW.id = id; FOLLOW.revs = { ["s:" + id]: r.rev }; }   // (LOCAL: the follow asks after the record at the revision drawn: one small read from its first beat)
      if (backFace()) W.backs = backsOf(rec, W.live, W.backsList);
      const same = !!(early && W.geom && early.sig === layoutSig(rec));
      head(rec, false); if (same) { for (const x of W.pieces) x.eng = engOf(x); if (rec.shippedOut || window.CharmNestRose?.cuts(rec.metal)) tryDo(paintBase); } else { if (early) W.geom = false; indexPieces(); if (MC.on && MC.id === id) mcReattach(); } if (fresh) W.opAsked = new Set(); readPieces(!!again); pruneFreed(); fitPlate(); renderStrip(); renderSheetPane(); renderFoot(); renderMenu(); unstill(); frontWordsReady();
      E.addBtn.hidden = !canAdd();
      // (SHEETFRESH, 27 Nov 2026: the record's picture under its version takes the place of an older one (it was put only when there was none, under a link the browser keeps a year); a picture this
      //  page drew itself (a card's LIVEPV drawing, data:) stays: it was drawn from a copy at least as new as the cloud's)
      { const pv = pvLink(rec), cur = E.pv.getAttribute("src") || "", abs = u => tryDo(() => new URL(u, location.href).href) || u; if (!pv && !W.live && !W.pvCard) E.pv.removeAttribute("src"); else if (pv && !/^data:/.test(cur) && abs(cur) !== abs(pv)) E.pv.src = pv; }
      tryDo(() => { if (window.CNSheetBusy) { CNSheetBusy.see(r.sheet, id); CNSheetBusy.soon(); } });   // (SHEETBUSY: the header says when the cloud is changing this sheet)
      // the charm clicked is the one the window opens on, as soon as the sheet's pieces are known: the panel comes in
      // showing it (its outline is known now; its drawing, below, makes the choice exact where it was a point clicked)
      const at = opts.at || (origin && origin.at) || null;
      const aim = fresh ? (opts.select ? W.byPool.get(opts.select) || W.byId.get(opts.select) : at ? hitPt(at.xPt, at.yPt) : null) || null : null;
      if (aim) { W.sel = aim; W.hover = null; lightChips(aim.rid); renderPiece(aim); showPane("piece", "forward"); }
      paintFx(); ready();
      loadSet(tok);
      await loadGeometry(tok);
      if (tok !== W.token) return;
      veil(null);
      // (unless another charm, or the list, was chosen meanwhile)
      const p = opts.select ? W.byPool.get(opts.select) || W.byId.get(opts.select) : aim && at ? hitPt(at.xPt, at.yPt) || aim : null;
      if (p && (!aim || W.sel === aim)) selectPiece(p, { from: opts.from || "open", flash: opts.flash, land: true });
      // the pieces that just arrived ring once where they landed
      // (and what was drawn where it landed, while the sheet saved, is now drawn for real: its pieces are on the sheet,
      // whichever opening of it shows them first)
      if (W.landing.length) { W.landing = W.landing.filter(l => !(opts.glow && l.spots.some(s => s.c && opts.glow.includes(s.c.poolId))) && !(l.sheet === id && l.spots.every(s => s.c && W.byPool.has(s.c.poolId)))); paintFx(); }
      if (opts.glow && !still()) { const t0 = performance.now(); for (const x of W.pieces) if (!x.gone && opts.glow.includes(x.poolId)) W.fx.push({ kind: "pulse", piece: x, t0, ms: 1400 }); fxLoop(); }
      suggest();
      if (W.opening && tok === W.token) requestAnimationFrame(() => { if (tok === W.token) W.opening = false; });
      if (r.held) { if (SLw) { if (!opts.held) SLw.refresh(id); } else recheck(id, tok, r.rev); }   // (SHEETLIVE: an opening drawn from the one copy asks the cloud by revision once; a newer record is drawn by the follow, which asks nothing)
    } catch (e) {
      if (tok !== W.token) return;
      W.opening = false;
      unstill(); W.listKey = null; if (opts.glow) W.landing = W.landing.filter(l => !l.spots.some(s => s.c && opts.glow.includes(s.c.poolId)));
      veil(null); E.orders.innerHTML = `<li class="swNone"><b>This sheet could not open.</b><br>${esc(e.message)}<br><br><button class="btn ghost sm" data-r2="retry">Try again</button></li>`;
      // (a sheet deleted on another computer while this window showed it: the header's counts, the strip and the state say it is gone too, not the numbers it had; the window follows on, so a sheet put back is drawn again)
      if (/no longer in the Library/i.test(String(e && e.message))) tryDo(() => { E.strip.innerHTML = ""; E.foot.innerHTML = ""; E.seg.innerHTML = ""; E.state.className = "swState"; const st = E.state.querySelector("span"); if (st) st.textContent = "Deleted"; });
      E.orders.querySelector("[data-r2=retry]").onclick = () => open(id, opts);
      ready();
    }
  }
  /** LOCAL: a sheet drawn from this computer's copy is asked after (getSheet ifRev: one small read when it has not moved). One that moved is kept and drawn again in place, as the
   *  follow does (a window busy with a hand, a fill or Manual Control is left to the follow); one gone is read again, and says so. No answer (offline): the copy stays on screen. */
  function followRec(rec, id) {
    if (window.Gate && typeof Gate.followRecords === "function") Promise.resolve(Gate.followRecords([rec])).then(n => { if (n && W.id === id && W.dlg.open && !W.flow && !MC.on) { tryDo(() => Gate.refreshMembership()); open2(id); } }).catch(() => {});
  }
  async function recheck(id, tok, rev) {
    const St = window.CharmNestStore; if (!St) return;
    let r = null; try { r = await api("charmNestLibrary", { op: "getSheet", id, ...(rev ? { ifRev: rev } : {}) }, { quiet: true, timeoutMs: 12000 }); } catch (_) { return; }
    if (!r || r.error) return;
    if (r.unchanged) { const rec = St.get("sheetFull", id); if (rec && id === W.id && tok === W.token) followRec(rec, id); return; }
    if (r.sheet) followRec(r.sheet, id);
    if (r.sheet) St.put("sheetFull", id, r.sheet, r.rev || ""); else St.drop("sheetFull", id);
    if (id !== W.id || tok !== W.token || !W.dlg || !W.dlg.open || followBusy()) return;
    if (!r.sheet) return open(id, { keepWork: true, keepSet: true });
    if (window.LaserReview) tryDo(() => LaserReview.record(r.sheet));
    return open(id, { keepWork: true, keepSet: true, held: true });
  }
  function resetView() {
    W.view = "sheet"; W.q = ""; W.filter = "all"; W.el.find.value = ""; W.el.findPiece.value = "";
    W.face = "front"; W.shown = "front"; W.backs = null; W.backsList = null; W.backsAsked = false; W.backsWait = "";
    W.el.side.querySelector('[data-pane="sheet"]').hidden = false; W.el.side.querySelector('[data-pane="piece"]').hidden = true;
  }
  async function close(opts = {}) {
    W.zv = null; W.ox = W.oy = null; if (W.k0) W.k = W.k0; W.pan = null; W.space = false;   // (MCZOOM: the next opening is the whole sheet)
    const d = W.dlg; if (!d || !d.open || W.leaving || d.classList.contains("closing") || W.folding) return;
    if (MC.on) mcOff({ bg: true });   // (closed with Manual Control on: what was moved is saved, as if it had been turned off; MOVEINSTANT 2: in the background)
    W.token++; menu(false);
    slWatch(null, null); if (W.mcLive) W.mcLive.clear();   // (SHEETLIVE: the closed window watches nothing: its sheet is read no more for it)
    // a sheet deleted for good has no card to go back into: it fades and folds away where it lay, slowly enough to be
    // seen going, and then the window closes (Paul, 27 Sep)
    if (opts.gone && !still()) {
      stopFlip(); W.folding = true;
      animate(W.el.strip, [{ opacity: 1 }, { opacity: 0 }], 520, { easing: "ease-in" });
      try { await animate(W.el.plate, [{ opacity: 1, transform: "none", filter: "none" }, { opacity: .96, transform: "scale(.992)", offset: .22 }, { opacity: 0, transform: "translateY(16px) scale(.9)", filter: "grayscale(1) blur(2px)" }], 860, { easing: "cubic-bezier(.45,0,.7,.35)" }); }
      finally { W.folding = false; }
    }
    W.leaving = true;
    try {
      // back into the frame it grew out of while that is on screen (and still shows this sheet); else it fades where it is
      const home = !opts.gone && !still() && W.origin ? tryDo(() => W.origin.rects()) : null;
      if (!(home && home.box && onScreen(home.box) && await flipClose(home))) {
        stopFlip();
        if (!d.classList.contains("closing")) { d.classList.add("closing"); await new Promise(r => setTimeout(r, still() ? 120 : 160)); }
      }
    } finally { W.leaving = false; }
    try { d.close(); } catch (_) { d.removeAttribute("open"); }
    tryDo(() => window.CNZoomPan && CNZoomPan.forget("sw:"));
  }
  function cleanup() {
    stopFlip(); dropSnap(false); W.flying = false; W.fitLater = false; W.origin = null; W.pre = null; closeSheetMenu();
    W.dlg.classList.remove("closing", "swGrow", "swFlying", "swBack", "swAway", "swReturn", "swHidden"); W.token++; stopHand(true); W.add = null;
    W.away = null; W.coming = null; W.refit = false;
    for (const n of [W.el.stage, W.el.headBar]) { n.style.willChange = ""; n.style.transformOrigin = ""; }
    for (const n of [W.el.plate, W.el.strip, W.el.headBar, W.el.stage, W.el.rule, W.el.fx, W.el.skel]) n.getAnimations?.().forEach(a => a.cancel());
    W.el.side.getAnimations?.({ subtree: true }).forEach(a => a.cancel());
    W.landing = []; W.inbound.clear(); W.stay = 0; for (const n of [W.el.strip, W.el.foot, W.el.seg, W.el.orders]) n.inert = false;
    cancelAnimationFrame(W.raf); W.raf = 0; W.fx = [];
    tip(null);
    // the messages panes are the Engrave card's too: they go back to it
    W.el.detail.innerHTML = "";
  }

  /* ── header ── */
  function stockOf(r) {
    const st = r.stock || {}; const wPt = st.wPt || (st.wIn || 0) * PT_PER_IN, hPt = st.hPt || (st.hIn || 0) * PT_PER_IN;
    return wPt > 0 && hPt > 0 ? { wPt, hPt } : stockFor(r.metal);
  }
  const setNoOf = r => r.draft ? 0 : r.setSeq || +((/_Set-(\d+)/.exec(r.folder || r.fileBase || "") || [])[1]) || 0;
  const sheetNoOf = r => r.sheetIndex || +((/_Sheet-(\d+)/.exec(r.folder || r.fileBase || "") || [])[1]) || r.page || 1;
  // the name a sheet is called by (charm-nest-sheet-name.js): "Sheet 3" in a set (its number there), "Draft 5" outside every set (its page in the run)
  const shortOf = r => window.CharmNestSheetName ? CharmNestSheetName.short(r) : `Sheet ${sheetNoOf(r)}`;
  const nameOf = r => window.CharmNestSheetName ? CharmNestSheetName.name(r) : `${CODE[r.metal] || ""} Sheet ${sheetNoOf(r)}`.trim();
  function head(r, prelim) {
    const E = W.el, m = r.metal;
    E.metal.textContent = CODE[m] || labelOf(m); E.metal.style.setProperty("--c", colorOf(m));
    E.title.textContent = shortOf(r);
    const sn = setNoOf(r), started = r.cardStartedAt || r.createdAt;
    const date = started ? new Date(started).toLocaleDateString(undefined, { month: "short", day: "numeric" }) : (r.day || "");
    const working = r.draft || /_working_/.test(r.fileBase || "");
    E.sub.textContent = [labelOf(m), sn ? `Set ${sn}` : "", date, working ? "filling · joins a set when full" : r.folder || r.fileBase || ""].filter(Boolean).join(" · ");
    E.sub.title = r.folder || r.id || "";
    W.dlg.setAttribute("aria-label", r.folder || shortOf(r));
    const st = E.state.querySelector("span");
    if (E.stateSeal) { const h = prelim ? null : sheetSeal(r); if (E.stateSeal._h !== h) { E.stateSeal._h = h; if (h !== null) E.stateSeal.innerHTML = h; } }
    // a sheet an order in the Review tab holds back says so, once, above its orders (charm-nest-library-review-hold.js); nothing until the record is read
    tryDo(() => { if (E.hold && window.LibraryReviewHold) window.LibraryReviewHold.paint(E.hold, prelim ? "" : (r.id || r.sheetId)); });
    if (prelim) { E.state.className = "swState"; st.textContent = "…"; E.state.title = ""; }
    else laserState(r);
    if (!prelim || !W.setSheets.length) renderSheetChips();
    tryDo(mcButton);
    tryDo(() => window.CNSheetBusy && CNSheetBusy.soon());   // (SHEETBUSY: the header's "Updating…" is the sheet shown now)
  }
  /* LASERWIN (Paul, 11 Nov 2026): a sheet in a set is cut with the whole set. The window said "Ready for laser" from the sheet's own readiness while its set was still
   * In progress in the Library (which moves a set to Laser cutting only when every sheet of it is ready: CharmNestReadiness.laserGroup, LibraryDone.canComplete). Now it says
   * the set is not there yet. A sheet in no set, or a set this page cannot read (its record, or one of its sheets, not here), keeps the words it had. */
  const SET_WAIT = "This sheet is ready · its set is not in Laser cutting yet (it is cut with the whole set)";
  // (a sheet of the set, as this page holds it: the Library's record, its list, this computer's copy; none: the set cannot be read here)
  const mateOf = sid => tryDo(() => window.LibraryDone && LibraryDone.recordOf && LibraryDone.recordOf(sid)) || (tryDo(() => S.library.rows) || []).find(x => x.id === sid)
    || tryDo(() => { const L = slOn("sheetwin"); if (L && L.get(sid)) return L.get(sid); const St = window.CharmNestStore; return St ? St.get("sheets", sid) || St.get("sheetFull", sid) : null; }) || null;
  /** True only when `r` is in a real set and that set, read here, is not ready as a whole. */
  function setHolds(r) {
    if (!r || !r.setId || r.draft || r.solidIncluded === false) return false;
    const id = r.id || r.sheetId, LR = window.LaserReview, LD = window.LibraryDone, RD = window.CharmNestReadiness;
    // (the Library has the set in Laser cutting: its own answer wins)
    if (tryDo(() => LD && LD.canComplete && LD.canComplete("sheet", id)) || tryDo(() => LR && LR.canCut && LR.canCut(r))) return false;
    const set = W.set && W.set.setId === r.setId ? W.set : null, ids = set && Array.isArray(set.sheetIds) ? set.sheetIds : [];
    if (!ids.length || !RD || !RD.laserGroup) return false;
    const sheets = ids.map(sid => sid === id ? r : mateOf(sid));
    if (sheets.some(x => !x)) return false;
    const g = tryDo(() => RD.laserGroup(set, sheets.map(s => LR && LR.projected ? LR.projected(s) : s)));
    return !!g && g.ready === false;
  }
  /** The state pill, the Mark completed / Reopen sheet button and the live board, from the sheet's record (and its set, once read: loadSet draws it again). */
  function laserState(r) {
    const E = W.el, st = E.state.querySelector("span"), m = r.metal, sn = setNoOf(r);
    const done = !!(r.laserDoneAt || (window.LibraryDone && LibraryDone.isDone && LibraryDone.isDone(r)));
    const own = !done && !!window.LaserReview && LaserReview.sheet(r).ready;
    const wait = own && setHolds(r), ready = own && !wait;   // (LASERWIN: ready on its own, its set not yet: not "Ready for laser")
    E.state.className = "swState" + (done ? " done" : ready ? " ready" : "");
    st.textContent = done ? "Completed" : ready ? "Ready for laser" : wait ? "Sheet ready · set not in Laser cutting yet" : (r.releaseFull || r.intakeFinalized) ? "Released" : "In progress";
    E.state.title = wait ? SET_WAIT : "";
    // a sheet still filling is not cut yet: it can be marked completed once it is released (or taken back when it was)
    E.done.hidden = !window.LibraryDone || !window.LibraryDone.mark || (!done && !LibraryDone.canComplete('sheet',r.id || r.sheetId));
    // (LASERWIN, Paul 11 Nov 2026: the Library calls it Reopen; this said "Move back to current")
    E.done.textContent = done ? "Reopen sheet" : "Mark completed";
    E.done.title = done ? "Reopen sheet · back to Laser cutting" : "";
    E.done.onclick = () => markDone(!done);
    // the live stations board (employee console): a sheet that is ready for the laser, open here, is what the Laser station is on now
    tryDo(() => { if (window.CNLive) { if (ready) CNLive.sheet(`${nameOf(r) || `${CODE[m] || labelOf(m)} Sheet ${sheetNoOf(r)}`}${sn ? ` · Set ${sn}` : ""}`); else CNLive.close("laser"); } });
  }
  /** The sheet's own completion seal in the header, beside "Completed" (the Library's card and Completed row draw the same one, LASER CUT): the very
   *  same component (Seal.sheetCut, 72 px, zoom x1.8) and the very same rule (LibraryDone.cutStamp): ONE seal, the latest completion, only while the sheet
   *  is completed (Paul, 7 Oct 2026: "one seal per each sheet ... no interim seals no duplicates"). A reopened sheet shows none here (every stamp stays in its
   *  record and on its order timelines); a sheet nobody cut has none, and none is made up. */
  function sheetSeal(r) {
    try {
      if (!window.Seal || !Seal.sheetCut || !window.LibraryDone || !LibraryDone.cutStamp || !r) return "";
      return Seal.sheetCut(LibraryDone.cutStamp(r), { owner: "sheet:" + (r.id || r.sheetId || "") });
    } catch (e) { console.warn("sheet window: completed seal", e); return ""; }
  }
  async function markDone(done) {
    // LASERWIN (Paul, 11 Nov 2026): the Library's rule here too: a sheet whose set is not in Laser cutting is not marked; the same words as the header
    if (done && W.rec && tryDo(() => LaserReview.sheet(W.rec).ready) && setHolds(W.rec)) { toast(SET_WAIT, "bad", 6000); tryDo(() => laserState(W.rec)); return; }
    // (INSTANT, Paul 23 Nov 2026: the header says Completed (or back in Laser cutting) at the press, once the press's own checks passed (LibraryDone.mark: onSend); the cloud records it behind the screen, its seal is
    //  drawn when its answer brings it, and a mark it refuses puts the header back and is said in red)
    const id = W.id, rec0 = W.rec, was = rec0 && rec0.laserDoneAt; let shown = false;
    const show = () => { if (shown || W.id !== id || !W.rec) return; shown = true; W.rec.laserDoneAt = done ? Date.now() : null; head(W.rec, false); const st = W.el.state, t = st && st.querySelector("span"); if (t && !done) { st.className = "swState ready"; t.textContent = "Ready for laser"; W.el.done.textContent = "Mark completed"; W.el.done.onclick = () => markDone(true); } };
    try {
      const result = await LibraryDone.mark("sheet", id, done, { via: "Sheet window", onSend: show });
      if (!result || W.id !== id || !W.rec) return;   // (null: the same press is in hand already)
      W.rec.laserDoneAt = done ? result.at || Date.now() : null;
      // (the sheet's record as the server wrote it: who marked it and its seal, so the header draws that seal and not a guess)
      for (const p of result.process || []) if (p && p.kind === "sheet" && p.id === id && p.patch) Object.assign(W.rec, p.patch);
      head(W.rec, false);
      // where the sheet went, said slowly where the eye already is (Paul, 27 Sep): the state pops, and a note under it
      // names the Library tab that holds the sheet now, with Undo
      animate(W.el.state, [{ transform: "scale(.8)", opacity: .4 }, { transform: "scale(1.1)", opacity: 1, offset: .45 }, { transform: "none", opacity: 1 }], 700, { fill: "none" });
      swNote(W.el.state, { text: done ? (result.setId && !result.setDone ? "Completed · stays with its unfinished set" : "Moved to Library › Completed") : "Back in Library › Current", actions: [{ label: "Undo", title: done ? "Move it back to Current" : "Mark it completed again", fn: () => { if (W.id === id && W.dlg.open && W.rec) markDone(!done); } }] });
    } catch (e) { toast("Could not mark the sheet: " + e.message, "bad", 6000); if (shown && W.id === id && W.rec) { W.rec.laserDoneAt = was || null; head(W.rec, false); } }
  }

  /* ── the set's sheets, as tabs ── */
  async function loadSet(tok) {
    const rec = W.rec; if (!rec.setId) { W.set = null; W.setSheets = []; renderSheetChips(); return; }
    try {
      const live = window.Sets && [...(B.sets?.values?.() || [])].find(x => x.setId === rec.setId);
      let set = live || (W.set && W.set.setId === rec.setId ? W.set : null);
      if (!set) { const r = await api("charmNestLibrary", { op: "setGet", setId: rec.setId }, { quiet: true }); set = r.set; }
      if (tok !== W.token || !set) return;
      W.set = set;
      if (W.rec === rec) tryDo(() => laserState(rec));   // (LASERWIN, Paul 11 Nov 2026: the set is read now: the header says whether it is in Laser cutting)
      W.setSheets = (set.sheetIds || []).map(sid => sheetInfo(sid, set)).filter(Boolean)
        .sort((a, b) => (a.metal || "").localeCompare(b.metal || "") || a.n - b.n);
      renderSheetChips(); if (W.sel) lightChips(W.sel.rid);
      if (W.view === "sheet") renderSheetPane(); else if (W.sel) renderTrail(W.sel);
      const unknown = W.setSheets.filter(x => x.guess); if (unknown.length) readUnknown(unknown, tok);
    } catch (e) { console.warn("sheet window: set", e); }
  }
  /** A sheet of the set that nothing on this page names (no Library row yet, no label file, not held live) is read from its own record
   *  once: its chip and its tags on the orders said "GF 1" for it, whatever its metal. Until then it is just "Sheet". */
  async function readUnknown(list, tok) {
    // LOCAL (28 Oct 2026): a sheet this computer holds names itself; the others are read in ONE call (getMany: their list entries), where each was a whole getSheet
    const St = window.CharmNestStore, name = (x, rec) => Object.assign(x, { metal: rec.metal || "", n: sheetNoOf(rec), name: rec.folder || rec.fileBase || x.name, guess: false });
    const ask = [];
    for (const x of list) { const L = slOn("sheetwin"), rec = (L && L.get(x.id)) || (St ? St.get("sheets", x.id) || St.get("sheetFull", x.id) : null); if (rec) name(x, rec); else ask.push(x); }   // (SHEETLIVE: the one copy first)
    if (ask.length) {
      try {
        const r = await api("charmNestLibrary", { op: "getMany", keys: ask.map(x => "s:" + x.id) }, { quiet: true, timeoutMs: 12000 }), recs = (r && r.recs) || {};
        for (const x of ask) { const v = recs["s:" + x.id]; if (v && v.rec) { name(x, v.rec); if (St) St.put("sheets", x.id, v.rec, v.rev || ""); tryDo(() => { const L = slOn("sheetwin"); if (L) L.put(x.id, v.rec, { rev: v.rev || "", from: "sheetwin" }); }); } }
      } catch (_) { /* they stay "Sheet": nothing is invented */ }
    }
    if (tok !== W.token || !W.dlg || !W.dlg.open) return;
    W.setSheets.sort((a, b) => (a.metal || "").localeCompare(b.metal || "") || a.n - b.n);
    renderSheetChips(); if (W.sel) lightChips(W.sel.rid);
    if (W.view === "sheet") renderSheetPane(); else if (W.sel) renderTrail(W.sel);
  }
  function sheetInfo(sid, set) {
    if (sid === W.id && W.rec) return { id: sid, metal: W.rec.metal, n: sheetNoOf(W.rec), name: W.rec.folder || W.rec.fileBase || sid };   // (this window's own sheet: its record is read)
    const lib = (S.library.rows || []).find(r => r.id === sid);
    if (lib) return { id: sid, metal: lib.metal, n: sheetNoOf(lib), name: lib.folder || lib.fileBase || sid };
    const lf = (set.labelFiles || []).find(f => f.sheetId === sid), name = lf?.sheet || "";
    const code = (/^([A-Z0-9]+)_/.exec(name) || [])[1];
    const live = allSheets().find(p => p.sheetId === sid), no = live?.sheetIndex || +((/_Sheet-(\d+)/.exec(name) || [])[1]) || 0, metal = live?.metal || METAL_OF_CODE[code] || "";
    // (nothing names it: not a gold sheet 1 by default; readUnknown reads its record)
    return { id: sid, metal, n: no || 1, name: name || sid, guess: !(metal && no) };
  }
  /* The set's sheets as one pill and a menu (Paul, 5 Oct 2026, 04:33 UTC: "Add drop down menu for the Sheets just like the new back
     engraving menu."): the row of chips ran out of room (it scrolled with its bar hidden, and below 980 px it was not there at
     all, so a set's other sheets could not be reached). The pill is SheetMenu's own (charm-nest-sheet-menu.js, the very component
     the Nest tab's cards use): the sheet in the window, with the order in hand's pieces on it, and a chevron; its menu lists every
     sheet of the set with what the chips said (metal, number, the pieces of the order in hand, freed room) and a pick is
     switchSheet, the chips' own path. Without the component the chips are drawn exactly as before. The menu is built when it is
     opened, never per sheet while closed; the pill is updated, not redrawn, when the window repaints or the order in hand changes. */
  const sheetMenuLib = () => { const M = window.SheetMenu; return M && typeof M.mount === "function" ? M : null; };
  const chipList = () => W.setSheets.length ? W.setSheets : (W.rec ? [{ id: W.rec.id, metal: W.rec.metal, n: sheetNoOf(W.rec) }] : []);
  const chipItem = s => {
    const freed = (FREED.get(s.id) || []).length, n = (W.lit && W.lit.get(s.id)) || 0, order = W.litRid;
    return { id: s.id, label: s.guess ? "Sheet" : `${CODE[s.metal] || ""} ${s.n}`.trim(), color: colorOf(s.metal), sub: s.name || "", badge: n || "", note: freed ? "freed room" : "", current: s.id === W.id,
      title: `${s.name || ""}${n ? ` · ${n} piece${n === 1 ? "" : "s"} of ${order ? "order " + order : "this order"} here` : ""}${freed ? " · has freed room" : ""}`.replace(/^ · /, "") };
  };
  function paintSheetMenu(list, M) {
    const items = list.map(chipItem), sig = JSON.stringify(items);
    if (!W.menu) {
      W.el.sheets.textContent = "";
      W.menu = M.mount(W.el.sheets, { items, key: "sheetwin", label: "Sheets in this set", onPick: id => { if (id && id !== W.id) switchSheet(id); } });
      W.menuSig = sig; return;
    }
    if (W.menuSig !== sig) { W.menuSig = sig; W.menu.update(items); }
  }
  /** Shut the sheets menu where it is open (the window closes, or Esc is pressed in it). */
  function closeSheetMenu() { const m = W.menu; if (!m) return false; const was = typeof m.isOpen === "function" && m.isOpen(); if (was && typeof m.close === "function") m.close(); return was; }
  function renderSheetChips() {
    const E = W.el, list = chipList(), M = sheetMenuLib();
    E.sheets.hidden = list.length < 2;
    if (M) { E.sheets.classList.add("swPill"); if (list.length > 1 || W.menu) paintSheetMenu(list, M); return; }
    E.sheets.classList.remove("swPill");
    E.sheets.innerHTML = list.map(s => `<button type="button" class="swChip" data-sheet="${esc(s.id)}" style="--c:${colorOf(s.metal)}"${s.id === W.id ? ' aria-current="true"' : ""} title="${esc(s.name || "")}${FREED.get(s.id)?.length ? " · has freed room" : ""}"${FREED.get(s.id)?.length ? " data-freed" : ""}><i></i>${s.guess ? "Sheet" : `${esc(CODE[s.metal] || "")} ${s.n}`}<b></b></button>`).join("");
    E.sheets.querySelectorAll("[data-sheet]").forEach(b => b.onclick = () => { if (b.dataset.sheet !== W.id) switchSheet(b.dataset.sheet); });
  }
  function lightChips(rid) {
    const counts = new Map(), ps = orderPieces(rid);
    if (ps) { for (const p of ps) if (!p.gone && p.nested && p.sheetId) counts.set(p.sheetId, (counts.get(p.sheetId) || 0) + 1); }
    else {
      if (rid && W.set?.orders?.[rid]) for (const l of linesOf(W.set.orders[rid])) for (const c of l.copies || []) counts.set(c.sheetId, (counts.get(c.sheetId) || 0) + 1);
      if (rid) for (const p of W.pools.get(rid) || []) if (p.sheetId && !counts.has(p.sheetId) && !["abandoned", "superseded"].includes(p.state)) counts.set(p.sheetId, 1);
    }
    W.lit = counts; W.litRid = rid || "";
    if (W.menu) { const M = sheetMenuLib(); if (M) paintSheetMenu(chipList(), M); return; }
    W.el.sheets.querySelectorAll("[data-sheet]").forEach(b => { const n = counts.get(b.dataset.sheet) || 0; b.classList.toggle("lit", n > 0); b.querySelector("b").textContent = n || ""; });
  }
  const linesOf = o => Array.isArray(o?.lines) ? o.lines : Object.values(o?.lines || {});
  function switchSheet(id, opts = {}) {
    const i = W.setSheets.findIndex(s => s.id === id), j = W.setSheets.findIndex(s => s.id === W.id);
    open(id, Object.assign({ slide: i >= 0 && j >= 0 && i < j ? "right" : "left", keepSet: true }, opts));
  }
  function slidePlate(dir) {
    const d = dir === "right" ? 1 : -1;
    animate(W.el.plate, [{ opacity: .15, transform: `translateX(${-d * 36}px)` }, { opacity: 1, transform: "none" }], 300);
  }

  /* INSTANT (Paul, 23 Nov 2026: "nowhere in the application is the system allowed to make the user wait"): what a press on a viewer has already changed on this screen while the cloud does it.
     OFFNOW: the pieces taken off (id → { sheet, until }): drawn gone at the press, whatever the older record still says, until the sheet's record no longer lists them or the cloud refused (3 min at the most).
     BACKNOW: the orders whose hold was released here (order → until): out of the On hold list at the press. */
  const OFFNOW = new Map(), BACKNOW = new Map(), NOW_MS = 180000;
  const offNow = (ids, sheet, on) => { for (const id of ids) { if (on) OFFNOW.set(id, { sheet, until: Date.now() + NOW_MS }); else OFFNOW.delete(id); const y = W.byPool.get(id); if (y) y.gone = on; } if (W.dlg && W.dlg.open && W.rec) paintBase(); };
  const alive = (m, k) => { const x = m.get(k); if (!x) return false; if ((x.until || x) > Date.now()) return true; m.delete(k); return false; };
  /* ── the record's pieces ── */
  function indexPieces() {
    const pieces = piecesOf(W.rec);
    if (OFFNOW.size) { const here = new Set(pieces.map(x => x.poolId).filter(Boolean)); for (const x of pieces) if (x.poolId && alive(OFFNOW, x.poolId)) x.gone = true; for (const [k, x] of [...OFFNOW]) if (x.sheet === W.id && !here.has(k)) OFFNOW.delete(k); }
    W.pieces = pieces; W.byId = new Map(pieces.map(x => [x.id, x])); W.byPool = new Map(pieces.filter(x => x.poolId).map(x => [x.poolId, x]));
    W.orders = new Map(); for (const x of pieces) { const k = x.rid || "—"; if (!W.orders.has(k)) W.orders.set(k, []); W.orders.get(k).push(x); }
    for (const x of pieces) x.eng = engOf(x);
  }
  // a record's placements as pieces: where each lies, and whose it is (the order view draws them too: drawOrder)
  function piecesOf(rec) {
    const saved = new Map((rec.charms || []).map(c => [c.id, c]));
    const pieces = [];
    // The record's own list of pool ids says which pieces are on it (the cloud's rule): a placement whose charm names a piece that list no longer holds was taken off (a Hold or a cancel
    // made on another computer, written to the list at once; the page that made it rewrites the drawing a moment later): it is not drawn, listed or counted. A record with no list
    // (an old one) and a list that is empty with nothing taken off say nothing, and every placement stands.
    const listed = Array.isArray(rec.poolIds) && (rec.poolIds.length || rec.dirty === true) ? new Set(rec.poolIds.map(String)) : null;
    // (DUPID, Paul 27 Oct 2026, order 4208640203: of two pieces of an older sheet that share one id, the placement is the one the record's poolIds names, as the order check reads it)
    const PP = window.CharmNestPoolPieces, of = PP && typeof PP.placedCharms === "function" ? new Map(PP.placedCharms(rec).map(x => [x.p, x.c])) : null;
    for (const p of rec.placements || []) {
      const c = (of && of.get(p)) || saved.get(p.id) || {};
      const name = c.name || p.name || "", poolId = c.poolId || null;
      if (listed && poolId && !listed.has(String(poolId))) continue;
      const rid = String(c.order || "").split("/")[0] || (poolId ? poolId.split("_")[0] : "");
      const m = / · (\d+)\/(\d+)$/.exec(name), copy = poolId ? +poolId.split("_").pop() || 1 : m ? +m[1] : 1;
      pieces.push({ id: p.id, p: { cxPt: +p.cxPt, cyPt: +p.cyPt, angle: +p.angle || 0, scale: +p.scale || 1, wPt: +p.wPt || 10, hPt: +p.hPt || 10 },
        // (CUSTOMORDERS, Paul 28 Oct 2026: a custom piece of no order is its own order, CUSTOM-<yyyymmdd>-<n>)
        // (SKUFIX, 12 Nov 2026: this comment once sat in the middle of the line and hid sku, name, copy and qty: the order list said "undefined")
        c: null, poolId, rid: /^\d+$/.test(rid) || /^CUSTOM-\d{8}-\d{1,6}$/.test(rid) ? rid : "", sku: c.sku || (name.split(" · ")[1] || "").trim() || c.layer || "", name, copy, qty: m ? +m[2] : 1,
        tx: poolId ? poolId.split("_")[1] : "", sourceId: c.sourceId, index: c.index, hash: c.hash, thumb: c.thumbUrl || null,
        // (MULTIDRAW, Paul 28 Nov 2026: which charm of a custom file of several the piece is, and its own size, as its record says them: fileCharm)
        customIndex: c.customIndex, ownFile: c.custom === true, recW: +c.widthPt || 0, recH: +c.heightPt || 0,
        // (pairs: the ear a piece is, when the record says so; an old record says nothing and the window asks OrderPieces)
        // (amendment 2: every earring piece says its ear, and `mirror` when it is the mirror image of the drawn design; a record's own `pieceSides` map says the ear of a piece whose charm does not)
        side: c.side === "L" || c.side === "R" ? c.side : poolId && rec.pieceSides && (rec.pieceSides[poolId] === "L" || rec.pieceSides[poolId] === "R") ? rec.pieceSides[poolId] : null,
        bodyIndex: c.bodyIndex, groupKey: c.groupKey || null, groupSize: c.groupSize || 0, mirror: c.mirror === true, custom: customOf(c), fit: inPlaceFitOf(c) });
    }
    return pieces;
  }
  const pageLive = id => allSheets().find(p => p.sheetId === id && p.placements.length) || null;
  const liveOf = id => { const p = pageLive(id); return p && slOn("sheetwin") && cloudPage(p) && !(W.mcLive && W.mcLive.has(id)) ? null : p; };   // (SHEETLIVE: in cloud mode the one copy's record, never a page copy; the carrier's own page as before)
  const orderLiveOf = id => { const p = pageLive(id); return p && slOn("orderwin") && cloudPage(p) ? null : p; };   // (SHEETLIVE: the order window's Sheet tab, the same rule)
  /* (MCINSTANT, 28 Oct 2026) The records this window read (a sheet switched back to is drawn from its own record at once, then read again behind it): LOCAL (the same day), they are this
     computer's copy (charm-nest-store.js 'sheetFull'), the one every opening reads first, so this page holds no list of its own. */
  const RECS = { get: id => { const L = slOn("sheetwin"); return L ? L.full(id) : (window.CharmNestStore ? CharmNestStore.get("sheetFull", id) : null); } };   // (SHEETLIVE: the one copy's whole record)
  /** What decides the plate: each piece where it lies, whose it is and what it is drawn from. */
  const layoutSig = rec => JSON.stringify(piecesOf(rec).map(x => [x.id, +x.p.cxPt.toFixed(3), +x.p.cyPt.toFixed(3), +(+x.p.angle).toFixed(3), +(+x.p.scale).toFixed(5), x.poolId, x.sourceId, x.index, x.hash, x.side, x.mirror]));
  /** A custom design's piece (CUSTOMPOOL: sent from the Charm Editor; the record's charm keeps its `frozen`): what the window says of it and opens it with, else null. */
  const customOf = c => { const f = c && c.frozen; return f && f.designId ? { designId: String(f.designId), version: +f.version || 0, name: f.name || "", customId: f.customId || "", orderless: !!f.orderless, by: f.by || "", widthMm: f.widthMm, heightMm: f.heightMm } : null; };
  /** A live sheet as a record, enough to draw its plate (its own record is read behind it). */
  function recOfLive(sh) {
    return { id: sh.sheetId, metal: sh.metal, sheetIndex: sh.sheetIndex || null, page: sh.page, setId: sh.setId || null, setSeq: sh.seq || null, draft: !!sh.draft, runId: sh.runId || null, fileBase: sh.fileBase || "",
      charms: sh.charms.map(c => Object.assign(hopEntry(c), { layer: c.layer, side: c.side, bodyIndex: c.bodyIndex, groupKey: c.groupKey, groupSize: c.groupSize, mirror: c.mirror }, c.manual ? { manual: c.manual } : {}, c.frozen ? { frozen: c.frozen } : {})),   // (the entry a record holds for a charm, as a move writes it)
      placements: sh.placements.map(p => Object.assign({}, p)), stock: stockFor(sh.metal, sh), shippedOut: sh.shippedOut || null };
  }
  /** The sheet drawn now from what the page holds; null when it holds nothing to draw it from. -> { sig } once its plate is drawn. */
  function openEarly(id, tok) {
    const live = liveOf(id), kept = RECS.get(id) || null, rec0 = kept ? hopOverlay(kept) : live ? recOfLive(live) : null;
    if (!rec0 || !(rec0.placements || []).length) return null;
    W.rec = rec0; W.st = stockOf(rec0); W.live = live;
    indexPieces(); if (MC.on && MC.id === id) mcReattach();
    fitPlate();
    if (!W.live) return null;
    const byId = new Map(W.live.charms.map(c => [c.id, c]));
    for (const x of W.pieces) x.c = byId.get(x.id) || null;
    if (!W.pieces.length || W.pieces.some(x => !x.c)) { for (const x of W.pieces) x.c = null; return null; }
    geometryReady(tok); veil(null);
    return { sig: layoutSig(rec0) };
  }
  // room that something has gone into since (an arrival, a move, a restore) is no longer shown as free
  function pruneFreed() {
    if (W.flow || !W.freed.length) return;
    const live = W.pieces.filter(x => !x.gone), target = fillTarget();
    let G = null; if (target) try { G = plateGrid(target); } catch (_) {}
    W.freed = W.freed.filter(g => freeStill(g, G, target, gh => live.some(x => Math.hypot(x.p.cxPt - gh.x.p.cxPt, x.p.cyPt - gh.x.p.cyPt) < Math.min(gh.x.p.wPt || 20, gh.x.p.hPt || 20) / 2)));
    setFreed(W.id, W.freed);
  }

  /* ── geometry: the live page's charms, or the master designs placed as recorded ── */
  const fileGeoms = new Map();
  /** SRCLIST (Paul, 22 Nov 2026, RG Sheet 1): the design files of a record's pieces: its `sources`, with one made from a piece's own entry (its aiPath / aiUrl, under its sourceId) for each
      design the list does not name (charm-nest-pool-pieces.js sourcesOf). The cloud puts pieces on a record without listing their designs there, and such a piece was drawn as a box. */
  const recSources = rec => { const PP = window.CharmNestPoolPieces; return PP && typeof PP.sourcesOf === "function" ? PP.sourcesOf(rec) : (rec && rec.sources) || []; };
  async function loadGeometry(tok) {
    const rec = W.rec, live = W.live;
    if (live) {
      const byId = new Map(live.charms.map(c => [c.id, c]));
      for (const x of W.pieces) x.c = byId.get(x.id) || null;
      if (W.pieces.some(x => !x.c)) { W.live = null; for (const x of W.pieces) x.c = null; }
      else return geometryReady(tok);
    }
    const srcs = recSources(rec), byId = new Map(srcs.map(s => [s.id, s])), got = new Map();
    const needed0 = [...new Set(W.pieces.map(x => x.sourceId).filter(Boolean))].map(id => byId.get(id)).filter(Boolean);
    // LOCAL (Paul, 28 Oct 2026): the master designs this page or this computer keeps (Pool.keptMaster: charm-nest-store.js) are taken first, all at once and with no veil, no
    // download and no parse; only what must still be read says so
    await Promise.all(needed0.map(async s => { const k = await keptGeom(s); if (k) got.set(s.id, k); }));
    if (tok !== W.token) return;
    const needed = needed0.filter(s => !got.has(s.id));
    let done = 0; const failed = [];
    if (needed.length) veil(`Drawing the live sheet · design 0 of ${needed.length}`);
    const one = async s => {
      try { got.set(s.id, await sourceGeom(s)); } catch (e) { failed.push(s.name || s.id); console.warn("sheet window: design", s.name, e); }
      done++; if (tok === W.token) veil(`Drawing the live sheet · design ${done} of ${needed.length}`);
    };
    const queue = needed.slice(), lanes = Array.from({ length: Math.min(4, queue.length) }, async () => { while (queue.length) await one(queue.shift()); });
    await Promise.all(lanes);
    if (tok !== W.token) return;
    for (const x of W.pieces) {
      const g = got.get(x.sourceId); if (!g) continue;
      if (g.pool) { const b = await pieceBase(g, x); if (!b) continue; const c = Pool.cloneCharm(b, x.id); Object.assign(c, { name: x.name, order: x.rid || c.order, poolId: x.poolId, metal: rec.metal }); x.c = await withOwnArt(c, x, x.poolId ? poolRowOf(x.poolId, x.rid) : null); }   // (SHEETBACK: the piece's own artwork edit over the master)
      else { const c = await fileCharm(g, x, rec); if (c) x.c = c; }   // (DETAILPIECE: a piece of a file is never left out for a hash the file does not read to: see fileCharm)
    }
    if (failed.length) toast(`${failed.length} design${failed.length === 1 ? "" : "s"} could not be read (${failed.slice(0, 3).join(", ")}); ${failed.length === 1 ? "it shows" : "they show"} as outlines`, "bad", 7000);
    // (MCLIBRARY: a sheet Manual Control holds from its record keeps its own charms, the ones it checks and saves, through a read of the window)
    if (MC.sh && MC.sh._standalone && MC.sh.sheetId === W.id && (MC.on || MC.claiming)) { const own = new Map(MC.sh.charms.map(c => [c.id, c])); for (const x of W.pieces) if (own.has(x.id)) x.c = own.get(x.id); }
    geometryReady(tok);
  }
  /** The charm to draw THIS piece from (amendment 2: left and right earrings are mirror images). A piece that carries an ear and a body (an earring pair's piece, matching or mismatched)
      is drawn from its own body, turned left to right when its saved descriptor says `mirror: true`: Pool.ensureBase makes it once per design and body (the one place that turns geometry
      over, CharmNestPair.pieceGeometry). Every other piece, and an old sheet that never recorded an ear, is drawn from the design's one charm exactly as before; the mirror is never
      guessed from the ear (a sheet cut before this was never mirrored). null when its own body cannot be made: the piece then shows as an outline, never from the wrong body or the wrong way. */
  async function pieceBase(g, x) {
    const base = g && g.base;
    // (a piece with no ear whose record's charm hash is ONE body's, not the design's whole charm's: a line that made one charm of a design drawn twice, Paul 11 Oct 2026; an old record holds the whole charm's hash and is drawn whole)
    if (base && g.src && x.hash && !(x.side === "L" || x.side === "R") && window.Pool && typeof Pool.soloBase === "function") {
      // (BODYID: the body a piece the cloud made says it is cut from, on its record or its pool row, before any hash)
      try { return (await Pool.soloBase(g.src, { hash: x.hash, poolId: x.poolId, oneBody: x.oneBody, bodyIndex: x.bodyIndex })) || base; } catch (e) { console.warn("sheet window: piece geometry", x.poolId, e); return base; }
    }
    if (!base || !g.src || !(x.side === "L" || x.side === "R") || x.bodyIndex == null || !Number.isInteger(+x.bodyIndex) || !window.Pool || typeof Pool.ensureBase !== "function") return base;
    try { return (await Pool.ensureBase(g.src, { side: x.side, bodyIndex: +x.bodyIndex, mirror: x.mirror === true })) || null; }
    catch (e) { console.warn("sheet window: piece geometry", x.poolId, e); return null; }
  }
  /** A design kept by this page or this computer for a sheet's source (a master design, named by its file and its drawing's hash), as sourceGeom answers it; null when none is kept. */
  async function keptGeom(s) {
    if (!s || !s.pool || !s.sku || !s.path || !s.hash || s.custom || /^cust:/.test(String(s.id || "")) || /(?:^|\/)charmnest\/(?:sandbox\/)?custom\//i.test(String(s.path)) || !window.Pool || !Pool.keptMaster) return null;
    try { const src = await Pool.keptMaster(s.path, s.hash); return src ? { pool: true, base: src.charms[0], src } : null; } catch (_) { return null; }
  }
  async function sourceGeom(s) {
    { const k = await keptGeom(s); if (k) return k; }   // (LOCAL: kept here, see keptGeom)
    // Custom uploads share the pool, but have their own saved artwork rather than a master SKU. Older sheets kept
    // only the source id/path, so they remain readable before the explicit custom flag was added to descriptors.
    const customPath = value => {
      let path = String(value || ""); try { path = decodeURIComponent(path); } catch (_) {}
      return /(?:^|\/)charmnest\/(?:sandbox\/)?custom\//i.test(path);
    };
    const custom = !!s.custom || /^cust:/.test(String(s.id || "")) || customPath(s.path) || customPath(s.url);
    if (s.pool && s.sku && !custom) {
      const entry = Master.entryFor(s.sku) || await Master.fetchEntry(s.sku); if (!entry) throw new Error(`${s.sku} is no longer in the master library`);
      const size = (Pool.sizeKeyOf ? Pool.sizeKeyOf(entry, s.path) : Object.entries(entry.sizes || {}).find(([, v]) => v && v.aiPath === s.path)?.[0]) || null;   // (a design scaled to the size chosen names it in its path: SIZEFIT)
      /* CUTFROM (Paul, 28 Nov 2026, GF_Nov.25.26_Set-1_Sheet-4: KANGAROO_1 updated in the repository, 40% larger; its two pieces on the sheet are the older drawing, as the sheet's .ai has them, and the window drew the
         new one): a piece whose record names another file than the repository draws now is drawn from the file it was cut from, the one the sheet's own file is made with; that file unreadable: the repository's, as before */
      const cur = size ? (((entry.sizes || {})[size]) || {}).aiPath : entry.aiPath;
      if (!size && s.path && cur && String(s.path) !== String(cur)) {
        try { const own = Object.assign({}, entry, { aiPath: String(s.path), aiUrl: null, thumbUrl: null, charmHash: s.hash || entry.charmHash, edited: null, sizeFix: null }), src0 = await Pool.masterCharm(own, null); if (src0 && src0.charms && src0.charms.length) return { pool: true, base: src0.charms[0], src: src0 }; }
        catch (e) { console.warn("sheet window: the file the piece was cut from", s.path, e); }
      }
      const src = await Pool.masterCharm(entry, size); return { pool: true, base: src.charms[0], src };
    }
    const key = s.path || s.url; if (!key) throw new Error("the file was never saved");
    if (!fileGeoms.has(key)) fileGeoms.set(key, (async () => {
      const bytes = await CharmNestAssets.bytes(s.url || (await api("charmNestOutput", { op: "url", path: s.path })).url);
      const parsed = await CharmNestPDF.parseSource(bytes, s.name || "sheet.ai");
      const g = await (CharmNestPDF.groupCharmsAsync || CharmNestPDF.groupCharms)(parsed, { minPt: +S.settings.minPt || 6 });
      await CharmNestPDF.buildSilhouettes(parsed, g.charms, +S.settings.silhouetteRes || 6);
      return { pool: false, charms: g.charms };
    })().catch(e => { fileGeoms.delete(key); throw e; }));
    if (fileGeoms.size > 12) fileGeoms.delete(fileGeoms.keys().next().value);
    const geom = await fileGeoms.get(key);
    // The saved file's shapes stay shared; custom identity belongs to this descriptor, so regular file views of the
    // same artwork do not inherit the plum tint through the cache. Preserve every outline, hole, hash and dimension.
    // (MULTIDRAW: a custom file names itself, so a piece of a file of several charms is cut from its own charm by the page's piece maker: fileCharm)
    return custom ? Object.assign({}, geom, { charms: geom.charms.map(c => Object.assign({}, c, { custom: true })), file: { path: s.path || null, url: s.url || null, sku: s.sku || null } }) : geom;
  }
  function geometryReady(tok) {
    if (tok !== W.token) return;
    W.geom = true; W.pre = null; paintBase();
    if (W.mcAfterOpen && W.mcAfterOpen === W.id && !MC.on && !MC.claiming) { W.mcAfterOpen = null; setTimeout(() => { if (W.dlg && W.dlg.open && !MC.on) mcToggle({ livened: true }); }, 0); }   // (HOPLIVE: drawn as this page holds it: Manual Control starts)
    // (the piece in hand, chosen before its drawing was read: once it is, a piece that is several charms says so in its panel, Paul 18 Oct 2026)
    { const x = W.sel; if (x && W.view === "piece" && W.pieces.includes(x) && charmsIn(x) > 1) { const mm = W.el.detail.querySelector("[data-r2=mm]"); if (mm) mm.textContent = `${copyText(x)}${mmOf(x)}`; tryDo(() => renderTrail(x)); } }
    W.el.base.style.opacity = "1";
    // (the picture shown until now goes once the drawing has come in over it: never both half there)
    if (W.pieces.every(x => x.c)) { W.el.pv.style.transitionDelay = ".3s"; W.el.pv.style.opacity = "0"; }
    // (the picture the window grew out of gives way to the sheet drawn here, the two fading into each other)
    dropSnap(true);
    paintFx();
    tryDo(() => { const live = mcLiveQuiet(); if (live && !(MC.on && MC.sh === live)) mcWarm(live); });   // (MCINSTANT: a 10K / 14K sheet's checks made while it sits idle, so Manual Control starts at once)
    if (!MC.claiming) tryDo(mcButton);   // (MCLIBRARY: the switch says at once what the drawn sheet allows, a sheet loaded from its record included)
  }

  /* ── the plate: base (the charms as the Nest draws them) and fx (hover, focus, links, marks) ── */
  let boxRO = null;
  function boxSize() {
    const E = W.el;
    if (!boxRO && typeof ResizeObserver === "function") {
      boxRO = new ResizeObserver(es => {
        const t = es[es.length - 1].target, w = t.clientWidth, h = t.clientHeight; if (w < 40 || h < 40) return;   // (a closed window keeps the size it had)
        const was = W.box; W.box = { width: w, height: h };
        if (was && (was.width !== w || was.height !== h) && W.dlg && W.dlg.open && W.st) { if (W.away || W.coming) W.refit = true; else fitPlate(); }   // (fitted once it is back, not mid-flight)
      });
      boxRO.observe(E.plateBox);
    }
    return W.box || (W.dlg && W.dlg.open ? { width: E.plateBox.clientWidth, height: E.plateBox.clientHeight } : { width: 0, height: 0 });   // (a closed window is not laid out: nothing to read)
  }
  function fitPlate(force) {
    const E = W.el, st = W.st; if (!st) return;
    // (not while the sheet flies to it: it takes its new size once it has landed)
    if (W.flying && !force) { W.fitLater = true; return; }
    // (its laid-out size: a window still lifting in, or falling back under the order view, is scaled on screen)
    // (LOCAL, 28 Oct 2026: followed by a ResizeObserver, boxSize, so a sheet is drawn without forcing a layout to learn it; an opening takes the last size, and a changed one draws it again)
    const box = boxSize(); if (box.width < 40 || box.height < 40) return;
    const availW = box.width - 32, availH = box.height - 22;
    const R = Math.round(Math.max(14, Math.min(22, availW * 0.022)));
    // true scale (Paul, 28 Sep): the 100 × 50 mm frame fits the box, and the sheet is drawn at its own size in that scale
    const f = window.trueFrame && trueFrame(st), fw = f ? f.fw : st.wPt, fh = f ? f.fh : st.hPt;
    let s = (availW - R) / fw; if (R + fh * s > availH) s = (availH - R) / fh;
    let w = R + st.wPt * s, hh = R + st.hPt * s;
    w = Math.floor(w); hh = Math.floor(hh);
    E.plate.style.width = w + "px"; E.plate.style.height = hh + "px";
    const dpr = Math.min(2.5, devicePixelRatio || 1);
    W.dpr = dpr; W.R = R * dpr; W.k0 = W.k = (w * dpr - W.R) / st.wPt; W.cssW = w; W.cssH = hh;
    for (const cv of [E.rule, E.base, E.fx]) { const cw = Math.round(w * dpr), ch = Math.round(hh * dpr); if (cv.width !== cw || cv.height !== ch) { cv.width = cw; cv.height = ch; } }
    applyView();   // (MCZOOM: a zoomed view keeps its zoom and its place on the sheet when the window is resized)
    if (E.pv) E.pv.style.visibility = zoomed() ? "hidden" : "";
    // the saved preview is the plate without rulers: it sits where the plate sits
    // (inset first: set after them, it would put left and top back to auto, and the picture at the plate's corner)
    E.pv.style.inset = "auto"; E.pv.style.left = R + "px"; E.pv.style.top = R + "px"; E.pv.style.width = (w - R) + "px"; E.pv.style.height = (hh - R) + "px";
    placeSnap();
    paintRule();
    if (W.geom || (W.pre && W.pre.pieces)) paintBase(); paintFx();
  }
  /** The plate under whatever it shows: its rulers and the empty sheet, there from the first frame (the rulers are
      their own layer, so that a closing window can let them go before the sheet). */
  function paintRule() {
    const cv = W.el.rule, ctx = cv.getContext("2d"), R = W.R; if (!W.st || !cv.width) return;
    ctx.setTransform(1, 0, 0, 1, 0, 0); ctx.fillStyle = "#fffefb"; ctx.fillRect(0, 0, cv.width, cv.height);
    // (MCZOOM: zoomed, the sheet's edge is clipped to the view and the rulers follow the zoom)
    if (zoomed()) { ctx.save(); ctx.beginPath(); ctx.rect(R, R, cv.width - R, cv.height - R); ctx.clip(); sheetEdge(ctx, cv); ctx.restore(); if (R) zoomRulers(ctx, R, W.k, OX(), OY(), cv.width, cv.height); return; }
    if (R) drawRulers(ctx, R, W.k, cv.width - R, cv.height - R);
    sheetEdge(ctx, cv);
  }
  // the sheet's edge and its inset line
  function sheetEdge(ctx, cv) {
    const R = W.R, k = W.k, Wp = zoomed() ? W.st.wPt * k : cv.width - R, Hp = zoomed() ? W.st.hPt * k : cv.height - R;
    ctx.save(); ctx.translate(OX(), OY());
    ctx.strokeStyle = "rgba(176,86,63,.9)"; ctx.lineWidth = Math.max(1, .5 * lineK()); ctx.strokeRect(.5, .5, Wp - 1, Hp - 1);
    const ins = (+S.settings.insetPt || 0) * k; ctx.setLineDash([4 * W.dpr, 4 * W.dpr]); ctx.strokeStyle = "rgba(147,140,128,.35)"; ctx.lineWidth = 1; ctx.strokeRect(ins, ins, Wp - 2 * ins, Hp - 2 * ins); ctx.setLineDash([]);
    // (CORNERS: each corner's keep-out, its long side dashed like the inset; a corner of the metal already cut away has none)
    if (typeof paintCorners === "function" && typeof cornerTris === "function" && W.st) tryDo(() => paintCorners(ctx, cornerTris(W.live || W.rec || {}, W.st), k, [4 * W.dpr, 4 * W.dpr]));
    ctx.restore();
  }
  function tx0(c) { const cx = c.centerPt[0], cy = c.centerPt[1], k = W.k; return (x, y) => [(x - cx) * k, (cy - y) * k]; }
  /* The plate turned to its Back (W.face): the sheet is mirrored about its own vertical middle, as it lies under the
     laser. Mirroring the whole plate is mirroring each piece's centre and its own frame, so a piece stays where the metal
     has it and everything drawn on it — its outline, its cut-outs, its engraving — comes out the right way round. */
  const backFace = () => W.face === "back";
  /* MCZOOM (Paul, 25 Nov 2026: "add the ability to zoom in into any charm on a sheet while in manual mode, and ensure that the charms are showing as vectors so that their quality does not
     diminish when zooming in. Also, the exact positional accuracy of the charms on a given sheet needs to be perfectly shown to the user when zooming into any charm on a sheet to ensure that
     minor overlaps can be detected and corrected", and the pan that goes with it, on every metal's Manual Control, 10K / 14K included). The plate keeps its size; the VIEW changes the scale and
     the origin the sheet is drawn at (W.k = W.k0 · zoom; W.ox, W.oy the sheet's corner on the canvas), and every charm is drawn again from its vectors at that scale: as sharp at 64× as at 1×,
     exactly where its placement puts it (the very numbers the laser file is written from). Lines keep their on-screen width (lineK), so an outline stays a hairline at any zoom and two edges
     that touch or cross show as they are. Zoom: the wheel or a pinch at the pointer, the plate's − / + / Fit, a double-click on a charm (zooms to it). Pan: drag the empty sheet, or hold Space
     and drag, while zoomed. Manual Control turned off, another sheet or the window closed: the whole sheet again. */
  const ZMAX = 64;
  const OX = () => (W.ox != null ? W.ox : W.R), OY = () => (W.oy != null ? W.oy : W.R);
  const zoomed = () => !!(W.zv && W.zv.z > 1.0001);
  const lineK = () => W.k0 || W.k;
  function applyView() {
    const v = W.zv || (W.zv = { z: 1, x: 0, y: 0 }), st = W.st, cv = W.el && W.el.base; if (!st || !cv || !W.k0) return;
    if (!(v.z > 1.0001)) { v.z = 1; v.x = 0; v.y = 0; W.k = W.k0; W.ox = W.oy = null; return; }
    W.k = W.k0 * v.z;
    const vw = cv.width - W.R, vh = cv.height - W.R;
    v.x = Math.min(0, Math.max(vw - st.wPt * W.k, v.x)); v.y = Math.min(0, Math.max(vh - st.hPt * W.k, v.y));   // (the sheet slides, never off the view)
    W.ox = W.R + v.x; W.oy = W.R + v.y;
  }
  function viewChanged() {
    const E = W.el; if (!E || !W.st) return;
    if (E.pv) { const vis = zoomed() ? "hidden" : ""; if (E.pv.style.visibility !== vis) E.pv.style.visibility = vis; }
    if (E.plate) E.plate.classList.toggle("canPan", zoomed() && !!MC.on);
    paintRule(); if (W.geom || (W.pre && W.pre.pieces)) paintBase(); paintFx(); zoomUi();
  }
  /** Zoom to z about the canvas point (px, py) (device pixels; the middle of the view when none): the sheet point under it stays under it. */
  function zoomTo(z, px, py) {
    if (!W.st || !W.k0) return; const v = W.zv || (W.zv = { z: 1, x: 0, y: 0 }), cv = W.el.base;
    const nz = Math.max(1, Math.min(ZMAX, z)); if (Math.abs(nz - v.z) < 1e-4) return;
    if (px == null) { px = W.R + (cv.width - W.R) / 2; py = W.R + (cv.height - W.R) / 2; }
    const sx = (px - OX()) / W.k, sy = (py - OY()) / W.k, k = W.k0 * nz;
    v.z = nz; v.x = px - W.R - sx * k; v.y = py - W.R - sy * k; applyView(); viewChanged();
  }
  function panBy(dx, dy) { const v = W.zv; if (!v || !(v.z > 1.0001)) return; v.x += dx; v.y += dy; applyView(); viewChanged(); }
  function resetView() { const had = zoomed(); W.zv = { z: 1, x: 0, y: 0 }; W.ox = W.oy = null; if (W.k0) W.k = W.k0; if (had && W.el && W.el.base) viewChanged(); else tryDo(zoomUi); }
  /** A double-click on a charm: it fills about half the view, its centre in the middle. */
  function zoomToPiece(x) {
    if (!x || !x.p || !W.st || !W.k0) return; const cv = W.el.base, vw = cv.width - W.R, vh = cv.height - W.R, p = x.p;
    const r = Math.max(+p.wPt || 0, +p.hPt || 0, x.c ? Math.max(+x.c.widthPt || 0, +x.c.heightPt || 0) : 0, 8);
    const v = W.zv || (W.zv = { z: 1, x: 0, y: 0 }); v.z = Math.max(1.0002, Math.min(ZMAX, Math.min(vw, vh) * 0.5 / (r * W.k0)));
    const k = W.k0 * v.z, X = (backFace() ? W.st.wPt - p.cxPt : p.cxPt) * k, Y = p.cyPt * k;
    v.x = vw / 2 - X; v.y = vh / 2 - Y; applyView(); viewChanged();
  }
  /** A charm nudged near the edge of the zoomed view: the view moves with it, so it stays in sight. q: its pose (sheet points). */
  function keepInView(q) {
    if (!zoomed() || !q || !W.el || !W.el.base) return; const cv = W.el.base, m = 48 * (W.dpr || 1);
    const X = plateX(q.cxPt), Y = OY() + q.cyPt * W.k;
    const dx = X < W.R + m ? W.R + m - X : X > cv.width - m ? cv.width - m - X : 0, dy = Y < W.R + m ? W.R + m - Y : Y > cv.height - m ? cv.height - m - Y : 0;
    if (dx || dy) panBy(dx, dy);
  }
  function plateDev(e) { const cv = W.el.fx, r = cv.getBoundingClientRect(), s = cv.width / (r.width || 1); return [(e.clientX - r.left) * s, (e.clientY - r.top) * s]; }
  function zoomWheel(e) {
    e.preventDefault(); const d = e.deltaMode === 1 ? e.deltaY * 16 : e.deltaMode === 2 ? e.deltaY * 400 : e.deltaY;
    const [px, py] = plateDev(e); zoomTo((W.zv ? W.zv.z : 1) * Math.exp(-d * (e.ctrlKey ? 0.01 : 0.0022)), px, py);
  }
  /** The wheel in Manual Control (MIDPAN, Paul 27 Nov 2026: "For zooming use Mac Option Key + mouse scroller"): Option + wheel zooms about the pointer (a trackpad pinch, which the browser sends as
   *  ctrl + wheel, too); the plain wheel moves a zoomed view (Shift: sideways) and, with the whole sheet in view, is left to the window. */
  function mcWheel(e) {
    if (e.altKey || e.ctrlKey) return zoomWheel(e);
    if (!zoomed() || !W.el) return;
    e.preventDefault(); const cv = W.el.fx, r = cv.getBoundingClientRect(), s = cv.width / (r.width || 1), u = e.deltaMode === 1 ? 16 : e.deltaMode === 2 ? 400 : 1;
    let dx = e.deltaX * u, dy = e.deltaY * u; if (e.shiftKey && !dx) { dx = dy; dy = 0; }
    panBy(-dx * s, -dy * s);
  }
  /** Pan, while zoomed in Manual Control: the wheel button pressed anywhere (over a charm too: MIDPAN), a press on the empty sheet, or anywhere with Space held. A left press that does not move is a press on the empty
   *  sheet (it lets go of the charm in hand); a wheel-button press that does not move changes nothing. */
  function panStart(e) {
    const mid = e.button === 1;
    if (!MC.on || !zoomed() || (e.button > 0 && !mid) || MC.drag || !W.el) return false;
    if (!mid && !W.space && (mcHandleAt(e) || hitAt(e))) return false;
    e.preventDefault(); const [px, py] = plateDev(e);
    W.pan = { pid: e.pointerId, x: px, y: py, moved: 0, mid }; try { W.el.fx.setPointerCapture(e.pointerId); } catch (_) {}
    W.el.plate.classList.add("panning"); tip(null); return true;
  }
  function panMove(e) { const P = W.pan; if (!P) return false; const [px, py] = plateDev(e), dx = px - P.x, dy = py - P.y; P.x = px; P.y = py; P.moved += Math.abs(dx) + Math.abs(dy); panBy(dx, dy); return true; }
  function panEnd() { const P = W.pan; if (!P) return false; W.pan = null; if (W.el && W.el.plate) W.el.plate.classList.remove("panning"); try { W.el.fx.releasePointerCapture(P.pid); } catch (_) {} if (P.moved < 4 * (W.dpr || 1) && !W.space && !P.mid) tryDo(() => mcSelect(null)); return true; }
  /** The plate's zoom buttons, there while Manual Control is on: −, the zoom, +, Fit. */
  function zoomUi() {
    const E = W.el; if (!E || !E.plateBox) return;
    let z = E.zoom;
    if (!z) {
      if (!MC.on) return;   // (made the first time Manual Control is on: a window opening or flying writes nothing into itself, SWSMOOTH)
      z = E.zoom = h("div", "swZoom"); z.setAttribute("role", "group"); z.setAttribute("aria-label", "Zoom");
      z.innerHTML = '<button type="button" data-z="out" title="Zoom out" aria-label="Zoom out">−</button><span class="pct" title="Zoom: Option + wheel, or a pinch, zooms where the pointer is; double-click a charm to zoom to it; press the wheel and drag (anywhere, over a charm too), use the wheel, drag the empty sheet, or hold Space and drag, to move around. Zoomed, the arrows move the charm in hand by a screen pixel, Shift + arrows by ten">100%</span><button type="button" data-z="in" title="Zoom in" aria-label="Zoom in">+</button><button type="button" data-z="fit" title="The whole sheet">Fit</button>';
      z.addEventListener("click", ev => { const b = ev.target.closest("[data-z]"); if (!b) return; ev.stopPropagation(); const cur = W.zv ? W.zv.z : 1; if (b.dataset.z === "in") zoomTo(cur * 2); else if (b.dataset.z === "out") zoomTo(cur / 2); else resetView(); });
      z.addEventListener("pointerdown", ev => ev.stopPropagation());
      E.plateBox.appendChild(z);
    }
    const on = !!MC.on; if (z.classList.contains("on") !== on) z.classList.toggle("on", on);
    const t = Math.round((W.zv ? W.zv.z : 1) * 100) + "%", pct = z.querySelector(".pct"); if (pct.textContent !== t) pct.textContent = t;
  }
  /** The rulers of a zoomed view: millimetres from the sheet's corner, as fine as the zoom allows (down to 0.01 mm), only those in view. */
  function zoomRulers(ctx, R, k, ox, oy, Wc, Hc) {
    const ppm = k * 72 / 25.4, f = getComputedStyle(document.body).getPropertyValue("--mono") || "monospace";
    const sheetW = W.st.wPt * 25.4 / 72, sheetH = W.st.hPt * 25.4 / 72;
    const steps = [0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10], minor = steps.find(t => t * ppm >= 5) || 10, mid = minor * 5, major = minor * 10, dec = major < 0.1 ? 2 : major < 1 ? 1 : 0;
    const on = (v, t) => Math.abs(v / t - Math.round(v / t)) < 1e-6;
    ctx.save(); ctx.fillStyle = "#f3efe6"; ctx.fillRect(0, 0, Wc, R); ctx.fillRect(0, 0, R, Hc);
    ctx.strokeStyle = "rgba(60,54,46,.55)"; ctx.fillStyle = "rgba(60,54,46,.85)"; ctx.lineWidth = 1; ctx.font = `${Math.max(8, Math.round(R * 0.42))}px ${f}`; ctx.textAlign = "left"; ctx.textBaseline = "top";
    const run = (a0, a1, len, o, fn) => { for (let i = Math.max(0, Math.ceil(a0 / minor)); i * minor <= Math.min(a1, len) + 1e-9; i++) fn(i * minor, Math.round(o + i * minor * ppm) + .5); };
    ctx.beginPath();
    run((R - ox) / ppm, (Wc - ox) / ppm, sheetW, ox, (mm, x) => { if (x < R) return; const t = on(mm, major) ? R * .55 : on(mm, mid) ? R * .34 : R * .18; ctx.moveTo(x, R); ctx.lineTo(x, R - t); });
    run((R - oy) / ppm, (Hc - oy) / ppm, sheetH, oy, (mm, y) => { if (y < R) return; const t = on(mm, major) ? R * .55 : on(mm, mid) ? R * .34 : R * .18; ctx.moveTo(R, y); ctx.lineTo(R - t, y); });
    ctx.stroke();
    run((R - ox) / ppm, (Wc - ox) / ppm, sheetW, ox, (mm, x) => { if (x < R || !on(mm, major)) return; ctx.fillText(mm.toFixed(dec), x + 2, 1); });
    run((R - oy) / ppm, (Hc - oy) / ppm, sheetH, oy, (mm, y) => { if (y < R || !on(mm, major)) return; ctx.save(); ctx.translate(1, y - 2); ctx.rotate(-Math.PI / 2); ctx.fillText(mm.toFixed(dec), 0, 0); ctx.restore(); });
    ctx.fillStyle = "#f3efe6"; ctx.fillRect(0, 0, R, R); ctx.fillStyle = "rgba(60,54,46,.6)"; ctx.font = `${Math.max(7, Math.round(R * 0.36))}px ${f}`; ctx.fillText("mm", 2, R * 0.5);
    ctx.strokeStyle = "rgba(60,54,46,.35)"; ctx.beginPath(); ctx.moveTo(R + .5, 0); ctx.lineTo(R + .5, Hc); ctx.moveTo(0, R + .5); ctx.lineTo(Wc, R + .5); ctx.stroke();
    ctx.restore();
  }
  /** A charm wholly outside the zoomed view (not drawn: at 64× most of the sheet is). */
  function offView(x, cv) {
    if (!zoomed() || !x || !x.p) return false; const p = x.p, k = W.k;
    const r = Math.max(+p.wPt || 0, +p.hPt || 0, x.c ? Math.max(+x.c.widthPt || 0, +x.c.heightPt || 0) * (p.scale || 1) : 0, 30) * k * 0.75 + 6;
    const X = plateX(p.cxPt), Y = OY() + p.cyPt * k; return X + r < W.R || Y + r < W.R || X - r > cv.width || Y - r > cv.height;
  }
  const plateX = cxPt => OX() + (backFace() && W.st ? W.st.wPt - cxPt : cxPt) * W.k;
  function withPiece(ctx, x, fn) { const p = x.p, k = W.k; ctx.save(); ctx.translate(plateX(p.cxPt), OY() + p.cyPt * k); if (backFace()) ctx.scale(-1, 1); ctx.rotate(p.angle * Math.PI / 180); if (p.scale) ctx.scale(p.scale, p.scale); fn(); ctx.restore(); }
  function outlinePath(ctx, x, holes) {
    const c = x.c; ctx.beginPath();
    if (!c) { const w = x.p.wPt * W.k / (x.p.scale || 1), hh = x.p.hPt * W.k / (x.p.scale || 1); ctx.roundRect ? ctx.roundRect(-w / 2, -hh / 2, w, hh, 3 * W.dpr) : ctx.rect(-w / 2, -hh / 2, w, hh); return; }
    const t = tx0(c); CharmNestPDF.pathToCanvas(ctx, c.outline, t); if (holes) for (const m of cutLinesOf(c)) CharmNestPDF.pathToCanvas(ctx, m, t);
  }
  /* ── the gold line round a charm in hand (Paul, 29 Sep: "a strange outline that doesn't look very nice … fix this so the
     outline matches the actual charm"): one thin line that follows the charm's own cut edge — its jump ring, its fingers,
     a notch — the same few pixels out all the way round, at any zoom and from either side. It is the outline grown
     outwards (its filled shape under a round-joined stroke, less the same grown a little less), drawn once into a small
     picture of its own, so a pulse only moves and fades it (transform and opacity). It replaces the outline scaled up
     about the charm's middle, which stood unevenly off any charm that is not round and doubled the gold line. ── */
  const HALO = { gap: 2.6, w: 1.5, gold: "#b8893a" };   // css px: out from the cut edge, and the line's width
  /* ── a piece that is SEVERAL charms (Paul, 18 Oct 2026, order 4193072538: "These 2 charms (Moon + Star) are not being correctly identified as belonging to the same order"). A design that
     draws two different bodies is cut as ONE piece holding both on a line that is not an earring pair (Paul, 10 Oct: only earring pairs are a Left and a Right; 11 Oct, charm-nest-pair.js 4c:
     two clearly different bodies keep one piece holding both), and so is a pair whose bodies share one group of the master. It is one pool piece of its order, but the window rang only its
     first body (the charm's outline) and its panel said "1 piece · this charm": the star beside the ringed moon looked like no part of the order, though it is the same piece. The line now
     goes round every body of the piece (ringParts), and the panel, its order list and the tip say how many charms the one piece is (charmsIn). Both read CharmNestPair.bodiesOf, the one
     definition of a design's bodies; a charm of one body is ringed along its outline and reads exactly as before. ── */
  const bodiesIn = c => { const P = window.CharmNestPair; if (!c || !c.outline || !P || typeof P.bodiesOf !== "function") return null; const b = tryDo(() => P.bodiesOf(c)); return Array.isArray(b) && b.length > 1 ? b : null; };
  /** The closed paths the gold line goes round: the outline's, and the outline of every other body of a piece that holds several (never a hole: it stays filled inside its body). */
  const ringParts = c => { const b = bodiesIn(c); return b ? [].concat(...b.map(y => (y.outline && y.outline.subpaths) || [])) : (c.outline.subpaths || []); };
  /** How many separate charms one piece of this sheet holds: its design's bodies (2 for the moon and the star cut as one piece), 1 for every other piece and for one whose drawing is not read. */
  const charmsIn = x => { const b = bodiesIn(x && x.c); return b ? b.length : 1; };
  const charmsWord = n => `${n} charms, one piece`;
  function haloOf(x, k, dpr, back, o = {}) {
    const p = x.p, c = x.c, sc = p.scale || 1, gap = (o.gap || HALO.gap) * dpr, lw = (o.w || HALO.w) * dpr, col = o.color || HALO.gold;
    const key = [k, dpr, back ? 1 : 0, p.angle, sc, p.wPt, p.hPt, gap, lw, col].join("|"), was = x._halo;
    if (was && was.key === key && was.c === c) return was;
    const wPt = Math.max(+p.wPt || 0, c ? (+c.widthPt || 0) * sc : 0) || 10, hPt = Math.max(+p.hPt || 0, c ? (+c.heightPt || 0) * sc : 0) || 10;
    const r = Math.hypot(wPt, hPt) / 2 * k, half = Math.ceil(r + gap + lw + 2 * dpr);
    const cv = document.createElement("canvas"); cv.width = cv.height = 2 * half;
    const ctx = cv.getContext("2d");
    ctx.translate(half, half); if (back) ctx.scale(-1, 1); ctx.rotate((+p.angle || 0) * Math.PI / 180); ctx.scale(sc, sc);
    // its solid parts one closed path at a time: a hole or a jump ring's opening is filled, so the line goes round its outside. The outline of every body of the piece is one
    // (ringParts: the star beside the moon of a piece that holds two bodies, Paul 18 Oct 2026); a charm of one body is ringed along its outline alone, as before
    const subs = c && c.outline ? ringParts(c) : [];
    let parts;
    if (subs.length) { const cx = c.centerPt[0], cy = c.centerPt[1], t = (px, py) => [(px - cx) * k, (cy - py) * k];
      parts = subs.map(sp => { const q = new Path2D(); CharmNestPDF.pathToCanvas(q, { subpaths: [sp] }, t); return q; }); }
    else { const w = (+p.wPt || 10) * k / sc, hh = (+p.hPt || 10) * k / sc, q = new Path2D(); if (q.roundRect) q.roundRect(-w / 2, -hh / 2, w, hh, 3 * dpr); else q.rect(-w / 2, -hh / 2, w, hh); parts = [q]; }
    ctx.lineJoin = "round"; ctx.fillStyle = ctx.strokeStyle = col;
    const grown = d => { ctx.lineWidth = 2 * d / sc; for (const q of parts) { ctx.fill(q); ctx.stroke(q); } };
    grown(gap + lw / 2); ctx.globalCompositeOperation = "destination-out"; grown(gap - lw / 2);
    return (x._halo = { key, c, cv, half, r: r + gap });
  }
  /** The line laid on a plate: centred on the piece (X, Y in canvas px), grown by s about its middle, at alpha a. */
  function layHalo(ctx, h, X, Y, s, a) {
    if (!h || !(a > 0)) return;
    ctx.save(); ctx.setTransform(1, 0, 0, 1, X, Y); ctx.globalAlpha = Math.min(1, a); if (s !== 1) ctx.scale(s, s); ctx.drawImage(h.cv, -h.half, -h.half); ctx.restore();
  }
  /* RGWINDOW (Paul, 22 Nov 2026: RG Sheet 1's window showed the left of its plate empty white, where its picture shows the earlier cuts' pieces in grey). A Rose Gold / 10K / 14K sheet
     lies on a physical sheet earlier sheets were cut from; the plate never drew that history (only the Nest card's paintPreview and the cloud's picture did), so once its own drawing came
     in over the picture the plate was white there. It is drawn under the pieces as the card draws it (RoseStock.paint "history": the metal already cut away light grey, the earlier
     cuts' pieces grey, never this sheet's own), from the sheet this page holds when its history is read here, else from the record's stock and cuts (RoseStock.restore: one roseGet,
     kept per sheet and cut state for ten minutes). A sheet whose physical sheet was never cut (no cut, revision 0) has none and asks nothing. */
  const ROSEV = new Map();   // sheet id -> { key, view, at, asking }
  const roseKeyOf = rec => [rec.id, rec.rosePlanHash || "", +rec.roseLineAt || 0, rec.roseProtectedJson?.length || 0, rec.roseStockId || "", rec.roseCutAt || 0, rec.roseCutRevision == null ? "" : rec.roseCutRevision, +rec.roseRevision || 0, +rec.laserDoneAt || 0, rec.roseReopened ? 1 : 0].join("|");
  const roseHas = rec => !!(rec && rec.roseStockId && window.RoseStock && typeof RoseStock.paint === "function" && window.CharmNestRose && CharmNestRose.cuts(rec.metal) && (rec.roseCutAt || +rec.roseRevision > 0));
  const roseLive = rec => { const l = W.live; return l && l.sheetId === rec.id && l._roseLoaded && Array.isArray(l.roseHistory) && l.roseStock && l.roseStock.id === rec.roseStockId &&
    (+l.roseRevision || 0) === (+rec.roseRevision || 0) && (+l.roseCutAt || 0) === (+rec.roseCutAt || 0) &&
    (l.rosePlanHash || "") === (rec.rosePlanHash || "") && !!l.roseProtected === !!rec.roseProtectedJson ? l : null; };
  function roseView() {
    const rec = W.rec; if (!rec || rec.id !== W.id || !roseHas(rec)) return null;
    const v = ROSEV.get(rec.id); return roseLive(rec) || (v && v.key === roseKeyOf(rec) ? v.view : null);
  }
  function roseLoad(rec) {
    if (!roseHas(rec) || roseLive(rec) || typeof RoseStock.restore !== "function") return;
    const key = roseKeyOf(rec), had = ROSEV.get(rec.id);
    if (had && had.key === key && (had.asking || (had.view && Date.now() - had.at < 600000))) return;
    const view = { sheetId: rec.id, metal: rec.metal, laserDoneAt: +rec.laserDoneAt || null }, entry = { key, view: null, at: Date.now(), asking: true };
    ROSEV.delete(rec.id); ROSEV.set(rec.id, entry); if (ROSEV.size > 12) ROSEV.delete(ROSEV.keys().next().value);
    const drawn = () => { if (W.id === rec.id && W.dlg && W.dlg.open && W.st && (W.geom || (W.pre && W.pre.pieces))) paintBase(); };
    within(RoseStock.restore(view, rec), 20000, "the cloud did not answer in 20 seconds").then(() => {
      entry.view = view; entry.at = Date.now(); drawn();
      const older = n => { if (view._roseOlder && n < 20) return setTimeout(() => older(n + 1), 500); if (n) drawn(); };   // (a stock with more cuts: the older ones are read a page at a time, then drawn)
      older(0);
    }, e => { if (ROSEV.get(rec.id) === entry) ROSEV.delete(rec.id); console.warn("sheet window: the physical sheet's history", e && e.message); }).finally(() => { entry.asking = false; });
  }
  /** The physical sheet's history, under the pieces (turned over with the plate on its Back). */
  function roseUnder(ctx) {
    const v = roseView(); if (!v || !W.st) return;
    ctx.save(); ctx.translate(OX(), OY()); if (backFace()) { ctx.translate(W.st.wPt * W.k, 0); ctx.scale(-1, 1); }
    try { RoseStock.paint(ctx, v, W.k, "history"); } catch (e) { console.warn("sheet window: the physical sheet's history", e); }
    ctx.restore();
  }
  // The current line belongs to the layout. A first, protected stage can
  // exist on revision zero before any cut exists in the stock history.
  const windowLines = new WeakMap();
  function roseOver(ctx) {
    const rec = W.rec;
    if (!rec || rec.id !== W.id || !W.st || !window.CharmNestRose?.cuts(rec.metal) || !window.RoseStock?.paint) return;
    const live = W.live?.sheetId === rec.id ? W.live : null;
    const saved = "rosePlanJson" in rec || "roseProtectedJson" in rec || "roseStockId" in rec || "roseCutAt" in rec;
    const history = roseView();
    let layer = windowLines.get(rec);
    if (!layer || layer.plan !== rec.rosePlanJson || layer.guard !== rec.roseProtectedJson) {
      const decode = data => typeof data === "string" ? tryDo(() => JSON.parse(data)) : data;
      layer = { plan: rec.rosePlanJson, guard: rec.roseProtectedJson, rosePlan: decode(rec.rosePlanJson), roseProtected: decode(rec.roseProtectedJson) };
      windowLines.set(rec, layer);
    }
    const src = saved ? layer : live;
    const cut = saved ? rec.roseCutAt : live?.roseCutAt;
    let cuts = (history || (!saved && live))?.roseHistory || [];
    // The recorded contour can arrive before its stock history.
    if (cut && src?.rosePlan && !cuts.some(c => c.sheetId === rec.id && !c.setAsideAt))
      cuts = cuts.concat({ sheetId: rec.id, revision: rec.roseCutRevision || (+rec.roseRevision || 0) + 1, plan: src.rosePlan });
    if (!cuts.length && !src?.rosePlan && !src?.roseProtected) return;
    const view = { sheetId: rec.id, metal: rec.metal, roseHistory: cuts, roseCutAt: cut, dirty: saved ? rec.dirty : live?.dirty,
      rosePlan: src?.rosePlan, roseProtected: src?.roseProtected, roseAllowanceMm: rec.roseAllowanceMm || live?.roseAllowanceMm };
    ctx.save();
    try {
      ctx.translate(OX(), OY());
      if (backFace()) { ctx.translate(W.st.wPt * W.k, 0); ctx.scale(-1, 1); }
      RoseStock.paint(ctx, view, W.k, "lines");
    } finally { ctx.restore(); }
  }
  function paintBase() {
    const cv = W.el.base, ctx = cv.getContext("2d"), st = W.st, R = W.R, k = W.k; if (!st) return;
    const Wp = zoomed() ? st.wPt * k : cv.width - R, Hp = zoomed() ? st.hPt * k : cv.height - R, lk = lineK();
    // the sheet alone (the rulers are the plate's own layer, under it); before the record is read, a Nest card's sheet
    // as the page holds it
    ctx.setTransform(1, 0, 0, 1, 0, 0); ctx.clearRect(0, 0, cv.width, cv.height);
    ctx.save(); if (zoomed()) { ctx.beginPath(); ctx.rect(R, R, cv.width - R, cv.height - R); ctx.clip(); }   // (MCZOOM: the view's own area, never over the rulers)
    ctx.fillStyle = "#fffefb"; ctx.fillRect(OX(), OY(), Wp, Hp);
    roseUnder(ctx);   // (RGWINDOW: the cuts made before this sheet's, under it)
    sheetEdge(ctx, cv);
    for (const x of W.geom || !(W.pre && W.pre.pieces) ? W.pieces : W.pre.pieces) {
      if (x.gone || x === MC.lift || offView(x, cv)) continue;   // (the charm Manual Control holds is drawn on the marks layer, where it moves; MCZOOM: one out of view is not drawn)
      withPiece(ctx, x, () => {
        // a custom order's own design is plum here too, as on the sheet's card (CustomSheet)
        const cu = x.c && x.c.custom;
        ctx.fillStyle = cu ? "rgba(125,86,168,.20)" : "rgba(200,162,78,.10)"; outlinePath(ctx, x, true); ctx.fill("evenodd");
        if (x.c && !backFace()) CharmNestPDF.drawCharm(ctx, x.c, tx0(x.c), lineK());   // (MCZOOM: lines at their on-screen width, a hairline at any zoom)
        else { ctx.strokeStyle = "rgba(60,54,46,.5)"; ctx.lineWidth = W.dpr; outlinePath(ctx, x); ctx.stroke(); }
        // from behind, this charm's own words, where the laser burns them (a charm with no engraving stays plain)
        if (backFace() && x.c) { const geo = engGeoOf(x, W.backs); tryDo(() => drawBackArt(ctx, x, tx0(x.c), lk, backInk())); if (geo) tryDo(() => CharmNestBacks.drawEngrave(ctx, geo, tx0(x.c), { fill: backInk() })); }   // (SHEETBACK: and what the Charm Editor added to its back. BLUEBACK, Paul 12 Nov 2026: in the hatching blue)
        // the front of the plate: this charm's FRONT words, as they lie on it (not turned over); a charm with no front engraving is drawn as it always was
        else if (x.c && x.eng && x.eng.faces && x.eng.faces.front) { const geo = engGeoOf(x, W.backs, "front"); if (geo) tryDo(() => CharmNestBacks.drawEngrave(ctx, geo, tx0(x.c), { fill: backInk() })); }   // (FRONTBLUE)
        if (cu) { outlinePath(ctx, x); ctx.strokeStyle = "rgba(125,86,168,.9)"; ctx.lineWidth = 1.6 * W.dpr; ctx.setLineDash([4 * W.dpr, 3 * W.dpr]); ctx.stroke(); ctx.setLineDash([]); }
        markShipped(ctx, x);
      });
    }
    tryDo(() => roseOver(ctx));
    ctx.restore();
  }
  /* SHIPPEDSTAYS (Paul, 24 Nov 2026: "grey them out an ad read outlines so they're noticeable as different, but all the information about the harmony order should still remain and be accessible by clicking into the sheet"):
     a piece whose order shipped stays on its sheet: grey with a red outline, and it opens as any other. The cloud's record of the sheet says which (shippedOut); a set marked completed is never changed. */
  const shippedOn = x => { const r = W.rec, m = r && r.shippedOut; return (m && x && x.poolId && m[x.poolId]) || null; };
  const dayOf = at => (+at > 0 ? new Date(+at).toLocaleDateString(undefined, { month: "short", day: "numeric" }) : "");
  function markShipped(ctx, x) {
    if (!shippedOn(x)) return;
    const width = 2 * W.dpr / (x.p.scale || 1);
    if (x.c) { CharmNestPDF.shippedMark(ctx, x.c, tx0(x.c), width); return; }
    outlinePath(ctx, x); ctx.fillStyle = "rgba(196,193,188,.74)"; ctx.fill(); ctx.strokeStyle = "#d61f1f"; ctx.lineWidth = width; ctx.stroke();
  }
  function focusSet() {
    // what the pointer or the selection is about: one charm, and the rest of its order on this sheet
    const f = W.hover || W.sel; if (!f) return null;
    const mates = f.rid ? (W.orders.get(f.rid) || []) : [f];
    return { f, mates };
  }
  // (one mark that cannot be drawn never stops the others, the loop that animates them, or what asked for the drawing)
  function paintFx(now) {
    // (MCZOOM: zoomed, the marks are clipped to the view, never over the rulers)
    const cv = W.el && W.el.fx, c = cv && zoomed() ? cv.getContext("2d") : null;
    if (c) { c.setTransform(1, 0, 0, 1, 0, 0); c.clearRect(0, 0, cv.width, cv.height); c.save(); c.beginPath(); c.rect(W.R, W.R, cv.width - W.R, cv.height - W.R); c.clip(); }
    try { paintMarks(now); } catch (e) { console.warn("sheet window: plate marks", e); } finally { if (c) c.restore(); }
    tryDo(mcToolPaint);
  }   // (MCFREE: the Manual Control tool on its own layer, over the stage)
  function paintMarks(now) {
    const cv = W.el.fx, ctx = cv.getContext("2d"), k = W.k, R = OY(); if (!W.st) return;   // (MCZOOM: R is the sheet's top on the canvas: every mark below is put at R + y · k)
    ctx.setTransform(1, 0, 0, 1, 0, 0); ctx.clearRect(0, 0, cv.width, cv.height);
    const t1 = now || performance.now();
    const q = W.q, matches = q ? W.pieces.filter(x => matchesQ(x, q)) : null;
    const fs = q ? null : focusSet();
    let u = 1;
    if (W.geom && (fs || matches)) {
      // the charms in hand come forward in their own lines, each in its colour and ringed (the first time after an
      // opening it comes gently, the sheet having just arrived). Nothing is laid over the sheet: every other charm on it
      // stays whole and sharp (Paul, 28 Sep: "no weird semi-transparent haze over the sheet").
      if (W.dimRamp) { W.dimRamp = false; if (!still()) { W.fx.push({ kind: "dim", t0: t1, ms: 280 }); fxLoop(); } }
      const d = W.fx.find(f => f.kind === "dim"); u = d ? Math.min(1, Math.max(0, (t1 - d.t0) / d.ms)) : 1; u = 1 - (1 - u) * (1 - u);
      const keep = new Set((fs ? fs.mates : []).concat(matches || []));
      ctx.save(); ctx.globalAlpha = u;
      // (the rest of the order lighter than the charm itself, which is marked last, above them)
      for (const x of keep) { if (x.gone || (fs && x === fs.f)) continue; const mate = !!fs && fs.mates.includes(x); withPiece(ctx, x, () => {
        ctx.fillStyle = mate ? "rgba(202,168,97,.14)" : "rgba(74,107,120,.14)"; outlinePath(ctx, x, true); ctx.fill("evenodd");
        if (x.c && !backFace()) CharmNestPDF.drawCharm(ctx, x.c, tx0(x.c), lineK());   // (MCZOOM: lines at their on-screen width, a hairline at any zoom)
        else { outlinePath(ctx, x); ctx.strokeStyle = "rgba(60,54,46,.5)"; ctx.lineWidth = W.dpr; ctx.stroke(); }
        markBack(ctx, x); markShipped(ctx, x); });
        // one line round it, along its own outline (haloOf): gold for the rest of the order, slate for a search's finds
        layHalo(ctx, haloOf(x, k, W.dpr, backFace(), mate ? { w: 1.3 } : { w: 1.3, color: "#4a6b78" }), plateX(x.p.cxPt), R + x.p.cyPt * k, 1, .72 * u); }
      ctx.restore();
      if (fs && !fs.f.gone) markMain(ctx, fs.f, t1);
      if (fs) for (const x of new Set([fs.f, ...fs.mates])) if (!x.gone) markSide(ctx, x);   // (an ear: the pieces of a pair in hand wear a small L or R, so Left and Right are told apart on the plate)
    } else if (!W.geom && W.pre && W.pre.sel) markMain(ctx, W.pre.sel, t1);
    // the point clicked on a Library picture, until the charm there is drawn
    if (!W.geom && W.pre && W.pre.at && (!W.rec || W.sel)) markAt(ctx, W.pre.at);
    // the pieces of one order on this sheet, joined (in an opening, once the sheet has come to rest)
    if (fs && fs.mates.length > 1 && W.geom && !(W.flip && !W.flip.cued)) {
      const a = fs.f, t = linkProgress(now);
      ctx.save(); ctx.globalAlpha = u; ctx.strokeStyle = "rgba(169,130,63,.85)"; ctx.lineWidth = 1.4 * W.dpr; ctx.setLineDash([5 * W.dpr, 4 * W.dpr]);
      for (const b of fs.mates) { if (b === a || b.gone) continue;
        const x0 = plateX(a.p.cxPt), y0 = R + a.p.cyPt * k, x1 = plateX(b.p.cxPt), y1 = R + b.p.cyPt * k, mx = (x0 + x1) / 2, my = (y0 + y1) / 2 - Math.hypot(x1 - x0, y1 - y0) * .18;
        ctx.beginPath(); ctx.moveTo(x0, y0);
        if (t >= 1) ctx.quadraticCurveTo(mx, my, x1, y1);
        else { const n = 18; for (let i = 1; i <= Math.ceil(n * t); i++) { const s = Math.min(t, i / n), u = 1 - s; ctx.lineTo(u * u * x0 + 2 * u * s * mx + s * s * x1, u * u * y0 + 2 * u * s * my + s * s * y1); } }
        ctx.stroke();
        if (t >= 1) { ctx.setLineDash([]); ctx.fillStyle = "#a9823f"; ctx.beginPath(); ctx.arc(x1, y1, 3 * W.dpr, 0, Math.PI * 2); ctx.fill(); ctx.setLineDash([5 * W.dpr, 4 * W.dpr]); }
      }
      ctx.restore();
    }
    // where pieces were taken off: the charm fades out in clay and leaves a dashed outline of the room it freed
    for (const g of W.freed) {
      const x = g.x, t = g.t0 ? Math.min(1, (t1 - g.t0) / 1000) : 1; if (!x || !x.p) continue;
      withPiece(ctx, x, () => {
        if (t < 1) { ctx.save(); const sc = 1 - .1 * t; ctx.scale(sc, sc); ctx.globalAlpha = 1 - t; ctx.fillStyle = "rgba(176,86,63,.5)"; outlinePath(ctx, x, true); ctx.fill("evenodd"); ctx.restore(); }
        ctx.fillStyle = `rgba(176,86,63,${.06 * t})`; outlinePath(ctx, x, true); ctx.fill("evenodd");
        ctx.setLineDash([4 * W.dpr, 3 * W.dpr]); outlinePath(ctx, x); ctx.strokeStyle = `rgba(176,86,63,${.3 + .5 * t})`; ctx.lineWidth = 1.2 * W.dpr; ctx.stroke(); ctx.setLineDash([]);
      });
    }
    for (const paint of [() => paintLanding(ctx, now), () => paintGhost(ctx, now), () => paintHand(ctx), () => paintManual(ctx)]) { try { ctx.save(); paint(); } catch (e) { console.warn("sheet window: plate marks", e); } finally { ctx.restore(); } }
    // back engraving: a small mark on each charm that has one (clay: still to approve, sage: approved)
    // (a charm engraved on both faces carries two marks, the Front's on the left and the Back's on the right, each in the colour of its own face)
    if (W.showBacks) for (const x of W.pieces) {
      if (x.gone || !x.eng || x.eng.kind === "none" || x.eng.kind === "skipped") continue;
      const cx = plateX(x.p.cxPt), cy = R + x.p.cyPt * k, r = Math.max(3.5, Math.min(6, 1.6 * k / W.dpr)) * W.dpr;
      const us = x.eng.faces ? x.eng.units.filter(u => u.kind !== "none" && u.kind !== "skipped") : [x.eng];
      us.forEach((u, i) => {
        const mx = us.length > 1 ? cx + (i ? 1 : -1) * (r + 1.5 * W.dpr) : cx;
        ctx.beginPath(); ctx.arc(mx, cy, r + 2 * W.dpr, 0, Math.PI * 2); ctx.fillStyle = "#fff"; ctx.fill();
        ctx.beginPath(); ctx.arc(mx, cy, r, 0, Math.PI * 2); ctx.fillStyle = u.kind === "approved" ? "#5f7a5b" : "#b0563f"; ctx.fill();
      });
    }
    // the selected charm's pulse
    for (const f of W.fx) if (f.kind === "pulse") {
      const t = Math.min(1, (t1 - f.t0) / f.ms), x = f.piece; if (!x || !x.p || x.gone) continue;
      // (its own line going out from it and fading: the same picture, moved and faded)
      const h = haloOf(x, k, W.dpr, backFace(), { w: 1.9 }); layHalo(ctx, h, plateX(x.p.cxPt), R + x.p.cyPt * k, 1 + 9 * W.dpr * t / h.r, .9 * (1 - t));
    }
    for (const f of W.fx) if (f.kind === "arrive") paintArrive(ctx, f, t1);
  }
  /** The charm in hand: warm, with its one gold line round it, above the rest of its order; it pops once as the sheet it
      opened on comes to rest (its copy in the sheet under it covered while it is bigger). */
  function markMain(ctx, x, t1) {
    const f = W.fx.find(e => e.kind === "arrive" && e.piece && keyOf(e.piece) === keyOf(x)), u = f ? (t1 - f.t0) / 350 : 1;
    const s = u > 0 && u < 1 ? 1 + .08 * Math.sin(Math.PI * u) : 1;
    withPiece(ctx, x, () => {
      if (s !== 1) { ctx.scale(s, s); ctx.fillStyle = "#fffefb"; outlinePath(ctx, x); ctx.fill(); }
      ctx.fillStyle = "rgba(202,168,97,.42)"; outlinePath(ctx, x, true); ctx.fill("evenodd");
      if (x.c && !backFace()) CharmNestPDF.drawCharm(ctx, x.c, tx0(x.c), W.k);
      else { outlinePath(ctx, x); ctx.strokeStyle = "rgba(60,54,46,.55)"; ctx.lineWidth = W.dpr / s; ctx.stroke(); }
      markBack(ctx, x); markShipped(ctx, x);
    });
    // told apart by its own gold and this line along its outline (haloOf), never by dimming the sheet round it
    layHalo(ctx, haloOf(x, W.k, W.dpr, backFace(), { w: 1.9 }), plateX(x.p.cxPt), OY() + x.p.cyPt * W.k, s, 1);
  }
  /** A small L / R chip at the centre of a lit piece that is an ear of a pair. Nothing on any other charm. */
  function markSide(ctx, x) {
    const q = x.p && sideOfPiece(x); if (!q) return;
    const cx = plateX(x.p.cxPt), cy = OY() + x.p.cyPt * W.k, r = Math.max(6, Math.min(9, 2.2 * W.k / W.dpr)) * W.dpr;
    ctx.save(); ctx.beginPath(); ctx.arc(cx, cy, r, 0, Math.PI * 2); ctx.fillStyle = "#fffefb"; ctx.fill(); ctx.lineWidth = 1.4 * W.dpr; ctx.strokeStyle = "#a9823f"; ctx.stroke();
    ctx.fillStyle = "#6b5120"; ctx.font = `700 ${Math.round(r * 1.15)}px sans-serif`; ctx.textAlign = "center"; ctx.textBaseline = "middle"; ctx.fillText(q, cx, cy + .5 * W.dpr); ctx.restore();
  }
  /** A charm marked above the plate keeps its words: they are drawn again over the mark, in full ink, never covered. From the front it keeps its FRONT words (only a charm that has a front engraving). */
  function markBack(ctx, x) {
    if (!x.c) return;
    if (!backFace() && !(x.eng && x.eng.faces && x.eng.faces.front)) return;
    if (backFace()) tryDo(() => drawBackArt(ctx, x, tx0(x.c), W.k, backInk()));   // (SHEETBACK)
    const geo = engGeoOf(x, W.backs, backFace() ? undefined : "front"); if (geo) tryDo(() => CharmNestBacks.drawEngrave(ctx, geo, tx0(x.c), { fill: backInk() }));   // (BLUEBACK: a back's words blue, a front's in their ink)
  }
  // a point clicked on a picture, where its charm is not known yet: a gold ring about a charm's size, and its centre
  function markAt(ctx, at) {
    const x = plateX(at.xPt), y = OY() + at.yPt * W.k, r = 4.6 * 72 / 25.4 * W.k;
    ctx.save(); ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fillStyle = "rgba(202,168,97,.30)"; ctx.fill(); ctx.strokeStyle = "#b8893a"; ctx.lineWidth = 2.5 * W.dpr; ctx.stroke();
    ctx.beginPath(); ctx.arc(x, y, Math.max(2.5 * W.dpr, r * .12), 0, Math.PI * 2); ctx.fillStyle = "#b8893a"; ctx.fill(); ctx.restore();
  }
  function linkProgress(now) { const f = W.fx.find(e => e.kind === "link"); if (!f) return 1; return Math.min(1, ((now || performance.now()) - f.t0) / f.ms); }
  function fxLoop() {
    if (W.raf) return;
    const tick = now => {
      W.raf = 0;
      W.fx = W.fx.filter(f => now - f.t0 < f.ms);
      paintFx(now);
      if (W.fx.length) W.raf = requestAnimationFrame(tick); else paintFx();
    };
    W.raf = requestAnimationFrame(tick);
  }
  function pulse(x) { if (still()) return paintFx(); const t0 = performance.now(); W.fx = W.fx.filter(f => f.kind !== "pulse" && f.kind !== "link"); W.fx.push({ kind: "pulse", piece: x, t0, ms: 900 }, { kind: "link", t0, ms: 420 }); fxLoop(); }
  // the charm the window opened on, as the sheet comes to rest: it pops, two rings go out from it, and the rest of its
  // order is joined to it
  function land(x) { if (still()) return paintFx(); const t0 = performance.now(); W.fx = W.fx.filter(f => !["pulse", "link", "arrive"].includes(f.kind)); W.fx.push({ kind: "arrive", piece: x, t0, ms: 900 }, { kind: "link", t0: t0 + 160, ms: 520 }); fxLoop(); }
  function paintArrive(ctx, f, t1) {
    const x = f.piece, t = (t1 - f.t0) / f.ms; if (!x || !x.p || x.gone || t < 0 || t >= 1) return;
    const rad = Math.max(8 * W.dpr, Math.max(x.p.wPt, x.p.hPt) * W.k / 2), out = u => 1 - Math.pow(1 - u, 3);
    withPiece(ctx, x, () => {
      for (const [d, px, a0] of [[0, 22, .95], [.16, 38, .7]]) {
        const u = (t - d) / (1 - d); if (u <= 0 || u >= 1) continue;
        const s = 1 + px * W.dpr * out(u) / rad;
        // (round every body of a piece that holds several, the star with the moon: ringParts, Paul 18 Oct 2026; one body's outline as before)
        ctx.save(); ctx.scale(s, s); if (x.c && x.c.outline) { ctx.beginPath(); CharmNestPDF.pathToCanvas(ctx, { subpaths: ringParts(x.c) }, tx0(x.c)); } else outlinePath(ctx, x); ctx.strokeStyle = `rgba(184,137,58,${a0 * Math.pow(1 - u, 1.3)})`; ctx.lineWidth = 3.5 * W.dpr / s; ctx.stroke(); ctx.restore();
      }
    });
  }

  /* ── pointer ── */
  function toPlate(e) {
    const r = W.el.fx.getBoundingClientRect(), sx = W.el.fx.width / r.width;
    const px = ((e.clientX - r.left) * sx - OX()) / W.k;   // (MCZOOM: through the view)
    return { x: backFace() && W.st ? W.st.wPt - px : px, y: ((e.clientY - r.top) * sx - OY()) / W.k, cx: e.clientX - r.left, cy: e.clientY - r.top };
  }
  function hitAt(e) { const { x, y } = toPlate(e); return hitPt(x, y); }
  /** The charm at a point of the sheet (in points), by its drawing where the window has it, else by its outline box. */
  function hitPt(x, y) {
    if (!W.st || !(x >= 0 && y >= 0 && x <= W.st.wPt && y <= W.st.hPt)) return null;
    let best = null, bestD = Infinity;
    for (const pc of W.pieces) {
      if (pc.gone) continue;
      const p = pc.p, dx = x - p.cxPt, dy = y - p.cyPt, rad = Math.max(p.wPt, p.hPt) * .75;
      if (dx * dx + dy * dy > rad * rad) continue;
      const a = p.angle * Math.PI / 180, cs = Math.cos(a), sn = Math.sin(a), sc = p.scale || 1;
      const u = (dx * cs + dy * sn) / sc, v = (-dx * sn + dy * cs) / sc, c = pc.c;
      let inside;
      if (c && c.bits && c.bboxOuter) {
        const X = c.centerPt[0] + u, Y = c.centerPt[1] - v;
        const col = Math.floor((X - c.bboxOuter[0]) * c.scale), row = Math.floor((c.bboxOuter[3] - Y) * c.scale);
        inside = col >= 0 && row >= 0 && col < c.w && row < c.h && !!c.bits[row * c.w + col];
      } else inside = Math.abs(u) <= p.wPt / sc / 2 && Math.abs(v) <= p.hPt / sc / 2;
      const d = dx * dx + dy * dy;
      if (inside && d < bestD) { best = pc; bestD = d; }
    }
    return best;
  }
  function onMove(e) {
    if (!W.dlg.open || !W.st) return;
    if (W.hand) return handMove(e);
    if (MC.on) return mcHover(e);
    const p = hitAt(e);
    W.el.plate.classList.toggle("onCharm", !!p);
    if (p !== W.hover) setHover(p);
    tip(p, e);
  }
  function setHover(p) {
    if (W.hover === p) return;
    W.hover = p; paintFx();
    W.el.orders.querySelectorAll(".swOrd.hot").forEach(n => n.classList.remove("hot"));
    const rid = p ? p.rid : null;
    if (rid) W.el.orders.querySelector(`.swOrd[data-rid="${CSS.escape(rid)}"]`)?.classList.add("hot");
    lightChips(rid || W.sel?.rid || null);
  }
  function tip(p, e) {
    const t = W.el.tip; if (!p || !e) { t.classList.remove("on"); return; }
    const mates = (p.rid && W.orders.get(p.rid)) || [p], elsewhere = otherSheets(p.rid), side = sideOfPiece(p), pn = pairNote(p);
    // (a pair's other piece is said plainly, once: the "also on" line stays for the sheets that hold something else of the order)
    const plain = !!pn && elsewhere.every(e => pn.away.some(a => a.on && (a.sheetId === e.id || (e.name && a.sheetLabel === e.name))));
    const nC = side ? 1 : charmsIn(p), key = p.id + "|" + elsewhere.length + "|" + (side || "") + "|" + (pn ? pn.text : "") + "|" + nC;
    if (t.dataset.k !== key) {
      t.dataset.k = key;
      // (a piece engraved on both faces says each: "Front · approved", "Back · to approve")
      const eng = p.eng && p.eng.kind !== "none" ? (p.eng.faces ? p.eng.units.filter(u => u.kind !== "none") : [p.eng]).map(u => `<em style="--c:${u.kind === "approved" ? "#7fb877" : "#e0876c"}"><i></i>${u.face === "front" ? "Front" : "Back"} · ${esc(u.label)}</em>`).join("") : "";
      t.innerHTML = `<b>${esc((p.rid && window.CharmNestOrders && CharmNestOrders.orderShown ? CharmNestOrders.orderShown(p.rid, p.name) : p.rid) || p.name || "Charm")}</b><span>${esc(p.sku || "")}${side ? ` · ${sideWord(side)} piece` : p.qty > 1 ? ` · copy ${p.copy} of ${p.qty}` : ""}${nC > 1 ? ` · ${charmsWord(nC)}` : ""}</span>${eng}` +
        (mates.length > 1 ? `<em><i></i>${mates.length - 1} more of this order here</em>` : "") +
        (pn ? `<em><i></i>${esc(pn.text)}</em>` : "") +
        (elsewhere.length && !plain ? `<em><i></i>also on ${esc(elsewhere.map(s => `${CODE[s.metal] || ""} ${s.n}`).join(", "))}</em>` : "");
    }
    const { cx, cy } = toPlate(e), tw = t.offsetWidth, th = t.offsetHeight;
    let x = cx + 16, y = cy + 18; if (x + tw > W.cssW - 6) x = cx - tw - 14; if (y + th > W.cssH - 6) y = cy - th - 12;
    t.style.transform = `translate(${Math.max(4, x)}px,${Math.max(4, y)}px)`; t.classList.add("on");
  }
  /* ── where the pieces of an order are: ONE truth (OrderPieces) ──
     The set record's copies (the tags, the lit chips) knew only the sheets of THIS set, and the pool rows only what a save wrote:
     a piece on a sheet of another set, or one no set record listed, was "only on this sheet". The sheets' own records, then the
     pages this sorter holds, say it for every sheet; what is not read yet is asked for once, and the list redraws when it lands. */
  function orderPieces(rid) {
    const op = window.OrderPieces; if (!op || !op.of || !rid || rid === "—") return null;
    const now = Date.now(), m = W.opMemo;
    if (m && m.id === W.id && now - m.t < 300) { const hit = m.map.get(rid); if (hit) return hit; } else W.opMemo = { id: W.id, t: now, map: new Map() };
    const ps = tryDo(() => op.of(rid)) || null; if (ps) W.opMemo.map.set(rid, ps);
    return ps;
  }
  /** The orders of this sheet read once (the sheet records of every order on it), then again whenever the page learns more. */
  function readPieces(force) {
    const op = window.OrderPieces; if (!op || !op.load) return;
    if (!W.opSub && op.subscribe) W.opSub = op.subscribe(() => { if (!W.dlg || !W.dlg.open || !W.rec) return; clearTimeout(W.opT); W.opT = setTimeout(paintPieces, 60); });
    const ids = [...W.orders.keys()].filter(k => k !== "—");
    if (ids.length) tryDo(() => op.load(ids, force ? { force: true } : undefined));
  }
  function paintPieces() {
    if (!W.dlg || !W.dlg.open || !W.rec) return;
    W.opMemo = null;
    // (pairs: the strip's pair and half-pair counts come from the same pieces; redrawn only when they changed)
    { const pc = pairCounts(); if (W.pairKey !== pc.pairs + ":" + pc.halves) renderStrip(); }
    if (W.view === "sheet") renderSheetPane(); else if (W.sel) renderTrail(W.sel);
    lightChips(W.sel?.rid || null);
  }
  function otherSheets(rid) {
    const ps = orderPieces(rid);
    if (ps) {
      const ids = new Map(); for (const p of ps) if (!p.gone && p.nested && p.sheetId && p.sheetId !== W.id && !ids.has(p.sheetId)) ids.set(p.sheetId, p);
      return [...ids.values()].map(p => { const k = W.setSheets.find(s => s.id === p.sheetId); return k && !k.guess ? k : { id: p.sheetId, metal: METAL_OF_CODE[(/^(\S+)\s/.exec(p.sheetLabel || "") || [])[1]] || p.metal || "", n: p.sheetNo || "?", name: p.sheetLabel || p.sheetId }; })   // (what the sheets' records say of it, over a sheet this window only guessed at)
        .sort((a, b) => String(a.metal || "").localeCompare(String(b.metal || "")) || (a.n || 0) - (b.n || 0));
    }
    if (!rid || !W.set?.orders?.[rid]) return [];
    const ids = new Set(); for (const l of linesOf(W.set.orders[rid])) for (const c of l.copies || []) if (c.sheetId && c.sheetId !== W.id) ids.add(c.sheetId);
    return [...ids].map(id => W.setSheets.find(s => s.id === id) || { id, metal: "", n: "?" });
  }
  /* ── pairs, mismatched pairs and discs (Paul, 9 Oct 2026): the pieces of one order line are ONE group, and the window says plainly which piece is which and where the
     others are. The pieces, their ears and sheets come from OrderPieces (the sheets' own records first) through PiecePlacement.groups, the one place that words it; a
     record that knows no ear, a page without those helpers, or a line that is a single piece show exactly what they always showed. ── */
  const PPL = () => { const q = window.PiecePlacement; return q && typeof q.groups === "function" && typeof q.pairWords === "function" ? q : null; };
  const sideWord = s => s === "L" ? "Left" : s === "R" ? "Right" : "";
  function groupsOf(rid) {
    const P = PPL(), ps = P && orderPieces(rid); if (!ps) return [];
    return ps._groups || (ps._groups = P.groups(ps));
  }
  /** The group a piece of this sheet belongs to (from OrderPieces) and its own entry in it: { g, part } or null. */
  function groupOfPiece(x) {
    if (!x || !x.poolId || !x.rid) return null;
    for (const g of groupsOf(x.rid)) { const part = g.pieces.find(q => q.key === x.poolId); if (part) return { g, part }; }
    return null;
  }
  const sideOfPiece = x => x.side || ((groupOfPiece(x) || {}).part || {}).side || null;
  /** What to read of x's group from THIS sheet: { text, lines, away, here, set } when a piece of it is elsewhere, else null. */
  function pairNote(x) { const P = PPL(), gp = groupOfPiece(x); if (!P || !gp || gp.g.n < 2) return null; const w = P.pairWords(gp.g, W.id); return w.text ? w : null; }
  /** "Left + Right", "Left ×2 + Right ×2", "Left": the ears of a list of sides ("" when none is known). */
  const sidesText = sides => { const L = sides.filter(q => q === "L").length, R = sides.filter(q => q === "R").length; return [L ? `Left${L > 1 ? ` ×${L}` : ""}` : "", R ? `Right${R > 1 ? ` ×${R}` : ""}` : ""].filter(Boolean).join(" + "); };
  /** ": its Right piece" / ": 2 of its pieces": which pieces of this order's groups sit on that other sheet ("" when nothing says). */
  function awayAt(rid, sheetId) {
    const out = [];
    for (const g of groupsOf(rid)) { if (g.n < 2) continue; const there = g.pieces.filter(q => q.on && q.sheetId === sheetId); if (!there.length || !g.pieces.some(q => q.on && q.sheetId === W.id)) continue; out.push(g.hasSides ? there.map(q => `its ${sideWord(q.side) || "other"} piece`).join(" and ") : `${there.length} of its ${g.n} pieces`); }
    return out.length ? ": " + out.join("; ") : "";
  }
  /** The words before a piece's size: "Left piece · " for an ear, "Copy 2 of 3 · " for a copy, nothing for a single. */
  /** The disc a charm is, of the counted order it belongs to ("Disc 2 of 3"), from the engraving job that holds it (one job per disc); null for any other piece. */
  /** PIECES (Paul, 16 Oct 2026): a slot of a counted line: a disc (D2) or a copy of a line bought several times (C2); the rows module reads the name. */
  const countedSlot = slot => { const R = window.CharmNestEngraveRows; return R && R.countedOf ? !!R.countedOf(slot) : /^D\d{1,2}$/.test(String(slot || "")); };
  function discOfPiece(x) {
    const OE = window.OrderEngraving; if (!x || !x.poolId || !OE || !OE.cycleOf) return null;
    const job = jobOfPiece(x); if (!job || !countedSlot(job.slot)) return null;
    const c = tryDo(() => OE.cycleOf(rowOf(x), job.key)); const at = c && c.pieces.find(p => p.key === job.key);
    // (the discs, not the jobs: a disc engraved on both faces has two jobs and is ONE disc)
    const F = FACES(), of = F && F.pieceCount && c && c.pieces.some(p => faceOfJob(p.job) === "front") ? F.pieceCount(c.pieces.map(p => p.job)) : c && c.pieces.length;
    return at ? { n: at.n, of, name: at.name } : null;
  }
  const discWordOf = x => { const S = window.CharmNestEngraveSides, r = rowOf(x), n = S && S.nounOf && r ? tryDo(() => S.nounOf(r), "") : ""; return n ? n[0].toUpperCase() + n.slice(1) : "Disc"; };   // (BARS, Paul 19 Oct 2026: a bar listing's line says "Bar 2 of 3"; every other line says "Disc")
  // (a piece that is several charms says so after its copy: "2 charms, one piece · 18.3 × 13.8 mm", Paul 18 Oct 2026)
  // (MOONSTARS, Paul 19 Oct 2026: the companion piece of a moon and stars necklace, the moon, has no engraving job: it says "Moon", never "Copy 3 of 3"; charm-nest-engrave-sides.js pieceList `blank`)
  const companionOfPiece = x => { const S = window.CharmNestEngraveSides, r = x && x.poolId ? rowOf(x) : null; if (!S || !S.pieceList || !S.companionWord || !r || !tryDo(() => S.companionWord(r.parentRow || r), "")) return ""; const p = tryDo(() => (S.pieceList(window.CharmNestEngraveSidesCtx || {}, r.parentRow || r) || []).find(q => q.poolId === x.poolId), null); return p && p.blank ? p.label : ""; };
  // (BROKENHEART, Paul 19 Oct 2026, order 4204452679: a piece a listing's profile names, the left or the right half of a heart broken in two, says its name: "Left half · ", never "Half 1 of 2"; charm-nest-engrave-sides.js labelsOf / pieceList)
  const namedPiece = x => { const S = window.CharmNestEngraveSides, r = x && x.poolId ? rowOf(x) : null, line = r && (r.parentRow || r); if (!S || !S.pieceList || !S.labelsOf || !line || !tryDo(() => S.labelsOf(line), null)) return ""; const p = tryDo(() => (S.pieceList(window.CharmNestEngraveSidesCtx || {}, line) || []).find(q => q.poolId === x.poolId), null); return p && p.label ? p.label : ""; };
  const copyText = x => { const q = sideOfPiece(x); if (q) return `${sideWord(q)} piece · `; const cw = companionOfPiece(x); if (cw) return `${cw} · `; const nw = namedPiece(x); if (nw) return `${nw} · `; const d = x.qty > 1 && discOfPiece(x), n = charmsIn(x); return (d ? `${discWordOf(x)} ${d.n} of ${d.of} · ` : x.qty > 1 ? `Copy ${x.copy} of ${x.qty} · ` : "") + (n > 1 ? `${charmsWord(n)} · ` : ""); };
  const sideOfId = (rid, poolId) => { for (const g of groupsOf(rid)) { const part = g.pieces.find(q => q.key === poolId); if (part) return part.side; } return null; };
  const matchesQ = (x, q) => /^[\d\s#-]+$/.test(q) ? CharmNestOrders.orderMatches(x.rid,q,x.name) : `${x.rid} ${x.sku} ${x.name}`.toLowerCase().includes(q);

  /* ── engraving of a piece ── */
  /* FACES (Paul, 11 Oct 2026, plans/front-back-1011): a piece may be engraved on its FRONT as well as on its back. Each face is its own job, record and approval (charm-nest-engrave-faces.js);
     a piece with no front is read by exactly the code that read it before. `x.eng` is the piece's engraving as one reading: its kind is the combined one (a piece is approved when every face is),
     and, only for a piece that has a front, `x.eng.faces` = { front, back } (each a reading of its own, the shape this function always returned), `x.eng.units` = the faces it has (Front
     first). Every count of "engravings" counts units; every count of pieces counts pieces. */
  const FACES = () => window.CharmNestEngraveFaces || null;
  const faceOfJob = j => { const F = FACES(); return F && F.faceOf ? F.faceOf(j) : j && (j.face === "front" || String(j.key || "").endsWith("~front")) ? "front" : "back"; };
  const isFrontRec = b => !!b && b.face === "front";
  const recKeyOf = (poolId, face) => { const F = FACES(); return F && F.recKey ? F.recKey(poolId, face) : poolId + (face === "front" ? "~front" : ""); };
  const NEEDS = ["approve", "words", "preparing"];
  const needsEng = u => !!u && NEEDS.includes(u.kind);
  /** The readings of a piece's faces, in order (Front first): one for a piece with a single face, whatever the face. */
  const unitsOf = x => (x && x.eng ? (x.eng.units || [x.eng]) : []);
  const anyFront = pieces => (pieces || []).some(x => unitsOf(x).some(u => u.face === "front"));
  /** The word for what a count counts: "back" while no piece of the list has a front (as it always was), else "engraving". */
  const engWord = (n, front) => front ? `engraving${n === 1 ? "" : "s"}` : `back${n === 1 ? "" : "s"}`;
  function jobOfPiece(x) {
    if (!x.poolId || !window.Engrave) return null;
    for (const j of Engrave.items().values()) if (!j.editingBack && (j.copies || []).includes(x.poolId)) return j;
    return null;
  }
  /** Every engraving job of a piece by face: { front, back, list } (the first job of each face; both faces share the piece's pool ids). */
  function jobsOfPiece(x) {
    const out = { front: null, back: null, list: [] };
    if (!x.poolId || !window.Engrave) return out;
    for (const j of Engrave.items().values()) if (!j.editingBack && (j.copies || []).includes(x.poolId)) { out.list.push(j); const f = faceOfJob(j); if (!out[f]) out[f] = j; }
    return out;
  }
  /** One face's reading of a piece: what engOf always answered for the piece's (only) engraving. `saved` is the sheet record's decision for the face. */
  function engFace(x, rec, face, job, saved) {
    const back = (rec?.backPool || []).find(b => b.poolId === x.poolId && (face === "front") === isFrontRec(b)) || null;
    /* ENGLIVE (Paul, 17 Nov 2026: "this order had the back engraving approved, but in this sheet it is not updated ... there's already a seal on it so it's been approved"; "the back engraving dots are turned RED after engraving is approved when the user exits the
       detailed view and then comes back"): the approval is read from EVERY source, the newest word winning. A back record the cloud holds for this piece and face (approved by a named person, not withdrawn (invalidated), not still being saved) is an
       approval; the page's own job for it says "to approve" / "words to confirm" only when it is NEWER than that approval (the words were changed, or the approval taken back, after it): a job this computer has not been told about yet
       (the engraving was approved on another computer, or the page was reloaded from an older workspace) never paints the piece red over a seal. */
    const approvedBack = !!back && !back.invalidated && !back.pending && !!back.approvedAt && !!back.approvedBy;
    if (job && approvedBack && ["review", "words", "blocked", "classify", "ready", "fitting"].includes(job.state) && (+back.approvedAt || 0) >= (+(job.decidedAt || job.approvedAt) || 0))
      return { kind: "approved", label: "approved", job, back, by: back.approvedBy, at: back.approvedAt, text: back.text || job.text };
    if (job) {
      const s = job.keptState || job.state;   // (KEPTSTATE)
      // (INSTANTAPPROVE: an approval the cloud holds is an approval: its dot, its count and its card say so now, its file is written behind it)
      if (s === "review" && job.approving && job.approving.cloud === true) return { kind: "approved", label: "approved", job, back, by: job.approving.by, at: job.approving.at, text: job.text };
      // Engrave keeps a job for every line, "none" for one with nothing to engrave: that is no back engraving (it read as
      // "being prepared", so a whole sheet showed a back on every charm with a spinner that never ended)
      if (s === "none") return { kind: "none", label: "none", job, back, saved };
      if (["approved", "written"].includes(s)) return { kind: "approved", label: "approved", job, back, by: job.approvedBy, at: job.approvedAt, text: job.text };
      if (s === "skipped") return { kind: "skipped", label: "cut plain", job, by: job.approvedBy };
      if (s === "review" && job.approving && job.approving.cloud) return { kind: "approved", label: "approved", job, back, by: job.approving.by, at: job.approving.at, text: job.text };   // (ACCEPTED: the cloud holds the approval)
      if (s === "review") return { kind: "approve", label: "to approve", job, text: job.text };
      if (s === "words" || s === "blocked") return { kind: "words", label: "words to confirm", job, text: job.text, reason: job.reason };
      if (["classify", "ready", "fitting"].includes(s)) {
        // a spinner only while Engrave is actually reading or fitting it; otherwise what it waits for
        const working = !!(Engrave.isWorking && Engrave.isWorking(job)), where = face === "front" ? "front" : "back";
        const note = working ? (s === "classify" ? "Reading the words…" : `Fitting the words on the ${where}…`)
          : s === "classify" ? "Confirm them in Design & Engrave, or wait for them to be read"
          : Engrave.canFit && !Engrave.canFit(job) ? "Waits for its sheet to be written, then it is fitted" : "Waits its turn in Design & Engrave";
        return { kind: "preparing", label: "being prepared", job, text: job.text, working, note };
      }
      return { kind: "none", label: "none" };
    }
    if (back) return { kind: "approved", label: "approved", back, by: back.approvedBy, at: back.approvedAt, text: back.text };
    if (saved && saved.needed) return saved.approved ? { kind: "approved", label: "approved", text: saved.text, saved, by:saved.approvedBy, at:saved.approvedAt } : { kind: "words", label: "to settle", text: saved.text, saved };
    return { kind: "none", label: "none" };
  }
  /** A piece's reading from its faces: the least settled face speaks for the piece (words to confirm, then to approve, then being prepared); once every face is decided, approved. */
  function combineEng(front, back) {
    const units = [["front", front], ["back", back]].filter(([, e]) => e).map(([face, e]) => Object.assign({}, e, { face }));
    const need = units.filter(needsEng), done = units.filter(u => u.kind === "approved");
    const pick = need.find(u => u.kind === "words") || need.find(u => u.kind === "approve") || need[0] || done[0] || units.find(u => u.kind === "skipped") || units[0];
    const say = u => u.text ? `${u.face === "front" ? "Front" : "Back"}: ${String(u.text).replace(/\n/g, " / ")}` : "";
    const faces = {}; for (const u of units) faces[u.face] = u;
    return Object.assign({}, pick, { text: units.map(say).filter(Boolean).join(" · ") || pick.text, faces, units, face: pick.face });
  }
  function engOf(x, rec = W.rec) {
    if (x && x.custom) return { kind: "none", label: "custom design" };   // (CUSTOMPOOL: engraved as designed, nothing to approve: renderCustomEng)
    const jobs = jobsOfPiece(x), saved = rec?.engraving?.[x.poolId] || null, recs = rec?.backPool || [];
    const front = !!jobs.front || recs.some(b => b.poolId === x.poolId && isFrontRec(b) && !b.invalidated) || !!(saved && saved.faces && saved.faces.front);
    // a piece with no front: the one reading it always had
    if (!front) return engFace(x, rec, "back", jobs.back, saved);
    // a piece with a front: a reading for each face it has (a face is there when it has a job, a record or a decision of its own), and the combined one
    const part = f => (saved && saved.faces ? (saved.faces[f] ? Object.assign({}, saved, saved.faces[f]) : null) : saved);
    const has = f => !!jobs[f] || recs.some(b => b.poolId === x.poolId && (f === "front") === isFrontRec(b) && !b.invalidated) || !!(saved && saved.faces && saved.faces[f]);
    const mk = f => has(f) ? engFace(x, rec, f, jobs[f], part(f)) : null;
    return combineEng(mk("front"), mk("back"));
  }
  /** Two readings of a piece say the same (the kind and note of each of its faces): the poll that keeps the marks true repaints only when they differ. */
  const engSame = (a, b) => !!a && !!b && a.kind === b.kind && a.note === b.note && ["front", "back"].every(f => { const u = a.faces && a.faces[f], v = b.faces && b.faces[f]; return (u ? u.kind + "|" + u.note : "") === (v ? v.kind + "|" + v.note : ""); });
  /** The face of a piece the panel shows: the one a person picked on the Front | Back switch, else the first face still to settle, else the Front. */
  function shownFace(x) {
    const e = x && x.eng; if (!e || !e.faces) return "back";
    const have = e.units.map(u => u.face);
    if (x._face && have.includes(x._face)) return x._face;
    return (e.units.find(needsEng) || e.units[0]).face;
  }
  /** The reading of the face the panel shows (the piece's own reading when it has one face). */
  const shownEng = x => { const e = x && x.eng; return e && e.faces ? e.faces[shownFace(x)] : e; };
  /** The words a piece carries on one face ("" when none): a piece with one face (a back, as ever) says its words for the back and none for the front. */
  const faceTextOf = (x, face) => { const e = x && x.eng; if (!e) return ""; if (!e.faces) return face === "front" ? "" : e.text || ""; const u = e.faces[face]; return (u && u.text) || ""; };

  /* ── the sheet pane: its orders ── */
  /** Pairs on this sheet: groups the line says are pairs (the kind OrderPieces gives them, or ears) with both pieces here, and half pairs with one piece here. Nothing when no group says so. */
  function pairCounts() {
    const P = PPL(); if (!P || !W.rec || typeof P.sheetCounts !== "function") return { pairs: 0, halves: 0 };
    const gs = []; for (const rid of W.orders.keys()) if (rid !== "—") gs.push(...groupsOf(rid));
    const c = P.sheetCounts(gs, [W.id]);
    return { pairs: c.pairs, halves: c.halves };
  }
  function renderStrip() {
    if(window.Seal?.defer('sheet-strip',renderStrip))return;
    if (!W.rec) return;   // (a window opened on its Back asks for its engraving before its record is read)
    const rec = W.rec, E = W.el, n = W.pieces.filter(x => !x.gone).length, orders = [...W.orders.keys()].filter(k => k !== "—").length;
    // (engravings, not pieces: a piece with a front and a back has two to approve; "back" until a piece has a front)
    const units = W.pieces.flatMap(unitsOf), backs = units.filter(needsEng).length, ok = units.filter(u => u.kind === "approved").length, fr = units.some(u => u.face === "front");
    const pc = pairCounts(); W.pairKey = pc.pairs + ":" + pc.halves;
    // one line (Paul, 18 Oct 2026: "Remove the '1336 mm free' and condense some of this UI so that everything easily fits on one line"): no free
    // area; the dots say "11 to approve" / "3 approved" with the whole words ("11 engravings to approve") in their tooltip; the side the plate
    // shows in a word or two, its sentence in the tooltip
    const dot = (cls, k, what) => `<span class="swLegend" title="${k} ${engWord(k, fr)} ${what}"><i${cls ? ` class="${cls}"` : ""} aria-hidden="true"></i>${k} ${what}</span>`;
    const side = backFace() ? ["Back side · mirrored", "Back side, mirrored as the laser sees it"] : fr ? ["Front side", "Front side, front engraving as laid · hover a charm for its order"] : ["Hover a charm for its order", "Hover a charm for its order · click to open it"];
    E.strip.innerHTML = `<span><b>${n}</b> charm${n === 1 ? "" : "s"}</span>${pc.pairs ? `<span title="Pairs with both pieces on this sheet"><b>${pc.pairs}</b> pair${pc.pairs === 1 ? "" : "s"}</span>` : ""}${pc.halves ? `<span class="swLegend" title="A piece of a pair is here and its other piece is on another sheet or on none"><i class="freed"></i><b>${pc.halves}</b> half pair${pc.halves === 1 ? "" : "s"}</span>` : ""}<span><b>${orders}</b> order${orders === 1 ? "" : "s"}</span><span><b>${fmt.pct(rec.density || 0)}</b> full</span>` +
      `<div class="swStripR">` + (W.freed.length ? `<span class="swLegend"><i class="freed"></i>Freed room</span>` : "") + (backs + ok ? (backs ? dot("", backs, "to approve") : "") + (ok ? dot("ok", ok, "approved") : "") + `<button class="swToggle" data-r2="backs" aria-pressed="${W.showBacks}" title="${W.showBacks ? "Hide" : "Show"} the engraving marks on the charms">${W.showBacks ? "Hide" : "Show"} marks</button>` : "") +
      `<button class="swToggle" data-r2="face" aria-pressed="${backFace()}" title="${backFace() ? "Turn the sheet back to its front" : fr ? "Turn the sheet over: every charm's back engraving, mirrored, where the laser burns it (the front engraving is drawn as laid on this side)" : "Turn the sheet over: every charm's back engraving, where the laser burns it"}">${backFace() ? "Front" : "Back · engraving"}</button>` +
      (W.backsWait ? `<span class="swLegend"><span class="spin"></span>${esc(W.backsWait)}</span>` : "") +
      `<span title="${side[1]}">${side[0]}</span></div>`;
    const t = E.strip.querySelector("[data-r2=backs]"); if (t) t.onclick = () => { W.showBacks = !W.showBacks; renderStrip(); paintFx(); };
    const f = E.strip.querySelector("[data-r2=face]"); if (f) { f.onclick = () => turnPlate(backFace() ? "front" : "back");
      // the turn never waits on a download: the font is loaded in idle time, the sheet's backs read as the switch is neared
      warmFont(); f.onpointerenter = f.onfocus = () => { if (W.id) backsFor(W.id).catch(() => {}); }; }
  }
  /** Front | Back: the plate turns to its edge, is drawn from the other side, and turns back (the order view turns the
      same way: OrderWin turnPlate). Nothing is read before it turns — the words arrive on the plate as they come. */
  function turnPlate(face) {
    if (face === W.face || !W.el.plate) return;
    W.face = face;
    if (face === "back") sheetBacksReady();
    // one turn at a time: a press while the plate turns is taken up by that turn — it comes round on the side asked for
    // last, or turns once more if it had come round already — never a second turn started over it (pressed twice
    // quickly, the plate snapped from one edge to the other and showed the side no longer asked for)
    if (W.turning) return renderStrip();
    turnNow();
  }
  function turnNow() {
    const E = W.el, d = W.face === "back" ? 1 : -1;
    const paint = () => { W.shown = W.face; E.pv.style.opacity = W.face === "back" || (W.pieces.length && W.pieces.every(x => x.c)) ? "0" : "1";
      paintRule(); if (W.geom || (W.pre && W.pre.pieces)) paintBase(); paintFx(); renderStrip(); };
    // (while the sheet is still flying to the plate its own animation holds the transform: it turns without the turn)
    if (still() || !W.st || W.flying) return paint();
    W.turning = true;
    const done = () => { W.turning = false; if (W.shown !== W.face && W.el === E) turnNow(); };
    E.plate.animate([{ transform: "rotateY(0)" }, { transform: `rotateY(${90 * d}deg)` }], { duration: 300, easing: "cubic-bezier(.4,0,1,1)" })
      .finished.then(() => { paint(); E.plate.animate([{ transform: `rotateY(${-90 * d}deg)` }, { transform: "rotateY(0)" }], { duration: 380, easing: EASE }).finished.then(done, done); }, () => { paint(); W.turning = false; });
  }
  /** The back side asked for: the sheet's backs read once, for the whole sheet, and the engraving font loaded. Neither is
      waited on — the plate is turned already, the strip says what is still coming, and it is drawn again as it lands. */
  function sheetBacksReady() {
    // (the page's own sheet where it holds one, before its record is read: a window opened on its Back)
    W.backs = backsOf(W.rec || { id: W.id }, W.live || (W.rec ? null : liveOf(W.id)), W.backsList);
    if (W.backsAsked) return; W.backsAsked = true;
    const id = W.id, tok = W.token, F = window.Engrave && Engrave.fonts, jobs = [], what = [];
    if (id) { jobs.push(backsFor(id).then(list => { if (tok === W.token) { W.backsList = list; W.backs = backsOf(W.rec || { id }, W.live || (W.rec ? null : liveOf(id)), list); return Promise.all(otherFonts(W.backs, W.pieces)); } }, () => {})); what.push(anyFront(W.pieces) ? "this sheet's engraving" : "this sheet's back engraving"); }
    if (window.Engrave && Engrave.loadFonts && !(F && F.ok)) { jobs.push(Promise.resolve(tryDo(() => Engrave.loadFonts())).catch(() => {})); what.push("the engraving font"); }
    const known = otherFonts(W.backs, W.pieces); if (known.length) { jobs.push(Promise.all(known)); if (!what.includes("the engraving font")) what.push("the engraving font"); }   // (backs the page already holds, saved in another font)
    if (!jobs.length) return;
    W.backsWait = "Reading " + what.join(" and ") + "…"; renderStrip();
    Promise.all(jobs).then(() => {
      if (tok !== W.token) return;
      // (once the plate has come round on its plain back, the words fade in over it: Motion.landIn)
      const land = () => { if (tok !== W.token) return; W.backsWait = ""; for (const x of W.pieces) dropGeo(x);
        renderStrip(); if ((backFace() || anyFront(W.pieces)) && (W.geom || (W.pre && W.pre.pieces))) { paintBase(); paintFx(); } };
      if (backFace() && W.el && W.el.base && window.Motion && Motion.landIn) Motion.landIn(W.el.base, land); else land();
    });
  }
  /** A sheet with a FRONT engraving shows its front words on the plate's front, so its engraving font is asked for as the sheet opens (the words of its records are in the record already; nothing is read
      for a sheet with no front engraving), and the plate is drawn again as the font lands. */
  function frontWordsReady() {
    if (!anyFront(W.pieces)) return;
    W.backs = backsOf(W.rec || { id: W.id }, W.live || (W.rec ? null : liveOf(W.id)), W.backsList);
    if (W.frontAsked === W.token) return; W.frontAsked = W.token;
    const tok = W.token, F = window.Engrave && Engrave.fonts, jobs = [];
    if (window.Engrave && Engrave.loadFonts && !(F && F.ok)) jobs.push(Promise.resolve(tryDo(() => Engrave.loadFonts())).catch(() => {}));
    jobs.push(...otherFonts(W.backs, W.pieces));
    if (!jobs.length) return;
    W.backsWait = "Reading the engraving font…"; renderStrip();
    Promise.all(jobs).then(() => {
      if (tok !== W.token) return;
      W.backsWait = ""; for (const x of W.pieces) dropGeo(x);
      renderStrip(); if (!backFace() && (W.geom || (W.pre && W.pre.pieces))) { paintBase(); paintFx(); }
    });
  }
  /** Engrave settled something while the window is open: a sheet with a front engraving draws its front words again (new words, a new approval, a record just saved). */
  function frontWordsAgain() {
    if (backFace() || !anyFront(W.pieces)) return;
    W.backs = backsOf(W.rec || { id: W.id }, W.live || (W.rec ? null : liveOf(W.id)), W.backsList);
    for (const x of W.pieces) dropGeo(x);
    frontWordsReady();
    if (W.geom || (W.pre && W.pre.pieces)) paintBase();
  }
  function renderSheetPane() {
    const E = W.el, all = [...W.orders.entries()];
    const engN = all.filter(([, xs]) => xs.some(x => unitsOf(x).some(needsEng))).length, fr = anyFront(W.pieces);
    const multi = all.filter(([rid]) => rid !== "—" && otherSheets(rid).length).length;
    // (an order being put on hold by the change in progress is counted there already: its row flies to it)
    const heldIds = new Set(heldOrders().map(o => o.rid)); for (const [rid, g] of W.going) if (g.how === "hold") heldIds.add(rid);
    const held = heldIds.size, here = all.filter(([, xs]) => xs.some(x => !x.gone)).length;
    // a view shows only when it has something in it (or is the one open): an empty choice is clutter
    const seg = [["all", "All", here, ""], ["backs", fr ? "Engravings" : "Backs", engN, fr ? "Orders whose engraving still needs approving" : "Orders whose back engraving still needs approving"], ["multi", "Other sheets", multi, "Orders with pieces on other sheets too"], ["hold", "On hold", held, "Orders a person put on hold or took off a sheet, from every sheet"]]
      .filter(([id, , n]) => id === "all" || n || W.filter === id);
    // (not while a released order is still flying to All: the list turns to All once it lands)
    if (W.filter !== "all" && !seg.some(([id, , n]) => id === W.filter && n) && !W.q && !(W.stay > Date.now())) { W.filter = "all"; return renderSheetPane(); }
    // a view that appears (On hold, once something is held) opens where it stands, and the list below moves with it
    const redraw = !!W.listKey && W.listKey.startsWith(W.id + "|") && E.seg.childElementCount > 0;
    const had = new Set(E.seg.hidden ? [] : [...E.seg.querySelectorAll("[data-f]")].map(b => b.dataset.f));
    steady(E.seg, () => {
      E.seg.hidden = seg.length < 2;
      E.seg.innerHTML = seg.map(([id, label, n, t]) => `<button type="button" data-f="${id}" aria-pressed="${W.filter === id}"${t ? ` title="${t}"` : ""}>${label}<i>${n}</i></button>`).join("");
    });
    E.seg.querySelectorAll("[data-f]").forEach(b => b.onclick = () => { W.filter = b.dataset.f; renderSheetPane(); });
    if (redraw && !E.seg.hidden) for (const b of E.seg.querySelectorAll("[data-f]")) if (!had.has(b.dataset.f)) animate(b, [{ opacity: 0, transform: "scale(.86)" }, { opacity: 1, transform: "none" }], 520, { fill: "none" });
    renderOrders();
  }
  /* (SEALTRAVEL, Paul 20 Oct 2026: "All of these seals must be visible in all places where a given button is relevant"): every seal an order has collected, by kind (CNSealTravel), small, under its row in this
     window's orders list and On hold list. From what the page holds (no read). "" when it has none. */
  const travelHtml = rid => { try { const T = window.CNSealTravel, recs = T && window.Seal ? T.of(rid) : []; return recs.length ? `<span class="swSeals">${T.html(recs, { size: 22, wordSize: 26 })}</span>` : ""; } catch (e) { console.warn("sheet window: seals", e); return ""; } };
  function renderOrders() {
    if(window.Seal?.defer('sheet-orders',renderOrders))return;
    const E = W.el, q = W.q;
    if (W.filter === "hold") return renderHeld();
    // (a row whose order is leaving stays, lit, until the list it is in has slid back into view: then it is seen going)
    let list = [...W.orders.entries()].filter(([rid, xs]) => xs.some(x => !x.gone) || (W.going.get(rid) || {}).keep);
    if (W.filter === "backs") list = list.filter(([, xs]) => xs.some(x => unitsOf(x).some(needsEng)));
    if (W.filter === "multi") list = list.filter(([rid]) => rid !== "—" && otherSheets(rid).length);
    if (q) list = list.filter(([, xs]) => xs.some(x => matchesQ(x, q)));
    list.sort((a, b) => (a[0] === "—") - (b[0] === "—") || a[0].localeCompare(b[0]));
    // an order that is not here but could come here: offered straight from the search
    const t = !list.length && q && W.filter === "all" && fillTarget();
    const elsewhere = t ? candidatesFor(t).filter(k => k.rid.includes(q) || k.pieces.some(z => String(z.c.sku || "").toLowerCase().includes(q))).slice(0, 3) : [];
    if (elsewhere.length) {
      putRows(`<li class="swNone">No order on this sheet matches.<div class="swElse">${elsewhere.map(k => { const src = [...k.srcs][0]; return `<button type="button" class="btn ghost xs" data-add="${esc(k.rid)}" title="Add it to this sheet">${ICON.add}${esc(k.rid)}<small>${k.waiting ? "waiting on" : "on"} ${esc(sheetWord(src.sheetId, src.fileBase, src))}</small></button>`; }).join("")}</div></li>`);
      E.orders.querySelectorAll("[data-add]").forEach(b => b.onclick = () => openAdd(b.dataset.add));
      return;
    }
    if (!list.length) { putRows(`<li class="swNone">${q ? "No order on this sheet matches." : W.filter === "backs" ? (anyFront(W.pieces) ? "No engraving is waiting on this sheet." : "No back engraving is waiting on this sheet.") : W.filter === "multi" ? "Every order here is only on this sheet." : "This sheet has no charms."}</li>`); return; }
    putRows(list.map(([rid, xs]) => {
      const go = W.going.get(rid), kept = !!(go && go.keep) && !xs.some(x => !x.gone);
      const live = kept ? xs : xs.filter(x => !x.gone), skus = new Map(), ears = new Map(); for (const x of live) { skus.set(x.sku, (skus.get(x.sku) || 0) + 1); const q = rid === "—" ? null : sideOfPiece(x); if (q) (ears.get(x.sku) || ears.set(x.sku, []).get(x.sku)).push(q); }
      // (a mismatched pair says which ears are here: "MISMATCHED 7134 · Left + Right"; every other piece reads as it always did)
      const what = [...skus].map(([s, n]) => (ears.get(s) || []).length === n && n ? `${s} · ${sidesText(ears.get(s))}` : `${s}${n > 1 ? ` ×${n}` : ""}`).join(", ");
      // (engravings: a piece engraved on both faces counts each; the word is "back" until a piece of this order has a front)
      const lu = live.flatMap(unitsOf), need = lu.filter(needsEng).length, ok = lu.filter(u => u.kind === "approved").length, fr = lu.some(u => u.face === "front");
      const other = rid === "—" ? [] : otherSheets(rid);
      const out = live.map(shippedOn).find(Boolean);
      const tags = (out ? `<span class="swTag" style="--c:#d61f1f" title="Shipped${dayOf(out.at) ? " " + esc(dayOf(out.at)) : ""}${out.by ? " by " + esc(out.by) : ""}: it stays on this sheet"><i></i>Shipped</span>` : "") + (live.some(x => x.c && x.c.custom) ? `<span class="swTag cust" title="A custom order: its own designs, tinted plum on the sheet">Custom</span>` : "") +
        (need ? `<span class="swTag eng" title="${fr ? "Engraving" : "Back engraving"} still to approve">${need > 1 ? need + " " + engWord(need, fr) : fr ? "engraving" : "back"}</span>` : ok ? `<span class="swTag engOk" title="${fr ? "Engraving" : "Back engraving"} approved">${fr ? "engraving" : "back"}</span>` : "") +
        other.map(s => `<span class="swTag" style="--c:${colorOf(s.metal)}" title="Also on ${esc(s.name || "")}${esc(awayAt(rid, s.id))}"><i></i>${esc(CODE[s.metal] || "")} ${s.n}</span>`).join("");
      return `<li class="swOrd${q ? " orderMatch" : ""}${go && go.keep ? " going" + (go.how === "cancel" ? " cancel" : "") : ""}" data-rid="${esc(rid)}" data-mkey="o:${esc(rid)}"><span class="no">${rid === "—" ? "No order" : esc(window.CharmNestOrders && CharmNestOrders.orderShown ? CharmNestOrders.orderShown(rid, what) : rid)}</span><span class="what" title="${esc(what)}">${esc(what)}</span><span class="tags">${tags}</span>${rid === "—" ? "" : travelHtml(rid)}</li>`;
    }).join(""));
    E.orders.querySelectorAll(".swOrd").forEach(li => {
      const xs = W.orders.get(li.dataset.rid) || [];
      li.onmouseenter = () => { W.hover = xs.find(x => !x.gone) || null; paintFx(); lightChips(li.dataset.rid); };
      li.onmouseleave = () => { W.hover = null; paintFx(); lightChips(W.sel?.rid || null); };
      li.onclick = () => { const x = xs.find(x => !x.gone); if (x) selectPiece(x, { from: "list" }); };
    });
  }
  function renderFoot() {
    const rec = W.rec, E = W.el, f = (rec.label?.files || [])[0];
    const n = (rec.label?.orders || rec.orders || []).length;
    const qr = f ? `<div class="swQr" data-r2="qr"><figure class="qrPart" style="margin:0"><div class="qrTile"><img data-big title="Sheet QR label" data-label-sheet="${esc(rec.id)}" data-label-path="${esc(f.path || "")}" data-label-part="${+f.part || 1}" crossorigin="anonymous"${f.url ? ` src="${esc(cors(f.url))}"` : ""} alt="Sheet QR code"></div></figure><span class="busy"><span class="owSpin"></span></span><span class="cap"><b>QR label${(rec.label.files || []).length > 1 ? ` · ${(rec.label.files || []).length} parts` : ""}</b><span data-r2="qrText">${n} order${n === 1 ? "" : "s"} · click to enlarge</span></span></div>`
      : (plan => `<div class="swQr" data-r2="qr"><span class="qrWaiting" style="width:72px;height:72px">No QR yet</span><span class="busy"><span class="owSpin"></span></span><span class="cap"><b>QR label</b><span data-r2="qrText">${esc(qrWhyOf(rec.id) || (plan ? plan.note : rec.metal === "rose" && !(rec.label?.files || []).length ? "Made when you press Cut Sheet" : "Made when the sheet joins a set"))}</span></span>${plan ? `<button type="button" class="btn sage xs" data-r2="label" title="${esc(plan.title)}">Make QR label</button>` : ""}</div>`)(labelPlan());
    const files = [["ai", ".ai", hasFront(rec) ? "Download the sheet with its front and back engravings" : "Download the sheet with its back engravings"], ["dxf", ".dxf", "DXF · millimetres"]].map(([fmt2, label, title]) => `<button class="btn ghost xs" data-export-one="${esc(rec.id)}" data-format="${fmt2}" title="${title}">${label}</button>`).join("") +
      (rec.outputs?.labelled?.url ? `<a class="btn ghost xs" href="${esc(rec.outputs.labelled.url)}" target="_blank" rel="noopener" title="Every charm numbered, as a PDF">Proof</a>` : "") +
      (rec.outputs?.report?.url ? `<a class="btn ghost xs" href="${esc(rec.outputs.report.url)}" target="_blank" rel="noopener" title="The nest report (JSON)">Report</a>` : "");
    E.foot.innerHTML = `<div class="row">${qr}</div><div class="row"><span class="fLabel">Files</span><span class="swFiles">${files}</span></div>`;
    // (HEADFILES, Paul 12 Nov 2026: "How come you took away my button to download DXF and AI files here" / "They're just not fucking here": the Files row is in the All orders pane only, so with an
    //  order open there was no .ai or .dxf to press; they are in the window's header too, in every view)
    if (E.headFiles) E.headFiles.innerHTML = [["ai", ".ai"], ["dxf", ".dxf"]].map(([fmt2, label]) => `<button class="btn ghost sm" data-export-one="${esc(rec.id)}" data-format="${fmt2}" title="Download the sheet as ${label}">Download ${label}</button>`).join("");
    const rb = E.foot.querySelector("[data-r2=label]"); if (rb) rb.onclick = () => makeLabel(rb);
  }
  /* Make QR label (Paul, 27 Sep: "The user should also have the ability to manually generate a QR code for the sheet,
     even though the system may have opted not to"). What it does depends on where the sheet stands:
     · a Gold or Silver sheet of the open run, still filling or filling its gaps, is released as it stands and joins its
       set with the set's label (it used to be offered only after charms were taken off it here, as "Release now");
     · a 10K or 14K sheet of the open run: its metal is included in the set, as the Include switch does;
     · a sheet in its set whose label is missing (an upload that failed) gets it made again;
     · a sheet no open run can take into a set (an earlier or given-up run, a record restored from the Library) gets a
       label of its own: the same code of the orders placed on it, named by the sheet, saved beside its files.
     Rose Gold gets its label with Cut Sheet, and a sheet being changed or saved waits until it is done. */
  function labelPlan() { return W.rec && !W.flow ? labelPlanOf(W.rec, W.id) : null; }
  /** (STUCKSPIN 28 Oct 2026) why the last press of Make QR label on this sheet made none, said under the button for two minutes after it (the window drawn again keeps it) */
  const qrWhyOf = id => (W.qrWhy && W.qrWhy.id === id && Date.now() - W.qrWhy.at < 120000 ? `No QR label made: ${W.qrWhy.why}` : W.qrAsk && W.qrAsk.id === id ? "Asked — the cloud is making its QR label" : "");   // (qrAsk: item 6, a viewer's press the cloud has not answered yet)
  function labelPlanOf(rec, id) {
    if (!rec) return null;
    const sh = allSheets().find(p => p.sheetId === id), run = window.B && B.run;
    if (sh && busy(sh)) return null;
    if (!run && cloudLabels(rec, sh)) return cloudPlanOf(rec, id, sh);   // (item 6: a viewer, mode "on": the cloud makes it)
    const openRun =!!sh && !!run && sh.runId === run.runId && !!window.Gate && Gate.modern(run.runId) && !["complete", "abandoned"].includes(run.status) && !sh.recalled && !sentToStation(sh);
    if (openRun) {
      if (!sh.placements.length || !sh.verification?.ok || !sh.persistedDone || (sh.roseCutAt && sh.setId && !sh.draft) || sh.laserDoneAt || sh.metal === "rose") return null;   // (a cut sheet that is in a set stays in it; one in NO set may join one, Paul 12 Oct)
      if (sh.setId && !sh.draft) return { kind: "relabel", note: "Its set has no label for it yet", title: "Make this sheet's QR label for the orders on it again" };
      if (["gold", "silver"].includes(sh.metal)) {
        const gap = sh.topup && !sh.topup.closedAt;
        return { kind: "release", note: gap ? `Filling its gaps · ${(sh.topup.tried || []).length} of 35 later orders tried` : "Made when the sheet is full and joins a set",
          title: `Release this sheet as it stands (${fmt.pct(sh.density || 0)} full): it joins its set now and gets its QR label, without waiting to fill${gap ? " its gaps" : ""}` };
      }
      if (["gold10k", "gold14k"].includes(sh.metal)) return { kind: "include", note: "Made when this sheet is included in the set", title: "Include this sheet in the set, as its own Include switch does (the other sheets stay as they are), and make its label" };
      return null;
    }
    if ((rec.label?.files || []).length || !(rec.placements || []).length || !rec.verification?.ok) return null;
    return { kind: "own", note: "Not in an open set", title: "Make a QR label of the orders on this sheet, saved beside its files" };
  }
  /* (Paul 21 Nov 2026, item 6: Make QR label pressed on a staff computer said "No QR label made: The cloud carries every run now…"). In mode "on" no computer holds the run (B.run is
     null on every page), so only a sheet's own label was offered, and its upload and its putSheet { label } are the cloud's work: refused. On a viewer the cloud draws every QR label
     (lane "labels"): the press is a person's ask (labelsAsk), the choices are the carrying computer's ones the cloud can make, read from the sheet's record and the run this page
     follows (CharmNestRunFollow), and the person sees the cloud's answer: made (the window drawn again with it), or why not, in the cloud's words.
       · a sheet in its set with no label yet      → labelsAsk relabel { sheetId }
       · a Gold / Silver sheet of the open run       → labelsAsk complete { sheetId }: the cloud releases it as it stands, joins it to its set and draws its label (or says why it cannot join)
       · a sheet no open run takes into a set        → labelsAsk complete { sheetId }: a label of its own, saved beside its files
     A 10K / 14K sheet joins its set by its Include switch (its card), not offered here. In mode "off" none of this is reached: everything is as before. */
  const cloudLabels = (rec, sh) => { try { return typeof window.CharmNestCloudLanes === "function" && !!window.CharmNestCloudLanes("labels", { runId: (rec && rec.runId) || (sh && sh.runId) || undefined }); } catch (_) { return false; } };
  function cloudPlanOf(rec, id, sh) {
    const d = rec && rec.id ? rec : sh; if (!d) return null;
    if ((+d.filesOwed > 0) || d.saving) return null;   // (its files are being written: its label comes with them, or the press is offered once they are)
    const F = tryDo(() => window.CharmNestRunFollow.state()) || {}, runSt = (F.run && F.run.status) || "";
    const openRun = !!F.runId && d.runId === F.runId && !["complete", "abandoned"].includes(runSt) && !d.archived && !tryDo(() => sentToStation({ runId: d.runId, sheetId: id }));
    const inSet = !!d.setId && !d.draft, has = !!(d.label?.files || []).length;
    if (!(d.placements || []).length || !d.verification?.ok) return null;
    if (openRun) {
      if ((d.roseCutAt && inSet) || d.laserDoneAt || d.metal === "rose") return null;
      if (inSet) return has ? null : { kind: "relabel", cloud: "relabel", id, note: "Its set has no label for it yet", title: "Ask the cloud to make this sheet's QR label for the orders on it again" };
      if (["gold", "silver"].includes(d.metal)) return { kind: "release", cloud: "complete", id, note: "Made when the sheet is full and joins a set",
        title: `Release this sheet as it stands (${fmt.pct(d.density || 0)} full): the cloud joins it to its set now and makes its QR label, without waiting to fill` };
      return null;
    }
    if (has) return null;
    return { kind: "own", cloud: "complete", id, note: "Not in an open set", title: "Ask the cloud to make a QR label of the orders on this sheet, saved beside its files" };
  }
  /** The cloud's answer to this computer's ask (labelsAskGet), read until it is done or refused, or until ms: → the ask ({ state, why }) or null (not answered yet). */
  async function askAnswer(id, seq, ms) {
    const t0 = Date.now(), every = Math.max(20, 2500 * spinScale());
    for (;;) {
      let a = null; try { const r = await api("charmNestLibrary", { op: "labelsAskGet", sheetId: id }, { quiet: true }); a = ((r && r.asks) || []).find(x => x && x.key === "sheet-" + id) || null; } catch (_) { a = null; }
      if (a && +a.seq >= +seq && (a.state === "done" || a.state === "refused")) return a;
      if (Date.now() - t0 > ms) return null;
      await new Promise(r => setTimeout(r, every));
    }
  }
  /** The press on a viewer: asked, then the cloud's answer. → { done } | { asked } (still working: followed on, said when answered); throws the cloud's words when it refused. */
  async function cloudLabel(plan, rec, sh, ms) {
    const id = plan.id, name = (rec && rec.id ? tryDo(() => nameOf(rec)) : null) || (sh ? tryDo(() => sheetName(sh)) : null) || "This sheet", by = whoAmI();
    if (!by) throw new Error("sign in first: the cloud is asked in your name");
    let r = null;
    try { r = await api("charmNestLibrary", { op: "labelsAsk", kind: plan.cloud, sheetId: id, by, dev: tryDo(() => window.CharmNestRunFollow.dev()) || "" }, { quiet: true }); }
    catch (e) { r = { error: (e && e.data && e.data.error) || (e && e.message) || String(e) }; }
    if (!r || r.error || !r.ask) throw new Error(`the cloud was not asked (${String((r && r.error) || "no answer").replace(/\.$/, "")})`);
    const seq = r.ask.seq; W.qrAsk = { id, at: Date.now(), seq };
    toast(`${name}: asked — the cloud makes its QR label`, "ok", 5000);
    const a = await askAnswer(id, seq, (ms || 90000) * spinScale());
    if (a || ms) { if (W.qrAsk && W.qrAsk.id === id) W.qrAsk = null; }
    if (!a) { if (ms) toast(`${name}: the cloud has not answered its QR label in ten minutes; its ask is kept and the cloud keeps at it`, "bad", 9000); return { asked: true }; }
    if (a.state === "refused") throw new Error(String(a.why || "the cloud did not make it").replace(/\.$/, ""));
    toast(`${name}: done — the cloud made its QR label`, "ok", 5000); return { done: true };
  }
  /** OUTBOX: a field patch of a sheet's record, kept in this computer's outbox (charm-nest-store.js mutate) with what it saw in those fields (base: the later change wins, and says whom it
      overwrote) and sent from there with its mutation id; → the cloud's answer (rejects with the refusal in the cloud's words). Without the outbox, the plain write. */
  function patchSheet(id, fields, base, label, extra) {   // (extra: more of the body, as { reopen: true }: RELEASEMARK, a person's own reopen of a released sheet)
    const St = window.CharmNestStore;
    if (!St || typeof St.mutate !== "function") return api("charmNestLibrary", Object.assign({ op: "putSheet", sheet: Object.assign({ id }, fields) }, extra || {}), { quiet: true });
    const by = whoAmI() || "";
    return St.mutate({ entity: "s:" + id, op: "putSheet", args: Object.assign({ sheet: Object.assign({ id }, fields), base, by }, extra || {}), fields: Object.keys(fields), label, by }).done.then(ans => {
      if (ans && ans.overwrote && ans.overwrote.length) { const w = ans.overwrote[0]; tryDo(() => toast(`${w.by || "Someone"} changed this sheet's ${w.field === "releaseFull" ? "release" : w.field} ${agoWords(w.at)} — your change was kept.`, "", 7000)); }
      return ans;
    });
  }
  async function makeLabel(btn) {
    const plan = labelPlan(), id = W.id, rec = W.rec; if (!plan) return;
    const sh = allSheets().find(p => p.sheetId === id), run = window.B && B.run;
    // (INSTANT, Paul 23 Nov 2026: on a viewer the cloud is asked and the window goes on; its answer, or why not, is said when it comes)
    if (plan.cloud) return void CNInstant.press({ key: "qr:" + id, what: "No QR label made", again: false, show: () => { const t = W.el.foot.querySelector("[data-r2=qrText]"); if (t) t.textContent = "Asked — the cloud is making its QR label"; },
      send: () => cloudLabel(plan, rec, sh, 600000), done: () => { if (W.id === id && W.dlg.open && !W.flow) open2(id); }, back: (_, e) => { if (W.qrAsk && W.qrAsk.id === id) W.qrAsk = null; W.qrWhy = { id, why: e.message, at: Date.now() }; if (W.id === id && W.dlg.open && !W.flow) open2(id); } });
    let sheets = [sh];
    if (plan.kind === "include" && sh && Gate.splitWith) {
      const split = Gate.splitWith(sh, true);
      if (split.length) { btn.disabled = true; sheets = await askSplit(sh, split); btn.disabled = false; if (!sheets || W.id !== id) return; }
    }
    const box = W.el.foot.querySelector("[data-r2=qr]"), text = box && box.querySelector("[data-r2=qrText]");
    btn.disabled = true; if (box) box.classList.add("remaking"); if (text) text.textContent = "Making the QR label…";
    // (STUCKSPIN, Paul 28 Oct 2026: "the QR code button does not produce a QR code. It just sits there spinning". The press waits for the run's own turn (a set look); one that never came back
    //  held the spinner for good, and a refusal left it spinning whenever the window was busy with another change (W.flow: it was not read again). Now it always ends: made, or why not, under the button)
    let why = "";
    try { await within(doLabel(plan, rec, sh, sheets, run), 120000, "the set did not answer in two minutes (the run is busy or stopped): try again in a moment"); } catch (e) { why = String((e && e.message) || e || "it stopped").replace(/\.$/, ""); toast("No QR label made: " + why, "bad", 8000); }
    W.qrWhy = why ? { id, why, at: Date.now() } : null;
    if (W.id !== id || !W.dlg.open) return;
    if (!W.flow && !why) return open2(id);
    if (box) box.classList.remove("remaking");
    if (btn.isConnected) btn.disabled = false;
    if (text && text.isConnected) text.textContent = why ? `No QR label made: ${why}` : (plan.note || "");
    if (!W.flow) open2(id);
  }
  /* What Make QR label does, without the window: the button's own path, and the Library's moves' (SheetWin.remakeLabel,
     joinSet). It puts back what it changed, and throws, when no label was made. */
  async function doLabel(plan, rec, sh, sheets, run) {
    if (plan.cloud) return cloudLabel(plan, rec, sh);   // (item 6: on a viewer the cloud makes it; nothing is changed here)
    // (the reason a sheet that did not join gives: its own, which is "Waits for a completed SS sheet..." for a full sheet no set can form with yet, Paul 12 Oct)
    const reason = () => { const set = Gate.newestOpenOf ? Gate.newestOpenOf(run.runId) : Sets.ofRun(run.runId).find(s => s.group === "dispatch" && !s.committedAt); return Gate.policy(sh, set ? set.seq : 0).reason; };
    let undo = null;
    try {
      if (plan.kind === "release") {
        const topup = sh.topup && !sh.topup.closedAt ? sh.topup : null, topWas = topup ? JSON.parse(JSON.stringify(topup)) : (sh.topup || null);
        const wasFull = !!sh.releaseFull;       // (a sheet that was full already stays full when it cannot join: pressing this must never un-complete it, Paul 12 Oct)
        sh.releaseFull = true; if (topup) { topup.closedAt = nowT(); topup.byHand = true; }
        /* OUTBOX (Paul, 28 Oct 2026: "nothing he presses may wait for the cloud"; plan: phase 3, labels and releaseFull): the release mark is drawn at once and kept in this computer's outbox
           (a field patch with what it saw: the later change wins and the person whose change lost is told). The label itself waits for the mark's answer: the set it joins is numbered and
           its rules checked on the server (setAllocate, R12), never on a guess. Undone, the same patch goes back (a press still waiting in the outbox is simply replaced). */
        const markRelease = (on, top) => patchSheet(sh.sheetId, { releaseFull: on, topup: top || null }, { releaseFull: on ? wasFull : true, topup: on ? topWas : (sh.topup || null) }, on ? `The release of ${sheetName(sh)}` : `${sheetName(sh)}'s return to filling`, on ? null : { reopen: true });   // (RELEASEMARK: the undo of this person's own press reopens the sheet: said, or the cloud keeps it released)
        undo = () => { if (!sh.draft || wasFull) return; sh.releaseFull = false; if (topup) { delete topup.closedAt; delete topup.byHand; } markRelease(false, sh.topup).catch(() => {}); };
        await markRelease(true, sh.topup);
        await Gate.assemble(run);
        if (sh.draft) throw new Error(reason());
        agent({ metal: sh.metal, run: sh.runId }, "POOL", `${sheetName(sh)} released by hand at ${fmt.pct(sh.density || 0)} full, with its QR label for ${new Set(sh.charms.filter(c => sh.placements.some(p => p.id === c.id)).map(ridOf)).size} orders`);
      } else if (plan.kind === "include") {
        await Gate.changeMembership(sh.metal, true, sheets);
        if (sh.draft) throw new Error(reason());
      } else if (plan.kind === "relabel") {
        await Gate.assemble(run);
        if (!(sh.label?.files || []).length) throw new Error(reason());
      } else await ownLabel(rec, sh);
      if (window.Session) Session.schedule();
      if (S.mode === "library") CN.loadLibrary().catch(() => {});
    } catch (e) {
      if (undo) undo();
      throw e;
    }
  }
  /** A label of its own for a sheet outside any open set: the orders placed on it, in the code the set labels use. */
  async function ownLabel(rec, sh) {
    const O = window.CharmNestOrders, byId = new Map((rec.charms || []).map(c => [c.id, c]));
    const ids = [...new Set((rec.placements || []).map(p => byId.get(p.id)).filter(Boolean).map(ridOf).filter(Boolean))];
    if (!ids.length) throw new Error("no order is placed on this sheet");
    const metal = O.CARD_TO_METAL[rec.metal] || rec.metal, parts = O.safeChunks(ids, metal, 1000, 500, 8), name = rec.fileBase || rec.folder || rec.id;
    const base = rec.outputs?.ai?.path ? rec.outputs.ai.path.replace(/\/[^/]*$/, "") : `charmnest/sheets/${rec.day}/${name}`;
    const files = [];
    for (const [i, slice] of parts.entries()) {
      const payload = O.encodeOrderList(slice, metal);
      const label = `${CN.METAL_TAG[rec.metal] || ""} · ${name}${parts.length > 1 ? ` [${i + 1}/${parts.length}]` : ""} · ${slice.length} order${slice.length === 1 ? "" : "s"}`;
      const png = await Sets.renderLabelPng(payload, label);
      const up = await CN.uploadBytes(`${base}/${name}_label${parts.length > 1 ? `_${i + 1}of${parts.length}` : ""}.png`, png.blob, "image/png", "Saving the sheet label");
      files.push({ path: up.path, url: up.url, sheet: name, part: i + 1, parts: parts.length, orders: slice, payload, ecc: png.ecc, label });
    }
    const made = { files, orders: ids, own: true, at: Date.now() };
    await patchSheet(rec.id, { label: made }, { label: rec.label || null }, `${name}'s own QR label`);   // (OUTBOX: from the outbox, as the release mark is)
    if (sh) sh.label = made;
    window.SheetEvents?.qrLabel({ sheetId: rec.id, sheet: nameOf(rec), setId: "", metal: rec.metal }, ids, files, { own: true, by: whoAmI() });
    agent({ metal: rec.metal, run: rec.runId || null }, "cloud", `${name}: QR label made by hand for its ${ids.length} order${ids.length === 1 ? "" : "s"} (not in an open set)`);
  }
  function renderMenu() {
    const rec = W.rec, E = W.el, live = typeof openRunPage === "function" && openRunPage(rec.id);
    const srcs = (rec.sources || []).filter(s => s.url);
    E.menu.innerHTML = `<button data-m="ai">Download .ai<small>${hasFront(rec) ? "with engravings" : "with backs"}</small></button><button data-m="dxf">Download .dxf</button>` +
      (rec.outputs?.labelled?.url ? `<a href="${esc(rec.outputs.labelled.url)}" target="_blank" rel="noopener">Labelled proof<small>PDF</small></a>` : "") +
      (rec.outputs?.report?.url ? `<a href="${esc(rec.outputs.report.url)}" target="_blank" rel="noopener">Nest report<small>JSON</small></a>` : "") +
      `<div class="sep"></div><button data-m="restore"${live ? ` disabled title="Already on its card, where the open run is using it"` : ""}>Restore into its card</button>` +
      (srcs.length ? `<button data-m="sources">Design files<small>${srcs.length}</small></button>` : "") +
      `<div class="sep"></div><button class="danger" data-m="delete">Delete sheet…</button>`;
    E.menu.querySelectorAll("[data-m]").forEach(b => b.onclick = () => menuAct(b.dataset.m, b));
  }
  function menu(show) {
    const E = W.el; if (!E.menu) return;
    if (show && E.menu.hidden) { E.menu.hidden = false; E.moreBtn.setAttribute("aria-expanded", "true"); animate(E.menu, [{ opacity: 0, transform: "translateY(-4px) scale(.97)" }, { opacity: 1, transform: "none" }], 160); }
    else if (!show && !E.menu.hidden) { E.menu.hidden = true; E.moreBtn.setAttribute("aria-expanded", "false"); if (W.rec) renderMenu(); }
  }
  // Delete sheet: a pair (or n discs) with a piece here and a piece on another sheet is named before the passcode is asked (no read: the sheets and piece rows this page holds)
  function deleteWarnings(rec) {
    try {
      if (!window.PairRemove || !rec) return [];
      const here = new Set([...(rec.poolIds || []), ...(rec.charms || []).map(c => c && c.poolId)].filter(Boolean).map(String));
      const live = allSheets().find(p => p.sheetId === rec.id); if (live) for (const c of live.charms || []) if (c.poolId) here.add(c.poolId);
      if (!here.size) return [];
      const src = pairSrc(), cut = PairRemove.splitBy(here, src, whereNow);
      if (!cut.length) return [];
      const items = PairRemove.itemsFor(cut.flatMap(g => g.inside.concat(g.outside.map(o => o.id))), src, id => (here.has(id) ? "this sheet" : whereNow(id)), (id, p) => misSku(p && p.sku));
      return PairRemove.groupsOf(items).map(g => `Order ${String(g.key).split(":")[0]}: ${g.phrase}. Deleting this sheet frees the piece${g.items.filter(i => i.where === "this sheet").length === 1 ? "" : "s"} on it (waiting to be placed again); the ${g.kind === "multi" ? "others stay" : "other stays"} where ${g.kind === "multi" ? "they are" : "it is"}.`);
    } catch (e) { console.warn("sheet window: delete check", e); return []; }
  }
  function menuAct(m, b) {
    const rec = W.rec; if (!rec) return;
    if (m === "ai" || m === "dxf") { menu(false); return ProductionExports.run([rec.id], m); }
    if (m === "restore") { menu(false); close().then(() => restoreSheet(rec).catch(e => toast("Restore stopped: " + e.message, "bad", 7000))); return; }
    if (m === "sources") {
      const list = (rec.sources || []).filter(s => s.url);
      W.el.menu.innerHTML = `<button data-m="menuBack">${ICON.back.replace("<svg", '<svg style="width:14px;height:14px"')}Back</button><div class="sep"></div>` + list.map(s => `<a href="${esc(s.url)}" target="_blank" rel="noopener">${esc(String(s.name || "").replace(/ \(master\)$/, ""))}<small>${s.pool ? "master" : "file"}</small></a>`).join("");
      W.el.menu.style.maxHeight = "60vh"; W.el.menu.style.overflow = "auto";
      W.el.menu.querySelector("[data-m=menuBack]").onclick = () => { renderMenu(); };
      return;
    }
    if (m === "delete") {
      const split = deleteWarnings(rec);
      W.el.menu.innerHTML = (split.length ? `<div style="padding:6px 8px 2px;font:12.5px/1.45 var(--sans);color:var(--warn,#a2591c)"><b>A pair would be left alone.</b> ${split.map(esc).join(" ")}</div>` : "") + `<div style="padding:6px 8px 2px;font:12.5px/1.45 var(--sans);color:var(--ink70)">Delete <b>${esc(rec.folder || rec.id)}</b> for good: its record, .ai, proof, report and preview. Enter the passcode to confirm.</div><form class="swPass"><input type="password" placeholder="Passcode" autocomplete="off"><button class="btn danger xs" type="submit">Delete</button></form>`;
      const form = W.el.menu.querySelector("form"), input = form.querySelector("input"); input.focus();
      form.onsubmit = async ev => {
        ev.preventDefault(); const code = input.value.trim(); if (!code) return;
        const btn = form.querySelector("button"); btn.disabled = true; btn.innerHTML = '<span class="spin"></span>Deleting';
        try { const del = await api("charmNestLibrary", { op: "deleteSheet", id: rec.id, code }, { label: "Deleting sheet" }); const alone = window.PairRemove && del ? PairRemove.deletedSplits(del.splits) : []; toast(`Sheet ${rec.folder || rec.id} deleted` + (alone.length ? ". " + alone.join(" ") : ""), "ok", alone.length ? 9000 : undefined); if (alone.length) agent({ pool: true }, "warn", `Sheet ${rec.folder || rec.id} deleted: ${alone.join(" ")}`); menu(false); close({ gone: true }); loadLibrary(); }
        catch (e) { btn.disabled = false; btn.textContent = "Delete"; input.value = ""; input.placeholder = e.status === 403 ? "Wrong passcode" : "Not deleted: " + e.message; input.focus(); }
      };
    }
  }

  /* ── the piece pane ── */
  async function showPane(name, dir) {
    const E = W.el, a = E.side.querySelector(`[data-pane="${name === "sheet" ? "piece" : "sheet"}"]`), b = E.side.querySelector(`[data-pane="${name}"]`);
    W.view = name;
    if (!b.hidden && a.hidden) return;
    // (the panel still to come in, with the sheet flying: it comes in showing this one)
    if (W.flip && !W.flip.shown) { a.hidden = true; b.hidden = false; return; }
    b.hidden = false;
    const d = dir === "back" ? -1 : 1;
    animate(b, [{ opacity: 0, transform: `translateX(${d * 28}px)` }, { opacity: 1, transform: "none" }], 260);
    await animate(a, [{ opacity: 1, transform: "none" }, { opacity: 0, transform: `translateX(${-d * 28}px)` }], 180, { easing: "ease-in" });
    if (W.view === name) { a.hidden = true; a.getAnimations?.().forEach(x => x.cancel()); b.getAnimations?.().forEach(x => x.cancel()); }
  }
  function showSheetPane() {
    W.sel = null; W.fx = []; paintFx(); lightChips(null);
    renderStrip(); renderSheetPane();
    showPane("sheet", "back");
  }
  function sortedPieces() { return W.pieces.filter(x => !x.gone).slice().sort((a, b) => (a.rid || "~").localeCompare(b.rid || "~") || (a.sku || "").localeCompare(b.sku || "") || a.copy - b.copy); }
  function step(d) {
    const list = sortedPieces(); if (!list.length) return;
    const i = list.indexOf(W.sel); const j = i < 0 ? 0 : (i + d + list.length) % list.length;
    selectPiece(list[j], { from: d < 0 ? "prev" : "next" });
  }
  function selectPiece(x, opts = {}) {
    const same = W.sel === x && W.view === "piece";
    W.sel = x; W.hover = null; tip(null);
    lightChips(x.rid);
    // (opened on it: it rings once the sheet has landed, its picture drawn now that its design is known)
    if (opts.land) { paintFx(); afterCue(() => { if (W.sel === x && W.dlg.open && W.rang !== keyOf(x)) { W.rang = keyOf(x); land(x); } }); } else pulse(x);
    if (same && x.c) { const th = W.el.detail.querySelector("canvas.swThumb"), mm = W.el.detail.querySelector("[data-r2=mm]"); if (th && th._bare) drawThumb(th, x); if (mm) mm.textContent = `${copyText(x)}${mmOf(x)}`; }
    if (!same) renderPiece(x, opts);
    if (W.view !== "piece") showPane("piece", "forward");
    else if (!same && (opts.from === "prev" || opts.from === "next")) animate(W.el.detail, [{ opacity: 0, transform: `translateX(${opts.from === "prev" ? -16 : 16}px)` }, { opacity: 1, transform: "none" }], 220);
    else if (!same) animate(W.el.detail, [{ opacity: .3 }, { opacity: 1 }], 200);
  }
  function rowOf(x) {
    const key = x.rid && x.tx ? `${x.rid}_${x.tx}` : null;
    const row = key && window.Orders && (Orders.listRows ? Orders.listRows() : Orders.rows()).find(r => r.key === key);   // (CUSTOMORDERS: a custom piece's line is shown as an order's)
    if (row) return row;
    if (!x.rid) return null;
    return { key: key || x.rid, order: { receiptId: x.rid }, line: { transactionId: x.tx || "", sku: x.sku }, spec: { designSku: x.sku }, poolIds: x.poolId ? [x.poolId] : [], state: "written", problems: [] };
  }
  function renderPiece(x) {
    if(window.Seal?.defer("sheet-piece",()=>renderPiece(x)))return;
    const E = W.el, list = sortedPieces(), row = rowOf(x);
    E.pos.textContent = `Charm ${list.indexOf(x) + 1} of ${list.length}`;
    const o = row && row.order || {}, sp = row && row.spec || {};
    const placed = o.createTs ? new Date(+o.createTs * 1000).toLocaleDateString(undefined, { month: "short", day: "numeric" }) : "";
    const buyer = (o.buyer && o.buyer.name) || o.buyerName || o.name || "";
    let ship = ""; try { const t = row && row.order.shipBy && window.Orders?.shipTxt?.(row); ship = t && t !== "\u2014" ? "ship by " + t : ""; } catch (_) {}
    const said = String(o.buyerMessage || "").trim();
    const words = (sp.personalization || []).filter(Boolean).join(" / ");
    const mm = mmOf(x);
    E.detail.innerHTML = `
      <header class="swOrderHead"><span class="fLabel">Order</span><div class="swOrdTop"><span class="rid">${esc((x.rid && window.CharmNestOrders && CharmNestOrders.orderShown ? CharmNestOrders.orderShown(x.rid, x.name) : x.rid) || "No order")}</span>${x.rid && canView() ? `<button type="button" class="btn ghost xs swOpenOrd" data-r2="openOrd" title="Open order ${esc(x.rid)} in the order view">Open order${ICON.expand}</button>` : ""}</div><span class="who">${esc([buyer, placed ? "ordered " + placed : "", shippedOn(x) ? "shipped " + (dayOf(shippedOn(x).at) || "") : ship].filter(Boolean).join(" · ")) || "&nbsp;"}</span>${said ? `<div class="swSaid" title="From the buyer">${esc(said)}</div>` : ""}</header>
      <div class="swPiece"><span class="swThumbBox" data-zp aria-label="Charm drawing"><canvas class="swThumb" width="184" height="184"></canvas></span><div class="facts"><b>${esc(x.sku || x.name)}</b><span data-r2="mm">${copyText(x)}${mm}</span><span>${esc(labelOf(W.rec.metal))}${sp.size ? " · size " + esc(sp.size) : ""}</span>${words ? `<em title="${esc(words)}">${esc(words)}</em>` : ""}</div></div>
      <section class="swSection" data-r2="eng"></section>
      <section class="swSection"><span class="fLabel" data-r2="trailHead">This order</span><div class="swPairNote" data-r2="pairNote" role="status" hidden></div><ul class="swTrail" data-r2="trail"></ul></section>
      <section class="swSection" data-r2="off"></section>
      <section class="swSection" data-r2="msgs"><span class="fLabel">Messages</span></section>`;
    const ob = E.detail.querySelector("[data-r2=openOrd]"); if (ob) ob.onclick = () => toOrder(x, ob);
    drawThumb(E.detail.querySelector(".swThumb"), x);
    // (the charm's drawing zooms and pans where it lies, as the order window's pictures do: charm-nest-zoompan.js; drawn again larger when the zoom settles)
    const Z = window.CNZoomPan, tb = E.detail.querySelector(".swThumbBox");
    if (Z && tb) tryDo(() => Z.attach(tb, { id: "sw:thumb", key: (x.rid || "") + "|" + (x.poolId || x.id || x.key || x.name || ""), label: "Charm drawing", maxPx: 1472,
      hires: x.c ? ({ px }) => { const size = Math.min(1472, Math.max(368, Math.ceil(px / 184) * 184)), c3 = document.createElement("canvas"); c3.width = c3.height = size; drawThumb(c3, x); return { el: c3, px: size }; } : undefined }));
    renderEng(x);
    renderTrail(x);
    renderOffBtn(x);
    renderMsgs(x, row);
    E.pieceScroll.scrollTop = 0;
  }
  /** (INPLACE SHRINK, Paul 9 Nov 2026) The size a replaced piece was shrunk to so it went back into its old spot (0.90 to 0.99, the record's charm.manual { fit: "inplace", size }), else 0. */
  function inPlaceFitOf(c) { const m = c && c.manual, v = c && c.inPlaceFit ? +c.inPlaceFit : m && m.fit === "inplace" && !c.frozen ? +m.size : 0; return v >= 0.9 - 1e-9 && v < 1 ? v : 0; }
  // (INPLACE SHRINK: a piece shrunk to go back into its old spot says the size it is cut at, "94% · 16.9 × 12.0 mm")
  const mmOf = x => { const f = x.fit || 0, k = f || 1, pre = f ? `${Math.round(f * 100)}% · ` : ""; return pre + (x.c ? `${fmt.mm(x.c.widthPt * k).replace(" mm", "")} × ${fmt.mm(x.c.heightPt * k)}` : `${fmt.mm(x.p.wPt).replace(" mm", "")} × ${fmt.mm(x.p.hPt)}`); };
  /* WINDOWENG (Paul, 28 Nov 2026: the whole window shows exactly what the downloaded .ai holds): the panel's picture of a piece is drawn as the plate draws it: the charm with its FRONT words,
     and beside it its BACK, turned over as the plate's back shows it, when the plate's back draws anything of it (its words, the Charm Editor's parts); every face's words only from the saved
     record the download composes (engGeoOf / savedRecOf). It no longer lays CharmNestMadeThumb's picture "as made" over it (THUMBSYNC): that picture is drawn from Engrave's jobs, words still
     to approve among them (Design & Engrave shows them there, for approval). A piece of no order (a design's list) is drawn as before, the charm alone. */
  function drawThumb(cv, x) {
    const ctx = cv.getContext("2d"); ctx.fillStyle = "#fff"; ctx.fillRect(0, 0, cv.width, cv.height);
    const c = x.c; cv._bare = !c; if (!c) { if (x.thumb) { const im = new Image(); im.crossOrigin = "anonymous"; im.onload = () => { if (!cv._bare) return; const s = Math.min(cv.width / im.width, cv.height / im.height) * .86; ctx.drawImage(im, (cv.width - im.width * s) / 2, (cv.height - im.height * s) / 2, im.width * s, im.height * s); }; im.src = cors(x.thumb); } return; }
    const backs = x.poolId ? thumbBacks() : null, fw = backs && hasFrontFace(x) ? engGeoOf(x, backs, "front") : null, bw = backs ? engGeoOf(x, backs) : null, two = !!(bw || (backs && backArtOf(x).length));
    cv._weSig = backs ? thumbSig(x, backs) : undefined;
    const tw = two ? cv.width / 2 : cv.width, k = Math.min(tw / c.widthPt, cv.height / c.heightPt) * .82, cx = c.centerPt[0], cy = c.centerPt[1];
    const t = (px, py) => [(px - cx) * k, (cy - py) * k];
    const body = holes => { ctx.beginPath(); CharmNestPDF.pathToCanvas(ctx, c.outline, t); if (holes) for (const m of cutLinesOf(c)) CharmNestPDF.pathToCanvas(ctx, m, t); };
    ctx.save(); ctx.translate(tw / 2, cv.height / 2);
    ctx.fillStyle = "rgba(200,162,78,.12)"; body(true); ctx.fill("evenodd");
    CharmNestPDF.drawCharm(ctx, c, t, k);
    if (fw) tryDo(() => CharmNestBacks.drawEngrave(ctx, fw, t, { fill: backInk() }));   // (the front's saved words, as the plate's front draws them)
    ctx.restore();
    if (!two) return;
    ctx.save(); ctx.translate(tw * 1.5, cv.height / 2); ctx.scale(-1, 1);   // (the back as the plate's back draws it: turned over, its outline, the editor's parts, its saved words)
    ctx.fillStyle = "rgba(200,162,78,.12)"; body(true); ctx.fill("evenodd"); ctx.strokeStyle = "rgba(60,54,46,.5)"; ctx.lineWidth = Math.max(1, cv.width / 184); body(false); ctx.stroke();
    tryDo(() => drawBackArt(ctx, x, t, k, backInk()));
    if (bw) tryDo(() => CharmNestBacks.drawEngrave(ctx, bw, t, { fill: backInk() }));
    ctx.restore();
  }
  /** WINDOWENG: the saved records the panel's picture reads (the window's own, as the plate reads them), whether the plate's front draws a front for the piece, and what the picture was drawn from (the
      engraving poll draws it again when a record is saved, withdrawn or its font lands). */
  const thumbBacks = () => backsOf(W.rec || { id: W.id }, W.live || (W.rec ? null : liveOf(W.id)), W.backsList);
  const hasFrontFace = x => !!(x.eng && x.eng.faces && x.eng.faces.front);
  const thumbSig = (x, backs) => [hasFrontFace(x) ? 1 : 0].concat(["front", "back"].map(f => { const r = savedRecOf(x, backs, f); return r ? [+r.approvedAt || 0, backFontId(r), !!backFont(r.weight, r)].join(":") : "-"; })).join("|");
  /** MSSTALE: what a monogram piece's panel says (its seals and its status), as one text: a monogram has no job, so engOf cannot tell the poll that its approval changed (another computer approved it while this window was open). "" for any other piece. */
  function monoSigOf(x) {
    const M = window.CNMonogramSeals; if (!M) return "";
    const mp = tryDo(() => M.pieceFor(rowOf(x), x.poolId || x.id)); if (!mp) return "";
    const st = tryDo(() => M.status(mp.row, mp.slot));
    return JSON.stringify([M.signature(M.list(mp.row, mp.slot)), st ? [st.state, st.label, !!st.approved, st.letters || ""] : null]);
  }
  function renderEng(x, flash) {
    if(window.Seal?.defer('sheet-engrave',()=>renderEng(x,flash)))return;
    const host = W.el.detail.querySelector("[data-r2=eng]"); if (!host) return;
    x.eng = engOf(x); if (x.eng.faces) x._face = shownFace(x);
    // (MONOSEAL2, Paul 17 Oct 2026: a MONOGRAM piece has no job, so this card used to say "No back engraving" for it; it gets the monogram's panel in the same visual language: the letters, "Approved by X" and its seal(s), or "Monogram waits for approval in Engraving", and a View in Engraving button
    //  (EngraveLink.openMonogram). Every other piece keeps the engraving card below, untouched.)
    const mp = window.CNMonogramSeals ? tryDo(() => CNMonogramSeals.pieceFor(rowOf(x), x.poolId || x.id)) : null;
    if (mp) { x._monoSig = monoSigOf(x); host.innerHTML = CNMonogramSeals.panel(mp); CNMonogramSeals.wire(host, { open: b => goMonogram(x, mp, b) }); if (flash) host.querySelector('.swEng')?.classList.add('flash'); return; }
    // (CUSTOMPOOL, Paul 28 Oct 2026: a custom charm read "The words need a decision · Nothing read yet" and its Fix in Engraving spun for good: a design sent from the Charm Editor has no words to
    //  read; what is engraved on it is its design, kept exactly as made. Its card says so, and opens the design itself in the Charm Editor, where it is changed)
    if (x.custom) { renderCustomEng(x, host); if (flash) host.querySelector('.swEng')?.classList.add('flash'); return; }
    const e = shownEng(x);
    // (the discs of a counted order, one at a time: the Engrave tab's own switch, charm-nest-piece-switch.js; a press selects that disc's charm, here or on the sheet it is on.
    //  A piece engraved on both faces also has its Front | Back: the same switch, the face shown is the one the card is about)
    const cyc = cycleFor(x, e), shown = cyc ? Object.assign({}, e, { cycle: cyc }) : e;
    host.innerHTML = CNEngravingSeals.panel(shown);
    CNEngravingSeals.wirePanel(host,shown,{approve:(b,again)=>approveHere(x,b,again),open:b=>goEngrave(x,b),stale:()=>renderEng(x),pick:k=>pickDisc(x,cyc,k),imageUrl:url=>/^https?:/.test(url)?cors(url):url,zoom:{id:'sw:eng',key:(x.rid||'')+'|'+(x.poolId||x.id||x.key||'')}});
    if (flash) host.querySelector('.swEng')?.classList.add('flash');
  }

  // (CEBTN, Paul 28 Oct 2026: every way into the Charm Editor is the same button: charm-nest-activity.css .cnCeBtn, the pen nib and its words)
  const CE_NIB = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 3.5 6 12l2.8 6.5h6.4L18 12Z"/><path d="M12 3.5V11"/><circle cx="12" cy="12.6" r="1.5"/><path d="M8.8 21h6.4"/></svg>';
  function renderCustomEng(x, host) {
    const f = x.custom, size = f.widthMm != null && f.heightMm != null ? `${(+f.widthMm).toFixed(1)} × ${(+f.heightMm).toFixed(1)} mm` : "";
    const can = !!(window.CharmNestCeLibrary && typeof CharmNestCeLibrary.openDesign === "function");
    host.innerHTML = `<span class="fLabel">Engraving</span><div class="swEng egCard" data-state="custom"><div class="top egTop"><span class="egPill" data-s="approved"><i aria-hidden="true"></i>Custom design</span></div>`
      + `<div class="egWhy"><b>Engraved exactly as designed</b><span class="by egSub"><span>Design ${esc(f.designId)} · version ${f.version}${size ? " · " + size : ""}${f.by ? " · sent by " + esc(f.by) : ""}. Nothing to confirm: change it in the Charm Editor and send it again.</span></span></div>`
      + (can ? `<div class="acts"><button type="button" class="btn cnCeBtn swCeBtn" data-e="design">${CE_NIB}<span>Open in Charm Editor</span></button></div>` : "") + `</div>`;
    const b = host.querySelector("[data-e=design]");
    if (b) b.onclick = () => {
      if (b.disabled) return;
      const was = b.innerHTML; b.disabled = true; b.setAttribute("aria-busy", "true"); b.innerHTML = `<span class="spin"></span>Opening the Charm Editor…`;
      const back = () => { if (b.isConnected) { b.disabled = false; b.removeAttribute("aria-busy"); b.innerHTML = was; } };
      close().then(() => (window.CharmEditorHub ? CharmEditorHub.open({ design: f.designId, version: f.version || undefined }) : CharmNestCeLibrary.openDesign(f.designId, f.version || undefined))).then(back, e => { back(); toast(`The design did not open: ${(e && e.message) || e}`, "bad", 7000); });
    };
  }
  /** The switch the card shows for a piece: the discs of a counted order (the order window's own cycle) and, for a piece engraved on both faces, its Front | Back. A piece with no front gets
      exactly the cycle it always had (discs only, nothing for any other piece). */
  function cycleFor(x, e) {
    const OE = window.OrderEngraving, base = e.job && OE && OE.cycleOf ? tryDo(() => OE.cycleOf(rowOf(x), e.job.key)) : null;
    if (!x.eng || !x.eng.faces) return base;
    if (base && base.pieces.some(p => faceOfJob(p.job) === "front")) return base;   // (the order window's switch already tells the faces)
    return facesCycle(x, e);
  }
  /** The pieces and faces of a piece engraved on both faces as CharmNestPieceSwitch tells them (one entry per job): all the discs of a counted order, else this piece's own Front and Back. A
      face that has a saved record and no job here (a sheet read from the Library) is told from the record. */
  function facesCycle(x, e) {
    const E = window.Engrave, PS = window.CharmNestPieceSwitch, F = FACES(); if (!PS || !PS.list) return null;
    const all = E && E.jobsOf ? (tryDo(() => E.jobsOf(rowOf(x)), []) || []).filter(j => j && !j.editingBack) : [];
    const discs = all.length > 1 && all.every(j => countedSlot(j.slot)) && all.some(j => (j.copies || []).includes(x.poolId));
    const own = jobsOfPiece(x).list, jobs = discs ? all : own, key = (e.job && e.job.key) || recKeyOf(x.poolId, e.face || "back");
    if (discs || (own.length === x.eng.units.length && own.length > 1)) {
      const pieces = PS.list(jobs, { of: F && F.pieceCount ? F.pieceCount(jobs) : jobs.length, isWorking: j => !!(E && E.isWorking && tryDo(() => E.isWorking(j), false)) });
      return pieces.some(p => p.key === key) ? { pieces, key } : null;
    }
    const n = x.eng.units.length;
    if (n < 2) return null;
    const pieces = x.eng.units.map(u => ({ key: (u.job && u.job.key) || recKeyOf(x.poolId, u.face), job: u.job || { key: recKeyOf(x.poolId, u.face), face: u.face, copies: [x.poolId], state: u.kind, lines: [] }, record: null,
      slot: "", kind: "piece", n: 0, label: "", name: "", tag: "", words: String(u.text || "").replace(/\n/g, " / "), font: { name: "", asked: "" }, stage: u.label || "", state: u.job ? u.job.state : u.kind, busy: false,
      face: u.face, faceLabel: u.face === "front" ? "Front" : "Back", pieceKey: x.poolId, faces: n }));
    return { pieces, key };
  }

  /** A press on a disc of the switch, or Back / Next: that disc's charm, on this sheet (selectPiece) or on the other sheet it is on (switchSheet, as its row of "This order" does). A press on the
      other FACE of the piece shown is the same charm: its card is drawn again for that face. */
  function pickDisc(x, cyc, key) {
    const p = cyc && cyc.pieces.find(q => q.key === key); if (!p) return;
    if (p.face && x.eng && x.eng.faces && (p.job.copies || []).includes(x.poolId)) { x._face = p.face; renderEng(x); return; }
    const pid = (p.job.copies || [])[0] || "", here = pid && W.byPool.get(pid);
    if (here && !here.gone) { if (p.face) here._face = p.face; selectPiece(here, { from: "disc" }); return; }
    const it = x.rid ? trailItems(x, x.rid).find(q => q.poolId === pid) : null;
    if (it && it.sheetId && it.sheetId !== W.id) { switchSheet(it.sheetId, { select: pid, from: "trail" }); return; }
    toast(`${p.name} is not on a sheet yet: its engraving is in the Design & Engrave tab`, "", 5000);
  }
  async function approveHere(x, b, again) {
    // (the face the card shows is the one approved: a piece engraved on both faces has two cards, one for each)
    const e0 = x.eng, e1 = e0 && e0.faces ? e0.faces[x._face] || e0.faces.back || e0.faces.front : e0, job = e1 && e1.job; if (!job) return;
    if (again) { let why = again(); if (typeof why !== 'string') why = await why; if (why) throw new Error(why); }   // (DEADPRESS2: words being placed again are waited for; what cannot be approved is said under the button)
    else if (job.state !== 'review') { renderEng(x); return; }   // (a card that is out of date approves nothing: only a placement waiting for approval is approved)
    // (no name yet: the name bar asks; once given, the same button is pressed again through the card's own handler, so the spinner, the plain failure line and
    //  the out-of-date guard are the card's, as for a press with the name known; a card drawn again meanwhile is not pressed for the person)
    const who = needName(() => { if (b.isConnected && !b.disabled) b.click(); }); if (!who) return;
    CNEngravingSeals.instantLabel(b);   // (INSTANTAPPROVE: "Approved ✓" at the press; taken back below when it did not go through)
    try {
      const run = (Engrave.approveTaken || Engrave.approve)(job, who, b); CNEngravingSeals.instantLabel(b);
      await run;
      if (!["approved", "written"].includes(job.state) && !CNEngravingSeals.taken(job)) { if (W.sel === x) { if (b.isConnected) { b.disabled = false; b.textContent = "Approve engraving"; } renderEng(x); } return; }
      if (W.sel !== x) { x.eng = engOf(x); renderStrip(); renderOrders(); paintFx(); return; }
      renderEng(x, true); renderStrip(); renderOrders(); paintFx();
      if (window.RunCtl) RunCtl.poke();
    } catch (e) { toast("Not approved: " + e.message, "bad", 6000); b.disabled = false; }
    finally { b.removeAttribute('aria-busy'); if (b.isConnected && (["approved", "written"].includes(job.state) || CNEngravingSeals.taken(job))) { b.disabled = true; b.textContent = 'Approved ✓'; } }   // (a press that did not go through is given back by the card as it was: it never says Approved)
  }

  /* ── the order's pieces, here and elsewhere ── */
  /** The pieces of x's order, each with where it is: from OrderPieces (the sheets' own records first); the set record and the pool rows
   *  only where this page has no OrderPieces. A charm this sheet's own record places is always on this sheet. */
  function trailItems(x, rid) {
    const mine = (W.orders.get(rid) || []).filter(y => !y.gone), ops = orderPieces(rid);
    const sortOf = list => list.sort((a, b) => (a.sheetId === W.id ? 0 : 1) - (b.sheetId === W.id ? 0 : 1) || String(a.sku).localeCompare(String(b.sku)) || (a.copy || 0) - (b.copy || 0));
    if (ops) {
      const op = window.OrderPieces; if (op.load && !W.opAsked.has(rid)) { W.opAsked.add(rid); tryDo(() => op.load(rid)); }
      const used = new Set(), list = [];
      for (const p of ops) {
        if (p.gone) continue;
        const onHere = p.nested && p.sheetId === W.id;
        let y = p.poolId ? W.byPool.get(p.poolId) || null : null;
        if (!y && onHere) y = mine.find(z => !used.has(z) && z.sku === p.sku && (z.copy || 1) === p.copy) || null;
        if (y) used.add(y);
        list.push({ poolId: p.poolId, side: p.side === "L" || p.side === "R" ? p.side : null, setId: p.nested ? p.setId || null : null, piece: onHere ? y : null, sku: p.sku, label: p.label === "Piece" ? "" : p.label, copy: p.copy, qty: p.qty, here: onHere, sheetId: p.nested ? p.sheetId : null,
          metal: onHere ? W.rec.metal : METAL_OF_CODE[(/^(\S+)\s/.exec(p.sheetLabel || "") || [])[1]] || p.metal, n: onHere ? sheetNoOf(W.rec) : p.sheetNo,
          state: p.nested ? "" : p.hand ? "hand" : p.loading ? "loading" : p.unsure ? "unsure" : "none", reason: p.reason || "", hand: p.nested ? null : p.hand || null, lineKey: p.lineKey || "" });
      }
      for (const y of mine) if (!used.has(y)) list.push({ poolId: y.poolId, piece: y, sku: y.sku, copy: y.copy, qty: y.qty, here: true, sheetId: W.id, metal: W.rec.metal, n: sheetNoOf(W.rec), state: "" });
      return sortOf(list);
    }
    const items = new Map();
    const add = (poolId, v) => { const k = poolId || v.key; items.set(k, Object.assign(items.get(k) || {}, v)); };
    for (const y of mine) add(y.poolId || y.id, { poolId: y.poolId, piece: y, sku: y.sku, copy: y.copy, qty: y.qty, sheetId: W.id, metal: W.rec.metal, n: sheetNoOf(W.rec) });
    if (W.set?.orders?.[rid]) for (const l of linesOf(W.set.orders[rid])) for (const c of l.copies || []) if (!items.has(c.poolId)) { const s = W.setSheets.find(z => z.id === c.sheetId); add(c.poolId, { poolId: c.poolId, sku: l.sku, copy: c.copy, sheetId: c.sheetId, metal: s?.metal, n: s?.n, name: c.sheet }); }
    for (const p of W.pools.get(rid) || []) {
      if (["abandoned", "superseded"].includes(p.state)) continue;
      const cur = items.get(p.poolId); if (cur && cur.sheetId) { if (!cur.qty) cur.qty = p.quantity; continue; }
      const s = p.sheetId && (W.setSheets.find(z => z.id === p.sheetId) || { metal: p.material, n: +((/_Sheet-(\d+)/.exec(p.sheetName || "") || [])[1]) || "?" });
      add(p.poolId, { poolId: p.poolId, sku: p.sku, copy: p.copy, qty: p.quantity, sheetId: p.sheetId || null, metal: s ? s.metal : p.material, n: s ? s.n : null, name: p.sheetName || "", state: p.state });
    }
    // a piece the pool has not put on a sheet yet may already sit on one this sorter holds
    for (const it of items.values()) if (!it.sheetId && it.poolId && window.Pool) { const sh = Pool.sheetOf(it.poolId); if (sh && sh.sheetId) Object.assign(it, { sheetId: sh.sheetId, metal: sh.metal, n: sh.sheetIndex || sh.page || 1 }); }
    return sortOf([...items.values()].map(it => Object.assign(it, { here: it.sheetId === W.id, state: it.sheetId ? "" : "none" })));
  }
  /** A piece completed by hand, in its row: the one small seal of the press that completed it, and "+N" for the others it holds (Seal.compact: the
   *  very component of the order window's one-line bar). Nothing recorded of it: no seal. */
  const handSeal = it => { try { return window.Seal && Seal.compact ? Seal.compact(it.hand, { lineKey: it.lineKey }) : ""; } catch (e) { console.warn("sheet window: seal", e); return ""; } };
  function renderTrail(x) {
    const host = W.el.detail.querySelector("[data-r2=trail]"), headN = W.el.detail.querySelector("[data-r2=trailHead]"); if (!host) return;
    const rid = x.rid; if (!rid) { host.innerHTML = `<li class="off"><span class="n"></span><span class="sku">Not part of an order</span></li>`; return; }
    const list = trailItems(x, rid);
    // (a piece of this sheet that is several charms, the moon and the star cut as one piece, counts its charms too: "This order · 1 piece · 2 charms", Paul 18 Oct 2026)
    const nOf = it => it.piece && !it.side ? charmsIn(it.piece) : 1, charms = list.reduce((n, it) => n + nOf(it), 0);
    headN.textContent = `This order · ${list.length} piece${list.length === 1 ? "" : "s"}${charms > list.length ? ` · ${charms} charms` : ""}`;
    // (a pair or group with a piece on another sheet, or on none: said once, plainly, above the list: "Right piece is on RG Sheet 2, in the same set.")
    const pnHost = W.el.detail.querySelector("[data-r2=pairNote]"), pn = pairNote(x);
    if (pnHost) {
      pnHost.hidden = !pn;
      pnHost.innerHTML = pn ? pn.lines.map(l => `<span>${esc(l.charAt(0).toUpperCase() + l.slice(1))}.</span>`).join("") + pn.sheets.filter(q => q.id !== W.id).map(q => `<button type="button" class="btn ghost xs" data-open-sheet="${esc(q.id)}" data-pool="${esc(q.key)}" title="Open ${esc(q.label)} and select that piece">Open ${esc(q.label)}${ICON.go}</button>`).join("") : "";
      pnHost.querySelectorAll("[data-open-sheet]").forEach(b => b.onclick = () => { b.disabled = true; b.innerHTML = `<span class="owSpin" style="width:11px;height:11px;flex-basis:11px"></span>opening…`; switchSheet(b.dataset.openSheet, { select: b.dataset.pool, from: "trail" }); });
    }
    host.innerHTML = list.map((it, i) => {
      const here = it.here, cur = it.piece === x;
      const nC = nOf(it), where = here ? `<span class="where" style="--c:${colorOf(W.rec.metal)}"><i></i>${cur ? (nC > 1 ? "these charms" : "this charm") : "on this sheet"}</span>`
        : it.sheetId ? `<span class="where" style="--c:${colorOf(it.metal)}"><i></i>${esc(CODE[it.metal] || "")} Sheet ${esc(it.n || "?")}${ICON.go}</span>`
        : it.state === "hand" ? `<span class="where"><i style="background:var(--ink25)"></i><span title="${esc((it.reason || "It was completed by hand and needs no sheet").charAt(0).toUpperCase() + (it.reason || "It was completed by hand and needs no sheet").slice(1))}">completed by hand</span>${handSeal(it)}</span>`
        : it.state === "loading" ? `<span class="where"><i style="background:var(--ink25)"></i>reading its sheet…</span>`
        : it.state === "unsure" ? `<span class="where" title="${esc(it.reason || "")}"><i style="background:var(--ink25)"></i>sheet not read just now</span>`
        : `<span class="where"${it.reason ? ` title="${esc(it.reason.charAt(0).toUpperCase() + it.reason.slice(1))}"` : ""}><i style="background:var(--ink25)"></i>not on a sheet yet</span>`;
      return `<li data-i="${i}" class="${cur ? "cur" : !it.sheetId && !here ? "off" : ""}"><span class="n">${i + 1}</span><span class="sku">${esc(it.sku || it.label || "No SKU")}${it.side ? `<small class="side">${sideWord(it.side)}</small>` : it.qty > 1 ? `<small>copy ${it.copy} of ${it.qty}</small>` : ""}${nC > 1 ? `<small>${charmsWord(nC)}</small>` : ""}</span>${where}</li>`;
    }).join("");
    host.querySelectorAll("li[data-i]").forEach(li => {
      const it = list[+li.dataset.i];
      li.onmouseenter = () => { if (it.piece && it.piece !== x) { W.hover = it.piece; paintFx(); } };
      li.onmouseleave = () => { if (W.hover) { W.hover = null; paintFx(); } };
      li.onclick = () => {
        if (it.piece && it.piece !== x) return selectPiece(it.piece, { from: "trail" });
        if (!it.piece && it.sheetId && it.sheetId !== W.id) {
          li.querySelector(".where").innerHTML = `<span class="owSpin" style="width:11px;height:11px;flex-basis:11px"></span>opening…`;
          switchSheet(it.sheetId, { select: it.poolId, from: "trail" });
        }
      };
    });
    // the rest of the order, wherever it is: the pool knows every piece (read once per order while the window is open)
    if (!W.pools.has(rid) && W.trailFor !== rid) {
      W.trailFor = rid;
      api("charmNestLibrary", { op: "poolList", orderId: rid }, { quiet: true }).then(r => {
        W.pools.set(rid, r.pools || []); if (W.pools.size > 40) W.pools.delete(W.pools.keys().next().value);
        if (W.sel === x && W.dlg.open) { renderTrail(x); lightChips(rid); }
      }).catch(e => console.warn("sheet window: order pieces", e)).finally(() => { if (W.trailFor === rid) W.trailFor = null; });
    }
  }

  /* ── messages: the order's Customer and Team panes (the Engrave card's own, kept per line) ── */
  let msgTab = (() => { try { return localStorage.getItem("cn.card.tab") === "team" ? "team" : "customer"; } catch (_) { return "customer"; } })();
  function renderMsgs(x, row) {
    const sec = W.el.detail.querySelector("[data-r2=msgs]"); if (!sec) return;
    if (!row) { sec.innerHTML = `<span class="fLabel">Messages</span><div class="swEng" data-state="none"><div class="top"><b>No order, so no messages</b></div></div>`; return; }
    let cust = null, team = null;
    // (CUSTOMORDERS: a custom piece of no order has no customer on Etsy; its team thread is kept as any order's)
    if (!(row.custom && row.order && row.order.orderless)) try { cust = window.CustomerMail?.cardPane?.({ key: row.key, row }) || null; } catch (e) { console.warn("sheet window: customer", e); }
    try { team = window.TeamCard?.pane(row) || null; } catch (e) { console.warn("sheet window: team", e); }
    if (!cust && !team) { sec.remove(); return; }
    const box = h("div", "swMsgs"), tabs = h("div", "owTabs");
    tabs.setAttribute("role", "tablist");
    const tab = (id, b, sub) => `<button type="button" role="tab" data-ow-tab="${id}"><b>${b}</b><span>${sub}</span><i class="owDot" hidden></i></button>`;
    tabs.innerHTML = (team ? tab("team", "Team", "internal") : "") + (cust ? tab("customer", "Customer", "on Etsy") : "");
    box.append(tabs, ...[team, cust].filter(Boolean)); sec.appendChild(box);
    const rid = String(row.order.receiptId);
    const show = (id, chosen) => {
      if (!team) id = "customer"; else if (!cust) id = "team";
      if (chosen) { msgTab = id; try { localStorage.setItem("cn.card.tab", id); } catch (_) {} }
      tabs.querySelectorAll("[data-ow-tab]").forEach(b => b.setAttribute("aria-selected", b.dataset.owTab === id ? "true" : "false"));
      if (team) team.hidden = id !== "team"; if (cust) cust.hidden = id !== "customer";
      const td = tabs.querySelector('[data-ow-tab="team"] .owDot'); if (td) td.hidden = id === "team" || !TeamCard.isNew(row);
      const cd = tabs.querySelector('[data-ow-tab="customer"] .owDot'), cb = cd && window.CustomerMail?.tabNews?.(rid); if (cd) cd.hidden = id === "customer" || !(cb && (cb.unread || cb.bad));
      if (id === "team") TeamCard.shownNow(row.key); else if (chosen) { try { window.CustomerMail?.cardPane?.({ key: row.key, row }); } catch (_) {} }
    };
    tabs.addEventListener("click", e => { const b = e.target.closest("[data-ow-tab]"); if (b) show(b.dataset.owTab, true); });
    show(msgTab, false);
  }

  /* ── the order view, in this window's place (Paul, 28 Sep 23:38: "There should be a button that allows me to open that
     orders detailed view pop-up and there needs to be a beautiful and seamless animation that transitions from one to
     the other"). Never one window over another: the order panel grows into the order view (OrderWin grows out of it)
     while the plate and the header fall back towards it and fade underneath, in one motion. The window stays open out
     of sight, so nothing in it is lost: a fill running, a name half typed, a Hold or Cancel being chosen, the charm, its
     side, the scroll. When the order view goes back it shrinks into the panel as the window comes up again, as it was.
     Only opacity and transform move here (the order view's own flight is its clip); the panel itself never moves, so
     the order view goes back into exactly where it grew from. ── */
  // (GROW and GROW_MS: the window's own opening, which the order view's grow shares)
  const canView = () => !!(window.OrderWin && typeof OrderWin.openOrder === "function");
  function toOrder(x, btn) {
    const d = W.dlg, E = W.el;
    if (!x || !x.rid || !canView() || !d || !d.open || W.away || W.leaving || W.folding || W.flying || (W.flip && !W.flip.landed)) return;
    const row = rowOf(x);
    // (the plate is still while the view flies: its rings and pulses end here, and its hover name goes)
    cancelAnimationFrame(W.raf); W.raf = 0; W.fx = []; W.hover = null; tip(null); paintFx();
    const A = W.away = { x, sel: W.sel, btn, scroll: E.pieceScroll.scrollTop, anims: [], focus: d.contains(document.activeElement) ? document.activeElement : null };
    // (the order view gives the keyboard back, when it closes, to what had it: the window itself, so nothing scrolls, and
    // this window puts it back where it was once it is in place)
    const box = d.querySelector(".swBox"); if (A.focus && box) tryDo(() => box.focus({ preventScroll: true }));
    try {
      const p = OrderWin.openOrder(x.rid, { from: E.side, view: "info", row: row && row.key ? row : undefined, sheetId: W.id, poolId: x.poolId || undefined, back: how => comeBack(A, how) });
      if (p && p.catch) p.catch(e => console.warn("sheet window: order view", e));
    } catch (e) { W.away = null; toast(`Order ${x.rid} did not open: ${e.message}`, "bad", 6000); return; }
    if (!OrderWin.isOpen()) { if (W.away === A) W.away = null; return; }
    d.classList.add("swAway");
    // (the messages here are the same threads the order view reads as it opens: while this window is out of sight what
    // they draw is not rendered, at their own size, so nothing is laid out under the flight)
    const msgs = E.detail.querySelector("[data-r2=msgs]");
    if (msgs) { const r = msgs.getBoundingClientRect(); msgs.style.containIntrinsicSize = `${r.width}px ${r.height}px`; msgs.style.contentVisibility = "hidden"; A.msgs = msgs; }
    // (once the view covers it all, the window is out of sight: nothing of it is drawn under the view)
    const gone = () => { if (W.away === A) d.classList.add("swHidden"); };
    if (still()) { setTimeout(gone, 140); return; }
    // the plate and the header fall back towards the panel's middle and fade as the view grows over them (its 650 ms,
    // its curve); the panel it grows out of stays where it is, under it
    const sr = E.side.getBoundingClientRect(), cx = sr.left + sr.width / 2, cy = sr.top + sr.height / 2, parts = [E.stage, E.headBar];
    for (const n of parts) {
      const r = n.getBoundingClientRect(); n.style.transformOrigin = `${cx - r.left}px ${cy - r.top}px`; n.style.willChange = "transform, opacity";
      A.anims.push(n.animate([{ transform: "none", opacity: 1 }, { transform: "scale(.94)", opacity: 0 }], { duration: GROW_MS, easing: GROW, fill: "forwards" }));
    }
    Promise.race([Promise.all(A.anims.map(a => a.finished.catch(() => {}))), new Promise(r => setTimeout(r, GROW_MS + 400))]).then(() => { if (W.away !== A) return; for (const n of parts) n.style.willChange = ""; gone(); });
  }
  /** The order view going back (how.ms: its flight, 0 when it closed at once): the window comes up from where it is,
   *  in step with it, as it was. */
  function comeBack(A, how) {
    if (W.away !== A) return;
    W.away = null;
    const d = W.dlg, E = W.el, ms0 = Math.max(0, +(how && how.ms) || 0), ms = still() ? 0 : ms0, parts = [E.stage, E.headBar];
    if (!d || !d.open) return;
    const C = W.coming = {};
    // (from wherever it is: out of sight, or still going when the view was sent back mid-flight; the view covers the
    // whole window as it starts back)
    const t0 = parts.map(n => { const cs = getComputedStyle(n); return { transform: cs.transform, opacity: cs.opacity }; });
    for (const a of A.anims.splice(0)) a.cancel();
    d.classList.remove("swAway", "swHidden");
    if (A.msgs) { A.msgs.style.contentVisibility = ""; A.msgs.style.containIntrinsicSize = ""; }
    // (drawn again meanwhile, a change finishing: the panel is where it was left)
    const place = () => { if (W.sel === A.sel && E.pieceScroll.scrollTop !== A.scroll) E.pieceScroll.scrollTop = A.scroll; };
    place();
    const done = () => {
      if (W.coming === C) W.coming = null;
      for (const n of parts) { n.style.willChange = ""; n.style.transformOrigin = ""; }
      d.classList.remove("swReturn");
      if (!d.open || W.away) return;
      if (W.refit && !W.coming) { W.refit = false; fitPlate(); }
      // the keyboard is where it was (the button, a name half typed), else in the window
      const box = d.querySelector(".swBox"), at = document.activeElement;
      if (!d.contains(at) || at === box) { const b = A.focus && A.focus.isConnected ? A.focus : A.btn && A.btn.isConnected ? A.btn : E.detail.querySelector("[data-r2=openOrd]"); if (b || !d.contains(at)) tryDo(() => (b || box).focus({ preventScroll: true })); }
      place();
      // a back approved in the order view shows here too (unless an approval of it here is still on its way)
      const x = A.sel; if (x && W.sel === x && x.eng && !E.detail.querySelector("[data-r2=eng] button:disabled") && !engSame(engOf(x), x.eng)) renderEng(x, true);
    };
    // (at once: with reduced motion the view fades over the window, which is put in order once it has gone)
    if (!ms) { if (ms0) setTimeout(done, ms0 + 60); else done(); return; }
    d.classList.add("swReturn");
    const B = [];
    parts.forEach((n, i) => { if (t0[i].transform !== "none" || +t0[i].opacity < 1) { n.style.willChange = "transform, opacity"; B.push(n.animate([t0[i], { transform: "none", opacity: 1 }], { duration: ms, easing: GROW })); } });
    // (a hidden tab draws no frames: the window never waits on them)
    Promise.race([Promise.all(B.map(a => a.finished.catch(() => {}))), new Promise(r => setTimeout(r, ms + 400))]).then(() => setTimeout(done, 60));
  }

  /* ── to Engrave and back ── */
  const RET = { el: null, ctx: null, timer: 0, poll: 0 };
  function goEngrave(x, b) {
    const e0 = x.eng, e1 = e0 && e0.faces ? e0.faces[x._face] || e0.faces.back || e0.faces.front : e0, job = e1 && e1.job, rec = W.rec;
    RET.ctx = { sheetId: rec.id, poolId: x.poolId || x.id, rid: x.rid, key: job ? job.key : null, label: nameOf(rec), was: job ? job.state : null };
    const was = b ? b.innerHTML : "", c0 = RET.ctx;
    if (b) b.innerHTML = `<span class="spin"></span>Opening Design & Engrave…`;
    const plain = () => close().then(() => {
      const v = Engrave.view();
      if (job && ["approved", "written", "skipped"].includes(job.state)) Engrave.restoreView(Object.assign({}, v, { tab: "place", focus: job.key, list: false, chosen: true, q: x.rid || "" }));   // (NODECIDED: a decided piece opens in the same detail card)
      else if (job) Engrave.restoreView(Object.assign({}, v, { tab: "place", focus: job.key, list: false, chosen: true, q: "" }));
      else Engrave.restoreView(Object.assign({}, v, { tab: "place", focus: null, list: true, chosen: true, q: x.rid || "" }));
      setMode("engrave"); Engrave.render();
      returnPill();
    });
    // (this charm's own order and piece, its details open, the order's number in the search: EngraveLink, which this window
    // closes for; the way back stays as it was. Without it, the tab as it always was)
    if (window.EngraveLink && typeof EngraveLink.open === "function") {
      let p; try { p = EngraveLink.open(Object.assign({ rid: x.rid, key: job ? job.key : undefined, poolId: x.poolId || x.id, closeFirst: () => close() }, job && faceOfJob(job) === "front" ? { face: "front" } : {})); } catch (_) { p = Promise.reject(); }
      // (Paul, 28 Oct 2026: "the spinner just spins and does nothing": EngraveLink answers false when it opened nothing (no engraving to open here, said in one line where the person is); the
      //  button is given back as it was, and no way back is kept for a trip that never left)
      p.then(ok => { if (ok) return returnPill(); if (RET.ctx === c0) RET.ctx = null; if (b && b.isConnected) { b.innerHTML = was; b.disabled = false; b.removeAttribute("aria-busy"); } }, () => plain());
      return;
    }
    plain();
  }
  /** MONOSEAL2: the monogram panel's View in Engraving. A monogram is no Engrave job, so EngraveLink.open cannot name it: EngraveLink.openMonogram({ rid, key }) does (this window closes first); the way back is the same pill as for an engraved piece (no job to wait on). */
  function goMonogram(x, mp, b) {
    const rec = W.rec; RET.ctx = { sheetId: rec.id, poolId: x.poolId || x.id, rid: x.rid, key: null, label: nameOf(rec), was: null };
    const c0 = RET.ctx;
    return Promise.resolve(CNMonogramSeals.openIn(mp, { rid: x.rid, closeFirst: () => close() })).then(ok => {
      if (ok === false) { if (RET.ctx === c0) RET.ctx = null; toast("This monogram cannot be opened in Design & Engrave here", "bad", 5000); return ok; }
      returnPill(); return ok;
    }, err => { if (RET.ctx === c0) RET.ctx = null; throw err; });
  }
  function returnPill() {
    // (the pill is the one EngraveReturn draws for every start, the order window and the tabs too: one control, one memory, the newest journey in it)
    const c0 = RET.ctx, ER = window.EngraveReturn;
    if (c0 && ER && typeof ER.set === "function") {
      ER.set({ kind: "sheet", label: c0.label, rid: c0.rid, key: c0.key, was: c0.was, back: (approved, rect) => sheetBack(c0, approved, rect), gone: () => { if (RET.ctx === c0) RET.ctx = null; } });
      return;
    }
    if (!RET.el) {
      RET.el = h("div", "swReturn"); RET.el.setAttribute("role", "status");
      // in the top bar beside the tabs, where it covers nothing (it was a floating pill over the Engrave bar)
      (document.getElementById("modeNav") || document.body).appendChild(RET.el);
    }
    const c = RET.ctx; if (!c) return;
    const paint = ok => {
      RET.el.classList.toggle("ok", !!ok);
      RET.el.innerHTML = `<button class="go" data-a="back">${ICON.back}Back to ${esc(c.label)}</button><span class="st" title="${ok ? "Approved: going back to the sheet" : `Order ${esc(c.rid)}: settle it here, then go back`}"><i></i>${ok ? "Approved · going back" : `${esc(c.rid)}`}</span><button class="x" data-a="x" title="Stay here" aria-label="Dismiss">${ICON.close}</button>`;
      RET.el.querySelector("[data-a=back]").onclick = () => back();
      RET.el.querySelector("[data-a=x]").onclick = () => dismiss();
    };
    RET.el.hidden = false; paint(false);
    RET.el.style.animation = "none"; void RET.el.offsetWidth; RET.el.style.animation = "";
    clearInterval(RET.poll); clearTimeout(RET.timer);
    // approved in Engrave: the pill says so and takes the operator back to the charm they came from
    RET.poll = setInterval(() => {
      if (!RET.ctx) return clearInterval(RET.poll);
      const job = c.key && Engrave.items().get(c.key);
      if (job && !job.stamping && !window.Seal?.busy() && ["approved", "written"].includes(job.state) && !["approved", "written"].includes(c.was)) {
        clearInterval(RET.poll); paint(true);
        RET.timer = setTimeout(() => { if (S.mode === "engrave" && RET.ctx === c) back(true); }, 1300);
      }
    }, 350);
  }
  function dismiss() {
    clearInterval(RET.poll); clearTimeout(RET.timer); RET.ctx = null;
    if (!RET.el) return;
    animate(RET.el, [{ opacity: 1, transform: "none" }, { opacity: 0, transform: "translateY(-6px) scale(.96)" }], 180).then(() => { if (!RET.ctx) RET.el.hidden = true; });
  }
  function back(approved) {
    if(window.Seal?.defer("sheet-return",()=>back(approved)))return;
    const c = RET.ctx; if (!c) return;
    const r = RET.el.getBoundingClientRect();
    dismiss();
    sheetBack(c, approved, r);
  }
  /** The window up again from where the pill is, on the charm it came from. */
  function sheetBack(c, approved, rect) {
    if (S.mode !== "library") setMode("library");
    open(c.sheetId, { select: c.poolId, from: "engrave", flash: approved, fromRect: rect });
  }

  /* ── taking pieces off (Paul, 25 Sep 18:01): one charm, or a whole order off every sheet it is on ──
     A cancelled or changed order comes off in real time. Its pieces leave every sheet this sorter holds; the other
     charms stay exactly where they are (never arranged again), each sheet is rewritten, verified and saved under its
     own name, and its QR label is remade (Sets.onSheetSaved). The order is held in Orders so the run does not place it
     again; releasing it there nests it again. Paul, 23 Nov 2026: "Unless a sheet is marked as laser cut including RG 10k, 14k the user should be able to update/remove/cancel a given charm ... nothing should prevent
     that": a piece stays where it is only when its sheet (or its set) is marked laser cut. A green line stays as it is drawn or cut round the hole (RoseStock.takeOff, on the server). */
  const BUSY = ["nesting", "finishing", "queued"];
  const busy = sh => BUSY.includes(sh.status) || !!sh._operationStarting || !!(sh.persisted && !sh.persistedDone && !sh.problem);
  // A sheet "queued" only because the run is stopped (stage "Waits for Resume") is doing nothing: a change here need not wait for it
  // (it used to wait three minutes and then say the sheet was busy). The change's own rewrite starts it by hand, as a person's press.
  const waitsForResume = sh => sh.status === "queued" && !sh._operationStarting && !(sh.persisted && !sh.persistedDone && !sh.problem) && !!(window.CN && typeof CN.heldForResume === "function" && CN.heldForResume(sh));
  const sheetWorking = sh => busy(sh) && !waitsForResume(sh);
  const sentToStation = sh => window.Sets && Sets.ofRun(sh.runId).some(set => set.committedAt && (set.sheetIds || []).includes(sh.sheetId));
  function sheetWord(id, name, sh) {
    const chip = W.setSheets.find(z => z.id === id);
    if (chip) return `${CODE[chip.metal] || ""} Sheet ${chip.n}`;
    if (sh) return nameOf(sh);
    if (W.rec && id === W.rec.id) return nameOf(W.rec);
    const m = /^([A-Z0-9]+)_.*_Sheet-(\d+)/.exec(name || "");
    return m ? `${m[1]} Sheet ${m[2]}` : (name || "a sheet");
  }
  const poolRowOf = (id, rid) => (window.B && B.pool && B.pool.rows.get(id)) || (W.pools.get(rid) || []).find(p => p.poolId === id) || null;
  /* ── pairs (charm-nest-pair-remove.js; Paul, 9 Oct: removing an order must know it has several pieces, matching or not, on several sheets) ──
     A line's pieces come off together, and so does every piece of the same group (receipt + transaction) a second row or pool record holds.
     A piece that must stay keeps its whole group, and the words name the partner and its side. A single piece says nothing new. */
  const pairSrc = () => ({ rows: () => (window.Orders ? Orders.rows() : []), pools: () => (window.B && B.pool ? B.pool.rows : []), charms: () => allSheets().flatMap(sh => sh.charms || []) });
  const misSku = sku => (window.PairRemove ? PairRemove.isMismatchedSku(sku) : false);
  const pairSideOf = (id, rid) => { try { if (!window.PairRemove) return null; const pr = poolRowOf(id, rid) || { poolId: id }; return PairRemove.sideOfPiece(pr, misSku(pr.sku)); } catch (_) { return null; } };
  const pairItems = (list, rid) => list.map(o => ({ id: o.id, groupKey: PairRemove.keyOf(poolRowOf(o.id, rid) || o.id) || PairRemove.keyOf(o.id), side: pairSideOf(o.id, rid), form: String((poolRowOf(o.id, rid) || {}).form || ""), ...(+(poolRowOf(o.id, rid) || {}).groupSize > 0 ? { groupSize: +(poolRowOf(o.id, rid) || {}).groupSize } : {}), where: o.sh ? sheetWord(o.sh.sheetId, o.sh.fileBase, o.sh) : (o.where && o.where !== "not on a sheet yet" ? o.where : "") }));
  // where a piece is now, in a plain label ("" when it is on no sheet): a sheet this sorter holds, else the sheet its piece record names
  const whereNow = id => { const sh = allSheets().find(p => (p.charms || []).some(c => c.poolId === id)); if (sh) return sheetWord(sh.sheetId, sh.fileBase, sh); const pr = window.B && B.pool && B.pool.rows.get(id); return pr && pr.sheetId && !["abandoned", "superseded"].includes(pr.state) ? sheetWord(pr.sheetId, pr.sheetName) : ""; };
  // " (left earring)" / " (left earring and right earring)" for the sides among these pieces; "" when none has a side (every other piece reads as before)
  const sideTag = (ids, rid, memo) => { try { const w = [...new Set(ids.map(id => (memo && memo.has(id) ? memo.get(id) : pairSideOf(id, rid))).filter(Boolean))].sort().map(sd => PairRemove.sideWord(sd)); return w.length ? ` (${w.join(" and ")})` : ""; } catch (_) { return ""; } };
  // what a cancel record keeps of a line that made a pair (or several pieces): its piece count and kind; a single piece adds nothing (the record reads as before)
  const masterEntry = sku => { try { return (window.Master && Master.entryFor && Master.entryFor(sku)) || null; } catch (_) { return null; } };
  const lineExtra = (r, memo) => { try { const i = (memo && memo.get(r.key)) || (window.PairRemove ? PairRemove.lineInfo(r, { entryFor: masterEntry }) : null); return i && i.kind && i.kind !== "single" ? { pieces: i.pieces, kind: i.kind } : {}; } catch (_) { return {}; } };
  // what a cancel's fate (one sheet's step) keeps when a pair or a mismatched pair was on it: how many pieces and which sides ("L,R"); nothing for any other piece
  const fateExtra = (ids, groups, memo) => { try { const g = (groups || []).filter(z => z.kind === "pair" || z.kind === "mismatched"), mine = (ids || []).filter(id => g.some(z => z.items.some(i => i.id === id))); if (!mine.length) return {}; const sides = [...new Set(mine.map(id => memo && memo.get(id)).filter(Boolean))].sort().join(","); return Object.assign({ pieces: mine.length }, sides ? { sides } : {}); } catch (_) { return {}; } };
  // what a removal's timeline event keeps of the group (additive data: kind, how many pieces, their sides)
  const pairData = plan => { const g = ((plan && plan.groups) || []).find(z => z.text); return g ? { group: { kind: g.kind, pieces: g.size, sides: g.items.map(i => i.side || "-").join(",") } } : {}; };
  /** The server's roseTakeOff says `partialGroups` when only some pieces of a group on that sheet were asked to leave (it should never be, every piece of a group is named): said, never silent. */
  function roseParts(res, sh, rid) {
    try {
      const parts = (res && res.partialGroups) || [];
      if (parts.length) agent({ pool: true }, "warn", `${rid || "an order"}: on ${sheetName(sh)} only ${parts.map(g => `${g.taken} of ${g.taken + g.left} pieces of ${g.order || "a group"}`).join(", ")} came off its green lines; the rest of the group is still there, check it`);
    } catch (_) { /* a log line only */ }
    return res;
  }
  /** The pieces the server took off beyond the ones this page named (poolUpdate answers `extended`: a line comes off whole, also when this page's
   *  plan was out of date). They join the take-off here too: out of the pool rows, the order's lines and the engraving lists; said plainly. [] almost always. */
  function serverExtra(res, ids, rid) {
    const extra = ((res && res.extended) || []).map(String).filter(id => !ids.has(id));
    if (!extra.length) return [];
    for (const id of extra) { ids.add(id); B.pool.rows.delete(id); }
    for (const r of Orders.rows()) {
      if (!(r.poolIds || []).some(id => extra.includes(id))) continue;
      r.poolIds = r.poolIds.filter(id => !extra.includes(id));
      const jb = Engrave.items().get(r.key); if (jb) jb.copies = (jb.copies || []).filter(id => !extra.includes(id));
    }
    agent({ pool: true }, "warn", `${rid || "an order"}: the server took ${extra.length === 1 ? "1 more piece" : extra.length + " more pieces"} of the same order off its sheets too (a pair or group comes off whole); those sheet records are marked to be written again`);
    return extra;
  }
  function offPlan(x, whole, only, mode) {
    const rid = x.rid, ids = new Set(), cancelling = mode === "cancel";   // (cancelling: every piece that can leave a sheet leaves it, an uncut ear of a cancelled pair too; only a piece on a sheet already cut stays, set aside)
    if (only) {
      // (SheetWin.takeOffOrder, for one sheet: these pieces, and the rest of each of their lines: a line comes off whole)
      for (const id of only) {
        ids.add(id);
        const row = (window.Orders ? Orders.rows() : []).find(r => (r.poolIds || []).includes(id));
        if (row) for (const y of row.poolIds) ids.add(y);
      }
    } else if (whole && rid) {
      for (const y of W.orders.get(rid) || []) if (y.poolId && !y.gone) ids.add(y.poolId);
      for (const r of window.Orders ? Orders.rows() : []) if (String(r.order.receiptId) === rid) for (const id of r.poolIds || []) ids.add(id);
      for (const p of W.pools.get(rid) || []) if (!["abandoned", "superseded"].includes(p.state)) ids.add(p.poolId);
      if (W.set?.orders?.[rid]) for (const l of linesOf(W.set.orders[rid])) for (const c of l.copies || []) if (c.poolId) ids.add(c.poolId);
    } else if (x.poolId) {
      // one copy of a line never comes off alone: held, a line is pooled again whole, so its copies travel together
      ids.add(x.poolId);
      const row = (window.Orders ? Orders.rows() : []).find(r => (r.poolIds || []).includes(x.poolId));
      if (row) for (const id of row.poolIds) ids.add(id);
    }
    // a pair, a mismatched pair or n discs is one group even when its pieces sit in more than one line or piece record: they all come off
    if (window.PairRemove) { try { for (const id of PairRemove.expand(ids, pairSrc()).added) ids.add(id); } catch (e) { console.warn("sheet window: pair expand", e); } }
    const holder = new Map(); for (const sh of allSheets()) for (const c of sh.charms) if (ids.has(c.poolId)) holder.set(c.poolId, sh);
    const ok = [], stay = [];
    // (a computer that follows the cloud: the cloud takes the pieces off, whether this page holds the sheet or not)
    const viewing = !!(window.CNViewer && CNViewer.on && CNViewer.on()), lasered = s => !!s && (+s.laserDoneAt > 0 || +(s.recalled && s.recalled.laserDoneAt) > 0 || !!(window.Sets && Sets.ofRun(s.runId).some(z => +z.laserDoneAt > 0 && (z.sheetIds || []).includes(s.sheetId)))), LASER = "that sheet is marked laser cut";
    for (const id of ids) {
      const sh = holder.get(id), pr = poolRowOf(id, rid), mine = W.byPool.get(id);
      const sku = mine?.sku || pr?.sku || "";
      if (!sh) {
        if (pr && pr.sheetId && !["abandoned", "superseded"].includes(pr.state)) {
          const card = allSheets().find(p => p.sheetId === pr.sheetId), where = sheetWord(pr.sheetId, pr.sheetName);
          if (lasered(card)) stay.push({ id, sku, where, kind: "cut", why: LASER });
          else if (viewing) ok.push({ id, sku, sh: null, where });
          else stay.push({ id, sku, where, kind: "unloaded", why: "its sheet is not open in this sorter" });
        }
        else if (mine) stay.push({ id, sku, where: sheetWord(W.id, W.rec?.fileBase), kind: "unloaded", why: "this sheet is not open in this sorter" });
        else ok.push({ id, sku, sh: null, where: "not on a sheet yet" });
        continue;
      }
      const where = sheetWord(sh.sheetId, sh.fileBase, sh);
      if (lasered(sh)) stay.push({ id, sku, where, kind: "cut", why: LASER });
      else if (!viewing && (sh.roseCutAt || sh.recalled)) stay.push({ id, sku, where, kind: "cut", why: "that sheet is changed by the cloud only" });
      else ok.push({ id, sku, sh, where });
    }
    // (EMPTYOK, Paul 14 Nov 2026: an order alone on its sheet can be taken off: the sheet left empty leaves its set and goes, Gate.dropEmpty, instead of being written again)
    let okF = ok.filter(o => !o.last), stayF = stay.concat(ok.filter(o => o.last).map(o => Object.assign(o, { kind: "last", why: "it is the last charm on that sheet: delete the sheet from its menu instead" })));
    // a line with a copy that must stay keeps all its copies: half a line on hold could never be put back whole (a CANCELLED order has nothing to put back: its uncut pieces come off, only the cut one stays)
    for (const r of cancelling ? [] : window.Orders ? Orders.rows() : []) {
      const line = new Set(r.poolIds || []); if (line.size < 2) continue;
      const held = stayF.find(o => line.has(o.id)); if (!held || !okF.some(o => line.has(o.id))) continue;
      const heldEar = sideWord(sideOfId(rid, held.id) || pairSideOf(held.id, rid));   // (a pair: which ear is the one that must stay)
      for (const o of okF.filter(o => line.has(o.id))) stayF.push(Object.assign(o, { kind: "together", why: heldEar ? `its pair stays together (its ${heldEar} piece is on ${held.where}: ${held.why})` : `its piece stays together (a copy is on ${held.where}: ${held.why})` }));
      okF = okF.filter(o => !line.has(o.id));
    }
    // the same for a group wider than one line (two lines or piece records of one receipt + transaction): a piece that must stay keeps its whole group
    let groups = [];
    if (window.PairRemove) {
      try {
        const gk = PairRemove.expand(okF.concat(stayF).map(o => o.id), pairSrc()).groups;
        for (const set of cancelling ? [] : gk.values()) {
          if (set.size < 2) continue;
          const held = stayF.find(o => set.has(o.id) && o.kind !== "together"); if (!held || !okF.some(o => set.has(o.id))) continue;
          const sd = pairSideOf(held.id, rid);
          for (const o of okF.filter(o => set.has(o.id))) stayF.push(Object.assign(o, { kind: "together", why: sd ? `its pair stays together (its ${sideWord(sd)} piece is on ${held.where}: ${held.why})` : `its pair stays together (a piece is on ${held.where}: ${held.why})` }));
          okF = okF.filter(o => !set.has(o.id));
        }
        groups = PairRemove.groupsOf(pairItems(okF.concat(stayF), rid));
      } catch (e) { console.warn("sheet window: pair groups", e); }
    }
    return { rid, whole, ids, ok: okF, stay: stayF, groups, pairNotes: groups.map(g => g.text).filter(Boolean) };
  }
  const listWhere = list => [...new Set(list.map(o => o.where))].join(", ");
  function renderOffBtn(x) {
    const host = W.el.detail.querySelector("[data-r2=off]"); if (!host) return;
    if (!x.poolId && !x.rid) { host.remove(); return; }
    if (W.flow) { host.innerHTML = ""; return; }
    if (W.offAsk && (x.poolId === W.offAsk || x.id === W.offAsk)) { W.offAsk = null; return renderOff(x); }   // (OWTAKEOFF)
    host.innerHTML = `<button type="button" class="swOffBtn">${ICON.off}Take off the sheet…</button>`;
    host.querySelector("button").onclick = () => renderOff(x);
  }
  /* NEVERBLANK (Paul, 18 Nov 2026, Ana's computer: "the whole pop-up is missing"): the take-off panel is drawn by renderOffNow; anything that throws while it is drawn is SAID in the panel (and logged), never left as nothing. */
  function renderOff(x) {
    try { return renderOffNow(x); }
    catch (e) {
      console.warn("sheet window: the take-off panel", e);
      const host = W.el && W.el.detail && W.el.detail.querySelector("[data-r2=off]");
      if (host) host.innerHTML = `<div class="swOff" role="group" aria-label="Take off the sheet"><h4>Take off the sheet</h4><div class="note">The take-off options could not be drawn on this computer: ${esc((e && e.message) || String(e))}. Nothing was changed. Close this window and open it again; if it stays, tell Paul this line.</div></div>`;
    }
  }
  function renderOffNow(x) {
    const host = W.el.detail.querySelector("[data-r2=off]"); if (!host) return;
    // (CLOUDALL C4, Paul 13 Nov 2026: "The Take of Sheet function is not working. Remember, only the actual charm selected should be removed ... replaced from a draft sheet with a piece that fits ... only from a single piece order"; "It doesn't matter which computer is doing that"): the sheet is first made changeable on this computer from the cloud (its record read, its pieces rebuilt), whichever computer this is
    const CS = window.CharmNestCloudSheets, here = W.id ? allSheets().find(p => p.sheetId === W.id) : null;
    if (CS && W.id && (!here || here.recalled) && !x._cloudReady) {
      host.innerHTML = `<div class="swOff" role="group" aria-label="Take off the sheet"><h4>Take off the sheet</h4><div class="note">Opening this sheet from the cloud so it can be changed here…</div></div>`;
      CS.ensureLive(W.id).then(() => { x._cloudReady = true; if (x.rid) W.pools.delete(String(x.rid)); if (host.isConnected) renderOff(x); }, e => { if ((window.CNViewer && CNViewer.on && CNViewer.on()) || /already cut/i.test(String((e && e.message) || e))) { x._cloudReady = true; if (host.isConnected) renderOff(x); return; }   /* (CUTSHEETPLAN, Paul 18 Nov 2026, Ana's computer, order 4231640384 on a cut Rose Gold sheet: "it's not even showing her all the proper options"): a cut layout is never opened for change, on any computer; what can come off it is planned from its record, as on the computer that carries the run */ if (host.isConnected) host.innerHTML = `<div class="swOff" role="group" aria-label="Take off the sheet"><h4>Take off the sheet</h4><div class="note">This sheet could not be opened from the cloud: ${esc((e && e.message) || String(e))}. Nothing was changed.</div></div>`; });
      return;
    }
    const mates0 = x.rid ? offPlan(x, true) : null, one0 = offPlan(x, false);
    const many = mates0 && mates0.ids.size > one0.ids.size, lineN = one0.ids.size, ear = !!sideOfPiece(x) && lineN > 1;   // (ear: the line is a pair whose ears are known)
    let pick = "one", then = "hold", note = "";   // (CLOUDALL C4, Paul 13 Nov 2026: "The Take of Sheet function is not working. Remember, only the actual charm selected should be removed ... replaced from a draft sheet with a piece that fits ... only from a single piece order"; "It doesn't matter which computer is doing that"): the charm pressed is what comes off; the whole order only when that is chosen
    const paint = () => {
      // only a whole order is cancelled: one charm of it comes off and waits on hold
      const whole = !!x.rid && (pick === "all" || !many);
      if (!whole) then = "hold";
      // (what can come off depends on what happens next: a held order keeps the pieces of a line together, a cancelled one lets every uncut piece go)
      const mates = x.rid ? offPlan(x, true, undefined, then) : null, one = offPlan(x, false, undefined, then), plan = pick === "all" ? mates : one, n = plan.ok.length;
      const stay = plan.stay.length ? `<div class="stay"><b>${plan.stay.length === 1 ? "1 piece stays" : plan.stay.length + " pieces stay"}</b>: ${plan.stay.map(o => { const e = sideWord(sideOfId(x.rid, o.id)); return `${esc(o.sku)}${e ? ` · ${e}` : ""} on ${esc(o.where)} (${esc(o.why)})`; }).join("; ")}.</div>` : "";
      const text = then === "cancel"
        ? `The order leaves every list in the sorter. Its record is kept under Orders › Cancelled, where it can be restored.${n ? " Every other charm stays where it is, and each sheet gets a new QR label." : ""}`
        : !n ? "" : whole ? `The order waits under On hold, here and in Orders, until someone puts it back. Every other charm stays exactly where it is, and each sheet gets a new QR label.`
        : `${ear ? `Its pair (Left and Right) waits` : lineN > 1 ? `Its piece (${lineN} copies) waits` : "Only this charm waits"} under On hold; the order's other pieces stay and are cut.`;
      const pairs = (plan.pairNotes || []).length ? `<div class="note">${plan.pairNotes.map(esc).join(" ")}</div>` : "";
      // (CLOUDALL C4, Paul 13 Nov 2026: "The Take of Sheet function is not working. Remember, only the actual charm selected should be removed ... replaced from a draft sheet with a piece that fits ... only from a single piece order"; "It doesn't matter which computer is doing that"): the order's other pieces stay where they are, each named with its sheet; the freed spot is filled from a draft sheet with a one-piece order that fits
      const restIds = pick === "one" && mates ? [...mates.ids].filter(id => !plan.ids.has(id)) : [];
      const rest = (restIds.length ? `<div class="stay"><b>${restIds.length === 1 ? "1 other piece of this order stays" : restIds.length + " other pieces of this order stay"}</b>: ${restIds.map(id => { const pr = poolRowOf(id, x.rid) || {}; return `${esc(pr.sku || id)} on ${esc(whereNow(id) || "no sheet yet")}`; }).join(", ")}</div>` : "")
        + (pick === "one" && n && then !== "cancel" ? `<div class="note">The empty spot is filled from a draft sheet with a one-piece order that fits; when none fits, it stays empty.</div>` : "");
      const label = then === "cancel" ? (n ? "Take off and cancel" : "Cancel the order") : "Take off and hold";
      host.innerHTML = `<div class="swOff" role="group" aria-label="Take off the sheet"><h4>Take off the sheet</h4>
        <div class="pick">${many ? `<label class="opt"><input type="radio" name="swOffWho" value="all"${pick === "all" ? " checked" : ""}><b>The whole order · ${mates.ids.size} pieces</b><small>${esc(listWhere(mates.ok.concat(mates.stay)))}</small></label>` : ""}
        <label class="opt"><input type="radio" name="swOffWho" value="one"${pick === "one" ? " checked" : ""}><b>${ear ? `This pair · ${lineN} pieces` : lineN > 1 ? `This piece · ${lineN} copies` : many ? "Only this charm" : "This charm"}</b><small>${esc(x.sku || x.name)}${ear ? ", Left and Right go together" : lineN > 1 ? ", its copies go together" : x.qty > 1 ? ` · copy ${x.copy} of ${x.qty}` : ""} · ${esc(lineN > 1 ? listWhere(one.ok.concat(one.stay)) : sheetWord(W.id, W.rec.fileBase))}</small></label></div>
        ${x.rid ? `<div class="then" role="radiogroup" aria-label="Then"><span class="fLabel">Then</span><button type="button" role="radio" data-then="hold" aria-checked="${then === "hold"}">${ICON.pause}Put on hold</button><button type="button" role="radio" data-then="cancel" aria-checked="${then === "cancel"}"${whole ? "" : ' disabled title="Only a whole order can be cancelled"'}>${ICON.off}Cancel the order</button></div>` : ""}
        <input class="swNote" type="text" maxlength="200" placeholder="${then === "cancel" ? "Why it was cancelled (optional)" : "Note for whoever puts it back (optional)"}" value="${esc(note)}" aria-label="Note">
        ${stay}${rest}${pairs}${text ? `<div class="note">${text}</div>` : ""}
        <div class="acts">${n || then === "cancel" ? `<button type="button" class="btn ${then === "cancel" ? "danger" : "velvet"} sm" data-o="go">${then === "cancel" ? ICON.off : ICON.pause}${label}</button>` : ""}<button type="button" class="btn ghost sm" data-o="keep">${n || then === "cancel" ? "Keep" : "Close"}</button></div></div>`;
      host.querySelectorAll("input[name=swOffWho]").forEach(r => r.onchange = () => { pick = r.value; paint(); });
      host.querySelectorAll("[data-then]").forEach(b => b.onclick = () => { if (b.disabled) return; then = b.dataset.then; paint(); host.querySelector(".swNote")?.focus(); });
      const ni = host.querySelector(".swNote"); ni.oninput = () => { note = ni.value; }; ni.onkeydown = e => { if (e.key === "Enter") { e.preventDefault(); host.querySelector("[data-o=go]")?.click(); } };
      host.querySelector("[data-o=keep]").onclick = () => { animate(host.firstElementChild, [{ opacity: 1 }, { opacity: 0, transform: "translateY(-4px)" }], 140).then(() => renderOffBtn(x)); };
      const go = host.querySelector("[data-o=go]"); if (go) go.onclick = () => {
        const who = needName(() => { if (go.isConnected) go.click(); }); if (!who) return;
        const p = offPlan(x, pick === "all", undefined, then), opt = { then, note: note.trim() };
        if (!p.ok.length && then !== "cancel") return paint();   // nothing can come off any more: the panel says why
        (p.ok.length ? takeOff(p, opt, who) : cancelOnly(p.rid, opt, who)).catch(e => { console.error("sheet window: take off", e); toast((then === "cancel" ? "Not cancelled: " : "Not taken off: ") + e.message, "bad", 8000); });
      };
    };
    paint();
    requestAnimationFrame(() => host.scrollIntoView({ block: "nearest", behavior: still() ? "auto" : "smooth" }));
  }
  // (the panels above the orders list open and close without the list jumping: it glides to its new place)
  function renderWork() { steady(W.el.work, drawWork); }
  function drawWork() {
    const E = W.el, w = W.work; if (!E.work) return;
    if (E.addBtn && W.rec) E.addBtn.hidden = !!W.flow || !canAdd();
    if (!w) { E.work.innerHTML = ""; E.work.hidden = true; return; }
    E.work.hidden = false;
    E.work.innerHTML = `<div class="swWork${w.state === "done" ? " done" : w.state === "failed" ? " failed" : ""}" role="status"><h4>${w.state === "working" ? '<span class="owSpin"></span>' : w.state === "done" ? ICON.check.replace("<svg", '<svg style="width:15px;height:15px;color:var(--sage)"') : ""}${esc(w.title)}</h4>
      <ol>${w.steps.map(st => `<li class="${st.state || ""}"><i></i><span>${esc(st.text)}${st.detail ? ` <small style="color:var(--ink45)">· ${esc(st.detail)}</small>` : ""}</span></li>`).join("")}</ol>
      ${w.note ? `<div class="note">${w.note}</div>` : ""}${w.state !== "working" ? `<div style="display:flex;justify-content:flex-end"><button type="button" class="btn ghost xs" data-w="ok">Done</button></div>` : ""}</div>`;
    const b = E.work.querySelector("[data-w=ok]"); if (b) b.onclick = () => { const el = E.work.firstElementChild; animate(el, [{ opacity: 1 }, { opacity: 0, transform: "translateY(-4px)" }], 160).then(() => { W.work = null; renderWork(); }); };
  }
  const pause = ms => new Promise(r => setTimeout(r, ms));
  const stepOf = (text, state, detail) => ({ text, state: state || "", detail: detail || "" });
  const rowsOfOrder = rid => (window.Orders ? Orders.rows() : []).filter(r => String(r.order.receiptId) === String(rid) && r.state !== "gone");
  const ridOf = c => String(c.order || c.poolId || "").split(/[/_]/)[0];
  const nowT = () => (window.SimClock && SimClock.now ? SimClock.now() : Date.now());
  function ago(t) {
    if (!t) return "";
    const m = Math.max(0, (nowT() - t) / 60000);
    return m < 60 ? `${Math.max(1, Math.round(m))} min ago` : m < 48 * 60 ? `${Math.round(m / 60)} h ago` : `${Math.round(m / 1440)} d ago`;
  }
  // a sheet in the middle of a search or a save finishes that first (three minutes at most)
  async function waitIdle(pages, st, paint) {
    if (!pages.some(sheetWorking)) return;
    st.state = "now"; paint();
    const until = Date.now() + 180000;
    while (pages.some(sheetWorking) && Date.now() < until) { const b = pages.find(sheetWorking); st.detail = `${sheetWord(b.sheetId, b.fileBase, b)}: ${b.stage || b.status}`; paint(); await pause(400); }
    if (pages.some(sheetWorking)) throw new Error("a sheet is still busy after three minutes; try again once it has saved");
    st.state = "ok"; st.detail = "";
  }
  // one sheet written again as it now stands: the pieces already on it stay put, and it is verified and saved
  // (o.manual: the save of Manual Control, which records its own step on the orders' timelines, not "nested again by hand")
  async function rewritePage(sh, st, paint, o = {}) {
    st.state = "now"; paint();
    if (!allSheets().includes(sh) || !sh.placements.length && !activeCharms(sh).length) { st.state = "ok"; st.detail = "nothing left to write"; return true; }
    // the run may already have started it on its own (the sheet was left to be written): that search is this one
    const job0 = sh.jobId, running = sheetWorking(sh), prob0 = sh.problem || null, t0 = Date.now();
    // (a sheet held by Manual Control is written all the same when a person's own change asks for it, such as a charm dragged onto the next sheet
    //  (charm-nest-sheet-hop.js) while Manual Control is on: the hold keeps the run's own nests and arrivals away, never a write the person asked for)
    // (MCFREE, Paul 20 Oct 2026: a charm placed by hand where it overlaps stays where it was put: the nest would lift a pinned charm it cannot seat, so a sheet left with
    //  charms that overlap is written AS IT STANDS (the page's writeAsPlaced: no search, every charm where it is), its own verifier flagging it; it goes to no set and no
    //  laser until they are moved clear (sheetClashes: Sets.validateRelease and cannotJoin, the sheet's card, the sheet window))
    if (o.manual && !running && typeof window.writeAsPlaced === "function" && (tryDo(() => mcSheetClash(sh)) || []).length) {
      const n = mcSheetClash(sh).length;
      delete sh._manualHold; delete sh.runHold; if (mcFlagged(sh.problem)) sh.problem = null;
      st.detail = "written as placed by hand, no search"; paint();
      // (STUCKSPIN 28 Oct 2026: as long as a nest is waited for below, never longer: a save that never comes back leaves the sheet "still saving", said, not a spinner for good)
      let wrote = false; try { wrote = !!(await within(window.writeAsPlaced(sh), 240000, "it was not written in four minutes")); } catch (e) { console.warn("sheet window: write as placed", e); }
      if (sh.problem && !mcFlagged(sh.problem)) throw new Error(`${sheetWord(sh.sheetId, sh.fileBase, sh)}: ${sh.problem}`);
      if (!sh.persistedDone || (!wrote && !mcFlagged(sh.problem))) { st.state = "now"; st.detail = "still saving; it finishes on its card in the Nest tab"; return false; }
      st.state = "ok"; st.detail = `${n} charms overlap: the sheet stays flagged until they are moved clear`; return true;
    }
    // (STUCKSPIN, Paul 28 Oct 2026: "The saving icon seems to never go away". With the run stopped, a sheet of it waits for Resume before it is nested (heldForResume), and Manual Control's
    //  own save waited with it: four minutes of "Saving…", then nothing written. A write a person asked for is theirs, not the run's: _personWrite lets it go now, whatever the run's state)
    if (!running) { if (!o.manual) sh._byHand = true; else sh._personWrite = true; const held = sh._manualHold; delete sh._manualHold; try { startNest(sh); } finally { if (held && !o.manual) sh._manualHold = held; } }
    const until = t0 + 240000 * spinScale();   // (STUCKSPIN: spinScale, 1 on the page)
    while (Date.now() < until) {
      if ((running || sh.jobId !== job0) && !sheetWorking(sh) && (sh.persistedDone || sh.problem)) break;   // (CANCELHELD: a sheet saved, then queued only to wait for Resume (its next turn, the run stopped) is done here: waitsForResume; the cancel waited 4 minutes)
      // a new problem on a sheet nothing is working on, or a search that never started, ends the wait at once
      // (either used to sit out the full 4 minutes)
      if (!busy(sh) && ((sh.problem && sh.problem !== prob0) || (!running && sh.jobId === job0 && sh.status !== "queued" && Date.now() - t0 > 5000))) break;
      st.detail = sh.stage || (sh.status === "queued" ? "waiting its turn" : sh.status); paint(); await pause(350);
    }
    if (sh.problem) throw new Error(`${sheetWord(sh.sheetId, sh.fileBase, sh)}: ${sh.problem}`);
    if (!running && sh.jobId === job0 || busy(sh) || !sh.persistedDone) { st.state = "now"; st.detail = "still saving; it finishes on its card in the Nest tab"; return false; }
    st.state = "ok"; st.detail = sh.verification && !sh.verification.ok ? "verification flagged, see its report" : ""; return true;
  }
  // A sheet of a run under the set rules is a working sheet again once it is written, and the set takes it back with a
  // new label while it is still ready for the laser (Gate.assemble, as at every check); one that is no longer full
  // enough fills again first, and the label it had (the old orders) goes. An older run's sheet got its label as it saved.
  // A sheet already released to its set stays there through a change made here: it is rewritten as it now stands and
  // gets a new QR label for its new orders at once. It used to be written as "not full", leave its set and lose its label
  // until it filled again (Paul, 26 Sep). The mark is read by the nest (it keeps releaseFull), by Gate.assemble (it does
  // not take the sheet out of its set while it is rewritten) and by LiveNest.closed (no arrival goes onto it meanwhile).
  const released = sh => !!sh.releaseFull || (!!sh.setId && !sh.draft);
  function holdRelease(pages) { for (const sh of pages) if (released(sh) && !sh.roseCutAt && !sh.laserDoneAt && !sh.recalled) sh.keepRelease = { full: !!sh.releaseFull, at: Date.now() }; }
  function letGo(pages) { for (const sh of pages) if (sh.keepRelease && !busy(sh)) delete sh.keepRelease; }
  async function remakeLabels(pages, st, paint) {
    st.state = "now"; paint();
    const run = window.B && B.run;
    if (run && window.Gate && Gate.modern(run.runId) && pages.some(sh => sh.runId === run.runId)) {
      // (STUCKSPIN 28 Oct 2026: the set look waits for the run's own turn; one that never comes is said, and the save ends)
      try { await within(Gate.assemble(run), 90000, "the set did not answer in 90 seconds (the run is busy or stopped); the label is made at its next look"); } catch (e) { st.state = "bad"; st.detail = e.message; }
    }
    for (const sh of pages) if (allSheets().includes(sh) && sh.draft && sh.label && sh.sheetId) {
      // a label made by hand for a sheet outside any set is made again for its new orders; a set's old label goes
      if (sh.label.own) { try { const r = await api("charmNestLibrary", { op: "getSheet", id: sh.sheetId }, { quiet: true }); if (r.sheet) { await ownLabel(r.sheet, sh); continue; } } catch (e) { console.warn("sheet window: own label", e); } }
      sh.label = null;
      await api("charmNestLibrary", { op: "putSheet", sheet: { id: sh.sheetId, label: null } }, { quiet: true }).catch(e => console.warn("sheet window: label", e));
    }
    if (st.state === "now") st.state = "ok";
  }
  // What was saved is read back: each piece is on the sheet it should be on and on no other, and the piece records
  // agree. Only then is the change stamped as verified on the pieces.
  async function verifySaved(want, ids, pool, st, paint) {
    st.state = "now"; paint();
    const bad = [];
    for (const w of want) {
      if (!w.sh.sheetId || !allSheets().includes(w.sh)) continue;
      const r = await api("charmNestLibrary", { op: "getSheet", id: w.sh.sheetId }, { quiet: true }).catch(e => ({ error: e.message }));
      const rec = r && r.sheet; if (!rec) { bad.push(`${w.name} could not be read back`); continue; }
      const byId = new Map((rec.charms || []).map(c => [c.id, c])), placed = new Set((rec.placements || []).map(p => byId.get(p.id)?.poolId).filter(Boolean));
      const missing = [...(w.on || [])].filter(id => !placed.has(id)).length, extra = [...(w.off || [])].filter(id => placed.has(id)).length;
      if (missing) bad.push(`${w.name} is missing ${missing === 1 ? "1 piece" : missing + " pieces"}`);
      if (extra) bad.push(`${w.name} still lists ${extra === 1 ? "1 piece" : extra + " pieces"}`);
    }
    if (pool) {
      const r = await api("charmNestLibrary", { op: "poolGet", poolIds: [...ids].slice(0, 300) }, { quiet: true }).catch(() => null);
      const off = r ? Object.values(r.pools || {}).filter(p => !pool(p)).length : 0;
      if (!r) bad.push("the piece records could not be read");
      else if (off) bad.push(`${off === 1 ? "1 piece record disagrees" : off + " piece records disagree"}`);
    }
    if (bad.length) { st.state = "bad"; st.detail = bad.join("; "); return false; }
    st.state = "ok"; st.detail = "the saved sheets and piece records match";
    return true;
  }
  function doneStep(st) { if (st && st.state === "now") st.state = "bad"; }
  // one change at a time, whichever sheet it is on: while it runs its panel shows on every sheet of the window, and
  // each flow writes only to its own panel (switching sheets or reopening the window never cuts it short)
  function beginFlow(work) {
    if (W.flow) { toast(`One change at a time: ${W.flow.title.charAt(0).toLowerCase() + W.flow.title.slice(1)} is still running`, "", 4500); return null; }
    W.flow = work; W.work = work; return work;
  }
  function endFlow(work) { if (W.flow === work) W.flow = null; if (W.dlg && W.dlg.open) renderWork(); }

  /** (CLOUDALL C4, Paul 13 Nov 2026: "The Take of Sheet function is not working. Remember, only the actual charm selected should be removed ... replaced from a draft sheet with a piece that fits ... only from a single piece order"; "It doesn't matter which computer is doing that"): the draft sheets of a metal, opened from the cloud on this computer, so a freed spot can be filled from them */
  async function openDrafts(sh) { const CS = window.CharmNestCloudSheets; if (!CS) return; for (const p of allSheets().slice()) { const r = p.recalled; if (p === sh || !r || p.metal !== sh.metal || !(r.draft || p.draft) || r.releaseFull || r.laserDoneAt || r.roseCutAt) continue; try { await CS.ensureLive(p.sheetId); } catch (e) { console.warn("sheet window: open draft", e); } } }
  /** (SETREFUSAL) A write of a sheet that stopped on the cloud's refusal to put it into a set (a partial sheet never joins a set, a set that is full, ...) is not a failed write when the cloud holds the sheet as this page has it now with none of `ids` placed on it.
   *  → { note } when it is so (the page's problem mark is cleared: the sheet is saved), else null. */
  async function savedDespiteSetRefusal(sh, e, ids) {
    const msg = String((e && e.message) || e || ""); if (!/cannot go into|never joins a set|set rules|not full yet|joins a set/i.test(msg) || !sh || !sh.sheetId) return null;
    let rec = null; try { rec = ((await api("charmNestLibrary", { op: "getSheet", id: sh.sheetId }, { quiet: true })) || {}).sheet; } catch (_) { return null; }
    if (!rec) return null;
    const byId = new Map((rec.charms || []).map(c => [c.id, c.poolId])), cloud = new Set((rec.placements || []).map(p => byId.get(p.id)).filter(Boolean));
    const here = new Set((sh.placements || []).map(p => { const c = (sh.charms || []).find(z => z.id === p.id); return c && c.poolId; }).filter(Boolean));
    if (!here.size && !cloud.size) return null;
    if ([...ids].some(id => cloud.has(id)) || cloud.size !== here.size || [...here].some(id => !cloud.has(id))) return null;   // (the cloud does not hold this sheet as it stands: a real failure)
    if (/^not saved to the cloud/.test(String(sh.problem || "")) || sh.problem === msg) { sh.problem = null; sh.persistedDone = true; sh.dirty = false; }
    return { note: "saved; the set refused to take this sheet (" + msg.replace(/^.*?cannot go into/i, "it cannot go into").replace(/\s+/g, " ").slice(0, 160) + ")" };
  }
  async function takeOff(plan, opt, who) {
    const list = plan.ok; if (!list.length) return;
    if (window.CNViewer && CNViewer.on()) {   // (CLOUDDRIVE build step 14, C2: the cloud takes pieces off)
      const cx = !!(opt && opt.then === "cancel" && plan.rid);   // (ITEM 1, Paul 21 Nov 2026: a cancel sends its record as this page's own path keeps it; the cloud's take-off lane acts on it)
      // (S5, Paul 21 Nov 2026: "Take off and hold" was refused on every staff computer: no sheet went with it. The sheet open here (else the first that holds a chosen piece) goes, and
      //  scope "order" with only: the pieces chosen ("Only this charm" or "The whole order") come off wherever they are, and the rest of the order stays)
      const onSheet = list.filter(o => o.sh && o.sh.sheetId), here = !(opt && opt.headless) && W.id && onSheet.some(o => String(o.sh.sheetId) === String(W.id)) ? String(W.id) : "";
      const sheetId = here || (onSheet[0] ? String(onSheet[0].sh.sheetId) : "");
/* INSTANT (Paul, 23 Nov 2026): the pieces leave the plate and the order's row goes at the press (On hold, or folded away for a cancel), as on the computer that carries a run; the cloud takes them off
         behind the screen and says how it ended. Refused: they are back where they lay, the row with them, and the cloud's words are said in red (CNViewer.takeOff says them). */
      const ids = list.map(o => String(o.id)), ui = !(opt && opt.headless) && !!(W.dlg && W.dlg.open && W.el.plate), at = W.id;
      const skus = [...new Set(list.map(o => o.sku).filter(Boolean))], cue = !ui ? null : offCue(plan.rid, cx ? "cancel" : "hold", plan.whole || !skus.length ? `Order ${plan.rid} is on hold` : `Order ${plan.rid} · ${skus.join(", ")} is on hold`);
      const draw = () => { if (!ui || W.id !== at || !W.dlg.open) return; if (W.view === "piece") showSheetPane(); else { renderStrip(); renderSheetPane(); } paintBase(); };
      const set = gone => { for (const o of list) offNow([String(o.id)], o.sh ? String(o.sh.sheetId) : "", gone); };
      const p = CNInstant.press({ key: "off:" + plan.rid, quiet: true,
        show: () => { set(true); if (ui) { W.hover = null; tip(null); W.el.plate.classList.remove("onCharm"); W.ghost = null; } draw(); if (cue) cue.go(); },
        send: () => CNViewer.takeOff({ orderId: plan.rid, mode: cx ? "cancel" : "hold", note: (opt && opt.note) || "", by: who, only: list.map(o => o.id), scope: "order", ...(sheetId ? { sheetId } : {}), ...(cx ? { cancelRec: cancelRecOf(plan.rid, { who, note: (opt && opt.note) || "", sheets: listWhere(list.filter(o => o.sh)), at: Date.now() }) } : {}) }),
        done: () => { if (cue) { cue.done(); setTimeout(() => cue.end(), 20000); } },
        back: () => { set(false); if (cue) cue.fail(); draw(); } });   // (it says what happened, in words)
      if (opt && opt.headless) await p.done;   // (the shared-orders window and Hold ask for its answer)
      return;
    }
    const pressedAt = Date.now();   // (a cancel's moment on its timeline: when it was pressed, not when the record was kept)
    const cancel = opt.then === "cancel" && !!plan.rid, note = opt.note || "";
    const ids = new Set(list.map(o => o.id)), rid = plan.rid;
    // (the side of each piece, read before its piece record goes: the fates and the check below say "the left earring")
    const sideMemo = new Map(list.concat(plan.stay || []).map(o => [o.id, pairSideOf(o.id, rid)]));
    const lineMemo = window.PairRemove && rid ? new Map(rowsOfOrder(rid).map(r => [r.key, PairRemove.lineInfo(r, { entryFor: masterEntry })])) : null;   // (each line's piece count and kind, read before its piece ids go)
    const pages = [...new Set(list.map(o => o.sh).filter(Boolean))];
    // (headless: asked for by the shared-orders window, with no sheet window drawn: the same changes, nothing drawn)
    const ui = !opt.headless && !!(W.dlg && W.dlg.open && W.el.plate);
    const sheetId = ui ? W.id : null, names = listWhere(list.filter(o => o.sh));
    const rewrite = pages.map(sh => ({ sh, name: sheetWord(sh.sheetId, sh.fileBase, sh), st: stepOf(`Rewriting ${sheetWord(sh.sheetId, sh.fileBase, sh)}`) }));
    const labels = stepOf(`Remaking the QR label${pages.length === 1 ? "" : "s"}`), check = stepOf("Checking the saved sheets");
    const setNotes = [];   // (SETREFUSAL: what the set look refused while the sheets were written: said at the end, never a failure)
    const wait = stepOf("Waiting for the sheets to finish their current step");
    const off = stepOf(`Taking ${list.length === 1 ? "1 piece" : list.length + " pieces"} off${names ? " " + names : ""}`);
    const keep = stepOf("Keeping its record under Cancelled orders"), gone = stepOf("Taking it off every list");
    const work = beginFlow({ state: "working", title: cancel ? `Cancelling order ${rid}` : `Taking off ${plan.whole && rid ? "order " + rid : (list[0].sku || "the charm")}`, steps: [wait, off, ...rewrite.map(r => r.st), ...(pages.length ? [labels, check] : []), ...(cancel ? [keep, gone] : [])], note: "" }); if (!work) return;
    if (!pages.some(busy)) work.steps.shift();
    // the pieces leave the plates at once, in clay, and leave the outline of the room they freed (kept per sheet)
    const t0 = performance.now();
    if (ui) {
      for (const o of list) { const y = W.byPool.get(o.id); if (y && !y.gone) { y.gone = true; W.freed.push({ x: y, t0, rid: y.rid, sku: y.sku, at: Date.now() }); } }
      setFreed(sheetId, W.freed);
    }
    for (const sh of pages) if (sh.sheetId && sh.sheetId !== sheetId) {
      const g = (FREED.get(sh.sheetId) || []).slice();
      for (const c of sh.charms) if (ids.has(c.poolId)) { const p = sh.placements.find(q => q.id === c.id); if (p) g.push({ x: { id: c.id, c, gone: true, p: { cxPt: p.cxPt, cyPt: p.cyPt, angle: p.angle || 0, scale: p.scale || 1, wPt: p.wPt || c.widthPt || 20, hPt: p.hPt || c.heightPt || 20 } }, t0: 0, rid: ridOf(c), sku: c.sku || c.name, at: Date.now() }); }
      setFreed(sh.sheetId, g);
    }
    if (ui) { W.hover = null; tip(null); W.el.plate.classList.remove("onCharm"); W.ghost = null; }
    // the order's row goes with it: to On hold, or folded away when the order is cancelled (copied before the list
    // is drawn again; from the charm's pane, once the list has slid back)
    const skus = [...new Set(list.map(o => o.sku).filter(Boolean))];
    const cue = !ui ? null : offCue(rid, cancel ? "cancel" : "hold", plan.whole || !skus.length ? `Order ${rid} is on hold` : `Order ${rid} · ${skus.join(", ")} is on hold`);
    // (the steps panel first: from the charm's pane it is there already when the list slides back, instead of pushing
    // the list down under the eye)
    if (ui) {
      renderWork(); renderFill();
      if (W.view === "piece") showSheetPane(); else { renderStrip(); renderSheetPane(); }
      // (after the pane is back: going back to the list used to stop the clay fade on its first frame)
      W.fx.push({ kind: "freed", t0, ms: 1020 }); fxLoop(); paintBase();
    }
    if (cue) cue.go();
    const paint = () => { if (W.dlg && W.dlg.open && W.work === work) renderWork(); };
    let changed = false;
    try {
      await waitIdle(pages, wait, paint);
      // while it waited the run may have passed a piece on to another sheet: then nothing is changed, and it is tried again
      for (const o of list) {
        const now = allSheets().filter(sh => sh.charms.some(c => c.poolId === o.id));
        if (o.sh ? now.length !== 1 || now[0] !== o.sh : now.length) throw new Error("the sheets changed while this waited, so nothing was taken off; open the charm and try again");
      }
      // a Rose Gold sheet's saved green lines give up the pieces inside them first, on the server (a line with nothing left
      // inside it goes with them, one that keeps a piece stays as saved): nothing has changed yet if that cannot be done
      for (const sh of pages) if ((sh.metal === "rose" || (window.CharmNestRose && CharmNestRose.cuts(sh.metal))) && window.RoseStock && RoseStock.takeOff) roseParts(await RoseStock.takeOff(sh, sh.charms.filter(c => ids.has(c.poolId)).map(c => c.id), { by: who, cancel }), sh, rid);
      changed = true;
      holdRelease(pages);
      off.state = "now"; paint();
      // 1 · off the sheets this sorter holds (the rest of each sheet stays as placed: Orders.keepRest)
      for (const sh of pages) {
        const gone2 = sh.charms.filter(c => ids.has(c.poolId));
        sh.charms = sh.charms.filter(c => !ids.has(c.poolId));
        sh.placements = sh.placements.filter(p => sh.charms.some(c => c.id === p.id));
        sh.rejects = (sh.rejects || []).filter(id => sh.charms.some(c => c.id === id));
        if (Array.isArray(sh.feedWait)) sh.feedWait = sh.feedWait.filter(id => sh.charms.some(c => c.id === id || c.poolId === id));
        if (sh.backPool) sh.backPool = sh.backPool.filter(b => !ids.has(b.poolId));
        Orders.keepRest(sh);
        agent({ metal: sh.metal, run: sh.runId }, "POOL", `${gone2.length} piece${gone2.length === 1 ? "" : "s"} of ${rid || "an order"} taken off ${sheetName(sh)} by ${who}${note ? " (" + note + ")" : ""}${cancel ? " to cancel the order" : ", on hold"}; the rest stay where they are`);
      }
      // 2 · the order's lines wait on hold, so the run does not place them again; their engraving goes with the pieces
      //     (a cancel takes them off every list once its record is kept, below)
      const text = `Taken off ${names || "its sheet"} by ${who}${note ? ": " + note : ""}`;
      const touchedRows = new Set();   // (CLOUDALL S2, Paul 13 Nov 2026: "Everything must be on the cloud nothing can be on one computer"): the lines this change touches, written to the cloud run below
      for (const r of Orders.rows()) {
        const mineRow = plan.whole && rid && String(r.order.receiptId) === rid;
        if (!mineRow && !(r.poolIds || []).some(id => ids.has(id))) continue;
        r.poolIds = (r.poolIds || []).filter(id => !ids.has(id)); touchedRows.add(r);
        for (const j of Engrave.jobsOf(r)) { j.copies = (j.copies || []).filter(id => !ids.has(id)); if (!j.copies.length) { Engrave.items().delete(j.key); Review.remove("eng:" + j.key); } }   // (each of a pair's ears or a necklace's discs has its own job: only the one whose pieces left goes)
        if (!r.poolIds.length && r.state !== "gone") { r.state = "held"; r.hold = r.reason = text; r.heldAt = Date.now(); r.holdSeen = false; CNListActivity.touch(r,r.heldAt); }
      }
      if (cue && !cancel && rowsOfOrder(rid).some(r => r.hold)) cue.done();   // (its note: it is on hold now)
      // (a hold is recorded as held, below, and only so: removedBy/At on the piece records would have the server stamp a
      // "removed" as well, and the order's history read one from them)
      const poolRes = await Pool.update([...ids], Object.assign({ state: "abandoned", sheetId: null, setId: null }, cancel ? { removedBy: who, removedReason: "cancelled" + (note ? ": " + note : ""), removedAt: Date.now() } : { heldBy: who, heldReason: note || "on hold", heldAt: Date.now() }));
      const serverMore = serverExtra(poolRes, ids, rid);
      // (a piece only a CUT sheet lists was not taken off by the server, which leaves its row alone: it stays in the pool and in its order's line, and it is said plainly)
      const keptSay = [];
      for (const id of ((poolRes && poolRes.kept) || []).map(String).filter(id => ids.has(id))) {
        const pr = B.pool.rows.get(id) || {}, ear = sideWord(sideOfId(rid, id) || pairSideOf(id, rid));
        keptSay.push(`the ${ear ? ear + " piece" : "piece"} on ${sheetWord(pr.sheetId, pr.sheetName) || "a cut sheet"} was cut since this page loaded, so it stays`);
        ids.delete(id);
        const row = Orders.rows().find(r => id.startsWith(String(r.key) + "_")); if (row && !(row.poolIds || []).includes(id)) row.poolIds = [...(row.poolIds || []), id];
      }
      for (const id of ids) B.pool.rows.delete(id);
      // (CLOUDALL S2, Paul 13 Nov 2026: "Everything must be on the cloud nothing can be on one computer"): on any computer, the lines this change touched are written to the cloud run, stamped, so every computer (and the run's own saves) keeps them
      try { if (window.CharmNestRunFollow && CharmNestRunFollow.patchRows) await CharmNestRunFollow.patchRows([...touchedRows]); } catch (e) { console.warn("sheet window: run lines", e); toast(`Taken off, but the order's lines were not written to the cloud run yet (${e.message}): they are written at the next change`, "bad", 9000); }
      // on hold (a cancel is stamped by the server as the order is cancelled): on the order's timeline, with who
      // (no window drawn: the sheet it came off is named when it was one sheet, as the Hold of a whole order takes one sheet at a time)
      const evSheet = sheetId || (pages.length === 1 && pages[0].sheetId) || null;
      if (!cancel && rid) window.SheetEvents?.order({ type: "held", orderId: rid, id: `sw-${evSheet}-${Date.now()}`, by: who, sheetId: evSheet, sheet: names || "", text: `${text}, on hold`.slice(0, 200), data: Object.assign({ pieces: list.length, note: note || undefined }, pairData(plan)) });
      // 3 · the set: the order leaves the sheets it was on (labels are remade when each sheet is saved again)
      await dropFromSets(ids);
      if (B.run) { B.run.lines = Object.fromEntries(Orders.rows().map(Orders.lineRecord)); await RunCtl.save(B.run).catch(e => console.warn("sheet window: run lines", e)); }
      Review.syncOrderItems(); Orders.render(); Engrave.render();
      off.state = "ok"; paint();
      // 4 · each sheet written again as it now stands, with a new QR label, and read back
      for (const r of rewrite) { if (!activeCharms(r.sh).length && window.Gate && typeof Gate.dropEmpty === "function") { await Gate.dropEmpty(r.sh); r.st.state = "ok"; paint(); continue; }   // (EMPTYOK)
        // (SETREFUSAL, Paul 18 Nov 2026: "I was trying to use Remove from sheet ... It started the process but got stuck, this process can not get fucking stuck"): the sheet was written with the piece off (the cloud had it at 14:29:31), and then the set look refused to put this
        //  partial draft into an old set ("GF Draft 15 cannot go into Set 5 ... a partial sheet never joins a set"); that refusal, which is not about the removal, came back as the sheet's own "not saved to the cloud" and ended the whole removal. A refusal of a set JOIN is no failure
        //  of the removal when the cloud holds the sheet as it now stands: it is checked against the record, and said.
        try { await rewritePage(r.sh, r.st, paint); }
        catch (e) { const ok = await savedDespiteSetRefusal(r.sh, e, ids); if (!ok) throw e; r.st.state = "ok"; r.st.detail = ok.note; setNotes.push(ok.note); paint(); } }
      if (pages.length) {
        await remakeLabels(pages, labels, paint);
        letGo(pages);
        const ok = await verifySaved(rewrite.filter(r => r.st.state === "ok").map(r => ({ sh: r.sh, name: r.name, off: ids })), ids, p => p.state === "abandoned", check, paint);
        if (ok) await Pool.update([...ids], { removedVerifiedAt: Date.now() }).catch(() => {});
      }
      // every group the pieces belonged to is looked at once more: a piece of it still on a sheet that the plan did not say stays (a sheet
      // that changed while this ran) would leave a pair alone there. It is said plainly, never in silence.
      let aloneNote = serverMore.length ? `The server took ${serverMore.length === 1 ? "1 more piece" : serverMore.length + " more pieces"} of the same order off too.` : "";
      if (keptSay.length) aloneNote = (aloneNote ? aloneNote + " " : "") + keptSay.map(t => t[0].toUpperCase() + t.slice(1)).join(". ") + ".";
      if (window.PairRemove) {
        try {
          const alone = PairRemove.partnersOutside(ids, pairSrc(), whereNow).filter(p => p.where && !(plan.stay || []).some(z => z.id === p.id));
          if (alone.length) {
            const words = alone.map(p => { const sd = pairSideOf(p.id, rid); return `${sd ? "the " + PairRemove.sideWord(sd) : "a piece"} on ${p.where}`; });
            aloneNote = (aloneNote ? aloneNote + " " : "") + `Check: ${words.join(", ")} of the same ${alone.length === 1 ? "group is" : "groups are"} still on a sheet.`;
            agent({ pool: true }, "warn", `${rid || "an order"}: taken off, but ${words.join(", ")} (same pair or group) ${alone.length === 1 ? "is" : "are"} still on a sheet`);
          }
        } catch (e) { console.warn("sheet window: pair check", e); }
      }
      // 5 · a cancel: the record is kept first, then the order leaves every list
      if (cancel) {
        // (what became of it on each sheet goes on its record, as AutoCancel writes it: Orders › Cancelled reads it)
        const fates = rewrite.map(r => ({ sheet: r.name, fate: "removed", text: `taken off ${r.name}${sideTag(list.filter(o => o.sh === r.sh).map(o => o.id), rid, sideMemo)}`, ...fateExtra(list.filter(o => o.sh === r.sh).map(o => o.id), plan.groups, sideMemo) }));
        for (const o of plan.stay) if (!fates.some(f => f.sheet === o.where)) { const tg = sideTag(plan.stay.filter(z => z.where === o.where).map(z => z.id), rid, sideMemo); fates.push({ sheet: o.where, fate: "cut", text: /already cut|completed|sent to the station/.test(o.why) ? `already cut on ${o.where}${tg}: set aside` : `stays on ${o.where}${tg}: set aside once cut`, ...fateExtra(plan.stay.filter(z => z.where === o.where).map(z => z.id), plan.groups, sideMemo) }); }
        await cancelRecord(rid, { note, who, sheets: names, fates, at: pressedAt, lineInfo: lineMemo }, keep, gone, paint); if (cue) cue.done();
      }
      if (window.RunCtl) RunCtl.poke();
      const open = rewrite.some(r => r.st.state === "now");
      const fates = rewrite.filter(r => allSheets().includes(r.sh) && r.sh.placements.length).map(r => {
        const sh = r.sh, set = sh.setId && !sh.draft && window.Sets && [...(B.sets?.values?.() || [])].find(z => z.setId === sh.setId);
        return set ? `${esc(r.name)} stays in ${esc(set.name || "its set")} with a new QR label.` : `${esc(r.name)} is filling again (${fmt.pct(sh.density || 0)} full); new orders that fit go into the freed room.`;
      });
      work.state = "done";
      work.title = cancel ? `Order ${rid} cancelled` : open ? "Taken off · a sheet is still saving" : "Taken off";
      work.note = fates.join(" ") + (cancel ? ` The record is under Orders › Cancelled.` : rid && rowsOfOrder(rid).some(r => r.hold) ? ` Order ${esc(rid)} is under On hold.` : "") +
        (plan.stay.length ? ` ${plan.stay.length === 1 ? "1 piece" : plan.stay.length + " pieces"} stayed (${esc(plan.stay.map(o => o.where + ": " + o.why).join("; "))})${cancel ? ": set them aside once cut" : ""}.` : "") +
        ((plan.pairNotes || []).length ? ` ${esc(plan.pairNotes.join(" "))}` : "") + (aloneNote ? ` ${esc(aloneNote)}` : "");
      if (setNotes.length) work.note += ` ${esc(setNotes.join("; "))}.`;
      if (cue) cue.end();
      paint(); endFlow(work);
      // (REFILL, Paul 11 Nov 2026: "when a user removes a given piece from a sheet ... another piece is found to take its place on that particular sheet and taken from a newer In process sheet
      //  to fill the empty gap"): the room freed on a draft sheet still filling is filled at once, as Hold did (holdKit.fill): the orders waiting for a sheet first, oldest first, then an order
      //  moved, verified, from a newer filling sheet of the same metal. (TAKEOFFSOLID G5, Paul, 15 Nov 2026: this said a sheet of a released set is never changed here, but a SINGLE piece taken off fills even a sheet in a formed set, as he asked on 13 Nov, "released sheets too"; only a WHOLE order taken off a sheet of a formed set leaves that sheet as it is (the condition below). The comment is what changed, not the behaviour.)
      if (!opt.noFill) for (const sh of pages) {
        // (FILLSAID, Paul 15 Nov 2026: "the system should automatically try to fill the empty space with another piece from the available draft sheets of the same colour"): the fill was tried in silence: what it did, or why the spot stays empty, is now SAID
        const say = (text, tone) => { try { (window.CN && typeof CN.toast === "function" ? CN.toast : typeof toast === "function" ? toast : () => {})(text, tone || "", 9000); } catch (_) {} try { window.CN && CN.agent && CN.agent({ metal: sh.metal }, tone === "bad" ? "warn" : "info", text); } catch (_) {} };
        const nm = (() => { try { return holdKit.word(sh); } catch (_) { return sh.fileBase || "the sheet"; } })();
        try { const single = !plan.whole; if (single) await openDrafts(sh);
          if (!allSheets().includes(sh) || !(sh.placements || []).length) { /* the sheet is empty or gone: nothing to fill */ }
          else if (!holdKit.fillable(sh)) say(`${nm}: the freed spot stays empty (${sh.metal === "rose" ? "a Rose Gold sheet is never filled from another sheet" : sh.rosePlan || sh.roseProtected ? "this sheet has a cut line drawn" : "this sheet can no longer change"})`);
          else if (!(single || !(sh.setId && !sh.draft))) { /* a whole order taken off a sheet of a set: the set's sheet is not changed further */ }
          else if (!holdKit.freed(sh.sheetId)) { /* no spot was freed */ }
          else { const fr = await holdKit.fill(sh, who, { skip: rid ? [rid] : [], avoid: pages.filter(p => p !== sh).map(p => p.sheetId), only: single ? "draftSingle" : "" });
            if (fr && fr.placed) say(`${nm}: the freed spot was filled with ${fr.placed === 1 ? "a piece" : fr.placed + " pieces"} from a draft sheet`, "ok");
            else say(`${nm}: no ${single ? "one-piece order on a draft sheet" : "waiting or draft order"} fits the freed spot: it stays empty`); }
        } catch (e) { console.warn("sheet window: refill", e); say(`${nm}: the freed spot could not be filled: ${(e && e.message) || e}`, "bad"); } }   // (CLOUDALL C4, Paul 13 Nov 2026: "The Take of Sheet function is not working. Remember, only the actual charm selected should be removed ... replaced from a draft sheet with a piece that fits ... only from a single piece order"; "It doesn't matter which computer is doing that"): one charm taken off: its spot is filled only from a draft sheet, by a piece of a one-piece order, released sheets too
      if (sheetId && W.id === sheetId && W.dlg.open) open2(sheetId);
    } catch (e) {
      for (const st of work.steps) doneStep(st);
      letGo(pages);
      if (!changed) {   // nothing came off: the room it would have freed is not free
        for (const o of list) { const y = W.byPool.get(o.id); if (y) y.gone = false; }
        const mine = g => ids.has(g.x.poolId || (g.x.c && g.x.c.poolId));
        for (const id of new Set([sheetId, ...pages.map(sh => sh.sheetId)].filter(Boolean))) setFreed(id, (FREED.get(id) || []).filter(g => !mine(g)));
        W.freed = W.freed.filter(g => !mine(g));
      }
      if (cue) cue.fail();   // (a row that did not go comes back into its list)
      work.state = "failed"; work.title = cancel ? "Not cancelled" : "Not everything came off";
      work.note = esc(e.message) + (!changed ? "." : cancel ? ". The order is under On hold; cancel it from there." : ". Pieces already taken off stay off; the sheet window shows the sheet as saved now.");
      paint(); endFlow(work);
      if (sheetId && W.id === sheetId && W.dlg.open) open2(sheetId);
      throw e;
    }
  }
  // the sheet as it is saved now, with the room the pieces freed marked on it
  function open2(id) { return open(id, { keepWork: true, keepSet: false }); }
  // the pieces leave the set records that list them (the labels are remade when each sheet is saved again)
  async function dropFromSets(ids) {
    for (const set of [...(B.sets?.values?.() || [])]) {
      let touched = false;
      for (const [k, o] of Object.entries(set.orders || {})) {
        if (Array.isArray(o.lines)) { for (const l of o.lines) { const n0 = (l.copies || []).length; l.copies = (l.copies || []).filter(c => !ids.has(c.poolId)); touched = touched || l.copies.length !== n0; } o.lines = o.lines.filter(l => l.copies.length); if (!o.lines.length && touched) delete set.orders[k]; continue; }
        let hit = false;
        for (const [tx, l] of Object.entries(o.lines || {})) { const n0 = (l.copies || []).length; l.copies = (l.copies || []).filter(c => !ids.has(c.poolId)); if (l.copies.length !== n0) hit = true; if (!l.copies.length && hit) delete o.lines[tx]; }
        if (hit) { touched = true; if (!Object.keys(o.lines || {}).length) delete set.orders[k]; }
      }
      if (touched) await Sets.save(set).catch(e => console.warn("sheet window: set record", e));
    }
  }

  /* ── cancelled orders: kept as a record (Charm_Nest_Cancelled), taken off every list, left out of every later pull ── */
  const Cancelled = window.Cancelled = (() => {
    let ids = new Set(), at = 0, loading = null, list = null;
    const mineAt = new Map();                                       // orderId → when this screen cancelled it (its own flight)
    const fresh = new Map();                                        // cancels seen live → when: marked once when their row is drawn
    // ids learned between two reads (AutoCancel's newest records, a cancel made here): a read that set out before them
    // does not take them back out
    const learned = new Map();
    // and the other way: orders restored here → when the restore was done. A read that set out before it (the orders check's
    // ids, the list, AutoCancel's newest records) does not bring them back in, count them or fly them in as a new cancel
    const restored = new Map(), restoredAt = rid => restored.get(String(rid)) || 0;
    /* The whole set is read once; after it only the records written since (cancelList after: a few reads a check, not up
       to 5000). A restore deletes its record, which that read cannot see: when the collection holds fewer than is known
       here (its total, against what the whole read left out past 5000), the whole set is read again. A server that
       answers no cursor is read whole each time, as before. */
    let cursor = null, beyond = 0;
    /* FC3b (cost): the placement feed forces this read every 2.5 s per open tab, and each one was a query plus a count() (4 to 7 reads) to
       learn that nothing was written. Every writer of a cancel record raises ONE counter in its own commit (Charm_Nest_Rev/cancel), the
       answer carries it (`gen`), and the next ask sends it back (`ifGen`): a counter that has not moved is `unchanged` for one read and
       no record is read, so a cancel made anywhere shows as fast as before (the counter moved: the records written since are read at
       once) and an idle tab costs about a fifth. A write nothing raised the counter for (an edit by hand in the console, a restore
       made outside the app) shows at the next deep read: the ask goes without ifGen at least every GEN_DEEP, and that read counts the
       records, which finds a restore as it always did. No gen (the sandbox, an older server, a failed read) is the read in full. */
    const GEN_DEEP = 60000;
    let gen = null, genAt = 0;                                      // the cloud's cancel counter at the last answer, and when the page last read in full (without ifGen)
    async function readNew() {
      let c = cursor, add = [];
      for (let i = 0; i < 5; i++) {
        const ask = { op: "cancelList", idsOnly: true, after: c, limit: 500, wantGen: true };
        if (i === 0 && gen != null && Date.now() - genAt < GEN_DEEP) ask.ifGen = gen;
        const r = await api("charmNestLibrary", ask, { quiet: true });
        if (!r.cursor) return null;
        if (r.unchanged && ask.ifGen != null && r.gen === ask.ifGen) return { add: [], cursor: c };   // (the counter has not moved: nothing was written, nothing was restored)
        if (i === 0) { gen = r.gen != null ? r.gen : null; genAt = Date.now(); }                     // (a read in full: its gen is the one to send next)
        add = add.concat((r.ids || []).map(String)); c = r.cursor;
        if (!r.more) return +r.total - new Set([...ids, ...add]).size === beyond ? { add, cursor: c } : null;
      }
      return { add, cursor: c };   // (more than 2500 at once: the rest at the next read, from where this one stopped)
    }
    /* COST (Oct 2026): every page load read the whole set (idsOnly track: the collection, up to 5000, about 300 reads and growing). What the
       last read left is kept on this computer per workspace (the ids, the cursor, how many were left out past 5000), so a reload asks only for
       what was written after the cursor, with the count, exactly as a check does: a restore made meanwhile (its record deleted) shows as a
       collection that holds fewer than is known, and the whole set is read again. Nothing kept, or storage that throws: the whole read, as before. */
    const STORE = () => "cn.cancelIds.v1:" + (typeof WORKSPACE_SANDBOX !== "undefined" && WORKSPACE_SANDBOX ? "sandbox" : "production");
    let stored = "";
    function keep() {
      try {
        if (!cursor) { localStorage.removeItem(STORE()); stored = ""; return; }
        const mark = JSON.stringify(cursor) + "|" + ids.size + "|" + beyond; if (mark === stored) return;
        localStorage.setItem(STORE(), JSON.stringify({ cursor, beyond, ids: [...ids], at: Date.now() })); stored = mark;
      } catch (_) { /* the next page load reads the whole set */ }
    }
    function kept() {
      try {
        const s = JSON.parse(localStorage.getItem(STORE()) || "null"), c = s && s.cursor;
        if (!c || !(+c.s > 0) || !(+c.n >= 0) || !c.id || !Array.isArray(s.ids) || !(+s.beyond >= 0) || !(Date.now() - +s.at < 30 * 86400000)) return null;
        return { cursor: { s: +c.s, n: +c.n, id: String(c.id) }, beyond: +s.beyond, ids: new Set(s.ids.map(String)) };
      } catch (_) { return null; }
    }
    function load(force) {
      if (loading) return loading;
      if (!force && at && Date.now() - at < 60000) return Promise.resolve(ids);
      const t0 = Date.now();
      // (the first read of this page starts from what the last one kept: only what was written after its cursor is read)
      const seed = !at && !cursor ? kept() : null;
      if (seed) { ids = seed.ids; cursor = seed.cursor; beyond = seed.beyond; }
      loading = (cursor ? readNew() : Promise.resolve(null))
        .then(n => n || api("charmNestLibrary", { op: "cancelList", idsOnly: true, track: true, wantGen: true }, { quiet: true }).then(r => { gen = r && r.gen != null ? r.gen : null; genAt = Date.now(); return r; }))
        .then(r => {
          const was = at ? ids : null;
          if (r.add) { ids = new Set(ids); for (const id of r.add) if (!(restoredAt(id) >= t0)) ids.add(id); cursor = r.cursor; }
          else { ids = new Set((r.ids || []).map(String)); beyond = +r.total - ids.size; cursor = r.cursor && beyond >= 0 ? r.cursor : null; }
          for (const [id, t] of learned) { if (t >= t0) ids.add(id); else if (Date.now() - t > 600000) learned.delete(id); }
          for (const [id, t] of restored) { if (t >= t0) ids.delete(id); else if (Date.now() - t > 600000) restored.delete(id); }
          at = Date.now(); keep(); if (was) arrived([...ids].filter(id => !was.has(id))); return ids;
        })
        // (never read yet: the orders check waits, so a cancelled order cannot come back in; read once, the last list stands)
        .catch(e => { console.warn("cancelled orders", e.message); if (!at) { if (seed) { ids = new Set(); cursor = null; beyond = 0; } throw new Error(`the cancelled orders could not be read (${e.message})`); } return ids; })
        .finally(() => { loading = null; });
      return loading;
    }
    const has = rid => ids.has(String(rid));
    /* The records, newest first, read a page at a time (the library's newest 200, then up to its 500): the list is drawn
       from what was read and read again behind it when it is a minute old, so a search or a redraw never waits. */
    const PAGE = 200, MAX = 500;
    let asked = PAGE, more = false, listAt = 0, reading = null, activityKey="";
    const extra = new Map();                                        // older ones looked up by number (cancelCheck)
    const sortList = () => list.sort((a, b) => (+b.at || 0) - (+a.at || 0));
    const recordOf = rid => (list || []).find(c => String(c.orderId) === String(rid)) || null;
    function history(n) {
      if (n) asked = Math.min(MAX, Math.max(asked, n));
      if (reading) return reading;
      const t0 = Date.now(), requested=CNListActivity.key("orders");
      reading = api("charmNestLibrary", { op: "cancelList", ...CNListActivity.state("orders"), limit: asked }, { quiet: true }).then(r => {
        const got = (r.list || []).filter(c => !(restoredAt(c.orderId) >= t0)), first = !list && !at, known = new Set([...ids, ...(list || []).map(c => String(c.orderId))]);
        list = got.slice(); more = !!r.truncated; listAt = Date.now();
        for (const [rid, c] of extra) if (!list.some(x => String(x.orderId) === rid)) list.push(c);
        sortList();
        for (const c of got) ids.add(String(c.orderId));
        if (!first) arrived(got.map(c => String(c.orderId)).filter(rid => !known.has(rid)));
        return list;
      }).finally(() => { reading = null; if(requested!==CNListActivity.key("orders")){listAt=0;history().then(()=>paint(),()=>{});} });
      return reading;
    }
    /** One older order by its number, beyond the pages read: what the stations' check knows of it (no buyer or lines). */
    async function lookup(rid) {
      const r = await api("charmNestLibrary", { op: "cancelCheck", orderIds: [String(rid)] }, { quiet: true });
      const x = r && r.cancelled && r.cancelled[rid]; if (!x) return null;
      const c = Object.assign({ orderId: String(rid) }, x); extra.set(String(rid), c);
      if (list && !recordOf(rid)) { list.push(c); sortList(); }
      return c;
    }
    /** New cancels seen live (not this screen's own, which fly from its sheet window): the Orders tab shows them come in.
     *  Their records say who cancelled them; read once, never waited on by the orders check. */
    function arrived(rids) {
      rids = rids.filter(rid => !(mineAt.get(rid) > Date.now() - 120000)); if (!rids.length) return;
      listAt = 0; for (const rid of rids.slice(0, 6)) fresh.set(rid, Date.now());   // (a burst marks only its first few)
      const tell = () => { try { if (window.Orders && Orders.cancelArrived) Orders.cancelArrived(rids.map(rid => { const c = recordOf(rid) || { orderId: rid }; return { orderId: rid, etsy: isEtsy(c), by: c.by || "" }; })); } catch (e) { console.warn("cancelled orders: arrival", e); } };
      if (rids.every(recordOf)) tell(); else history().then(tell, tell);
    }
    // (INSTANT, Paul 23 Nov 2026: cancelled, or not any more, on this screen at the press; the cloud keeps it behind the screen, and one it refuses is put back as it was)
    async function put(rec) {
      const rid = String(rec.orderId), had = ids.has(rid), now = !had && !!(window.CNViewer && CNViewer.on()); mineAt.set(rid, Date.now()); if (now) { ids.add(rid); learned.set(rid, Date.now()); }
      let r; try { r = await api("charmNestLibrary", Object.assign({ op: "cancelPut" }, rec), { quiet: true }); } catch (e) { if (now) { ids.delete(rid); learned.delete(rid); } throw e; }
      ids.add(rid); learned.set(rid, Date.now());
      // the record as kept goes at the top of what was read; the next reading confirms it
      if (list) { list = list.filter(c => String(c.orderId) !== rid); list.unshift((r && r.record) || Object.assign({ orderId: rid, by: rec.by, why: rec.why, at: Date.now() }, rec.record || {})); listAt = 0; }
      return r;
    }
    async function restore(rid, by) { const had = ids.has(String(rid)); ids.delete(String(rid)); restored.set(String(rid), Date.now()); try { await api("charmNestLibrary", { op: "cancelRestore", orderId: String(rid), by: String(by || whoAmI() || "") }, { quiet: true }); } catch (e) { restored.delete(String(rid)); if (had) ids.add(String(rid)); Orders.render(); throw e; } window.AutoCancel?.forget?.(rid); try { window.CharmNestReviewMark?.uncancel?.(rid, { by: String(by || whoAmI() || "") })?.then?.(r => { if (r && !r.ok) console.warn("Cancel Order seal: undo not kept in the cloud", rid, r.error); }); } catch (_) {}   /* (SEALCANCEL, Paul 20 Oct 2026: undone, the ORDER CANCELLED seal is marked undone and no longer shows; its other seals stay) */ ids.delete(String(rid)); learned.delete(String(rid)); extra.delete(String(rid)); if (list) list = list.filter(c => String(c.orderId) !== String(rid)); revive(String(rid)); }
    /** The order's lines AutoCancel kept marked gone (a piece stayed on a cut or released sheet) are in play again: the
     *  arrivals' merge keeps a row it already has and the orders check skips gone ones, so they stayed gone for good. A
     *  line whose pieces are all on sheets goes back to where they are (Pool.settle); the rest wait in line, and the next
     *  orders check reads them against Etsy's open list like any other line. A line gone for another reason stays gone. */
    function revive(rid) {
      if (!window.Orders) return;
      let n = 0;
      for (const r of Orders.rows()) if (String(r.order.receiptId) === rid && r.state === "gone" && /^cancelled (on Etsy|by )/.test(r.reason || "")) {
        CNListActivity.touch(r); if (window.Pool && Pool.onSheets(r)) Pool.settle(r); else { r.state = "pulled"; r.reason = null; }
        n++;
      }
      if (!n) return;
      try { Orders.interpretAll(); Orders.render(); } catch (e) { console.warn("cancelled orders: restore", e); }
      if (window.B && B.run && window.RunCtl) RunCtl.save().catch(e => console.warn("cancelled orders: restore saved with the run's next change", e.message));
    }
    /** Ids read elsewhere (AutoCancel's newest records) join the cache at once, and come into the Cancelled tab as any
     *  cancel seen live does; returns how many were new to it. */
    function absorb(more) {
      const now = Date.now(), fresh1 = [];
      for (const x of more || []) { const id = String(x); if (now - restoredAt(id) < 60000) continue; if (!ids.has(id)) { ids.add(id); fresh1.push(id); } learned.set(id, now); }   // (a read at most a minute old: from before a restore)
      if (fresh1.length && at) arrived(fresh1);
      return fresh1.length;
    }

    /* ── the Orders tab's Cancelled list (Paul, 28 Sep, A5): every cancelled order, newest first. A row: the order, its
       buyer and lines, who cancelled it (Etsy, or a person by name) and when, why, and what happened on each sheet it was
       on. A click opens the order view; a person's cancel can be restored (an inline confirm, never a pop-up); Etsy's
       cannot. The tab's search box narrows it (order, buyer, SKU); 200 rows are drawn at a time. ── */
    const isEtsy = c => String(c.source || "").toLowerCase() === "etsy" || (!c.source && /^etsy$/i.test(String(c.by || "")));
    const when = t => t ? new Date(t).toLocaleString(undefined, { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" }) : "";
    /** What happened on each sheet the order was on: taken off one not cut yet, or set aside on one already cut. Read from
     *  `fates` ([{ sheet, fate|state|what, text }], "cut"/"closed"/"aside" meaning already cut) or `cutSheets`, then
     *  `sheets` (the ones it was taken off; a name saying "cut" was already cut). */
    function fatesOf(c) {
      const out = [], seen = new Set(), cutWord = s => /cut|closed|aside|laser|kept/i.test(s) && !/uncut|not.?cut/i.test(s);
      const add = (sheet, cut, text) => {
        sheet = String(sheet || "").trim(); if (!sheet && !text) return;
        const k = sheet.toLowerCase(); if (k && seen.has(k)) return; if (k) seen.add(k);
        out.push({ cut: !!cut, text: text || (cut ? `already cut on ${sheet}: set aside` : `taken off ${sheet}`) });
      };
      for (const f of [].concat(c.fates || c.sheetFates || [])) {
        if (!f) continue;
        if (typeof f === "string") { add(f.replace(/\s*[:(].*$/, ""), cutWord(f)); continue; }
        const how = String(f.fate || f.state || f.what || f.action || "");
        add(f.sheet || f.sheetName || f.label || f.name || f.sheetId, f.cut === true || f.closed === true || cutWord(how), f.text ? String(f.text) : "");
      }
      for (const s of [].concat(c.cutSheets || [])) add(s, true);
      for (const s of c.sheets || []) { const str = String(s || ""), cut = /\b(cut|set aside)\b/i.test(str); add(cut ? str.replace(/\s*[:(—–-]+\s*(already\s+)?(cut|set aside).*$/i, "") || str : str, cut); }
      return out;
    }
    const matches = (c, q) => {
      if (!q) return true; q = q.toLowerCase();
      if (String(c.orderId).includes(q.replace(/^#/, ""))) return true;
      if (String(c.buyer || "").toLowerCase().includes(q)) return true;
      return (c.lines || []).some(l => String(l.sku || "").toLowerCase().includes(q) || String(l.title || "").toLowerCase().includes(q));
    };
    /** The seals the order's pieces earned before it was cancelled (completed by hand, printed): kept for good, so they stay on
     *  its card (Paul, 29 Sep and 5 Oct: a cancel never takes a seal away). The same small seals as the Orders list. */
    /* (SEALTRAVEL, Paul 20 Oct 2026: "Print QR label and Cancel Order can be part of the same order, so both those seals would have to travel with a given order until that order's eventual conclusion"): EVERY seal the order
       collected, by kind (CNSealTravel: its QR prints and Complete Order as before, Release Hold, ORDER CANCELLED, Sent to Sheet, any kind to come), from the custom records, the order's Review document and this cancel record. { sig, html } */
    const sealsOf = (rid, c) => { try { const T = window.CNSealTravel; if (!T || !window.Seal) return null; const recs = T.of(rid, undefined, c); return recs.length ? { sig: T.sig(recs), html: T.html(recs, { size: 28 }) } : null; } catch (_) { return null; } };
    function rowHtml(c, openable) {
      const etsy = isEtsy(c), rid = String(c.orderId), fates = fatesOf(c), lines = c.lines || [], seals = sealsOf(rid, c);
      const why = String(c.why || "").trim();
      // Etsy says the order is cancelled: its own record, or one noted on a person's cancel. Never restored here (the
      // stations read this record; "Fully Refunded" is not a cancel on its own, so that one can be restored)
      const etsyX = /cancel/i.test(c.etsyStatus || (etsy ? "cancel" : ""));
      return `<div class="cxId"><b class="mono">${esc(rid)}</b><span>${esc(c.buyer || "")}</span></div>
        <div class="cxWhat">${lines.map(l => `<span class="mono" title="${esc(l.title || "")}">${esc(l.sku || "no SKU")}${l.quantity > 1 ? ` ×${l.quantity}` : ""}</span>`).join("") || `<i>no pieces kept</i>`}</div>
        <div class="cxWhy"><div class="cxWho"><span class="cxBadge ${etsy ? "etsy" : "person"}">${etsy ? "Cancelled on Etsy" : `Cancelled by ${esc(c.by || "someone")}`}</span>${!etsy && etsyX ? `<span class="cxBadge etsy">Cancelled on Etsy too</span>` : ""}<time datetime="${c.at ? new Date(+c.at).toISOString() : ""}">${esc(when(+c.at))}</time></div>
          <div class="cxReason${why ? "" : " none"}">${why ? esc(why) : etsy ? "Etsy gave no reason" : "No reason given"}</div>
          ${fates.length ? `<div class="cxFates">${fates.map(f => `<span class="${f.cut ? "cut" : "off"}">${esc(f.text)}</span>`).join("")}</div>` : ""}${seals ? `<div class="cxSeals">${seals.html}</div>` : ""}</div>
        <div class="cxAct">${etsyX ? "" : `<button class="btn ghost sm" type="button" data-cx="restore" title="Bring the order back: it returns with the next orders check if it is still open on Etsy">Restore</button>`}${openable ? `<span class="cxGo" aria-hidden="true">›</span>` : ""}</div>`;
    }
    const nodes = new Map();                                        // orderId → { stamp, node }: rows kept, like the Orders list's
    let want = null, drawnKey = null, limit = PAGE;
    const missed = new Map();                                       // older ones looked up and not read → { msg, at } (msg "": none kept)
    const WAIT = `<div class="cxWait"><span class="owSpin"></span>Reading the cancelled orders…</div>`;
    /** Draws the list into the Orders tab's body (host), with the tab's search (opts.q) and "Show"'s order (opts.focus);
     *  opts.live says the pile is still the one shown, opts.clear lets go of the search. Never waits on the library. */
    function renderInto(host, onChange, opts) {
      opts = opts || {};
      want = { host, onChange, q: String(opts.q || "").trim(), focus: opts.focus ? String(opts.focus) : "", live: opts.live || (() => host.isConnected), clear: opts.clear || null };
      const w = want, redraw = () => paint();
      const nextActivity=CNListActivity.key("orders");if(activityKey!==nextActivity){activityKey=nextActivity;listAt=0;asked=PAGE;history().then(redraw,()=>{});}   // (paint draws the latest request, while its pile is still the one shown)
      if (!list) {
        if (!host.querySelector(":scope > .cxWrap")) host.innerHTML = WAIT;
        history().then(redraw, e => { if (want !== w || !w.live()) return; host.innerHTML = `<div class="libEmpty">The cancelled orders could not be read: ${esc(e.message)}<button class="btn ghost sm" type="button" data-cx="retry">Try again</button></div>`; host.querySelector("[data-cx=retry]").onclick = () => renderInto(host, onChange, opts); });
        return;
      }
      if (Date.now() - listAt > 60000) history().then(redraw, e => console.warn("cancelled orders", e.message));
      // an order asked for by number and not among the pages read: looked up on its own
      const f = w.focus || (/^\d{6,}$/.test(w.q) ? w.q : "");
      if (f && missed.has(f) && Date.now() - missed.get(f).at > 30000) missed.delete(f);
      if (f && !recordOf(f) && ids.has(f) && !extra.has(f) && !missed.has(f)) lookup(f).then(c => { if (!c) missed.set(f, { msg: "", at: Date.now() }); redraw(); }, e => { missed.set(f, { msg: e.message || "no answer", at: Date.now() }); redraw(); });
      paint();
    }
    function paint() {
      const w = want; if (!w || !list || !w.live()) return;
      const host = w.host, view = !!(window.OrderWin && typeof OrderWin.openOrder === "function");
      // (before the order view there is: only an order still in the pull opens, in its order window)
      const pulled = view ? null : new Set(window.Orders ? Orders.rows().map(r => String(r.order.receiptId)) : []);
      let wrap = host.querySelector(":scope > .cxWrap");
      if (!wrap) { host.innerHTML = ""; wrap = h("div", "cxWrap", `<div class="cxSum" role="status"></div><div class="cxList"></div><div class="cxFoot"></div>`); host.appendChild(wrap); drawnKey = null; }
      const same = drawnKey === w.q+CNListActivity.key("orders"); if (!same) limit = PAGE;
      const rows = CNListActivity.select("orders",list.filter(c => matches(c, w.q)));
      if (w.focus) { const i = rows.findIndex(c => String(c.orderId) === w.focus); if (i >= limit) limit = Math.ceil((i + 1) / PAGE) * PAGE; }
      const shown = rows.slice(0, limit), listEl = wrap.querySelector(".cxList"), sum = wrap.querySelector(".cxSum"), foot = wrap.querySelector(".cxFoot");
      const total = Math.max(ids.size, list.length), etsyN = list.filter(isEtsy).length;
      sum.innerHTML = w.q ? `<b>${rows.length}</b> of ${list.length} match “${esc(w.q)}”`
        : `<b>${total}</b> cancelled order${total === 1 ? "" : "s"} · ${CNListActivity.state("orders").direction==='asc'?'oldest':'newest'} first${!more && list.length ? `<span class="cxLegend"><span><i class="cxDot etsy"></i>${etsyN} on Etsy</span><span><i class="cxDot person"></i>${list.length - etsyN} by a person</span></span>` : ""}`;
      // the rows: kept by order, rebuilt only when what they show changed
      const out = [];
      for (const c of shown) {
        const rid = String(c.orderId), openable = view || pulled.has(rid), sl = sealsOf(rid, c), stamp = JSON.stringify([c, openable, sl && sl.sig]); let e = nodes.get(rid);
        if (!e || e.stamp !== stamp) {
          const node = h("div", "cxRow" + (openable ? " open" : "") + (isEtsy(c) ? " etsy" : ""), rowHtml(c, openable));
          node.dataset.rid = rid; node.dataset.mkey = "cx:" + rid;
          if (openable) { node.setAttribute("role", "button"); node.tabIndex = 0; node.title = `Open order ${rid}`; }
          wire(node, c);
          if (e && e.node.isConnected) e.node.replaceWith(node);
          e = { stamp, node }; nodes.set(rid, e);
        }
        out.push(e.node);
      }
      { const keep = new Set(list.map(c => String(c.orderId))); for (const rid of [...nodes.keys()]) if (!keep.has(rid)) nodes.delete(rid); }
      if (!rows.length) {
        const f = w.focus || (/^\d{6,}$/.test(w.q) ? w.q : ""), miss = f ? missed.get(f) : null;
        const busy = reading || (f && !recordOf(f) && ids.has(f) && !miss);
        const empty = busy ? h("div", "cxWait", `<span class="owSpin"></span>Reading the cancelled orders…`)
          : miss && miss.msg ? h("div", "libEmpty cxEmpty", `<span>Order ${esc(f)} is cancelled, but its record could not be read: ${esc(miss.msg)}</span><button class="btn ghost sm" type="button" data-cx="retry">Try again</button>`)
          : w.q ? h("div", "libEmpty cxEmpty", `<span>No cancelled order matches “${esc(w.q)}”.</span>${w.clear ? `<button class="btn ghost sm" type="button" data-cx="all">Show every cancelled order</button>` : ""}`)
          : h("div", "libEmpty cxEmpty", `<span>No order has been cancelled.</span><small>An order Etsy cancels, or one a person cancels from a sheet or the On hold list, is kept here.</small>`);
        empty.dataset.mkey = "cxEmpty"; const all = empty.querySelector("[data-cx=all]"); if (all) all.onclick = () => w.clear();
        const again = empty.querySelector("[data-cx=retry]"); if (again) again.onclick = () => { missed.delete(f); renderInto(w.host, w.onChange, { q: w.q, focus: w.focus, live: w.live, clear: w.clear }); };
        out.push(empty);
      }
      const at0 = host.scrollTop;
      if (window.Motion) Motion.reconcile(listEl, out, { animate: same, clip: host }); else { listEl.replaceChildren(...out); }
      host.scrollTop = at0;
      // a view drawn afresh (the pile opened, another search): its rows come in softly, one after another
      if (!same && !still()) out.slice(0, 14).forEach((n, i) => { n.classList.remove("cxIn"); void n.offsetWidth; n.style.setProperty("--i", i); n.classList.add("cxIn"); n.addEventListener("animationend", () => n.classList.remove("cxIn"), { once: true }); });
      drawnKey = w.q+CNListActivity.key("orders");
      for (const n of out) if (fresh.has(n.dataset.rid)) { const t = fresh.get(n.dataset.rid); fresh.delete(n.dataset.rid); if (Date.now() - t > 600000) continue; n.classList.remove("mFound"); void n.offsetWidth; n.classList.add("mFound"); setTimeout(() => n.classList.remove("mFound"), 2600); }
      // more: the rest of what was read, then older pages from the library, up to its newest 500
      foot.innerHTML = "";
      if (shown.length < rows.length) { const b = h("button", "btn ghost listMore", `Show more · ${shown.length} of ${rows.length}`); b.type = "button"; b.onclick = () => { limit += PAGE; paint(); }; foot.appendChild(b); }
      else if (more && asked < MAX) {
        const b = h("button", "btn ghost listMore", w.q ? `Search older cancelled orders` : `Show older cancelled orders`); b.type = "button";
        b.onclick = () => { b.disabled = true; b.innerHTML = `<span class="owSpin"></span>Reading older cancelled orders…`; limit = Math.max(limit, shown.length + PAGE); history(asked + PAGE).then(() => paint(), e => { b.disabled = false; b.textContent = "Try again"; toast("Older cancelled orders not read: " + e.message, "bad", 6000); }); };
        foot.appendChild(b);
      } else if (more) foot.appendChild(h("div", "cxMore", `The ${list.length} newest are listed. Search an order number to find an older one.`));
    }
    function openRow(node, c) {
      const rid = String(c.orderId);
      if (window.OrderWin && typeof OrderWin.openOrder === "function") { try { OrderWin.openOrder(rid, { from: node }); } catch (e) { toast(`Order ${rid} did not open: ${e.message}`, "bad", 6000); } return; }
      const r = window.Orders && Orders.rows().find(x => String(x.order.receiptId) === rid);
      if (r && window.OrderWin) OrderWin.open(r.key);
    }
    function wire(node, c) {
      node.onclick = e => { if (e.target.closest("button,a,input")) return; if (node.classList.contains("open")) openRow(node, c); };
      node.onkeydown = e => { if (e.target === node && (e.key === "Enter" || e.key === " ")) { e.preventDefault(); if (node.classList.contains("open")) openRow(node, c); } };
      const rb = node.querySelector("[data-cx=restore]"); if (rb) rb.onclick = e => { e.stopPropagation(); ask(node, c); };
    }
    /** Restore asks once, in the row itself (a bar laid over its right end, so nothing in the row moves): Restore again
     *  brings it back; Keep, Esc, a click elsewhere or 12 s leave it as it is. */
    function ask(node, c) {
      const rid = String(c.orderId); if (node.classList.contains("asking")) return;
      // (who restored it goes on the order's timeline: a screen with no name saved asks for it here, as a take-off does)
      const bar = h("div", "cxAskBar", `<span class="cxAsk">Bring it back?</span>${whoAmI() || empGated() ? "" : `<input class="swNote" type="text" maxlength="40" autocomplete="name" spellcheck="false" placeholder="Your name" aria-label="Your name, kept with the restore">`}<button class="btn sm" type="button" data-cx="yes" title="Restore order ${esc(rid)}: it returns with the next orders check if it is still open on Etsy">Restore</button><button class="btn ghost sm" type="button" data-cx="no">Keep</button>`);
      node.classList.add("asking"); node.appendChild(bar);
      animate(bar, [{ opacity: 0, transform: "translateX(10px)" }, { opacity: 1, transform: "none" }], 220);
      let t = 0;
      const back = () => { clearTimeout(t); document.removeEventListener("pointerdown", away, true); if (!node.classList.contains("asking")) return; node.classList.remove("asking"); bar.inert = true; for (const x of bar.querySelectorAll("[data-cx]")) x.removeAttribute("data-cx"); animate(bar, [{ opacity: 1 }, { opacity: 0, transform: "translateX(10px)" }], 160).then(() => bar.remove()); };
      const away = e => { if (!node.contains(e.target) && !(e.target && e.target.closest && e.target.closest(".cnNameBar"))) back(); };   // (EMPNUM: a press in the Employee Number bar Restore opened is not a press away)
      document.addEventListener("pointerdown", away, true); t = setTimeout(back, 12000);
      bar.querySelector("[data-cx=no]").onclick = e => { e.stopPropagation(); back(); node.focus && node.focus(); };
      bar.onclick = e => e.stopPropagation();
      bar.onkeydown = e => { if (e.key === "Escape") { e.preventDefault(); e.stopPropagation(); back(); } };
      const yes = bar.querySelector("[data-cx=yes]"), inp = bar.querySelector("input");
      if (inp) { inp.style.flex = "0 0 130px"; inp.style.width = "130px"; inp.oninput = () => clearTimeout(t); inp.onkeydown = e => { if (e.key === "Enter") { e.preventDefault(); yes.click(); } }; }
      requestAnimationFrame(() => (inp || yes).focus());
      yes.onclick = e => {
        e.stopPropagation(); let who = whoAmI();
        if (!who && empGated()) { clearTimeout(t); Promise.resolve(window.CNEmployee && CNEmployee.need ? CNEmployee.need("Kept with the restore, and with your work today.") : "").then(n => { if (n && whoAmI() && yes.isConnected) yes.click(); }, () => {}); return; }   // (EMPNUM: the number, never a typed name)
        if (!who && inp) { who = inp.value.trim(); if (!who) { inp.focus(); return; } if (window.B) { B.employee = who; who = whoAmI(); if (!who) return; } else try { localStorage.setItem("cn.employee", who); } catch (_) {} }   // (through the one setter: the tidied name)
        clearTimeout(t); document.removeEventListener("pointerdown", away, true); inp?.remove(); doRestore(node, c, yes, back, who);
      };
    }
    async function doRestore(row, c, b, back, who) {
      const rid = String(c.orderId), w = want;
      const kept = restore(rid, who);   // (INSTANT: the row goes now; a restore the cloud refuses brings it back)
      kept.catch(e => { toast("Not restored: " + e.message, "bad", 7000); paint(); });
      try {
        nodes.delete(rid);
        agent({ bridge: true }, "DS", `Order ${rid} restored by ${whoAmI() || "someone"}: it comes back with the next orders check if it is still open on Etsy`);
        // where it goes, seen going (Paul, 27 Sep): a copy lifts off toward Open Orders, slowly enough to follow (~700 ms), the
        // rows below close up, and a note under Open Orders says when it shows there
        const text = `Order ${rid} will come back under Open Orders with the next orders check`;
        const to = () => document.querySelector('#ordChips [data-pile=""]'), M = Mo(), g = M && !still() ? M.ghost(row, null, null, row) : null;
        const said = () => { if (!(M && M.note(to, { text }))) toast(`Order ${rid} restored · it comes back with the next orders check`, "ok", 6000); };
        if (g) { closeGap(row); M.fly(g, to, { plus: false, ms: M.T.slide }).then(said); }
        else { said(); await animate(row, [{ opacity: 1, transform: "none" }, { opacity: 0, transform: "translateX(12px)" }], 700); closeGap(row); }
        if (w && w.onChange) w.onChange();
        setTimeout(paint, 800);   // (the count and an emptied list, once the rows have closed up)
      } catch (e) { toast("Not restored: " + e.message, "bad", 7000); back(); }
    }
    // (the Orders tab drawn before anything read the ids: they are read once behind it, so its count is never a 0 that is not true)
    let warmAt = 0;
    function count() {
      if (!at && !loading && Date.now() - warmAt > 60000) { warmAt = Date.now(); load().then(() => { if (ids.size && window.Orders) Orders.render(); }, () => {}); }
      return ids.size;
    }
    return { load, has, history, put, restore, renderInto, count, isEtsy, fatesOf, absorb, restoredAt, ids: () => [...ids], reading: () => !!reading };   // (reading: a page of the cancelled list is being read: the Orders bar's busy state lasts as long as it does, FILTERBAR)
  })();
  // the order's record is kept first; only then does it leave every list, so an interruption leaves it on hold
  /** The cancel record a person's Cancel keeps (cancelPut): who, why, the moment pressed, and the order (buyer, its dates, the sheets, its lines). (ITEM 1, Paul 21 Nov 2026: one builder, so a
   *  viewer in mode "on" sends exactly the record this page's own path keeps; CNViewer.takeOff sends it, and the cloud's take-off lane takes the pieces off from it.) */
  function cancelRecOf(rid, o) {
    rid = String(rid);
    const rows = rowsOfOrder(rid), r0 = rows[0], ord = r0 ? r0.order : { receiptId: rid };
    return { orderId: rid, by: o.who, why: o.note || "", at: +o.at || Date.now(), record: {
      buyer: (ord.buyer && ord.buyer.name) || ord.buyerName || ord.name || "", placedAt: r0 && window.CharmNestOrders ? CharmNestOrders.orderPlacedAt(r0) : 0, shipBy: ord.shipBy ? ord.shipBy * 1000 : 0,
      sheets: o.sheets ? String(o.sheets).split(", ") : [],
      lines: rows.map(r => Object.assign({ transactionId: String(r.line.transactionId || ""), sku: (r.spec && r.spec.designSku) || r.line.sku || "", title: r.line.title || "", quantity: (r.spec && r.spec.quantity) || r.line.quantity || 1, material: r.material || "" }, lineExtra(r, o.lineInfo))) } };
  }
  async function cancelRecord(rid, o, keepSt, goneSt, paint) {
    rid = String(rid);
    const rows = rowsOfOrder(rid);
    keepSt.state = "now"; paint();
    const kept = await Cancelled.put(cancelRecOf(rid, o));
    AutoCancel.mine(rid, kept && kept.record && kept.record.at);   // (what stays of it was said here: no second notice)
    const cancelAt = +(kept && kept.record && kept.record.at) || +o.at || 0;
    if (o.fates && o.fates.length) api("charmNestLibrary", { op: "cancelFates", orderId: rid, fates: o.fates, cancelAt, by: o.who }, { quiet: true }).catch(e => console.warn("sheet window: cancel fates", e.message));
    keepSt.state = "ok"; goneSt.state = "now"; paint();
    // (the run is saved with the order gone, once more if the first save fails: a reload must not bring it back)
    const queued = rows.length;
    const saved = await dropOrder(rid).then(() => true, () => RunCtl.save(B.run).then(() => true)).catch(e => { console.warn("sheet window: run after cancel", e); toast(`Order ${rid} is cancelled; the run will save it with its next change (${e.message})`, "", 7000); return false; });
    // its lines out of the queue, a step of the cancel on its timeline (Paul, 29 Sep 00:26), saying whether the run kept it
    if (queued && cancelAt) AutoCancel.step(rid, cancelAt, "the queue", saved ? "removed" : "failed", o.who, saved ? `Taken out of the queue (${queued} piece${queued === 1 ? "" : "s"})` : "Taken out of the queue here; the run saves it with its next change");
    agent({ bridge: true }, "DS", `Order ${rid} cancelled by ${o.who}${o.note ? " (" + o.note + ")" : ""}: taken off every list; its record is kept under Orders › Cancelled`);
    goneSt.state = "ok"; paint();
  }
  // (all: its lines already marked gone go too, as when a cancel is found by AutoCancel; a committed line stays with its run)
  // (keep: a line AutoCancel keeps as gone, its piece staying on a sheet)
  function dropOrder(rid, all, keep) {
    rid = String(rid);
    const rows = (all ? Orders.rows().filter(r => String(r.order.receiptId) === rid && r.state !== "committed") : rowsOfOrder(rid)).filter(r => !(keep && keep(r))), keys = new Set(rows.map(r => r.key));
    for (const r of rows) { B.orders.byKey.delete(r.key); Engrave.dropLine(r); for (const id of r.poolIds || []) if (!Pool.sheetOf(id)) B.pool.rows.delete(id); }
    B.orders.rows = B.orders.rows.filter(r => !keys.has(r.key));
    if (B.review && Array.isArray(B.review.items)) B.review.items = B.review.items.filter(it => String(it.rid || "") !== rid && !keys.has(it.line) && !keys.has(it.jobKey) && !(it.row && keys.has(it.row.key)) && !(it.rows || []).some(r => keys.has(r.key)));
    const run = B.run;
    if (run) {
      run.lines = Object.fromEntries(Orders.rows().map(Orders.lineRecord));
      if (Array.isArray(run.orders)) run.orders = run.orders.filter(id => String(id) !== rid);
      if (run.holds && typeof run.holds === "object") delete run.holds[rid];
    }
    Review.syncOrderItems(); Orders.render(); Engrave.render(); Review.render();
    if (window.Session && Session.schedule) Session.schedule();
    return run ? RunCtl.save(run) : Promise.resolve();
  }
  async function cancelOnly(rid, opt, who) {
    if (!rid) return;
    const pressedAt = Date.now();
    const keep = stepOf("Keeping its record under Cancelled orders"), gone = stepOf("Taking it off every list");
    const work = beginFlow({ state: "working", title: `Cancelling order ${rid}`, steps: [keep, gone], note: "" }); if (!work) return;
    const ui = !opt.headless && !!(W.dlg && W.dlg.open && W.el.plate);   // (headless: nothing drawn; see takeOff)
    const cue = ui ? offCue(rid, "cancel") : null;   // (its row on hold folds away; one whose pieces stay on this sheet stays)
    if (ui) { renderWork(); if (W.view === "piece") showSheetPane(); else renderSheetPane(); }
    if (cue) cue.go();
    const paint = () => { if (W.dlg && W.dlg.open && W.work === work) renderWork(); };
    // a held order remembers the sheets it was taken off (its hold says so): the record keeps them
    const was = [...new Set(rowsOfOrder(rid).map(r => (/^Taken off (.+?) by /.exec(r.hold || "") || [])[1]).filter(n => n && n !== "its sheet"))].join(", ");
    try { await cancelRecord(rid, { note: opt.note, who, sheets: was, at: pressedAt }, keep, gone, paint); }
    catch (e) { for (const st of work.steps) doneStep(st); work.state = "failed"; work.title = "Not cancelled"; work.note = esc(e.message) + ". Nothing changed; try again."; if (cue) cue.fail(); paint(); endFlow(work); throw e; }
    work.state = "done"; work.title = `Order ${rid} cancelled`; work.note = `The record is under Orders › Cancelled, where it can be restored.`;
    if (cue) { cue.done(); cue.end(); }
    paint(); endFlow(work); if (ui && W.dlg.open && W.rec) renderSheetPane();
    return true;
  }

  /* ── cancelled elsewhere (Paul, 28 Sep, A2-A3): an order cancelled on Etsy (the receipts mirror writes its record) or at
     another station comes off every sheet of this sorter that is not cut yet, by itself. The newest cancel records are
     read every 2 minutes and at each orders check (cancelList: no Etsy call). For an order this sorter holds, its record
     is read once more just before anything moves (an order that is not cancelled is never touched); its lines are marked
     gone and leave Orders and the run, as a cancel made here does (dropOrder); its pieces come off every page not cut yet
     (Orders.takeOffGone: still filling, full and released, held, Rose Gold inside or outside its green lines; a Rose Gold
     line with nothing left inside it goes with the pieces, roseTakeOff; a page nesting or saving is waited for); each page
     is nested again as a removal does (rewritePage), its QR label remade (remakeLabels) and what was saved read back
     (verifySaved). A piece already cut (laser done, or its set sent to the station) stays where it is, and a notice in the
     run pill says to set it aside until someone does. Each order is one job, written down before anything moves, so a
     reload in the middle finishes it; one tab works at a time (a lock), one order at a time. Every order the cancel list
     holds is looked at at each read (poll), so one cancelled before this page opened, whose pieces its saved copy of the
     workspace still shows on a sheet, comes off at the first read after it opens (Paul, 29 Sep). */
  const AutoCancel = window.AutoCancel = (() => {
    const KEY = () => "cn.autoCancel.v1:" + (typeof WORKSPACE_SANDBOX !== "undefined" && WORKSPACE_SANDBOX ? "sandbox" : "production");
    const EVERY = 120000, GONE = ["abandoned", "superseded"], queue = new Set(), noop = () => {};
    function read() {
      let s = null; try { s = JSON.parse(localStorage.getItem(KEY()) || "null"); } catch (_) {}
      s = s && typeof s === "object" ? s : {};
      // (cursor: where the last read of the records stopped; pend: records read, orderId → at, until done here)
      return { known: Array.isArray(s.known) ? s.known : [], done: s.done || {}, jobs: s.jobs || {}, notices: Array.isArray(s.notices) ? s.notices : [],
        cursor: s.cursor && typeof s.cursor === "object" ? s.cursor : null, pend: s.pend && typeof s.pend === "object" ? s.pend : {} };
    }
    let st = read(), tick = 0, polling = null, working = null, missed = false;
    function save() {
      for (const [k, d] of Object.entries(st.done)) if (Date.now() - (+d.t || 0) > 45 * 86400000) delete st.done[k];
      try { localStorage.setItem(KEY(), JSON.stringify(st)); } catch (_) {}
    }
    const joinAnd = l => l.length < 2 ? l.join("") : l.slice(0, -1).join(", ") + " and " + l[l.length - 1];
    const whereOf = sh => sheetWord(sh.sheetId, sh.fileBase, sh);
    const pageKey = sh => ({ id: sh.sheetId || null, metal: sh.metal, page: sh.page || 1, runId: sh.runId || null });
    const pageOf = k => allSheets().find(p => k.id ? p.sheetId === k.id : p.metal === k.metal && (p.page || 1) === k.page && (p.runId || null) === k.runId) || null;
    // the timeline (order-timeline.js when the page has it, else straight to the library; an id makes a repeat harmless)
    function tl(ev) {
      try {
        ev = Object.assign({ station: "sorter", at: Date.now() }, ev);
        if (window.CNTimeline && CNTimeline.rec(ev)) return;   // (the page's own queue: its store, passcode and employee)
        if (window.OrderTimeline) OrderTimeline.record(ev); else api("charmNestLibrary", { op: "timelineAdd", events: [ev] }, { quiet: true }).catch(() => {});
      } catch (_) { /* the timeline never stops a removal */ }
    }
    /** One step of a cancel on the order's timeline (cancelStep, _orderTimeline.cancelStepOf): its place (a sheet, "the
     *  queue") and how it went: removed | setAside | pending | failed. The id is the cancel's time and the place (the
     *  server's stepId), so a retry or a later "Set aside" says how the same step stands now, never a second one. */
    function step(rid, cancelAt, place, outcome, by, text) {
      if (!rid || !(+cancelAt > 0) || !place) return;
      const where = String(place).slice(0, 80), kind = /^the queue$/i.test(where) ? "queue" : "sheet";
      tl({ orderId: String(rid), type: "cancelStep", by: by || "", sheet: where, text: String(text || "").slice(0, 200), id: `cx-${Math.round(+cancelAt)}-${where}`,
        data: { outcome, done: outcome === "removed" || outcome === "setAside", sheet: where, kind, cancelAt: Math.round(+cancelAt) } });
      // and on the cancel record's own list of removals (_orderCancel.noteRemovals), under the id its fates use: the
      // record alone tells the story, with who
      api("charmNestLibrary", { op: "cancelFates", orderId: String(rid), fates: [], by: by || "", removals: [{ id: `${kind}~${where}`, where, kind, outcome, by: by || "", text: String(text || "").slice(0, 160) }] }, { quiet: true })
        .catch(e => console.warn("cancel step on its record", e.message));
    }
    // where a removed order is seen going: Orders › Cancelled when it shows, else the Orders tab
    const target = () => { const p = document.querySelector('#ordChips [data-pile="cancelled"]'); return p && p.getClientRects().length ? p : document.querySelector('#modeSeg [data-mode="orders"]'); };
    const pillAnchor = () => { const b = document.getElementById("runBanner"); return b && !b.classList.contains("hidden") && b.getClientRects().length ? b : document.querySelector('#modeSeg [data-mode="orders"]'); };
    /** Every piece of the order this sorter knows of: its lines', those on its pages, and its piece records. */
    function idsOf(rid) {
      const ids = new Set();
      for (const r of Orders.rows()) if (String(r.order.receiptId) === rid) for (const id of r.poolIds || []) if (id) ids.add(id);
      for (const sh of allSheets()) for (const c of sh.charms) if (c.poolId && ridOf(c) === rid) ids.add(c.poolId);
      for (const p of B.pool.rows.values()) if (p && p.poolId && String(p.orderId || "") === rid && !GONE.includes(p.state)) ids.add(p.poolId);
      return ids;
    }
    /** The orders this sorter holds anything of, in one pass. */
    function held() {
      const out = new Set();
      for (const r of Orders.rows()) out.add(String(r.order.receiptId));
      for (const sh of allSheets()) for (const c of sh.charms) { const k = ridOf(c); if (k) out.add(k); }
      for (const p of B.pool.rows.values()) if (p && p.orderId && !GONE.includes(p.state)) out.add(String(p.orderId));
      return out;
    }
    /** A set of the run is being committed (Sets.commit, operation "commit:<run>"): the station is told which orders are done from the
     *  sheets and labels it checked at its start. A page holding the order's pieces is not changed under it (ADV-CANCEL, Paul 15 Oct
     *  2026): the job waits for the commit as for any change at work, and then finds the set sent (the notice) or still open (they come off). */
    const commitOn = ids => !!window.CharmNestOperations && allSheets().some(sh => sh.runId && sh.charms.some(c => ids.has(c.poolId)) && window.CharmNestOperations.running("commit:" + sh.runId));
    /** Why a page holding the order's pieces is left as it is; null when it is still filling and they come off. */
    function leftWhy(sh, ids) {
      // only a sheet the laser has cut (or whose set went to the station) keeps a cancelled order's pieces: they are cut with
      // it and set aside. Every other sheet gives them up, whatever else is true of it: still filling, full and released
      // for cutting, held, a Rose Gold one inside or outside its green lines (Paul, 29 Sep: "none of them disappears from
      // the sheet after being cancelled"; each of those used to keep them, and the sheet window's own Cancel did the same)
      // (RETRYLEFT, 26 Nov 2026: a Rose Gold sheet's recorded green line is not a cut: only the laser's mark keeps the pieces, as the cloud's take-off has it since LASERONLY)
      if (+sh.laserDoneAt > 0 || sh.recalled || sentToStation(sh)) return { cut: true, why: "already cut" };
      if (window.Gate?.holding?.(sh)) return { wait: true };                  // being changed in the sheet window just now
      // all a saved sheet holds: its saved files would stay behind, so the sheet is deleted from its menu instead
      if (sh.sheetId && sh.charms.every(c => ids.has(c.poolId))) return { only: true, why: "the only order on it" };
      return null;
    }
    /** What becomes of the order here: lines to drop, pages it comes off, pages it stays on, pages to wait for, and
     *  pieces never placed. */
    function planOf(rid) {
      const ids = idsOf(rid), off = [], wait = [], left = new Map(), onPage = new Set(), loose = [], leftIds = new Set();
      const stay = (where, n, w, pids) => { const l = left.get(where); if (l) { l.n += n; l.ids = (l.ids || []).concat(pids || []); } else left.set(where, Object.assign({ where, n, ids: (pids || []).slice() }, w)); };
      for (const sh of allSheets()) {
        const mine = sh.charms.filter(c => ids.has(c.poolId)); if (!mine.length) continue;
        for (const c of mine) onPage.add(c.poolId);
        const w = leftWhy(sh, ids);
        if (w && w.wait || !w && sheetWorking(sh)) wait.push(sh); else if (w) { stay(whereOf(sh), mine.length, w, mine.map(c => c.poolId)); for (const c of mine) leftIds.add(c.poolId); } else off.push(sh);
      }
      for (const id of ids) {
        if (onPage.has(id)) continue;
        const p = B.pool.rows.get(id);
        if (p && p.sheetId && !GONE.includes(p.state)) { stay(sheetWord(p.sheetId, p.sheetName), 1, p.state === "committed" ? { cut: true, why: "already cut" } : { open: true, sheetId: p.sheetId, why: "not open in this sorter" }, [id]); leftIds.add(id); }
        else if (!p || !GONE.includes(p.state)) loose.push(id);
      }
      // a line with a piece that stays on a sheet (cut, released, held…) is kept, marked gone, as Etsy's own gone lines
      // are: the set's readiness reads it as nothing to wait on (CharmNestReadiness.decisions). Dropped, it left that piece
      // with no decision, and the set it is cut with could never be released. Once gone it is not taken up again.
      const stays = r => (r.poolIds || []).some(id => leftIds.has(id));
      const rows = Orders.rows().filter(r => String(r.order.receiptId) === rid && r.state !== "committed" && !(r.state === "gone" && stays(r)));
      return { rid, ids, rows, off, wait, left: [...left.values()], loose, stays };
    }
    function noticeText(rid, left) {
      const cut = left.filter(l => l.cut), open = left.filter(l => l.open), rest = left.filter(l => !l.cut && !l.open), say = [];
      // (a saved sheet not cut yet that this sorter has not loaded: an earlier set's, or one only in the Library)
      const openTxt = open.length ? `take its pieces off ${joinAnd(open.map(l => l.where))} before cutting.` : "";
      if (open.length && !cut.length && !rest.length) return `Order ${rid} is cancelled: ${openTxt}`;
      // (a mismatched pair says which side: "its pieces are already cut on GF Sheet 3 (right earring)"; any other piece reads as before)
      const at = l => l.where + sideTag(l.ids || [], rid);
      if (cut.length) say.push(`Its pieces are already cut on ${joinAnd(cut.map(at))}: set them aside.`);
      for (const l of rest) say.push(l.only ? `It is the only order on ${l.where}: delete that sheet from its menu, or set its pieces aside once cut.` : `Its pieces on ${at(l)} stay (${l.why}): set them aside once cut.`);
      if (openTxt) say.push(openTxt.charAt(0).toUpperCase() + openTxt.slice(1));
      return `Order ${rid} was cancelled. ${say.join(" ")}`;
    }
    function notify(rid, at, left) {
      st = read();
      if (st.notices.some(n => n.rid === rid && +n.at === +at)) return;
      const text = noticeText(rid, left), where = joinAnd(left.map(l => l.where));
      st.notices = st.notices.filter(n => n.rid !== rid).concat([{ rid, at: +at || 0, text, where, t: Date.now(), sheets: left.filter(l => !l.open).map(l => l.where).slice(0, 12) }]); save();
      tl({ orderId: rid, type: "note", by: "System", text: text.slice(0, 200), data: { cancelled: true, sheets: left.map(l => l.where), pieces: left.reduce((a, l) => a + l.n, 0) }, id: `autocancel-aside-${at}` });
      agent({ bridge: true }, "warn", text);
      RunCtl.renderBanner();
      // (the note goes when the pill's menu opens: the menu says the same, and the note would lie over it)
      setTimeout(() => {
        const menu = document.getElementById("runMenu"); if (!window.Motion || menu && menu.open) return;
        const n = Motion.note(pillAnchor, { text, ms: 16000, actions: [{ label: "Set aside", title: "the pieces are set aside: this notice goes", fn: () => ack(rid) }] });
        if (n && menu) { const off = () => { if (menu.open) n.close(); menu.removeEventListener("toggle", off); }; menu.addEventListener("toggle", off); }
      }, 80);
    }
    const pause = ms => new Promise(r => setTimeout(r, ms));
    /** The order's pieces on saved sheets not loaded here and not sent to the station yet, by sheet, from its piece records
     *  (r: poolList's answer, read with the cancel record); null when they could not be read. */
    function farSheets(r, plan) {
      if (!r || !Array.isArray(r.pools)) return null;
      const loaded = new Set(allSheets().map(sh => sh.sheetId).filter(Boolean)), known = new Set(plan.left.map(l => l.sheetId).filter(Boolean)), out = new Map();
      for (const p of r.pools) {
        if (!p || !p.sheetId || GONE.includes(p.state) || p.state === "committed" || p.committedAt || p.laserDoneAt || loaded.has(p.sheetId) || known.has(p.sheetId)) continue;
        const l = out.get(p.sheetId); if (l) l.n++; else out.set(p.sheetId, { where: sheetWord(p.sheetId, p.sheetName), n: 1, open: true, sheetId: p.sheetId, why: "not open in this sorter" });
      }
      return [...out.values()];
    }
    /** One order, from its record read once more to its pages read back. "done", "restored" (not cancelled any more:
     *  nothing moved) or "later" (a page still busy, a save or a read-back not through: the next check carries on). */
    /* (CLOUDTAKEOFF, cloud plan v2 build step 9, P9: one lane, one place; DORMANT: never true while Charm_Nest_Open/drive is absent or "off"): when the cloud carries the open run
       and its lane "takeoff" is on, the cloud takes cancelled orders off (Charm_Nest_TakeOff), and this page only shows them: its notices come from the shared store as before.
       Asked only when a job is due here, at most once a minute (driveGet, and the carrier's own read-only check). */
    let cloudSeen = null;
    async function cloudTakes() {
      if (cloudSeen && Date.now() - cloudSeen.at < 60000) return cloudSeen.on;
      let on = false;
      try {
        const d = await api("charmNestLibrary", { op: "driveGet" }, { quiet: true }), drive = d && d.drive;
        if (drive && (drive.mode === "standby" || drive.mode === "on") && Array.isArray(drive.cloudSteps) && drive.cloudSteps.includes("takeoff")) {
          const runId = (window.B && B.run && B.run.runId) || (d.state && d.state.runId) || null;
          const c = runId && window.RunCtl && typeof RunCtl.carrier === "function" ? await RunCtl.carrier(runId, { check: true }) : null;
          on = !!(c && c.carrier && c.carrier.dev === "cloud");
        }
      } catch (_) { on = cloudSeen ? cloudSeen.on : false; }
      cloudSeen = { at: Date.now(), on };
      return on;
    }
    async function job(rid) {
      st = read();
      if (window.Recall?.on?.()) return "later";           // an earlier set on screen: its sheets and lines are history
      if (await cloudTakes()) return "later";              // (CLOUDTAKEOFF: the cloud does it; dormant while the drive is off)
      let plan = planOf(rid), rec = null, bar = null, pools = null;
      const t0 = Date.now(), j0 = st.jobs[rid];
      const say = text => { if (!bar && window.CNProgress) bar = CNProgress.start(`Cancelled order ${rid}`); if (bar) bar.note(text); };
      try {
        // what is at work finishes first (a change by hand in the sheet window, new orders going on, a page nesting or
        // saving); then the record is read once more, and nothing waits between that answer and the pieces coming off
        for (;;) {
          const idle = !W.flow && !(B.run && B.run.arrivalBusy) && !plan.wait.length && !commitOn(plan.ids);
          if (idle) {
            // (its piece records are read here too: a read after the check below let a nest start on a page meanwhile)
            const [r, pl] = await Promise.all([api("charmNestLibrary", { op: "cancelCheck", orderIds: [rid] }, { quiet: true }),
              api("charmNestLibrary", { op: "poolList", orderId: rid, limit: 300 }, { quiet: true }).catch(() => null)]);
            pools = pl; rec = r && r.cancelled && r.cancelled[rid];
            if (!rec) {
              if (j0 || plan.rows.length) agent({ bridge: true }, "DS", `Order ${rid} is not cancelled any more: left as it is`);
              st = read(); delete st.jobs[rid]; delete st.pend[rid]; save(); forget(rid); return "restored";
            }
            plan = planOf(rid);
            if (!W.flow && !(B.run && B.run.arrivalBusy) && !plan.wait.length && !commitOn(plan.ids)) break;
          }
          if (Date.now() - t0 > 90000) return "later";
          say(plan.wait.length ? `waiting for ${whereOf(plan.wait[0])} to finish ${plan.wait[0].stage || plan.wait[0].status || "saving"}` : commitOn(plan.ids) ? "waiting for the set being committed" : "waiting for the change in progress");
          await pause(500); plan = planOf(rid);
        }
        const etsy = rec.source === "etsy" || rec.by === "Etsy", by = etsy ? "Etsy" : String(rec.by || "someone");
        const reason = etsy ? "cancelled on Etsy" : `cancelled by ${by}`, at = +rec.at || 0;
        // its pieces on a saved sheet this sorter has not loaded (an earlier set's, or one only in the Library), read from
        // their piece records (one read, no Etsy call). Not taken off from here (the sheet window leaves a sheet it has not
        // open as it is too): the run pill says to take them off before cutting, and the record says "open"
        const far = farSheets(pools, plan);
        if (far) for (const l of far) plan.left.push(l);
        // (the side and group of each piece, read now: the pieces' records go once they are off, and the fates say "left earring" and how many)
        const pairMemo = new Map(), pairGroups = (() => { try { if (!window.PairRemove) return []; for (const id of plan.ids) pairMemo.set(id, pairSideOf(id, rid)); return PairRemove.groupsOf(PairRemove.itemsFor([...plan.ids], pairSrc(), whereNow, (id, p) => misSku(p && p.sku))); } catch (_) { return []; } })();
        if (far && !j0 && !plan.ids.size && !plan.rows.length && !plan.left.length) { st = read(); st.done[rid] = { at, t: Date.now() }; delete st.jobs[rid]; save(); return "done"; }
        // the journal: written before anything moves, and each step as it is through (read afresh each time: a poll or a
        // Set aside meanwhile reads it too)
        const upd = f => { st = read(); const x = st.jobs[rid]; if (x) { f(x); save(); } };
        st = read();
        const j = st.jobs[rid] = Object.assign({ tries: 0, sheets: [], ids: [], runSaved: true, t: Date.now() }, st.jobs[rid], { at, by, reason });
        const offPages = new Set(plan.off);
        for (const sh of plan.off) if (!j.sheets.some(k => pageOf(k) === sh)) j.sheets.push(pageKey(sh));
        if (plan.rows.length) j.runSaved = false;
        // (one removal time for the whole job, kept across a reload: the server stamps the pieces' `removed` event under
        //  it, a retry's piece records say the same so nothing is stamped twice, and the event below lands on that one)
        if (!j.removedAt) j.removedAt = Date.now();
        save();
        // 1 · off, in this one task: the lines gone (nothing pools them meanwhile; they fly to Cancelled), the pieces off
        //     each page still filling (the rest of each sheet stays as placed), a released page kept in its set
        const patch = { removedBy: by, removedReason: "cancelled", removedAt: j.removedAt }, flights = [];
        for (const r of plan.rows) { if (r.state !== "gone") { r.state = "gone"; r.reason = reason; } if (window.Motion) Motion.expect("ord:" + r.key, { to: target, plus: false }); }
        if (plan.rows.length || plan.off.length || plan.loose.length) say(plan.off.length ? `taking it off ${joinAnd(plan.off.map(whereOf))}` : "taking it off Orders");
        // (a Rose Gold page's saved green lines give up its pieces first, on the server: their flight starts when they leave)
        const failed = [], fly = () => { for (const f of flights.splice(0)) f(); };
        const taking = plan.off.length ? Orders.takeOffGone([{ order: { receiptId: rid }, poolIds: [...plan.ids], reason }], { keep: sh => !offPages.has(sh), patch, why: reason, by, at: j.removedAt, cancel: true, failed,
          before: (sh, pieces) => { if (typeof liftFromSheet === "function") for (const c of pieces.slice(0, 8)) { const f = liftFromSheet(sh, c, target); if (f) flights.push(f); } },
          after: sh => holdRelease([sh]) }) : Promise.resolve([]);
        fly();
        if (plan.rows.length) Orders.render();
        const taken = await taking;
        fly();
        // pieces never placed (pooled, waiting) are let go the same way
        const loose = plan.loose;
        let looseMore = [];
        // (the pieces are written down in the journal before their records are written: a write lost with the connection is sent again below, at the check of the saved records)
        j.ids = [...new Set(j.ids.concat(taken.flatMap(t => t.poolIds), loose))].slice(0, 300); upd(x => { x.ids = j.ids; });
        if (loose.length) { const lres = await Pool.update(loose, Object.assign({ state: "abandoned", sheetId: null, setId: null }, patch)); looseMore = serverExtra(lres, new Set(loose.concat(taken.flatMap(t => t.poolIds))), rid); for (const id of loose) B.pool.rows.delete(id); }
        const offIds = new Set(taken.flatMap(t => t.poolIds).concat(loose, looseMore));
        j.ids = [...new Set(j.ids.concat([...offIds]))].slice(0, 300); upd(x => { x.ids = j.ids; });
        if (offIds.size) await dropFromSets(offIds);
        // 2 · its lines leave Orders and the run, and the run is saved (once more if that fails: a reload must not bring
        //     them back; a save still failing is tried again at the next check)
        if (plan.rows.length || !j.runSaved) {
          await (plan.rows.length ? dropOrder(rid, true, plan.stays) : B.run ? RunCtl.save(B.run) : Promise.resolve()).catch(() => B.run && RunCtl.save(B.run));
          j.runSaved = true; upd(x => { x.runSaved = true; });
        }
        if (window.Session && Session.schedule) Session.schedule();
        // 3 · said as it happens: a note under Orders › Cancelled, the timeline, and what stays already cut
        if (taken.length || plan.rows.length) {
          const names = joinAnd(taken.map(t => whereOf(t.sh)));
          if (window.Motion) Motion.note(target, { text: `Order ${rid} ${reason} · ${names ? "taken off " + names : "moved to Cancelled"}`, actions: [{ label: "Show", title: "open Orders › Cancelled at this order", fn: () => { if (Orders.showCancelled) return Orders.showCancelled(rid); if (typeof setMode === "function") setMode("orders"); Orders.showPile("cancelled", rid); } }] });
          agent({ bridge: true }, "DS", `Order ${rid} ${reason}: ${names ? "taken off " + names + ", every other charm left where it is" : "taken off every list"}; its record is under Orders › Cancelled`);
        }
        // the pieces' `removed` event: the server stamps it from their records (poolUpdate, id = the removal time); this
        // one, under the same id, says it in full (every page it came off, and why), so the timeline shows it once
        // (each sheet its own step, Paul 29 Sep 00:26: "Removed from GF Sheet 1 (Set 2)", under the server's per-sheet id)
        for (const t of taken) {
          const sh = t.sh, ids1 = t.poolIds || [], set = window.Sets && sh.setId && [...(B.sets?.values?.() || [])].find(z => z.setId === sh.setId);
          const m = /-(\d+)$/.exec(String(sh.setId || "")), setName = (set && set.name) || (m ? `Set ${+m[1]}` : "");
          tl({ orderId: rid, type: "removed", by, at: j.removedAt, sheetId: sh.sheetId || "", sheet: whereOf(sh).slice(0, 80), setId: sh.setId || "", text: `Removed from ${whereOf(sh)}${setName ? " (" + setName + ")" : ""}`,
            data: { reason, sheets: [sh.sheetId || ""], sheetNames: [whereOf(sh)], pieces: ids1.length, copies: ids1.length, poolIds: ids1.slice(0, 40), auto: true, cancel: true, outcome: "removed" }, id: `${j.removedAt}-${sh.sheetId || "pool"}` });
        }
        // its lines out of the queue (Orders and the run), a step of the cancel too
        if (plan.rows.length && j.runSaved) step(rid, at, "the queue", "removed", by, `Taken out of the queue (${plan.rows.length} piece${plan.rows.length === 1 ? "" : "s"})`);
        const d = read().done[rid];
        if (plan.left.length && !(d && +d.at === at) && +j.noticed !== at) { notify(rid, at, plan.left); j.noticed = at; upd(x => { x.noticed = at; }); }
        // what became of it, sheet by sheet, on its cancel record (Orders › Cancelled reads it); kept in the journal until
        // written, so a failed write goes again with the next try
        const fates = new Map((j.fates || []).map(f => [f.sheet, f]));
        for (const t of taken) fates.set(whereOf(t.sh), { sheet: whereOf(t.sh), fate: "removed", text: `taken off ${whereOf(t.sh)}${sideTag(t.poolIds || [], rid, pairMemo)}`, ...fateExtra(t.poolIds, pairGroups, pairMemo) });
        for (const l of plan.left) if (!fates.has(l.where)) { const tg = sideTag(l.ids || [], rid, pairMemo); fates.set(l.where, { sheet: l.where, fate: l.open ? "open" : "cut", text: l.cut ? `already cut on ${l.where}${tg}: set aside` : l.open ? `on ${l.where}${tg}, not cut yet: take its pieces off before cutting` : `stays on ${l.where}${tg} (${l.why}): set aside once cut`, ...fateExtra(l.ids, pairGroups, pairMemo) }); }
        if (fates.size !== (j.fates || []).length || taken.length) { j.fates = [...fates.values()]; j.fatesSaved = false; }
        if (j.fates && j.fates.length && !j.fatesSaved) {
          j.fatesSaved = await api("charmNestLibrary", { op: "cancelFates", orderId: rid, fates: j.fates, cancelAt: at, by }, { quiet: true }).then(() => true, () => false);
          upd(x => { x.fates = j.fates; x.fatesSaved = j.fatesSaved; });
        }
        // 4 · each page it came off nested again as it now stands, its QR label remade, and what was saved read back
        const pages = j.sheets.map(pageOf).filter(Boolean);
        let saving = false;
        for (const sh of pages) {
          if (!(sh.dirty || sh.status === "ready" || !sh.persistedDone || busy(sh))) continue;
          say(`nesting ${whereOf(sh)} again`);
          const s = stepOf(""); await rewritePage(sh, s, noop); if (s.state !== "ok") saving = true;
        }
        if (pages.length) { say("remaking the QR label"); await remakeLabels(pages, stepOf(""), noop); }
        letGo(pages);
        say("checking the saved sheets");
        const all = new Set(j.ids.concat([...plan.ids])), bad = [];
        for (const sh of pages) if (sh.sheetId && !(await verifySaved([{ sh, name: whereOf(sh), off: all }], all, null, stepOf(""), noop))) bad.push(sh);
        let poolOk = !j.ids.length || await verifySaved([], new Set(j.ids), p => GONE.includes(p.state), stepOf(""), noop);
        // A piece record that does not say "taken off" is written again, under the same removal time (nothing is stamped twice): the connection
        // dropped for the first write (the page had the pieces off its sheet already) and the check used to look again for good (ADV-CANCEL, Paul 15 Oct 2026).
        if (!poolOk) {
          try { await Pool.update(j.ids, Object.assign({ state: "abandoned", sheetId: null, setId: null }, patch)); poolOk = await verifySaved([], new Set(j.ids), p => GONE.includes(p.state), stepOf(""), noop); }
          catch (e) { console.warn("cancelled order: piece records not written again", e.message); }
        }
        if (saving || bad.length || !poolOk) {
          // a page whose saved record still lists the order is nested again at the next try
          for (const sh of bad) if (!busy(sh) && !(window.LiveNest && LiveNest.closed(sh))) { sh.dirty = true; sh.status = "ready"; }
          st = read(); if (st.jobs[rid]) { st.jobs[rid].tries = (+st.jobs[rid].tries || 0) + 1; save(); }
          agent({ bridge: true }, "warn", `Cancelled order ${rid}: ${saving ? "a sheet is still saving" : bad.length ? joinAnd(bad.map(whereOf)) + " still lists it" : "its piece records do not agree yet"}; checked again at the next check`);
          return "later";
        }
        if (j.ids.length) await Pool.update(j.ids, { removedVerifiedAt: Date.now() }).catch(() => {});
        st = read(); st.done[rid] = { at, t: Date.now() }; delete st.jobs[rid]; save();
        if (window.RunCtl) RunCtl.poke();
        // the sheet window open on one of these sheets shows it as saved now, with the room freed
        if (W.dlg && W.dlg.open && !W.flow && pages.some(sh => sh.sheetId && sh.sheetId === W.id)) open2(W.id);
        return "done";
      } finally { if (bar) bar.end(); }
    }
    function kick() {
      if (working || !queue.size) return working || Promise.resolve();
      const go = async () => {
        for (const rid of [...queue]) {
          queue.delete(rid);
          try { await job(rid); } catch (e) { agent({ bridge: true }, "warn", `Cancelled order ${rid}: ${e.message}; tried again at the next check`); }
        }
      };
      // (another tab of this workspace at it already: that tab does it)
      working = (navigator.locks ? navigator.locks.request(KEY(), { ifAvailable: true }, lock => lock ? go() : queue.clear()) : go())
        .catch(() => {}).finally(() => { working = null; if (queue.size) setTimeout(kick, 1000); });
      return working;
    }
    /** The cancel records written since the last read, read against what this sorter holds. Returns the orders queued.
     *  (wave 4) The first read in this browser is of the newest 50, as it was; after it only what was written since
     *  (cancelList after:, the cursor kept per workspace, so the sandbox's and the real records never mix). A record read
     *  waits in `pend` until it is done here (or restored, or a month old), so one whose job had to wait is taken up
     *  again at the next read, as it was while it stayed among the newest 50. */
    function poll() {
      if (window.CNViewer && CNViewer.holdNew()) return Promise.resolve([]);   // (CLOUDDRIVE build step 14: in mode "on" the cloud takes cancelled orders off; during the drain nothing new starts here)
      if (polling) return polling;
      polling = (async () => {
        if (typeof S === "undefined" || !S.cloud || S.cloud.ok !== true) return [];
        let cur = read().cursor; const got = [];
        for (let i = 0; i < 5; i++) {
          const first = !cur, r = await api("charmNestLibrary", first ? { op: "cancelList", limit: 50, track: true } : { op: "cancelList", after: cur, limit: 200 }, { quiet: true });
          got.push(...(r.list || []).filter(c => c && c.orderId)); cur = r.cursor || null;
          if (first || !cur || !r.more) break;
        }
        const list = got.sort((a, b) => (+b.at || 0) - (+a.at || 0)), neu = new Map(list.map(c => [String(c.orderId), c]));
        st = read();
        const fresh = list.filter(c => !st.known.includes(String(c.orderId)));
        st.known = [...neu.keys()].concat(st.known.filter(id => !neu.has(id))).slice(0, 300);
        for (const c of list) st.pend[String(c.orderId)] = +c.at || 0;
        for (const [id, a] of Object.entries(st.pend)) { const d = st.done[id]; if ((d && +d.at === +a) || Date.now() - a > 30 * 86400000) delete st.pend[id]; }
        if (cur) st.cursor = cur;
        save();
        const recs = new Map(Object.entries(st.pend).map(([id, a]) => [id, neu.get(id) || { orderId: id, at: a }]));
        if (window.Cancelled && Cancelled.absorb([...neu.keys()])) Orders.render();   // (the pull rule leaves them out at once)
        // every cancelled order this workspace knows is looked at, not only the records written since the last read: one
        // cancelled before this page opened (or before its copy of the workspace was saved), whose pieces that copy still
        // holds on a sheet, comes off at the first read after the page opens (Paul, 29 Sep, "on my next reload"). The list
        // is read afresh while a notice waits (an order restored at another screen must not stay "known cancelled" from an
        // older read: its notice goes at this check)
        if (window.Cancelled) await Cancelled.load(st.notices.length > 0).catch(() => null);
        // a notice whose order is not among the records read and not known cancelled may have been restored at another
        // screen: asked once (one read, no Etsy call), and one not cancelled any more goes, so no piece of a live order is
        // set aside
        const ask = st.notices.filter(n => !recs.has(n.rid) && !(window.Cancelled && Cancelled.has(n.rid))).map(n => n.rid).slice(0, 60);
        if (ask.length) { const c = await api("charmNestLibrary", { op: "cancelCheck", orderIds: ask }, { quiet: true }).catch(() => null); if (c && c.cancelled) for (const id of ask) if (!c.cancelled[id]) forget(id); }
        const have = held(), due = [], far = [];
        for (const id of new Set([...Object.keys(st.jobs), ...recs.keys(), ...(window.Cancelled ? Cancelled.ids() : [])])) {
          if (st.jobs[id]) { due.push(id); continue; }
          if (!have.has(id)) { const rec = recs.get(id), d = st.done[id]; if (rec && !(d && +d.at === +rec.at) && Date.now() - (+rec.at || 0) < 30 * 86400000) far.push(id); continue; }
          const p = planOf(id), d = st.done[id], rec = recs.get(id), noticed = !!d && (!rec || +d.at === +rec.at);
          if (p.rows.length || p.off.length || p.wait.length || p.loose.length || (p.left.length && !noticed)) due.push(id);
        }
        // (CLOUDTAKEOFF, dormant while the drive is off: the cloud carries the run and takes them off itself: nothing is queued here)
        if ((due.length || far.length) && await cloudTakes()) { if (fresh.length) agent({ bridge: true }, "DS", `${fresh.length} new cancel record${fresh.length === 1 ? "" : "s"}: the cloud takes them off its sheets`); return []; }
        if (fresh.length) agent({ bridge: true }, "DS", `${fresh.length} new cancel record${fresh.length === 1 ? "" : "s"} (${fresh.slice(0, 5).map(c => c.orderId).join(", ")}${fresh.length > 5 ? "…" : ""})${due.length ? ` · ${due.length} held here, coming off` : ""}`);
        for (const id of due.concat(far)) queue.add(id);
        kick();
        return due.concat(far);
      })().finally(() => { polling = null; });
      return polling;
    }
    // (a hidden tab does not read on its timer: the read it missed is made the moment it shows; the orders check still asks)
    const timed = () => { if (document.hidden) { missed = true; return; } poll().catch(() => {}); };
    function start() {
      if (tick) return; tick = setInterval(timed, EVERY); setTimeout(timed, 4000);
      document.addEventListener("visibilitychange", () => { if (!document.hidden && missed) { missed = false; poll().catch(() => {}); } });
    }
    const notices = () => st.notices.slice();
    function pillHtml() {
      return st.notices.map(n => `<div class="rbCxItem" data-rid="${esc(n.rid)}"><span>${esc(n.text)}</span><button type="button" class="btn sm" data-cxack="${esc(n.rid)}" title="the pieces are set aside: this notice goes">${ICON.check}Set aside</button></div>`).join("");
    }
    /** Someone has set the pieces aside: the notice goes, and the timeline says who. */
    function ack(rid, node) {
      rid = String(rid);
      /* (S5, Paul 21 Nov 2026: pressed on a staff computer in mode "on", the steps below are production writes the server refuses (cancelFates, the timeline), silently: nothing was
         recorded.) There the press is takeOffAck: the cloud takes the notice out of every page's pill, records "set aside by <who>" on the cancel record and the order's timeline,
         and marks its take-off job's notice seen. The notice leaves this page once the cloud says so; a refusal is said and the notice stays. */
      if (window.CNViewer && CNViewer.on()) {
        st = read(); const n = st.notices.find(x => x.rid === rid); if (!n) return RunCtl.renderBanner();
        // (INSTANT, Paul 23 Nov 2026: the notice leaves this page at the press; one the cloud refuses comes back, and the cloud's words are said in red by CNViewer.ack)
        const same = x => x.rid === rid && (+x.at || 0) === (+n.at || 0);
        return CNInstant.press({ key: "aside:" + rid, quiet: true,
          show: () => { st = read(); st.notices = st.notices.filter(x => !same(x)); save(); for (const m of document.querySelectorAll(".mNote")) if (m.close && /^Order \d+ (was|is) cancelled/.test(m.textContent) && m.textContent.includes(rid)) m.close(); RunCtl.renderBanner(); },
          send: () => CNViewer.ack(rid, n.at, { by: whoAmI() || "" }),
          back: () => { st = read(); if (!st.notices.some(same)) { st.notices.push(n); save(); } RunCtl.renderBanner(); } }).done.then(x => x.answer || x);
      }
      const go = () => {
        st = read(); const n = st.notices.find(x => x.rid === rid); if (!n) return RunCtl.renderBanner();
        st.notices = st.notices.filter(x => x.rid !== rid); save();
        for (const m of document.querySelectorAll(".mNote")) if (m.close && /^Order \d+ (was|is) cancelled/.test(m.textContent) && m.textContent.includes(rid)) m.close();
        const who = whoAmI() || "someone";
        // each cut sheet's step now says it is done, and by whom (a notice from before its sheets were kept: one note)
        if (Array.isArray(n.sheets) && n.sheets.length && +n.at > 0) for (const w of n.sheets) step(rid, n.at, w, "setAside", who, `On a cut sheet: set aside by ${who} (${w})`);
        else tl({ orderId: rid, type: "note", by: who, text: `Pieces set aside by ${who} (${n.where})`.slice(0, 200), id: `autocancel-aside-ok-${n.at}` });
        RunCtl.renderBanner();
      };
      if (node && node.animate && !still()) node.animate([{ opacity: 1, transform: "none" }, { opacity: 0, transform: "translateX(12px)" }], { duration: 240, easing: "ease-in", fill: "forwards" }).finished.then(go, go); else go();
    }
    /** The order is not cancelled any more (restored here or at another screen): its set-aside notice goes. */
    function forget(rid) {
      rid = String(rid); st = read(); if (!st.notices.some(n => n.rid === rid)) return false;
      st.notices = st.notices.filter(n => n.rid !== rid); save();
      for (const m of document.querySelectorAll(".mNote")) if (m.close && /^Order \d+ (was|is) cancelled/.test(m.textContent) && m.textContent.includes(rid)) m.close();
      RunCtl.renderBanner(); return true;
    }
    /** A cancel made in this window: done here already, so it is not taken up again. */
    function mine(rid, at) { st = read(); st.done[String(rid)] = { at: +at || 0, t: Date.now(), mine: true }; save(); }
    /** A sandbox reset: the sandbox's records went, and with them what this kept of them (notices, jobs, done). */
    function resetSandbox() {
      try { localStorage.removeItem("cn.autoCancel.v1:sandbox"); } catch (_) {}
      if (typeof WORKSPACE_SANDBOX !== "undefined" && WORKSPACE_SANDBOX) { st = read(); queue.clear(); for (const m of document.querySelectorAll(".mNote")) if (m.close && /^Order \d+ (was|is) cancelled/.test(m.textContent)) m.close(); if (window.RunCtl) RunCtl.renderBanner(); }
    }
    return { start, started: () => !!tick, poll, kick, idle: () => working || Promise.resolve(), notices, pillHtml, ack, forget, mine, resetSandbox, step, state: () => read(), reload: () => { st = read(); } };   // (reload: (CLOUDSHARE, Paul 14 Nov 2026: "Do all of these they all must be in the cloud"))
  })();

  /* ── the freed room: which orders fit it, found with the nest's own collision grid, oldest order first ── */
  // sheetId → the room pieces left on it, for 12 hours, in this page's memory only (NOTHINGKEPT, 27 Nov 2026: it was kept in this browser so a reload kept it; one an older page left is read once below)
  const FREED = new Map(), FREED_KEY = () => "cn.sheetwin.freed" + (typeof WORKSPACE_SANDBOX !== "undefined" && WORKSPACE_SANDBOX ? ":sandbox" : "");
  function setFreed(id, list) {
    if (list && list.length) FREED.set(id, list); else FREED.delete(id);
    // (NOTHINGKEPT (SHEETLIVE stage 3, Paul 27 Nov 2026: "nothing can be on any computer. Everything must be grabbed from the cloud"): the freed spots are this page's memory only (FREED), with their
    //  drawings; they were written to localStorage, up to about 1 MB of bitmaps, so a reload judged them again: nothing is written to the computer any more)
  }
  try {
    const o = JSON.parse(localStorage.getItem(FREED_KEY()) || "{}"); try { localStorage.removeItem(FREED_KEY()); } catch (_) {}   // (an older page's: read once into memory, and deleted)
    for (const [k, gs] of Object.entries(o)) { const list = (gs || []).filter(g => g && g.p && Date.now() - (+g.at || 0) < 12 * 3600e3).map(g => ({ x: { id: g.id || undefined, p: g.p, c: g.s && g.s.outline ? Object.assign({}, g.s, { mini: true }, g.b && g.b.bits ? g.b : null) : null, gone: true }, rid: g.rid, sku: g.sku, at: +g.at, t0: 0 })); if (list.length) FREED.set(k, list); }
  } catch (_) {}
  const SV = () => window.CharmNestSolver;
  // (MCINSTANT, 28 Oct 2026: a charm's bits read from their text once, so every check of it meets the same array and the verifier's masks kept for it, CharmNestSolver.verify's cache)
  const BITS = new WeakMap();
  const bitsOf = c => { if (typeof c.bits !== "string") return c.bits; const h = BITS.get(c); if (h && h.s === c.bits) return h.bits; const bits = SV().bitsFromBase64(c.bits, c.w * c.h); BITS.set(c, { s: c.bits, bits }); return bits; };
  const VARS = new WeakMap();
  function variantOf(c, angle, clearancePt) {
    let m = VARS.get(c); if (!m) VARS.set(c, m = new Map());
    const k = angle + "@" + clearancePt;
    if (!m.has(k)) m.set(k, SV().prepareVariant({ bits: bitsOf(c), w: c.w, h: c.h, scale: c.scale }, angle, clearancePt, 2));
    return m.get(k);
  }
  // the sheet this window can fill: held in this sorter, not Rose Gold (its green line decides), not cut or sent
  function fillTarget() {
    const sh = allSheets().find(p => p.sheetId === W.id);
    if (!sh || !sh.placements.length || sh._manualHold || sh.metal === "rose" || sh.rosePlan || sh.roseProtected || sh.roseCutAt || sh.recalled || sh.laserDoneAt || sentToStation(sh) || !SV() || !SV().makeSheetGrid) return null;
    return sh;
  }
  // an order comes from a sheet still filling in the Nest tab, never from one in a set, released, cut or sent
  function movableFrom(src, target) {
    if (src === target || src._manualHold || target._manualHold || src.metal !== target.metal || src.roseCutAt || src.recalled || src.laserDoneAt || sentToStation(src)) return false;
    if (window.LiveNest && LiveNest.closed(src)) return false;
    if (window.Gate && Gate.modern(src.runId) && src.setId && !src.draft) return false;
    // (NOTAKE, Paul 18 Nov 2026: "why would it pull an order from somewhere else to replace one on a new draft?"; the freed room of a new draft offered order 4222232089, 13 days old, from GF Sheet 1 of the Nov 12 Set-1, a RELEASED sheet in a set): the rule above is the rule, whatever
    //  the run's age says: a sheet that is released (full, sent on to its set) or that is in a set is never the place an order is taken from
    if (src.releaseFull || (src.setId && !src.draft)) return false;
    return true;
  }
  /* A pair (or n discs) moves whole. An order whose group has a piece on a sheet other than the ones it moves from and the sheet it moves to (a cut, released,
     sent or unloaded sheet, or none) is left where it is: moving the rest would carry half of a group and leave its partner alone (PairRemove). A single
     piece, and a pair whose pieces are all on the sheets it moves from, are as before. */
  function pairGuard(target) {
    if (!window.PairRemove) return () => false;
    let idx = null, sheetOf = null;
    try { idx = PairRemove.index(pairSrc()); sheetOf = new Map(); for (const sh of allSheets()) for (const c of sh.charms || []) if (c.poolId) sheetOf.set(c.poolId, sh); } catch (_) { return () => false; }
    return k => {
      try {
        const ids = k.pieces.map(z => z.c.poolId), home = new Set([...k.srcs, target]), homeIds = new Set([...home].map(sh => sh.sheetId).filter(Boolean));
        return PairRemove.partnersOutside(ids, idx).some(p => { const sh = sheetOf.get(p.id); if (sh) return !home.has(sh); const pr = window.B && B.pool && B.pool.rows.get(p.id); return !(pr && pr.sheetId && homeIds.has(pr.sheetId)); });
      } catch (_) { return false; }
    };
  }
  function candidatesFor(target) {
    const halfGroup = typeof pairGuard === "function" ? pairGuard(target) : () => false, by = new Map();   // (a test that slices this function out alone has no pairGuard)
    for (const src of allSheets()) {
      if (!movableFrom(src, target)) continue;
      const placed = new Set(src.placements.map(p => p.id));
      for (const c of activeCharms(src)) {
        const rid = ridOf(c); if (!/^\d+$/.test(rid) || !c.poolId || !c.bits || !c.w) continue;
        let k = by.get(rid); if (!k) by.set(rid, k = { rid, pieces: [], srcs: new Set() });
        k.pieces.push({ c, src, placed: placed.has(c.id) }); k.srcs.add(src);
      }
    }
    const rows = new Map(); for (const r of window.Orders ? Orders.rows() : []) { const k = String(r.order.receiptId); if (!rows.has(k)) rows.set(k, []); rows.get(k).push(r); }
    const out = [];
    for (const k of by.values()) {
      const rs = rows.get(k.rid) || [];
      if (rs.some(r => r.hold || ["held", "skipped", "gone"].includes(r.state)) || Cancelled.has(k.rid)) continue;
      if (halfGroup(k)) continue;
      // a saved sheet is never emptied by a move: its record would still name the pieces
      if ([...k.srcs].some(src => src.sheetId && src.placements.length && src.placements.every(p => k.pieces.some(z => z.src === src && z.c.id === p.id)))) continue;
      const at = rs.map(r => window.CharmNestOrders ? CharmNestOrders.orderPlacedAt(r) : 0).concat(k.pieces.map(z => +z.c.orderDate > 1e11 ? +z.c.orderDate : 0)).filter(Boolean);
      k.at = at.length ? Math.min(...at) : 0;
      // a pair, or a group of pieces, never moves in halves: with a piece of one of its groups on a sheet that is not part of this move, it stays where it is
      if (pairHold(k, rs, target)) continue;
      k.row = rs[0] || null; k.area = k.pieces.reduce((n, z) => n + (+z.c.areaPt2 || 0), 0);
      k.waiting = k.pieces.every(z => !z.placed);
      // a waiting order released from hold (frontAt) comes ahead of the other waiting orders, the one released first first (Paul, 5 Oct)
      k.front = k.waiting ? Math.min(...rs.map(r => +r.frontAt || 0).concat(k.pieces.map(z => +z.c.frontAt || 0)).filter(v => v > 0), Infinity) : 0; if (!isFinite(k.front)) k.front = 0;
      out.push(k);
    }
    return out.sort((a, b) => (a.front && b.front ? a.front - b.front : b.front ? 1 : a.front ? -1 : 0) || (a.at || 9e15) - (b.at || 9e15) || a.rid.localeCompare(b.rid));
  }
  /** Why a candidate order must not move (R3, R4): a piece of one of its GROUPS (a pair, discs) sits on a sheet that is neither one of the sheets it comes from nor the one
   *  it goes to (cut, in a set, sent, or just another sheet), so moving the rest would split the group further. "its Right piece is on GF Sheet 2", or "" to move.
   *  Cheap first: a line whose every pool id is among the candidate's own pieces has nothing elsewhere, and OrderPieces is asked for no order that does not need it. */
  function pairHold(k, rows, target) {
    const P = typeof PPL === "function" ? PPL() : null; if (!P) return "";   // (a test that slices candidatesFor out alone has no PPL)
    const have = new Map(); for (const z of k.pieces) { const lk = String(z.c.poolId || "").replace(/_\d+$/, ""); have.set(lk, (have.get(lk) || 0) + 1); }
    if (![...rows].some(r => (r.poolIds || []).length > 1 && have.has(r.key) && have.get(r.key) < r.poolIds.length)) return "";
    const ps = orderPieces(k.rid); if (!ps) return "";
    const okIds = new Set(), mine = new Set(k.pieces.map(z => z.c.poolId));
    for (const sh of [...k.srcs, target]) { if (sh.sheetId) okIds.add(sh.sheetId); okIds.add(sheetWord(sh.sheetId, sh.fileBase, sh)); }
    for (const g of groupsOf(k.rid)) {
      if (g.n < 2 || !g.pieces.some(q => mine.has(q.key))) continue;
      const far = g.pieces.find(q => !mine.has(q.key) && q.on && !okIds.has(q.sheetId) && !okIds.has(q.sheetLabel));
      if (far) return `its ${sideWord(far.side) ? sideWord(far.side) + " piece" : "other piece"} is on ${far.sheetLabel || "another sheet"}`;
    }
    return "";
  }
  function plateGrid(target) {
    const job = buildJob(target), byId = new Map(target.charms.map(c => [c.id, c]));
    const fixed = []; for (const p of target.placements) { const c = byId.get(p.id); if (c && c.bits) fixed.push({ piece: { bits: bitsOf(c), w: c.w, h: c.h, scale: c.scale }, placement: p }); }
    const grid = SV().makeSheetGrid(Object.assign(preCut(target, job.sheet), { fixedPieces: fixed }), job.clearancePt, 2);   // (GOLDEDIT: preCut)
    const angles = [...new Set((job.angles && job.angles.length && job.angles.length <= 36 ? job.angles : Array.from({ length: 36 }, (_, i) => i * 10)).map(a => ((a % 360) + 360) % 360))];
    return { grid, clearancePt: job.clearancePt, angles, key: target.placements.map(p => p.id + p.cxPt + p.cyPt + p.angle).join() };
  }
  function roomBoxes(ghosts) {
    return ghosts.map((g, i) => { const p = g.x.p, hw = (p.wPt || 20) / 2 + 1.5, hh = (p.hPt || 20) / 2 + 1.5; return { i, cx: p.cxPt, cy: p.cyPt, x0: p.cxPt - hw, x1: p.cxPt + hw, y0: p.cyPt - hh, y1: p.cyPt + hh }; });
  }
  // how much of a freed spot is taken again: the piece that left it, put back at its own spot on the sheet as it stands
  // (0 while the room is free, near 1 once a charm sits in it); null when its shape is not known here or it has not left yet
  const TAKEN = 0.15;
  function takenOf(g, G, target) {
    const c = g.x.c, p = g.x.p; if (!G || !c || !c.bits || !c.w || !c.h) return null;
    if (g.x.id && target && target.placements.some(q => q.id === g.x.id)) return null;
    let v = null; try { v = variantOf(c, +p.angle || 0, G.clearancePt); } catch (_) {}
    if (!v || !v.fine.pm.cells) return null;
    return G.grid.overlap(v.fine.pm, Math.round(p.cxPt * 2 - v.solid.cx), Math.round(p.cyPt * 2 - v.solid.cy), 1e9) / v.fine.pm.cells;
  }
  // a spot is taken once something covers enough of it; without a shape to test, once a charm sits near its middle
  function freeStill(g, G, target, near) {
    const f = takenOf(g, G, target);
    return f == null ? !near(g) : f < TAKEN;
  }
  // every piece of the order placed in the room, one after another, each at the tightest legal spot (most contact with
  // its neighbours, nearest the freed outline), exactly as the nest would test it
  async function fitOrder(k, G, boxes, breathe) {
    const grid = G.grid.clone(), res = 2, ringR = 4, spots = [], Sv = SV();
    for (const z of k.pieces.slice().sort((a, b) => (+b.c.areaPt2 || 0) - (+a.c.areaPt2 || 0))) {
      let best = null;
      const score = (v, x, y, b) => {
        if (!grid.fits(v.fine.pm, x, y)) return null;
        const contact = grid.overlap(v._ring, x - ringR, y - ringR, 1e9) / Math.max(1, v._ring.cells);
        return contact - 0.004 * Math.hypot((x + v.solid.cx) / res - b.cx, (y + v.solid.cy) / res - b.cy);
      };
      for (const a of G.angles) {
        const v = variantOf(z.c, a, G.clearancePt); if (!v) continue;
        if (!v._ring) { const rg = Sv.ring(v.fine.bits, v.fine.w, v.fine.h, ringR); v._ring = Sv.packShifted(rg.bits, rg.w, rg.h); }
        for (const b of boxes) {
          const X0 = Math.round(b.x0 * res - v.solid.cx), X1 = Math.round(b.x1 * res - v.solid.cx), Y0 = Math.round(b.y0 * res - v.solid.cy), Y1 = Math.round(b.y1 * res - v.solid.cy);
          for (let y = Y0; y <= Y1; y += 2) for (let x = X0; x <= X1; x += 2) { const s = score(v, x, y, b); if (s != null && (!best || s > best.s)) best = { v, x, y, s, b }; }
        }
        await breathe();
      }
      if (!best) return null;
      for (let dy = -1; dy <= 1; dy++) for (let dx = -1; dx <= 1; dx++) { const s = score(best.v, best.x + dx, best.y + dy, best.b); if (s != null && s > best.s) best = Object.assign({}, best, { x: best.x + dx, y: best.y + dy, s }); }
      grid.stamp(best.v.fine.bits, best.v.fine.w, best.v.fine.h, best.x, best.y);
      spots.push({ c: z.c, src: z.src, placed: z.placed, cxPt: (best.x + best.v.solid.cx) / res, cyPt: (best.y + best.v.solid.cy) / res, angle: best.v.angle, bi: best.b.i });
    }
    return { spots, grid };
  }
  // the whole freed room is planned at once: the waiting orders, oldest first, each tried only in the spots still empty
  // once the ones before it are in, so every freed spot gets its own order and one press can place them all. The search
  // runs in slices, so the window stays smooth; a newer search or another sheet ends it
  async function suggest() {
    const target = fillTarget(), all = (FREED.get(W.id) || []);
    if (!target || !all.length || W.flow) { W.fill = null; renderFill(); return; }
    const tok = W.token, run = W.fillRun = (W.fillRun || 0) + 1;
    const live = () => tok === W.token && run === W.fillRun && W.dlg.open;
    const cands = candidatesFor(target);
    W.fill = { state: "looking", tried: 0, total: cands.length, list: [], spots: all.length, filled: 0 }; renderFill();
    if (!cands.length) { W.fill.state = "none"; renderFill(); return; }
    let G; try { G = plateGrid(target); } catch (e) { console.warn("sheet window: fill grid", e); W.fill = null; renderFill(); return; }
    const ghosts = all.filter(g => { const f = takenOf(g, G, target); return f == null || f < TAKEN; }), boxes = roomBoxes(ghosts);
    W.fill.spots = ghosts.length;
    if (!ghosts.length) { W.fill.state = "none"; renderFill(); return; }
    let last = performance.now();
    const breathe = async () => { if (performance.now() - last > 12) { await pause(0); last = performance.now(); } if (!live()) throw new Error("stale"); };
    const area = b => (b.x1 - b.x0) * (b.y1 - b.y0), t0 = performance.now();
    const open = new Set(boxes.map(b => b.i)), planned = new Set();
    let grid = G.grid;
    try {
      for (const k of cands) {
        if (!open.size || W.fill.list.length >= 8 || performance.now() - t0 > 12000) break;
        W.fill.tried++;
        const room = boxes.filter(b => open.has(b.i));
        if (k.area > room.reduce((n, b) => n + area(b), 0) * 1.6) continue;
        // a saved sheet is never emptied by a move, counting the orders planned before this one
        if ([...k.srcs].some(src => src.sheetId && src.placements.length && src.placements.every(p => planned.has(p.id) || k.pieces.some(z => z.src === src && z.c.id === p.id)))) continue;
        const got = await fitOrder(k, Object.assign({}, G, { grid }), room, breathe);
        if (!got) { if (W.fill.tried % 3 === 0) renderFill(); continue; }
        grid = got.grid; for (const s of got.spots) planned.add(s.c.id);
        const Gn = Object.assign({}, G, { grid });
        for (const b of room) { const f = takenOf(ghosts[b.i], Gn, null); if (f == null ? got.spots.some(s => s.bi === b.i) : f >= TAKEN) open.delete(b.i); }
        W.fill.list.push({ k, spots: got.spots }); W.fill.filled = ghosts.length - open.size; renderFill();
      }
    } catch (e) { if (e.message === "stale") return; console.warn("sheet window: fill search", e); }
    if (!live()) return;
    W.fill.state = W.fill.list.length ? "ready" : "none"; W.fill.key = G.key; renderFill();
  }
  // the planned orders go in one after another, each its own verified move; one that does not go through stops the rest
  // (they stay where they are, and what is still free is planned again)
  async function placeAll(list, target, who) {
    // (GAP G1: on a viewer every planned order goes to the cloud at once, as one request (or a few: four sheets they come from, 60 pieces, each), never one fresh nest after another)
    if (window.CNViewer && CNViewer.on()) return fillCloud(list.map(s => ({ k: s.k, spots: s.spots })), target, who).catch(e => { console.error("sheet window: fill (cloud)", e); toast("Not moved: " + e.message, "bad", 9000); return false; });
    let i = 0;
    try {
      for (; i < list.length; i++) {
        if (!allSheets().includes(target) || target.recalled || target.laserDoneAt || target.roseCutAt || sentToStation(target)) return;
        let ok = false;
        try { ok = await moveIn(list[i].k, list[i].spots, target, who, { part: [i + 1, list.length] }); }
        catch (e) { console.error("sheet window: move", e); toast("Not moved: " + e.message, "bad", 8000); return; }
        if (!ok) return;
      }
    } finally { for (const s of list.slice(i)) unland(s.k.rid); }   // (the orders that did not go are not drawn as landed)
  }
  function renderFill() { steady(W.el.fill, drawFill); }
  function drawFill() {
    const E = W.el, f = W.fill; if (!E.fill) return;
    if (W.add && !W.flow) return renderAdd();
    if (!f || W.flow) { E.fill.hidden = true; E.fill.innerHTML = ""; setGhost(null); return; }
    E.fill.hidden = false;
    const target = fillTarget();
    // several orders that fit together: one press places them all (in the header, so it is never scrolled away)
    const every = f.state === "ready" && f.list.length > 1;
    const allBtn = every ? `<button type="button" class="btn sage xs" data-fl="all" title="Place the ${f.list.length} orders below in the spots shown, one after another (${f.filled} of ${f.spots} freed spots)">Place all ${f.list.length}</button>` : "";
    const head = `<h4>${ICON.fill}<span>Fill the freed room</span>${every ? "" : `<small>${f.state === "looking" ? "" : f.list.length ? "fits, oldest order first" : ""}</small>`}${allBtn}<button type="button" class="swIcon" data-fl="x" title="Hide suggestions" aria-label="Hide suggestions">${ICON.close}</button></h4>`;
    const rows = f.list.map((s, i) => `<li data-i="${i}" data-rid="${esc(s.k.rid)}" style="--i:${i}">${candRow(s.k)}<span class="a">${HAND_BTN}<button type="button" class="btn sage xs" data-fl="place" title="Place it in the spot shown">Place</button></span></li>`).join("");
    const looking = f.state === "looking" ? `<div class="swWait"><span class="owSpin"></span>Trying the waiting orders in the room · ${f.tried} of ${f.total}</div>` : "";
    const none = f.state === "none" ? `<div class="note">No waiting order fits this room yet.${target && (target.draft || !target.setId) ? " New orders that fit go into it as they arrive." : ""}</div>` : "";
    const rest = f.state === "ready" && f.filled < f.spots ? `<div class="note">${f.spots - f.filled === 1 ? "1 freed spot has" : f.spots - f.filled + " freed spots have"} no waiting order that fits yet.${target && (target.draft || !target.setId) ? " New orders that fit go into " + (f.spots - f.filled === 1 ? "it" : "them") + " as they arrive." : ""}</div>` : "";
    E.fill.innerHTML = `<div class="swFill">${head}${rows ? `<ol>${rows}</ol>` : ""}${looking}${rest}${none}</div>`;
    E.fill.querySelector("[data-fl=x]").onclick = () => { setFreed(W.id, []); W.freed = []; W.fill = null; W.fillRun = (W.fillRun || 0) + 1; renderFill(); renderStrip(); renderSheetChips(); paintFx(); };
    const allB = E.fill.querySelector("[data-fl=all]");
    if (allB) {
      const every = { spots: f.list.flatMap(s => s.spots) }, list = f.list.slice();
      allB.onmouseenter = allB.onfocus = () => setGhost(every); allB.onmouseleave = allB.onblur = () => setGhost(null);
      allB.onclick = () => {
        const who = needName(() => { if (allB.isConnected) allB.click(); }); if (!who || !target) return;
        setGhost(null);
        // each row flies onto the plate where its order lands, one after another (Paul, 27 Sep)
        if (!W.flow) list.forEach((s, i) => landRow(E.fill.querySelector(`li[data-i="${f.list.indexOf(s)}"]`), s.spots, s.k.rid, { draw: true, delay: i * 180 }));
        placeAll(list, target, who);
      };
    }
    E.fill.querySelectorAll("li[data-i]").forEach(li => {
      const s = f.list[+li.dataset.i];
      drawThumb(li.querySelector("canvas"), { c: s.spots[0].c });
      li.onmouseenter = () => setGhost(s); li.onmouseleave = () => setGhost(null);
      li.querySelector("[data-fl=hand]").onclick = () => { setGhost(null); startHand(s.k, s.spots); };
      li.querySelector("[data-fl=place]").onclick = () => {
        const who = needName(() => { if (li.isConnected) li.querySelector("[data-fl=place]").click(); }); if (!who || !target) return;
        setGhost(null);
        if (!W.flow) landRow(li, s.spots, s.k.rid, { draw: true });
        moveIn(s.k, s.spots, target, who).catch(e => { console.error("sheet window: move", e); toast("Not moved: " + e.message, "bad", 8000); });
      };
    });
  }
  // the order drawn where it would go, in sage, before anything moves
  function setGhost(s) {
    if ((W.ghost && W.ghost.s) === s) return;
    W.ghost = s ? { s, spots: s.spots, t0: performance.now() } : null;
    if (s && !still()) { W.fx.push({ kind: "ghost", t0: W.ghost.t0, ms: 240 }); fxLoop(); } else paintFx();
  }
  function paintGhost(ctx, now) {
    const g = W.ghost; if (!g || !W.geom) return;
    const t = still() ? 1 : Math.min(1, ((now || performance.now()) - g.t0) / 240), k = W.k;
    for (const s of g.spots) {
      const x = { p: { cxPt: s.cxPt, cyPt: s.cyPt, angle: s.angle, scale: 1 }, c: s.c };
      withPiece(ctx, x, () => {
        ctx.globalAlpha = t; const sc = .92 + .08 * t; ctx.scale(sc, sc);
        ctx.fillStyle = "rgba(95,122,91,.24)"; outlinePath(ctx, x, true); ctx.fill("evenodd");
        if (!backFace()) CharmNestPDF.drawCharm(ctx, x.c, tx0(x.c), k);
        outlinePath(ctx, x); ctx.strokeStyle = "#5f7a5b"; ctx.lineWidth = 1.8 * W.dpr / sc; ctx.stroke();
        ctx.globalAlpha = 1;
      });
    }
  }

  // one waiting or filling order as a row: thumbnail, number, what it is, how old and where it is now
  function candRow(k) {
    const skus = new Map(), ears = new Map(); for (const z of k.pieces) { const n = z.c.sku || (z.c.orderInfo && z.c.orderInfo.sku) || z.c.name || ""; skus.set(n, (skus.get(n) || 0) + 1); if (z.c.side === "L" || z.c.side === "R") (ears.get(n) || ears.set(n, []).get(n)).push(z.c.side); }
    const src = [...k.srcs][0], from = k.waiting ? `waiting on ${sheetWord(src.sheetId, src.fileBase, src)}` : `on ${sheetWord(src.sheetId, src.fileBase, src)}${src.draft || !src.setId ? " · filling" : ""}`;
    return `<canvas class="th" width="88" height="88"></canvas><span class="t"><b>${esc(k.rid)}</b><small>${esc([...skus].map(([n, c]) => (ears.get(n) || []).length === c ? `${n} · ${sidesText(ears.get(n))}` : n + (c > 1 ? " ×" + c : "")).join(", "))}</small><small>${esc([k.at ? "ordered " + ago(k.at) : "", from].filter(Boolean).join(" · "))}</small></span>`;
  }
  const HAND_BTN = `<button type="button" class="swIcon" data-fl="hand" title="Place it by hand: move it on the sheet, scroll to turn, click to drop" aria-label="Place it by hand">${ICON.hand}</button>`;

  /* ── adding an order by hand: any order still waiting or filling on another sheet of this metal. Place lets the nest
     put it where its own grading says; the hand button lets the operator move and turn it into a spot. Either way it
     moves exactly as a suggestion does (saved off its sheet first, read back, stamped). Size never changes: a charm is
     cut at its product's size. ── */
  // the + shows only when some order could come onto this sheet
  function canAdd() { const t = fillTarget(); return !!t && candidatesFor(t).length > 0; }
  function openAdd(q) {
    if (MC.on) return;
    if (W.flow) return toast("One change at a time: wait for the one in progress", "", 3500);
    const target = fillTarget(); if (!target) return;
    stopHand(true); setGhost(null);
    W.add = { q: q || "", all: candidatesFor(target), busy: null, miss: null };
    W.el.fill.innerHTML = ""; renderFill();
    const inp = W.el.fill.querySelector("[data-fl=q]"); if (inp) { inp.focus(); inp.select(); }
  }
  function closeAdd() { stopHand(true); W.add = null; renderFill(); }
  function renderAdd() {
    const E = W.el, a = W.add, target = fillTarget();
    if (!target) { W.add = null; return renderFill(); }
    E.fill.hidden = false; setGhost(null);
    if (!E.fill.querySelector(".swAdd")) {
      E.fill.innerHTML = `<div class="swFill swAdd"><h4>${ICON.add}<span>Add an order to this sheet</span><small>oldest first</small><button type="button" class="swIcon" data-fl="x" title="Close" aria-label="Close">${ICON.close}</button></h4><label class="swFind">${ICON.search}<input data-fl="q" type="search" placeholder="Order number or SKU" autocomplete="off" spellcheck="false"></label><div class="lst"></div></div>`;
      const inp = E.fill.querySelector("[data-fl=q]"); inp.value = a.q;
      inp.oninput = () => { a.q = inp.value.trim(); a.miss = null; renderAddList(); };
      inp.onkeydown = e => { if (e.key === "Enter") { e.preventDefault(); if (a.busy || W.flow) return; const b = E.fill.querySelector(".lst li:first-child [data-fl=place]:not(:disabled)"); if (b) b.click(); } else if (e.key === "Escape" && inp.value && !W.hand) { e.preventDefault(); inp.value = ""; a.q = ""; a.miss = null; renderAddList(); } };
      E.fill.querySelector("[data-fl=x]").onclick = closeAdd;
    }
    renderAddList();
  }
  function addMatches() {
    const a = W.add, q = a.q.toLowerCase();
    return a.all.filter(k => !q || k.rid.includes(q) || k.pieces.some(z => String(z.c.sku || (z.c.orderInfo && z.c.orderInfo.sku) || "").toLowerCase().includes(q)));
  }
  function renderAddList() {
    const E = W.el, a = W.add, host = E.fill.querySelector(".swAdd .lst"), target = fillTarget(); if (!host || !a || !target) return;
    const all = addMatches(), list = all.slice(0, 6), handRid = W.hand && W.hand.k.rid, lock = a.busy || W.flow ? " disabled" : "";
    const rows = list.map((k, i) => {
      const acts = a.busy === k.rid ? `<span class="swWait"><span class="owSpin"></span>Finding room</span>`
        : handRid === k.rid ? `<span class="swWait">${ICON.hand}On the sheet</span>`
        : (a.miss === k.rid ? `<span class="miss" title="The nest found no spot for every piece of it">No room</span>` : "") + HAND_BTN.replace("<button", "<button" + lock) + (a.miss === k.rid ? "" : `<button type="button" class="btn sage xs" data-fl="place"${lock} title="The nest places it in the best free spot">Place</button>`);
      return `<li data-rid="${esc(k.rid)}" style="--i:${i}"${handRid === k.rid ? ' class="on"' : ""}>${candRow(k)}<span class="a">${acts}</span></li>`;
    }).join("");
    const more = all.length > list.length ? `<div class="note">${all.length - list.length} more · type an order number or SKU</div>` : "";
    const none = !all.length ? `<div class="note">${a.q ? "No waiting order matches." : `No order is waiting or filling on another ${esc(CODE[target.metal] || "")} sheet.`}</div>` : "";
    host.innerHTML = (rows ? `<ol>${rows}</ol>` : "") + more + none;
    host.querySelectorAll("li[data-rid]").forEach(li => {
      const k = list.find(z => z.rid === li.dataset.rid); if (!k) return;
      drawThumb(li.querySelector("canvas"), { c: k.pieces[0].c });
      const hb = li.querySelector("[data-fl=hand]"), pb = li.querySelector("[data-fl=place]");
      if (hb) hb.onclick = () => startHand(k);
      if (pb) pb.onclick = () => autoPlace(k);
    });
  }
  // proof that every piece of the order has a legal spot, placed one after another as tight as the solver's own
  // measurement finds (each angle in its own slice, so the window stays smooth)
  async function roomFor(k, G, breathe) {
    const Sv = SV(), grid = G.grid.clone(), spots = []; grid.fineRes = 2;
    for (const z of k.pieces.slice().sort((a, b) => (+b.c.areaPt2 || 0) - (+a.c.areaPt2 || 0))) {
      let best = null;
      for (const ang of G.angles) {
        const v = variantOf(z.c, ang, G.clearancePt); if (!v) continue;
        const r = Sv.bestSpots(grid, [v], 1)[0];
        if (r && (!best || (r.contact || 0) > (best.r.contact || 0) + 1e-6 || (Math.abs((r.contact || 0) - (best.r.contact || 0)) <= 1e-6 && r.x < best.r.x))) best = { r, v };
        if (breathe) await breathe();
      }
      if (!best) return null;
      Sv.stampVariant(grid, best.v, best.r.x, best.r.y);
      spots.push({ c: z.c, src: z.src, placed: z.placed, cxPt: best.r.cxPt, cyPt: best.r.cyPt, angle: best.v.angle });
    }
    return spots;
  }
  async function autoPlace(k) {
    const target = fillTarget(), a = W.add; if (!target || !a || a.busy || W.flow) return;
    const who = needName(() => autoPlace(k)); if (!who) return;
    stopHand(true); a.busy = k.rid; a.miss = null; renderAddList();
    const tok = W.token; let spots = null, last = performance.now();
    try { spots = await roomFor(k, plateGrid(target), async () => { if (performance.now() - last > 12) { await pause(0); last = performance.now(); } }); }
    catch (e) { console.warn("sheet window: room search", e); }
    if (tok !== W.token || W.add !== a) return;
    a.busy = null;
    if (!spots) { a.miss = k.rid; renderAddList(); return; }
    W.add = null;
    // its row flies onto the plate where there is room (the nest picks the exact spot as it writes the sheet)
    if (!W.flow) landRow(W.el.fill.querySelector(`.swAdd li[data-rid="${CSS.escape(k.rid)}"]`), spots, k.rid, {});
    moveIn(k, spots, target, who, { free: true }).catch(e => { console.error("sheet window: add", e); toast("Not added: " + e.message, "bad", 8000); });
  }

  /* ── by hand: the piece follows the pointer and snaps to the nearest legal spot within 3 pt (sage); where it cannot
     go it shows in clay. Scroll or [ ] turns it 10° (Shift: 2°), click or Enter drops it, Backspace takes the last one
     back, Esc stops. Nothing moves until the last piece of the order is down. ── */
  function startHand(k, near) {
    const target = fillTarget(); if (!target || W.flow || MC.on) return;
    let G; try { G = plateGrid(target); } catch (e) { return toast("This sheet cannot be edited by hand: " + e.message, "bad", 6000); }
    const pieces = k.pieces.slice().sort((a, b) => (+b.c.areaPt2 || 0) - (+a.c.areaPt2 || 0));
    const g0 = (FREED.get(W.id) || [])[0], first = near && near.find(s => s.c === pieces[0].c);
    const at = first ? { x: first.cxPt, y: first.cyPt } : g0 ? { x: g0.x.p.cxPt, y: g0.x.p.cyPt } : { x: W.st.wPt / 2, y: W.st.hPt / 2 };
    const grid = G.grid.clone(); grid.fineRes = 2;
    W.hand = { k, target, G, grid, pieces, i: 0, a: first ? first.angle : 0, spots: [], at, pos: null, acc: 0, msg: "" };
    setHover(null); tip(null); W.el.plate.classList.add("hand");
    // the keys (turn, drop, undo, Esc) go to the sheet, not to a search field
    W.dlg.querySelector(".swBox").focus({ preventScroll: true });
    handPos(); renderHand(); paintFx();
    if (W.add) renderAddList();
  }
  function stopHand(quiet) {
    if (!W.hand) return;
    W.hand = null; clearTimeout(W.handMsgT);
    if (W.el.plate) W.el.plate.classList.remove("hand");
    renderHand(); if (!quiet) { paintFx(); if (W.add) renderAddList(); }
  }
  function handPiece() { const h = W.hand; return h && h.pieces[h.i]; }
  function handPos() {
    const h = W.hand, z = handPiece(); if (!h || !z || !h.at) return;
    const v = variantOf(z.c, h.a, h.G.clearancePt); if (!v) { h.pos = null; return; }
    const r = SV().tryPlaceTight(h.grid, v, h.at.x, h.at.y, 3);
    h.pos = r.ok ? { v, x: r.x, y: r.y, cxPt: (r.x + v.solid.cx) / 2, cyPt: (r.y + v.solid.cy) / 2, ok: true } : { v, cxPt: h.at.x, cyPt: h.at.y, ok: false };
  }
  function handMove(e) {
    const h = W.hand, p = toPlate(e); h.at = { x: Math.max(0, Math.min(W.st.wPt, p.x)), y: Math.max(0, Math.min(W.st.hPt, p.y)) };
    handPos(); paintFx();
  }
  function handTurn(d) {
    const h = W.hand; if (!h) return;
    h.a = (((h.a + d) % 360) + 360) % 360; handPos(); paintFx();
    const deg = W.el.hand.querySelector("[data-h=deg]"); if (deg) deg.textContent = h.a + "°";
  }
  function handSay(text) {
    const h = W.hand; if (!h) return; h.msg = text; renderHand();
    clearTimeout(W.handMsgT); W.handMsgT = setTimeout(() => { if (W.hand === h) { h.msg = ""; renderHand(); } }, 1600);
  }
  function handDrop() {
    const h = W.hand, z = handPiece(); if (!h || !z) return;
    if (!h.pos || !h.pos.ok) return handSay("No room there: it would touch a charm or the edge");
    if (h.i + 1 >= h.pieces.length && !needName(() => { if (W.hand === h) handDrop(); })) return;   // (the last piece waits for the name)
    const v = h.pos.v; h.grid.stamp(v.fine.bits, v.fine.w, v.fine.h, h.pos.x, h.pos.y);
    h.spots.push({ c: z.c, src: z.src, placed: z.placed, cxPt: h.pos.cxPt, cyPt: h.pos.cyPt, angle: v.angle });
    h.i++;
    if (h.i < h.pieces.length) { handPos(); renderHand(); paintFx(); return; }
    const who = whoAmI(); if (!who) { handUndo(); return; }
    const { k, target, spots } = h;
    // what was put down by hand stays drawn where it was put, and its row flies into it
    const row = W.el.fill.querySelector(`li[data-rid="${CSS.escape(k.rid)}"]`);
    stopHand(true); W.add = null;
    if (!W.flow) landRow(row, spots, k.rid, { draw: true, now: true });
    paintFx();
    moveIn(k, spots, target, who).catch(e => { console.error("sheet window: by hand", e); toast("Not placed: " + e.message, "bad", 8000); });
  }
  function handUndo() {
    const h = W.hand; if (!h || !h.spots.length) return;
    h.spots.pop(); h.i--;
    h.grid = h.G.grid.clone(); h.grid.fineRes = 2;
    for (const s of h.spots) { const v = variantOf(s.c, s.angle, h.G.clearancePt); h.grid.stamp(v.fine.bits, v.fine.w, v.fine.h, Math.round(s.cxPt * 2 - v.solid.cx), Math.round(s.cyPt * 2 - v.solid.cy)); }
    handPos(); renderHand(); paintFx();
  }
  function renderHand() {
    const E = W.el, h = W.hand; if (!E.hand) return;
    if (!h) { E.hand.hidden = true; E.hand.innerHTML = ""; return; }
    const n = h.pieces.length;
    E.hand.innerHTML = `<span class="t"><b>${esc(h.k.rid)}</b><small>${n > 1 ? `${sideWord((h.pieces[h.i] && h.pieces[h.i].c || {}).side) ? sideWord(h.pieces[h.i].c.side) + " piece" : "piece"} ${h.i + 1} of ${n} · ` : ""}<span data-h="deg">${h.a}°</span></small></span>` +
      `<button type="button" class="swIcon" data-h="l" title="Turn left 10° ( [ or scroll; Shift for 2° )" aria-label="Turn left">${ICON.turnL}</button><button type="button" class="swIcon" data-h="r" title="Turn right 10° ( ] or scroll; Shift for 2° )" aria-label="Turn right">${ICON.turnR}</button>` +
      `<span class="k${h.msg ? " bad" : ""}">${esc(h.msg || (n > 1 && h.i ? "Click to drop the next piece" : "Scroll to turn · click to drop"))}</span>` +
      (h.spots.length ? `<button type="button" class="btn ghost xs" data-h="u" title="Take the last piece back (Backspace)">Undo</button>` : "") +
      `<button type="button" class="btn ghost xs" data-h="x" title="Stop (Esc)">Stop</button>`;
    E.hand.hidden = false;
    E.hand.querySelector("[data-h=l]").onclick = () => handTurn(-10);
    E.hand.querySelector("[data-h=r]").onclick = () => handTurn(10);
    E.hand.querySelector("[data-h=x]").onclick = () => stopHand();
    const u = E.hand.querySelector("[data-h=u]"); if (u) u.onclick = () => handUndo();
  }
  function paintHand(ctx) {
    const h = W.hand; if (!h || !W.geom) return;
    const draw = (s, c, ok, main) => withPiece(ctx, { p: { cxPt: s.cxPt, cyPt: s.cyPt, angle: s.angle, scale: 1 }, c }, () => {
      const x = { p: { cxPt: s.cxPt, cyPt: s.cyPt, angle: s.angle, scale: 1 }, c };
      ctx.fillStyle = ok ? (main ? "rgba(95,122,91,.28)" : "rgba(95,122,91,.18)") : "rgba(176,86,63,.26)"; outlinePath(ctx, x, true); ctx.fill("evenodd");
      CharmNestPDF.drawCharm(ctx, c, tx0(c), W.k);
      outlinePath(ctx, x); ctx.strokeStyle = ok ? "#5f7a5b" : "#b0563f"; ctx.lineWidth = (main ? 1.8 : 1.3) * W.dpr; ctx.stroke();
    });
    for (const s of h.spots) draw(s, s.c, true, false);
    const z = handPiece(); if (z && h.pos) draw({ cxPt: h.pos.cxPt, cyPt: h.pos.cyPt, angle: h.a }, z.c, h.pos.ok, true);
  }
  document.addEventListener("keydown", e => { if (W.hand && e.key === "Backspace" && !e.target.closest("input,textarea,[contenteditable]")) { e.preventDefault(); handUndo(); } });

  /* ── moving an order onto this sheet: off its filling sheet (saved first), onto this one at the spot found, read
     back and stamped. At no point does a saved sheet name a piece another saved sheet names; interrupted between the
     two saves, the pieces are on no sheet and the run places them again (restoreRunSheets), so nothing is lost. ── */
  const JOURNAL = () => "cn.sheetwin.moves" + (typeof WORKSPACE_SANDBOX !== "undefined" && WORKSPACE_SANDBOX ? ":sandbox" : "");
  /* (NOTHINGKEPT (SHEETLIVE stage 3, Paul 27 Nov 2026: "nothing can be on any computer. Everything must be grabbed from the cloud")): the moves on their way are this page's memory only (MOVES); a journal an older page left is read once at start (below) and deleted */
  const MOVES = {};
  function journal(rid, entry) { if (entry) MOVES[rid] = entry; else delete MOVES[rid]; }
  /* GAP G1 (Paul 21 Nov 2026): "Fill the freed room" / Place / Place all / by hand on a staff computer in mode "on" (a viewer) went through moveIn -> rewritePage -> startNest (_byHand):
     a FRESH nest of both saved sheets, asked of the cloud, which arranged again sheets the person never asked to change. Now it is ONE request to the cloud (runCmdPut hop, fill: true;
     the cloud's cmdHopPieces): the pieces go into the freed room exactly where this window planned them (pinned there), every other charm of every sheet stays where it is, the sheets owe
     their files, and nothing is nested again. Nothing is saved, nested or written on this page. Said in words: asked (the steps panel), then the cloud's answer (moved, or why not).
     groups: [{ k, spots: [{ c, src, cxPt, cyPt, angle }] }], one per order; at most four sheets they come from and 60 pieces in one request (more go as further requests). Mode "off": never called. */
  async function fillCloud(groups, target, who) {
    groups = (groups || []).filter(g => g && g.k && Array.isArray(g.spots) && g.spots.length);
    const rids = [...new Set(groups.map(g => String(g.k.rid)))], tName = sheetWord(target.sheetId, target.fileBase, target);
    const what = rids.length === 1 ? `order ${rids[0]}` : `orders ${rids.join(", ")}`, stay = `Nothing was changed: ${what} ${rids.length === 1 ? "stays where it is" : "stay where they are"} and no sheet is nested again`;
    const lost = why => { for (const r of rids) unland(r); return new Error(`${why}. ${stay}`); };
    if (!groups.length) throw lost("nothing was planned for the freed room");
    if (!CNViewer.lane("cmd:hop")) throw lost(`the cloud does not fill the freed room yet (the owner turns on “cmd:hop” in Settings, Cloud carries)`);
    if (groups.some(g => g.spots.some(s => !s.c || !s.c.poolId || !s.src || !s.src.sheetId))) throw lost(`a piece of ${what} is not on a saved sheet yet`);
    const touched = [...new Set([target.sheetId].concat(groups.flatMap(g => g.spots.map(s => s.src.sheetId))))];
    // the requests: four sheets they come from and 60 pieces each at most, whole orders only
    const chunks = [];
    for (const g of groups) {
      const from = new Set(g.spots.map(s => s.src.sheetId));
      if (from.size > 4 || g.spots.length > 60) throw lost(`order ${g.k.rid} lies on more than four sheets or has more than 60 pieces: move it in parts`);
      let c = chunks[chunks.length - 1];
      if (!c || new Set([...c.from, ...from]).size > 4 || c.spots.length + g.spots.length > 60) chunks.push(c = { from: new Set(), spots: [], rids: [] });
      for (const id of from) c.from.add(id);
      c.spots.push(...g.spots); c.rids.push(String(g.k.rid));
    }
    const F = window.CharmNestRunFollow, runId = target.runId || tryDo(() => F.state().runId), dev = tryDo(() => F.dev()) || "";
    if (!runId) throw lost("the run the cloud carries is not known on this computer yet");
    // INSTANT (Paul, 23 Nov 2026): the pieces are drawn where they land at the press and the window is free; the cloud moves them behind the screen, one request after another; a refusal is said in red and they are drawn back
    W.fill = null; tryDo(renderFill);
    const N = window.CNCmdNow;
    chunks.forEach((c, i) => {
      const from = [...c.from], poses = c.spots.map(s => ({ poolId: String(s.c.poolId), cxPt: +s.cxPt, cyPt: +s.cyPt, angle: +s.angle || 0 })), os = `order${c.rids.length > 1 ? "s" : ""} ${c.rids.join(", ")}`;
      const cmd = { type: "hop", fill: true, sourceId: from[0], ...(from.length > 1 ? { sourceIds: from } : {}), targetId: target.sheetId, ids: poses.map(p => p.poolId), poses, metal: target.metal, label: `Fill the freed room on ${tName}: ${os}`,
        ...(i === 0 && !CNInstant.pending("hop") && target.layoutRev != null && Number.isFinite(+target.layoutRev) ? { layoutBase: +target.layoutRev } : {}) };
      const opt = { api: b => api("charmNestLibrary", b, { quiet: true }), runId, dev, by: who, label: cmd.label }; opt.resend = () => N.put(cmd, opt);
      const end = () => { for (const r of c.rids) unland(r); tryDo(() => F.now("fill")); };
      CNInstant.press({ key: "hop", what: `${os.charAt(0).toUpperCase() + os.slice(1)} not moved to ${tName}`, again: false,
        send: async () => { const p = await N.put(cmd, opt); if (!p.id) throw new Error(`${p.error || "the cloud did not answer"}. ${stay}`); const f = await N.follow(p.runId, p.id, opt); if (!f.ok) throw Object.assign(new Error(f.text), { told: true }); return f; },
        done: f => { setFreed(target.sheetId, (FREED.get(target.sheetId) || []).filter(g => !c.spots.some(s => Math.hypot(s.cxPt - g.x.p.cxPt, s.cyPt - g.x.p.cyPt) < Math.max(g.x.p.wPt || 20, g.x.p.hPt || 20) / 2)));   // (the room they took is no longer free)
          end(); tryDo(() => toast(f.text, "ok", 10000)); if (W.dlg && W.dlg.open && touched.includes(W.id) && !W.flow) tryDo(() => open(W.id, { keepWork: true, keepSet: false, glow: poses.map(p => p.poolId) })); },
        back: end });
    });
    return true;
  }
  // o.free: the nest itself picks the spots (spots are only proof that there is room); otherwise each piece is pinned
  // o.headless: the Hold engine's fill (charm-nest-order-hold.js): the same move, nothing drawn, for the sheet it is given
  // o.hop: a person's drag of a charm onto the next or previous sheet of its metal (charm-nest-sheet-hop.js): o.guard(sheet) says why a sheet may not
  //   give or take it now ("" to go; it replaces the run's own movableFrom, so a full or released 10K/14K sheet can give a charm up by hand), no freed room is kept
  async function moveIn(k, spots, target, who, o = {}) {
    // GAP G1 (Paul 21 Nov 2026): on a staff computer in mode "on" (a viewer) Fill the freed room / Place / by hand is ONE request to the cloud (fillCloud), never a fresh nest of both sheets
    if (!o.hop && !o.headless && window.CNViewer && CNViewer.on()) return fillCloud([{ k, spots }], target, who);
    const rid = k.rid, ids = new Set(spots.map(s => s.c.poolId)), ui = !o.headless, sheetId = ui ? W.id : target.sheetId;
    const srcs = [...new Set(spots.map(s => s.src))], tName = sheetWord(target.sheetId, target.fileBase, target);
    const sName = sh => sheetWord(sh.sheetId, sh.fileBase, sh);
    const wait = stepOf("Waiting for the sheets to finish their current step");
    const off = stepOf(`Taking order ${rid} off ${srcs.map(sName).join(", ")}`);
    const saves = srcs.map(sh => ({ sh, name: sName(sh), st: stepOf(`Saving ${sName(sh)} without it`) }));
    const put = stepOf(`Placing it on ${tName}`), labels = stepOf("Remaking the QR labels"), check = stepOf("Checking the saved sheets");
    const work = beginFlow({ state: "working", title: `Moving order ${rid} to ${tName}${o.part ? ` · ${o.part[0]} of ${o.part[1]}` : ""}`, steps: [wait, off, ...saves.map(r => r.st), put, labels, check], note: "" });
    if (!work) return false;
    const all = [target, ...srcs];
    if (!all.some(busy)) work.steps.shift();
    if (ui) { W.fill = null; renderFill(); renderWork(); }
    const paint = () => { if (W.dlg && W.dlg.open && W.work === work) renderWork(); };
    const moved = [];
    let stage = "start";
    journal(rid, { rid, ids: [...ids], from: srcs.map(s => s.sheetId || null), to: target.sheetId, by: who, at: Date.now(), stage });
    try {
      await waitIdle(all, wait, paint);
      // its sheet may have been released, cut or sent while this waited: then the order stays where it is
      if (o.guard) { const why = [...srcs, target].map(sh => o.guard(sh)).find(Boolean); if (why) throw new Error(why); }
      else { const shut = srcs.find(src => !movableFrom(src, target)); if (shut) throw new Error(`${sName(shut)} was released or sent meanwhile, so order ${rid} stays on it`); }
      // the list it was picked from may be minutes old: each piece must still be on the sheet it was listed on (the run
      // passes waiting charms on), and the order must not have been put on hold or cancelled since
      for (const s of spots) { const on = allSheets().filter(sh => sh.charms.includes(s.c)); if (on.length !== 1 || on[0] !== s.src) throw new Error(`order ${rid} went to another sheet meanwhile; pick again from the new list`); }
      if (Cancelled.has(rid) || rowsOfOrder(rid).some(r => (o.hop ? false : r.hold || r.state === "held") || ["skipped", "gone"].includes(r.state))) throw new Error(`order ${rid} was ${o.hop ? "skipped or cancelled" : "put on hold or cancelled"} meanwhile`);   // (HANDMOVE, Paul 9 Nov 2026: a move by hand, o.hop, takes an order on hold too)
      // a pair moves whole: a piece of its group on a sheet that is neither a sheet it leaves nor this one would be left alone (checked again now: the sheets may have changed since the list was made)
      if (pairGuard(target)(k)) throw new Error(`order ${rid} has a pair with a piece on another sheet that cannot give it up, so it stays where it is`);
      { const why = pairHold(k, rowsOfOrder(rid), target); if (why) throw new Error(`order ${rid} stays where it is: ${why} (a pair or group is never moved in halves)`); }
      // the room is tested again as the sheet now stands: something else may have gone into it meanwhile
      const G = plateGrid(target), g2 = G.grid;
      if (o.free) { if (!(await roomFor(k, G, async () => { await pause(0); }))) throw new Error(`there is no room for it on ${tName} now`); }
      else for (const s of spots) {
        const v = variantOf(s.c, s.angle, G.clearancePt), x = Math.round(s.cxPt * 2 - v.solid.cx), y = Math.round(s.cyPt * 2 - v.solid.cy);
        if (!v || !g2.fits(v.fine.pm, x, y)) throw new Error("the room changed while the sheets saved; pick again from the new suggestions");
        g2.stamp(v.fine.bits, v.fine.w, v.fine.h, x, y);
      }
      holdRelease(all);
      // 1 · off the filling sheets
      off.state = "now"; paint();
      for (const src of srcs) {
        const charms = src.charms.filter(c => ids.has(c.poolId)), cids = new Set(charms.map(c => c.id));
        const placements = src.placements.filter(p => cids.has(p.id)), backs = (src.backPool || []).filter(b => ids.has(b.poolId));
        src.charms = src.charms.filter(c => !cids.has(c.id)); src.placements = src.placements.filter(p => !cids.has(p.id));
        src.rejects = (src.rejects || []).filter(id => !cids.has(id));
        if (Array.isArray(src.feedWait)) src.feedWait = src.feedWait.filter(id => !cids.has(id));
        if (src.backPool) src.backPool = src.backPool.filter(b => !ids.has(b.poolId));
        moved.push({ src, charms, placements, backs });
        Orders.keepRest(src);
      }
      hopRedraw([...srcs, target]);   // (HOPDRAW: the sheets it leaves show it gone at once, before they are saved)
      off.state = "ok"; paint();
      // 2 · each filling sheet saved without it first
      stage = "sources"; journal(rid, { rid, ids: [...ids], from: srcs.map(s => s.sheetId || null), to: target.sheetId, by: who, at: Date.now(), stage });
      for (const r of saves) if (!(await rewritePage(r.sh, r.st, paint))) throw new Error(`${r.name} is still saving; order ${rid} stays on it`);
      // 3 · onto this sheet, each piece pinned at the spot it was tested in
      stage = "target"; journal(rid, { rid, ids: [...ids], from: srcs.map(s => s.sheetId || null), to: target.sheetId, by: who, at: Date.now(), stage });
      for (const s of spots) { const c = s.c; delete c.arrivalPin; const resized = s.size != null && s.size !== 1 ? { size:s.size } : {};
        if (s.size != null) c.manual = { by:who, at:Date.now(), ...resized };
        c.pinned = o.free ? null : { cxPt: s.cxPt, cyPt: s.cyPt, angle: s.angle, ...resized }; if (!target.charms.includes(c)) target.charms.push(c); }
      for (const m of moved) if (m.backs.length) target.backPool = (target.backPool || []).concat(m.backs);
      Orders.keepRest(target);
      hopRedraw([target]);   // (HOPDRAW: and it shows on the sheet it goes to at once)
      const saved = await rewritePage(target, put, paint);
      // a sheet that feeds its orders in turns places these on its next turn
      for (const until = Date.now() + 240000; Date.now() < until && (target.feedWait || []).some(id => spots.some(s => s.c.id === id)) || busy(target) && Date.now() < until;) { put.state = "now"; put.detail = "its turn to be placed"; paint(); await pause(400); }
      const placed = new Set(target.placements.map(p => p.id)), missed = spots.filter(s => !placed.has(s.c.id));
      if (missed.length) throw Object.assign(new Error(`order ${rid} did not go in when ${tName} was written`), { putBack: true });
      if (!saved && !target.persistedDone) throw Object.assign(new Error(`${tName} is still saving`), { later: true });
      put.state = "ok"; put.detail = ""; paint();
      await Pool.update([...ids], { sheetId: target.sheetId, sheetName: target.fileBase || null, movedFrom: srcs.map(s => s.sheetId).filter(Boolean).join(",") || null, movedTo: target.sheetId, movedBy: who, movedAt: Date.now() }).catch(e => console.warn("sheet window: pool after move", e));
      // 4 · labels, then read back: on this sheet, off the others
      await remakeLabels(all, labels, paint);
      letGo(all);
      if (o.hop) for (const sh of all) await goldAfter(sh, "were moved between sheets by hand");   // (GOLDEDIT: a 10K / 14K sheet's green line drawn again, a released set's card says it changed)
      const ok = await verifySaved([{ sh: target, name: tName, on: ids }, ...saves.map(r => ({ sh: r.sh, name: r.name, off: ids }))], ids, p => p.sheetId === target.sheetId && p.state !== "abandoned" && p.state !== "superseded", check, paint);
      if (ok) await Pool.update([...ids], { moveVerifiedAt: Date.now() }).catch(() => {});
      journal(rid, null);
      agent({ metal: target.metal, run: target.runId }, "POOL", `Order ${rid} moved by ${who} from ${srcs.map(sheetName).join(", ")} to ${sheetName(target)} ${o.hop ? `by hand (${spots.length === 1 ? "1 piece" : spots.length + " pieces"}, dragged in the sheet window)` : "into the room freed there"}${ok ? "; both saved sheets read back and match" : "; the read-back flagged: " + check.detail}`);
      // the room it took is no longer free
      if (!o.hop) {
        const landed = target.placements.filter(p => spots.some(s => s.c.id === p.id));
        let G2 = null; try { G2 = plateGrid(target); } catch (_) {}
        const left = (FREED.get(sheetId) || []).filter(gh => freeStill(gh, G2, target, g => landed.some(s => Math.hypot(s.cxPt - g.x.p.cxPt, s.cyPt - g.x.p.cyPt) < Math.max(g.x.p.wPt || 20, g.x.p.hPt || 20) / 2)));
        setFreed(sheetId, left);
      }
      hopRedraw(all);   // (HOPDRAW: drawn again as saved)
      work.state = "done"; work.title = ok ? `Order ${rid} moved to ${tName}` : `Order ${rid} moved to ${tName} · check flagged`;
      work.note = (ok ? "Verified: the saved sheets and piece records match. " : "") + (o.hop ? `Moved by ${esc(who)}; it is pinned where it was put on ${esc(tName)}.` : `${srcs.map(s => esc(sName(s))).join(", ")} keep${srcs.length === 1 ? "s" : ""} filling with the next orders.`);
      paint(); endFlow(work);
      if (window.RunCtl) RunCtl.poke();
      if (W.dlg && W.dlg.open && W.id === sheetId) open(sheetId, { keepWork: true, keepSet: false, glow: [...ids] }); else unland(rid);
      return true;
    } catch (e) {
      unland(rid);
      for (const st of work.steps) doneStep(st);
      letGo(all);
      let back = "";
      if (e.later) back = ` It finishes on its card in the Nest tab; the order is on ${tName}.`;
      else if (moved.length) { back = await putBack(moved, target, spots).then(() => ` Order ${rid} went back to ${srcs.map(sName).join(", ")}.`).catch(e2 => ` Putting it back stopped too (${e2.message}); the run places order ${rid} again.`); }
      journal(rid, null);
      hopRedraw(all);   // (HOPDRAW: put back is shown at once too)
      work.state = "failed"; work.title = `Order ${rid} not moved`; work.note = esc(e.message) + "." + esc(back);
      paint(); endFlow(work);
      if (W.dlg && W.dlg.open && W.id === sheetId) open2(sheetId);
      throw e;
    }
  }
  // undo a move that did not complete: off this sheet first (if it went on), then back where each piece was
  async function putBack(moved, target, spots) {
    const cids = new Set(spots.map(s => s.c.id)), quiet = stepOf(""), none = () => {};
    for (const s of spots) s.c.pinned = null;
    if (target.charms.some(c => cids.has(c.id))) {
      target.charms = target.charms.filter(c => !cids.has(c.id)); target.placements = target.placements.filter(p => !cids.has(p.id));
      target.rejects = (target.rejects || []).filter(id => !cids.has(id)); if (Array.isArray(target.feedWait)) target.feedWait = target.feedWait.filter(id => !cids.has(id));
      const bids = new Set(moved.flatMap(m => m.backs.map(b => b.poolId))); if (target.backPool) target.backPool = target.backPool.filter(b => !bids.has(b.poolId));
      Orders.keepRest(target); await rewritePage(target, quiet, none);
    }
    for (const m of moved) {
      for (const c of m.charms) if (!m.src.charms.includes(c)) m.src.charms.push(c);
      for (const p of m.placements) if (!m.src.placements.some(q => q.id === p.id)) m.src.placements.push(p);
      if (m.backs.length) m.src.backPool = (m.src.backPool || []).concat(m.backs);
      Orders.keepRest(m.src); await rewritePage(m.src, quiet, none);
    }
  }
  /* ── MANUALHOP (Paul, 19 Oct 2026: "When I moved the charm from one sheet to another, it took a very long time, and it froze ... There was no
     feedback ... it took me out of the manual mode ... This needs to be a near instantaneous process ... part of the whole manual operations process flow.")
     Root cause of the slowness: a hop went through moveIn, which (after a cloud check the hop awaited first) nested and wrote the source sheet and then
     the target (rewritePage -> startNest: a nest search, .ai, proof, render check and uploads for each, one after the other), remade the QR labels and read
     both back, all before the hand was let go, behind a "Moving order ..." steps panel that held the window (W.flow) for 10 to 20 s.
     Now (moveNow, the sheet hop's way while Manual Control is on): the move is made on the live sheets at once (off A, onto B pinned where it was put, its
     manual mark {by, at}), A's plate drops the piece in the same frame, Manual Control stays on, and a small chip by the plate says "Saving..." then
     "Saved". In the background, one move after another (HOP.chain): the cloud check, both records rewritten from their saved selves (A without the pieces
     first, then B with them: a piece is never on two records), the piece records, a read-back. No nest runs because of a move: both sheets are held
     (sh._manualHold: the run neither nests them nor sends arrivals) and owe their files (MC.owed), which are written as they stand, every charm held where
     it is, with their QR labels, once, when Manual Control is turned off (mcOff -> writeOwed), however many charms were moved meanwhile. A background step
     that fails puts the pieces back where they were, on the screen and on the records, and says so on the chip. ── */
  const HOP = { chain: Promise.resolve(), pending: 0, chip: null, chipT: 0, jobs: [], writing: new Set(), saving: new Map() };   // (saving: MOVEINSTANT 2, sheet -> its moves by hand being saved in the background)   // (jobs, writing: MOVEINSTANT, below)
  /* MOVEINSTANT (Paul 20 Oct 2026: "When I move the charm over from a sheet to another sheet, this particular process still took about 10 seconds and the charm was not visible on the
     sheet where I dropped it until it fully completed ... I thought you said ... everything would happen in the background"; and "every time I move charms between sheets, I still get
     removed from the manual control"). Root cause: the drop itself was instant (moveNow), but the window draws a sheet from its SAVED record (getSheet -> piecesOf), and leaving the sheet
     ended Manual Control (open() -> mcOff). So a sorter who dropped a charm on B and then opened B (its dock, or the note's "Show it") was taken out of Manual Control, B was drawn from a
     record the background save had not written yet (the charm missing), and mcOff ran writeOwed behind its blocking "written as they stand" steps panel until both sheets' files and QR
     labels were made (~10 s), after which the window read B again and only then showed the charm. Now:
       · hopOverlay: a sheet a move is still saving (or saved a moment ago) is drawn as the live sheets hold it, its record patched with the move: on B at once, off A at once;
       · mcCarry: opening another sheet of the same run and metal keeps Manual Control on, now on that sheet (its claim taken, the last one's given back); the sheets moves were made
         between stay held and owe their files, written once Manual Control really ends;
       · writeOwed runs in the background (the small chip by the plate, never the steps panel); a failure says so on the chip and in a toast. */
  /** MOVEINSTANT: a saved record patched with the moves still saving, or saved within the last minute (a read that left before the save wrote): idempotent, in the order they were made. */
  function hopOverlay(rec) {
    if (!rec || !rec.id || !HOP.jobs.length) return rec;
    const now = Date.now(); HOP.jobs = HOP.jobs.filter(j => !j.savedAt || now - j.savedAt < 60000);
    let out = rec;
    for (const j of HOP.jobs) {
      const charms = out.charms || [], placements = out.placements || [], poolIds = (out.poolIds || []).map(String);
      if (out.id === j.src.sheetId && (charms.some(c => j.cids.has(c.id)) || poolIds.some(id => j.ids.has(id)))) {
        const ch = charms.filter(c => !j.cids.has(c.id)), pl = placements.filter(p => !j.cids.has(p.id));
        out = Object.assign({}, out, { charms: ch, placements: pl, poolIds: poolIds.filter(id => !j.ids.has(id)), charmCount: ch.length, placedCount: pl.length, backPool: (out.backPool || []).filter(b => !j.ids.has(b.poolId)) });
      } else if (out.id === j.target.sheetId) {
        const miss = j.spots.filter(s => !charms.some(c => c.id === s.c.id)); if (!miss.length) continue;
        const mid = new Set(miss.map(s => s.c.id));
        const ch = charms.concat(miss.map(s => Object.assign({}, (j.recCharms || []).find(c => c.id === s.c.id) || hopEntry(s.c), s.c.manual ? { manual: s.c.manual, pinned: s.c.pinned } : {})));
        const pl = placements.filter(p => !mid.has(p.id)).concat(miss.map(s => { const lp = j.target.placements.find(p => p.id === s.c.id) || {}, rp = (j.recPlacements || []).find(p => p.id === s.c.id) || { id: s.c.id, name: s.c.name, scale: lp.scale || 1 }; return Object.assign({}, rp, { cxPt: s.cxPt, cyPt: s.cyPt, angle: s.angle, ...(lp.scale ? {scale:lp.scale} : {}) }, lp.wPt ? { wPt: +lp.wPt, hPt: +lp.hPt } : {}); }));
        out = Object.assign({}, out, { charms: ch, placements: pl, poolIds: [...new Set(poolIds.concat(miss.map(s => String(s.c.poolId)).filter(Boolean)))], charmCount: ch.length, placedCount: pl.length });
      }
    }
    return out;
  }
  const hopEntry = c => ({ id: c.id, hash: c.hash, name: c.name, sourceId: c.sourceId, sourceName: c.sourceName, index: c.index, order: c.order || c.id, poolId: c.poolId || null, sku: c.sku || null, areaPt2: +(+c.areaPt2 || 0).toFixed(1), widthPt: +(+c.widthPt || 0).toFixed(2), heightPt: +(+c.heightPt || 0).toFixed(2),
    ...(c.custom === true && Number.isInteger(c.customIndex) && c.customIndex >= 0 ? { customIndex: c.customIndex } : {}) });   // (MULTIDRAW, Paul 28 Nov 2026: a custom piece moved keeps which charm of its file it is)
  const hopIdle = () => HOP.chain.then(() => true, () => true);
  function hopChip(state, text) {
    const E = W.el; if (!E || !E.plateBox) return;
    if (!document.getElementById("mhStyle")) { const s = document.createElement("style"); s.id = "mhStyle"; s.textContent = ".mhChip{position:absolute;left:50%;top:8px;z-index:5;transform:translateX(-50%);display:inline-flex;align-items:center;gap:6px;padding:3px 10px 3px 8px;border:1px solid var(--line);border-radius:999px;background:color-mix(in srgb,var(--card) 94%,transparent);box-shadow:0 4px 14px rgba(30,24,16,.1);font:600 11px var(--sans);color:var(--ink70);pointer-events:none;transition:opacity .25s ease;-webkit-backdrop-filter:blur(8px);backdrop-filter:blur(8px)}.mhChip[hidden]{display:inline-flex;opacity:0}.mhChip i{flex:0 0 9px;width:9px;height:9px;box-sizing:border-box;border-radius:50%;border:2px solid var(--gold2,#caa861);border-top-color:transparent;animation:mhSpin .8s linear infinite}.mhChip.ok i{border:0;background:var(--sage,#5f7a5b);animation:none}.mhChip.bad{border-color:#e7b9aa;color:#8a3a26;max-width:min(520px,90%);white-space:normal}.mhChip.bad i{border:0;background:var(--clay,#b0563f);animation:none}@keyframes mhSpin{to{transform:rotate(360deg)}}@media (prefers-reduced-motion:reduce){.mhChip i{animation:none}}"; document.head.appendChild(s); }
    let n = HOP.chip; if (!n || !n.isConnected) { n = HOP.chip = document.createElement("div"); n.className = "mhChip"; n.dataset.mh = "chip"; n.setAttribute("role", "status"); n.setAttribute("aria-live", "polite"); E.plateBox.appendChild(n); }
    clearTimeout(HOP.chipT); n.hidden = false; n.className = "mhChip" + (state === "ok" ? " ok" : state === "bad" ? " bad" : "");
    n.innerHTML = `<i aria-hidden="true"></i><span></span>`; n.querySelector("span").textContent = text;
    if (state !== "saving") HOP.chipT = setTimeout(() => { n.hidden = true; }, state === "bad" ? 9000 : 3200);
    // (STUCKSPIN, Paul 28 Oct 2026: "The saving icon seems to never go away. It just keeps on spinning") a "Saving…" chip always ends in an outcome: one that is still spinning after
    //  SPIN_MS says so in plain words instead of spinning on (the save itself may still land later: the chip then says "Saved")
    clearTimeout(HOP.watchT); HOP.chipState = state;
    if (state === "saving") HOP.watchT = setTimeout(() => { if (HOP.chipState !== "saving") return; hopChip("bad", `Not saved yet: the save did not finish in ${Math.round(SPIN_MS / 60000)} minutes. Every charm is still where it was put; turn Manual Control off and on to try again`); tryDo(() => toast("The charms moved by hand are not saved yet: the save did not finish in time. Every charm is still where it was put; turn Manual Control off and on to save them again.", "bad", 9000)); }, SPIN_MS * spinScale());
  }
  /* STUCKSPIN (Paul, 28 Oct 2026: "the QR code button does not produce a QR code. It just sits there spinning much like the saving UI pill"): a wait on the run's own turn (a set look, a sheet's
     save) that never comes back must not hold a spinner for good. within(p, ms, why) settles when p does, or rejects with `why` after ms (p itself goes on). */
  const SPIN_MS = 150000, spinScale = () => Math.max(0.01, +window.CN_SPIN_SCALE || 1);   // (CN_SPIN_SCALE: a test's clock, tests/charm-nest/stuck-spinners.cjs; 1 on the page)
  const within = (p, ms, why) => new Promise((res, rej) => { const t = setTimeout(() => rej(Object.assign(new Error(why), { stuck: true })), ms * spinScale()); Promise.resolve(p).then(v => { clearTimeout(t); res(v); }, e => { clearTimeout(t); rej(e); }); });
  const hopChipNow = () => { if (HOP.pending) hopChip("saving", HOP.pending > 1 ? `Saving ${HOP.pending} moves…` : "Saving…"); };
  /** The pieces that went to another sheet leave this window's plate at once (no read of the cloud: the window shows the live sheet). */
  function dropFromPlate(ids) {
    const gone = W.pieces.filter(x => x.poolId && ids.has(x.poolId)); if (!gone.length) return null;
    const gid = new Set(gone.map(x => x.id)), was = { id: W.id, pieces: W.pieces, rec: W.rec };
    W.pieces = W.pieces.filter(x => !gid.has(x.id)); for (const x of gone) { W.byId.delete(x.id); W.byPool.delete(x.poolId); }
    if (W.sel && gid.has(W.sel.id)) W.sel = null; if (W.hover && gid.has(W.hover.id)) W.hover = null;
    if (W.rec) W.rec = Object.assign({}, W.rec, { poolIds: (W.rec.poolIds || []).filter(id => !ids.has(String(id))), placements: (W.rec.placements || []).filter(p => !gid.has(p.id)), charms: (W.rec.charms || []).filter(c => !gid.has(c.id)) });
    plateChanged();
    return Object.assign(was, { now: W.rec });
  }
  /** A move that did not save: its pieces back on the plate it left, as they were (the window has not read its sheet since). */
  function backOnPlate(was) {
    if (!was || W.id !== was.id || W.rec !== was.now || !W.dlg || !W.dlg.open) return false;
    const have = new Set(W.pieces.map(x => x.id)), back = was.pieces.filter(x => !have.has(x.id));
    W.pieces = was.pieces.filter(x => have.has(x.id) || back.includes(x)); for (const x of back) { W.byId.set(x.id, x); if (x.poolId) W.byPool.set(x.poolId, x); }
    W.rec = was.rec; plateChanged(); return true;
  }
  function plateChanged() {
    W.orders = new Map(); for (const x of W.pieces) { const k = x.rid || "—"; if (!W.orders.has(k)) W.orders.set(k, []); W.orders.get(k).push(x); }
    tryDo(paintBase); tryDo(paintFx);
    // (the counts and the orders list a moment later, in a task of their own: the plate is what the eye is on)
    const id = W.id, later = () => { if (W.id === id && W.dlg && W.dlg.open) { tryDo(renderStrip); tryDo(renderSheetPane); } };
    requestAnimationFrame(() => setTimeout(later, 0));   // (right after the frame that shows the plate: soon enough that nothing around the plate shifts under a hand reaching for the next charm)
  }
  /** The move, now: { ok } once it is on the live sheets (its save follows in the background), or { ok: false, why } with nothing changed.
   *  o.guard(sheet) as moveIn's; o.check() -> "" or why the cloud says another computer changed the sheets (run before anything is written). */
  /* HOPDRAW (Paul, 12 Nov 2026: "when I move charms between sheets on the 14 K or the 10 K gold sheets, the sheet I'm removing it from doesn't get updated and the part I removed remains on the
     original sheet and then I have to click on and off a few times for it to disappear"): both sheets of a move are drawn again the moment the move is made on the live sheets (their Nest cards,
     the docks, the sheet pictures elsewhere), and again when its save ends (saved, or put back) */
  function hopRedraw(sheets) {
    for (const sh of sheets) { if (!sh) continue; tryDo(() => window.CN && CN.renderCard && CN.renderCard(sh)); tryDo(() => window.CN && CN.drawPreview && CN.drawPreview(sh)); }
    // (found in a live test, 12 Nov 2026: a charm moved off the sheet under Manual Control left its neighbours red and "8 charms overlap" said: the colours are worked out again for the sheet as it stands)
    if (MC.on && MC.sh && sheets.includes(MC.sh)) { tryDo(() => mcRecolour(null)); tryDo(() => paintFx()); }
    tryDo(() => window.SheetHop && SheetHop.refresh && SheetHop.refresh(true)); tryDo(() => window.LivePreview && LivePreview.tick());
    tryDo(() => window.Session && Session.schedule());
  }
  function moveNow(k, spots, target, who, o = {}) {
    const rid = k.rid, ids = new Set(spots.map(s => s.c.poolId)), srcs = [...new Set(spots.map(s => s.src))], src = srcs[0];
    if (srcs.length !== 1 || src === target) return { ok: false, why: "the pieces are not on one other sheet" };
    // the same guards moveIn applies, without waiting for anything
    const why = o.guard ? [src, target].map(sh => o.guard(sh)).find(Boolean) : ""; if (why) return { ok: false, why };
    if ([src, target].some(sh => sheetWorking(sh) || HOP.writing.has(sh))) return { ok: false, why: "a sheet is being nested or saved right now; try again once it has saved" };   // (HOP.writing: MOVEINSTANT, a sheet written as it stands in the background)
    for (const s of spots) { const on = allSheets().filter(sh => sh.charms.includes(s.c)); if (on.length !== 1 || on[0] !== src) return { ok: false, why: `order ${rid} went to another sheet meanwhile` }; }
    if (Cancelled.has(rid) || rowsOfOrder(rid).some(r => ["skipped", "gone"].includes(r.state))) return { ok: false, why: `order ${rid} was skipped or cancelled meanwhile` };   // (HANDMOVE, Paul 9 Nov 2026: an order on hold or in Review is moved by hand too)
    if (pairGuard(target)(k)) return { ok: false, why: `order ${rid} has a pair with a piece on another sheet that cannot give it up, so it stays where it is` };
    { const w = pairHold(k, rowsOfOrder(rid), target); if (w) return { ok: false, why: `order ${rid} stays where it is: ${w} (a pair or group is never moved in halves)` }; }
    // the room, as the sheet stands this instant: each pose through Manual Control's one check (its grid of the sheet is the one the hop's fit test
    // just built, kept by the sheet's layout: no new grid is made on the drop), the pieces among themselves as the hop's search stamped them
    const clr = +S.settings.clearancePt || 0, vs = [];
    for (const s of spots) {
      const pose = { cxPt: s.cxPt, cyPt: s.cyPt, angle: normDeg(s.angle), size: s.size ?? mcPlacedSize(s.c, src.placements.find(p => p.id === s.c.id)) };
      const res = mcLocked(target, s.c) ? { ok: false, reason: mcLocked(target, s.c) } : mcCheck(mcGrid(target, s.c.id, null), s.c, pose, 0, true);
      // (o.free, Paul 27 Oct 2026: "The user must never be rejected from moving charms between sheets of the same colour even though they don't fit": the sheet hop found no free room and puts
      //  the pieces where they were let go; an overlap or the margin is taken, red, as Manual Control's own drop takes it (MCFREE). What cannot be checked at all is still refused)
      if (!res.ok && !(o.free && mcFree(res))) return { ok: false, why: `the room changed (${String(res.reason || "it no longer fits there").replace(/\.$/, "")}); try again` };
      const v = mcVariant(s.c, pose.angle, pose.size, clr); if (!v) return { ok: false, why: "its outline is not known here" };
      vs.push(v);
    }
    // on the live sheets now: off A, onto B pinned where it was put (no nest is asked for: both stay held until Manual Control is turned off)
    const at = Date.now(), cids = new Set(spots.map(s => s.c.id));
    const undo = { src, target, charms: src.charms.filter(c => cids.has(c.id)), placements: src.placements.filter(p => cids.has(p.id)).map(p => Object.assign({}, p)), backs: (src.backPool || []).filter(b => ids.has(b.poolId)), pins: spots.map(s => ({ c: s.c, pinned: s.c.pinned, arrivalPin: s.c.arrivalPin, manual: s.c.manual })) };
    src.charms = src.charms.filter(c => !cids.has(c.id)); src.placements = src.placements.filter(p => !cids.has(p.id));
    src.rejects = (src.rejects || []).filter(id => !cids.has(id)); if (Array.isArray(src.feedWait)) src.feedWait = src.feedWait.filter(id => !cids.has(id));
    if (src.backPool) src.backPool = src.backPool.filter(b => !ids.has(b.poolId));
    spots.forEach((s, i) => {
      const c = s.c, v = vs[i], was = undo.placements.find(p => p.id === c.id) || {}, size = s.size ?? mcPlacedSize(c, was), scale = mcPlacedScale(c, was, size);
      delete c.arrivalPin; c.pinned = Object.assign({ cxPt: s.cxPt, cyPt: s.cyPt, angle: s.angle }, size && size !== 1 ? { size } : {});
      c.manual = Object.assign({ by: who, at }, size && size !== 1 ? { size } : {});
      if (!target.charms.includes(c)) target.charms.push(c);
      target.placements = target.placements.filter(p => p.id !== c.id).concat(Object.assign({}, was, { id: c.id, scale, cxPt: s.cxPt, cyPt: s.cyPt, angle: s.angle, wPt: v.solid.w / 2, hPt: v.solid.h / 2 }));
    });
    if (undo.backs.length) target.backPool = (target.backPool || []).concat(undo.backs);
    const held = MC.on && MC.sh === src;
    if (held) { target._manualHold = true; MC.owed.add(src); MC.owed.add(target); undo.mc = [...cids].map(id => [id, MC.from.get(id), MC.edits.get(id)]); for (const id of cids) { MC.edits.delete(id); MC.from.delete(id); } if (MC.sel && cids.has(MC.sel.id)) { MC.sel = null; MC.lift = null; MC.valid = null; MC.G = null; } }
    // (MOVEINSTANT: the moved pieces' own saved entries, while the window still holds the sheet they left: B is drawn with them before its record is written, hopOverlay)
    const recCharms = W.id === src.sheetId && W.rec ? (W.rec.charms || []).filter(c => cids.has(c.id)) : null, recPlacements = W.id === src.sheetId && W.rec ? (W.rec.placements || []).filter(p => cids.has(p.id)) : null;
    if (W.dlg && W.dlg.open && W.id === src.sheetId) undo.plate = dropFromPlate(ids);
    journal(rid, { rid, ids: [...ids], from: [src.sheetId], to: target.sheetId, by: who, at, stage: "start" });
    // its save, after the moves before it
    HOP.pending++; hopChipNow();
    const job = { rid, ids, cids, src, target, who, spots, undo, check: o.check, failed: o.failed, held, at, recCharms, recPlacements };
    HOP.jobs.push(job);   // (MOVEINSTANT: any reading of A or B meanwhile is drawn with the move made, hopOverlay)
    hopRedraw([src, target]);   // (HOPDRAW: the sheet it left shows it gone at once)
    HOP.chain = HOP.chain.then(() => hopSaveTry(job)).then(() => true, e => { console.warn("sheet window: move not saved", e); return false; }).then(ok => {
      HOP.pending--;
      if (ok) job.savedAt = Date.now(); else HOP.jobs = HOP.jobs.filter(x => x !== job);
      if (HOP.pending) hopChipNow(); else if (ok) hopChip("ok", "Saved");
      else if (HOP.chipState === "saving") hopChip("bad", "Not moved: the move could not be saved; the charm is back where it was");   // (STUCKSPIN 28 Oct 2026: a failure that put nothing on the chip never leaves it spinning)
      // (STUCKSPIN: the next move waits for these two sheets' write at most SPIN_MS; one that never comes back says so, and the moves after it are saved)
      if (ok && !job.held) return within(writeOwed([src, target], null, true), SPIN_MS + 60000, "the two sheets were not written in time").catch(e => { if (e && e.stuck && HOP.chipState === "saving") hopChip("bad", `Not saved yet: ${e.message}; every charm is still where it was put`); throw e; });   // (no Manual Control to end: the two sheets are written as they stand now)
    }).catch(e => console.warn("sheet window: after a move", e)).then(() => hopRedraw([src, target]));   // (the chain stays whole: the next move's save always runs) (HOPDRAW: drawn again as saved)
    return { ok: true };
  }
  const sheetRec = id => api("charmNestLibrary", { op: "getSheet", id }, { quiet: true, timeoutMs: 12000 }).then(r => (r && r.sheet) || null);
  const putRec = async patch => { const r = await api("charmNestLibrary", { op: "putSheet", sheet: patch }, { quiet: true, timeoutMs: 15000 }); if (r && r.error) throw new Error(r.error); try { const pg = allSheets().find(p => p.sheetId === patch.id); if (pg && r && Number.isFinite(+r.layoutRev)) pg.layoutRev = +r.layoutRev; } catch (_) {} return r; };   // (CLOUDALL C1, Paul 13 Nov 2026: "Everything must be on the cloud nothing can be on one computer"): the sheet held here knows the revision this move wrote, so its own next save is not taken for an older copy
  const recOrders = (charms, placements) => { const by = new Map(charms.map(c => [c.id, c])); return [...new Set(placements.map(p => { const c = by.get(p.id); return c && c.order ? String(c.order).split("/")[0] : null; }).filter(Boolean))]; };
  const membership = r => ({ id: r.id, charms: r.charms || [], placements: r.placements || [], poolIds: r.poolIds || [], orders: r.orders || [], charmCount: (r.charms || []).length, placedCount: (r.placements || []).length, backPool: r.backPool || [] });
  /** One move saved: the cloud check, A's record without the pieces, B's record with them, the piece records, a read-back. A failure puts it all back. */
  async function hopSaveTry(j) { for (j.tries = 0; ; j.tries++) { try { return await hopSave(j); } catch (e) { if (!e.retry) throw e; await pause(1500 * (j.tries + 1)); } } }
  async function hopSave(j) {
    const { rid, ids, cids, src, target, who, spots } = j;
    let ra = null, aWritten = false;
    try {
      if (j.check) { const stale = await j.check(); if (stale) throw new Error(stale); }
      let rb; [ra, rb] = await Promise.all([sheetRec(src.sheetId), sheetRec(target.sheetId)]);
      if (!ra || !rb) throw new Error("one of the two sheets is no longer in the Library");
      // (GOLDEDIT, Paul 27 Oct 2026: a 10K / 14K sheet whose record holds a green line or a recorded cut this page had not given up (another computer drew it meanwhile) gives it up now, before
      //  anything is written: refused only by the laser's mark, and then nothing is written)
      { const gw = await goldOpen([src, target], { recs: new Map([[src, ra], [target, rb]]) }); if (gw) throw new Error(gw); }
      // each record rewritten from its saved self: only these pieces change sheets (the files stay as they are until the sheets are written as they stand)
      const moved = (ra.charms || []).filter(c => cids.has(c.id)), mPl = new Map((ra.placements || []).filter(p => cids.has(p.id)).map(p => [p.id, p])), backs = (ra.backPool || []).filter(b => ids.has(b.poolId));
      const aCharms = (ra.charms || []).filter(c => !cids.has(c.id)), aPl = (ra.placements || []).filter(p => !cids.has(p.id));
      const patchA = { id: src.sheetId, charms: aCharms, placements: aPl, poolIds: (ra.poolIds || []).filter(id => !ids.has(String(id))), orders: recOrders(aCharms, aPl), charmCount: aCharms.length, placedCount: aPl.length, backPool: (ra.backPool || []).filter(b => !ids.has(b.poolId)), filesOwed: j.at };
      const live = new Map(target.placements.map(p => [p.id, p]));
      const entry = hopEntry;
      const bCharms = (rb.charms || []).filter(c => !cids.has(c.id)).concat(spots.map(s => Object.assign({}, moved.find(c => c.id === s.c.id) || entry(s.c), s.c.manual ? { manual: s.c.manual, pinned: s.c.pinned } : {})));
      const bPl = (rb.placements || []).filter(p => !cids.has(p.id)).concat(spots.map(s => { const lp = live.get(s.c.id) || {}; return Object.assign({}, mPl.get(s.c.id) || { id: s.c.id, name: s.c.name, scale: lp.scale || 1 }, { cxPt: s.cxPt, cyPt: s.cyPt, angle: s.angle, ...(lp.scale ? {scale:lp.scale} : {}) }, lp.wPt ? { wPt: +lp.wPt, hPt: +lp.hPt } : {}); }));
      const patchB = { id: target.sheetId, charms: bCharms, placements: bPl, poolIds: [...new Set((rb.poolIds || []).map(String).concat([...ids]))], orders: recOrders(bCharms, bPl), charmCount: bCharms.length, placedCount: bPl.length, backPool: (rb.backPool || []).filter(b => !ids.has(b.poolId)).concat(backs), filesOwed: j.at };
      journal(rid, { rid, ids: [...ids], from: [src.sheetId], to: target.sheetId, by: who, at: j.at, stage: "sources" });
      await putRec(patchA); aWritten = true;
      journal(rid, { rid, ids: [...ids], from: [src.sheetId], to: target.sheetId, by: who, at: j.at, stage: "target" });
      await putRec(patchB);
      await Pool.update([...ids], { sheetId: target.sheetId, sheetName: target.fileBase || null, movedFrom: src.sheetId || null, movedTo: target.sheetId, movedBy: who, movedAt: Date.now() }).catch(e => console.warn("sheet window: pool after move", e));
      journal(rid, null);
      // read back: on B, off A, the piece records on B
      const [a2, b2, pr] = await Promise.all([sheetRec(src.sheetId), sheetRec(target.sheetId), api("charmNestLibrary", { op: "poolGet", poolIds: [...ids] }, { quiet: true, timeoutMs: 12000 }).catch(() => null)]);
      const has = (r, id) => ((r && r.poolIds) || []).map(String).includes(id);
      const ok = [...ids].every(id => has(b2, id) && !has(a2, id)) && !!pr && Object.values(pr.pools || {}).every(p => p.sheetId === target.sheetId);
      if (ok) Pool.update([...ids], { moveVerifiedAt: Date.now() }).catch(() => {});
      agent({ metal: target.metal, run: target.runId }, "POOL", `Order ${rid} moved by ${who} from ${sheetName(src)} to ${sheetName(target)} by hand (${spots.length === 1 ? "1 piece" : spots.length + " pieces"}, dragged in the sheet window)${ok ? "; both saved sheets read back and match" : "; the read-back did not match yet"}; the two sheets' files are written as they stand when Manual Control is turned off`);
      return true;
    } catch (e) {
      // (a cloud that did not answer, before anything was written: tried again, twice, before the move is put back)
      if (j.tries < 2 && !aWritten && /could not be read|timed? ?out|failed to fetch|network|no answer|no longer in the Library/i.test(String(e.message || e)) && !/another computer/i.test(String(e.message || e))) throw Object.assign(e, { retry: true });
      // put back: A's record as it was (the only one written before a failure), then the live sheets and the plate as they were
      let back = "";
      if (aWritten && ra) back = await putRec(Object.assign(membership(ra), { id: src.sheetId })).then(() => "", e2 => ` Putting its record back stopped too (${e2.message}); the run places order ${rid} again.`);
      journal(rid, null);
      HOP.jobs = HOP.jobs.filter(x => x !== j);   // (MOVEINSTANT: no longer drawn as moved)
      hopUndo(j.undo);
      // (MOVEINSTANT: and said where it cannot be missed, not only on the chip by the plate)
      tryDo(() => toast(`Order ${rid} was not moved to ${sheetWord(target.sheetId, target.fileBase, target)}: ${String(e.message || e).replace(/\.$/, "")}. ${spots.length === 1 ? "The charm is" : "Its pieces are"} back on ${sheetWord(src.sheetId, src.fileBase, src)}, where ${spots.length === 1 ? "it was" : "they were"}.${back}`, "bad", 9000));
      hopChip("bad", `Not moved: ${String(e.message || e).replace(/\.$/, "")}. ${spots.length === 1 ? "The charm is" : "Its pieces are"} back on ${sheetWord(src.sheetId, src.fileBase, src)}.${back}`);
      if (j.failed) tryDo(() => j.failed(String(e.message || e) + back));
      throw e;
    }
  }
  /** A move whose save failed: the pieces back on their sheet, where they were, as the screen showed them before. */
  function hopUndo(u) {
    const { src, target } = u, cids = new Set(u.charms.map(c => c.id)), bids = new Set(u.backs.map(b => b.poolId));
    target.charms = target.charms.filter(c => !cids.has(c.id)); target.placements = target.placements.filter(p => !cids.has(p.id));
    if (target.backPool) target.backPool = target.backPool.filter(b => !bids.has(b.poolId));
    for (const c of u.charms) if (!src.charms.includes(c)) src.charms.push(c);
    for (const p of u.placements) if (!src.placements.some(q => q.id === p.id)) src.placements.push(p);
    if (u.backs.length) src.backPool = (src.backPool || []).concat(u.backs);
    for (const q of u.pins) { q.c.pinned = q.pinned; if (q.arrivalPin) q.c.arrivalPin = q.arrivalPin; else delete q.c.arrivalPin; if (q.manual) q.c.manual = q.manual; else delete q.c.manual; }
    tryDo(() => window.SheetHop && SheetHop.refresh());
    // the plate it left shows them again at once, as they were (a window that has read its sheet since shows the live sheet already)
    // (MOVEINSTANT: a window that read either sheet since, drawn with the move made (hopOverlay), reads it again: the pieces back where they were, Manual Control kept)
    if (!backOnPlate(u.plate) && W.dlg && W.dlg.open && (W.id === src.sheetId || W.id === target.sheetId) && !W.flow) tryDo(() => open2(W.id));
    // (and Manual Control holds them as it did: where each stood when it was turned on, and a move by hand not saved yet)
    if (u.mc && MC.on && MC.sh === src) for (const [id, from, edit] of u.mc) { if (from) MC.from.set(id, from); if (edit) { MC.edits.set(id, edit); const x = W.byId.get(id); if (x && W.id === src.sheetId) mcShow(x, edit); } }
    if (W.dlg && W.dlg.open && W.id === src.sheetId) { tryDo(paintBase); tryDo(paintFx); }
  }
  /* GOLDEDIT (Paul, 27 Oct 2026: "the users should be able to add and remove charms from 10 K and 14 K gold sheets even after the green cut line has been approved and even after the entire sheet
     has been approved ... until such time a sheet has been cut on a laser and marked as cut by the user"). Before a 10K / 14K sheet's charms change by hand, what was drawn or recorded for its layout
     as it stood is given up (RoseStock.reopen: its contour and green lines, a recorded cut set aside, on the server first), so the change can be saved (the server keeps a lined or cut layout as it is
     otherwise) and the line drawn again for the new layout after it. Called only for a change being saved (Manual Control's save with a charm moved, a hop that lands), never when Manual Control
     merely starts. o.recs: Map sheet -> its record as just read (the cloud may hold a line this page has not loaded); o.cutOnly: only a recorded cut. → "" when they may change now, else why not. */
  async function goldOpen(list, o = {}) {
    for (const sh of [...new Set(list)].filter(Boolean)) {
      if (!MANUAL_METALS.includes(sh.metal)) continue;
      if (sh.roseRedraw) sh.roseRedraw.written = false;   // (a line still owed waits for this change's write too: goldAfter)
      sh._goldWrite = Date.now();   // (and its card makes no contour until then: one made between the move and its write is of a layout the cloud does not hold yet)
      const rec = (o.recs && o.recs.get(sh)) || null, name = sheetWord(sh.sheetId, sh.fileBase, sh);
      if (laserCut(sh, rec)) return `${name} has been cut on the laser: its charms can no longer change`;
      const cut = !!(sh.roseCutAt || (rec && rec.roseCutAt)), lined = cut || !!(sh.rosePlan || sh.roseProtected || sh.rosePlanHash || (rec && (rec.rosePlanJson || rec.roseProtectedJson || rec.rosePlanHash)));
      if (!(o.cutOnly ? cut : lined)) continue;
      if (!window.RoseStock || typeof RoseStock.reopen !== "function") return `${name}'s green line cannot be set aside in this page; reload it`;
      // (ITEM 4, Paul 21 Nov 2026: o.patch, Manual Control's save: ONE sheetLayoutPatch follows, which in mode "on" sets the line aside on the server itself; a staff computer's roseReopen is refused there)
      try { await RoseStock.reopen(sh, Object.assign({ by: whoAmI() || undefined, force: true }, o.patch ? { patch: true } : {})); } catch (e) { return String((e && e.message) || e || "it could not be changed").replace(/\.$/, ""); }
    }
    return "";
  }
  /** GOLDEDIT: after a 10K / 14K sheet's charms changed by hand and the sheet was written: the green line it had is drawn again for the charms as they now stand (RoseStock.redraw; with charms
   *  left overlapping, once they are moved clear, by its card), and a set already released (approved for laser cutting, sent to the station, its labels made) has its files written again and
   *  says on its card and the sheet's what changed (Review.inPlaceRefile: releasedChange), so the laser never cuts from files made before the change. Never throws. */
  async function goldAfter(sh, what) {
    if (!sh || !(MANUAL_METALS.includes(sh.metal) || sh.metal === "rose") || !allSheets().includes(sh)) return;   // (RGHAND: a Rose Gold sheet changed by hand: a released set's files written again, its card says so)
    delete sh._goldWrite; sh._roseError = null;   // (its card may make its contour again now: a refusal met before the write is not this layout's)
    if (laserCut(sh)) return;
    // (STUCKSPIN 28 Oct 2026: neither holds the save's outcome for good: each goes on by itself past its minute, and the card says what it did)
    try { if (sh.roseRedraw && window.RoseStock && typeof RoseStock.redraw === "function") await within(RoseStock.redraw(sh), 60000, "the green line was not drawn again in a minute"); } catch (e) { console.warn("sheet window: green line drawn again", e); }
    try {
      if (window.Review && typeof Review.inPlaceRefile === "function") {
        const name = sheetWord(sh.sheetId, sh.fileBase, sh);
        await within(Review.inPlaceRefile(sh, null, true, { word: set => `${set.name} changed after it was ${set.committedAt ? "sent to the laser station" : set.processReady || set.laserSetPending || sh.processReady || sh.laserSetPending ? "approved for laser cutting" : "released"}: ${name}'s charms ${what || "were changed by hand"} — its files are written again` }), 60000, "its set's files were not written again in a minute");
      }
    } catch (e) { console.warn("sheet window: released set changed", e); }
    tryDo(() => window.CN && CN.renderCard && CN.renderCard(sh));
  }
  /** The sheets the charms moved between, written as they stand (every charm kept where it is: no search moves one), with their QR labels. owner: the
   *  sheet whose Manual Control claim is given back after. It runs when Manual Control is turned off, never during a move.
   *  MOVEINSTANT (Paul 20 Oct 2026): always in the background, the small chip by the plate saying "Saving…" then "Saved" (it used to hold the window behind a
   *  "written as they stand" steps panel for ~10 s); a sheet that could not be written says so on the chip and in a toast. (quiet: kept for its callers; no panel either way) */
  async function writeOwed(sheets, owner, quiet) {   // eslint-disable-line no-unused-vars
    const list = [...new Set(sheets)].filter(sh => sh && allSheets().includes(sh));
    for (const sh of list) { delete sh._manualHold; delete sh._manualAsked; }
    if (!list.length) { if (owner) await mcRelease(owner.sheetId); return false; }
    for (const sh of list) HOP.writing.add(sh);   // (no move and no Manual Control on these sheets until they are written: mcBlock, moveNow)
    const names = list.map(sh => sheetWord(sh.sheetId, sh.fileBase, sh)).join(" and ");
    let bad = "";
    const wrote = [];   // (GOLDEDIT: the 10K / 14K sheets written, made right after: goldAfter)
    try {
      for (const until = Date.now() + 300000; W.flow && Date.now() < until;) await pause(300);
      HOP.writes = (HOP.writes || 0) + 1; hopChip("saving", "Saving…");
      const steps = list.map(sh => ({ sh, st: stepOf(`Writing ${sheetWord(sh.sheetId, sh.fileBase, sh)} as it stands`) })), labels = stepOf(`Remaking the QR label${list.length === 1 ? "" : "s"}`);
      const paint = () => {};
      for (const { sh, st } of steps) {
        try {
          // everything on it stays where it is: only its files, its check and its record are made again (appendOnly: the nest keeps every charm it has)
          if (sh.placements.length) { sh.appendOnly = sh.intakeAppend = true; sh.dirty = true; if (!busy(sh)) sh.status = "ready"; }
          holdRelease([sh]);
          if (await rewritePage(sh, st, paint, { manual: true })) { wrote.push(sh); await putRec({ id: sh.sheetId, filesOwed: null }).catch(() => {}); }   // (its record no longer owes its files: filesOwed, set by a move)
          else if (st.state === "bad") bad = bad || st.detail || "it could not be written";
        } catch (e) { st.state = "bad"; st.detail = e.message; bad = bad || e.message; }
        letGo([sh]);
      }
      await remakeLabels(list, labels, paint).catch(e => { labels.state = "bad"; labels.detail = e.message; bad = bad || `the QR label${list.length === 1 ? "" : "s"} could not be made again (${e.message})`; });
      for (const sh of wrote) await goldAfter(sh, "were moved between sheets by hand");
      if (owner) await mcRelease(owner.sheetId);
    } finally {
      for (const sh of list) HOP.writing.delete(sh);
      HOP.writes = Math.max(0, (HOP.writes || 1) - 1);
    }
    if (bad) {
      hopChip("bad", `${names}: not written (${String(bad).replace(/\.$/, "")})`);
      tryDo(() => toast(`${names} could not be written as ${list.length === 1 ? "it stands" : "they stand"}: ${String(bad).replace(/\.$/, "")}. Every charm is still where it was put; see the sheet's card in the Nest tab.`, "bad", 9000));
    } else if (!HOP.pending && !HOP.writes) hopChip("ok", "Saved");
    if (W.dlg && W.dlg.open && list.some(sh => sh.sheetId === W.id) && !MC.on && !W.flow) open(W.id, { keepWork: true, keepSet: false });
    return !bad;
  }
  // a move this browser was making when it was closed: its pieces are wherever the saved sheets put them (a piece on
  // no sheet is placed again by the run); the interruption is written to the run's log once
  setTimeout(() => {
    let j = {}; try { j = JSON.parse(localStorage.getItem(JOURNAL()) || "{}"); localStorage.removeItem(JOURNAL()); } catch (_) {}   // (NOTHINGKEPT: an older page's journal, once, then deleted)
    for (const e of Object.values(j)) {
      const where = new Set((e.ids || []).map(id => { const sh = window.Pool && Pool.sheetOf(id); return sh ? sheetName(sh) : "no sheet yet (placed again by the run)"; }));
      try { agent({ pool: true }, "warn", `A move of order ${e.rid} by ${e.by || "someone"} was interrupted (${e.stage}); its pieces are on ${[...where].join(", ") || "no sheet"}.`); } catch (_) {}
      journal(e.rid, null);
    }
  }, 30000);

  /* ── On hold, in the sheet window: every order a person put on hold or took off a sheet, with Put back and Cancel ── */
  function heldOrders() {
    const by = new Map();
    for (const r of window.Orders ? Orders.rows() : []) {
      if (!r.hold || r.state === "gone") continue;
      const rid = String(r.order.receiptId); if ((W.going.get(rid) || {}).how === "cancel") continue;   // (being cancelled: its row has folded away)
      if (alive(BACKNOW, rid)) continue;   // (INSTANT: released here at the press)
      if (!by.has(rid)) by.set(rid, []); by.get(rid).push(r);
    }
    return [...by].map(([rid, rows]) => ({ rid, rows, at: Math.max(0, ...rows.map(r => +r.heldAt || 0)) }))
      .sort((a, b) => b.at - a.at || a.rid.localeCompare(b.rid));
  }
  function renderHeld(force) {
    // (a refresh while someone is typing why an order is cancelled, or while a release runs, waits for them)
    // (a row that has already left, as a copy, does not wait with them)
    if (!force && W.el.orders.querySelector(".swHeld .acts.confirm, .swHeld [data-h=back]:disabled")) { for (const n of [...W.el.orders.children]) if (n._mLeaving) closeGap(n); return; }
    const E = W.el, q = W.q, list = heldOrders().filter(h => !q || h.rid.includes(q) || h.rows.some(r => `${r.spec?.designSku || r.line.sku} ${r.hold}`.toLowerCase().includes(q)));
    if (!list.length) { putRows(`<li class="swNone">${q ? "No order on hold matches." : "No order is on hold."}</li>`); return; }
    // (a row drawn again does not drop in again: only a new one does)
    const had = new Set([...E.orders.children].map(n => n.dataset.mkey).filter(Boolean));
    putRows(list.map(h => {
      const skus = new Map(); for (const r of h.rows) { const n = r.spec?.designSku || r.line.sku || "no SKU"; skus.set(n, (skus.get(n) || 0) + (r.spec?.quantity || r.line.quantity || 1)); }
      const why = h.rows[0].hold;
      return `<li class="swHeld" data-rid="${esc(h.rid)}" data-mkey="h:${esc(h.rid)}"${had.has("h:" + h.rid) ? ' style="animation:none"' : ""}><div class="top"><span class="no">${esc(h.rid)}</span><span class="what">${esc([...skus].map(([n, c]) => n + (c > 1 ? " ×" + c : "")).join(", "))}</span>${h.at ? `<span class="when">${esc(ago(h.at))}</span>` : ""}</div>
        <div class="why" title="${esc(why)}">${esc(why)}</div>${travelHtml(h.rid)}
        <div class="acts"><button type="button" class="btn ghost xs" data-h="back" title="Release the hold. A charm not on a sheet yet is asked about first: nest it or skip it">Release hold</button><button type="button" class="btn ghost xs" data-h="cancel">Cancel order…</button><button type="button" class="btn ghost xs" data-h="orders" title="Show it in the Review tab">In Review</button></div></li>`;
    }).join(""));
    E.orders.querySelectorAll(".swHeld").forEach(li => {
      const rid = li.dataset.rid, rows = () => rowsOfOrder(rid).filter(r => r.hold);
      li.querySelector("[data-h=back]").onclick = async () => {
        const RR = window.ReviewRelease, choice = RR && RR.choose ? await RR.choose({ kind: "heldOrder", key: "held:" + rid, rid }) : ""; if (choice === null) return;   // (NESTASK: a held piece on no sheet is asked about first; put away, nothing is done)
        // (SEALGREEN, Paul 28 Oct 2026: "change the colour of the 'Order Released' seal to be green ... throughout the entire application everywhere these seals are used": this release is an ORDER RELEASED
        //  seal too, as a Release Hold press is: its step carries the seal (who, when) and the release is kept as the Review card's is, ReviewRelease.keep, so the cards and the order window draw it; was a
        //  plain "released" step the timeline drew as a red HOLD RELEASED. How it releases is unchanged.)
        const at = Date.now(), who = whoAmI(), seal = { how: "releaseHold", at, by: who, id: `releaseHold:${rid}:${at}` };
        /* INSTANT: the row goes at the press (Put back, its film); the cloud releases it behind the screen, and a release it refuses brings the row back and says why, in red. The seal and the log are kept
           only once it is really released (RELNOSEAL). */
        const release = async () => {
          /* CLOUDBACK (Paul, 23 Nov 2026, orders 4235923653 and 4230787700: "Order ... is back in line" was said and both stayed on hold): on a computer that follows the cloud the release is the cloud's (CNViewer.release:
             releaseAsk), never this page's own copy, and it is kept only once the cloud released it. */
          const cloud = !!(window.CNViewer && CNViewer.on && CNViewer.on());
          if (cloud) { const a = await CNViewer.release(rid, { name: who, seal, say: RR && RR.sayOf(choice, who) }); if (!a || !a.ok) throw new Error((a && a.error) || "the cloud did not release it"); }
          else { for (const r of rows()) { r.heldAt = null; if (choice && choice.go === "skip" && choice.keys.includes(r.key)) Object.assign(r, { state: "skipped", hold: null, problems: [], reason: `no charm made: skipped at Release Hold by ${who}` }); else await Review.repool(r); } if (window.RunCtl) RunCtl.poke(); }
          agent({ bridge: true }, "DS", `Order ${rid} put back in line by ${who || "someone"}`);
          if (!cloud) window.SheetEvents?.order({ type: "released", orderId: rid, id: `sw-release-${at}`, by: who, at, text: "Hold released in the sheet window · back in line", data: { seal: "releaseHold", sealAt: at, sealId: seal.id, from: "sheetWindow" } });
          if (who && window.ReviewRelease && ReviewRelease.keep) ReviewRelease.keep([rid], seal, "sheetWindow").catch(e => console.warn("sheet window: release seal", e));
          return { ok: true };
        };
        const redraw = () => { if (W.dlg.open && W.rec) renderSheetPane(); };
        CNInstant.press({ key: "hold:" + rid, what: `Order ${rid}: hold not released`, again: false,
          show: () => { BACKNOW.set(rid, Date.now() + NOW_MS); if (li.isConnected) backInLine(li, rid); else redraw(); },
          send: release, done: redraw, back: () => { BACKNOW.delete(rid); redraw(); } });
      };
      // (NOHOLDPILE, Paul 20 Oct 2026: Orders › On hold is gone, "it competes with the existing Review tab": the held order is shown in Review)
      li.querySelector("[data-h=orders]").onclick = () => { close().then(() => { if (window.Review && Review.showHeld) Review.showHeld(rid); else setMode("review"); }); };
      li.querySelector("[data-h=cancel]").onclick = () => {
        const acts = li.querySelector(".acts");
        acts.innerHTML = `<input class="swNote" type="text" maxlength="200" placeholder="Why it was cancelled (optional)" aria-label="Why"><button type="button" class="btn danger xs" data-h="yes">Cancel the order</button><button type="button" class="btn ghost xs" data-h="no">Keep</button>`;
        acts.classList.add("confirm"); const inp = acts.querySelector("input"); inp.focus();
        inp.onkeydown = e => { if (e.key === "Enter") acts.querySelector("[data-h=yes]").click(); if (e.key === "Escape") { e.stopPropagation(); e.preventDefault(); renderHeld(true); } };
        acts.querySelector("[data-h=no]").onclick = () => renderHeld(true);
        acts.querySelector("[data-h=yes]").onclick = () => {
          const who = needName(() => { const y = acts.querySelector("[data-h=yes]"); if (y && y.isConnected) y.click(); }); if (!who) return;
          acts.classList.remove("confirm"); acts.innerHTML = `<span class="swWait"><span class="owSpin"></span>Cancelling</span>`;
          const opt = { then: "cancel", note: inp.value.trim() }, plan = offPlan({ rid, poolId: null }, true, undefined, "cancel");
          (plan.ok.length ? takeOff(plan, opt, who) : cancelOnly(rid, opt, who)).catch(e => toast("Not cancelled: " + e.message, "bad", 8000));
        };
      };
    });
  }

  /* re-read the engraving marks when Engrave settles something while the window is open */
  setInterval(() => {
    if (!W.dlg || !W.dlg.open || !W.rec || !W.geom) return;
    let changed = false;
    for (const x of W.pieces) { const e = engOf(x); if (!x.eng || !engSame(e, x.eng)) { x.eng = e; changed = true; } }
    if (changed) { renderStrip(); if (W.view === "sheet") renderSheetPane(); else if (W.sel) renderEng(W.sel, true); paintFx(); frontWordsAgain(); }
    // (WINDOWENG: the selected piece's picture follows its saved records: drawn again when one is saved, withdrawn, or its font lands)
    if (W.view !== "sheet" && W.sel && W.sel.c && W.el && W.el.detail) { const th = W.el.detail.querySelector("canvas.swThumb"); if (th && th._weSig !== undefined && thumbSig(W.sel, thumbBacks()) !== th._weSig) tryDo(() => drawThumb(th, W.sel)); }
    // (MSSTALE: the selected piece is a monogram whose seals or status moved since its panel was drawn: drawn again, unless its button is busy opening Engraving)
    else if (W.view !== "sheet" && W.sel && typeof W.sel._monoSig === "string" && monoSigOf(W.sel) !== W.sel._monoSig && !(W.el && W.el.detail && W.el.detail.querySelector("[data-r2=eng] button:disabled"))) renderEng(W.sel, true);
  }, 600);   // (ENGLIVE: 1.5 s -> 0.6 s: it only compares what Engrave and the record already hold, no cloud call)

  /* ── the window follows the cloud (Paul, 5 Oct: "make sure that everywhere the same information is available and that there's no mismatch in orders being on sheets, not
     being on sheets"). The sheet this window shows was read once, when it opened, and said so until it was closed: an order taken off it (a Hold, a Take off on another
     computer), put on it, or the sheet itself deleted or cut elsewhere stayed on the plate. Every 2 s (and at once when a placement read moved a piece of its orders) while it is open and the tab is visible, ONE small read of this sheet
     and its set (laserStatus, a pure read, never a seal; the cloud answers { unchanged } from the documents' update times alone when nothing is newer) is compared with
     what the window shows: the pieces it lists, its orders, its set, its cut mark. A difference reads the sheet again in place (open with keepWork), never while a person is
     placing by hand, adding, filling, taking off or while anything is flying. The orders it shows are also in PlacementFeed's watch, so the cancelled marks and the
     other sheets of each piece follow too. ── */
  const FOLLOW = { id: null, revs: null, busy: false, fails: 0, at: 0, moved: Date.now(), touch: Date.now() };
  /* Firebase cost (7 Oct 2026): this probe watched every document the sheet's full answer was made of (the set, every other sheet of the set, the runs, the sheets
     that carry its orders, the hand-completed records): dozens of reads every 2 s while the window was open, to decide whether ONE sheet record changed (memberSig
     reads fields of that record alone). It now watches that record alone (one small read); when it moves, the answer is read in full as before. And the beat slows
     while the window sits unused: 2 s while a person touched the page or the sheet moved in the last 10 minutes, then 4 s, 8 s once it has sat unused for an
     hour; a touch is back at 2 s at the next beat. */
  for (const ev of ["pointerdown", "pointermove", "keydown", "wheel", "touchstart"]) document.addEventListener(ev, () => { FOLLOW.touch = Date.now(); }, { capture: true, passive: true });
  /* COST (Oct 2026): the beat follows the person, as the Library's does: every 2 s while somebody uses the page (a touch in the last 2 minutes, the window
     focused), about 15 s otherwise, about 60 s once nobody has touched it (and the sheet has not moved) for 10 minutes. A window left open on a screen was
     1,800 reads an hour; it is 240, then 60. A touch is back at 2 s at the next beat; a placement read that moved a piece of its orders still asks at once. */
  /* FEED (Paul, 28 Oct 2026: "every press and every window to feel like a native app, and fewer cloud calls"): while this computer's changes feed answers
     (charm-nest-sync-worker.js), the window asks nothing every 2 s: the feed names this sheet (s:) and its set (t:) when they are written, and the window
     asks its one small question then (and when a placement read moved a piece of its orders, as before); every ten minutes it asks anyway. */
  let followSync = null;
  const followSynced = () => !!(followSync && followSync.live());
  const followFeed = () => {
    if (followSync || !window.CNSync || typeof window.CNSync.follow !== "function") return;
    followSync = window.CNSync.follow({ name: "sheetwin", kinds: "st", active: () => !!(W.dlg && W.dlg.open && W.rec && W.id) && !document.hidden, since: () => FOLLOW.at,
      every: () => (W.dlg && W.dlg.open && Date.now() - FOLLOW.touch < 120000 ? 2000 : 0),   // (the window followed every 2 s while used: so does the computer's question)
      wants: k => k === "s:" + W.id || (!!W.rec && !!W.rec.setId && k === "t:" + W.rec.setId),
      read: () => { clearTimeout(followHook.t); followHook.t = setTimeout(() => follow(true), 0); } });
  };
  const followGap = () => {
    const now = Date.now();
    if (typeof followSynced === "function" && followSynced() && FOLLOW.id === W.id) return 600000;   // (FEED: the feed names this sheet when it moves; tests/cost/fc4-sheetwin-follow.cjs reads this function alone)
    if (typeof window !== "undefined" && window.CNSheetLive && CNSheetLive.on("sheetwin") && CNSheetLive.live() && FOLLOW.id === W.id) return 600000;   // (SHEETLIVE: the one copy reads this sheet when the feed names it)
    if (now - FOLLOW.touch < 120000 && (typeof document.hasFocus !== "function" || document.hasFocus())) return 0;
    return now - Math.max(FOLLOW.touch, FOLLOW.moved) < 600000 ? 13500 : 59500;   // (the beat is 2 s: these read at about 14 s and 60 s)
  };
  /* ENGLIVE (Paul, 17 Nov 2026: "once the user pressed the actual penguin on the sheet and a detailed view, then the penguin updated ... the updates must be instantaneous"): the signature the window compares to decide whether to read the sheet again named
     its pieces, orders, set, cut and hand layout, and NOT its back records: an approval (or a withdrawal, or a back file saved) changes that record alone, so the window never saw it and went on showing "words to confirm" until it was closed and opened again.
     The back records are part of it now: who, which face, when approved, withdrawn or still being saved. */
  const backSig = r => (r && Array.isArray(r.backPool) ? r.backPool : []).map(b => [b && b.poolId, b && b.face === "front" ? "f" : "b", +(b && b.approvedAt) || 0, b && b.invalidated ? 1 : 0, b && b.pending ? 1 : 0, b && b.outputs && b.outputs.ai ? 1 : 0].join(":")).sort().join(",");
  const memberSig = r => !r ? "gone" : JSON.stringify([(r.poolIds || []).map(String).sort(), (r.orders || []).map(String).sort(), r.setId || "", +r.laserDoneAt || 0, r.archived ? 1 : 0, (r.manual && +r.manual.at) || 0, (r.manualEdit && r.manualEdit.tab) || "", backSig(r)]);   // (Manual Control: a layout saved by hand, and who holds the sheet's claim now)
  const followBusy = () => !!(MC.on || MC.claiming || HOP.pending || W.hand || W.hop || W.add || W.fill || W.flow || W.flying || W.leaving || W.folding || W.away || W.coming || (W.going && W.going.size) || (W.landing && W.landing.length));
  /* SHEETFRESH (Paul, 27 Nov 2026: "All manual user updates and inputs must be updating throughout the entire system in real-time, it can not take more than 30s at worst case scenario"):
     · the window read the sheet again only when its pieces, orders, set, cut, hand layout or backs changed (memberSig): a Change SKU or a new drawing of a charm (the same pieces, another layout:
       layoutRev), a hand move elsewhere, a picture drawn again (previewAt, previewRev) kept the old plate and picture until it was closed. freshSig is memberSig and those: any of them read it again;
     · a change named while the window was busy (a charm in hand, a flight, a fill, a Manual Control drag, or its own read on its way) was dropped, and the next look was the ten-minute net: it is kept
       (FOLLOW.owed) and read as soon as the window is free, at the beat that follows (the 2 s beat below, no new timer). Manual Control on its own no longer holds the window: only a gesture under way
       (a drag, its spring, a run of arrows, the claim being asked) or moves not saved yet do; the window then reads again once they end (mcReattach keeps the person's hand on the new read). */
  const freshSig = r => !r ? "gone" : memberSig(r) + "|" + [+r.layoutRev || 0, +r.previewAt || 0, +r.previewRev || 0].join(",");
  const mcEdited = () => tryDo(() => [...MC.edits].some(([pid, q]) => mcChanged(MC.from.get(pid), q))) !== false;
  const followHold = () => !!((MC.on && (MC.drag || MC.sel || MC.spring || MC.wait || MC.keyRun || mcEdited())) || MC.claiming || HOP.pending || W.hand || W.hop || W.add || W.fill || W.flow || W.flying || W.leaving || W.folding || W.away || W.coming || (W.going && W.going.size) || (W.landing && W.landing.length));
  async function follow(now) {
    if (!W.dlg || !W.dlg.open || !W.rec || !W.id || document.hidden) return;
    if (FOLLOW.busy || followHold()) { if (now === true) FOLLOW.owed = W.id; return; }   // (SHEETFRESH: kept, read once the window is free)
    { const L = window.CNSheetLive; if (L && typeof L.on === "function" && L.on("sheetwin")) return followLive(L, now); }   // (SHEETLIVE: the one copy's record is drawn; see followLive)
    if (FOLLOW.id !== W.id) { FOLLOW.id = W.id; FOLLOW.revs = null; FOLLOW.fails = 0; FOLLOW.moved = Date.now(); }
    if (FOLLOW.owed === W.id) now = true;   // (a change named while it was busy: read now, whatever the beat)
    if (FOLLOW.fails && Date.now() - FOLLOW.at < 3000 * 2 ** Math.min(FOLLOW.fails, 4)) return;
    if (now !== true && Date.now() - FOLLOW.at < followGap()) return;   // (unused for a while: a slower beat; a placement read that moved a piece of its orders asks at once)
    FOLLOW.owed = null;
    const id = W.id, tok = W.token, setId = W.rec.setId || "", key = "s:" + id, ask = { op: "laserStatus", sheetIds: [id], setIds: setId ? [setId] : [], recordSeals: false, wantRevs: true };
    if (FOLLOW.revs) { ask.ifRevs = FOLLOW.revs; ask.setIds = []; }   // (the probe asks after the sheet record alone: see above)
    FOLLOW.busy = true; FOLLOW.at = Date.now();
    try {
      const r = await api("charmNestLibrary", ask, { quiet: true, timeoutMs: 12000 });
      if (!r || r.error) throw new Error((r && r.error) || "no answer");
      FOLLOW.fails = 0;
      if (r.unchanged || id !== W.id || tok !== W.token || !W.dlg.open) return;
      if (followHold()) { FOLLOW.owed = id; return; }   // (busy since it asked: its revision is not taken, and it asks again once free)
      FOLLOW.revs = r.revs && r.revs[key] != null ? { [key]: r.revs[key] } : null;
      FOLLOW.moved = Date.now();
      const live = (r.sheets || []).find(s => s.id === id) || null;
      if (live) tryDo(() => window.CNSheetBusy && CNSheetBusy.see(live, id));   // (SHEETBUSY: the header's spinner follows the record, read or not)
      if (freshSig(live) === freshSig(W.rec) || (!live && W.rec.archived)) return;   // (an archived sheet the window shows as archived is what the cloud says too)
      const sig = freshSig(live);   // (an answer that still differs after the window was read for it is not read again for 30 s: no loop on a record the two reads spell differently, or a sheet that cannot be opened.
      //  "The window was read for it" = the record on screen is the very one read for this answer: a window opened afresh since, or the sheet put back to a state it had before, is a change)
      if (FOLLOW.did && FOLLOW.did.id === id && FOLLOW.did.sig === sig && FOLLOW.did.rec === W.rec && Date.now() - FOLLOW.did.at < 30000) return;
      if (window.LaserReview) tryDo(() => LaserReview.patch ? LaserReview.patch(live, id, r.revs && r.revs[key]) : live && LaserReview.record(live));   // (the Library's card, its list row and the shared-orders window take it in too)
      await open(id, { keepWork: true, keepSet: false });   // (read again in place: the plate stays until the saved sheet is drawn over it)
      if (id === W.id && tok === W.token) FOLLOW.did = { id, sig, rec: W.rec, at: Date.now() };
    } catch (e) { FOLLOW.fails++; }
    finally { FOLLOW.busy = false; if (FOLLOW.owed && FOLLOW.owed === W.id && !followHold()) { clearTimeout(followHook.t); followHook.t = setTimeout(() => follow(true), 0); } }   // (SHEETFRESH: named while this read was out: read again now)
  }
  /* SHEETLIVE (Paul, 27 Nov 2026: "the sheets ... showing wrong old information, not updating"): with the switch on, the window asks the cloud nothing of its own: the page's one copy of the sheet reads it
     (by revision) whenever the feed names it, its set or its orders, and the window draws the newer record that copy holds, in place, as the follow above drew a changed one (never under a hand:
     FOLLOW.owed, drawn at the beat that follows the gesture's end). A record that differs only in what the plate does not draw (a mark, the readiness) takes the window's record without a redraw.
     Only while the feed is not answering does the window's own beat ask the one copy to look (followGap: 2 s while used, 15 s, 60 s), as it asked before. */
  async function followLive(L, now) {
    const id = W.id, tok = W.token;
    if (FOLLOW.id !== id) { FOLLOW.id = id; FOLLOW.revs = null; FOLLOW.fails = 0; FOLLOW.moved = Date.now(); }
    if (FOLLOW.owed === id) { now = true; FOLLOW.owed = null; }
    if (W.slGone === id) { W.slGone = null; return open(id, { keepWork: true, keepSet: true }); }   // (the cloud no longer has it: the window reads it and says so)
    const cur = L.full(id);
    if (cur && cur !== W.recBase) {   // (the one copy never holds an older record than one it handed out: another object is a newer one, or the same version with its readiness)
      FOLLOW.moved = Date.now();
      if (freshSig(cur) === freshSig(W.rec)) { W.recBase = cur; const o = hopOverlay(cur) || cur; W.rec = o === cur ? Object.assign({}, cur) : o; tryDo(() => head(W.rec, false)); tryDo(() => window.CNSheetBusy && CNSheetBusy.soon()); return; }
      const sig = freshSig(cur);
      if (FOLLOW.did && FOLLOW.did.id === id && FOLLOW.did.sig === sig && FOLLOW.did.rec === W.rec && Date.now() - FOLLOW.did.at < 30000) return;
      FOLLOW.busy = true;
      try { await open(id, { keepWork: true, keepSet: false, held: true }); if (id === W.id && tok === W.token) FOLLOW.did = { id, sig, rec: W.rec, at: Date.now() }; }
      finally { FOLLOW.busy = false; if (FOLLOW.owed && FOLLOW.owed === W.id && !followHold()) { clearTimeout(followHook.t); followHook.t = setTimeout(() => follow(true), 0); } }
      return;
    }
    if (cur && !L.live() && (now === true || Date.now() - FOLLOW.at >= followGap())) { FOLLOW.at = Date.now(); L.refresh(id); }   // (no feed: the window's own net, one read by revision; what it brings is drawn by the subscription)
    else if (!cur && L.has(id) && (now === true || Date.now() - FOLLOW.at >= followGap())) { FOLLOW.at = Date.now(); L.refresh(id, { whole: true }); }   // (a newer list row overtook the record drawn: the whole one)
  }
  setInterval(follow, 2000);
  /** SHEETLIVE: the sheet the window watches in the one copy (one at a time, its orders too); null lets it go. */
  function slWatch(L, id) {
    if (W.slId === id && W.slOff) return;
    if (W.slOff) tryDo(W.slOff); W.slOff = null; W.slId = null;
    if (L && id) { W.slOff = L.watch(id, "sheetwin", { full: true, orders: true }); W.slId = id; }
  }
  // (SHEETLIVE: a change of the record of the sheet shown (read for any view, or a person's own write) is drawn now, or at the beat after a gesture; a name of its orders or set alone draws nothing)
  tryDo(() => window.CNSheetLive && CNSheetLive.subscribe("*", ev => { if (!ev || !slOn("sheetwin") || !W.dlg || !W.dlg.open || ev.id !== W.id || ev.why === "order" || ev.why === "set") return; if (ev.why === "gone") W.slGone = ev.id; clearTimeout(followHook.t); followHook.t = setTimeout(() => follow(true), 0); }));
  window.CNSheetEng = { engFace, memberSig, backSig };   // (tests: tests/charm-nest/engrave-live.cjs reads these two functions alone)
  // a read that moved a piece of one of the orders this window shows (the placement feed's, or any other) asks for the sheet's own read at once, not at the next beat
  const followHook = () => { try { const OP = window.OrderPieces; if (!OP || !OP.subscribe || followHook.on) return; followHook.on = true; OP.subscribe(() => { if (W.dlg && W.dlg.open) { clearTimeout(followHook.t); followHook.t = setTimeout(() => follow(true), 80); } }); } catch (_) {} };
  // what the window shows is on the placement feed's screen (the cancelled marks, the pieces' other sheets)
  const feedWatch = () => { try { if (window.PlacementFeed && !feedWatch.on) { feedWatch.on = true; PlacementFeed.watch("sheetwin", () => (W.dlg && W.dlg.open ? [...W.orders.keys()].filter(k => /^\d+$/.test(k)) : [])); } } catch (_) {} };
  // (each is hooked once, as soon as what it hooks into is on the page; then its look every 2 s stops)
  const hooking = setInterval(() => { followHook(); feedWatch(); followFeed(); if (followHook.on && feedWatch.on && followSync) clearInterval(hooking); }, 2000);

  function veil(text) { const E = W.el; if (!text) { E.veil.hidden = true; return; } E.veilText.textContent = text; E.veil.hidden = false; }

  /* ── Manual Control (Paul, 18 Oct 2026, for 10K and 14K solid gold sheets only: "1. The user needs the ability to manually move and rotate any of the existing
     charms on a given sheet. 2. Add a new button called 'Manual Control'; the user must first click it before they can click on a charm, move it, rotate it and
     resize it — all with the same tool, much like we do with the engraving text right now. The system must prevent placing a charm over another charm, but be
     precise enough to allow placing a charm right next to another charm as long as the lines of the two adjacent charms do not overlap. 4. Once the user is done
     with manual adjustments they click off the 'Manual Control' button.")

     On: the sheet is claimed for this screen (op manualClaim: one person at a time, on any computer) and held (sh._manualHold: the run neither nests it nor sends
     an arrival to it, the window's fill and moves leave it alone). A press on a charm takes it into the tool the engraving words have (charm-nest-bridge.js, the
     back preview's box): drag it to move it, drag the round handle above it to turn it (15° steps; Shift: by the degree), drag a corner to resize it (80 % to
     120 % of its design size, in 1 % steps, its shape kept: a resize changes the piece that is cut, so it stays within a fifth of what the buyer ordered). The
     arrow keys nudge it 0.05 mm (Shift: 1 mm: NUDGE, 27 Oct 2026), [ ] turn it 15° ({ } by 1°), + and − size it by 1 %, Esc lets it go. Every pose is put to the ONE
     check below as it moves: sage where it is clear, clay where it is not; let go where it may, it stays exactly where it was put (ZEROGAP, 27 Oct 2026); a hair over its
     neighbour, it goes to the nearest legal spot within 1 pt. Beside the frame, a small chip says its size against its original one ("+12%") with ↺ for 100% (SIZECHIP). (MCFREE, Paul 20 Oct 2026: let go where it overlaps another charm or runs past the margin, it is no longer
     sent back: it stays where it was put, red, with the charms it meets, until it is moved clear; see "free placement" below. The tool's handles are drawn on
     their own layer over the stage, never clipped by the plate.)
     The check (mcCheck) is the nest's collision grid (CharmNestSolver.makeSheetGrid / prepareVariant, fineRes 2) with NO clearance and NO inset (ZEROGAP, Paul 27 Oct
     2026: "unless the actual pixels are overlapping on the cut lines for a given charm then it must be allowed"), any metal already cut away and the other charms stamped
     from their real outlines at their own poses and sizes; then the independent verifier (CharmNestSolver.verify at 6 px/pt) over the charm and its neighbours, which
     decides at the exact pose where the half-point grid says no. Two cut outlines may touch, never share a pixel; none may pass the sheet's edge.
     Off (the button again, closing the window, or opening another sheet): what moved is saved (mcSave): the sheet's guards again as the cloud has it, every moved
     charm checked once more against the others where they now stand, then each one pinned where it was put by the person (c.pinned without arrivalPin: no later nest,
     gap fill or making-room ever lifts it; c.manual = { by, at, size? }: who, when and its size, saved on the record's charm), the sheet written again as it stands
     (the nest holds every charm where it is, verifies the sheet and writes its .ai, proof and preview again), its QR label made again, and read back. The orders'
     timelines get a "moved" step and the sheet's log a line, under the person signed in. Anything that fails puts the charms back where they were.
     Not available (the button says why): a sheet of another metal (it is not shown), one cut on the laser (the Library's mark on the sheet or its set: GOLDEDIT, Paul
     27 Oct 2026, "until such time that it has been marked as completed in the laser cutting process", its ONE lock), one being nested, saved or written again, one whose
     run is not open in this sorter, one another screen holds. Its green line drawn or its cut recorded, the sheet approved and in a set, the set approved for laser cutting,
     sent to the station or committed: none of these locks it any more. A recorded cut or a drawn line is set aside only when a change is saved (goldOpen; the card then asks for
     Cut Sheet again; until then the charms are checked against the metal as it was before the cut, preCut); after the save the line is drawn again for the new layout and a released
     set's card says it changed (goldAfter). On and off with nothing moved changes nothing.

     window.CNManual: the interface the code that moves charms between sheets uses (and the tests):
       CNManual.isOn(sheet)                     -> boolean            Manual Control is on for this sheet (a live sheet of this sorter, or its sheet id)
       CNManual.fits(sheet, piece, pose, opts)  -> { ok, reason, why, pose? }
                                                   piece (a charm of this sorter, its id or its pool id; it may stand on another sheet now) at pose { cxPt, cyPt, angle (°),
                                                   size (1 = its design size, 0.8 to 1.2; left out: the size it has) } on `sheet` as it now stands (the poses moved in Manual
                                                   Control included), through the same check as above. ok: pose is the tested pose snapped to its grid cell (opts.snapPt:
                                                   the nearest legal spot within that many points). why: "blocked" (the sheet's guards, or the charm is inside a saved green
                                                   line), "drawing", "pose", "size", "edge", "overlap" or "verify"; reason: one sentence for a person.
       CNManual.available(sheet)                -> { ok, reason }     the guards alone
       CNManual.onToggle(fn)                    -> off()              fn({ on, sheetId, sheet }) when Manual Control goes on, and when it goes off (its save started)
       CNManual.cancelDrag()                    -> boolean            the drag of a charm in hand stops (the sheet hop took it over: the pointer left the plate or
                                                   reached a dock): it springs back to where it last stood, nothing is written; false when nothing was being dragged
     isOn and fits take the live page objects of allSheets() (charm-nest-sheet-hop.js passes those; a sheet id works too); fits' piece may be the live charm
     object of another sheet, and its pose { cxPt, cyPt, angle } is in sheet points, y down, as placements are. A charm that leaves the sheet while Manual
     Control is on (the hop) is dropped from what the save writes, and the hop's own writes of the held sheet pass its hold (rewritePage).
       CNManual.fromRecord(charm)               -> { by, at, size? } | null   a saved charm's manual mark, as the page's restore of a sheet reads it ── */
  /* MCEVERY (Paul, 25 Nov 2026: "When clicking into a sheet inside the library, you need to give users an option to click manual control kind of like we already have in 14K sheets ... click on
     any given charm size it up and down, rotated it and position it anywhere on a sheet. We DO NOT need the ability to move orders between sheets"). Manual Control is on every metal's sheet
     (MC_METALS); what is 10K / 14K's own stays theirs (MANUAL_METALS: the green line that follows the charms, goldOpen / goldAfter, and the hop to another sheet, charm-nest-sheet-hop.js).
     The one lock is the same: the laser cut it (laserCut). A piece that has shipped stays where it was cut (mcLocked). */
  const MANUAL_METALS = ["gold10k", "gold14k"], MC_METALS = ["gold", "silver", "rose", "gold10k", "gold14k"], MC_MIN = 0.8, MC_MAX = 1.2, MC_TURN = 15, MC_SNAP_PT = 1, MC_STALE = 90000, MC_BEAT = 30000;
  /* ZEROGAP (Paul, 27 Oct 2026: "The tolerance should be 0, meaning that as long as the outline of a given charm does not overlap with any other charm around it that should be acceptable.
     Same goes for the edge of the sheet ... unless the actual pixels are overlapping on the cut lines for a given charm then it must be allowed"). A charm placed by hand keeps no clearance from
     its neighbours and no margin from the sheet's edge: the check's grid has none (mcClr(), MC_INSET), and where that half-point grid says no, the verifier decides at the exact pose, pixel by
     pixel (6 px/pt: two cut outlines on one pixel, or one past the sheet's edge or into metal cut away). The pose is kept as put, never moved to a grid cell (mcCheck). No gap is ever
     asked for: the clearance is 0, or the shop's own allowance where it lets two cut lines touch (a negative clearance, -0.5 pt by default), so a charm placed by hand passes exactly when
     the sheet's own verifier passes it (the same verify, the same allowance). The nest's inset is for the charms it places itself; a saved sheet keeps every hand-placed charm where it is
     (its placements are locked). */
  const mcClr = () => Math.min(0, +S.settings.clearancePt || 0), MC_INSET = 0;
  const mcCornerPt = sh => (typeof cornerPtSetting === "function" ? cornerPtSetting(sh) : 0);   // (CORNERS: the keep-out holds for hand placement too; buildJob's sheet carries it. CRN2: none on a 10K or 14K sheet)
  /* NUDGE (Paul, 27 Oct 2026: "very fine positional adjustment movements using the 4 keyboard arrow keys ... and Shift + any of the 4 arrow keys would make large positional charm adjustment"):
     an arrow moves the charm in hand 0.05 mm, Shift + an arrow 1 mm */
  const MM_PT = 72 / 25.4, MC_NUDGE = 0.05 * MM_PT, MC_NUDGE_BIG = 1 * MM_PT;
  // this tab (a claim names the screen that holds it; a reload of the same tab is the same screen)
  const MC_TAB = (() => { const mk = () => "t" + Math.random().toString(36).slice(2, 12); try { let t = sessionStorage.getItem("cn.sheetwin.tab"); if (!/^[\w-]{4,40}$/.test(t || "")) { t = mk(); sessionStorage.setItem("cn.sheetwin.tab", t); } return t; } catch (_) { return mk(); } })();
  const MC = { on: false, sh: null, id: null, who: "", sel: null, lift: null, drag: null, edits: new Map(), from: new Map(), G: null, valid: null, msg: "", tone: "", msgT: 0, beat: 0, spring: 0, springBad: false, claiming: false, subs: new Set(), grids: new Map(), owed: new Set() };   // (owed: the sheets charms were moved between while it was on, MANUALHOP)
  const drawScale = () => (typeof CHARM_SCALE === "number" ? CHARM_SCALE : 0.971);
  const scaleOf = size => +(drawScale() * size).toFixed(5);
  const sizeOf = c => { const v = c && c.manual && !c.frozen ? +c.manual.size : 0; return v >= MC_MIN && v <= MC_MAX ? v : 1; };
  // (CUSTOMPOOL, Paul 28 Oct 2026: "the sanctity of the designed charm. It's exact dimensions": a custom design sent to the sheet at its exact size is moved and turned here, never resized; the words say why)
  const frozenWhy = c => (window.CharmNestCustomPool && typeof CharmNestCustomPool.sizeWhy === "function" ? CharmNestCustomPool.sizeWhy(c) : "");
  const normDeg = a => { const v = (((+a || 0) % 360) + 360) % 360; return Math.round(v * 1000) / 1000 % 360; };
  // Only a resize gesture snaps to whole percentages. Automatic clearance
  // adjustments can be fractional and may exist only on the saved placement.
  const boundSize = v => Math.max(MC_MIN, Math.min(MC_MAX, +v || 1));
  const clampSize = v => boundSize(Math.round((+v || 1) * 100) / 100);
  function mcPlacedSize(c, p) {
    if (c && (c.frozen || frozenWhy(c))) return 1;
    const size = sizeOf(c), scale = +(p && p.scale);
    if (!scale || scale === scaleOf(size)) return size;
    const ratio = scale / drawScale();
    return ratio >= MC_MIN && ratio <= MC_MAX ? ratio : size;
  }
  function mcPlacedScale(c, p, size) {
    if (c && (c.frozen || frozenWhy(c))) return 1;
    return p && +p.scale > 0 && size === mcPlacedSize(c, p) ? +p.scale : scaleOf(size);
  }
  const mcPercent = size => +(size * 100).toFixed(2);
  const mcChanged = (a, b) => !a || !b || Math.abs(a.cxPt - b.cxPt) > 1e-3 || Math.abs(a.cyPt - b.cyPt) > 1e-3 || Math.abs(normDeg(a.angle) - normDeg(b.angle)) > 1e-3 || Math.abs((a.size || 1) - (b.size || 1)) > 1e-8;
  // (MCLIBRARY, Paul 9 Nov 2026: Manual Control on any 10K / 14K sheet not cut on the laser, from ANY screen: the run's own live sheet where this sorter holds it, else the sheet loaded from
  //  its saved record (mcStandalone), so a sheet opened from the Library, on a station without its run, after the run closed, or recalled onto the cards, is moved by hand all the same)
  const mcLive = () => (W.id ? mcHeld(W.id) || mcStandalone() : null);   // (SHEETLIVE: mcHeld, the carrier's own page; in cloud mode the one copy's record and the window's pieces)
  /* (MCEVERY: a GF / SS / RG sheet this page does not hold is loaded from its record only when Manual Control is pressed: its window opening, sitting idle or drawing its switch reads
     nothing more (a Rose Gold sheet's stock was read once for its picture, RGWINDOW; loading the sheet for Manual Control reads it again). A 10K / 14K sheet is loaded as before. */
  const mcLiveQuiet = () => { const rec = W.rec; if (!W.id || !rec || MANUAL_METALS.includes(rec.metal) || MC.on || MC.claiming || mcHeld(W.id) || (STAND.id === W.id && STAND.ready && STAND.sh)) return mcLive(); return null; };
  /** (MCEVERY) Why a sheet not loaded yet cannot start Manual Control, from its record alone ("" = press it): the laser's mark, another screen's claim. */
  function mcCheapWhy(rec) {
    if (laserCut(null, rec)) return LASER_CUT_WORDS;
    const lock = rec && rec.manualEdit;
    if (lock && lock.tab && lock.tab !== MC_TAB && Date.now() - (+lock.at || 0) < MC_STALE) return `${lock.by || "Someone"} is moving this sheet's charms by hand on another screen. One person at a time: try again once they are done.`;
    return "";
  }
  const mcApproved = sh => { const sets = (window.Sets && Sets.ofRun && Sets.ofRun(sh.runId)) || []; return !!(+sh.laserDoneAt > 0 || sh.laserSetPending || sh.processReady || sets.some(s => (s.sheetIds || []).includes(sh.sheetId) && (s.committedAt || s.processReady || +s.laserDoneAt > 0 || s.laserSetPending))); };
  /* GOLDEDIT (Paul, 27 Oct 2026: "I already requested that the users should be able to add and remove charms from 10 K and 14 K gold sheets even after the green cut line has been approved and even
     after the entire sheet has been approved. This must be allowed to happen until such time a sheet has been cut on a laser and marked as cut by the user at which point a sheet is locked and could
     never be changed"). A 10K / 14K sheet's ONE lock: the laser cut it, the Library's mark on the sheet or on its set (laserDoneAt). Its green line drawn or recorded (Cut Sheet), the sheet full and
     approved, in a set, its set approved for laser cutting or sent to the station: none of them locks it any more. What a change touches is made right after it (goldAfter: the green line drawn
     again, the files and QR label written, a released set's card says it changed). rec: its record as read (W.rec), when there is one. */
  const laserCut = (sh, rec) => { if ((sh && +sh.laserDoneAt > 0) || (rec && +rec.laserDoneAt > 0)) return true; try { const id = (sh && sh.sheetId) || (rec && rec.id), sets = (window.Sets && Sets.ofRun && Sets.ofRun((sh && sh.runId) || (rec && rec.runId))) || []; return !!id && sets.some(s => +s.laserDoneAt > 0 && (s.sheetIds || []).includes(id)); } catch (_) { return false; } };
  const LASER_CUT_WORDS = "This sheet has been cut on the laser: its charms can no longer change.";
  const fmtDeg = a => `${Math.round(normDeg(a) * 10) / 10}°`;

  /** Why this sheet's charms cannot be moved by hand now ("" = they can), the plainest reason first. rec: its record as read (W.rec). o.saving: the save's own
      check (its claim and its flow are its own); o.api: CNManual's (no record, no window). */
  function mcBlock(sh, rec, o = {}) {
    const metal = (sh && sh.metal) || (rec && rec.metal) || "";
    if (!MC_METALS.includes(metal)) return "Manual Control is not available for this sheet's metal.";
    // (GOLDEDIT, Paul 27 Oct 2026: the laser's mark is the ONE lock; a recorded green line cut is set aside when Manual Control starts, mcToggle -> goldOpen)
    if (laserCut(sh, rec)) return LASER_CUT_WORDS;
    const lock = rec && rec.manualEdit;
    if (!o.saving && lock && lock.tab && lock.tab !== MC_TAB && Date.now() - (+lock.at || 0) < MC_STALE) return `${lock.by || "Someone"} is moving this sheet's charms by hand on another screen. One person at a time: try again once they are done.`;
    if (!sh) return o.api ? "This sheet's run is not open in this sorter. Its charms can be moved by hand where its run is open." : mcStandWhy();   // (MCLIBRARY: the window loads it from its record)
    if (sh.recalled) return "This sheet was brought back from the Library: rebuild it first, then its charms can be moved by hand.";
    // (GOLDEDIT: its set approved for laser cutting, sent to the station or committed, and its green line, are no locks: the line is drawn again after the change, the set's card says it changed)
    if (!o.saving && (busy(sh) || sh._operationStarting || sh._learnedStarting || sh._rosePlanning || sh._roseLoading || sh._roseAction)) return "The sheet is being nested or saved right now. Try again once it has saved.";
    // (MCFREE, Paul 20 Oct 2026: a sheet the run holds only because its check flagged it, such as a charm placed by hand where it overlaps, can be taken again to move it clear)
    // (MCLIBRARY: a problem and a write owed are settled by the press itself, mcToggle: the sheet is written again as it stands, then Manual Control starts)
    if (!o.saving && sh.problem && !mcFlagOnly(sh)) return MC_PROBLEM + String(sh.problem).replace(/\.$/, "") + ". Press Manual Control to write it again as it stands (no charm moves) and start.";
    if (!o.saving && (sh.dirty || !sh.persistedDone)) return MC_OWED;
    if (!o.saving && HOP.writing.has(sh)) return "The sheet's files are being written in the background after the charms moved by hand. Try again in a moment.";   // (MOVEINSTANT, Paul 20 Oct 2026: writeOwed no longer holds the window)
    if (!o.saving && !o.api && W.flow) return "Another change in this window is still running. Try again once it is done.";
    const Sv = SV(); if (!Sv || !Sv.makeSheetGrid || !Sv.prepareVariant || !Sv.verify) return "The layout check is not loaded in this page.";
    { const band = rgBand(sh); if (band && band.why) return band.why; }   // (RGHAND: a Rose Gold sheet's green line is read before its charms move: they stay on its side of it)
    if (!o.api && !sh.placements.length) return "No charm is placed on this sheet yet.";   // (CNManual.fits may ask about an empty sheet: a charm dragged onto it)
    return "";
  }
  /** Why this one charm stays where it is ("" = it may move). */
  function mcLocked(sh, c) {
    if (!c || !c.bits || !c.w) return "This charm's drawing is not loaded here, so it cannot be checked and stays where it is.";
    // (MCEVERY: a piece whose order shipped is on the metal that was cut: it stays where it is, on every metal)
    { const r = W.rec, m = r && r.shippedOut; if (m && c.poolId && m[c.poolId]) return "This piece has shipped: it stays where it was cut."; }
    // (GOLDEDIT: on a 10K / 14K sheet a charm inside a green line moves too: the line follows the charms and is drawn again, goldAfter. Another metal's saved line keeps its charms, as before)
    // (RGHAND: on a Rose Gold sheet whose line is drawn or cut, a charm inside it moves too, on its own side of the line: rgBand)
    if (sh && !MANUAL_METALS.includes(sh.metal) && sh.roseProtected && !rgCut(sh) && (sh.roseProtected.placements || []).some(p => p.id === c.id)) return "This charm is inside a saved green line: it stays where the line was drawn.";
    return "";
  }

  /* ── the check ── */
  const pieceOf = (c, size) => ({ bits: bitsOf(c), w: c.w, h: c.h, scale: c.scale / (size || 1) });
  const MCV = new WeakMap();
  function mcVariant(c, angle, size, clr) {
    let m = MCV.get(c); if (!m) MCV.set(c, m = new Map());
    const k = angle + "@" + size + "@" + clr;
    if (!m.has(k)) { if (m.size > 300) m.clear(); m.set(k, SV().prepareVariant(pieceOf(c, size), angle, clr, 2)); }
    return m.get(k);
  }
  /** (GOLDEDIT, Paul 27 Oct 2026) A copy of the sheet's job sheet in which a 10K / 14K sheet whose green line cut is recorded, and not set aside yet (that waits for a change that is saved: goldOpen),
   *  has the outline its physical sheet had BEFORE that cut (the earlier cut's, from its history; none for a first cut): the stock's outline now includes the metal the cut takes for the sheet's own
   *  charms, which they may move in. Every other sheet: the copy as it is. */
  function preCut(sh, sheet) {
    const out = Object.assign({}, sheet);
    { const band = rgCut(sh); if (band) { if (band.prior) out.remnant = band.prior; else delete out.remnant; return out; } }   // (RGHAND: a Rose Gold line's own metal: from the outline before it, rgBand)
    if (!sh || !MANUAL_METALS.includes(sh.metal) || !sh.roseCutAt || !out.remnant) return out;
    const rev = +(sh.roseStock && sh.roseStock.revision) || 0, was = rev > 1 ? (sh.roseHistory || []).find(c => +c.revision === rev - 1) : null, prof = was && was.plan && was.plan.profile;
    if (prof) out.remnant = prof; else delete out.remnant;
    return out;
  }
  /** (GOLDEDIT) A saved green line that keeps its charms and the metal it takes (roseProtected): another metal's. A 10K / 14K sheet's line is no cut (the laser's is: the stock's own outline,
   *  buildJob's remnant, stays), its charms move and the line follows them. */
  const mcGuard = sh => !!(sh && sh.roseProtected && !MANUAL_METALS.includes(sh.metal) && !rgCut(sh));
  /* RGHAND (Paul, 27 Nov 2026: "There should be nothing preventing the user from moving the pieces around on a given RG sheets even if the green cut line has already been marked" ... "the pieces must
     use the green cut line as a boundary a barrier of the sheet so that pieces must stay to the left of the green cut line for that particular RG sheet"). A Rose Gold sheet whose green line is drawn
     or its cut recorded keeps that line, its cut and its physical sheet exactly as they are: the metal past the line is its leftover, often another sheet's already (RG Nov.26 Set-1 Sheet 1 is nested
     on what RG Nov.23 Set-1 Sheet 2's cut left), so nothing is set aside and nothing is approved again. Its charms move, turn and resize by hand anywhere on the metal the line keeps for them: never
     nearer the line than the line's own allowance (CharmNestRose.inside, the shapes the line was drawn from moved with each charm, CharmNestRose.moved: refused, the charm springs back, mcLine), and
     checked against the outline before the line (metal an earlier cut took) as any stock's metal cut away is (red where it meets it: MCFREE). The save is checked the same way on the server
     (sheetLayoutPatch, keptBand). rec: the window's record or the sheet's own (its plan, the fingerprint its shapes were drawn for, its cut's revision).
     → null: not such a sheet; { why, load? }: its line cannot be read here yet; { key, cut, prior, allowanceMm, shapes: Map id → shape, from: Map id → pose, sh } */
  const RGB = new Map();
  function rgBand(sh) {
    if (!sh || sh.metal !== "rose" || laserCut(sh)) return null;
    const rec = (sh._standalone && sh._rec) || (W.rec && W.rec.id === sh.sheetId ? W.rec : null);
    const cutAt = (rec && rec.roseCutAt) || sh.roseCutAt || null, planJson = rec ? rec.rosePlanJson : null;
    if (!cutAt && !planJson && !sh.rosePlanHash) return null;
    const name = sheetWord(sh.sheetId, sh.fileBase, sh), stock = sh.roseStock || null;
    if (!rec || !planJson || !rec.roseFingerprint) return { why: `${name}'s green line is still being read from the Library. Try again in a moment.` };
    const key = [sh.sheetId, cutAt || 0, rec.rosePlanHash || "", rec.roseCutRevision == null ? "" : rec.roseCutRevision, String(rec.roseFingerprint).length, rec.roseRevision || 0, stock ? stock.revision : "", sh._roseLoaded ? 1 : 0, (sh.roseHistory || []).length, sh.roseMore ? 1 : 0].join("|");
    const hit = RGB.get(sh.sheetId); if (hit && hit.key === key) return hit.band;
    const band = (() => {
      const R = window.CharmNestRose; if (!R || typeof R.inside !== "function" || typeof R.moved !== "function") return { why: "The green line's check is not loaded in this page; reload it." };
      let plan = null, fp = null; try { plan = JSON.parse(planJson); fp = JSON.parse(rec.roseFingerprint); } catch (_) { plan = null; }
      if (!plan || !plan.profile || !Array.isArray(plan.profile.values) || !Array.isArray(plan.shapes) || !Array.isArray(fp)) return { why: `${name}'s green line could not be read from its record, so its charms stay where they are.` };
      let prior = null;
      if (cutAt) {
        if (!sh._roseLoaded) return { why: `${name}'s physical sheet is still being read. Try again in a moment.`, load: true };
        const hist = sh.roseHistory || [], mine = hist.find(c => c && c.sheetId === sh.sheetId);
        const own = rec.roseCutRevision != null && Number.isFinite(+rec.roseCutRevision) ? +rec.roseCutRevision : mine ? +mine.revision : 0;
        if (!(own >= 1)) return { why: `${name}'s green line cut was not found on its physical sheet, so its charms stay where they are.` };
        const before = hist.filter(c => c && !c.setAsideAt && +c.revision < own).sort((a, b) => +b.revision - +a.revision)[0];
        if (before && !(before.plan && before.plan.profile)) return { why: `The outline ${name}'s physical sheet had before its green line could not be read, so its charms stay where they are.` };
        if (!before && sh.roseMore && own > 1) return { why: `${name}'s physical sheet's earlier cuts are still being read. Try again in a moment.` };
        prior = before ? before.plan.profile : null;
      } else {
        if (!stock) return { why: `${name}'s physical sheet is still being read. Try again in a moment.`, load: true };
        if (+stock.revision !== +rec.roseRevision) return { why: `${name}'s physical sheet changed since its green line was drawn: draw its line again, then move its charms.` };
        try { prior = stock.profileJson ? JSON.parse(stock.profileJson) : null; } catch (_) { return { why: `${name}'s physical sheet could not be read, so its charms stay where they are.` }; }
      }
      return { cut: plan.profile, prior, allowanceMm: +plan.allowanceMm || +rec.roseAllowanceMm || 0.2, shapes: new Map(plan.shapes.map(x => [x.id, x])), from: new Map(fp.map(r => [r[0], { cxPt: +r[1], cyPt: +r[2], angle: +r[3] || 0, scale: +r[4] || 1 }])), sh };
    })();
    band.key = key; RGB.set(sh.sheetId, { key, band }); if (RGB.size > 20) RGB.delete(RGB.keys().next().value);
    if (band.load) rgLoad(sh, rec);
    return band;
  }
  /** (RGHAND) The band of a Rose Gold sheet whose line holds its charms (rgBand, read), else null. */
  const rgCut = sh => { const b = sh && sh.metal === "rose" ? rgBand(sh) : null; return b && b.cut ? b : null; };
  /** (RGHAND) Its physical sheet and cuts read once (RoseStock.restore, as the Library window's own load), the button told when they are in. */
  function rgLoad(sh, rec) {
    if (!rec || !rec.roseStockId || sh._roseLoading || sh._rgLoading || Date.now() - (sh._rgTried || 0) < 5000 || !window.RoseStock || typeof window.RoseStock.restore !== "function") return;
    sh._rgLoading = true; sh._rgTried = Date.now();
    Promise.resolve().then(() => window.RoseStock.restore(sh, rec)).catch(e => console.warn("sheet window: green line read", e)).finally(() => { sh._rgLoading = false; RGB.delete(sh.sheetId); tryDo(mcButton); });
  }
  /** (RGHAND) Why a charm cannot stand at pose q on a Rose Gold sheet whose line holds its charms: past that line ("" = it may). Checked at the size it is put at, as the save writes it. */
  function mcLine(G, c, q) {
    const B = G && G.band; if (!B || !c) return "";
    const s = B.shapes.get(c.id), f = B.from.get(c.id), p = B.sh.placements.find(z => z.id === c.id);
    if (!s || !f || !p) return "This charm is not one its sheet's green line was drawn for, so it stays where it is.";
    const size = q.size == null ? mcPlacedSize(c, p) : +q.size, scale = mcPlacedScale(c, p, size);
    const r = CharmNestRose.inside([CharmNestRose.moved(s, f, { cxPt: +q.cxPt, cyPt: +q.cyPt, angle: +q.angle || 0, scale })], B.cut, B.prior, B.allowanceMm);
    return r.past.length ? `No room there: it would cross this sheet's green line. The line stays where it was drawn, so its charms stay ${B.cut.axis === "y" ? "above" : "to the left of"} it.` : "";
  }
  /** Where a charm of the sheet stands: its pose moved in Manual Control (poses), else its placement and the size it has. */
  function mcPoseOf(sh, id, poses) {
    if (poses && poses.has(id)) return poses.get(id);
    const p = sh.placements.find(q => q.id === id); if (!p) return null;
    return { cxPt: +p.cxPt, cyPt: +p.cyPt, angle: normDeg(p.angle), size: mcPlacedSize(sh.charms.find(q => q.id === id), p) };
  }
  /** The sheet as the nest sees it, every placed charm but `exceptId` stamped where it stands (kept for the same layout: the cross-sheet drag asks often). */
  function mcGrid(sh, exceptId, poses) {
    const clr = mcClr(), prof = mcGuard(sh) && sh.roseProtected.profile;
    const sig = JSON.stringify([sh.sheetId || sh.page, exceptId, clr, MC_INSET, mcCornerPt(sh), prof ? 1 : 0, sh.roseStock && sh.roseStock.revision, sh.roseStock && sh.roseStock.profileJson ? String(sh.roseStock.profileJson).length : 0, (sh.roseStock && sh.roseStock.owner) || "", sh.placements.map(p => { const q = mcPoseOf(sh, p.id, poses); return q ? [p.id, q.cxPt, q.cyPt, q.angle, q.size] : p.id; }), sh.charms.length, (rgCut(sh) || {}).key || ""]);
    const hit = MC.grids.get(sig); if (hit) return hit;
    // (MCINSTANT, 28 Oct 2026: the empty sheet kept (mcEdgeOf, GOLDEDIT's preCut and an earlier line's remnant as before), copied without its summed-area table: THE check asks fits() only)
    const E = mcEdgeOf(sh), sheet = E.sheet, edge = E.edge, grid = mcGridCopy(edge), others = [], byId = new Map(sh.charms.map(c => [c.id, c]));
    const guarded = new Set(((mcGuard(sh) && sh.roseProtected.placements) || []).map(p => p.id));
    for (const p of sh.placements) {
      if (p.id === exceptId) continue;
      const c = byId.get(p.id), q = mcPoseOf(sh, p.id, poses); if (!c || !q || !c.bits || !c.w) continue;
      const v = mcVariant(c, q.angle, q.size, mcClr()); if (!v) continue;
      grid.stamp(v.fine.bits, v.fine.w, v.fine.h, Math.round(q.cxPt * 2 - v.solid.cx), Math.round(q.cyPt * 2 - v.solid.cy));
      others.push({ id: p.id, c, q, guarded: guarded.has(p.id) });
    }
    const G = { grid, edge, sheet, clearancePt: mcClr(), others, except: exceptId, band: E.band || null };   // (RGHAND: a Rose Gold line that holds its charms, mcLine)
    MC.grids.set(sig, G); if (MC.grids.size > 6) MC.grids.delete(MC.grids.keys().next().value);
    return G;
  }
  const ridOfC = c => { const v = String((c && (c.order || c.poolId)) || "").split(/[/_]/)[0]; return /^\d{4,}$/.test(v) ? v : ""; };
  function mcNear(G, at) {
    let best = null, bd = Infinity;
    for (const o of G.others) { const d = Math.hypot(o.q.cxPt - at.cxPt, o.q.cyPt - at.cyPt); if (d < bd) { bd = d; best = o; } }
    const rid = best && ridOfC(best.c); return rid ? `order ${rid}'s charm` : "another charm";
  }
  /** The independent verifier over the charm and its neighbours: no pixel of two silhouettes on the same spot, none off the sheet, none on metal cut away.
   *  (MCINSTANT, 28 Oct 2026: each charm's mask at one size and angle made once, cache; the gap to the nearest charm, never read here, not measured, noGap) */
  const MC_VERIFY = { cache: true, noGap: true };
  function mcVerify(G, c, at) {
    const rad = (cc, s) => Math.hypot(+cc.widthPt || 20, +cc.heightPt || 20) / 2 * s + 2;
    const r0 = rad(c, at.size), list = [{ id: c.id, c, q: at }].concat(G.others.filter(o => !o.guarded && Math.hypot(o.q.cxPt - at.cxPt, o.q.cyPt - at.cyPt) < r0 + rad(o.c, o.q.size)));
    try {
      // (ZEROGAP: checked on the part of the sheet these charms can reach, whole points from its corner, so every pixel falls where it would on the whole sheet: a pixel outside that
      //  part is outside the sheet. A sheet with metal cut away is checked whole, its cut line being drawn in the sheet's own frame)
      let ox = 0, oy = 0, wPt = G.sheet.wPt, hPt = G.sheet.hPt;
      if (!G.sheet.remnant) {
        const box = list.reduce((b, o) => { const r = rad(o.c, o.q.size); return [Math.min(b[0], o.q.cxPt - r), Math.min(b[1], o.q.cyPt - r), Math.max(b[2], o.q.cxPt + r), Math.max(b[3], o.q.cyPt + r)]; }, [Infinity, Infinity, -Infinity, -Infinity]);
        ox = Math.max(0, Math.floor(box[0])); oy = Math.max(0, Math.floor(box[1]));
        wPt = Math.min(G.sheet.wPt, Math.ceil(box[2])) - ox; hPt = Math.min(G.sheet.hPt, Math.ceil(box[3])) - oy;
        if (!(wPt > 0 && hPt > 0)) { ox = 0; oy = 0; wPt = G.sheet.wPt; hPt = G.sheet.hPt; }
      }
      // (CORNERS: the stock's corner keep-out, at the stock's own corners when only a part of it is checked)
      const job = { sheet: Object.assign({ wPt, hPt }, G.sheet.remnant ? { remnant: G.sheet.remnant } : {}, G.sheet.cornerPt > 0 ? { cornerPt: G.sheet.cornerPt, cornerFrame: { x: -ox, y: -oy, wPt: G.sheet.wPt, hPt: G.sheet.hPt } } : {}), clearancePt: G.clearancePt, fineRes: 2, pieces: list.map(o => Object.assign({ id: o.id }, pieceOf(o.c, o.q.size))) };
      const r = SV().verify(job, list.map(o => ({ id: o.id, cxPt: o.q.cxPt - ox, cyPt: o.q.cyPt - oy, angle: o.q.angle })), 6, undefined, MC_VERIFY);
      // (the edge is read from the charm's own outline, whole: the shop's allowance lets two cut lines touch, never one run past the sheet's edge or into metal cut away)
      if (G.clearancePt < 0) {
        const e = SV().verify(Object.assign({}, job, { clearancePt: 0, pieces: [job.pieces[0]] }), [{ id: c.id, cxPt: at.cxPt - ox, cyPt: at.cyPt - oy, angle: at.angle }], 6, undefined, MC_VERIFY);
        r.outsidePx = e.outsidePx; r.removedPx = e.removedPx; r.cornerPx = e.cornerPx; r.ok = !r.overlapPx && !e.outsidePx && !e.removedPx && !e.cornerPx && !r.protectedMoved;
      }
      if (r.ok) return { ok: true };
      return { ok: false, edge: !!(r.outsidePx || r.removedPx || r.cornerPx), reason: r.outsidePx ? "No room there: it would run past the sheet's edge." : r.removedPx ? "No room there: it would go into metal already cut away." : r.cornerPx ? mcCornerWords(G.sheet) : `No room there: it would overlap ${(() => { const o = list.find(z => z.id !== c.id && (r.overlappingPairs || []).some(pr => pr.includes(z.id) && pr.includes(c.id))); const rid = o && ridOfC(o.c); return rid ? `order ${rid}'s charm` : "another charm"; })()}.` };
    } catch (e) { console.warn("sheet window: manual verify", e); return { ok: false, reason: "The layout check could not be made here (" + e.message + ")." }; }
  }
  /** THE check of one pose: the grid (no clearance, no margin: ZEROGAP), then the verifier (full: on letting go, a nudge, the colours and saving), which decides at the EXACT pose
   *  where the half-point grid says no. A pose that passes is kept as put (never moved to a grid cell, so a 0.05 mm nudge is one); only when it does not pass and `snapPt` asks is the
   *  nearest legal spot within that many points looked for (a charm let go a hair over its neighbour). `full === "exact"`: the verifier at the exact pose only when the grid says no
   *  (the drag asks it so, at most every 90 ms). */
  function mcCheck(G, c, pose, snapPt, full) {
    if (!c || !c.bits || !c.w) return { ok: false, why: "drawing", reason: "This charm's drawing is not loaded here, so it cannot be checked." };
    const angle = normDeg(pose.angle), size = boundSize(pose.size);
    const v = mcVariant(c, angle, size, G.clearancePt); if (!v) return { ok: false, why: "drawing", reason: "This charm's outline could not be measured." };
    const x0 = Math.round(pose.cxPt * 2 - v.solid.cx), y0 = Math.round(pose.cyPt * 2 - v.solid.cy);
    if (![x0, y0].every(Number.isFinite)) return { ok: false, why: "pose", reason: "That position is not on the sheet." };
    const exact = { cxPt: +pose.cxPt, cyPt: +pose.cyPt, angle, size };
    // (RGHAND: a Rose Gold sheet's green line is a barrier: past it the charm is refused and springs back, never kept red; why "line" is no MCFREE reason)
    { const past = mcLine(G, c, exact); if (past) return { ok: false, why: "line", reason: past, pose: exact, v }; }
    let vr = null;
    if (G.grid.fits(v.fine.pm, x0, y0)) {
      if (full && full !== "exact") { vr = mcVerify(G, c, exact); if (!vr.ok) return { ok: false, why: vr.edge ? "edge" : "verify", reason: vr.reason, pose: exact, v }; }
      return { ok: true, why: "", reason: "", pose: exact, v };
    }
    // (the grid is half a point and conservative: the pixels decide)
    if (full) { vr = mcVerify(G, c, exact); if (vr.ok) return { ok: true, why: "", reason: "", pose: exact, v, exact: true }; }
    if (snapPt > 0) {
      const r = SV().tryPlace(G.grid, v, pose.cxPt, pose.cyPt, snapPt);
      if (r.ok && Number.isFinite(r.x) && Number.isFinite(r.y)) {
        const at = { cxPt: (r.x + v.solid.cx) / 2, cyPt: (r.y + v.solid.cy) / 2, angle, size };
        if (!mcLine(G, c, at) && (!full || full === "exact" || mcVerify(G, c, at).ok)) return { ok: true, why: "", reason: "", pose: at, v, snapped: true };
      }
    }
    if (vr && !vr.ok) return { ok: false, why: vr.edge ? "edge" : "overlap", reason: vr.reason, pose: exact, v };
    if (!G.edge.fits(v.fine.pm, x0, y0) && mcInCorner(G, v, x0, y0)) return { ok: false, why: "edge", reason: mcCornerWords(G.sheet), pose: exact, v };
    if (!G.edge.fits(v.fine.pm, x0, y0)) return { ok: false, why: "edge", reason: G.sheet.remnant ? "No room there: it would run past the sheet's edge or into metal already cut away." : "No room there: it would run past the sheet's edge.", pose: exact, v };
    return { ok: false, why: "overlap", reason: `No room there: it would overlap ${mcNear(G, exact)}.`, pose: exact, v };
  }

  /* ── free placement (MCFREE, Paul 20 Oct 2026: "You should NOT prevent the user from placing a charm anywhere on a sheet, even if it conflicts/overlaps with another existing
     charm. As long as that charm turns red when it is conflicting/overlapping with other charms, that should not prevent the user from placing that charm in a conflicted manner.
     Green when clear, red when conflicting/overlapping."). A charm let go (or nudged, turned, resized, put back) where THE check above says no because it overlaps another
     charm, runs past the sheet's margin or into metal cut away, stays where it was put; it and the charms it meets are clay (MC.bad) until it is moved clear, and sage again
     then. Only what cannot be checked at all is refused (its drawing not loaded, a position that is not a number); the drag keeps the charm's middle on the sheet. The final
     checks are untouched: such a sheet is written as it stands and its own verifier flags it, and sheetClashes() keeps it out of every set and off the laser (the sheet's
     card, the stage's "N charms overlap", Sets.validateRelease and cannotJoin) until it is moved clear. ── */
  const mcFree = r => !!r && ["overlap", "edge", "verify"].includes(r.why);
  /** (CORNERS, Paul 9 Nov 2026) The words for a pose that comes into a corner keep-out of the sheet, and whether the charm's grid mask at x0, y0 does (the sheet's grid without the corners passes it). */
  const mcCornerWords = sheet => `No room there: it would go into the sheet corner's ${(((+(sheet && sheet.cornerPt) || 0) * 25.4 / 72)).toFixed(1)} mm keep-out triangle.`;
  function mcInCorner(G, v, x0, y0) {
    const Sv = SV(), tris = Sv && Sv.cornerTriangles ? Sv.cornerTriangles(G.sheet) : []; if (!tris.length) return false;
    const b = v.fine.bits, w = v.fine.w, h = v.fine.h;
    for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) if (b[y * w + x] && Sv.boxInCorner(tris, (x0 + x) / 2, (y0 + y) / 2, (x0 + x + 1) / 2, (y0 + y + 1) / 2, 0)) return true;
    return !!(G.edge.cornersBlock && G.edge.cornersBlock(v.fine.pm, x0, y0));   // (an eroded mask clear of it, its whole outline not)
  }
  const mcAsPut = q => ({ cxPt: +(+q.cxPt).toFixed(3), cyPt: +(+q.cyPt).toFixed(3), angle: normDeg(q.angle), size: boundSize(q.size) });
  const mcFlagged = t => /^Verification flagged/.test(String(t || ""));
  const mcFlagOnly = sh => !!sh && mcFlagged(sh.problem) && (!sh.runHold || mcFlagged(sh.runHold));
  const mcClashWords = reason => { const t = String(reason || "").replace(/^No room there: /, "").replace(/\.$/, "") || "it overlaps another charm"; return t.replace(/^it would (\w+)/, (m, v) => "it " + (v === "run" ? "runs" : v === "go" ? "goes" : v + "s")); };
  const mcRad = (c, size) => Math.hypot(+(c && c.widthPt) || 20, +(c && c.heightPt) || 20) / 2 * (size || 1) + 2;
  /** (MCINSTANT, Paul 28 Oct 2026: "Every drag every key stroke there could be no delay") A copy of a collision grid for THE check: its occupancy alone (fits and tryPlace read nothing else),
   *  never its free map or summed-area table (a clone copied both and the table was built again, per charm checked). Stamping into it writes a shared scratch free map nobody reads. */
  let MCFREE0 = null;
  function mcGridCopy(edge) {
    const g = Object.create(Object.getPrototypeOf(edge)), n = edge.W * edge.H;
    if (!MCFREE0 || MCFREE0.length < n) MCFREE0 = new Uint8Array(n);
    Object.assign(g, { W: edge.W, H: edge.H, words: edge.words, occ: edge.occ.slice(), free: MCFREE0, remnant: edge.remnant, corners: edge.corners, fineRes: 2 });
    return g;
  }
  /** The empty sheet as the nest sees it: its edge, inset and any metal cut away (kept for the same sheet). */
  const MCE = new Map();
  function mcEdgeOf(sh) {
    // (MCINSTANT, 28 Oct 2026: known by what makes it (its stock, metal cut away, an earlier line), so a check that finds it kept builds no job for the sheet)
    const prof = mcGuard(sh) && sh.roseProtected.profile, rs = sh.roseStock || null, st0 = typeof stockFor === "function" ? tryDo(() => stockFor(sh.metal, sh)) : null;
    const sig = JSON.stringify([sh.sheetId || sh.page, sh.metal, mcClr(), MC_INSET, mcCornerPt(sh), st0 ? [st0.wPt, st0.hPt] : 0, prof ? 1 : 0, rs && rs.revision, rs && rs.profileJson ? String(rs.profileJson).length : 0, (rs && rs.owner) || "", sh.roseCutAt || 0, (sh.roseHistory || []).length, (rgCut(sh) || {}).key || ""]);
    let E = MCE.get(sig); if (E) return E;
    const job = buildJob(sh), sheet = Object.assign(preCut(sh, job.sheet), { insetPt: MC_INSET });
    if (prof) sheet.remnant = prof;
    E = { edge: SV().makeSheetGrid(sheet, mcClr(), 2), sheet, clearancePt: mcClr(), band: rgCut(sh) };   // (RGHAND: preCut gave its metal from the outline before its line; mcLine keeps it left of the line)   // (ZEROGAP)
    MCE.set(sig, E); if (MCE.size > 8) MCE.delete(MCE.keys().next().value);
    return E;
  }
  /** The ids of the placed charms within reach of a charm at pose q (the ones whose colour can change when it comes or goes). */
  function mcNearIds(sh, c, q, poses) {
    if (!sh || !c || !q) return [];
    const byId = new Map(sh.charms.map(z => [z.id, z])), r0 = mcRad(c, q.size), out = [];
    for (const p of sh.placements) { if (p.id === c.id) continue; const o = mcPoseOf(sh, p.id, poses), z = byId.get(p.id); if (o && Math.hypot(o.cxPt - q.cxPt, o.cyPt - q.cyPt) <= r0 + mcRad(z, o.size) + 4) out.push(p.id); }
    return out;
  }
  /** THE check's grid for one charm, with only its neighbours stamped (what it can meet), on the empty sheet's edge. */
  function mcLocalGrid(sh, id, q, poses, E) {
    const grid = mcGridCopy(E.edge), others = [], byId = new Map(sh.charms.map(c => [c.id, c]));   // (MCINSTANT: a light copy, no table: it was a whole clone of the sheet per charm)
    const guarded = new Set(((mcGuard(sh) && sh.roseProtected.placements) || []).map(p => p.id));
    for (const oid of mcNearIds(sh, byId.get(id), q, poses)) {
      const c = byId.get(oid), o = mcPoseOf(sh, oid, poses); if (!c || !o || !c.bits || !c.w) continue;
      const v = mcVariant(c, o.angle, o.size, E.clearancePt); if (!v) continue;
      grid.stamp(v.fine.bits, v.fine.w, v.fine.h, Math.round(o.cxPt * 2 - v.solid.cx), Math.round(o.cyPt * 2 - v.solid.cy));
      others.push({ id: oid, c, q: o, guarded: guarded.has(oid) });
    }
    return { grid, edge: E.edge, sheet: E.sheet, clearancePt: E.clearancePt, others, except: id, band: E.band || null };
  }
  /** Map id -> "" (clear) | why it is red, for the given placed charms (all of them when ids is null), each where it stands (poses: Manual Control's moves). */
  function mcClashes(sh, poses, ids) {
    const out = new Map(); if (!sh || !Array.isArray(sh.placements) || !sh.placements.length) return out;
    const Sv = SV(); if (!Sv || !Sv.makeSheetGrid || !Sv.prepareVariant || !Sv.verify) return out;
    const E = mcEdgeOf(sh), byId = new Map(sh.charms.map(c => [c.id, c])), placed = new Set(sh.placements.map(p => p.id));
    for (const id of ids || placed) {
      if (!placed.has(id) || out.has(id)) continue;
      const c = byId.get(id), q = mcPoseOf(sh, id, poses); if (!c || !q || !c.bits || !c.w || mcLocked(sh, c)) { out.set(id, ""); continue; }
      let r = null; try { r = mcCheck(mcLocalGrid(sh, id, q, poses, E), c, q, 0, true); } catch (e) { console.warn("sheet window: manual clash", e); }
      out.set(id, r && !r.ok && mcFree(r) ? r.reason : "");
    }
    return out;
  }
  /** The colours again (MC.bad: the charms in clay) for the given charms and those already red; all of them when ids is null. */
  function mcRecolour(ids) {
    if (!MC.on || !MC.sh) return;
    if (!MC.bad) MC.bad = new Set(); if (!MC.badWhy) MC.badWhy = new Map();
    const res = mcClashes(MC.sh, MC.edits, ids ? [...new Set(ids.concat([...MC.bad]))] : null);
    if (!ids) { MC.bad.clear(); MC.badWhy.clear(); }
    for (const id of [...MC.bad]) if (!MC.sh.placements.some(p => p.id === id)) { MC.bad.delete(id); MC.badWhy.delete(id); }
    for (const [id, why] of res) { if (why) { MC.bad.add(id); MC.badWhy.set(id, why); } else { MC.bad.delete(id); MC.badWhy.delete(id); } }
    mcWarn();
  }
  /** (MCINSTANT, 28 Oct 2026) Manual Control's colours as it starts: nothing is moved yet, so they are the sheet's own as its placements stand (mcSheetClash), worked out while the window
   *  sat idle (mcWarm) and kept for the same layout: taken at once. Not worked out yet: THE check of every charm now, as before. */
  function mcRecolourStart(sh) {
    const hit = MCC.get(sh);
    if (hit && !MC.edits.size && hit.sig === mcClashSig(sh)) { MC.bad = new Set(hit.ids); MC.badWhy = new Map(hit.why); return mcWarn(); }
    mcRecolour(null);
  }
  /* MCINSTANT (Paul, 28 Oct 2026: "I need this editor to be as responsive as Photoshop ... Every drag every key stroke there could be no delay"). What THE check will need is made while the
     window sits idle, a charm at a time (requestIdleCallback, never more than the browser offers): each charm's grid mask and verifier masks where it stands, then the sheet's colours
     (mcSheetClash, kept), so Manual Control starts with nothing to work out; for the charm in hand, its masks at every 15° turn, so the round handle and [ ] meet them made. */
  const MCW = { q: [], on: 0 };
  function mcWarmPump() {
    if (MCW.on) return;
    const ric = window.requestIdleCallback ? fn => requestIdleCallback(fn, { timeout: 400 }) : fn => setTimeout(() => fn({ timeRemaining: () => 8 }), 30);
    MCW.on = 1;
    ric(function slice(dl) {
      // (one job at least, then more while the browser has idle time, never past 12 ms: a slice never holds back a press)
      MCW.on = 0; const t0 = performance.now();
      do { const job = MCW.q.shift(); if (job) tryDo(job); } while (MCW.q.length && dl.timeRemaining() > 4 && performance.now() - t0 < 12);
      if (MCW.q.length) mcWarmPump();
    });
  }
  /** The masks of charm c at pose q (its grid variant, its verifier masks), made now if they are not kept. */
  function mcWarmOne(sh, c, q) {
    if (!c || !c.bits || !c.w || !q) return;
    const E = mcEdgeOf(sh); if (!mcVariant(c, q.angle, q.size, E.clearancePt)) return;
    mcVerify({ sheet: E.sheet, clearancePt: E.clearancePt, others: [] }, c, q);
  }
  function mcWarm(sh, focus) {
    const Sv = SV(); if (!sh || !MC_METALS.includes(sh.metal) || !Array.isArray(sh.placements) || !Sv || !Sv.verify || !Sv.makeSheetGrid) return;
    if (focus) {
      // (the charm in hand: its 15° turns, nearest first)
      const c = focus.c, q = mcDraftOf(focus), a0 = Math.round(normDeg(q.angle) / MC_TURN) * MC_TURN, tok = MC.tok;
      for (let i = 1; i <= 12; i++) for (const s of [1, -1]) { const a = normDeg(a0 + s * i * MC_TURN); if (i === 12 && s < 0) continue; MCW.q.push(() => { if (MC.on && MC.tok === tok && MC.sel === focus) mcWarmOne(sh, c, Object.assign({}, q, { angle: a })); }); }
      return mcWarmPump();
    }
    const byId = new Map(sh.charms.map(c => [c.id, c]));
    for (const p of sh.placements) MCW.q.push(() => { if (allSheets().includes(sh)) mcWarmOne(sh, byId.get(p.id), mcPoseOf(sh, p.id, null)); });
    MCW.q.push(() => { if (allSheets().includes(sh) && !(MC.on && MC.sh === sh)) mcSheetClash(sh); });
    mcWarmPump();
  }
  /** The sheet's charms left where they overlap (or run past the margin), as its placements stand (the save, the write): kept for the same layout. */
  const MCC = new WeakMap();
  const mcClashSig = sh => JSON.stringify([mcClr(), MC_INSET, mcCornerPt(sh), sh.placements.map(p => [p.id, +p.cxPt, +p.cyPt, +p.angle, +p.scale || 1]), sh.charms.map(c => [c.id, sizeOf(c), !!c.bits])]);
  function mcSheetClash(sh) {
    if (!sh || !MC_METALS.includes(sh.metal) || !Array.isArray(sh.placements) || !sh.placements.length) return [];
    const sig = mcClashSig(sh);
    const hit = MCC.get(sh); if (hit && hit.sig === sig) return hit.ids;
    const res = mcClashes(sh, null, null), ids = [...res].filter(([, w]) => w).map(([id]) => id);
    MCC.set(sh, { sig, ids, why: new Map([...res].filter(([, w]) => w)) });
    return ids;
  }
  /** The charms of a sheet that are red: as the window shows them while Manual Control is on for it, else as its placements stand (only a sheet a person moved charms on). */
  function sheetClashes(sh) {
    if (!sh) return [];
    if (MC.on && MC.sh === sh) return [...(MC.bad || [])];
    // (FOLLOWTRUST, Paul 15 Nov 2026: a 14K sheet read "6 charms overlap" on the computer that follows the run while the cloud's record of it is verified clean): a sheet shown from the cloud, not changed here, is as its record says; it is not judged again on this computer
    if (sh.followed && !sh.dirty && sh.verification && sh.verification.ok === true) return [];
    if (!MC_METALS.includes(sh.metal) || !(sh.charms || []).some(c => c && c.manual)) return [];
    return mcSheetClash(sh);
  }
  /** The stage's note while charms overlap: "N charms overlap". */
  function mcWarn() {
    const n0 = W.el && W.el.mcWarn; if (!n0) return;
    const sh = W.dlg && W.dlg.open ? mcLiveQuiet() : null, n = sh ? (tryDo(() => sheetClashes(sh)) || []).length : 0;
    const html = n ? `<span><b>${n} charm${n === 1 ? " overlaps" : "s overlap"}</b> <small>${MC.on && MC.sh === sh ? "· red until moved clear; the sheet cannot be cut while any do" : "· this sheet cannot go to the laser until they are moved clear in Manual Control"}</small></span>` : "";
    if (n0.hidden !== !n) n0.hidden = !n;
    if (n0.dataset.n !== String(n) || n0.innerHTML !== html) { n0.dataset.n = String(n); n0.innerHTML = html; }
  }
  /* ── the tool on the stage's own layer (MCFREE, Paul 20 Oct 2026: "I'm stuck now because the parts of the square that provide the ability to resize and rotate are hidden,
     which I cannot have. Make it so these control vertices are always visible, even if they have to stick out beyond the bounds of the charm sheet."). The frame, its four
     corner squares and its turning knob are drawn on a canvas over the whole stage (.swMcTool, above the plate and the docks), so they stick out past the sheet's edge;
     a handle that would still fall outside what can be seen (the stage's edge, the window, the screen) is drawn, and taken, at the nearest point 10 px inside it, tied to
     its corner by a dotted line; the knob goes under the charm when there is no room above it. The drag itself is the same at any zoom: it works from where it was pressed. ── */
  function mcVisible() {
    let L = 0, T = 0, R = innerWidth, B = innerHeight;
    for (let n = W.el.plateBox; n && n.nodeType === 1; n = n.parentElement) {
      const cs = getComputedStyle(n);
      if (n === W.el.plateBox || n === W.dlg || cs.overflowX !== "visible" || cs.overflowY !== "visible") { const q = n.getBoundingClientRect(); L = Math.max(L, q.left); T = Math.max(T, q.top); R = Math.min(R, q.right); B = Math.min(B, q.bottom); }
      if (n === W.dlg) break;
    }
    return { left: L, top: T, right: Math.max(L, R), bottom: Math.max(T, B) };
  }
  function mcTool() {
    const x = MC.sel; if (!MC.on || !x || x.gone || W.hop || !W.geom || !W.el.fx || !(W.dlg && W.dlg.open)) return null;
    const cv = W.el.fx, r = cv.getBoundingClientRect(); if (!r.width || !cv.width) return null;
    const s = cv.width / r.width, c = p => [r.left + p[0] / s, r.top + p[1] / s], b = mcBox(x), vis = mcVisible(), IN = 10;
    const lo = (a, b2) => Math.min(a + IN, (a + b2) / 2), hi = (a, b2) => Math.max(b2 - IN, (a + b2) / 2);
    const inside = p => p[0] >= lo(vis.left, vis.right) && p[0] <= hi(vis.left, vis.right) && p[1] >= lo(vis.top, vis.bottom) && p[1] <= hi(vis.top, vis.bottom);
    const clamp = p => [Math.max(lo(vis.left, vis.right), Math.min(hi(vis.left, vis.right), p[0])), Math.max(lo(vis.top, vis.bottom), Math.min(hi(vis.top, vis.bottom), p[1]))];
    const frame = b.corners.map(c), centre = c([b.X, b.Y]), knob0 = c(b.knob), corners = frame.map(clamp);
    let stem = c(b.top), knob = knob0;
    if (!inside(knob0)) { const below = c(b.knobBelow); if (inside(below)) { knob = below; stem = c(b.bottom); } else knob = clamp(knob0); }
    // (a knob pressed into a corner's square is moved along, toward the charm's middle, so both can be taken)
    for (let i = 0; i < 4 && corners.some(q => Math.hypot(q[0] - knob[0], q[1] - knob[1]) < 20); i++) knob = clamp([knob[0] + (centre[0] >= knob[0] ? 20 : -20), knob[1] + (Math.abs(centre[0] - knob[0]) < 4 ? (centre[1] >= knob[1] ? 20 : -20) : 0)]);
    return { centre, frame, corners, stem, knob, raw: { corners: frame, knob: knob0 }, vis };
  }
  const mcBadNow = () => { const dr = MC.drag; return dr && dr.moved && dr.res ? !dr.res.ok : !!MC.springBad || !!(MC.sel && MC.bad && MC.bad.has(MC.sel.id)); };
  /** SIZECHIP (Paul, 27 Oct 2026): the size of the charm in hand against its original one ("+12%", "−8%"), and ↺ to put it back to 100%, beside its frame on the side with room,
   *  level with its middle, never over it; while a corner is dragged it follows the drag. Shown whenever that charm is not at 100%: it is read from the size the charm carries (what
   *  Manual Control holds now, else its saved size), so it is there again when the charm is taken again, and nothing more is written anywhere. */
  function mcSizePaint(t) {
    const n = W.el && W.el.mcSize; if (!n) return;
    const x = MC.sel, dr = MC.drag, q = t && x ? (dr && dr.moved && dr.show) || mcDraftOf(x) : null, size = q ? +q.size || 1 : 1;
    if (!q || (mcPercent(size) === 100 && !(dr && dr.moved && dr.mode === "size"))) { if (!n.hidden) n.hidden = true; return; }
    // (MCINSTANT: where it goes is read before anything in it changes, so a frame lays the window out once)
    const fast = !n.hidden && n._host && n._host.isConnected, hr0 = fast ? n._host.getBoundingClientRect() : null;
    const pct = +((size - 1) * 100).toFixed(2), txt = pct === 0 ? "100%" : (pct > 0 ? "+" : "\u2212") + Math.abs(pct) + "%", v = n.querySelector("[data-mcsz=v]"), r = n.querySelector("[data-mcsz=reset]");
    if (v.textContent !== txt) v.textContent = txt;
    const title = `${mcPercent(size)}% of its original size`; if (n.title !== title) n.title = title;
    if (r.hidden !== (pct === 0)) r.hidden = pct === 0;
    if (!r._wired) { r._wired = true; r.onpointerdown = e => e.stopPropagation(); r.onclick = e => { e.stopPropagation(); mcOriginalSize(); }; }
    if (n.hidden) n.hidden = false;
    const host = fast ? n._host : (n._host = n.offsetParent || n.parentElement); if (!host) return;
    const hr = hr0 || host.getBoundingClientRect();
    // (MCINSTANT, 28 Oct 2026: its size as last measured, read again after the frame: reading it right after its words changed laid the whole window out again on every frame of a resize)
    if (!n._wh) n._wh = [n.offsetWidth, n.offsetHeight]; else if (!n._whF) n._whF = requestAnimationFrame(() => { n._whF = 0; if (!n.hidden) n._wh = [n.offsetWidth, n.offsetHeight]; });
    const w = n._wh[0], h = n._wh[1], xs = t.frame.map(p => p[0]), vis = t.vis;
    let left = Math.max(...xs) + 10, top = t.centre[1] - h / 2;
    if (left + w > vis.right - 4) left = Math.min(...xs) - 10 - w;
    left = Math.max(vis.left + 4, Math.min(vis.right - w - 4, left)); top = Math.max(vis.top + 4, Math.min(vis.bottom - h - 4, top));
    const L = Math.round(left - hr.left) + "px", T = Math.round(top - hr.top) + "px";
    if (n.style.left !== L) n.style.left = L; if (n.style.top !== T) n.style.top = T;
  }
  /** ↺ on the size chip: the charm in hand at its original size (100%), through the same check as a resize (MCFREE: where that overlaps, it is taken and shown red). */
  function mcOriginalSize() {
    const x = MC.sel; if (!MC.on || !x || MC.drag || MC.spring || MC.wait) return;
    mcApply(x, Object.assign({}, mcDraftOf(x), { size: 1 }), "Back to its original size (100%)");
    // (the chip goes once it is 100 %, and the focus with it: the plate takes it back, so the arrows and + − keep reaching the charm in hand)
    mcFocus();
  }
  /** The plate takes the keyboard focus (a canvas takes it only with a tabindex: its tabIndex reads -1 without one, and focus() then does nothing). */
  function mcFocus() { try { const f = W.el.fx; if (!f) return; if (!f.hasAttribute("tabindex")) f.setAttribute("tabindex", "-1"); if (document.activeElement !== f) f.focus({ preventScroll: true }); } catch (_) {} }
  function mcToolPaint() {
    const cv = W.el && W.el.mcTool, box = W.el && W.el.plateBox; if (!cv || !box) return;
    const t = mcTool();
    if (!t) { tryDo(() => mcSizePaint(t)); if (cv.width) { cv.width = 0; cv.height = 0; } return; }   // (LOCAL: no tool, nothing read: a read here forced a layout at every paint of an opening)
    const o = cv.getBoundingClientRect();   // (MCINSTANT: read before the size chip writes)
    tryDo(() => mcSizePaint(t));   // (SIZECHIP)
    const dpr = W.dpr || devicePixelRatio || 1, w = Math.round(o.width * dpr), h = Math.round(o.height * dpr);
    if (cv.width !== w || cv.height !== h) { cv.width = w; cv.height = h; }
    const ctx = cv.getContext("2d"), P = p => [(p[0] - o.left) * dpr, (p[1] - o.top) * dpr], d = dpr, bad = mcBadNow();
    ctx.setTransform(1, 0, 0, 1, 0, 0); ctx.clearRect(0, 0, w, h);
    ctx.lineWidth = d; ctx.strokeStyle = bad ? "#b0563f" : "rgba(38,110,190,.9)"; ctx.setLineDash([]);
    ctx.beginPath(); t.frame.forEach((p, i) => { const q = P(p); i ? ctx.lineTo(q[0], q[1]) : ctx.moveTo(q[0], q[1]); }); ctx.closePath(); ctx.stroke();
    ctx.beginPath(); { const a = P(t.stem), k = P(t.knob); ctx.moveTo(a[0], a[1]); ctx.lineTo(k[0], k[1]); } ctx.stroke();
    // a corner square kept inside the stage is tied to its corner by a dotted line
    ctx.setLineDash([2 * d, 2 * d]);
    t.corners.forEach((p, i) => { const f = t.frame[i]; if (Math.hypot(p[0] - f[0], p[1] - f[1]) > 1) { const a = P(f), q = P(p); ctx.beginPath(); ctx.moveTo(a[0], a[1]); ctx.lineTo(q[0], q[1]); ctx.stroke(); } });
    ctx.setLineDash([]); ctx.fillStyle = "#fff";
    for (const p of t.corners) { const q = P(p); ctx.beginPath(); ctx.rect(q[0] - 4 * d, q[1] - 4 * d, 8 * d, 8 * d); ctx.fill(); ctx.stroke(); }
    { const k = P(t.knob); ctx.beginPath(); ctx.arc(k[0], k[1], 5 * d, 0, Math.PI * 2); ctx.fill(); ctx.stroke(); }
  }

  /* ── the switch, the bar, the tool ── */
  function mcButton() {
    const b = W.el && W.el.manual; if (!b) return;
    const rec = W.rec, show = !!rec && MC_METALS.includes(rec.metal);
    if (b.hidden !== !show) b.hidden = !show; if (!show) return;
    const quiet = MC.on || MC.claiming ? null : mcLiveQuiet();
    const why = MC.on || MC.claiming ? "" : quiet || MANUAL_METALS.includes(rec.metal) ? mcBlock(quiet, rec) : mcCheapWhy(rec);   // (MCEVERY: a GF / SS / RG sheet not loaded yet: its record says)
    const title = MC.on ? "Manual Control is on: press a charm to move it, turn it or resize it. Press here again when you are done: the sheet is checked and saved, its files and QR label made again"
      : MC.claiming ? "Starting Manual Control…" : why || "Manual Control: move, turn and resize this sheet's charms by hand";
    // (written only when it changes: the window's flights watch that nothing in it is drawn again while they run)
    const put = (k, v) => { if (b.getAttribute(k) !== v) b.setAttribute(k, v); };
    put("aria-pressed", String(MC.on)); put("aria-disabled", String((!!why && !mcSettleable(why)) || MC.claiming)); put("data-why", why); put("title", title);
    // (MCINSTANT, 28 Oct 2026: a quiet, true word for what is not written yet, instead of a spinner: "· 2 unsaved", kept on this computer until Manual Control is turned off)
    { const n = MC.on && !MC.wait ? movedCount() : 0, u = n ? `· ${n} unsaved` : ""; if ((b.getAttribute("data-unsaved") || "") !== u) { if (u) b.setAttribute("data-unsaved", u); else b.removeAttribute("data-unsaved"); } }
    if (b.classList.contains("busy") !== MC.claiming) b.classList.toggle("busy", MC.claiming);
    tryDo(mcWarn);   // (MCFREE)
    tryDo(zoomUi);   // (MCZOOM: the plate's zoom, there while Manual Control is on)
  }
  function mcSay(text, tone) {
    if (!MC.on) { if (text && !swNote(W.el.manual, { text })) toast(text, tone === "bad" ? "bad" : "", 6000); return; }
    // (NOMCBAR, Paul 19 Oct 2026: "Remove this menu from the bottom of the screen": the Manual Control bar is gone, so what it said is a toast)
    MC.msg = text || ""; MC.tone = tone || ""; clearTimeout(MC.msgT);
    if (text) toast(text, tone === "bad" ? "bad" : "", tone === "bad" ? 4200 : 2200);
  }
  const NO_MC_BAR = true;   // (NOMCBAR, Paul 19 Oct 2026)
  const mcDraftOf = x => MC.edits.get(x.id) || MC.from.get(x.id) || { cxPt: x.p.cxPt, cyPt: x.p.cyPt, angle: normDeg(x.p.angle), size: mcPlacedSize(x.c, x.p) };
  const movedCount = () => [...MC.edits].filter(([id, q]) => mcChanged(MC.from.get(id), q)).length;
  function mcRender() {
    const bar = W.el && W.el.mcBar; if (!bar) return;
    // (NOMCBAR: the bar under the sheet is never shown; the charm's own handles and the toasts carry it)
    if (!MC.on || NO_MC_BAR) { bar.hidden = true; bar.innerHTML = ""; return; }
    const x = MC.sel, q = x && (MC.drag && MC.drag.show || mcDraftOf(x)), n = movedCount();
    const hint = x ? "Drag to move · round handle turns (15°, Shift: free) · a corner resizes (80–120%)" : n ? "Press Manual Control again when you are done" : "Press a charm to move, turn or resize it";
    bar.innerHTML = `<span class="t"><b>${esc(x ? x.rid || x.name || "Charm" : "Manual Control")}</b><small>${x ? `<span data-mc="deg">${fmtDeg(q.angle)}</span> · <span data-mc="pct">${mcPercent(q.size)}%</span>` : `${n ? `${n} charm${n === 1 ? "" : "s"} moved` : "Nothing moved yet"}`}</small></span>` +
      `<span class="k${MC.tone === "bad" ? " bad" : MC.tone === "ok" ? " ok" : ""}" data-mc="k">${esc(MC.msg || hint)}</span>` +
      (x && mcChanged(MC.from.get(x.id), mcDraftOf(x)) ? `<button type="button" class="btn ghost xs" data-mc="back" title="Put this charm back where it stood when Manual Control was turned on">Put back</button>` : "");
    bar.hidden = false;
    const back = bar.querySelector("[data-mc=back]"); if (back) back.onclick = () => mcPutBack();
  }
  function mcReadout(q) {
    const bar = W.el.mcBar, d = bar && bar.querySelector("[data-mc=deg]"), p = bar && bar.querySelector("[data-mc=pct]");
    if (d) d.textContent = fmtDeg(q.angle); if (p) p.textContent = mcPercent(q.size) + "%";
  }
  const mcNotify = () => { const e = { on: MC.on, sheetId: MC.id, sheet: MC.sh }; for (const fn of [...MC.subs]) tryDo(() => fn(e)); };
  const mcClaim = (id, release) => api("charmNestLibrary", Object.assign({ op: "manualClaim", id, tab: MC_TAB, by: whoAmI() || "" }, release ? { release: true } : {}), { quiet: true, timeoutMs: 12000 });
  const mcRelease = id => mcClaim(id, true).catch(e => console.warn("sheet window: manual release", e));
  /* MCINSTANT (Paul, 28 Oct 2026: "you need to leverage local storage to provide immediate responses to every movement ... I absolutely wanna keep the API calls to the bare minimum").
     Every move is the page's own until Manual Control is turned off (one save: the record and the sheet's files once, mcSave); meanwhile the moves not saved are kept on this
     computer (localStorage, by sheet and tab), a quarter second after the last change, so a reload never loses them: Manual Control turned on again for that sheet in that tab
     puts them back. Dropped once a save has them. Nothing is sent to the cloud per move.
     NOTHINGKEPT (SHEETLIVE stage 3, Paul 27 Nov 2026: "nothing can be on any computer. Everything must be grabbed from the cloud"): they are kept in this page's MEMORY only (MC_DRAFTS): Manual Control turned on again for that sheet in this page puts them back (a window closed
     and opened again, a save refused); a reload loses moves not saved (the press saves them when Manual Control is turned off or the window closed). Nothing is written to the computer; a draft
     an older page left is read once (mcDraftRestore) and deleted. */
  const mcDraftKey = id => `cn.mc.draft.${id}.${MC_TAB}`;
  const MC_DRAFTS = new Map();
  const draftGet = k => { if (MC_DRAFTS.has(k)) return MC_DRAFTS.get(k); try { const v = localStorage.getItem(k); if (v != null) { localStorage.removeItem(k); MC_DRAFTS.set(k, v); return v; } } catch (_) {} return null; };
  function mcDraftSave() {
    clearTimeout(MC.draftT);
    MC.draftT = setTimeout(() => {
      tryDo(mcButton);
      if (!MC.on || !MC.id || MC.wait) return;
      try { const ed = [...MC.edits].filter(([pid, q]) => mcChanged(MC.from.get(pid), q)), k = mcDraftKey(MC.id); if (ed.length) MC_DRAFTS.set(k, JSON.stringify({ at: Date.now(), by: MC.who || "", edits: ed })); else MC_DRAFTS.delete(k); } catch (_) {}
    }, 250);
  }
  function mcDraftDrop(id) { try { if (id) { MC_DRAFTS.delete(mcDraftKey(id)); localStorage.removeItem(mcDraftKey(id)); } } catch (_) {} }
  /** The moves a reload left unsaved on this sheet, back in Manual Control (charms still on it only). -> how many. */
  function mcDraftRestore(sh) {
    let d = null; try { d = JSON.parse(draftGet(mcDraftKey(sh.sheetId)) || "null"); } catch (_) { d = null; }
    if (!d || !Array.isArray(d.edits) || !(Date.now() - (+d.at || 0) < 7 * 86400e3)) return 0;
    let n = 0;
    for (const [pid, q] of d.edits) {
      if (!q || ![q.cxPt, q.cyPt].every(v => Number.isFinite(+v)) || !sh.placements.some(p => p.id === pid)) continue;
      const p = mcAsPut(q); if (!mcChanged(MC.from.get(pid), p)) continue;
      MC.edits.set(pid, p); const x = W.byId.get(pid); if (x) mcShow(x, p); n++;
    }
    return n;
  }

  const MC_OWED = "This sheet was not written after its last change. Press Manual Control to write it now as it stands (no charm moves) and start.";
  const MC_PROBLEM = "This sheet has a problem: ";
  /** (MCLIBRARY) A refusal the press itself settles: the sheet written again as it stands (writeAsPlaced), then Manual Control starts. */
  const mcSettleable = why => !!why && (why === MC_OWED || why.startsWith(MC_PROBLEM));
  /* MCLIBRARY (Paul, 9 Nov 2026: "he is not allowed to use 'Manual Control' on 10K and 14K solid gold sheets ... do what you have to do to actually fix this. I can't have this problem").
     Manual Control looked for the sheet only among the sheets of the run open on THIS screen (allSheets): opened from the Library, on a station without that run, after the run was closed,
     or recalled onto the cards from a set (its pieces not on the page: "rebuild it first"), it said "This sheet's run is not open in this sorter" and never started. Paul's rule
     (GOLDEDIT, 27 Oct 2026) is that a 10K / 14K sheet is edited by hand until the laser has cut it, nothing else.
     Now, where this sorter holds no live sheet of it, the sheet is loaded from its saved record into a sheet of its own (mcStandalone): its charms with the drawings the window has just
     read (the same objects the plate draws), its placements, its pins and hand marks, its stock and any metal already cut away, and its green line (RoseStock.restore, from the record and
     its stock). Manual Control then works on it unchanged: the claim (manualClaim, one person at a time), move, turn, resize, MCFREE's red overlaps, the save as ONE patch
     (sheetLayoutPatch, with a recorded green line cut set aside first: goldOpen), and its files written again from the record (mcWriteStandalone: the .ai, the labelled proof, the
     re-rendered check, the report and the preview at the paths it had, its .pdf copied again), with no run needed. The laser's mark still refuses it, here and on the server. ── */
  const STAND = { id: "", key: "", sh: null, ready: false, why: "", tries: 0, at: 0, tok: 0 };
  /** The sheet of the run open on this screen, unless it is only a recalled card (its pieces are not on the page: its record is the sheet). */
  /** (HOPLIVE) A sheet built here from its record (CharmNestCloudSheets.ensureLive) only when it then holds EVERY charm its record lays out. One built short (a design that could not be read here)
   *  is put back as the record it was: never edited here, never a sheet to drop onto, since writing it would drop the charms it lacks. → true when it is held whole. */
  async function liveWhole(id) {
    const CS = window.CharmNestCloudSheets, pg = allSheets().find(p => p.sheetId === id); if (!CS || typeof CS.ensureLive !== "function" || !pg) return false;
    if (!pg.recalled && (pg.charms || []).length) return true;
    const keep = { recalled: pg.recalled, charms: pg.charms, placements: pg.placements, status: pg.status, followed: pg.followed, dirty: pg.dirty, problem: pg.problem };
    let rec = null; try { rec = (await api("charmNestLibrary", { op: "getSheet", id }, { quiet: true, timeoutMs: 12000 })).sheet; } catch (_) { rec = null; }
    const want = (rec && Array.isArray(rec.placements) ? rec.placements : []).map(q => String(q.id)); if (!want.length) return false;
    try { await CS.ensureLive(id); } catch (e) { console.warn("sheet window: build " + id, e && e.message); }
    const have = new Set((pg.placements || []).map(q => String(q.id))), ids = new Set((pg.charms || []).map(c => String(c.id)));
    const whole = !pg.recalled && want.every(x => have.has(x) && ids.has(x));
    if (!whole) { Object.assign(pg, keep); console.warn(`sheet window: ${id} was not built whole here (${have.size} of ${want.length} charms); it stays as its record`); }
    return whole;
  }
  /** (HOPLIVE) The run's other 10K / 14K sheets of this metal, built here one after another while Manual Control is on, then the hop's docks drawn again. One cut on the laser is not built. */
  async function hopLive(sh) {
    const CS = window.CharmNestCloudSheets; if (!CS || typeof CS.ensureLive !== "function" || !sh || !MANUAL_METALS.includes(sh.metal)) return;
    const todo = allSheets().filter(p => p !== sh && p.sheetId && p.recalled && !(p.charms || []).length && p.metal === sh.metal && (p.runId || null) === (sh.runId || null) && !laserCut(p, p.recalled));
    let n = 0;
    for (const p of todo) { if (!MC.on || MC.sh !== sh) return; try { if (await liveWhole(p.sheetId)) { n++; if (slOn("sheetwin")) (W.mcLive || (W.mcLive = new Set())).add(p.sheetId); } } catch (e) { console.warn("sheet window: a sheet to move charms onto", e && e.message); } }
    if (n && MC.on && MC.sh === sh) tryDo(() => window.SheetHop && SheetHop.refresh());
  }
  function mcRunSheet(id) {
    const p = allSheets().find(q => q.sheetId === id) || null;
    return p && p.recalled && !(p.charms || []).length ? null : p;
  }
  /** SHEETLIVE (Paul, 27 Nov 2026, GF_Nov.24.26_Set-2_Sheet-1: "not being able to click the manual button"): the page's own sheet Manual Control may work on. On the computer that CARRIES the run, its live
   *  sheet, as before; in CLOUD MODE (cloudPage) a page built here is a copy the Nest card rebuilt behind the window's back (other charm objects, the "older copy" refusal), so none, and the sheet is
   *  made from the one copy's record and the window's own drawn pieces (mcStandalone), save one Manual Control built here for itself just now to move charms between sheets (HOPLIVE: W.mcLive). */
  function mcHeld(id) { const p = mcRunSheet(id); return p && slOn("sheetwin") && cloudPage(p) && !(W.mcLive && W.mcLive.has(id)) ? null : p; }
  /** Why Manual Control cannot start yet on a sheet this screen holds no live copy of (the window loads it from its record). */
  function mcStandWhy() {
    const rec = W.rec;
    if (!rec || rec.id !== W.id) return "The sheet is still being read. Try again in a moment.";
    if (!W.geom) return "The sheet's charms are still being drawn. Try again in a moment.";
    return STAND.why || "The sheet is being made ready for Manual Control. Try again in a moment.";
  }
  /** The sheet loaded from its saved record (see above), once its stock and green line are read; null meanwhile (mcStandWhy says why). */
  /** MCREBIND: the window's pieces `shown` stand exactly where the page's copy `sh` has them, every one of them, and that copy can draw each (its silhouette): the window takes that copy's charm objects
   *  (x.c) and true is answered. false, nothing changed, for anything else (a piece more or less, a place that differs, a charm the copy cannot draw): the window reads the sheet again, as before. */
  function mcRebind(shown, sh) {
    if (!sh || !Array.isArray(sh.placements) || !Array.isArray(sh.charms) || !shown.length || shown.length !== sh.placements.length) return false;
    const live = new Map(sh.placements.map(p => [p.id, p])), byId = new Map(sh.charms.map(c => [c.id, c])), turn = a => ((+a || 0) % 360 + 360) % 360;
    const same = (a, b) => !!a && !!b && Math.abs(+a.cxPt - +b.cxPt) < 0.01 && Math.abs(+a.cyPt - +b.cyPt) < 0.01 && Math.min(Math.abs(turn(a.angle) - turn(b.angle)), 360 - Math.abs(turn(a.angle) - turn(b.angle))) < 0.01 && Math.abs((+a.scale || 1) - (+b.scale || 1)) < 1e-4;
    if (!shown.every(x => same(x.p, live.get(x.id)) && (c => !!c && !!c.bits && c.w > 0)(byId.get(x.id)))) return false;
    for (const x of shown) x.c = byId.get(x.id);
    return true;
  }
  function mcStandalone() {
    const rec = W.rec, id = W.id;
    if (!rec || rec.id !== id || !MC_METALS.includes(rec.metal)) return null;
    // (the one Manual Control holds: kept while it is on, so the window read again meanwhile never changes the sheet under it)
    if (MC.sh && MC.sh._standalone && MC.sh.sheetId === id && (MC.on || MC.claiming)) return MC.sh;
    if (!W.geom) return null;
    const shown = W.pieces.filter(x => !x.gone);
    const key = id + "|" + layoutSig(rec) + "|" + [+rec.laserDoneAt || 0, rec.roseCutAt || 0, rec.rosePlanHash || "", rec.roseStockId || "", rec.roseRevision || 0].join(",");
    if (STAND.id === id && STAND.key === key && STAND.sh && shown.every(x => STAND.sh.charms.includes(x.c))) {
      if (STAND.ready) return STAND.sh;
      // (a stock that could not be read is asked again, every 10 s at most, while the window is open)
      if (!STAND.prep && STAND.why && Date.now() - STAND.at > 10000 && STAND.tries < 6) mcStandPrep(STAND.sh, rec);
      return null;
    }
    const tok = ++STAND.tok;
    Object.assign(STAND, { id, key, sh: null, ready: false, why: "", tries: 0, at: 0, prep: null });
    if (!shown.length) { STAND.why = "No charm is placed on this sheet yet."; return null; }
    const miss = shown.filter(x => !x.c || !x.c.bits || !x.c.w);
    if (miss.length) { STAND.why = `${miss.length === 1 ? "One charm's drawing" : miss.length + " charms' drawings"} could not be read in this page, so ${miss.length === 1 ? "it" : "they"} cannot be checked. Close the sheet and open it again.`; return null; }
    const recP = new Map((rec.placements || []).map(p => [p.id, p])), recC = new Map((rec.charms || []).map(c => [c.id, c])), srcs = new Map(recSources(rec).map(s0 => [s0.id, s0]));
    const charms = [], placements = [], srcOf = new Map();
    for (const x of shown) {
      const p = recP.get(x.id), rc = recC.get(x.id) || {}, c = x.c; if (!p) continue;
      // (the window's own drawing of the piece, named as its record names it, with the pin and the size a person gave it by hand)
      Object.assign(c, { id: x.id, poolId: rc.poolId || x.poolId || c.poolId || null, order: rc.order || c.order || x.rid || null, name: rc.name || x.name || c.name });
      if (rc.lineKey) c.lineKey = rc.lineKey;
      const man = window.CNManual && CNManual.fromRecord ? CNManual.fromRecord(rc) : null; if (man) c.manual = man; else delete c.manual;
      if (rc.pinned && typeof rc.pinned === "object") c.pinned = Object.assign({}, rc.pinned); else delete c.pinned;
      if (rc.frozen) c.frozen = rc.frozen;
      charms.push(c); placements.push(Object.assign({}, p, { cxPt: +p.cxPt, cyPt: +p.cyPt, angle: +p.angle || 0, scale: +p.scale || 1, wPt: +p.wPt || c.widthPt || 10, hPt: +p.hPt || c.heightPt || 10 }));
      if (x.sourceId && srcs.has(x.sourceId)) srcOf.set(x.id, srcs.get(x.sourceId));
    }
    const sh = { sheetId: id, metal: rec.metal, runId: rec.runId || null, fileBase: rec.fileBase || rec.folder || id, page: rec.page || 1, sheetIndex: rec.sheetIndex || null, setId: rec.setId || null, seq: rec.setSeq || null, setDay: rec.day || null,
      draft: !!rec.draft, releaseFull: !!rec.releaseFull, processReady: !!rec.processReady, laserSetPending: !!rec.laserSetPending, laserDoneAt: +rec.laserDoneAt || null, label: rec.label || null,
      charms, placements, rejects: [], backPool: [], log: [], status: "complete", persistedDone: true, persisted: Promise.resolve(), dirty: false, problem: null, verification: rec.verification || null,
      keptStock: stockOf(rec), roseCutAt: rec.roseCutAt || null, rosePlanHash: rec.rosePlanHash || null, roseRevision: rec.roseRevision || 0,
      _standalone: true, _rec: rec, _srcOf: srcOf };
    STAND.sh = sh;
    if (!rec.roseStockId && !rec.rosePlanJson && !rec.roseProtectedJson) { STAND.ready = true; return sh; }
    mcStandPrep(sh, rec, tok);
    return null;
  }
  /** Its stock (any metal already cut away) and its green line, read from its record and its stock (RoseStock.restore), before its charms are checked against them. */
  function mcStandPrep(sh, rec, tok) {
    tok = tok || STAND.tok; STAND.tries++; STAND.at = Date.now(); STAND.why = "Reading this sheet's saved stock and green line…";
    const R = window.RoseStock;
    const p = !rec.roseStockId ? Promise.resolve().then(() => { const parse = s0 => (s0 ? JSON.parse(s0) : null); sh.rosePlan = parse(rec.rosePlanJson); sh.roseProtected = parse(rec.roseProtectedJson); })
      : R && typeof R.restore === "function" ? within(R.restore(sh, rec), 20000, "the cloud did not answer in 20 seconds") : Promise.reject(new Error("the green line's code is not loaded in this page; reload it"));
    STAND.prep = p.then(() => { if (tok !== STAND.tok) return; STAND.ready = true; STAND.why = ""; },
      e => { if (tok !== STAND.tok) return; STAND.why = `This sheet's saved stock could not be read (${String((e && e.message) || e).replace(/\.$/, "")}); it is asked again in a moment.`; })
      .finally(() => { if (tok === STAND.tok) STAND.prep = null; if (W.dlg && W.dlg.open && !MC.claiming) tryDo(mcButton); });
  }
  /** The design files of a sheet loaded from its record, read with their PDF document (the writer copies each charm's own drawing from it): key -> parsed. Kept for the page (12). */
  const MCDOC = new Map();
  async function mcDocOf(key, srcRec, page) {
    if (MCDOC.has(key)) return MCDOC.get(key);
    const job = (async () => {
      if (page && page.parsed && page.parsed.doc) return page.parsed;
      const Pd = window.CharmNestPDF;
      let bytes = page && page.bytes && (page.bytes.length || page.bytes.byteLength) ? page.bytes : null;
      if (!bytes) {
        const url = (srcRec && srcRec.url) || (page && page.cloud && page.cloud.url) || null, path = (srcRec && srcRec.path) || (page && page.cloud && page.cloud.path) || null;
        if (!url && !path) throw new Error("its design file was never saved");
        bytes = await CharmNestAssets.bytes(url || (await api("charmNestOutput", { op: "url", path })).url);
      }
      return Pd.parseSource(bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes), (srcRec && srcRec.name) || (page && page.name) || "design.ai");
    })().catch(e => { MCDOC.delete(key); throw e; });
    MCDOC.set(key, job); if (MCDOC.size > 12) MCDOC.delete(MCDOC.keys().next().value);
    return job;
  }
  /** A sheet loaded from its record written again as it now stands, with no run (the nest's own writer, sheetSpec as finishNest builds it): its .ai and labelled proof, the file
   *  re-rendered layer by layer (the independent check) with Manual Control's own check of every charm, its report and preview, uploaded to the paths it had; its record told its new
   *  files and verification; its .pdf copied again from the .ai when it had one; a set it was released in told it changed (releasedChange, as Review.inPlaceRefile says it). → true. */
  async function mcWriteStandalone(sh, st, paint) {
    // (CLOUDDRIVE build step 7b, P9 / P1: while the cloud writes this sheet's run's files (mode "on", or its carrier is the cloud and "files" is one of the drive's lanes) the cloud's sheet writer
    //  writes them: finishSheet is sent, the person is told in words, and nothing is written here. With the drive off this is never asked: the sheet is written here as today)
    if (window.CNViewer && typeof CNViewer.filesGate === "function" && CNViewer.mode() !== "off") {
      const g = await CNViewer.filesGate(sh, { reason: "written again from its saved record" });
      if (g !== null) { st.state = g ? "ok" : "bad"; st.detail = g ? "the cloud writes its files" : "the cloud did not take them: see the message"; paint(); return g; }
    }
    st.state = "now"; st.detail = "written from its saved record (its run is not open on this screen)"; paint();
    const Pd = window.CharmNestPDF, rec = (W.rec && W.rec.id === sh.sheetId ? W.rec : null) || sh._rec || {}, outs = rec.outputs || {};
    if (!Pd || typeof Pd.buildSheet !== "function" || typeof Pd.parseSource !== "function" || typeof uploadBytes !== "function") throw new Error("the sheet writer is not loaded in this page; reload it");
    const stock = (typeof stockFor === "function" ? tryDo(() => stockFor(sh.metal, sh)) : null) || stockOf(rec), byId = new Map(sh.charms.map(c => [c.id, c]));
    const sources = new Map(), spec = [], pageSrc = id => (typeof sourceOf === "function" ? tryDo(() => sourceOf(id)) : null) || null;
    for (const p of sh.placements) {
      const c = byId.get(p.id); if (!c) throw new Error("a charm of the sheet is missing");
      const srcRec = sh._srcOf && sh._srcOf.get(p.id), page = c.sourceId ? pageSrc(c.sourceId) : null, key = (page && c.sourceId) || (srcRec ? "rec:" + srcRec.id : c.sourceId);
      if (!key) throw new Error(`${c.name || "a charm"}: its design file is not known`);
      if (!sources.has(key)) { try { sources.set(key, await mcDocOf(key, srcRec, page)); } catch (e) { throw new Error(`${c.name || "a charm"}: its design could not be read (${String((e && e.message) || e).replace(/\.$/, "")})`); } }
      spec.push({ charm: c.sourceId === key ? c : Object.assign({}, c, { sourceId: key }), angle: p.angle, cxPt: p.cxPt, cyPt: p.cyPt, scale: p.scale || 1 });
    }
    const params = Object.assign({ seed: 1, clearancePt: +S.settings.clearancePt || 0 }, rec.params || {});
    const base = { sheet: { wPt: stock.wPt, hPt: stock.hPt, strokeRGB: [1, 0, 0], strokePt: 0.5 }, placements: spec, sources, title: `${labelOf(sh.metal)} sheet ${sh.sheetId}`, meta: { sheetId: sh.sheetId, metal: sh.metal, seed: params.seed, clearancePt: params.clearancePt, charmScale: drawScale() } };
    st.detail = "writing the .ai"; paint();
    const ai = await Pd.buildSheet(base);
    sh.placements.forEach((p, i) => { p.layerName = base.placements[i].layerName || p.layerName; p.name = (byId.get(p.id) || {}).name; });
    const labelled = await Pd.buildSheet(Object.assign({}, base, { labelled: true, placements: base.placements.map(p => Object.assign({}, p)) }));
    // the check: the written file re-rendered layer by layer (as every sheet's), and Manual Control's own check of every charm against its neighbours, the edge and any metal cut away
    st.detail = "checking the written file"; paint();
    let render = null;
    try {
      if (typeof ensurePdfJs === "function") await ensurePdfJs();
      const clr = +S.settings.clearancePt || 0;
      render = await Pd.verifyRendered(ai, { wPt: stock.wPt, hPt: stock.hPt, insetPt: 0, res: +S.settings.verifyRes || 6, erodePt: clr < 0 ? Math.round(-clr / 2 * 2) / 2 : 0, corners: typeof cornerTris === "function" ? tryDo(() => cornerTris(sh, stock)) || [] : [], layerSigs: new Map(base.placements.map(p => [p.layerName, p.layerSig])) });
    } catch (e) { render = { ok: false, error: String((e && e.message) || e) }; }
    const hand = (tryDo(() => mcSheetClash(sh)) || []).length;
    // (NOHOLD, Paul 14 Nov 2026: "Let it through": an overlap, hand-placed or left in the written file, is noted and shown red and no longer fails the sheet's check; a charm outside the sheet, or a file that could not be checked, still does)
    const onlyOverlap = !!render && !render.ok && !render.error && !(render.outsidePx > 0) && render.overlapPx > 0;
    sh.verification = { ok: !!(render && (render.ok || onlyOverlap)), render: render && { ok: !!render.ok, overlapPx: render.overlapPx || 0, outsidePx: render.outsidePx || 0, ...(render.error ? { error: render.error } : {}) }, geom: { ok: !hand, by: "manual" }, ...(hand ? { handOverlap: hand } : {}), minGapPt: rec.verification ? rec.verification.minGapPt : null, minEdgePt: rec.verification ? rec.verification.minEdgePt : null };
    sh.outputs = { report: null };
    let report = null;
    try {
      const placedPt2 = sh.charms.reduce((n, c) => n + (+c.areaPt2 || 0) * sizeOf(c) ** 2, 0), usablePt2 = +rec.usablePt2 || stock.wPt * stock.hPt;
      report = typeof buildReport === "function" ? buildReport(sh, { params, endedBy: "kept", trials: 0, elapsedMs: 0, density: placedPt2 / usablePt2, usablePt2, freePt2: Math.max(0, usablePt2 - placedPt2), placedPt2, pocket: rec.pocket || null }, sh.charms) : null;
    } catch (e) { console.warn("sheet window: standalone report", e); }
    if (!report) report = { version: 1, sheetId: sh.sheetId, metal: sh.metal, createdAt: new Date().toISOString(), stock: { wPt: stock.wPt, hPt: stock.hPt }, endedBy: "kept", placements: sh.placements.map((p, i) => ({ n: i + 1, id: p.id, layer: p.layerName, name: (byId.get(p.id) || {}).name, angle: p.angle, scale: p.scale || 1, cxPt: +(+p.cxPt).toFixed(3), cyPt: +(+p.cyPt).toFixed(3) })), verification: sh.verification };
    report.writtenBy = "manual-control-standalone";
    let png = null; try { png = typeof previewPng === "function" ? await previewPng(sh) : null; } catch (_) { png = null; }
    // the paths it had (its folder and name kept: a set's manifest and labels name them)
    const name = sh.fileBase || rec.fileBase || sh.sheetId, dir = outs.ai && outs.ai.path ? String(outs.ai.path).replace(/\/[^/]*$/, "") : `charmnest/sheets/${rec.day || (typeof today === "function" ? today() : new Date().toISOString().slice(0, 10))}/${name}`;
    const aiPath = outs.ai && outs.ai.path ? outs.ai.path : `${dir}/${name}.ai`;
    st.detail = "uploading its files"; paint();
    const up = async (path, bytes, type, label) => { let err = null; for (let t = 0; t < 3; t++) { try { const r = await uploadBytes(path, bytes, type, label); return { path: r.path, url: r.url }; } catch (e) { err = e; await pause(1500 * (t + 1)); } } throw err; };
    const [aiOut, labOut, repOut, pvOut] = await Promise.all([
      up(aiPath, ai, "application/illustrator", "Saving sheet .ai"),
      up((outs.labelled && outs.labelled.path) || `${dir}/${name}_labelled.pdf`, labelled, "application/pdf", "Saving labelled proof"),
      up((outs.report && outs.report.path) || `${dir}/${name}_nest-report.json`, new TextEncoder().encode(JSON.stringify(report, null, 1)), "application/json", "Saving report"),
      png ? up((outs.preview && outs.preview.path) || `${dir}/preview.png`, png, "image/png", "Saving preview").catch(() => null) : Promise.resolve(null)
    ]);
    const outputs = Object.assign({}, outs, { ai: aiOut, labelled: labOut, report: repOut }, pvOut ? { preview: pvOut } : {});
    const verif = { ok: sh.verification.ok, minGapPt: sh.verification.minGapPt, minEdgePt: sh.verification.minEdgePt, render: sh.verification.render, ...(hand ? { handOverlap: hand } : {}) };
    await api("charmNestLibrary", { op: "putSheet", sheet: Object.assign({ id: sh.sheetId, outputs, verification: verif, saving: false, filesOwed: null }, pvOut ? { preview: pvOut.url, previewAt: Date.now() } : {}) }, { quiet: true });
    sh.cloud = { ai: aiOut.url, labelled: labOut.url, report: repOut.url, preview: pvOut ? pvOut.url : (outs.preview && outs.preview.url) || null };
    if (outs.pdf) await api("charmNestLibrary", { op: "sheetPdf", id: sh.sheetId }, { quiet: true }).catch(e => console.warn("sheet window: .pdf", e));
    // a set the sheet was released in (out of draft) says it changed, as Review.inPlaceRefile says it for a sheet of the run on screen
    if (sh.setId && !sh.draft) {
      const set = `Set ${rec.setSeq || ""}`.trim(), word = `${set} changed after it was released: ${sheetWord(sh.sheetId, sh.fileBase, sh)}'s charms were moved by hand — its files are written again`;
      await api("charmNestLibrary", { op: "putSheet", sheet: { id: sh.sheetId, releasedChange: { setId: sh.setId, set, at: Date.now(), by: whoAmI() || null, orders: [], word } } }, { quiet: true }).catch(e => console.warn("sheet window: released mark", e));
    }
    st.state = "ok"; st.detail = sh.verification.ok ? "written and checked" : hand ? `${hand} charms overlap: the sheet stays flagged until they are moved clear` : "written; its check flagged it, see its report"; paint();
    return true;
  }
  async function mcToggle(o0) {
    if (MC.claiming && !MC.on) return;   // (MOVEINSTANT 2: on, the toggle always ends it, even while a carried-to sheet is still being claimed)
    if (MC.on) return mcOff();
    /* HOPLIVE (Paul, 25 Nov 2026: "When I'm in manual mode inside the 10k 14K ... sheets I can't seem to move charms between sheets. I used to have an option to drag a charm onto a new sheet, but
       now that option doesn't seem to work because the available sheets are not showing"). Since FASTOPEN / NODISK (23 Nov) a computer builds only the sheet it looks at in the Nest tab, so a 10K /
       14K sheet opened from the Library was edited from its record alone (MCLIBRARY) and the run's other sheets of its metal, the hop's sheets to drop onto, were none of them held here. Manual
       Control on a 10K / 14K sheet first makes it a sheet this page holds (CharmNestCloudSheets.ensureLive, as an opened draft is: openDrafts), the window draws it again and Manual Control starts
       by itself; the run's other sheets of the metal are built behind it (hopLive) and the hop's docks come back. A sheet that cannot be built here is edited from its record, as before. */
    if (!(o0 && o0.livened) && W.rec && MANUAL_METALS.includes(W.rec.metal) && !mcHeld(W.id) && !laserCut(null, W.rec) && window.CharmNestCloudSheets && typeof CharmNestCloudSheets.ensureLive === "function" && allSheets().some(p => p.sheetId === W.id)
      && allSheets().some(p => p.sheetId && p.sheetId !== W.id && p.metal === W.rec.metal && (p.runId || null) === (W.rec.runId || null) && !laserCut(p, p.recalled))) {   // (only when its run has another sheet of the metal to move charms onto)
      const id = W.id; MC.claiming = true; mcButton(); mcSay("Getting this sheet and its run's other sheets ready to move charms between them…", "");
      let ok = false; try { ok = await within(liveWhole(id), 120000, "it was not ready in two minutes") && !!mcRunSheet(id); } catch (e) { console.warn("sheet window: live sheet", e && e.message); }
      MC.claiming = false; mcButton();
      if (!W.dlg || !W.dlg.open || W.id !== id) return;
      if (!ok) return mcToggle(Object.assign({}, o0 || {}, { livened: true }));   // (not built here: its record is edited, as before; no sheets to move charms onto)
      if (slOn("sheetwin")) (W.mcLive || (W.mcLive = new Set())).add(id);   // (SHEETLIVE: built here just now, from the cloud, for this Manual Control: the window and Manual Control use it until Manual Control ends)
      W.mcAfterOpen = id; return open(id, { keepWork: true, keepSet: false });   // (drawn again as this page now holds it; geometryReady starts Manual Control)
    }
    // (MCEVERY: a GF / SS / RG sheet is loaded from its record now, its stock and green line read once; the press waits for that read, then starts)
    if (!(o0 && o0.read)) { const s0 = mcLive(); if (!s0 && STAND.prep) { MC.claiming = true; mcButton(); mcSay("Reading this sheet's saved stock and green line…", ""); try { await within(STAND.prep, 25000, "it was not read in 25 seconds"); } catch (_) {} MC.claiming = false; mcButton(); if (W.dlg && W.dlg.open) return mcToggle(Object.assign({}, o0 || {}, { read: true })); return; } }
    const sh = mcLive(), why = mcBlock(sh, W.rec);
    // (STUCKSHEET, Paul 25 Oct 2026: "I can't seem to manipulate this sheet by switching it to manual control": a sheet owed a write, with nothing writing it, is written now AS IT
    //  STANDS (the page's writeAsPlaced: no search, every charm where it is), then Manual Control can be taken as usual)
    // (MCLIBRARY, Paul 9 Nov 2026: a sheet with a problem left on it is settled the same way, and Manual Control starts by itself once it is written: one press)
    if (sh && mcSettleable(why) && typeof window.writeAsPlaced === "function" && !(o0 && o0.settled)) {
      // (a hold no Manual Control and no save of this page owns any more is let go: writeAsPlaced would otherwise wait for it for good)
      if (!(MC.on && MC.sh === sh) && !(HOP.saving && HOP.saving.has(sh)) && !HOP.writing.has(sh) && !MCF.has(sh.sheetId)) { delete sh._manualHold; delete sh._manualAsked; }
      MC.claiming = true; mcButton(); mcSay(why === MC_OWED ? "This sheet was not written after its last change: writing it now as it stands (no charm moves)…" : "Writing this sheet again as it stands (no charm moves) to settle its problem…", "");
      sh._byHand = true; let ok = false;
      try { ok = !!(await within(Promise.resolve(window.writeAsPlaced(sh)), 240000, "it was not written in four minutes")); } catch (e) { console.warn("sheet window: owed write", e); }
      MC.claiming = false; mcButton();
      if (ok && W.dlg && W.dlg.open && W.id === sh.sheetId && !mcBlock(mcLive(), W.rec)) return mcToggle({ settled: true });
      return ok ? mcSay("Written. Press Manual Control to move its charms.", "ok")
        : mcSay(sh.problem && !mcFlagOnly(sh) ? `It could not be written: ${sh.problem}` : "It is being written now; press Manual Control again once it has saved.", "bad");
    }
    if (why) return mcSay(why, "bad");
    const who = needName(() => mcToggle()); if (!who) return;
    // the window shows the sheet as this sorter holds it, charm for charm (a read behind the page is read again first)
    const live = new Map(sh.placements.map(p => [p.id, p])), shown = W.pieces.filter(x => !x.gone), byId = new Map(sh.charms.map(c => [c.id, c]));
    // (MCREBIND, Paul 27 Nov 2026, GF_Nov.24.26_Set-2_Sheet-1, released long before: "it was not allowing them with this message, but these sheets have nothing being drawn on them"): the page's copy
    //  of the sheet was built again in the background since the window drew it (charm-nest-cloud-sheets.js: a newer revision of the cloud's record), the same charms in the same places, only other
    //  objects; the window kept the old ones, its read again kept them too, and every press said "an older copy". The same sheet in the same places is the same sheet: the window takes the page's own charms
    if (W.geom && mcRebind(shown, sh)) { if (!sh._standalone) W.live = sh; }
    if (!W.geom || shown.length !== live.size || shown.some(x => !live.has(x.id) || x.c !== byId.get(x.id))) { mcSay("The window showed an older copy of this sheet; it is read again. Press Manual Control once it is drawn.", "bad"); return open(W.id, { keepWork: true, keepSet: false }); }
    /* OUTBOX (Paul, 28 Oct 2026: "nothing he presses may wait for the cloud"): Manual Control is on in the frame it is pressed in, and the first drag happens at once; the claim
       (one person at a time, op manualClaim) is taken behind it (mcClaimed). Refused (another screen holds the sheet, the laser cut it): every charm goes back where it stood, Manual
       Control ends, and the window says why in plain words. No answer yet (offline): it stays on, the moves kept on this computer; the claim is asked again (the heartbeat) and the
       cloud checks it once more when the moves are saved (sheetLayoutPatch). */
    // (GOLDEDIT, Paul 27 Oct 2026: a recorded green line cut is no lock. Nothing is given up when Manual Control merely starts: its charms are checked against the metal as it was before that
    //  cut (preCut), and the cut is set aside only when a change is saved (mcSave -> goldOpen); turned off with nothing moved, the cut, its line and its stock stay exactly as they were)
    // (RGHAND, Paul 27 Nov 2026: a Rose Gold sheet's line is a barrier: it stays, and its charms move on their side of it)
    { const band = rgCut(sh); if (band) mcSay(`Its green line stays where it was drawn: move, turn and resize its charms anywhere ${band.cut.axis === "y" ? "above" : "to the left of"} it.`, "");
      else if (sh.roseCutAt || (W.rec && W.rec.roseCutAt)) mcSay("Its green line was approved: a change you save sets that approval aside, and Cut Sheet approves the line again.", ""); }
    stopHand(true); if (W.add) closeAdd();
    if (backFace()) turnPlate("front");   // (the tool works on the sheet as it lies, face up)
    Object.assign(MC, { on: true, sh, id: sh.sheetId, who, sel: null, lift: null, drag: null, edits: new Map(), valid: null, msg: "", tone: "", owed: new Set() });
    if (MANUAL_METALS.includes(sh.metal) && !sh._standalone) tryDo(() => hopLive(sh));   // (HOPLIVE: the run's other sheets of the metal, to drop charms onto)
    MC.from = new Map(sh.placements.map(p => [p.id, mcPoseOf(sh, p.id, null)]));
    for (const x of W.pieces) { const q = MC.from.get(x.id); if (q) mcShow(x, q); }   // (drawn as this sorter holds them)
    const restored = tryDo(() => mcDraftRestore(sh)) || 0;   // (MCINSTANT: moves a reload left unsaved here, back)
    if (restored) mcSay(`${restored === 1 ? "1 charm" : restored + " charms"} you moved before the page was reloaded ${restored === 1 ? "is" : "are"} back where you put ${restored === 1 ? "it" : "them"}: turn Manual Control off to save.`, "ok");
    MC.bad = new Set(); MC.badWhy = new Map(); tryDo(() => mcRecolourStart(sh));   // (MCFREE: a charm left overlapping before is red from the start)
    sh._manualHold = true;
    W.hover = null; setHover(null); tip(null); W.el.plate.classList.add("manual");
    clearInterval(MC.beat); MC.beat = setInterval(() => { if (!MC.on) return clearInterval(MC.beat); mcClaim(MC.id).then(r2 => { if (MC.on && r2 && r2.ok === false) mcSay(`${(r2.held && r2.held.by) || "Someone"} took this sheet on another screen; press Manual Control to save what you moved.`, "bad"); else if (MC.on && r2 && r2.ok) MC.claimed = MC.id; }).catch(() => {}); }, MC_BEAT);
    W.fill = null; renderFill();
    mcButton(); mcRender(); paintBase(); paintFx(); mcNotify();
    W.dlg.querySelector(".swBox").focus({ preventScroll: true });
    // (OUTBOX: the claim, behind the press)
    const tok = MC.tok = (MC.tok || 0) + 1; MC.claimed = null;
    mcClaim(sh.sheetId).then(r => r, e => ({ error: e.message, transient: !e.answered })).then(r => mcClaimed(sh, tok, r, 0));
  }
  /** OUTBOX: the answer to Manual Control's claim, taken behind the press (mcToggle). */
  function mcClaimed(sh, tok, r, tries) {
    const here = MC.on && MC.sh === sh && MC.tok === tok;
    if (r && r.ok) {
      if (here) { MC.claimed = sh.sheetId; mcButton(); return; }
      // (Manual Control ended before the claim landed: given back, unless a save of this sheet gives it back itself)
      if (!(MC.on && MC.sh === sh) && !HOP.saving.has(sh) && !MCF.has(sh.sheetId) && !tryDo(() => (window.CharmNestStore && CharmNestStore.pending && CharmNestStore.pending(e => e.op === "sheetLayoutPatch" && e.args && e.args.id === sh.sheetId).length)) ) mcRelease(sh.sheetId);
      return;
    }
    if (!here) return;
    if (r && r.transient && !r.held && r.refused == null && r.ok == null) {
      // no answer yet: Manual Control stays on (the moves are kept on this computer); asked again in a few seconds, then by the heartbeat
      if (tries < 3) setTimeout(() => { if (MC.on && MC.sh === sh && MC.tok === tok && !MC.claimed) mcClaim(sh.sheetId).then(x => x, e => ({ error: e.message, transient: !e.answered })).then(x => mcClaimed(sh, tok, x, tries + 1)); }, 3000 * (tries + 1));
      return;
    }
    // refused: every charm back where it stood when Manual Control was turned on, Manual Control ended, and why, in plain words
    const why = r && r.held ? `${r.held.by || "Someone"} is moving this sheet's charms by hand on another screen. One person at a time: your moves were put back; try again once they are done.`
      : r && r.refused === "cut" ? LASER_CUT_WORDS : `Manual Control could not start: ${(r && r.error) || "the cloud said no"}.`;
    MC.tok = (MC.tok || 0) + 1;
    mcStop(); mcDraftDrop(sh.sheetId);
    delete sh._manualHold; if (sh._manualAsked) { delete sh._manualAsked; tryDo(() => startNest(sh)); }
    for (const x of W.pieces) { const q = MC.from.get(x.id); if (q && W.id === sh.sheetId) mcShow(x, q); }
    if (W.dlg && W.dlg.open) { paintBase(); paintFx(); }
    mcNotify(); mcSay(why, "bad");
  }
  /** The UI lets go of Manual Control (what was moved is handed back to the caller). */
  function mcStop() {
    cancelAnimationFrame(MC.spring); MC.spring = 0; MC.springBad = false; clearInterval(MC.beat); clearTimeout(MC.msgT);
    if (MC.keyRun) { clearTimeout(MC.keyRun.t); MC.keyRun = null; }   // (NUDGEFAST: turned off with a run of arrows unchecked: the sheet's own check reads the placements as they are saved)
    MC.on = false; MC.sel = null; MC.lift = null; MC.drag = null; MC.valid = null; MC.G = null; MC.grids.clear(); MC.msg = "";
    if (W.pan) panEnd(); W.space = false; tryDo(resetView);   // (MCZOOM: the whole sheet again)
    MC.bad = new Set(); MC.badWhy = new Map(); if (W.el.plateBox) W.el.plateBox.style.cursor = ""; tryDo(mcToolPaint); tryDo(mcWarn);   // (MCFREE)
    if (W.el.plate) { W.el.plate.classList.remove("manual", "mcDrag"); W.el.fx.style.cursor = ""; }
    mcRender(); mcButton();
  }
  function mcOff(o = {}) {
    if (!MC.on) return Promise.resolve(false);
    if (W.mcLive) W.mcLive.clear();   // (SHEETLIVE: the sheets Manual Control built here are copies again: the window draws the one copy's record from its next drawing)
    // (MOVEINSTANT 2: o.bg, the window left or closed: the moves are saved in the background, the chip, no panel; a sheet still waiting for its own background save
    //  (MC.wait) has no moves of its own: those are being saved already)
    const sh = MC.sh, id = MC.id, who = MC.who || whoAmI(), edits = MC.wait ? new Map() : new Map([...MC.edits].filter(([pid, q]) => mcChanged(MC.from.get(pid), q)));
    const bg = !!o.bg; MC.wait = null; MC.tok = (MC.tok || 0) + 1; MC.claiming = false;
    // MANUALHOP (Paul, 19 Oct 2026): the sheets charms were dragged between meanwhile owe their files; they are written now, after the moves still saving
    const owed = new Set(MC.owed); MC.owed = new Set();
    mcStop();
    if (W.dlg && W.dlg.open && W.id === id) { paintBase(); paintFx(); }   // (the charm that was in hand goes back onto the sheet's own layer)
    if (owed.size || HOP.pending) {
      // (MOVEINSTANT: the owed sheets are written in the background now; until they are, no move or Manual Control starts on them: mcBlock, moveNow)
      for (const x of owed) HOP.writing.add(x);
      const p = hopIdle().then(() => mcSave(sh, edits, who, owed, { bg })).finally(() => { for (const x of owed) HOP.writing.delete(x); }); mcNotify(); return p;
    }
    if (!edits.size) {
      // nothing moved: the sheet is let go as it was, and a nest asked for meanwhile starts now
      mcDraftDrop(id);
      delete sh._manualHold; if (sh._manualAsked) { delete sh._manualAsked; tryDo(() => startNest(sh)); }
      mcRelease(id);
      for (const x of W.pieces) { const q = MC.from.get(x.id); if (q && W.id === id) mcShow(x, q); }
      if (W.dlg && W.dlg.open) { paintBase(); paintFx(); }
      mcNotify(); return Promise.resolve(false);
    }
    const p = mcSave(sh, edits, who, null, { bg });
    mcNotify(); return p;
  }
  /* MOVEINSTANT (Paul 20 Oct 2026: "every time I move charms between sheets, I still get removed from the manual control"): opening another sheet of the same run and metal
     (its dock, the note's "Show it", the sheet chips) keeps Manual Control on, now on that sheet. The sheets charms were moved between stay held and owe their files (MC.owed),
     written once Manual Control is really turned off; this sheet's claim is given back (it stays held here while it owes its files) and the next one's is taken; a claim another
     screen holds ends Manual Control as before. -> true when it carried on.
     MOVEINSTANT 2 (Paul 20 Oct 2026: he is never dropped out of Manual Control by moving charms or switching sheets; only his own Manual Control toggle ends it): charms moved by
     hand on this sheet and not saved yet no longer stop it. They are saved in the background (mcSave with bg: the "Saving…" / "Saved" chip, no panel; a failure puts them back
     and says so in a toast), and Manual Control carries on to the sheet opened. A sheet opened while its own moves are still being saved that way is carried to as well: it
     shows those moves, and takes a hand (MC.wait) once its save has landed. */
  function mcCarry(id) {
    const from = MC.sh, to = allSheets().find(p => p.sheetId === id) || null;
    if (!MC.on || !from || !to || to === from || MC.drag || to.metal !== from.metal || (to.runId || null) !== (from.runId || null)) return false;
    const toSaving = HOP.saving.get(to) || null;
    if (mcBlock(to, null, { api: true, saving: !!toSaving })) return false;
    // this sheet's own moves, not saved yet (none while it still waits for its own save: those are being saved already)
    const edits = MC.wait ? new Map() : new Map([...MC.edits].filter(([pid, q]) => mcChanged(MC.from.get(pid), q))), who = MC.who || whoAmI();
    if (edits.size) {
      const owedFrom = MC.owed.delete(from);   // (its save writes its files: it no longer owes them)
      HOP.writing.add(from);
      const job = hopIdle().then(() => mcSave(from, edits, who, null, { bg: true })).then(ok => {
        // (not saved: its files are still owed when charms were moved onto or off it)
        if (!ok && owedFrom) { if (MC.on) { MC.owed.add(from); from._manualHold = true; } else writeOwed([from], null, true); }
        return ok;
      }, () => false).finally(() => { HOP.writing.delete(from); if (HOP.saving.get(from) === job) HOP.saving.delete(from); });
      job.edits = new Map(edits); HOP.saving.set(from, job);
    } else {
      if (!MC.owed.has(from) && !HOP.saving.has(from)) { delete from._manualHold; if (from._manualAsked) { delete from._manualAsked; tryDo(() => startNest(from)); } }
      if (!HOP.saving.has(from)) mcRelease(from.sheetId);   // (a sheet being saved gives its claim back itself, once saved)
    }
    cancelAnimationFrame(MC.spring); MC.spring = 0; MC.springBad = false;
    const tok = MC.tok = (MC.tok || 0) + 1;
    Object.assign(MC, { sh: to, id, sel: null, lift: null, drag: null, valid: null, G: null, edits: new Map(), wait: toSaving });
    MC.grids.clear();
    MC.from = new Map(to.placements.map(p => [p.id, mcPoseOf(to, p.id, null)]));
    // (a sheet still being saved shows the moves it is saving: its record and its live placements hold them only once the save lands)
    if (toSaving && toSaving.edits) for (const [pid, q] of toSaving.edits) MC.edits.set(pid, q);
    // (MCFREE's red charms are the new sheet's: worked out again once it is drawn, mcReattach -> mcRecolour; the tool drawn for no charm meanwhile)
    MC.bad = new Set(); MC.badWhy = new Map(); if (W.el && W.el.plateBox) W.el.plateBox.style.cursor = ""; tryDo(mcToolPaint); tryDo(mcWarn);
    if (!toSaving) to._manualHold = true;
    MC.claiming = true; mcButton();
    Promise.resolve(toSaving).then(() => {
      if (tok !== MC.tok || !MC.on || MC.id !== id) return null;
      if (toSaving) {
        // its own save landed: Manual Control takes it as it now stands
        MC.wait = null; MC.edits = new Map(); to._manualHold = true;
        MC.from = new Map(to.placements.map(p => [p.id, mcPoseOf(to, p.id, null)]));
        if (W.dlg && W.dlg.open && W.id === id && !W.flow) tryDo(() => open2(id));
      }
      return mcClaim(id).then(r => r, e => ({ error: e.message }));
    }).then(r => {
      if (tok !== MC.tok || !MC.on || MC.id !== id) { if (!(MC.on && MC.id === id)) mcRelease(id); if (tok === MC.tok) { MC.claiming = false; mcButton(); } return; }
      MC.claiming = false;
      if (!r || r.error || !r.ok) {
        mcSay(r && r.held ? `${r.held.by || "Someone"} is moving this sheet's charms by hand on another screen, so Manual Control ended here; what you moved is saved.` : `Manual Control could not carry on to this sheet (${(r && r.error) || "the cloud did not answer"}); what you moved is saved.`, "bad");
        if (!MC.owed.has(to)) delete to._manualHold;
        mcOff({ bg: true }); return;
      }
      mcButton(); mcNotify();   // (GOLDEDIT: a recorded cut on the sheet carried to stays as it is until a change is saved, as when Manual Control starts on it: mcToggle)
    });
    mcRender(); mcNotify();
    return true;
  }
  /** The window read the sheet again while Manual Control is on: the poses moved so far are drawn on the new pieces. */
  function mcReattach() {
    MC.sel = null; MC.lift = null; MC.drag = null; MC.valid = null;
    for (const id of [...MC.edits.keys()]) if (!MC.sh.placements.some(p => p.id === id)) MC.edits.delete(id);   // (a charm dragged onto the next sheet meanwhile is no longer this sheet's move)
    for (const x of W.pieces) { const q = MC.edits.get(x.id); if (q) mcShow(x, q); }
    tryDo(() => mcRecolour(null));   // (MCFREE)
    mcRender();
  }
  function mcShow(x, q) { x.p = Object.assign({}, x.p, { cxPt: q.cxPt, cyPt: q.cyPt, angle: q.angle, scale: mcPlacedScale(x.c, x.p, q.size) }); }   // (CUSTOMPOOL: drawn at the 100 % it is written at)
  function mcSelect(x) {
    if (MC.sel === x) return;
    cancelAnimationFrame(MC.spring); MC.spring = 0; MC.springBad = false;
    if (MC.sel && MC.valid) mcShow(MC.sel, MC.valid);
    MC.sel = x || null; MC.lift = MC.sel; MC.msg = "";
    MC.G = x ? mcGrid(MC.sh, x.id, MC.edits) : null; MC.valid = x ? mcDraftOf(x) : null;
    paintBase(); paintFx(); mcRender();
    if (x) tryDo(() => mcWarm(MC.sh, x));   // (MCINSTANT: its turns made while the hand rests)
  }
  function mcEsc() { if (MC.drag) return mcCancel(); mcSelect(null); }
  // where the tool lies round the charm in hand, in plate pixels: its frame, the turning knob above it, its middle
  function mcBox(x) {
    const p = x.p, c = x.c, k = W.k, d = W.dpr, s = p.scale || 1;
    const hw = ((c && +c.widthPt) || p.wPt / s) / 2 * s * k + 5 * d, hh = ((c && +c.heightPt) || p.hPt / s) / 2 * s * k + 5 * d;
    const a = (+p.angle || 0) * Math.PI / 180, ca = Math.cos(a), sa = Math.sin(a), X = plateX(p.cxPt), Y = OY() + p.cyPt * k;
    const at = (lx, ly) => [X + lx * ca - ly * sa, Y + lx * sa + ly * ca];
    return { X, Y, corners: [at(-hw, -hh), at(hw, -hh), at(hw, hh), at(-hw, hh)], top: at(0, -hh), knob: at(0, -hh - 22 * d), bottom: at(0, hh), knobBelow: at(0, hh + 22 * d) };   // (MCFREE: knobBelow, the knob's place when there is no room above)
  }
  function mcPx(e) { const cv = W.el.fx, r = cv.getBoundingClientRect(), s = cv.width / r.width; return [(e.clientX - r.left) * s, (e.clientY - r.top) * s]; }
  // (MCFREE, Paul 20 Oct 2026: a handle is found where it is drawn, on the stage's own layer and kept inside what can be seen, not where it would fall on the plate)
  function mcHandleAt(e) {
    const t = mcTool(); if (!t || !e) return null;
    const near = (a, r) => Math.hypot(e.clientX - a[0], e.clientY - a[1]) <= r;
    return near(t.knob, 12) ? "turn" : t.corners.some(c => near(c, 11)) ? "size" : null;
  }
  function mcHover(e) {
    if (MC.drag) return mcDragMove(e);
    const h = mcHandleAt(e), p = h ? null : hitAt(e), locked = p && mcLocked(MC.sh, p.c);
    W.el.fx.style.cursor = h === "turn" ? "alias" : h === "size" ? "nwse-resize" : p ? (locked ? "not-allowed" : "grab") : "default";
    tip(p, e);
  }
  function mcDown(e) {
    if (e.button > 0) return;
    e.preventDefault();
    if (MC.keyRun) mcNudgeRest(MC.keyRun.x);   // (NUDGEFAST: a run of arrows still to check is checked before the hand takes anything)
    if (MC.wait) return;   // (MOVEINSTANT 2: the sheet's own moves are still being saved in the background: it takes a hand once they are)
    if (MC.spring || !W.geom) return;
    const pt = mcPx(e);
    let mode = mcHandleAt(e), x = MC.sel;
    if (mode === "size" && x && frozenWhy(x.c)) { mcSay(frozenWhy(x.c), "bad"); return; }   // (CUSTOMPOOL: its corners do not resize it)
    if (!mode) {
      const hit = hitAt(e);
      if (!hit) return mcSelect(null);
      const why = mcLocked(MC.sh, hit.c); if (why) { mcSelect(null); return mcSay(why, "bad"); }
      if (hit !== x) mcSelect(hit);
      x = hit; mode = "move";
    }
    // (NUDGE: the press keeps the page's focus where it was (preventDefault), so the arrow keys could go nowhere: the plate takes the focus, and the window's keys reach the charm in hand)
    mcFocus();
    const b = mcBox(x);
    MC.drag = { pid: e.pointerId, mode, x, q0: mcDraftOf(x), pt0: pt, c: [b.X, b.Y], r0: Math.max(4 * W.dpr, Math.hypot(pt[0] - b.X, pt[1] - b.Y)), a0: Math.atan2(pt[1] - b.Y, pt[0] - b.X), raw: null, res: null, show: null, moved: false };
    try { W.el.fx.setPointerCapture(e.pointerId); } catch (_) {}
    W.el.plate.classList.add("mcDrag"); tip(null);
  }
  function mcDragMove(e) {
    const d = MC.drag; if (!d || !W.st) return;
    const pt = mcPx(e), q = Object.assign({}, d.q0), k = W.k;
    if (Math.hypot(pt[0] - d.pt0[0], pt[1] - d.pt0[1]) > 2 * W.dpr) d.moved = true;
    if (!d.moved) return;
    if (d.mode === "move") { q.cxPt = Math.max(0, Math.min(W.st.wPt, d.q0.cxPt + (pt[0] - d.pt0[0]) / k)); q.cyPt = Math.max(0, Math.min(W.st.hPt, d.q0.cyPt + (pt[1] - d.pt0[1]) / k)); }
    else if (d.mode === "turn") { const a = d.q0.angle + (Math.atan2(pt[1] - d.c[1], pt[0] - d.c[0]) - d.a0) * 180 / Math.PI; q.angle = normDeg(e.shiftKey ? Math.round(a) : Math.round(a / MC_TURN) * MC_TURN); }
    else q.size = clampSize(d.q0.size * Math.hypot(pt[0] - d.c[0], pt[1] - d.c[1]) / d.r0);
    // (MCINSTANT, Paul 28 Oct 2026: "Every drag every key stroke there could be no delay": a turn or a resize is drawn in this frame as the hand has it (neither one snaps), and its
    //  check, which may meet a size or an angle not made yet, follows right after the frame: its colour a frame later, never the hand)
    if (d.mode !== "move") { d.raw = q; d.show = q; mcShow(d.x, q); paintFx(); mcReadout(q); return mcDragCheckSoon(d); }
    // (ZEROGAP: the grid first; where it says no, the pixels at the exact pose, at most every 90 ms; a hair over and still no, the nearest legal spot within a point, as before)
    d.raw = q; d.res = mcCheck(MC.G, d.x.c, q, 0, false);
    if (!d.res.ok) { const now = performance.now(), ask = !(now - (d.exactAt || 0) < 90); if (ask) d.exactAt = now; d.res = mcCheck(MC.G, d.x.c, q, d.mode === "move" ? MC_SNAP_PT : 0, ask ? "exact" : false); }
    d.show = d.res.ok ? d.res.pose : q;
    mcShow(d.x, d.show); paintFx(); mcReadout(d.show);
  }
  function mcDragCheckSoon(d) {
    if (d.chk) return;
    d.chk = setTimeout(() => {
      d.chk = 0; if (MC.drag !== d || !d.raw) return;
      const q = d.raw, was = d.res && d.res.ok;
      let r = mcCheck(MC.G, d.x.c, q, 0, false);
      if (!r.ok) { const now = performance.now(), ask = !(now - (d.exactAt || 0) < 90); if (ask) d.exactAt = now; r = mcCheck(MC.G, d.x.c, q, 0, ask ? "exact" : false); }
      d.res = r; if (was !== r.ok) paintFx();
    }, 0);
  }
  function mcUp() {
    const d = MC.drag; MC.drag = null; W.el.plate.classList.remove("mcDrag");
    if (!d) return;
    if (!d.moved || !d.raw) { if (MC.valid) mcShow(d.x, MC.valid); paintFx(); return mcRender(); }   // (a press without a move: the charm is in hand, nothing more)
    const res = mcCheck(MC.G, d.x.c, d.raw, d.mode === "move" ? MC_SNAP_PT : 0, true);
    if (res.ok) mcCommit(d.x, res.pose, res.v);
    else if (mcFree(res)) mcCommit(d.x, mcAsPut(d.raw), res.v, res.reason);   // (MCFREE: where it overlaps or runs past the margin, it stays where it was put, red)
    else mcSpring(d.x, d.show || d.raw, MC.valid, res.reason);
  }
  function mcCancel() { const d = MC.drag; MC.drag = null; if (W.el.plate) W.el.plate.classList.remove("mcDrag"); if (d) { try { if (d.pid != null && W.el.fx.hasPointerCapture(d.pid)) W.el.fx.releasePointerCapture(d.pid); } catch (_) {} } if (d && MC.valid) mcSpring(d.x, d.show || d.raw || MC.valid, MC.valid, ""); return !!d; }
  function mcCommit(x, q, v, clash, said) {
    const was = MC.valid;
    if (mcChanged(MC.from.get(x.id), q)) MC.edits.set(x.id, q); else MC.edits.delete(x.id);
    mcDraftSave();   // (MCINSTANT: kept on this computer, never sent per move)
    MC.valid = q; mcShow(x, q); if (v) { x.p.wPt = v.solid.w / 2; x.p.hPt = v.solid.h / 2; }
    // (MCFREE, Paul 20 Oct 2026: "Green when clear, red when conflicting/overlapping": the charm and those round where it left and where it went take their colour again)
    tryDo(() => mcRecolour([x.id].concat(mcNearIds(MC.sh, x.c, was, MC.edits), mcNearIds(MC.sh, x.c, q, MC.edits))));
    paintFx();
    if (said === false) return;
    if (clash || (MC.bad && MC.bad.has(x.id))) return mcSay(`Placed where you put it, but ${mcClashWords(clash || (MC.badWhy && MC.badWhy.get(x.id)) || "")}: it stays red until it is moved clear.`, "bad");
    mcSay(said || (MC.from.get(x.id) && !mcChanged(MC.from.get(x.id), q) ? "Back where it was" : "Placed: it fits there"), "ok");
  }
  /** Let go where it may not stay: it glides back to where it last stood (at once with reduced motion), and the bar says why. */
  function mcSpring(x, from, to, reason) {
    cancelAnimationFrame(MC.spring); MC.spring = 0;
    if (reason) mcSay(reason + " It went back.", "bad");
    if (!to) return;
    if (still() || !from) { MC.springBad = false; mcShow(x, to); paintFx(); return mcRender(); }
    const t0 = performance.now(), ms = 320, da = ((to.angle - from.angle + 540) % 360) - 180;
    MC.springBad = true;
    const step = now => {
      const u = Math.min(1, (now - t0) / ms), e = 1 - Math.pow(1 - u, 3);
      mcShow(x, { cxPt: from.cxPt + (to.cxPt - from.cxPt) * e, cyPt: from.cyPt + (to.cyPt - from.cyPt) * e, angle: normDeg(from.angle + da * e), size: from.size + (to.size - from.size) * e });
      if (u > .5) MC.springBad = false;
      paintFx();
      if (u < 1 && MC.on && MC.sel === x) MC.spring = requestAnimationFrame(step);
      else { MC.spring = 0; MC.springBad = false; mcShow(x, to); paintFx(); mcRender(); }
    };
    MC.spring = requestAnimationFrame(step);
  }
  function mcPutBack() {
    const x = MC.sel, q = x && MC.from.get(x.id); if (!x || !q) return;
    // (MCFREE, Paul 20 Oct 2026: never refused: a place taken meanwhile by a charm moved after it leaves this one red there)
    const was = mcDraftOf(x);
    mcSpring(x, was, q, ""); MC.edits.delete(x.id); MC.valid = q; mcDraftSave();
    tryDo(() => mcRecolour([x.id].concat(mcNearIds(MC.sh, x.c, was, MC.edits), mcNearIds(MC.sh, x.c, q, MC.edits))));
    if (MC.bad && MC.bad.has(x.id)) mcSay(`Back where it was, but ${mcClashWords((MC.badWhy && MC.badWhy.get(x.id)) || "")}: it stays red until it is moved clear.`, "bad"); else mcSay("Back where it was", "ok");
  }
  /** A key with a charm in hand: the arrows nudge it (0.05 mm, Shift 1 mm: NUDGE), [ ] turn it 15° ({ } 1°), + − size it 1 %; a step it may not take is refused. */
  function mcKey(e) {
    if (MC.wait) return false;   // (MOVEINSTANT 2: as mcDown)
    // (NOMCBAR: with the bar gone, Ctrl/⌘ + Z is its "Put back": the charm in hand goes back where it stood when Manual Control was turned on)
    if (MC.sel && !MC.drag && !MC.spring && (e.ctrlKey || e.metaKey) && !e.altKey && !e.shiftKey && String(e.key).toLowerCase() === "z") { e.preventDefault(); mcPutBack(); return true; }
    const x = MC.sel; if (!x || MC.drag || MC.spring || e.altKey || e.ctrlKey || e.metaKey) return false;   // (Alt + Shift + ← / → is the sheet hop's: the charm onto the next sheet)
    /* (NUDGE: 0.05 mm, Shift 1 mm. MCZOOM, Paul 25 Nov 2026: "shift + keyboard arrows, and just keyboard arrows movement for very fine adjustment of positioning especially when zoomed in":
        zoomed, an arrow moves the charm one screen pixel's worth (never more than 0.05 mm, never less than 0.005 mm) and Shift + arrow ten of them) */
    const zz = zoomed() ? W.zv.z : 1, fine = zz > 1.0001 ? Math.max(0.005 * MM_PT, Math.min(MC_NUDGE, (W.dpr || 1) / W.k)) : MC_NUDGE;
    const st = e.shiftKey ? (zz > 1.0001 ? fine * 10 : MC_NUDGE_BIG) : fine, mv = { ArrowLeft: [-st, 0], ArrowRight: [st, 0], ArrowUp: [0, -st], ArrowDown: [0, st] }[e.key];
    const turn = { "[": -MC_TURN, "]": MC_TURN, "{": -1, "}": 1 }[e.key], grow = { "+": .01, "=": .01, "-": -.01, "_": -.01 }[e.key];
    if (grow && frozenWhy(x.c)) { e.preventDefault(); mcSay(frozenWhy(x.c), "bad"); return true; }   // (CUSTOMPOOL: + and − do not size it)
    if (!mv && !turn && !grow) return false;
    e.preventDefault();
    const q = Object.assign({}, mcDraftOf(x));
    if (mv) { q.cxPt = Math.max(0, Math.min(W.st ? W.st.wPt : Infinity, q.cxPt + mv[0])); q.cyPt = Math.max(0, Math.min(W.st ? W.st.hPt : Infinity, q.cyPt + mv[1])); } else if (turn) q.angle = normDeg(Math.abs(turn) === MC_TURN ? Math.round((q.angle + turn) / MC_TURN) * MC_TURN : q.angle + turn); else q.size = clampSize(q.size + grow);
    if (mv && zoomed()) tryDo(() => keepInView(q));   // (MCZOOM: a charm nudged to the edge of the view takes the view with it)
    if (mv) mcNudge(x, q); else mcApply(x, q);   // (NUDGE: an arrow says nothing: its colour, sage or red, and the stage's "N charms overlap" say it; a held key would stack toasts)
    return true;
  }
  /* (NUDGEFAST, Paul 27 Oct 2026: "When I attempt to use the arrow key to move a charm it is extremely delayed, up to 5 sec from key press to effect on the screen".) Every press ran THE check of the charm
     and of every charm round where it left and where it went, each a copy of the sheet's grid and a pixel check; a held key queued seconds of them. An arrow now moves the charm at once: kept as
     put and drawn there with no check; the check and the colours of it and of its neighbours follow once, MC_KEY_REST ms after the last press of a run. Nothing is refused on the way: a nudge is
     always taken, red where it overlaps (MCFREE). */
  const MC_KEY_REST = 140;
  function mcNudge(x, q) {
    if (!x.c || !x.c.bits || !x.c.w) return mcApply(x, q, false);   // (a drawing not loaded here is checked, and refused, as before)
    if (MC.keyRun && MC.keyRun.x !== x) mcNudgeRest(MC.keyRun.x);   // (another charm's run of arrows: its check first)
    const run = MC.keyRun && MC.keyRun.x === x ? MC.keyRun : (MC.keyRun = { x, from: mcDraftOf(x), t: 0 });
    const p = { cxPt: +q.cxPt, cyPt: +q.cyPt, angle: normDeg(q.angle), size: boundSize(q.size) };   // (exact, as THE check keeps a pose that passes: a 0.05 mm step is one)
    if (mcChanged(MC.from.get(x.id), p)) MC.edits.set(x.id, p); else MC.edits.delete(x.id);
    mcDraftSave();
    MC.valid = p; mcShow(x, p); mcPaintSoon();   // (MCINSTANT, 28 Oct 2026: drawn once a frame, however fast the key repeats: a held key never queues paints)
    clearTimeout(run.t); run.t = setTimeout(() => mcNudgeRest(x), MC_KEY_REST);
  }
  /** (MCINSTANT, Paul 28 Oct 2026: "pressing a key several times ... in quick succession results in multi-wait times") the plate's marks drawn at the next frame, once, with the latest pose. */
  function mcPaintSoon() { if (MC.paintF) return; MC.paintF = requestAnimationFrame(() => { MC.paintF = 0; tryDo(paintFx); }); }
  function mcNudgeRest(x) {
    const run = MC.keyRun; if (!run || run.x !== x) return;
    clearTimeout(run.t); MC.keyRun = null;
    if (!MC.on || x.gone) return;
    const q = mcDraftOf(x);
    tryDo(() => mcRecolour([x.id].concat(mcNearIds(MC.sh, x.c, run.from, MC.edits), mcNearIds(MC.sh, x.c, q, MC.edits))));
    paintFx(); mcRender();
  }
  /** A step of the charm in hand to pose q (a nudge, a turn, a size, ↺): THE check, then taken (MCFREE: where it overlaps, taken and shown red); `said`: the words when it fits,
   *  false for no words at all (a nudge). */
  function mcApply(x, q, said) {
    const res = mcCheck(MC.G, x.c, q, 0, true);
    if (res.ok) { mcCommit(x, res.pose, res.v, "", said); mcRender(); } else if (mcFree(res)) { mcCommit(x, mcAsPut(q), res.v, res.reason, said === false ? false : undefined); mcRender(); } else mcSay(res.reason, "bad");   // (MCFREE: taken, red)
  }
  function paintManual(ctx) {
    if (!MC.on || !W.geom) return;
    const d = W.dpr, R = OY(), k = W.k;   // (MCZOOM: R is the sheet's top on the canvas)
    // a charm inside an earlier green line stays: a fine dashed sage line round it says so
    for (const p of (MC.sh && MC.sh.roseProtected && MC.sh.roseProtected.placements) || []) { const x = W.byId.get(p.id); if (!x || x.gone) continue; withPiece(ctx, x, () => { ctx.setLineDash([3 * d, 3 * d]); outlinePath(ctx, x); ctx.strokeStyle = "rgba(95,122,91,.7)"; ctx.lineWidth = d; ctx.stroke(); ctx.setLineDash([]); }); }
    // the charms moved so far wear the Nest tab's pinned dot
    for (const x of W.pieces) {
      if (x.gone || x === MC.sel || !mcChanged(MC.from.get(x.id), MC.edits.get(x.id) || MC.from.get(x.id))) continue;
      ctx.beginPath(); ctx.arc(plateX(x.p.cxPt), R + x.p.cyPt * k, 3.4 * d, 0, Math.PI * 2); ctx.fillStyle = "#caa861"; ctx.fill(); ctx.lineWidth = 1.2 * d; ctx.strokeStyle = "#fffefb"; ctx.stroke();
    }
    // (MCFREE, Paul 20 Oct 2026: "Green when clear, red when conflicting/overlapping": a charm that overlaps another, or runs past the sheet's margin, stays clay where it was put)
    for (const y of W.pieces) {
      if (y.gone || y === MC.sel || !(MC.bad && MC.bad.has(y.id))) continue;
      withPiece(ctx, y, () => { ctx.fillStyle = "rgba(176,86,63,.30)"; outlinePath(ctx, y, true); ctx.fill("evenodd"); outlinePath(ctx, y); ctx.strokeStyle = "#b0563f"; ctx.lineWidth = 1.5 * d / (y.p.scale || 1); ctx.stroke(); });
    }
    const x = MC.sel; if (!x || x.gone || W.hop) return;   // (while the sheet hop holds a charm the tool stays down: the charm is in its hand)
    const bad = mcBadNow();
    withPiece(ctx, x, () => {
      ctx.fillStyle = bad ? "rgba(176,86,63,.30)" : "rgba(95,122,91,.22)"; outlinePath(ctx, x, true); ctx.fill("evenodd");
      if (x.c) CharmNestPDF.drawCharm(ctx, x.c, tx0(x.c), k);
      outlinePath(ctx, x); ctx.strokeStyle = bad ? "#b0563f" : "#5f7a5b"; ctx.lineWidth = 1.7 * d / (x.p.scale || 1); ctx.stroke();
    });
    // (the tool itself, the engraving words' box, is drawn over the whole stage by mcToolPaint: MCFREE)
  }

  /* ── off: the moves saved ── */
  /* OUTBOX (Paul, 28 Oct 2026: "every press to feel like a native app": nothing he presses may wait for the cloud; plan: phase 3, Manual Control as ONE patch and one file job).
     Manual Control off used to be seven calls in a row before the save ended: the sheet read again, the layout written with the nest's files, the QR label, the sheet read back,
     the manual mark written, the claim given back. Now the moves are checked here and drawn at once, then kept in this computer's outbox as ONE patch (sheetLayoutPatch: the
     poses and pins, the manual mark and the claim given back, in one write; the cloud checks the claim and the laser's cut as it lands, and the answer carries the record's
     revision), and the sheet's files (.ai, proof, preview, QR label, its green line drawn again) are made after it by a FILE JOB of their own (mcFiles), kept in the outbox too:
     a reload finishes it, and a step that fails is tried again by itself. A refusal (another screen took the sheet, the laser cut it, a charm left it) puts the charms back where
     they were and says why, in the cloud's words, and the moves are kept on this computer to try again (Manual Control turned on again puts them back). A sheet whose green
     line is drawn or recorded has it set aside first, on the server (RoseStock.reopen: a protected layout is the server's rule), before the patch is kept. No answer within a few
     seconds (offline): the save ends, saved on this computer; the cloud gets it when it answers, the files follow, and a refusal then still puts the charms back and says so. */
  const MC_PATCH_WAIT = 8000;
  const agoWords = at => { const s0 = Math.max(0, Math.round((Date.now() - (+at || Date.now())) / 1000)); return s0 < 60 ? `${s0} s ago` : `${Math.round(s0 / 60)} min ago`; };
  /** (decision 4, Paul 28 Oct 2026: "the later change wins and the person whose change lost is told") the words for a press that won over another person's change */
  function overwroteWords(list, sh) {
    if (!list || !list.length) return "";
    const by = [...new Set(list.map(x => x.by || "Someone"))], c = list.length, rid = (() => { try { const id = String(list[0].field || "").replace(/^pose:/, ""), ch = sh && sh.charms.find(z => z.id === id); return ch ? ridOfC(ch) : ""; } catch (_) { return ""; } })();
    return `${by.join(" and ")} moved ${c === 1 ? (rid ? `order ${rid}'s charm` : "this charm") : c + " of these charms"} ${agoWords(Math.max(...list.map(x => +x.at || 0)))} — your position${c === 1 ? " was" : "s were"} kept.`;
  }
  /** The ONE patch, kept in the outbox (and its file job beside it). → { done: Promise<answer>, jobK } */
  function mcPatch(sh, args, name) {
    const St = window.CharmNestStore;
    if (!St || typeof St.mutate !== "function") return { done: api("charmNestLibrary", Object.assign({ op: "sheetLayoutPatch", id: sh.sheetId }, args), { quiet: true }), jobK: "" };
    const h = St.mutate({ entity: "s:" + sh.sheetId, op: "sheetLayoutPatch", args: Object.assign({ id: sh.sheetId }, args), fields: Object.keys(args.poses).map(id => "pose:" + id), label: `The charms moved by hand on ${name}`, by: args.by });
    const job = St.mutate({ entity: "s:" + sh.sheetId, job: "mcFiles", after: h.mid, args: { sheetId: sh.sheetId, by: args.by, n: Object.keys(args.poses).length }, label: `${name}: its files after Manual Control`, by: args.by });
    mcDraftDrop(sh.sheetId);   // (the moves are on this computer's disk, in the outbox)
    return { done: h.done, jobK: job.k, mid: h.mid };
  }
  /** The moves of a sheet kept on this computer again (a refusal): Manual Control turned on again for it puts them back. */
  function mcDraftPut(id, edits, who) { try { const ed = [...edits].filter(([, q]) => q && Number.isFinite(+q.cxPt)); if (ed.length && id) MC_DRAFTS.set(mcDraftKey(id), JSON.stringify({ at: Date.now(), by: who || "", edits: ed })); } catch (_) {} }
  /** The patch answered: the window's record takes the new poses under the revision the cloud gave them (its next question by revision is answered "unchanged"); a press that
      won over another person's later-arriving change says so. */
  function mcAnswered(sh, ans, who) {
    if (!ans || !ans.ok) return;
    const St = window.CharmNestStore, id = sh.sheetId;
    tryDo(() => {
      const rec = (W.rec && W.rec.id === id ? W.rec : null) || (St && St.get && St.get("sheetFull", id));
      if (!rec) return;
      const pl = new Map(sh.placements.map(p => [p.id, p])), ch = new Map(sh.charms.map(c => [c.id, c]));
      const next = Object.assign({}, rec, { placements: (rec.placements || []).map(p => (pl.has(p.id) ? Object.assign({}, p, pl.get(p.id)) : p)), charms: (rec.charms || []).map(c => (ch.has(c.id) ? Object.assign({}, c, { pinned: ch.get(c.id).pinned, manual: ch.get(c.id).manual }) : c)), manualEdit: null, filesOwed: ans.filesOwed || rec.filesOwed || null });
      if (W.rec && W.rec.id === id) W.rec = next;
      const L = slOn("sheetwin");
      // (SHEETLIVE: the person's own save is the one copy's at once (mine): every view shows it, and only the cloud's record at or after this write replaces it)
      if (L && L.has(id)) { const was = L.get(id), m = L.mine(id, { placements: next.placements, charms: next.charms, manualEdit: null, filesOwed: next.filesOwed }, { rev: ans.rev || "" }); if (W.rec === next && m !== was) W.recBase = m; }   // (the one copy already held a newer record: the window draws that one at its next look)
      else if (St && St.put && ans.rev) St.put("sheetFull", id, next, ans.rev);
    });
    if (ans.overwrote && ans.overwrote.length) { const words = overwroteWords(ans.overwrote, sh); if (words) tryDo(() => toast(words, "", 8000)); }
  }
  /** A patch refused after its save had ended (it waited in the outbox, offline): the charms go back where they were, and the person is told why, in the cloud's words. */
  function mcRefusedLate(sh, undo, e, name, jobK) {
    for (const u of undo) { Object.assign(u.p, u.was); u.c.pinned = u.pinned; if (u.arrivalPin) u.c.arrivalPin = u.arrivalPin; else delete u.c.arrivalPin; if (u.manual) u.c.manual = u.manual; else delete u.c.manual; }
    if (jobK) tryDo(() => window.CharmNestStore.settle(jobK, { ok: true, answer: { dropped: true } }));
    tryDo(() => { if (window.Session) Session.schedule(); });
    if (W.dlg && W.dlg.open && W.id === sh.sheetId && !W.flow) tryDo(() => open2(sh.sheetId));
    toast(`The charms moved by hand on ${name} were not saved: ${String(e.message || "the cloud said no").replace(/\.$/, "")}. They went back where they were.`, "bad", 12000);
  }
  /* THE FILE JOB (OUTBOX): the sheet written again as it now stands (the nest holds every charm where it is, verifies the sheet and writes its .ai, proof and preview), its QR label made
     again, its green line drawn again (goldAfter), and its record told it owes no files. One per sheet at a time; tried again by itself (5 s, 30 s, 2 min) when a step fails for want
     of the cloud; kept in the outbox (job "mcFiles") until done, so the next page finishes what this one could not. → true when the files were written. */
  const MCF = new Map(), MCF_TRIED = new Map();   // sheetId → the job running; job → how many times this page ran it
  function mcFiles(sh, o = {}) {
    // (CLOUDDRIVE build step 7b, P9 / P1; step 14's mode "on" included: while the cloud writes this run's sheet files (mode "on", or its carrier is the cloud and "files" is one of the drive's
    //  lanes) the files of a sheet changed by hand are the cloud's sheet writer's: finishSheet is sent, the person is told (asked, done or refused), the outbox job is the cloud's once asked,
    //  and nothing is written here. With the drive off this is never asked: the files are made here as today)
    if (!o.here && window.CNViewer && typeof CNViewer.filesGate === "function" && CNViewer.mode() !== "off") {
      const id0 = sh.sheetId; if (MCF.has(id0)) return MCF.get(id0);
      const st0 = o.files || null, lb0 = o.labels || null, paint0 = o.paint || (() => {});
      const asked = Promise.resolve(CNViewer.filesGate(sh, { reason: "its charms were moved by hand", jobK: o.jobK })).catch(() => false).then(g => {
        if (g === null) { if (MCF.get(id0) === asked) MCF.delete(id0); return mcFiles(sh, Object.assign({}, o, { here: true })); }
        if (st0) { st0.state = g ? "ok" : "bad"; st0.detail = g ? "the cloud writes its files" : "the cloud did not take them: see the message"; }
        if (lb0 && g) { lb0.state = "ok"; lb0.detail = "the cloud makes its label with its files"; }
        tryDo(paint0); return g;
      }).finally(() => { if (MCF.get(id0) === asked) MCF.delete(id0); });
      MCF.set(id0, asked);
      return asked;
    }
    const id = sh.sheetId; if (MCF.has(id)) return MCF.get(id);
    const job = (async () => {
      const st = o.files || stepOf(""), lb = o.labels || stepOf(""), paint = o.paint || (() => {});
      for (let t = 0; t < 4; t++) {
        try {
          // (MCLIBRARY, Paul 9 Nov 2026: a sheet loaded from its record, its run not open on this screen, is written from that record: no run, no nest, no set look; moving charms
          //  changes no order on it, so its QR label stands)
          if (sh._standalone) {
            await mcWriteStandalone(sh, st, paint);
            lb.state = "ok"; lb.detail = "its orders did not change: its QR label stands"; paint();
            if (o.jobK) tryDo(() => window.CharmNestStore.settle(o.jobK, { ok: true, answer: { files: true } }));
            return true;
          }
          // (STUCKSPIN, Paul 28 Oct 2026: the sheet's place in its set is taken from its record first (Gate.followSheet, nothing written; at most 15 s), so the write keeps it there)
          if (window.Gate && typeof Gate.followSheet === "function") await within(Gate.followSheet(sh, o.rec || (W.rec && W.rec.id === id ? W.rec : null)), 15000, "").catch(() => false);   // (the record as the patch's answer left it: no read)
          holdRelease([sh]);
          const saved = await rewritePage(sh, st, paint, { manual: true });
          if (!saved && !sh.persistedDone) st.detail = "still saving; it finishes on its card in the Nest tab";
          await remakeLabels([sh], lb, paint);
          letGo([sh]);
          await goldAfter(sh, "were moved by hand");   // (GOLDEDIT: its green line drawn again, a released set's card says it changed)
          if (sh.persistedDone) await api("charmNestLibrary", { op: "putSheet", sheet: { id, filesOwed: null } }, { quiet: true }).catch(() => {});   // (its record no longer owes its files)
          if (o.jobK) tryDo(() => window.CharmNestStore.settle(o.jobK, { ok: true, answer: { files: true } }));
          return true;
        } catch (e) {
          console.warn("sheet window: Manual Control's files", e); letGo([sh]);
          st.state = "bad"; st.detail = String((e && e.message) || e).replace(/\.$/, "");
          if (sh.problem || t >= 3) break;   // (a problem of the sheet itself is said on its card; trying again would not change it)
          paint(); await pause([5000, 30000, 120000][t] * spinScale());
          st.state = "now"; st.detail = "tried again"; paint();
        }
      }
      return false;
    })().finally(() => MCF.delete(id));
    MCF.set(id, job);
    return job;
  }
  /** The file jobs a page before this one left (or whose patch waited for the cloud): run once their patch is answered and their sheet is here, not busy and not in Manual Control. */
  function mcFilesResume() {
    // (CLOUDDRIVE build step 7b: while the cloud writes the files (filesGate, in any mode but off) a file job left in the outbox is sent to the cloud's sheet writer (finishSheet) by mcFiles, and
    //  settled once asked; in mode "on" this page holds no workspace, so a job whose sheet is not here is asked with the sheet's id alone, once a page. With the drive off: as today)
    const V = window.CNViewer, gated = !!(V && typeof V.filesGate === "function" && V.mode() !== "off");
    if (V && V.on() && !gated) return;   // (CLOUDDRIVE build step 14: no files are written here in mode "on")
    const St = window.CharmNestStore; if (!St || typeof St.pending !== "function") return;
    for (const j of St.pending(e => e.job === "mcFiles")) {
      const sid = j.args && j.args.sheetId; if (!sid || MCF.has(sid)) continue;
      if (St.pending(e => e.mid === j.after).length) continue;   // (its patch is not answered yet)
      const sh = allSheets().find(p => p.sheetId === sid);
      if (!sh && gated && V.on()) { if (!MCF_TRIED.get(j.k)) { MCF_TRIED.set(j.k, 1); Promise.resolve(V.filesGate({ sheetId: sid }, { reason: "its charms were moved by hand", jobK: j.k })).catch(() => {}); } continue; }
      if (!sh) { if (Date.now() - (+j.at || 0) > 7 * 86400e3) St.settle(j.k, { ok: true, answer: { dropped: true } }); continue; }
      if (busy(sh) || sh._operationStarting || (MC.on && MC.sh === sh) || HOP.writing.has(sh)) continue;
      const name = sheetWord(sh.sheetId, sh.fileBase, sh), tried = MCF_TRIED.get(j.k) || 0; if (tried >= 2) continue; MCF_TRIED.set(j.k, tried + 1);   // (twice per page at most: the next page tries again)
      mcFiles(sh, { jobK: j.k }).then(ok => { if (!ok && !(+sh._filesCloudSaid > Date.now() - 120000)) toast(`${name}: its files were not made again after the charms moved by hand${sh.problem ? ": " + sh.problem : ""}. The new layout is saved; they are made again by the next page or the sheet's next save.`, "bad", 9000); });
    }
  }
  setInterval(() => tryDo(mcFilesResume), 10000);
  /* MCLIBRARY (Paul, 9 Nov 2026): a 10K / 14K sheet of the run open HERE whose charms were moved by hand on another screen, where the sheet was loaded from its record (mcStandalone),
     takes that layout as it was saved: each charm whose record carries a newer hand mark is put where it was put, pinned there, at its size, its green line and files as the record
     now holds them. Without it this page would keep, and write again at its next save, the layout from before. Told by the computer's changes feed (CNSync, the sheet's name); one
     read of that sheet, never while it is being written, held by Manual Control here, or owes a write of its own. */
  let mcAdoptSync = null; const ADOPT = new Set();
  function mcAdoptStart() {
    if (mcAdoptSync || !window.CNSync || typeof window.CNSync.follow !== "function") return;
    mcAdoptSync = window.CNSync.follow({ name: "mc-adopt", kinds: "s", wild: "", active: () => true, every: () => 0,
      wants: k => { const id = String(k).slice(2), p = mcRunSheet(id); return !!p && MC_METALS.includes(p.metal); },
      read: (why, keys) => { if (!["keys", "wrote", "dirty"].includes(why)) return; for (const k of keys || []) tryDo(() => mcAdopt(String(k).slice(2))); } });
  }
  async function mcAdopt(id) {
    const sh = mcRunSheet(id); if (!sh || !MC_METALS.includes(sh.metal) || ADOPT.has(id) || ((MC.on || MC.claiming) && MC.sh === sh)) return 0;
    ADOPT.add(id);
    try {
      const r = await api("charmNestLibrary", { op: "getSheet", id }, { quiet: true, timeoutMs: 12000 }), rec = r && r.sheet; if (!rec) return 0;
      if (mcRunSheet(id) !== sh || busy(sh) || sh._operationStarting || HOP.writing.has(sh) || ((MC.on || MC.claiming) && MC.sh === sh) || MCF.has(id) || sh.dirty) return 0;
      const recC = new Map((rec.charms || []).map(c => [c.id, c])), recP = new Map((rec.placements || []).map(p => [p.id, p]));
      const newer = sh.charms.filter(c => { const rc = recC.get(c.id); return !!rc && !!rc.manual && +rc.manual.at > ((c.manual && +c.manual.at) || 0) && recP.has(c.id) && sh.placements.some(p => p.id === c.id); });
      if (!newer.length) return 0;
      for (const c of newer) {
        const rc = recC.get(c.id), rp = recP.get(c.id), p = sh.placements.find(q => q.id === c.id);
        Object.assign(p, { cxPt: +rp.cxPt, cyPt: +rp.cyPt, angle: +rp.angle || 0, scale: +rp.scale || p.scale || 1 }, +rp.wPt > 0 ? { wPt: +rp.wPt } : {}, +rp.hPt > 0 ? { hPt: +rp.hPt } : {});
        const man = window.CNManual && CNManual.fromRecord ? CNManual.fromRecord(rc) : null; if (man) c.manual = man;
        if (rc.pinned && typeof rc.pinned === "object") { c.pinned = Object.assign({}, rc.pinned); delete c.arrivalPin; }
      }
      if (rec.roseStockId && window.RoseStock && typeof RoseStock.restore === "function" && ((rec.roseCutAt || null) !== (sh.roseCutAt || null) || (rec.rosePlanHash || null) !== (sh.rosePlanHash || null))) await within(RoseStock.restore(sh, rec), 20000, "the green line was not read").catch(e => console.warn("sheet window: adopt green line", e));
      const o = rec.outputs || {}; sh.cloud = Object.assign({}, sh.cloud || {}, { ai: o.ai && o.ai.url, labelled: o.labelled && o.labelled.url, report: o.report && o.report.url, preview: o.preview && o.preview.url, pdf: o.pdf && o.pdf.url });
      if (rec.verification) sh.verification = Object.assign({}, sh.verification || {}, rec.verification);
      sh._written = null; MCC.delete(sh);
      tryDo(() => log(sh, `${newer.length} charm(s) moved by hand on another screen (Manual Control, from the sheet's record): taken here as saved`));
      tryDo(() => window.CN && CN.renderCard && CN.renderCard(sh)); tryDo(() => window.Session && Session.schedule());
      if (W.dlg && W.dlg.open && W.id === id && !W.flow && !MC.on) tryDo(() => open2(id));
      return newer.length;
    } catch (e) { console.warn("sheet window: adopt", e); return 0; }
    finally { ADOPT.delete(id); }
  }
  setInterval(() => tryDo(mcAdoptStart), 5000); setTimeout(() => tryDo(mcAdoptStart), 1500);
  async function mcSave(sh, edits, who, owed, o = {}) {
    // (MOVEINSTANT 2, Paul 20 Oct 2026: o.bg, the save of a sheet Manual Control carried on from (or the window left or closed): in the background, the "Saving…" / "Saved"
    //  chip by the plate and no steps panel; a failure is said in a toast. Manual Control's own toggle keeps its panel.)
    const bg = !!o.bg;
    // a charm that left the sheet while Manual Control was on (dragged onto the next sheet: it was pinned there) is not this save's
    for (const id of [...edits.keys()]) if (!sh.placements.some(p => p.id === id)) edits.delete(id);
    // (MANUALHOP: the sheets charms were dragged between are written as they stand, this one with its own moves first when it has any)
    const rest = owed ? [...owed].filter(x => x !== sh) : [];
    if (!edits.size && owed && owed.size) {
      // (MOVEINSTANT 2: the sheet Manual Control ends on may owe nothing itself (its own moves were saved when it carried on from it): it is let go as it is)
      if (!owed.has(sh)) { delete sh._manualHold; if (sh._manualAsked) { delete sh._manualAsked; tryDo(() => startNest(sh)); } }
      return writeOwed([...owed], sh);
    }
    const restAfter = () => (rest.length ? writeOwed(rest, null) : Promise.resolve(false));
    if (!edits.size) { delete sh._manualHold; if (sh._manualAsked) { delete sh._manualAsked; tryDo(() => startNest(sh)); } mcRelease(sh.sheetId); return false; }
    const name = sheetWord(sh.sheetId, sh.fileBase, sh), n = edits.size, ids = [...edits.keys()];
    const wait = stepOf("Waiting for the sheet to finish its current step"), check = stepOf(`Checking ${n === 1 ? "the charm" : `the ${n} charms`} moved by hand against the sheet`);
    const put = stepOf(`Saving ${name}'s new layout`), files = stepOf(`Writing ${name}'s files again`), labels = stepOf("Remaking the QR label");
    // another change of this window may still be running (a charm dragged onto the next sheet): the save waits its turn (the sheet stays held meanwhile)
    if (bg) { const job = HOP.saving.get(sh); if (job) job.edits = new Map(edits); HOP.writes = (HOP.writes || 0) + 1; hopChip("saving", "Saving…"); }
    for (const until = Date.now() + 300000; !bg && W.flow && Date.now() < until;) await pause(300);
    const spec = { state: "working", title: `Saving ${n === 1 ? "1 charm" : n + " charms"} moved by hand on ${name}`, steps: [wait, check, put, files, labels], note: "" };
    const work = bg ? spec : beginFlow(spec);
    // (bg: the chip says how it ended; Manual Control carried back onto this sheet meanwhile keeps its claim and its hold)
    const bgEnd = (ok, why) => {
      if (!bg) return;
      HOP.writes = Math.max(0, (HOP.writes || 1) - 1);
      if (MC.on && MC.sh === sh) sh._manualHold = true;
      if (!ok) { hopChip("bad", `${name}: the charms moved by hand were not saved`); tryDo(() => toast(`The charms moved by hand on ${name} were not saved: ${String(why || "it stopped").replace(/\.$/, "")}.`, "bad", 9000)); }
      else if (!HOP.pending && !HOP.writes) hopChip("ok", "Saved");
    };
    const giveBack = id => (bg && MC.on && MC.sh === sh ? Promise.resolve() : mcRelease(id));
    if (!work) { delete sh._manualHold; if (sh._manualAsked) { delete sh._manualAsked; tryDo(() => startNest(sh)); } mcRelease(sh.sheetId); toast(`The charms moved by hand on ${name} were not saved: another change in this window never finished. Nothing on the sheet was changed.`, "bad", 9000); for (const x of rest) { delete x._manualHold; delete x._manualAsked; } return false; }
    if (!busy(sh)) work.steps.shift();
    const paint = () => { if (!bg && W.dlg && W.dlg.open && W.work === work) renderWork(); };
    const ui = () => W.dlg && W.dlg.open && W.id === sh.sheetId;
    if (!bg) renderWork();
    const undo = [], at = Date.now();
    // the charms back where they were (a refusal), drawn so, the moves kept on this computer to try again
    const putBack = () => {
      for (const u of undo) { Object.assign(u.p, u.was); u.c.pinned = u.pinned; if (u.arrivalPin) u.c.arrivalPin = u.arrivalPin; else delete u.c.arrivalPin; if (u.manual) u.c.manual = u.manual; else delete u.c.manual; }
      undo.length = 0; delete sh._manualHold; if (sh._manualAsked) { delete sh._manualAsked; tryDo(() => startNest(sh)); }
      letGo([sh]); mcDraftPut(sh.sheetId, edits, who);
      if (ui() && !W.flow) tryDo(() => open2(sh.sheetId)); else if (ui()) { tryDo(paintBase); tryDo(paintFx); }
    };
    let patched = false, P = null;
    try {
      await waitIdle([sh], wait, paint);
      // 1 · the guards, as this page holds the sheet (the window's record, kept current by the changes feed); the cloud checks the claim and the laser's cut again as the patch lands
      check.state = "now"; paint();
      const rec = W.id === sh.sheetId && W.rec && W.rec.id === sh.sheetId ? W.rec : null;
      const why = mcBlock(sh, rec, { saving: true }); if (why) throw new Error(why.replace(/\.$/, ""));
      // (GOLDEDIT: its green line drawn or recorded is given up first, here and on the server, so the new layout is saved; it is drawn again after, goldAfter)
      { const gw = await goldOpen([sh], { recs: new Map([[sh, rec]]), patch: true }); if (gw) throw new Error(gw); }
      for (const [id, q] of edits) {
        const c = sh.charms.find(z => z.id === id), p = sh.placements.find(z => z.id === id);
        if (!c || !p) throw new Error("a charm moved by hand left the sheet meanwhile");
        const lock = mcLocked(sh, c); if (lock) throw new Error(lock.replace(/\.$/, ""));
        const res = mcCheck(mcGrid(sh, id, edits), c, q, 0, true);
        // (MCFREE, Paul 20 Oct 2026: a charm placed where it overlaps, or past the margin, is saved where it was put, red; the sheet's own check flags it, and it goes to no
        //  set and no laser until it is moved clear (sheetClashes: the sheet window, its card, Sets.validateRelease). Only a charm that cannot be checked at all stops the save)
        if (!res.ok && res.why === "line") throw new Error(`${ridOfC(c) ? `order ${ridOfC(c)}'s charm` : "a charm"} would cross the sheet's green line, which stays where it was drawn`);   // (RGHAND)
        if (!res.ok && !mcFree(res)) throw new Error(`${ridOfC(c) ? `order ${ridOfC(c)}'s charm` : "a charm"} could not be checked where it was put (${(res.reason || "it moved").replace(/^No room there: /, "").replace(/\.$/, "")})`);
      }
      check.state = "ok"; paint();
      // 2 · drawn at once: each charm where the person put it, pinned there by them (the nest keeps it; no later nest, gap fill or making room lifts it), at its own size
      const clr = +S.settings.clearancePt || 0, poses = {}, pins = {}, base = {};
      for (const [id, q] of edits) {
        const c = sh.charms.find(z => z.id === id), p = sh.placements.find(z => z.id === id), v = mcVariant(c, q.angle, q.size, clr);
        undo.push({ p, was: Object.assign({}, p), c, pinned: c.pinned, arrivalPin: c.arrivalPin, manual: c.manual });
        base[id] = { cxPt: +p.cxPt, cyPt: +p.cyPt, angle: normDeg(p.angle), scale: +p.scale || 1 };
        Object.assign(p, { cxPt: q.cxPt, cyPt: q.cyPt, angle: q.angle, scale: mcPlacedScale(c, p, q.size) }, v ? { wPt: v.solid.w / 2, hPt: v.solid.h / 2 } : {});   // (CUSTOMPOOL: written at 100 %)
        c.pinned = Object.assign({ cxPt: q.cxPt, cyPt: q.cyPt, angle: q.angle }, q.size !== 1 ? { size: q.size } : {}); delete c.arrivalPin;
        c.manual = Object.assign({ by: who, at }, q.size !== 1 ? { size: q.size } : {},
          c.manual && c.manual.fit === "inplace" && +c.manual.size === q.size ? { fit: "inplace" } : {});
        poses[id] = Object.assign({ cxPt: p.cxPt, cyPt: p.cyPt, angle: p.angle, scale: p.scale }, v ? { wPt: p.wPt, hPt: p.hPt } : {});
        pins[id] = { pinned: c.pinned, manual: c.manual };
      }
      delete sh._manualHold; delete sh._manualAsked;
      holdRelease([sh]);
      if (ui()) { tryDo(paintBase); tryDo(paintFx); }
      if (window.Session) tryDo(() => Session.schedule());
      // 3 · ONE patch, from this computer's outbox: the poses, the pins, the manual mark and the claim given back, in one write
      put.state = "now"; put.detail = "kept on this computer; on its way to the cloud"; paint();
      P = mcPatch(sh, { tab: MC_TAB, by: who, poses, pins, base, mark: { at, by: who, n }, release: !(bg && MC.on && MC.sh === sh) }, name);
      const late = new Promise(res => setTimeout(() => res("late"), MC_PATCH_WAIT * spinScale()));
      const ans = await Promise.race([P.done, late]);
      if (ans === "late") {
        // no answer yet (offline, a slow cloud): saved on this computer; the cloud gets it when it answers, and the files follow (mcFilesResume); a refusal then puts the charms back
        patched = true;
        P.done.then(a => { mcAnswered(sh, a, who); }, e => { if (!e || !e.refused) return; mcRefusedLate(sh, undo.slice(), e, name, P.jobK); });
        put.state = "ok"; put.detail = "saved on this computer: the cloud gets it as soon as it answers";
        files.state = "now"; files.detail = "made once the cloud has the new layout"; doneStep(labels);
        work.state = "done"; work.title = `${n === 1 ? "1 charm" : n + " charms"} moved by hand on ${name}`;
        work.note = `Saved on this computer: ${n === 1 ? "the charm stays" : "the charms stay"} where ${n === 1 ? "it was" : "they were"} put. The cloud gets the new layout as soon as it answers, and the sheet's files and QR label are made then.`;
        paint(); if (!bg) endFlow(work); bgEnd(true);
        await restAfter();
        return true;
      }
      patched = true;
      put.state = "ok"; put.detail = overwroteWords(ans && ans.overwrote, sh);
      mcAnswered(sh, ans, who);
      tryDo(() => window.SheetEvents && SheetEvents.adjusted && SheetEvents.adjusted(sh, ids, who));
      tryDo(() => log(sh, `${n} charm(s) moved by hand by ${who} (Manual Control); the sheet was checked and written again`));
      // 4 · the file job: the sheet written again as it stands, its QR label, its green line (kept in the outbox until done; a failure is tried again by itself)
      const filesOk = await mcFiles(sh, { files, labels, paint, jobK: P.jobK });
      const ok = !!(sh.verification && sh.verification.ok) && filesOk;
      agent({ metal: sh.metal, run: sh.runId }, "nest", `${sheetName(sh)}: ${n === 1 ? "1 charm" : n + " charms"} moved by hand by ${who} (Manual Control), pinned where they were put; the sheet was written again${sh.verification && sh.verification.ok ? " and its check passed" : sh.verification ? "; its check flagged it, see its report" : ""}`);
      work.state = "done"; work.title = `${n === 1 ? "1 charm" : n + " charms"} moved by hand on ${name}`;
      const clashN = tryDo(() => mcSheetClash(sh).length) || 0;   // (MCFREE)
      work.note = (put.detail ? put.detail + " " : "") + (clashN ? `Saved where ${n === 1 ? "it was" : "they were"} put, but ${clashN} charms overlap: the sheet stays flagged, and goes to no set or laser, until they are moved clear in Manual Control. ` : "") +
        (!filesOk ? `Saved: ${n === 1 ? "the charm stays" : "the charms stay"} where ${n === 1 ? "it was" : "they were"} put; the sheet's files are being made again in the background (${files.detail || "a step did not finish"}).` :
        (ok ? "Checked and saved: " : "Saved: ") + `the sheet's files and QR label were made again, and ${n === 1 ? "the charm stays" : "the charms stay"} where ${n === 1 ? "it was" : "they were"} put. ` + (sh.metal && window.CharmNestRose && CharmNestRose.owesLine && CharmNestRose.owesLine(sh) ? "Its green line is drawn by Cut Sheet, as before." : ""));
      paint(); if (!bg) endFlow(work);
      bgEnd(true);
      if (MC.on && MC.sh === sh) mcDraftSave();   // (MCINSTANT: saved: no longer only on this computer)
      if (window.RunCtl) tryDo(() => RunCtl.poke());
      await restAfter();
      if (ui()) open(sh.sheetId, { keepWork: true, keepSet: false, glow: ids.map(id => (sh.charms.find(c => c.id === id) || {}).poolId).filter(Boolean) });
      return true;
    } catch (e) {
      console.warn("sheet window: manual save", e);
      for (const st of work.steps) doneStep(st);
      const refused = !!(e && e.refused);
      if (patched && !refused) {
        // (the layout is saved: only a step after it stopped; the file job tries again by itself)
        work.state = "done"; work.title = `${n === 1 ? "1 charm" : n + " charms"} moved by hand on ${name}`; work.note = `Saved where ${n === 1 ? "it was" : "they were"} put; the sheet's files are being made again in the background (${esc(String(e.message || e))}).`;
        paint(); if (!bg) endFlow(work); bgEnd(true); await restAfter(); return true;
      }
      if (P && P.jobK) tryDo(() => window.CharmNestStore.settle(P.jobK, { ok: true, answer: { dropped: true } }));   // (its file job goes with it: nothing to make)
      const back = undo.length ? " The charms went back where they were; your moves are kept on this computer: turn Manual Control on again to try them again." : " Nothing on the sheet was changed.";
      if (undo.length) putBack(); else { delete sh._manualHold; if (sh._manualAsked) { delete sh._manualAsked; tryDo(() => startNest(sh)); } letGo([sh]); }
      if (!refused || !(e.data && e.data.refused === "held")) giveBack(sh.sheetId);
      work.state = "failed"; work.title = `The charms moved by hand on ${name} were not saved`; work.note = esc(String(e.message || e).replace(/^./, ch => ch.toUpperCase()).replace(/\.$/, "")) + "." + esc(back);
      paint(); if (!bg) endFlow(work);
      bgEnd(false, String(e.message || e) + "." + back);
      await restAfter();
      if (ui() && !undo.length) open2(sh.sheetId);
      return false;
    }
  }
  // the switch follows the sheet it shows (a nest that starts or ends, a set approved, another screen's claim)
  setInterval(() => { if (W.dlg && W.dlg.open && !MC.claiming) tryDo(mcButton); }, 1500);
  // a tab closed with Manual Control on: its claim is given back if the page can still say so (else it lapses in 90 s)
  addEventListener("pagehide", () => { if (MC.on && MC.id) tryDo(() => mcRelease(MC.id)); });

  function charmFor(sh, piece) {
    if (piece && typeof piece === "object") return piece.bits ? piece : charmFor(sh, piece.id || piece.poolId);
    const k = String(piece || ""); if (!k) return null;
    const all = [sh].concat(allSheets().filter(p => p !== sh));
    for (const p of all) { const c = (p.charms || []).find(z => z.id === k || z.poolId === k); if (c) return c; }
    return null;
  }
  window.CNManual = {
    isOn: sheet => !!MC.on && !MC.wait && !!MC.sh && (sheet === MC.sh || sheet === MC.id || (!!sheet && sheet.sheetId != null && sheet.sheetId === MC.id)),
    available(sheet) {
      const sh = typeof sheet === "string" ? allSheets().find(p => p.sheetId === sheet) || null : sheet || null;
      const why = mcBlock(sh, null, { api: true, saving: !!(MC.on && MC.sh === sh) });
      return { ok: !why, reason: why };
    },
    fits(sheet, piece, pose, opts = {}) {
      const sh = typeof sheet === "string" ? allSheets().find(p => p.sheetId === sheet) || null : sheet || null;
      if (!sh || !Array.isArray(sh.placements)) return { ok: false, why: "blocked", reason: "That sheet is not held in this sorter." };
      const why = mcBlock(sh, null, { api: true, saving: !!(MC.on && MC.sh === sh) }); if (why) return { ok: false, why: "blocked", reason: why };
      const c = charmFor(sh, piece); if (!c) return { ok: false, why: "drawing", reason: "That charm is not in this sorter." };
      const lock = mcLocked(sh, c); if (lock) return { ok: false, why: c.bits ? "blocked" : "drawing", reason: lock };
      if (!pose || !Number.isFinite(+pose.cxPt) || !Number.isFinite(+pose.cyPt)) return { ok: false, why: "pose", reason: "No position was given." };
      if (pose.size != null && !(+pose.size >= MC_MIN && +pose.size <= MC_MAX)) return { ok: false, why: "size", reason: "A charm can be sized from 80% to 120% of its design size." };
      if (pose.size != null && Math.abs(+pose.size - 1) > 1e-9 && frozenWhy(c)) return { ok: false, why: "size", reason: frozenWhy(c) };   // (CUSTOMPOOL)
      const r = mcCheck(mcGrid(sh, c.id, MC.on && MC.sh === sh ? MC.edits : null), c, { cxPt: +pose.cxPt, cyPt: +pose.cyPt, angle: +pose.angle || 0, size: pose.size == null ? mcPlacedSize(c, sh.placements.find(p => p.id === c.id)) : +pose.size }, +opts.snapPt || 0, true);
      return Object.assign({ ok: r.ok, why: r.why, reason: r.reason }, r.ok && r.pose ? { pose: r.pose } : {});
    },
    /* INPLACE (Paul, 20 Oct 2026: a replaced charm goes into the spot the old one left, "if the new updated charm does not fit into the spot of the previously removed charm/charms then leave that
       particular spot empty"). The same check as fits (mcCheck: the nest's collision grid with the shop's clearance, the sheet's inset and any metal cut away, every other charm stamped from its real
       outline where it stands, then the independent verifier), on a sheet of ANY metal (Manual Control itself is for 10K and 14K only; the check is the nest's): only a sheet cut, recalled or in a
       committed set, or one a person holds in Manual Control, says no. opts.snapPt: the nearest legal spot within that many points (a nudge inside the vacated room; the others never move).
       → { ok, why, reason, pose?, wPt?, hPt?, scale? } (pose: the tested pose snapped to its grid cell; wPt/hPt/scale: the placement fields the nest writes for it) */
    fitsSpot(sheet, piece, pose, opts = {}) {
      const sh = typeof sheet === "string" ? allSheets().find(p => p.sheetId === sheet) || null : sheet || null;
      if (!sh || !Array.isArray(sh.placements)) return { ok: false, why: "blocked", reason: "That sheet is not held in this sorter." };
      // (opts.replace: a replaced charm's new piece (INPLACE, Paul 20 Oct 2026: "Unless a sheet has been marked as fully completed and laser cut then that charm needs to come off that particular
      //  sheet and be re-added to the same sheet if it fits"): a sheet in a set sent to the station or sealed for the laser still changes; only a sheet CUT says no, window.replaceCutWhy)
      const cutWhy = typeof window.replaceCutWhy === "function" ? window.replaceCutWhy(sh) : "";
      if (opts.replace ? (+sh.laserDoneAt > 0 || sh.roseCutAt || sh.recalled || cutWhy) : (+sh.laserDoneAt > 0 || sh.roseCutAt || sh.recalled || sentToStation(sh) || mcApproved(sh))) return { ok: false, why: "blocked", reason: "That sheet's layout can no longer change." };
      if (sh._manualHold || (MC.on && MC.sh === sh)) return { ok: false, why: "blocked", reason: "A person is moving this sheet's charms by hand." };
      const Sv = SV(); if (!Sv || !Sv.makeSheetGrid || !Sv.prepareVariant || !Sv.verify) return { ok: false, why: "blocked", reason: "The layout check is not loaded in this page." };
      const c = charmFor(sh, piece); if (!c) return { ok: false, why: "drawing", reason: "That charm is not in this sorter." };
      const lock = mcLocked(sh, c); if (lock) return { ok: false, why: c.bits ? "blocked" : "drawing", reason: lock };
      if (!pose || !Number.isFinite(+pose.cxPt) || !Number.isFinite(+pose.cyPt)) return { ok: false, why: "pose", reason: "No position was given." };
      // (INPLACE SHRINK, Paul 9 Nov 2026: "if need be, it can be shrunk by up to 10% just to fill it": opts.size, 0.90 to 1, the uniform size the new piece is tried at in its old spot; never for a
      //  custom design sent at its exact size (CUSTOMPOOL), never more than 10 %)
      const want = opts.size == null ? null : +opts.size;
      if (want != null && !(want >= 0.9 - 1e-9 && want <= 1 + 1e-9)) return { ok: false, why: "size", reason: "A replaced piece is shrunk by at most 10%." };
      if (want != null && Math.abs(want - 1) > 1e-9 && (c.frozen || frozenWhy(c))) return { ok: false, why: "size", reason: frozenWhy(c) || "A custom design keeps its exact size." };
      let r; try { r = mcCheck(mcGrid(sh, c.id, null), c, { cxPt: +pose.cxPt, cyPt: +pose.cyPt, angle: +pose.angle || 0, size: want != null ? want : sizeOf(c) }, +opts.snapPt || 0, true); }
      catch (e) { return { ok: false, why: "verify", reason: "The layout check could not be made here (" + e.message + ")." }; }
      if (!r.ok || !r.pose) return { ok: false, why: r.why, reason: r.reason };
      return { ok: true, why: "", reason: "", pose: r.pose, wPt: r.v ? r.v.solid.w / 2 : +c.widthPt || 0, hPt: r.v ? r.v.solid.h / 2 : +c.heightPt || 0, scale: scaleOf(r.pose.size || 1), size: r.pose.size || 1 };
    },
    /* IPL2 (Paul, 9 Nov 2026: "the new charm should first be attempted to be put on the sheet where it came from because otherwise there's a hole in that sheet"). When a replaced charm's new
       piece does not fit its old spot, ANYWHERE free on the same sheet, with every other charm where it stands: the hole it left and all other free space, at each of `opts.angles` (default the
       quarter turns), at its real size (never scaled). The same check as fitsSpot (the nest's collision grid with every other charm stamped from its outline, the sheet's inset, metal cut away and
       a saved protected contour, then the independent verifier); the legal spot NEAREST to `near` (the old spot's centre) wins. → as fitsSpot, plus, when there is no room,
       room: { wPt, hPt } (the largest free rectangle of the sheet, for the words) */
    freeSpot(sheet, piece, near, opts = {}) {
      const sh = typeof sheet === "string" ? allSheets().find(p => p.sheetId === sheet) || null : sheet || null;
      if (!sh || !Array.isArray(sh.placements)) return { ok: false, why: "blocked", reason: "That sheet is not held in this sorter." };
      if (+sh.laserDoneAt > 0 || sh.roseCutAt || sh.recalled || (typeof window.replaceCutWhy === "function" && window.replaceCutWhy(sh))) return { ok: false, why: "blocked", reason: "That sheet's layout can no longer change." };
      if (sh._manualHold || (MC.on && MC.sh === sh)) return { ok: false, why: "blocked", reason: "A person is moving this sheet's charms by hand." };
      const Sv = SV(); if (!Sv || !Sv.makeSheetGrid || !Sv.prepareVariant || !Sv.verify) return { ok: false, why: "blocked", reason: "The layout check is not loaded in this page." };
      const c = charmFor(sh, piece); if (!c) return { ok: false, why: "drawing", reason: "That charm is not in this sorter." };
      const lock = mcLocked(sh, c); if (lock) return { ok: false, why: c.bits ? "blocked" : "drawing", reason: lock };
      let G; try { G = mcGrid(sh, c.id, null); } catch (e) { return { ok: false, why: "verify", reason: "The layout check could not be made here (" + e.message + ")." }; }
      const g = G.grid, size = sizeOf(c), W = g.W, H = g.H;
      if (!g.sat) g.buildSAT();   // (a box with too few free cells is passed over at once)
      const vs = [], nx = near && Number.isFinite(+near.cxPt) ? +near.cxPt : W / 4, ny = near && Number.isFinite(+near.cyPt) ? +near.cyPt : H / 4;   // (no old spot: from the sheet's top left)
      for (const a of (Array.isArray(opts.angles) && opts.angles.length ? opts.angles : [0, 90, 180, 270])) {
        const angle = normDeg(a); if (vs.some(x => x.angle === angle)) continue;
        const v = tryDo(() => mcVariant(c, angle, size, G.clearancePt)); if (!v) continue;
        vs.push({ angle, v, ax: Math.round(nx * 2 - v.solid.cx), ay: Math.round(ny * 2 - v.solid.cy) });
      }
      if (!vs.length) return { ok: false, why: "drawing", reason: "This charm's outline could not be measured." };
      const bad = new Set();
      const fitsAt = (o, x, y) => {
        const pm = o.v.fine.pm; if (x < 0 || y < 0 || x + pm.w > W || y + pm.h > H) return false;
        if (pm.w * pm.h - g.boxSum(x, y, x + pm.w, y + pm.h) < pm.cells) return false;
        return !bad.has(o.angle + ":" + x + ":" + y) && g.fits(pm, x, y);
      };
      // rings outward from the old spot (each angle from its own centre): the nearest legal spot of all angles
      const nearest = () => {
        let best = null; const R = Math.max(W, H);
        for (let r = 0; r <= R; r++) {
          if (best && r * r > best.d) break;
          for (const o of vs) for (let dy = -r; dy <= r; dy++) {
            const edge = Math.abs(dy) === r, step = edge ? 1 : 2 * r;
            for (let dx = -r; dx <= r; dx += step || 1) {
              const d = dx * dx + dy * dy; if (best && d >= best.d) continue;
              if (fitsAt(o, o.ax + dx, o.ay + dy)) best = { o, x: o.ax + dx, y: o.ay + dy, d };
            }
          }
        }
        return best;
      };
      // (the grid holds each charm's mask with the shop's allowance: a spot hard against a neighbour can pass it and fail the verifier's pixels; the next nearest is asked, a few hundred at most)
      const t0 = Date.now();
      for (let k = 0; k < 400 && Date.now() - t0 < 4000; k++) {
        const b = nearest(); if (!b) break;
        const at = { cxPt: (b.x + b.o.v.solid.cx) / 2, cyPt: (b.y + b.o.v.solid.cy) / 2, angle: b.o.angle, size };
        if (mcVerify(G, c, at).ok) return { ok: true, why: "", reason: "", pose: at, wPt: b.o.v.solid.w / 2, hPt: b.o.v.solid.h / 2, scale: scaleOf(size), movedPt: Math.sqrt(b.d) / 2 };
        bad.add(b.o.angle + ":" + b.x + ":" + b.y);   // (the half-point grid said yes, the pixels no: the next nearest)
      }
      // no room: the largest free rectangle of the sheet, for the words ("largest free area 14×10 mm")
      let room = { wPt: 0, hPt: 0 };
      tryDo(() => { const t = new Sv.Grid(W, H); for (let y = 0; y < H; y++) for (let x = 0; x < W; x++) t.free[y * W + x] = g.get(x, y) ? 0 : 1; const p = t.largestPocket(); room = { wPt: p.w / 2, hPt: p.h / 2 }; });
      return { ok: false, why: "room", reason: "No room on the sheet for it.", room };
    },
    /* INPLACE: a sheet whose replaced piece came off written as it now stands, the way Manual Control's save writes a sheet (mcSave: a released sheet kept in its set while it is written, its QR
       label made again for the orders now on it), but with no nest at all: the page's writeAsPlaced (every charm where it is, no search). → Promise<boolean> */
    async writeInPlace(sheet) {
      const sh = typeof sheet === "string" ? allSheets().find(p => p.sheetId === sheet) || null : sheet || null;
      if (!sh || typeof window.writeAsPlaced !== "function") return false;
      holdRelease([sh]);
      let ok = false;
      try { ok = !!(await window.writeAsPlaced(sh)); } catch (e) { console.warn("sheet window: in-place write", e); ok = false; }
      if (ok) await remakeLabels([sh], stepOf(""), () => {});
      letGo([sh]);
      tryDo(() => { if (W.dlg && W.dlg.open && W.id === sh.sheetId) open(sh.sheetId, { keepWork: true, keepSet: true }); });
      return ok;
    },
    onToggle(fn) { if (typeof fn !== "function") return () => {}; MC.subs.add(fn); return () => MC.subs.delete(fn); },
    cancelDrag() { if (!MC.drag) return false; const had = mcCancel(); tryDo(paintFx); return had; },
    /* (MCFREE, Paul 20 Oct 2026) conflicts(sheet, { placed }) -> { n, ids, reasons }: the charms of a 10K / 14K sheet placed (by hand) where they overlap another charm or run past the
       sheet's margin, by Manual Control's own check; while Manual Control is on for it, as they stand in the window. The sheet's card, the Sets gate (validateRelease,
       cannotJoin) and the sheet window read it: a sheet with any never joins a set or goes to the laser. handleAt(clientX, clientY) -> "turn" | "size" | null: a press there
       takes one of the tool's handles (the sheet hop leaves it alone). */
    conflicts(sheet, o = {}) {
      const sh = typeof sheet === "string" ? allSheets().find(p => p.sheetId === sheet) || null : sheet || null;
      // (o.placed: as its placements stand, never the window's moves not saved yet: what a write of the sheet writes, as the nest's finish asks)
      const live = !o.placed && MC.on && MC.sh === sh;
      const ids = (o.placed ? tryDo(() => (sh && (sh.charms || []).some(c => c && c.manual) ? mcSheetClash(sh) : [])) : tryDo(() => sheetClashes(sh))) || [], why = live ? MC.badWhy : (MCC.get(sh) || {}).why || new Map();
      return { n: ids.length, ids: ids.slice(), reasons: ids.map(id => why.get(id) || "") };
    },
    handleAt(x, y) { return tryDo(() => mcHandleAt({ clientX: +x, clientY: +y })) || null; },
    fromRecord(rc) {
      const m = rc && rc.manual; if (!m || typeof m !== "object") return null;
      const size = +m.size;
      // (INPLACE SHRINK: fit "inplace" says the size is the one a replaced piece was shrunk to, to go back into its old spot, not one a person gave it)
      return Object.assign({ by: String(m.by || "").slice(0, 80), at: +m.at || 0 }, size >= MC_MIN && size <= MC_MAX && size !== 1 ? { size } : {}, m.fit === "inplace" ? { fit: "inplace" } : {});
    },
    // (for the tests: the window's state, a point of the sheet on the screen, and where the tool's handles are on the screen)
    _MC: MC,
    _STAND: STAND, _live: () => mcLive(), _adopt: id => mcAdopt(id),   // (MCLIBRARY: the tests read the sheet loaded from its record)
    _client(xPt, yPt) { const cv = W.el.fx, r = cv.getBoundingClientRect(), s = cv.width / r.width; return [r.left + plateX(xPt) / s, r.top + (OY() + yPt * W.k) / s]; },
    // (MCFREE: the handles where they are drawn and taken, kept inside what can be seen of the stage; raw: where they would fall; vis: the stage's visible box; plate: the plate's)
    _tool() { const t = mcTool(); if (!t) return null; const r = W.el.fx.getBoundingClientRect(); return { centre: t.centre, knob: t.knob, corners: t.corners, raw: t.raw, vis: t.vis, plate: { left: r.left, top: r.top, right: r.right, bottom: r.bottom } }; }
  };

  /* ── one order on its sheet, for the order view (OrderWin; Paul, 28 Sep: "the order window and the sheet view become
     one"; plans/design/order-view-spec.md §4): the sheet drawn as this window draws it, with its rulers, the order's
     pieces warm in a firm gold line under a slow gold ring and the rest stepped back; from behind (Back), mirrored as the
     laser sees it, with the order's back engraving readable on its charm. What it knows of each piece (where it lies,
     its copy, its back engraving) comes back for the view's own panel as soon as the record is read (onInfo); the
     designs are the ones this window reads (sourceGeom, shared and cached), the order's own first, each drawn as it
     comes (onProgress). A page this sorter holds that is not saved yet is drawn from the page. ── */
  const orderRecs = new Map();   // sheet id → { at, p }: a record read in the last minute is not read again
  /* LOCAL (Paul, 28 Oct 2026): the record is this computer's copy when it holds one (charm-nest-store.js), drawn at once and asked after behind it by revision (getSheet ifRev:
     one small read); read and kept otherwise. fresh (refreshRecord, and that asking after): the cloud is asked now, by revision when a copy is held. */
  /* SHEETFRESH (Paul, 27 Nov 2026: "it can not take more than 30s at worst case scenario to visually update the system everywhere"): the Sheet tab kept a sheet's record for a minute whatever happened
     to it (recFor), and read it again only when the pieces' own read said the order's pieces moved (sheetFollow): a new drawing of a charm, a hand move or a new picture made on another computer stayed
     until the window was opened again. The changes feed names the sheet when it is written: an open order window reads it again now and draws it (OrderWin.remade: one read by revision), a closed one
     lets the kept record go (the next look reads it). Subscribed the first time the tab reads a record; nothing is asked while the feed names none of its sheets. */
  let orderFeed = null;
  function orderFollow() {
    if (orderFeed || !window.CNSync || typeof window.CNSync.follow !== "function") return;
    orderFeed = window.CNSync.follow({ name: "order-sheet", kinds: "s", wild: "", active: () => true, wants: k => !slOn("orderwin") && orderRecs.has(String(k).slice(2)),   // (SHEETLIVE: with the switch on the one copy reads and tells, recLive)
      read: (why, keys, at, names) => {
        if (why === "reset" || why === "lost") { orderRecs.clear(); return; }
        const ids = [...new Set((names && names.length ? names : keys || []).map(k => String(k).slice(2)).filter(x => x && x !== "*" && orderRecs.has(x)))];
        if (!ids.length) return;
        if (window.OrderWin && typeof OrderWin.isOpen === "function" && OrderWin.isOpen() && typeof OrderWin.remade === "function") tryDo(() => OrderWin.remade(ids));
        else for (const x of ids) orderRecs.delete(x);
      } });
    document.addEventListener("visibilitychange", () => { if (!document.hidden && orderFeed) orderFeed.resume(); });   // (named while the tab was hidden: read once it is shown)
  }
  /* SHEETLIVE (Paul, 27 Nov 2026: "the sheets ... showing wrong old information, not updating"): with the order window's switch on (window.CN_SHEETLIVE.orderwin), the Sheet tab keeps no record of its own and
     no minute: it draws the page's ONE copy of the sheet (charm-nest-sheet-live.js), watched while the order window is open (orderLetGo when it closes), read by revision whenever the feed names the
     sheet, its set or its orders; a change is drawn at once (OrderWin.remade). A record the one copy holds is drawn at once and asked after behind it by revision, as the held copy was. */
  const OW_SL = new Map();   // sheet id → unwatch (the sheets the Sheet tab shows, watched in the one copy)
  let owSub = null;
  function recLive(L, id, o) {
    const owOpen = !!tryDo(() => window.OrderWin && typeof OrderWin.isOpen === "function" && OrderWin.isOpen());
    if (!OW_SL.has(id) && owOpen) OW_SL.set(id, L.watch(id, "orderwin", { full: true, orders: true }));   // (watched while the order window is open; another view that draws a sheet (the run history, the set picker) keeps its minute, below)
    const watching = OW_SL.has(id);
    if (!owSub) owSub = L.subscribe("*", ev => { if (!ev || !OW_SL.has(ev.id) || ev.why === "order" || ev.why === "set" || !slOn("orderwin")) return; const e = orderRecs.get(ev.id); if (e && e.rec === ev.rec) return; if (window.OrderWin && typeof OrderWin.isOpen === "function" && OrderWin.isOpen() && typeof OrderWin.remade === "function") tryDo(() => OrderWin.remade([ev.id])); else orderRecs.delete(ev.id); });
    const fresh = !!(o && o.fresh), held = L.full(id), hit = orderRecs.get(id);
    if (!fresh && hit && held && hit.rec === held && (watching || Date.now() - hit.at < 60000)) return hit.p;   // (the one copy has not moved since this record was drawn: watched, it is the cloud's; else asked again after a minute, as before)
    const entry = { at: Date.now(), p: null, rec: null };
    const took = rec => { const got = L.full(id) || rec; tryDo(() => window.CNSheetBusy && CNSheetBusy.see(got, id)); entry.rec = got; entry.at = Date.now(); return got; };
    const newer = !!held && !!hit && hit.rec !== held;   // (the one copy read a newer record since this one was drawn: drawn now, nothing more asked)
    const p = held && (!fresh || newer) ? Promise.resolve(took(held)) : L.read(id, held ? {} : { whole: true }).then(rec => { if (!rec) throw new Error("This sheet is no longer in the Library."); return took(rec); });
    if (held && !fresh && !newer && (!hit || !watching) && !(o && o.quiet)) entry.behind = L.read(id).then(rec => (rec ? L.full(id) || rec : null), () => null);   // (NEWPLATE: what was asked behind it, for the plate drawn from the copy, once)
    p.catch(() => { if (orderRecs.get(id) && orderRecs.get(id).p === p) orderRecs.delete(id); });
    entry.p = p; orderRecs.set(id, entry); if (orderRecs.size > 12) orderRecs.delete(orderRecs.keys().next().value);
    return p;
  }
  /** SHEETLIVE: the order window closed: the sheets its Sheet tab showed are watched no more. */
  function orderLetGo() { for (const [id, off] of OW_SL) { tryDo(off); orderRecs.delete(id); } OW_SL.clear(); }   // (and forgets the records it drew of them: the next opening asks after each by revision)
  function recFor(id, o) {
    tryDo(orderFollow);   // (SHEETFRESH: the Sheet tab's kept records follow the feed)
    { const L = slOn("orderwin"); if (L) return recLive(L, id, o); }   // (SHEETLIVE: the one copy, no minute kept)
    const fresh = !!(o && o.fresh), hit = orderRecs.get(id); if (!fresh && hit && Date.now() - hit.at < 60000) return hit.p;
    // Viewing a sheet is a short read, not the five-minute file-writing operation that getSheet otherwise inherits.
    // A rejected read is evicted, so reopening (or Try again) really does ask again.
    const entry = { at: Date.now(), p: null, rec: null }, St = window.CharmNestStore;
    const p = (async () => {
      const held = St && St.holds("sheetFull", id) ? St.get("sheetFull", id) || await St.load("sheetFull", id) : null, rev = held ? St.rev("sheetFull", id) : "";
      if (held && !fresh) { entry.rec = held; entry.behind = new Promise(res => setTimeout(() => { recFor(id, { fresh: true }).then(res, () => res(null)); }, 0)); return held; }   // (NEWPLATE: what was asked behind it, for the plate drawn from the copy)
      const r = await api("charmNestLibrary", { op: "getSheet", id, ...(held && rev ? { ifRev: rev } : {}) }, { quiet: true, timeoutMs: 12000 });
      if (r && r.unchanged && held) { entry.rec = held; entry.at = Date.now(); return held; }
      if (!r || !r.sheet) { if (St && r && r.sheet === null) St.drop("sheetFull", id); throw new Error("This sheet is no longer in the Library."); }
      // (NEWERWINS, 27 Nov 2026: a newer copy held here (the sheet window's read, landed first) is the one the plate draws, never the answer read before it)
      const got = St && typeof St.older === "function" && St.older("sheetFull", id, r.sheet, r.rev || "") && St.get("sheetFull", id) || r.sheet;
      if (St && got === r.sheet) St.put("sheetFull", id, r.sheet, r.rev || "");
      tryDo(() => window.CNSheetBusy && CNSheetBusy.see(got, id));   // (SHEETBUSY: the order window's sheet chips say when the cloud is changing it)
      entry.rec = got; entry.at = Date.now(); return got;
    })();
    p.catch(() => { if (orderRecs.get(id) && orderRecs.get(id).p === p) orderRecs.delete(id); });
    entry.p = p; orderRecs.set(id, entry); if (orderRecs.size > 12) orderRecs.delete(orderRecs.keys().next().value);
    return p;
  }
  /* NEWPLATE (Paul, 23 Nov 2026, order 4238823369: made again as LEMON_7271 and placed at 12:35, and at 2:07 the order window's Sheet tab still drew and named the KIWI FRUIT the sheet held before): the tab drew this
     computer's older copy (its local record, or the sheet as the page had brought it back after a reload, not read again yet), asked the cloud behind it, and drew nothing when the answer was newer. drawnSig: what a
     plate draws of a record (each piece's design, where it lies); newerThan: the record says a later layout than the copy a computer that FOLLOWS the run holds (one it has no change of its own waiting on). */
  const drawnSig = r => !r ? "" : JSON.stringify([(r.charms || []).map(c => [c && c.id, c && c.poolId, String((c && c.sku) || "").toUpperCase(), (c && c.hash) || ""]), (r.placements || []).map(q => q && [q.id, Math.round(+q.cxPt * 100), Math.round(+q.cyPt * 100), Math.round((+q.angle || 0) * 100)])]);
  const newerThan = (rec, pg) => !!rec && !!pg && pg.followed === true && !pg.dirty && !pg.saveOwed && pg.layoutRev != null && (+rec.layoutRev || 0) > (+pg.layoutRev || 0) && !["nesting", "finishing", "queued"].includes(pg.status);
  /** The order window's Sheet tab keeps a sheet's record for a minute (recFor): read it again now, and say whether the pieces or orders it lists, its set or its cut mark are not what the kept
      copy said (a Hold, a take-off, a piece put on it, a sheet deleted: on any computer). A sheet no longer there is a change. */
  async function refreshRecord(id) {
    const kept = orderRecs.get(id), was = kept && kept.rec;
    orderRecs.delete(id);
    // (SHEETLIVE: the one copy already holds a newer record than the one drawn (it read it, and told the window): that one, with no read)
    const L = slOn("orderwin"), newer = !!L && !!L.full(id) && L.full(id) !== was;
    let rec = null; try { rec = await recFor(id, newer ? { quiet: true } : { fresh: true }); } catch (_) { rec = null; }
    // (WRONGCHARM2, Paul 20 Oct 2026: and the design of each piece: a piece made again from another charm keeps its pool id. Both are whole records read by getSheet here, so their charms compare)
    const designSig = r => JSON.stringify(((r && r.charms) || []).map(c => String((c && c.poolId) || "") + ":" + String((c && c.sku) || "").toUpperCase()).sort());
    return !rec ? !!was : !was || memberSig(rec) !== memberSig(was) || designSig(rec) !== designSig(was);
  }
  /** The pieces of one order the kept record of a sheet lists (what the order window's plate drew), as one string; null when no record is kept for it yet. */
  function heldOf(id, rid) {
    const hit = orderRecs.get(id), rec = hit && hit.rec; if (!rec) return null;
    return piecesOf(rec).filter(x => x.rid === String(rid)).map(x => x.poolId || x.id).sort().join(",");
  }
  const recOfPage = pg => ({ id: pg.sheetId || null, metal: pg.metal, sheetIndex: pg.sheetIndex || pg.page || 1, ...(pg.page ? { page: pg.page } : {}), ...(pg.draft !== undefined ? { draft: !!pg.draft } : {}), ...(pg.setId !== undefined ? { setId: pg.setId || null } : {}), placements: pg.placements || [], poolIds: (pg.charms || []).map(c => c.poolId).filter(Boolean), dirty: false,
    charms: (pg.charms || []).map(c => ({ id: c.id, name: c.name || "", poolId: c.poolId || null, order: c.order != null ? String(c.order) : "", sku: (c.orderInfo && c.orderInfo.sku) || "", ...(c.oneBody != null && c.hash ? { hash: c.hash } : {}), ...(inPlaceFitOf(c) ? { inPlaceFit: inPlaceFitOf(c) } : {}),   // (INPLACE SHRINK: the size it is cut at, for the window's facts)
      // (an earring pair's piece keeps its ear on the record this page makes of its own sheet, as the saved descriptor does)
      ...(c.side === "L" || c.side === "R" ? { side: c.side, mirror: c.mirror === true, ...(c.bodyIndex != null ? { bodyIndex: c.bodyIndex } : {}), ...(c.groupKey ? { groupKey: c.groupKey } : {}), ...(c.groupSize ? { groupSize: c.groupSize } : {}) } : {}) })) });
  /* DETAILPIECE (Paul, 17 Nov 2026: "what I see in the previews is not what opens when I open the detailed view of the sheet ... parts missing"). A piece made from a FILE (a design sent to a sheet from the Designs window, a file
     dropped on an order) is drawn from the charm that file reads to. The record's hash for the piece is not always the file's: the RIGHT ear of a pair made from one file is the mirror image (its hash is the mirrored
     drawing's: 307a462f where the file reads fda3df9b), and a piece cut with an edit of the Charm Editor carries `~ae…` after the drawing's hash. The old pick found no charm for either and left the piece with no drawing
     (an outline only: its seams, its engraving, its parts gone from the detailed view while its stored picture has them all). Now: the charm with that very hash, else the charm of the same drawing (the hash without the edit's
     tag), else the file's charm at the piece's index (or its only charm), turned over when the record says the piece is mirrored; and the piece's own artwork edit is laid over it. */
  const hashCore = h => String(h == null ? "" : h).replace(/~ae[0-9a-z]+$/, "");
  /* MULTIDRAW (Paul, 28 Nov 2026, GF Draft 2, custom order 4253009906: one file drawing 8 charms, two snow globes, teacups and teapots, its 8 pieces nested each as its own charm, and this window
     drew all 8 as the snow globe, over each other and their neighbours, while the cloud's picture of the sheet had them right; a 12-charm "Donut1" file drew 12 copies of its first donut). The
     cloud put the pieces on the sheet as charm 0 of the file (charm-nest-place.js charmOfRow, index 0) with the hash ITS drawing gives each charm, which a page never draws, so no hash matched
     and every piece fell to charm 0. A piece of a custom file of several charms is now the charm it is (customIndex): its record's, else its pool row's (held here, in the one copy's answer,
     else asked once for the pieces of that file on the sheet that name none: one poolGet), cut by the page's piece maker exactly as the cloud cuts and writes it (Pool.ensureBase, its file read
     as the card read it: charm-nest-pool-make.js customBodies; the Right ear of a charm drawn twice turned over there). Without one: the hash as before, else the one charm of its own size,
     else the index (CharmNestPoolPieces.pickCharm). A file of one charm, a master's piece and a file dropped by hand are drawn exactly as before. */
  const ROWASK = new Map();   // "sheet|file|pool ids" → the rows of a file's custom pieces that name no charm, asked once
  function rowsAsk(rec, x, need) {
    const PP = window.CharmNestPoolPieces, id = rec && rec.id;
    const ids = [...new Set(((rec && rec.charms) || []).filter(c => c && c.custom === true && c.poolId && c.sourceId === x.sourceId && PP.customIndexOf(c) == null).map(c => String(c.poolId)))].filter(need).sort();
    if (!id || !ids.length) return Promise.resolve({});
    const k = id + "|" + x.sourceId + "|" + ids.join(","); if (ROWASK.has(k)) return ROWASK.get(k);
    const p = (async () => { const out = {}; for (let i = 0; i < ids.length; i += 300) Object.assign(out, ((await api("charmNestLibrary", { op: "poolGet", poolIds: ids.slice(i, i + 300) }, { quiet: true, timeoutMs: 12000 })) || {}).pools || {}); return out; })()
      .catch(e => { ROWASK.delete(k); console.warn("sheet window: the rows of a custom file's pieces", (e && e.message) || e); return {}; });
    ROWASK.set(k, p); if (ROWASK.size > 40) ROWASK.delete(ROWASK.keys().next().value);
    return p;
  }
  /** The charm of its file a custom piece is: its record's, else its row's as this page holds it (B.pool, the order's rows, the one copy's answer); a row is asked only when no charm of the file
      has the piece's own hash (a record a page wrote is drawn from its hash as before, with no read). null: nothing says. */
  async function customIndexFor(x, rec, cs) {
    const PP = window.CharmNestPoolPieces; if (!PP || typeof PP.customIndexOf !== "function") return null;
    const L = window.CNSheetLive, kept = id => { try { const m = rec && rec.id && L && typeof L.pools === "function" ? L.pools(rec.id) : null; return (m && m[id]) || null; } catch (_) { return null; } };
    const known = id => PP.customIndexOf(poolRowOf(id, x.rid), kept(id));
    const v = PP.customIndexOf(x); if (v != null) return v;
    const w = known(x.poolId); if (w != null) return w;
    const want = hashCore(x.hash); if (want && (cs || []).some(c => c && hashCore(c.hash) === want)) return null;
    return PP.customIndexOf((await rowsAsk(rec, x, id => known(id) == null))[x.poolId]);
  }
  async function customBaseOf(g, x, ci) {
    const f = g && g.file, Pl = window.Pool;
    if (!f || !(f.path || f.url) || !Pl || typeof Pl.masterCharm !== "function" || typeof Pl.ensureBase !== "function") return null;
    try {
      const src = await Pl.masterCharm({ sku: f.sku || "CUSTOM", aiPath: f.path || f.url, aiUrl: f.url || null }, null);
      const sided = (x.side === "L" || x.side === "R") && x.bodyIndex != null && Number.isInteger(+x.bodyIndex);
      const b = await Pl.ensureBase(src, sided ? { side: x.side, bodyIndex: +x.bodyIndex, mirror: x.mirror === true } : null, { customIndex: ci });
      return b && +b.customIndex === ci ? b : null;   // (a file the maker reads as one charm gives the file whole: not this piece)
    } catch (e) { console.warn("sheet window: a charm of a custom file", x.poolId, (e && e.message) || e); return null; }
  }
  async function fileCharm(g, x, rec) {
    const cs = (g && g.charms) || []; if (!cs.length) return null;
    const PP = window.CharmNestPoolPieces, pick = PP && typeof PP.pickCharm === "function" ? PP.pickCharm : null;
    let base = null, near = false;
    if (pick) {
      const ci = cs.length > 1 && x.ownFile && x.poolId ? await customIndexFor(x, rec, cs) : null;   // (MULTIDRAW)
      if (ci != null) base = await customBaseOf(g, x, ci);
      if (!base) { const pk = pick(cs, { customIndex: ci, hash: x.hash, index: x.index, widthPt: x.recW, heightPt: x.recH, custom: !!x.ownFile, poolId: x.poolId }); base = pk ? pk.charm : null; near = !!pk && pk.by !== "hash"; }
    } else {
      const want = hashCore(x.hash);
      base = (x.hash && cs.find(c => c.hash === x.hash)) || (want && cs.find(c => hashCore(c.hash) === want)) || null;
      if (!base) { base = cs[x.index] || (cs.length === 1 ? cs[0] : null); near = !!base; }
    }
    if (!base) return null;
    if (near && x.mirror === true && window.CharmNestPair && typeof CharmNestPair.pieceGeometry === "function") {
      try { const m = CharmNestPair.pieceGeometry(base, { side: x.side, bodyIndex: x.bodyIndex != null ? +x.bodyIndex : 0, mirror: true }); if (m) base = m; } catch (e) { console.warn("sheet window: a piece turned over", x.poolId, (e && e.message) || e); }
    }
    const c = Object.assign({}, base, { id: x.id, name: x.name });
    return /~ae[0-9a-z]+$/.test(String(x.hash || "")) ? await withOwnArt(c, x, x.poolId ? poolRowOf(x.poolId, x.rid) : null) : c;
  }
  async function attachGeom(x, g, rec) {
    if (g.pool) { const b = await pieceBase(g, x); if (!b) return; const c = Pool.cloneCharm(b, x.id); Object.assign(c, { name: x.name, order: x.rid || c.order, poolId: x.poolId, metal: rec.metal }); x.c = await withOwnArt(c, x); return; }   // (SHEETBACK: the piece's own artwork edit over the master)
    const c = await fileCharm(g, x, rec); if (c) x.c = c;   // (DETAILPIECE)
  }
  /* ── the back of a sheet: every charm's own engraving, where the laser burns it (Paul, 28 Sep: "make sure I can see
     all of the back engraving on all of the charms … a standard for all sheets") ──
     The words of the whole sheet, every order on it, come from the backs the record already carries (the one getSheet
     read) and, for a sheet this sorter holds, the page's own; a saved sheet whose record carries none is asked once for
     the whole sheet (backList, cached), never once per charm, and never from Etsy. Only a saved record the download
     composes is drawn (WINDOWENG: savedRecOf). CharmNestBacks.engraveOn undoes the back file's mirror and hoop-up turn, so
     the words sit on the charm exactly as they are cut — same place, same size, same mirroring. ── */
  const sheetBacks = new Map();   // sheet id → { at, p }: one read of a sheet's backs, kept for a minute
  function backsFor(id) {
    const hit = sheetBacks.get(id); if (hit && Date.now() - hit.at < 60000) return hit.p;
    const p = api("charmNestLibrary", { op: "backList", sheetId: id }, { quiet: true, timeoutMs: 12000 }).then(r => (r && r.backs) || []);
    p.catch(() => { if (sheetBacks.get(id) && sheetBacks.get(id).p === p) sheetBacks.delete(id); });
    sheetBacks.set(id, { at: Date.now(), p }); if (sheetBacks.size > 12) sheetBacks.delete(sheetBacks.keys().next().value);
    return p;
  }
  /** Every back this page already knows of a sheet, newest approval per piece. A piece's FRONT record (face "front") is kept beside its back under its own key (poolId~front), so the two never replace each other. */
  function backsOf(rec, live, extra) {
    const id = (rec && rec.id) || null, m = new Map();
    const add = b => {
      if (!b || !b.poolId || b.invalidated || (b.sheetId && id && b.sheetId !== id)) return;
      const k = recKeyOf(b.poolId, isFrontRec(b) ? "front" : "back"), p = m.get(k); if (!p || (+b.approvedAt || 0) >= (+p.approvedAt || 0)) m.set(k, b);
    };
    for (const b of (rec && rec.backPool) || []) add(b);
    for (const b of (live && live.backPool) || []) add(b);
    for (const b of extra || []) add(b);
    if (window.Engrave && Engrave.items) tryDo(() => { for (const j of Engrave.items().values()) for (const b of j.backs || []) add(b); });
    return m;
  }
  /* The font a saved back was engraved in is its own (Paul, 10 Oct: a record that says "Playwrite US Trad" is drawn in it on every re-open): the record's fontKey, else its font NAME
     (CharmNestOrders.fontOfRecord; every back saved before the other fonts says "Source Sans 3"). A font not loaded yet draws no words until it lands (otherFonts, then a redraw). */
  const backFontId = rec => { const O = window.CharmNestOrders; return (rec && O && O.fontOfRecord && tryDo(() => O.fontOfRecord(rec))) || "source-sans-3"; };
  const backFont = (weight, rec) => {
    const E = window.Engrave, id = backFontId(rec), F = id === "source-sans-3" ? E && E.fonts : E && E.fontSetFor && tryDo(() => E.fontSetFor(id));
    return F && ((weight === "Semibold" && F.Semibold) || F.Regular) || null;
  };
  /** The engraving fonts other than Source Sans 3 that these backs (a Map or a list of records) and pieces were saved in, each asked for once (a promise per font not loaded yet). */
  function otherFonts(backs, pieces) {
    const E = window.Engrave; if (!E || !E.loadFontSet || !E.fontSetFor) return [];
    const ids = new Set(), see = b => { const id = backFontId(b); if (b && id !== "source-sans-3") ids.add(id); };
    if (backs) for (const b of (backs.values ? backs.values() : backs)) see(b);
    for (const x of pieces || []) for (const u of unitsOf(x)) { if (u.back) see(u.back); const j = u.job; if (j && j.fontKey && j.fontKey !== "source-sans-3") ids.add(j.fontKey); }
    return [...ids].filter(id => !tryDo(() => E.fontSetFor(id))).map(id => Promise.resolve(tryDo(() => E.loadFontSet(id))).catch(() => {}));
  }
  /* WINDOWENG (Paul, 28 Nov 2026: the sheet window draws exactly what the downloaded .ai shows. RG_Nov.26.26_Set-1_Sheet-1 drew "Ada Love" on TINY_7557, GF draft d-34970fa918a0793f
     drew "IOWA" on CURB-BEADY-2: words of engraving jobs not approved or not saved, which the .ai never holds). The download composes ONLY the sheet's saved engraving records
     (charm-nest-export-ui.js build / missingBacks: per piece and face the newest record not withdrawn, CharmNestBacks.forSheet, that is not still being saved and has its file). The plate
     draws that very record and nothing else: `backs` (backsOf) holds the newest record of each piece and face not withdrawn; one still saving (pending) or without its file is not in the .ai
     and is not drawn, and a job's words (in Review, approved but not written, or the cloud's place of one) never are. */
  /** The saved record of one face of a piece ("front", else the back) that the download composes, or null. */
  function savedRecOf(x, backs, face) {
    const front = face === "front", r = x && x.poolId && backs ? backs.get(front ? recKeyOf(x.poolId, "front") : x.poolId) : null;
    return r && isFrontRec(r) === front && !r.invalidated && !r.pending && ((r.outputs && r.outputs.ai) || r.ai) ? r : null;
  }
  /** The back side asked for: the sheet's backs read once for the whole sheet and the engraving font loaded, the plate
      drawn again as they land. Nothing waits on them — the plate is already there, and a small note says what it waits
      for while they come. */
  function ensureBacks(G, opts) {
    if (G.backsAsked) return; G.backsAsked = true;
    const id = G.rec && G.rec.id, wait = t => { if (opts && opts.onWait) tryDo(() => opts.onWait(t)); };
    const F = window.Engrave && Engrave.fonts, jobs = [], what = [];
    // (a Library card draws from the backs its record carries, which getSheet read in full: the sheet's list of backs is
    //  read only when the record wants words and carries none, so a Library card is one read)
    const listed = !G.bare || (!((G.rec && G.rec.backPool) || []).length && Object.values((G.rec && G.rec.engraving) || {}).some(e => e && e.needed));
    if (id && listed) { jobs.push(backsFor(id).then(list => { G.backs = backsOf(G.rec, G.live, list); return Promise.all(otherFonts(G.backs, G.pieces)); }, () => { G.backsAsked = false; })); what.push("this sheet's back engraving"); }
    if (window.Engrave && Engrave.loadFonts && !(F && F.ok)) { jobs.push(Promise.resolve(Engrave.loadFonts()).catch(() => {})); what.push("the engraving font"); }
    const known = otherFonts(backsOf(G.rec, G.live), G.pieces); if (known.length) { jobs.push(Promise.all(known)); if (!what.includes("the engraving font")) what.push("the engraving font"); }   // (backs the record already carries, saved in another font)
    if (!jobs.length) return;
    wait("Reading " + what.join(" and ") + "…");
    Promise.all(jobs).then(() => {
      // (a plate still turning comes round on its plain back with its spinner, then the words fade in: Motion.landIn)
      const land = () => { if (G.active && !G.active()) return; wait(null); for (const x of G.pieces) dropGeo(x); if (G.cv.isConnected && G.cv._order === G) { if (paintOrderBase(G)) paintOrder(G); } };
      if (G.backSide && G.cv.isConnected && window.Motion && Motion.landIn) Motion.landIn(G.cv, land); else land();
    });
  }
  /** The plate of a sheet with a FRONT engraving, from the front: the engraving font asked for once (the words are in the records the plate already holds), and the plate drawn again as it lands. */
  function ensureFront(G) {
    if (G.frontAsked || !anyFront(G.pieces)) return; G.frontAsked = true;
    const F = window.Engrave && Engrave.fonts, jobs = [];
    if (window.Engrave && Engrave.loadFonts && !(F && F.ok)) jobs.push(Promise.resolve(tryDo(() => Engrave.loadFonts())).catch(() => {}));
    jobs.push(...otherFonts(G.backs, G.pieces));
    if (!jobs.length) return;
    Promise.all(jobs).then(() => { if (G.active && !G.active()) return; for (const x of G.pieces) dropGeo(x); if (G.cv.isConnected && G.cv._order === G) { if (paintOrderBase(G)) paintOrder(G); } });
  }
  /** The words of one piece in the charm's own frame, worked out once per drawing and kept with the piece. `face` "front" gives the piece's FRONT words (as the charm lies, not turned over); the
      default, the back, is what it always gave. */
  function engGeoOf(x, backs, face) {
    if (!x.c || !window.CharmNestBacks || !CharmNestBacks.engraveOn) return null;
    const front = face === "front", rec = savedRecOf(x, backs, face);   // (WINDOWENG: only the saved record the download composes; never a job's words, a record still saving or one without its file)
    if (!rec) return null;
    const key = [x.poolId || x.id, +rec.approvedAt || 0, rec.sizePt, rec.angle, String(rec.centre || ""), backFontId(rec), !!backFont(rec.weight, rec)].concat(front ? ["front"] : []).join("|");   // (BROKENBACK: the centre too, so a fit that lands a little off the cloud's place is drawn where it is)
    const own = front ? "_engGeoF" : "_engGeo", ownKey = front ? "_engGeoFKey" : "_engGeoKey";
    if (x[own] && x[ownKey] === key) return x[own];
    x[ownKey] = key; x[own] = tryDo(() => CharmNestBacks.engraveOn(front && !isFrontRec(rec) ? Object.assign({}, rec, { face: "front" }) : rec, x.c, { font: backFont(rec.weight, rec) })) || null;
    return x[own];
  }
  /** Forget the words worked out for a piece (the backs or the font changed). */
  const dropGeo = x => { x._engGeo = null; x._engGeoKey = null; x._engGeoF = null; x._engGeoFKey = null; };
  /* SHEETBACK (Paul, 28 Oct 2026, order 4214126694: "the back engraving text and the image did not make it to the backside of this charm on the sheet ... If I use her attaches an image to a given
     charm, that image must be perfectly visible along with all the other charm details in all thumbnail previews throughout the entire application"). What a person added to a piece's BACK in the
     Charm Editor (charm-nest-art-edit.js: the charm's artBack — words typed there, a traced image — in the charm's own points as seen from the front) is engraved by the back's own file with the
     words (charm-nest-pdf.js buildBackFile), and the approved back card draws it (Engrave.renderBack). A back whose words were all made in the editor has NO words of its own (its fit is
     `artOnly`, its record's lines []): the plate drew only a back record's words, so such a back stood bare. Every back drawn here now lays the charm's artBack on the charm too, through the
     very transform its words are drawn with (the charm's front frame; the plate's own mirror turns both over), a traced image's greys in their own grey, everything else in the words' ink. */
  const artPaint = s => s && s.kind === "path" && Array.isArray(s.subpaths) && s.subpaths.length && (s.fill || s.stroke);
  /** The parts added to a piece's back in the Charm Editor that are drawn (none: []). */
  // (FRONTLIKEBACK, Paul 25 Nov 2026: a face's added parts, the charm's artFront or artBack, are that face's engraving and counted the same way; the front draws them with the charm: CharmNestPDF.drawCharm)
  const faceArtList = (x, face) => { const a = x && x.c && (face === "front" ? x.c.artFront : x.c.artBack); return Array.isArray(a) ? a.filter(artPaint) : []; };
  const backArtOf = x => faceArtList(x, "back");
  /** The words typed among them (the editor keeps a text's words with its outlines: artText), as one string ("" when none). */
  const backArtText = (x, face) => faceArtList(x, face || "back").map(s => String(s.artText || "").trim()).filter(Boolean).join("\n");
  /* BLUEBACK (Paul, 12 Nov 2026: "all back engraving, unless otherwise chosen, needs to be blue, the same blue we already have an option for in the editor"): the screen's blue of a back's
     engraving (CharmNestBacks.INK, the Charm Editor's hatch swatch), and the added parts painted by the back file's own rule (CharmNestPDF.backArtPaint): a traced image's grey in its grey, a
     coloured pen a person chose in its colour, everything else in the back's blue. */
  const backInk = () => (window.CharmNestBacks && CharmNestBacks.INK) || "#1a5fc4";
  const rgbCss = c => `rgb(${c.slice(0, 3).map(v => Math.round(Math.max(0, Math.min(1, +v || 0)) * 255)).join(",")})`;
  /** Lays the added back parts of a piece on a context already at the piece's place (tx: the charm's own points → the context, k: its scale). True when any was drawn. */
  function drawBackArt(ctx, x, tx, k, ink) {
    const art = backArtOf(x); if (!art.length || !window.CharmNestPDF || !CharmNestPDF.pathToCanvas) return false;
    ink = ink || backInk();
    ctx.save(); ctx.lineJoin = "round"; ctx.lineCap = "round";
    for (const s of art) {
      const paint = CharmNestPDF.backArtPaint ? CharmNestPDF.backArtPaint(s) : {};
      const grey = s.artGrey && Array.isArray(s.fillRGB) ? rgbCss(s.fillRGB) : null;
      ctx.beginPath(); CharmNestPDF.pathToCanvas(ctx, s, tx);
      if (s.fill) { ctx.fillStyle = grey || ink; ctx.fill(String(s.paintOp || "").endsWith("*") ? "evenodd" : "nonzero"); }
      if (s.stroke) { ctx.strokeStyle = paint.stroke ? rgbCss(paint.stroke) : ink; ctx.lineWidth = Math.max(0.6, (+s.lwPt || 0.25) * k); ctx.stroke(); }
    }
    ctx.restore(); return true;
  }
  /** The centre of a piece's added back parts in the charm's own points (null when none). */
  const backArtCentre = (x, face) => { const art = faceArtList(x, face || "back"); if (!art.length) return null; let b = null; for (const s of art) { const q = s.bbox; if (!Array.isArray(q)) continue; b = b ? [Math.min(b[0], q[0]), Math.min(b[1], q[1]), Math.max(b[2], q[2]), Math.max(b[3], q[3])] : q.slice(); } return b ? [(b[0] + b[2]) / 2, (b[1] + b[3]) / 2] : null; };
  /* SHEETBACK: a saved sheet's pieces are drawn from the master (the design the sheet was cut from), so a piece's own edit (its pool row's artEdit, or the "~ae…" the record's hash carries,
     charm-nest-art-edit.js) is put over it here, as every other place a piece is made from the master does (CharmNestArtEdit.piece): its front parts in its drawing, its back parts on its back.
     A piece no edit is known for is the master's, as before (no read); a piece whose edit cannot be read is drawn as the master draws it, never left out. */
  const artAsked = new Set();   // (pool ids whose edits were asked by their hash alone: asked once per page)
  async function withOwnArt(c, x, row) {
    const AE = window.CharmNestArtEdit; if (!AE || !AE.piece || !c || !x || !x.poolId) return c;
    let r = row || (window.B && B.pool && B.pool.rows && B.pool.rows.get(x.poolId)) || null;
    if (!r && /~ae[0-9a-z]+$/.test(String(x.hash || "")) && !artAsked.has(x.poolId)) { artAsked.add(x.poolId); r = { artEdit: { front: 1, back: 1 } }; }   // (a record cut with an edit, on a page that holds no row of it)
    try { return (await AE.piece(c, x.poolId, r)) || c; } catch (e) { console.warn("sheet window: the piece's own artwork", x.poolId, (e && e.message) || e); return c; }
  }
  function orderPiece(ctx, G, x, fn) { const p = x.p, k = G.k; ctx.save(); ctx.translate(p.cxPt * k, p.cyPt * k); ctx.rotate(p.angle * Math.PI / 180); if (p.scale) ctx.scale(p.scale, p.scale); fn(); ctx.restore(); }
  /** Where a piece's words land on the plate, through the very transform they are drawn with (the view's own check). */
  function engPointOf(G, x, geo) {
    const c = x.c, p = x.p, k = G.k, a = p.angle * Math.PI / 180, s = p.scale || 1;
    const lx = (geo.centre[0] - c.centerPt[0]) * k * s, ly = (c.centerPt[1] - geo.centre[1]) * k * s;
    const px = p.cxPt * k + (lx * Math.cos(a) - ly * Math.sin(a)), py = p.cyPt * k + (lx * Math.sin(a) + ly * Math.cos(a));
    return { x: G.R + (G.backSide ? G.Wp - px : px), y: G.R + py };
  }
  function orderOutline(ctx, G, x, holes) {
    const c = x.c; ctx.beginPath();
    if (!c) { const w = x.p.wPt * G.k / (x.p.scale || 1), hh = x.p.hPt * G.k / (x.p.scale || 1); ctx.roundRect ? ctx.roundRect(-w / 2, -hh / 2, w, hh, 3 * G.dpr) : ctx.rect(-w / 2, -hh / 2, w, hh); return; }
    const cx = c.centerPt[0], cy = c.centerPt[1], k = G.k, t = (px, py) => [(px - cx) * k, (cy - py) * k];
    CharmNestPDF.pathToCanvas(ctx, c.outline, t); if (holes) for (const m of cutLinesOf(c)) CharmNestPDF.pathToCanvas(ctx, m, t);
  }
  const drawOf = (ctx, G, x) => { if (x.c) { const cx = x.c.centerPt[0], cy = x.c.centerPt[1], k = G.k; CharmNestPDF.drawCharm(ctx, x.c, (px, py) => [(px - cx) * k, (cy - py) * k], k); } };
  /** Sizes the plate to its box (the sheet at its shape, its rulers along the top and the left). */
  function layoutOrder(G) {
    const cv = G.cv, st = G.st, host = cv.parentElement; if (!cv.isConnected || !st || !host || cv._order !== G) return false;
    const dpr = Math.min(2.5, devicePixelRatio || 1);
    // bare (a Library card's picture): the canvas is the sheet's own box at true scale, with no rulers round it
    if (G.bare) {
      const w = cv.clientWidth, hh = cv.clientHeight; if (w < 8 || hh < 8) return false;
      const cw = Math.round(w * dpr), ch = Math.round(hh * dpr); if (cv.width !== cw || cv.height !== ch) { cv.width = cw; cv.height = ch; }
      G.dpr = dpr; G.R = 0; G.k = Math.min(cw / st.wPt, ch / st.hPt); G.Wp = st.wPt * G.k; G.Hp = st.hPt * G.k;
      return true;
    }
    // (a thumbnail — the Sets window's back of a sheet — fills its box to the edge, with no rulers: G.thumb)
    const aw = host.clientWidth - (G.thumb ? 0 : 44), ah = host.clientHeight - (G.thumb ? 0 : 24); if (G.thumb ? aw < 16 || ah < 12 : aw < 40 || ah < 30) return false;
    const R = G.thumb ? 0 : Math.round(Math.max(14, Math.min(22, aw * 0.022))), s = Math.min((aw - R) / st.wPt, (ah - R) / st.hPt);
    const w = Math.floor(R + st.wPt * s), hh = Math.floor(R + st.hPt * s), cw = Math.round(w * dpr), ch = Math.round(hh * dpr);
    if (cv.style.width !== w + "px") cv.style.width = w + "px";
    if (cv.style.height !== hh + "px") cv.style.height = hh + "px";
    if (cv.width !== cw || cv.height !== ch) { cv.width = cw; cv.height = ch; }
    G.dpr = dpr; G.R = R * dpr; G.k = (cw - G.R) / st.wPt; G.Wp = cw - G.R; G.Hp = ch - G.R;
    return true;
  }
  /** Everything that stands still, drawn once into its own layer: the rulers, the sheet, every other charm drawn whole and
      sharp, and this order's charms in gold, ringed (the one pointed at in a firmer line). */
  const orderHighlights = G => G.search ? G.pieces.filter(x=>!x.gone && CharmNestOrders.orderMatches(x.rid,G.search,x.name)) : G.mine;
  function paintOrderBase(G) {
    if (!layoutOrder(G)) return false;
    const cv = G.cv, b = G.base || (G.base = document.createElement("canvas")); if (b.width !== cv.width || b.height !== cv.height) { b.width = cv.width; b.height = cv.height; }
    const ctx = b.getContext("2d"), R = G.R, dpr = G.dpr, mine = new Set(orderHighlights(G)), drawn = G.pieces.some(x => x.c);
    ctx.setTransform(1, 0, 0, 1, 0, 0); ctx.clearRect(0, 0, b.width, b.height);
    ctx.fillStyle = "#fffefb"; ctx.fillRect(0, 0, b.width, b.height);
    if (!G.thumb && !G.bare) tryDo(() => drawRulers(ctx, R, G.k, G.Wp, G.Hp));
    ctx.save(); ctx.translate(R, R);
    if (G.backSide) { ctx.translate(G.Wp, 0); ctx.scale(-1, 1); }
    ctx.save(); ctx.beginPath(); ctx.rect(0, 0, G.Wp, G.Hp); ctx.clip();
    ctx.fillStyle = "#fffefb"; ctx.fillRect(0, 0, G.Wp, G.Hp);
    // the saved picture while the designs are read: the pieces are outlines on it
    if (G.img && !drawn && !G.backSide) try { ctx.drawImage(G.img, 0, 0, G.Wp, G.Hp); } catch (_) {}
    for (const x of G.pieces) {
      if (mine.has(x) || (G.img && !drawn && !x.c && !G.backSide)) continue;
      orderPiece(ctx, G, x, () => {
        const cu = x.c && x.c.custom;
        ctx.fillStyle = cu ? "rgba(125,86,168,.20)" : "rgba(200,162,78,.10)"; orderOutline(ctx, G, x, true); ctx.fill("evenodd");
        if (x.c && !G.backSide) drawOf(ctx, G, x); else { ctx.strokeStyle = "rgba(60,54,46,.45)"; ctx.lineWidth = dpr; orderOutline(ctx, G, x); ctx.stroke(); }
      });
    }
    // (Paul, 28 Sep: "make sure that everything is always perfectly visible and there's no weird semi-transparent haze
    //  over the sheet" — nothing is ever laid over the sheet: the order's pieces are told apart by their own gold and one
    //  gold line round each along its own outline (orderHalos, over this layer), never by washing the rest of the sheet out)
    for (const x of orderHighlights(G)) {
      const on = G.focus && (x.poolId === G.focus || x.id === G.focus);
      orderPiece(ctx, G, x, () => {
        ctx.fillStyle = on ? "rgba(202,168,97,.58)" : "rgba(202,168,97,.42)"; orderOutline(ctx, G, x, true); ctx.fill("evenodd");
        if (x.c && !G.backSide) drawOf(ctx, G, x); else { ctx.strokeStyle = "rgba(60,54,46,.55)"; ctx.lineWidth = dpr; orderOutline(ctx, G, x); ctx.stroke(); }
      });
    }
    // from behind: every charm's own words, on the charm, where the laser burns them — in full ink on every charm of every
    // order, nothing laid over them and nothing faded (a charm with no engraving keeps its plain back)
    const pills = [];
    if (G.backSide) for (const x of G.pieces) {
      const geo = engGeoOf(x, G.backs), ink = backInk();   // (BLUEBACK, Paul 12 Nov 2026: every back's words in the hatching blue, this order's and the others' alike)
      // (SHEETBACK: what the Charm Editor added to the back — its words, an image — is laid on the charm first, the back's own words over it; a back made only in the editor is drawn by its parts)
      if (x.c && backArtOf(x).length) orderPiece(ctx, G, x, () => { const c = x.c, k = G.k, cx = c.centerPt[0], cy = c.centerPt[1]; tryDo(() => drawBackArt(ctx, x, (px, py) => [(px - cx) * k, (cy - py) * k], k, ink)); });
      if (!geo || !geo.glyphs) { const r = savedRecOf(x, G.backs), w = r ? String(r.text || (Array.isArray(r.lines) ? r.lines.join(" ") : "")).trim() : ""; if (w && !backArtOf(x).length) pills.push([x, w]); continue; }   // (WINDOWENG: the label says a saved record's words only, never a job's)
      orderPiece(ctx, G, x, () => {
        const c = x.c, k = G.k, cx = c.centerPt[0], cy = c.centerPt[1];
        CharmNestBacks.drawEngrave(ctx, geo, (px, py) => [(px - cx) * k, (cy - py) * k], { fill: ink });
      });
    }
    // the front: a charm's FRONT words, as they lie on it, on the plate's front (only a charm that has a front engraving; the plate of a sheet with none is drawn as it always was)
    if (!G.backSide) for (const x of G.pieces) {
      if (!(x.eng && x.eng.faces && x.eng.faces.front)) continue;
      const geo = engGeoOf(x, G.backs, "front"); if (!geo || !geo.glyphs) continue;
      orderPiece(ctx, G, x, () => {
        const c = x.c, k = G.k, cx = c.centerPt[0], cy = c.centerPt[1];
        CharmNestBacks.drawEngrave(ctx, geo, (px, py) => [(px - cx) * k, (cy - py) * k], { fill: backInk() });
      });
    }
    ctx.restore();
    ctx.strokeStyle = "rgba(176,86,63,.9)"; ctx.lineWidth = Math.max(1, .5 * G.k); ctx.strokeRect(.5, .5, G.Wp - 1, G.Hp - 1);
    ctx.restore();
    // the words of a charm whose drawing or engraving font is not here yet: said on the plate until they can be drawn
    if (G.backSide) for (const [x, words] of pills) {
      const px = R + G.Wp - x.p.cxPt * G.k, py = R + x.p.cyPt * G.k, size = Math.max(9 * dpr, Math.min(14 * dpr, Math.min(x.p.wPt, x.p.hPt) * G.k * .22));
      ctx.save(); ctx.font = `italic ${size}px Georgia, serif`; ctx.textAlign = "center"; ctx.textBaseline = "middle";
      const tw = ctx.measureText(words).width + 10 * dpr; ctx.fillStyle = "rgba(255,254,251,.92)"; ctx.strokeStyle = "rgba(169,130,63,.8)"; ctx.lineWidth = dpr;
      ctx.beginPath(); ctx.roundRect ? ctx.roundRect(px - tw / 2, py - size * .9, tw, size * 1.8, 5 * dpr) : ctx.rect(px - tw / 2, py - size * .9, tw, size * 1.8); ctx.fill(); ctx.stroke();
      ctx.fillStyle = "#6a4f1c"; ctx.fillText(words, px, py); ctx.restore();
    }
    return true;
  }
  /** The plate on screen: its still layer, and over it the order's gold line round each of its pieces, breathing slowly —
      it swells a pixel or two and softens, and comes back (Paul, 29 Sep: "before it used to pulsate, but now it just sits
      there"; the pulse had been buried under a second, static ring), with a pop as the drawing lands. With reduced motion
      the same line, at rest. */
  const BREATH_MS = 2400;
  function paintOrder(G, now) {
    const cv = G.cv; if (!G.base || !cv.isConnected || cv._order !== G) return;
    const ctx = cv.getContext("2d"), t1 = now || performance.now(), calm = still();
    ctx.setTransform(1, 0, 0, 1, 0, 0); ctx.clearRect(0, 0, cv.width, cv.height); ctx.drawImage(G.base, 0, 0);
    if (!orderHighlights(G).length) return;
    const b = calm ? 0 : (1 - Math.cos(2 * Math.PI * (((t1 - (G.t0 || 0)) % BREATH_MS) / BREATH_MS))) / 2;
    const land = calm || !G.t0 ? 1 : Math.min(1, (t1 - G.t0) / 900);
    orderHalos(ctx, G, b, land < 1 ? .08 * Math.sin(Math.PI * Math.min(1, land * 2.6)) : 0);
    if (!calm && !G.raf && cv.offsetParent && !document.hidden) G.raf = requestAnimationFrame(t => { G.raf = 0; paintOrder(G, t); });
  }
  /** Each of the order's pieces ringed along its own outline (haloOf), the one pointed at in a firmer line; b: how far
      into its breath (0 at rest, 1 at its widest and softest), pop: the landing's swell. */
  function orderHalos(ctx, G, b, pop) {
    for (const x of orderHighlights(G)) {
      const on = !!G.focus && (x.poolId === G.focus || x.id === G.focus), h = haloOf(x, G.k, G.dpr, G.backSide, { w: on ? 1.9 : 1.5 });
      const X = G.R + (G.backSide ? G.Wp - x.p.cxPt * G.k : x.p.cxPt * G.k), Y = G.R + x.p.cyPt * G.k;
      layHalo(ctx, h, X, Y, 1 + 1.8 * G.dpr * b / h.r + pop, (on ? 1 : .8) * (1 - .45 * b));
    }
  }
  function soonPaint(G) { if (G.soon) return; G.soon = requestAnimationFrame(() => { G.soon = 0; if (paintOrderBase(G)) paintOrder(G); }); }
  /** The piece under a point on the screen (hover names its order; a click opens it). */
  function hitOrder(G, clientX, clientY) {
    const cv = G.cv, r = cv.getBoundingClientRect(); if (!r.width || !G.base) return null;
    let x = (clientX - r.left) * cv.width / r.width - G.R; const y = (clientY - r.top) * cv.height / r.height - G.R;
    if (x < 0 || y < 0 || x > G.Wp || y > G.Hp) return null;
    if (G.backSide) x = G.Wp - x;
    const probe = G.probe || (G.probe = document.createElement("canvas").getContext("2d")); let near = null;
    for (let i = G.pieces.length - 1; i >= 0; i--) {
      const pc = G.pieces[i], p = pc.p, dx = x - p.cxPt * G.k, dy = y - p.cyPt * G.k, reach = Math.max(p.wPt, p.hPt) * G.k + 8 * G.dpr;
      if (Math.abs(dx) > reach || Math.abs(dy) > reach) continue;
      const a = -p.angle * Math.PI / 180, sc = p.scale || 1, lx = (dx * Math.cos(a) - dy * Math.sin(a)) / sc, ly = (dx * Math.sin(a) + dy * Math.cos(a)) / sc;
      probe.setTransform(1, 0, 0, 1, 0, 0); orderOutline(probe, G, pc);
      if (probe.isPointInPath(lx, ly)) return pc;
      // (a click a few pixels outside a charm's edge still counts for it, when it is on no charm itself)
      if (!near) { probe.lineWidth = 8 * G.dpr / sc; if (probe.isPointInStroke(lx, ly)) near = pc; }
    }
    return near;
  }
  async function drawOrder(cv, target, orderId, opts = {}) {
    const rid = String(orderId || ""), page = target && typeof target === "object" ? target : null, id = page ? page.sheetId || "" : String(target || "");
    const held0 = page ? null : id ? orderLiveOf(id) : null, live = page || (opts.cloudRec ? null : held0), claim = cv._claim = {};   // (NEWPLATE: cloudRec: the cloud's record, newer than the sheet this page holds)
    const was = cv._order; if (was && was.dispose) was.dispose(); else if (was) { cancelAnimationFrame(was.raf); cancelAnimationFrame(was.soon); was.raf = was.soon = 0; }
    cv._order = null;
    const current = () => cv._claim === claim && cv.isConnected && (!opts.isCurrent || !!tryDo(opts.isCurrent));
    const saved = id ? recFor(id) : null, asked = id ? orderRecs.get(id) : null;
    // The page already has the actual placed charms: draw it now. A slow metadata read must never blank it.
    const hit = id && orderRecs.get(id);
    let rec = live && hit && hit.rec || null;
    if (saved && !live) rec = await saved;
    // a sheet this sorter holds is drawn as it is on its page (pieces merged, moved, taken off or the stock changed since it
    // was saved), with what only the saved record knows (its designs, backs, set, cut); else the Library's saved copy
    const withLive = savedRec => live ? Object.assign({}, savedRec || {}, recOfPage(live), { id: (savedRec && savedRec.id) || live.sheetId || null, laserDoneAt: (savedRec && savedRec.laserDoneAt) || live.laserDoneAt || null,
      roseCutAt: (savedRec && savedRec.roseCutAt) || live.roseCutAt || null, roseLine: !!(live.rosePlan || live.roseProtected), live: true }) : savedRec;
    rec = withLive(rec);
    const pieces = piecesOf(rec);
    for (const x of pieces) x.eng = engOf(x, rec);
    if (live) { const byId = new Map((live.charms || []).map(c => [c.id, c])); for (const x of pieces) x.c = byId.get(x.id) || null; }
    const G = { cv, rec, live, pieces, mine: pieces.filter(x => x.rid === rid), st: live ? stockFor(rec.metal, live) : rec.stock ? stockOf(rec) : stockFor(rec.metal), focus: null, img: null, k: 1, R: 0, dpr: 1, t0: 0, raf: 0, soon: 0, backSide: !!opts.back, thumb: !!opts.thumb, bare: !!opts.bare, backs: backsOf(rec, live), backsAsked: false };
    // (the plate belongs to the latest drawing asked of it: one still being read for another sheet or order never lays it
    // out or paints it again, and its ring stops, so a sheet switched while the last was drawing is not resized or painted over)
    if (current()) cv._order = G;
    const active = G.active = () => current() && cv._order === G;
    G.dispose = () => { cancelAnimationFrame(G.raf); cancelAnimationFrame(G.soon); G.raf = G.soon = 0; if (G.ro) { G.ro.disconnect(); G.ro = null; } if (G.preview) { G.preview.onload = G.preview.onerror = null; G.preview = null; } };
    const redraw = () => { if (active() && paintOrderBase(G)) paintOrder(G); };
    // Delayed metadata, back-font reads and image recovery can finish after this canvas shows another sheet.
    // Shared reads still finish into their caches; only their old view's callbacks and queued drawing stop.
    const readOpts = Object.assign({}, opts, {
      onInfo: inf => { if (active() && opts.onInfo) tryDo(() => opts.onInfo(inf)); },
      onProgress: (d, n) => { if (active() && opts.onProgress) tryDo(() => opts.onProgress(d, n)); },
      onWait: t => { if (active() && opts.onWait) tryDo(() => opts.onWait(t)); }
    });
    const info = {
      rec, pieces, mine: G.mine, stock: G.st, sheet: { id: rec.id || id || null, metal: rec.metal, n: sheetNoOf(rec), name: rec.folder || rec.fileBase || "" },
      search: value => { G.search=CharmNestOrders.orderQuery(value);redraw();return CharmNestOrders.orderGroups(G.pieces,G.search); },
      redraw, focus: poolId => { G.focus = poolId || null; redraw(); },
      // another order of this sheet is the one pointed at (a click on its charm): its pieces take the gold now, its charm the firmer line
      aim: (orderId, poolId) => { if (!active()) return; G.mine = G.pieces.filter(x => x.rid === String(orderId)); G.focus = poolId || null; redraw(); },
      // the back side: the sheet's own backs and the engraving font, asked for once, and the plate drawn again as they land
      back: on => { if (!active()) return; G.backSide = !!on; if (G.backSide) ensureBacks(G, readOpts); else ensureFront(G); redraw(); },
      // (pieces that carry words on a face, the back unless asked for the "front": a piece engraved on both faces is counted once on each, never twice on one)
      // (SHEETBACK: a back the Charm Editor drew — its parts on the charm's artBack — is an engraved back too)
      engraved: face => G.pieces.filter(x => engGeoOf(x, G.backs, face === "front" ? "front" : undefined) || faceTextOf(x, face === "front" ? "front" : "back") || faceArtList(x, face === "front" ? "front" : "back").length).length,
      sides: () => ({ front: G.pieces.filter(x => engGeoOf(x, G.backs, "front") || faceTextOf(x, "front") || faceArtList(x, "front").length).length, back: G.pieces.filter(x => engGeoOf(x, G.backs) || faceTextOf(x, "back") || backArtOf(x).length).length }),
      // what the back of this sheet says: every charm that carries words, whose it is, and where on the plate they are drawn (face "front": the front words). SHEETBACK: on the back, a charm's parts
      // added in the Charm Editor count too: `art` (how many), their words (artText) when it has no words of its own, drawn where they lie
      words: face => G.pieces.map(x => { const f = face === "front" ? "front" : "back", geo = engGeoOf(x, G.backs, f === "front" ? "front" : undefined), art = faceArtList(x, f).length;
        const text = (geo && geo.text) || faceTextOf(x, f) || (art ? backArtText(x, f) : "") || ""; if (!text && !art) return null;
        const at = geo ? engPointOf(G, x, geo) : art && x.c ? tryDo(() => engPointOf(G, x, { centre: backArtCentre(x, f) })) : null;
        return Object.assign({ poolId: x.poolId, rid: x.rid, text, face: f, drawn: !!(geo && geo.glyphs) || (art > 0 && !!x.c) }, art ? { art } : {}, at || {}); }).filter(Boolean),
      hitAt: (x, y) => hitOrder(G, x, y),
      // where a piece's centre is on the screen
      pointOf: key => { const x = pieces.find(p => p.poolId === key || p.id === key), r = cv.getBoundingClientRect(); if (!x || !G.base || !r.width) return null; const px = G.R + (G.backSide ? G.Wp - x.p.cxPt * G.k : x.p.cxPt * G.k), py = G.R + x.p.cyPt * G.k; return { x: r.left + px * r.width / cv.width, y: r.top + py * r.height / cv.height }; },
      // a copy of what is drawn (the sheet window grows out of it)
      snap: () => { const c = document.createElement("canvas"); c.width = cv.width; c.height = cv.height; try { const x2 = c.getContext("2d"); x2.drawImage(G.base || cv, 0, 0); if (G.base) orderHalos(x2, G, 0, 0); } catch (_) { return null; } return c; }
    };
    const preview = () => {
      const url = rec.outputs && rec.outputs.preview && rec.outputs.preview.url;
      if (!active() || !url || live || G.thumb || opts.bare || G.preview) return;
      const im = G.preview = new Image(); im.crossOrigin = "anonymous";
      const land = () => { if (active() && G.preview === im) { G.img = im; soonPaint(G); } };
      im.onload = land;
      im.onerror = () => { im.onerror = null; if (active() && window.CharmNestAssets && CharmNestAssets.loadImage) CharmNestAssets.loadImage(im, url).then(land, () => {}); };
      im.src = cors(url);
    };
    readOpts.onInfo(info);
    if (active() && G.backSide) ensureBacks(G, readOpts); else if (active()) ensureFront(G);
    preview();
    redraw();
    // (NEWPLATE: once the cloud answered what was asked behind the copy drawn: a later sheet is drawn in its place, once; the page's own older copy is read again by its own way, CharmNestCloudSheets)
    if (asked && !page && !opts.newest) asked.p.then(r => asked.behind ? asked.behind.then(n => n || r) : r).then(now => {
      if (!now || !active()) return;
      const older = !!live && newerThan(now, live); if (live ? !older : drawnSig(now) === drawnSig(rec)) return;
      if (older) tryDo(() => { const CS = window.CharmNestCloudSheets; if (CS && typeof CS._changed === "function") Promise.resolve(CS._changed(["s:" + id])).catch(() => {}); });
      drawOrder(cv, target, orderId, Object.assign({}, opts, { newest: true, cloudRec: older || !!opts.cloudRec, back: G.backSide })).catch(() => {});
    }).catch(() => {});
    // A tab hidden during an early read has a zero-sized box. Observe that box so returning to Sheet draws it even
    // when every source had already finished; no window resize or second approval is needed.
    if (active() && window.ResizeObserver && cv.parentElement) {
      G.ro = new ResizeObserver(() => { if (!active()) return G.dispose(); redraw(); });
      G.ro.observe(cv.parentElement);
    }
    if (saved && live) saved.then(savedRec => {
      if (!active()) return;
      rec = G.rec = withLive(savedRec); info.rec = rec;
      info.sheet.name = rec.folder || rec.fileBase || "";
      G.backs = backsOf(rec, live, [...G.backs.values()]);
      for (const x of pieces) { x.eng = engOf(x, rec); dropGeo(x); }
      readOpts.onInfo(info); redraw();
    }, e => { if (active()) console.warn("order view: sheet metadata", e.message); });
    const need = pieces.filter(x => !x.c), srcs = new Map(recSources(rec).map(s => [s.id, s]));   // (SRCLIST: a design the record does not list is the piece's own file)
    const ids = [...new Set(need.map(x => x.sourceId).filter(id2 => srcs.has(id2)))];
    ids.sort((a, b) => (G.mine.some(x => x.sourceId === b) ? 1 : 0) - (G.mine.some(x => x.sourceId === a) ? 1 : 0));
    let done = 0; const failed = [];
    if (ids.length) readOpts.onProgress(0, ids.length);
    const one = async sid => {
      const s = srcs.get(sid);
      try { const g = await sourceGeom(s); if (active()) for (const x of need) if (x.sourceId === sid) await attachGeom(x, g, rec); } catch (e) { if (active()) { failed.push(s.name || sid); console.warn("order view: design", s.name, e); } }
      done++; readOpts.onProgress(done, ids.length); if (active()) soonPaint(G);
    };
    const queue = ids.slice();
    await Promise.all(Array.from({ length: Math.min(4, queue.length) }, async () => { while (queue.length && active()) await one(queue.shift()); }));
    info.failed = failed;
    if (!active()) { G.dispose(); return info; }
    G.t0 = performance.now();
    redraw();
    return info;
  }

  /* ── a Nest card turned over (charm-nest-1 paintPreview / drawRecalled; Paul, 28 Sep: "I should be able to see the
     backings everywhere the sheet is visible"): the very back this window draws — every charm's own words from engGeoOf,
     in drawEngrave's full ink on the charm's plain outline, nothing laid over the sheet — at the card's own scale. ── */
  /** One charm from behind, in its own frame: the context already at its place on the plate, mirrored and turned (as
      withPiece puts it). True when its words are drawn. */
  function backPiece(ctx, x, backs, k, o = {}) {
    const c = x.c, dpr = o.dpr || 1, cu = c && c.custom, t = c ? (px, py) => [(px - c.centerPt[0]) * k, (c.centerPt[1] - py) * k] : null;
    const path = holes => {
      ctx.beginPath();
      if (!c) { const s = x.p.scale || 1, w = x.p.wPt * k / s, hh = x.p.hPt * k / s; ctx.roundRect ? ctx.roundRect(-w / 2, -hh / 2, w, hh, 3 * dpr) : ctx.rect(-w / 2, -hh / 2, w, hh); return; }
      CharmNestPDF.pathToCanvas(ctx, c.outline, t); if (holes) for (const m of cutLinesOf(c)) CharmNestPDF.pathToCanvas(ctx, m, t);
    };
    ctx.fillStyle = o.fill || (cu ? "rgba(125,86,168,.20)" : "rgba(200,162,78,.10)"); path(true); ctx.fill("evenodd");
    ctx.strokeStyle = "rgba(60,54,46,.5)"; ctx.lineWidth = dpr; path(false); ctx.stroke();
    const geo = c ? engGeoOf(x, backs) : null, art = c ? !!tryDo(() => drawBackArt(ctx, x, t, k, backInk())) : false;   // (SHEETBACK: the parts the Charm Editor added to the back)
    if (geo) tryDo(() => CharmNestBacks.drawEngrave(ctx, geo, t, { fill: backInk() }));   // (BLUEBACK: in the hatching blue)
    if (cu) { path(false); ctx.strokeStyle = "rgba(125,86,168,.9)"; ctx.lineWidth = 1.6 * dpr; ctx.setLineDash([4 * dpr, 3 * dpr]); ctx.stroke(); ctx.setLineDash([]); }
    return !!(geo && geo.glyphs) || art;
  }
  /** A charm's FRONT words, drawn on a card's front: the context is already at the charm's place on the plate (as backPiece's is), not mirrored. True when words were drawn (a charm with no front engraving, or
      whose font is not here yet, draws nothing). */
  function frontWords(ctx, x, backs, k) {
    const c = x.c; if (!c || !(x.eng && x.eng.faces && x.eng.faces.front)) return false;
    const geo = engGeoOf(x, backs, "front"); if (!geo || !geo.glyphs) return false;
    return !!tryDo(() => CharmNestBacks.drawEngrave(ctx, geo, (px, py) => [(px - c.centerPt[0]) * k, (c.centerPt[1] - py) * k], { fill: backInk() }));
  }
  /** Does a sheet (a page of the Nest tab, a saved record) carry a FRONT engraving? A saved front record, a decision with a front, or a front job on one of its pieces. */
  function hasFront(pg) {
    if (!pg) return false;
    if ((pg.backPool || []).some(b => b && isFrontRec(b) && !b.invalidated) || Object.values(pg.engraving || {}).some(e => e && e.faces && e.faces.front)) return true;
    const ids = new Set([...(pg.poolIds || []), ...(pg.charms || []).map(c => c && c.poolId)].filter(Boolean));
    return !!(ids.size && window.Engrave && tryDo(() => { for (const j of Engrave.items().values()) if (!j.editingBack && faceOfJob(j) === "front" && (j.copies || []).some(id => ids.has(id))) return true; return false; }));
  }
  /** The engraving font, asked for once (null when it is here already). */
  const backFontReady = () => { const F = window.Engrave && Engrave.fonts; return window.Engrave && Engrave.loadFonts && !(F && F.ok) ? Promise.resolve(tryDo(() => Engrave.loadFonts())).catch(() => {}) : null; };
  /** A saved sheet from behind, for a recalled Nest card: its record (recFor), its pieces with their designs (sourceGeom,
      the ones this window reads), its saved backs (backsFor) and the engraving font, read once and kept a minute. The
      state fills in as each lands and onStep is told, so the card draws what it has and says what is still coming. */
  const savedBacks = new Map();
  function backSheet(id, onStep) {
    let B = savedBacks.get(id);
    if (B && B.done && Date.now() - B.at > 60000) { savedBacks.delete(id); B = null; }
    if (!B) {
      B = { at: Date.now(), rec: null, pieces: null, backs: null, done: false, error: null, fns: new Set() };
      savedBacks.set(id, B); if (savedBacks.size > 12) savedBacks.delete(savedBacks.keys().next().value);
      const step = () => { for (const f of B.fns) tryDo(() => f(B)); };
      (async () => {
        const font = backFontReady(), rec = await recFor(id), pieces = piecesOf(rec);
        for (const x of pieces) x.eng = engOf(x, rec);
        B.rec = rec; B.backs = backsOf(rec, null); B.pieces = pieces; step();
        const early = Promise.all(otherFonts(B.backs, pieces)).then(step);   // (backs the record carries, saved in another font)
        const list = backsFor(id).then(l => { B.backs = backsOf(rec, null, l); step(); return Promise.all(otherFonts(B.backs, pieces)).then(step); }, () => {});
        const srcs = new Map(recSources(rec).map(s => [s.id, s])), queue = [...new Set(pieces.map(x => x.sourceId).filter(s => srcs.has(s)))];   // (SRCLIST: as the plate)
        await Promise.all(Array.from({ length: Math.min(4, queue.length) }, async () => {
          while (queue.length) {
            const sid = queue.shift();
            try { const g = await sourceGeom(srcs.get(sid)); for (const x of pieces) if (x.sourceId === sid) await attachGeom(x, g, rec); } catch (e) { console.warn("card back: design", sid, e); }
            step();
          }
        }));
        await list; await early; if (font) await font;
        B.done = true; step();
      })().catch(e => { B.done = true; B.error = e.message || String(e); savedBacks.delete(id); step(); });
    }
    if (onStep) B.fns.add(onStep);
    return B;
  }
  /** A sheet this sorter holds, from behind: the backs its page and Engrave know, and (once it is saved) the sheet's saved
      backs, read once for the whole sheet. */
  const backsOfPage = (pg, list) => backsOf({ id: pg.sheetId || null, backPool: pg.backPool || [] }, null, list || null);
  /** A sheet view with a Front | Back switch has appeared (Paul, 28 Sep: the flip must be smooth on every sheet view): the
      engraving font is loaded once, in idle time, and the backs its Back would read are read as a pointer or the focus comes
      to the switch — so the turn itself never waits on a download (they are asked once and kept: backsFor, loadFonts). */
  let fontWarm = false;
  function warmFont() {
    if (fontWarm) return; fontWarm = true;
    const go = () => { backFontReady(); };
    if (window.requestIdleCallback) requestIdleCallback(go, { timeout: 1500 }); else setTimeout(go, 200);
  }
  function armBack(sw, ids) {
    warmFont();
    if (!sw || sw._armed) return; sw._armed = true;
    const go = () => { for (const id of [].concat((ids && tryDo(ids)) || []).filter(Boolean).slice(0, 12)) backsFor(String(id)).catch(() => {}); };
    sw.addEventListener("pointerenter", go); sw.addEventListener("focusin", go);
  }
  const cardBack = { piece: backPiece, front: frontWords, hasFront, sheet: backSheet, ofPage: backsOfPage, list: backsFor, font: backFontReady, engOf: (x, rec) => engOf(x, rec), warmFont, arm: armBack };

  // (asked to open from outside while the order view holds this window's place, as its Sheet tab does: the window is
  // back at once, under the order view closing)
  /* The Library's moves (charm-nest-flow.js; Paul, 3 Oct: drag a sheet to a set, or approve one) reach the Make QR label and
     Include paths above without opening this window. Each throws, having put back what it changed, when it did not do it.
       joinInfo(id)         what the open run can do for the sheet now: { runHere, draft, dispatchSetId, can: { ok, byHand, reason }, split: [{ label, orders }] }
                            (sent: true on a sheet of a set already sent to the station: not runHere, yet it is one of the open run's pages, and `can` says whether it could
                            join the open set once the Library has taken it out of its committed set, Paul 10 Oct)
       joinSet(id, o)       the sheet of the open run joins its set with its QR label (Release as it stands, or Include for 10K / 14K);
                            o.split "all": the sheets it shares an order with join with it (the sheets of one order are always one set)
       takeOffOrder(o)      an order's pieces off its sheets with no window drawn (SharedOrders.removeFromSheet)
       holdKit              the Hold engine's hands (OrderHold, charm-nest-order-hold.js): offPlan, takeOff, room, fill, busy, word
       remakeLabel(id)      the QR label of a sheet in its set (or of its own) made again */
  const savedSheet = async id => { const r = await api("charmNestLibrary", { op: "getSheet", id }, { quiet: true, timeoutMs: 12000 }); if (!r.sheet) throw new Error("This sheet is no longer in the Library."); return r.sheet; };
  function joinInfo(id) {
    const sh = allSheets().find(p => p.sheetId === id), run = window.B && B.run;
    if (!sh || !run || !window.Gate) return null;
    const openSet = window.Sets && (Gate.newestOpenOf ? Gate.newestOpenOf(run.runId) : Sets.ofRun(run.runId).find(s => s.group === "dispatch" && !s.committedAt)), rose = sh.metal === "rose", plan = rose ? null : labelPlanOf({}, id);
    const runOpen = sh.runId === run.runId && !["complete", "abandoned"].includes(run.status) && Gate.modern(run.runId) && !sh.recalled, sent = runOpen && sentToStation(sh), runHere = runOpen && !sent;
    // a Rose Gold sheet joins a set by its own Cut Sheet press (the Library asks for its yes first); it is ready for that when its layout is saved and verified
    // (a sheet of a committed set was sent to the station: it joins the open run's set only after the Library took it out of its set. Then it is as ready as any other sheet that is full and saved: this is that test, ahead of the leaving)
    const spare = sent && !rose && !sh.roseCutAt && !sh.laserDoneAt && !busy(sh) && !sh.dirty && !!sh.persistedDone && sh.verification?.ok === true && (sh.placements || []).length > 0 && ["gold", "silver", "gold10k", "gold14k"].includes(sh.metal);
    // (Paul, 13 Oct: a partial GF or SS sheet, one that is not fully nested, joins no set by any drop: only the sheet window's own Make QR label, a person declaring it finished, completes it)
    const SRj = window.CharmNestSetRules, partial = !rose && ["gold", "silver"].includes(sh.metal) && !!SRj && SRj.isPartial(sh);
    const ok = !partial && (rose ? runHere && !sh.laserDoneAt && !busy(sh) && !sh.dirty && !!sh.persistedDone && sh.verification?.ok === true && (sh.placements || []).length > 0 && (!sh.setId || !!sh.draft) : spare || (!!plan && (plan.kind === "release" || plan.kind === "include")));
    const why = ok ? "" : partial ? `Not full yet${SRj.fillWords(sh)}: a partial sheet never joins a set.` : !runHere ? "It is not on a page of the open run." : sh.laserDoneAt || (sh.roseCutAt && sh.setId && !sh.draft) ? "It is already cut." : busy(sh) ? "It is still being nested or saved." : !sh.placements.length ? "No charms are placed on it." : !sh.verification?.ok ? "Its layout has not been verified yet." : !sh.persistedDone || sh.dirty ? "It is still being saved." : sh.setId && !sh.draft ? "It is already in a set." : "Nest and verify it first.";
    const split = ok && plan && plan.kind === "include" && Gate.splitWith ? Gate.splitWith(sh, true).map(x => ({ label: window.CharmNestSheetName ? CharmNestSheetName.name(x.sheet) : `${CODE[x.sheet.metal] || ""} Sheet ${x.sheet.page}`, orders: x.orders })) : [];
    // (a full Rose Gold sheet takes the rest of the metal whole: no Cut Sheet button, no line, no cut)
    const full = ok && rose ? !!(window.RoseStock && RoseStock.full ? RoseStock.full(sh) : sh.rosePlan && sh.rosePlan.full) : false;
    return { runHere, ...(sent ? { sent: true } : {}), draft: !!sh.draft, dispatchSetId: openSet ? openSet.setId : null, ...(Gate.openSets ? { openSetIds: Gate.openSets(run.runId).map(x => x.setId) } : {}), can: { ok, byHand: ok && !!plan && plan.kind === "release", reason: why }, split, ...(rose ? { rose: { full } } : {}) };
  }
  /** " (order 4181…: its Right piece is on GF Sheet 2)": which sheets, which orders and which ears a refused join is about ("" when nothing says). */
  function splitSay(partners) {
    try {
      const say = partners.map(x => {
        const lab = window.CharmNestSheetName ? CharmNestSheetName.name(x.sheet) : `${CODE[x.sheet.metal] || ""} Sheet ${x.sheet.page}`, sid = x.sheet.sheetId;
        return (x.orders || []).map(rid => {
          const ears = [...new Set((orderPieces(rid) || []).filter(p => p.nested && p.sheetId === sid && p.side).map(p => sideWord(p.side)))];
          return `order ${rid}: its ${ears.length ? ears.join(" and ") + " piece is" : "other piece is"} on ${lab}`;
        }).join("; ") || `a piece is on ${lab}`;
      }).join("; ");
      return say ? ` (${say})` : "";
    } catch (_) { return ""; }
  }
  async function joinSet(id, o = {}) {
    const sh = allSheets().find(p => p.sheetId === id), run = window.B && B.run, plan = labelPlanOf({}, id);
    if (!sh || !run || !plan || (plan.kind !== "release" && plan.kind !== "include")) throw new Error("This sheet cannot join a set from here: open it and press Make QR label");
    if (window.CharmNestSetRules && CharmNestSetRules.isPartial(sh) && ["gold", "silver"].includes(sh.metal)) throw new Error(CharmNestSetRules.partialWhy(sh));      // (Paul, 13 Oct: a drop never releases a partial sheet into a set)
    // sheets that share an order go into the same set (Paul, 5 Oct): the sheets it shares one with come in with it, or none does
    const partners = plan.kind === "include" && Gate.splitWith ? Gate.splitWith(sh, true) : [];
    if (partners.length && o.split !== "all") throw new Error(`An order on this sheet is also on a sheet that is not in the set${splitSay(partners)}: the sheets of one order go into the set together, so it needs all of them`);
    // (Paul, 12 Oct: a run holds several open sets, the ones that have formed beside the one that is forming: the set a person drops the sheet on takes it, formed or not; a New set drop is left to the run's assembly)
    const hand = !o.newSet && o.setId && Gate.openSets ? Gate.openSets(run.runId).find(x => x.setId === String(o.setId)) : null;
    if (hand) sh.handSet = hand.setId;
    try { await doLabel(plan, null, sh, [sh, ...partners.map(x => x.sheet)], run); } finally { delete sh.handSet; }
  }
  /** Take an order's pieces off its sheets with no window drawn (the shared-orders window calls this through
   *  SharedOrders.removeFromSheet; Paul, 5 Oct: an order that ties two sheets together can be put on hold or cancelled from
   *  there). The same steps as the sheet window's Take off, one change at a time:
   *    { orderId, sheetId, mode: "hold" | "cancel", by, note, scope: "order" | "sheet" }
   *  scope "order" (default): the whole order comes off every sheet not cut yet; scope "sheet": only its pieces on that
   *  sheet (a line comes off whole), on hold; an order is cancelled whole, never in part. A piece on a cut sheet, a set
   *  sent to the station, or a sheet this sorter does not hold stays, and is named with the reason.
   *  Resolves { ok, error?, mode, scope, removed: [{ id, sku, where }], stayed: [{ id, sku, where, why }] }. */
  /* (TAKEOFFSOLID G2, Paul, 15 Nov 2026: "make sure it's absolutely rock solid ... between the cloud and all the computers"): pieces another computer took off (the run's lines say so: CharmNestRunFollow.applyOthers) leave the sheets
     THIS computer carries, in memory: charms, places, rejects, backs; the rest stay where they are (Orders.keepRest). Nothing is marked dirty and nothing is written: the computer that took them off writes the sheet
     and this copy then matches it. A sheet at work (nesting, saving, a take-off running here) or cut is left to the conflict reload (TAKENRELOAD). Returns { dropped, left: [sheetIds left to the reload] }. */
  function dropTakenOff(idList) {
    const ids = new Set((idList || []).map(String)), out = { dropped: 0, left: [] };
    if (!ids.size) return out;
    for (const sh of allSheets()) {
      if (!sh || !Array.isArray(sh.charms) || sh.followed || !sh.charms.some(c => ids.has(String(c.poolId)))) continue;
      if (+sh.laserDoneAt > 0 || +sh.roseCutAt > 0) continue;
      if (busy(sh) || W.flow || sh.dirty || sh.saveOwed || sh._rebuilding) { out.left.push(sh.sheetId); continue; }
      const gone = sh.charms.filter(c => ids.has(String(c.poolId)));
      sh.charms = sh.charms.filter(c => !ids.has(String(c.poolId)));
      sh.placements = (sh.placements || []).filter(p => sh.charms.some(c => c.id === p.id));
      sh.rejects = (sh.rejects || []).filter(id => sh.charms.some(c => c.id === id));
      if (Array.isArray(sh.feedWait)) sh.feedWait = sh.feedWait.filter(id => sh.charms.some(c => c.id === id || c.poolId === id));
      if (sh.backPool) sh.backPool = sh.backPool.filter(b => !ids.has(String(b.poolId)));
      try { Orders.keepRest(sh); } catch (_) {}
      try { computeSaturation(sh); renderCard(sh); } catch (_) {}
      out.dropped += gone.length;
      try { agent({ metal: sh.metal, run: sh.runId }, "POOL", `${gone.length} piece${gone.length === 1 ? "" : "s"} taken off ${sheetName(sh)} on another computer; the rest stay where they are`); } catch (_) {}
    }
    return out;
  }
  async function takeOffOrder(o) {
    o = o || {};
    if (window.CNViewer && CNViewer.on()) {   // (CLOUDDRIVE build step 14, C2: in mode "on" a take-off is a press the cloud acts on: takeOffAsk)
      // (ITEM 1, Paul 21 Nov 2026: Cancel Order on a staff computer said "its cancel is recorded" and recorded nothing: the record this page's own path keeps goes with it; CNViewer sends it)
      if (o.mode !== "cancel" || o.cancelRec) return CNViewer.takeOff(o);
      const rid = String(o.orderId || "").replace(/\D/g, ""), who = String(o.by || whoAmI() || "").trim();
      let sheets = ""; try { sheets = listWhere(offPlan({ rid }, true, null, "cancel").ok.filter(x => x.sh)); } catch (_) { sheets = ""; }
      return CNViewer.takeOff(Object.assign({}, o, { by: who, cancelRec: rid && who ? cancelRecOf(rid, { who, note: String(o.note || "").trim(), sheets, at: Date.now() }) : null }));
    }
    const rid = String(o.orderId || ""), sheetId = String(o.sheetId || ""), mode = o.mode === "cancel" ? "cancel" : "hold", scope = o.scope === "sheet" ? "sheet" : "order";
    const who = String(o.by || whoAmI() || "").trim(), note = String(o.note || "").trim();
    const no = error => ({ ok: false, error, mode, scope, removed: [], stayed: [] });
    if (!rid) return no("No order was given.");
    if (!window.B || !window.Orders || !window.Pool) return no("The sorter is not ready yet; try again in a moment.");
    if (!who) return no("A name is needed for the record.");
    if (scope === "sheet" && mode === "cancel") return no("An order is cancelled whole; take its pieces off this sheet to put them on hold.");
    if (scope === "sheet" && !sheetId) return no("No sheet was given.");
    if (W.flow) return no(`One change at a time: ${W.flow.title.charAt(0).toLowerCase() + W.flow.title.slice(1)} is still running.`);
    let only = null;
    if (scope === "sheet") {
      only = new Set();
      const page = allSheets().find(p => p.sheetId === sheetId);
      if (page) for (const c of page.charms) if (c.poolId && ridOf(c) === rid) only.add(c.poolId);
      for (const [id, pr] of B.pool.rows) if (pr.sheetId === sheetId && String(pr.orderId) === rid && !["abandoned", "superseded"].includes(pr.state)) only.add(id);
      if (!only.size) return no(`Order ${rid} has no pieces on that sheet.`);
    }
    const plan = offPlan({ rid }, scope === "order", only, mode), opt = { then: mode, note, headless: true };
    const stayed = plan.stay.map(x => ({ id: x.id, sku: x.sku, where: x.where, why: x.why }));
    // (a piece of a pair or a group also says its side and its group; any other piece is exactly { id, sku, where })
    const pairBits = id => { const g = (plan.groups || []).find(z => z.items.some(i => i.id === id)), sd = g ? pairSideOf(id, rid) : null; return Object.assign({}, g ? { group: g.key } : null, sd ? { side: sd } : null); };
    const removed = plan.ok.map(x => Object.assign({ id: x.id, sku: x.sku, where: x.where }, pairBits(x.id)));
    try {
      if (plan.ok.length) await takeOff(plan, opt, who);
      else if (mode === "cancel") { if (!(await cancelOnly(rid, opt, who))) return no("The order could not be cancelled."); }
      else return Object.assign(no(plan.stay.length ? `Nothing of order ${rid} can come off: ${plan.stay.map(x => `${x.sku || "a piece"} on ${x.where} (${x.why})`).join("; ")}.` : `Order ${rid} has nothing to take off.`), { stayed });
    } catch (e) { return Object.assign(no(String(e && e.message || e)), { stayed }); }
    if (W.dlg && W.dlg.open && W.rec) { try { open2(W.id); } catch (_) {} }   // (a sheet window left open shows the sheet as it is saved now)
    return { ok: true, mode, scope, removed: plan.ok.length ? removed : [], stayed };
  }
  async function remakeLabel(id) {
    const sh = allSheets().find(p => p.sheetId === id), run = window.B && B.run, rec = await savedSheet(id), plan = labelPlanOf(rec, id);
    if (!plan || (plan.kind !== "relabel" && plan.kind !== "own")) throw new Error("The QR label cannot be made from here: open the sheet and press Make QR label");
    await doLabel(plan, rec, sh, [sh], run);
  }
  /* ── Hold, the whole order (charm-nest-order-hold.js; Paul, 5 Oct): this window's own Take off and Fill the freed room, with no
     window drawn. Nothing here is new machinery: takeOff (headless, as takeOffOrder uses it) takes the pieces off, the freed
     room is found with the same collision grid as the window's suggestions (suggest), and each order moves in with the same
     verified, restart-safe moveIn. The engine drives them one change at a time and tells what it sees. ── */
  const holdKit = (() => {
    const word = sh => sheetWord(sh.sheetId, sh.fileBase, sh);
    // a sheet the freed room can go to (the window's fillTarget, for any sheet): it still holds a piece, it is not Rose Gold (its
    // green line decides), not cut, recalled or sent
    const fillable = sh => !!sh && allSheets().includes(sh) && !!sh.sheetId && sh.placements.length > 0 && sh.metal !== "rose" && !sh.rosePlan && !sh.roseProtected && !sh.roseCutAt && !sh.recalled && !sh.laserDoneAt && !sentToStation(sh) && !!SV() && !!SV().makeSheetGrid;
    // "a newer sheet": a later page of the same metal (its orders are the later ones, and it is the one still filling)
    const newer = (src, target) => src.metal === target.metal && (src.draftOrder != null && Number.isFinite(+src.draftOrder) ? +src.draftOrder : +src.page || 0) > (target.draftOrder != null && Number.isFinite(+target.draftOrder) ? +target.draftOrder : +target.page || 0);   // (SHEETSLIST: the order the person chose)
    // the orders that can fill a spot, in line: the ones waiting (nothing of them placed) first, oldest first, then an order from a
    // newer sheet still filling (movableFrom keeps cut, recalled, sent, released and held-in-a-set sheets out), oldest first
    function candidates(target, skip, avoid, only) {
      // (avoid: sheets the Hold still has to take pieces off: nothing is taken from them, so they never end up holding one order)
      // (an order in Review is paused wherever it sits: it never fills a spot, and is never taken off its sheet to do so)
      const inReview = rid => { try { return !!(window.CharmNestReviewHold && window.CharmNestReviewHold.inReview(rid)); } catch (_) { return false; } };
      const all = candidatesFor(target).filter(k => !skip.has(k.rid) && !inReview(k.rid) && ![...k.srcs].some(src => avoid.has(src.sheetId)));
      // (CLOUDALL C4, Paul 13 Nov 2026: "The Take of Sheet function is not working. Remember, only the actual charm selected should be removed ... replaced from a draft sheet with a piece that fits ... only from a single piece order"; "It doesn't matter which computer is doing that"): a single charm's spot takes only a piece of a ONE-PIECE order that sits on a DRAFT sheet
      if (only === "draftSingle") { const pieces = k => (window.Orders ? Orders.rows() : []).filter(r => String(r.order.receiptId) === k.rid && r.state !== "gone").reduce((n, r) => n + Math.max(1, (r.poolIds || []).length), 0); return all.filter(k => !k.waiting && k.pieces.length === 1 && pieces(k) === 1 && [...k.srcs].every(src => src.draft && !src.releaseFull)).map(k => Object.assign(k, { source: "draftSheet" })); }
      return all.filter(k => k.waiting).map(k => Object.assign(k, { source: "waiting" }))
        .concat(all.filter(k => !k.waiting && [...k.srcs].every(src => newer(src, target))).map(k => Object.assign(k, { source: "newerSheet" })));
    }
    // the spots pieces leave, as the window keeps them for a sheet (FREED); `without` draws them from the pieces still on it
    function ghostsOf(target, without) {
      const out = [];
      for (const c of target.charms) {
        if (!without.has(c.poolId)) continue;
        const p = target.placements.find(q => q.id === c.id); if (!p) continue;
        out.push({ x: { id: c.id, c, gone: true, p: { cxPt: p.cxPt, cyPt: p.cyPt, angle: p.angle || 0, scale: p.scale || 1, wPt: p.wPt || c.widthPt || 20, hPt: p.hPt || c.heightPt || 20 } }, rid: ridOf(c), sku: c.sku || c.name, at: Date.now(), t0: 0 });
      }
      return out;
    }
    /** The orders that fill the freed room of one sheet, planned like the window's suggestions (suggest), headless.
     *  o.without: poolIds not off the sheet yet (planned as if they were); o.skip: orders never taken in; o.budgetMs; o.stop() */
    async function room(target, o = {}) {
      const empty = { list: [], spots: 0, filled: 0 };
      if (!SV() || !SV().makeSheetGrid) return empty;
      const without = o.without && o.without.size ? o.without : null, skip = new Set((o.skip || []).map(String));
      const virt = !without ? target : Object.assign({}, target, { charms: target.charms.filter(c => !without.has(c.poolId)), placements: target.placements.filter(p => { const c = target.charms.find(z => z.id === p.id); return c && !without.has(c.poolId); }) });
      const all = o.ghosts || (without ? ghostsOf(target, without) : (FREED.get(target.sheetId) || []));
      if (!all.length) return empty;
      const G = plateGrid(virt), ghosts = all.filter(g => { const f = takenOf(g, G, virt); return f == null || f < TAKEN; }), boxes = roomBoxes(ghosts);
      if (!ghosts.length) return empty;
      const cands = candidates(target, skip, new Set(o.avoid || []), o.only);
      if (!cands.length) return { list: [], spots: ghosts.length, filled: 0 };
      let last = performance.now();
      const breathe = async () => { if (performance.now() - last > 12) { await pause(0); last = performance.now(); } if (o.stop && o.stop()) throw new Error("stale"); };
      const area = b => (b.x1 - b.x0) * (b.y1 - b.y0), t0 = performance.now(), budget = o.budgetMs || 12000;
      const open = new Set(boxes.map(b => b.i)), planned = new Set(), list = [];
      let grid = G.grid;
      for (const k of cands) {
        if (!open.size || list.length >= 40 || performance.now() - t0 > budget) break;
        const rest = boxes.filter(b => open.has(b.i));
        if (k.area > rest.reduce((n, b) => n + area(b), 0) * 1.6) continue;
        // a saved sheet is never emptied by a move, counting the orders planned before this one
        if ([...k.srcs].some(src => src.sheetId && src.placements.length && src.placements.every(p => planned.has(p.id) || k.pieces.some(z => z.src === src && z.c.id === p.id)))) continue;
        const got = await fitOrder(k, Object.assign({}, G, { grid }), rest, breathe);
        if (!got) continue;
        grid = got.grid; for (const s of got.spots) planned.add(s.c.id);
        const Gn = Object.assign({}, G, { grid });
        for (const b of rest) { const f = takenOf(ghosts[b.i], Gn, null); if (f == null ? got.spots.some(s => s.bi === b.i) : f >= TAKEN) open.delete(b.i); }
        list.push({ k, spots: got.spots, source: k.source });
      }
      return { list, spots: ghosts.length, filled: ghosts.length - open.size };
    }
    /** The planned orders go in one after another into the freed room of a sheet, each its own verified move (moveIn). A move
     *  that does not go through stops the rest (they stay where they are). hooks: from(item), placed(item), skipped(item, error). */
    async function fill(target, who, hooks = {}) {
      const p = await room(target, { skip: hooks.skip, avoid: hooks.avoid, stop: hooks.stop, budgetMs: hooks.budgetMs, only: hooks.only });
      const placed = [];
      for (const item of p.list) {
        if (!fillable(target)) break;
        let ok = false, err = null;
        try { if (hooks.from) await hooks.from(item); ok = await moveIn(item.k, item.spots, target, who, { headless: true }); } catch (e) { err = e; }   // (from may refuse the move: it throws)
        if (!ok) { if (hooks.skipped) hooks.skipped(item, err || new Error("another change is running")); break; }
        placed.push(item); if (hooks.placed) hooks.placed(item);
      }
      return { planned: p.list.length, placed: placed.length, spots: p.spots, filled: p.filled };
    }
    return {
      busy: () => !!W.flow, word, fillable, room, fill, ghostsOf, newer, flow: () => (W.flow ? W.flow.title : ""),
      // one sheet written again as it now stands, verified and saved (what a save that failed, or a reload, left unwritten); nothing drawn. false: still saving
      rewrite: sh => rewritePage(sh, stepOf(`Rewriting ${word(sh)}`), () => {}),
      // what becomes of the whole order: the pieces that come off (ok, each with its sheet) and those that stay (stay, with a kind:
      // cut · sent · unloaded · last · together). The window's pool cache for the order is dropped first: it is only a cache.
      offPlan: rid => { W.pools.delete(String(rid)); return offPlan({ rid: String(rid) }, true); },
      // the pieces off, headless, one change at a time (as the shared-orders window's Take off does)
      takeOff: (plan, who, note) => takeOff(plan, { then: "hold", note: note || "", headless: true, noFill: true }, who),   // (REFILL: Hold fills by itself, holdKit.fill)
      freed: sheetId => (FREED.get(sheetId) || []).length,
      // (PAIR, Paul 26 Oct 2026: the set's own repair, Gate.unpair) an order's pieces moved off the sheets that hold them onto `target`, headless, the move this window makes (moveIn: each sheet they leave
      //  written as it stands, every other charm pinned where it is; the target nests them; labels made again; both saved sheets and the piece records read back). k = { rid, pieces:[{ c, src, placed }] };
      //  o.guard(sheet) -> why it may not give or take them now ('' to go). → true, or false when another change is running; throws with the reason when it stopped (the pieces are put back)
      move: (k, target, who, o = {}) => { const kk = Object.assign({ srcs: new Set(k.pieces.map(z => z.src)) }, k); return moveIn(kk, kk.pieces.map(z => ({ c: z.c, src: z.src, cxPt: 0, cyPt: 0, angle: 0 })), target, who, { headless: true, free: true, guard: o.guard }); },
    };
  })();
  // (LOCAL, 28 Oct 2026: the window's own elements, about 1,300, are made while the page is idle after it loads, not by the first opening: a sheet opened first after a reload is drawn as quickly as the next)
  // (and the index of the Library's sheets by order and piece that its orders list reads, OrderPieces, is made then too, once the Library's rows are on the page)
  // (LOCAL: and the sheets opened last on this computer, with their designs, are read into memory: the next of them opened is drawn with no wait for the disk)
  try { (window.requestIdleCallback || (f => setTimeout(f, 1500)))(() => { try { build(); } catch (_) {} try { if (window.OrderPieces && OrderPieces.of && (S.library.rows || []).length) OrderPieces.of("0"); } catch (_) {}
    try { const St = window.CharmNestStore; if (St && St.warm && window.Pool && Pool.warmKept) St.ready().then(() => St.warm("sheetFull", 8)).then(recs => { for (const r of recs) for (const s0 of r.sources || []) if (s0 && s0.pool && s0.path && s0.hash) Pool.warmKept(s0.path, s0.hash); }).catch(() => {}); } catch (_) {} }, { timeout: 5000 }); } catch (_) {}
  /* SAVEDNOW (Paul, 24 Nov 2026): a piece saved in the Charm Editor is drawn at once in the window it was opened from */
  document.addEventListener("cn-charm-saved", e => { let n = 0; for (const id of (e.detail && e.detail.poolIds) || []) { const x = W.byPool && W.byPool.get(String(id)), c = window.CharmNestSavedCharms && CharmNestSavedCharms.get(String(id)); if (x && c) { x.c = Object.assign({}, c, { id: x.id, poolId: x.poolId }); n++; if (W.sel === x) { const cv = W.el && W.el.detail && W.el.detail.querySelector(".swThumb"); if (cv) tryDo(() => drawThumb(cv, x)); } } } if (n && W.rec && W.geom) { tryDo(paintBase); tryDo(() => paintFx()); } });
  window.SheetWin = { remakeLabel, joinSet, joinInfo, takeOffOrder, dropOrder, dropTakenOff, holdKit, refreshRecord, heldOf, orderLetGo, mcUses: id => !!(MC.on || MC.claiming) && (MC.id === id || (MC.sh && MC.sh.sheetId === id) || !!(W.mcLive && W.mcLive.has(id))), /* (SHEETLIVE: a sheet Manual Control holds now is never built again under it) */ open: (id, opts) => { if (W.away) comeBack(W.away, { ms: 0 }); return open(id, opts); }, close, isOpen: () => !!(W.dlg && W.dlg.open), current: () => W.id, drawOrder, cardBack, armBack, pieceBase, _W: W };
  /* ── the sheet hop (charm-nest-sheet-hop.js; Paul, 18 Oct 2026: on 10K and 14K sheets a person drags a charm onto the next or previous sheet
     of its metal): this window's own pieces for it, nothing new. The move itself is moveIn (o.hop: pinned where it was put, the hop's own
     guards), the room is the window's collision grid (plateGrid / variantOf: real outlines and the run's clearance). W.hop, set while a charm
     is held, keeps the window's follow from reading the sheet again under the hand. (Set after the export: tests that slice the module up to
     it run without it.) ── */
  window.SheetWin.hopKit = {
    W, offNow, open: (id, o) => open(id, o), switchSheet, plateGrid,
    variantOf: (c, angle, clr, size) => size == null || size === 1 ? variantOf(c, angle, clr) : mcVariant(c, angle, size, clr),
    hopPose: (c, p, q) => {
      const size = c.frozen ? 1 : q?.size ?? mcPlacedSize(c, p);
      return { ...p, ...q, size, scale: mcPlacedScale(c, p, size) };
    }, toPlate, hitPt, whoAmI, needName, note: swNote, paintFx, tip,
    moveIn: (k, spots, target, who, o) => moveIn(k, spots, target, who, Object.assign({}, o || {}, { hop: true })),
    // (MANUALHOP: the move made at once on the live sheets, its save in the background; hopState() for the tests)
    moveNow: (k, spots, target, who, o) => moveNow(k, spots, target, who, o || {}), hopState: () => ({ pending: HOP.pending, saving: HOP.pending > 0, owed: MC.on ? [...MC.owed].map(sh => sh.sheetId) : [], writing: HOP.writing.size }),   // (writing: MOVEINSTANT, the sheets written as they stand in the background)
    // (OWEDFILES, Paul 9 Nov 2026: sheets whose record still owes its files after a reload, a move saved but the page closed before they were written: written as they stand now)
    writeOwed: sheets => writeOwed(sheets, null, true),
    word: sh => sheetWord(sh.sheetId, sh.fileBase, sh), ridOf, rowsOfOrder, busy, sheetWorking, sentToStation, flow: () => (W.flow ? W.flow.title : ""),
    laserCut: sh => laserCut(sh), goldOpen: (list, o) => goldOpen(list, o || {}),   // (GOLDEDIT, Paul 27 Oct 2026: a 10K / 14K sheet's one lock, and its line given up before a move)
    cancelled: rid => { try { return Cancelled.has(String(rid)); } catch (_) { return false; } }, back: () => backFace(),
    // (with Manual Control on, the charm in hand is its selection, not the piece view's, and a charm it moved is drawn where it was put, not saved yet)
    selected: () => (MC.on ? MC.sel : W.sel) || null, manualPose: id => (MC.on && MC.id === W.id && MC.edits.get(id)) || null
  };
})();

/* Charm Nest · the Library turned over (Paul, 28 Sep 21:22: "add the back engraving view … to all places where a sheet is
   visible … I should be able to see the backings everywhere").
   One Front | Back · engraving switch in the Library's bar turns every sheet card at once, each with the sheet view's own
   flip, one after another; each card carries the same small switch on its picture to turn it alone. The back is the sheet
   window's own drawing (SheetWin.drawOrder, bare: the sheet's box at true scale, no rulers): mirrored as the laser sees
   it, every charm's own engraving in full ink, a charm with none a plain outline, nothing laid over it.
   Nothing is read until a card is turned and in view; then one sheet is read at a time (its record carries its backs), a
   small spinner on the card while it comes, and what is drawn is kept for the next time the card is turned or rebuilt. */
(() => {
  "use strict";
  const L = { face: "front", own: new Map(), drawn: new Map(), queue: [], busy: false, io: null, mo: null, frame: 0 };
  const still = () => matchMedia("(prefers-reduced-motion: reduce)").matches;
  const EASE = "cubic-bezier(.2,.8,.2,1)", MAX_KEPT = 40;
  const CSS = `
#libFace{flex:0 0 auto;margin-left:auto}
#libFace button{white-space:nowrap}
.libCard .pvTurn{display:block;position:relative;border-radius:8px}
.libCard .pvTurn>img.pv{display:block}
.libCard .pvBack{position:absolute;inset:0;box-sizing:border-box;border:1px solid var(--line2);border-radius:8px;background:var(--card2);overflow:hidden;visibility:hidden}
.libCard .pvTurn.back>.pvBack{visibility:visible}
.libCard .pvTurn.back>img.pv{visibility:hidden}
.libCard .pvBack canvas{display:block;width:100%;height:100%}
.libCard .pvBack .pvNote{position:absolute;inset:0;display:grid;place-items:center;font:11px var(--sans);color:var(--ink45)}
.libCard .pvSpin{position:absolute;left:7px;top:7px;z-index:1;width:11px;height:11px;border:2px solid var(--line);border-top-color:var(--gold2);border-radius:50%;animation:lbSpin .8s linear infinite;background:var(--card)}
@keyframes lbSpin{to{transform:rotate(360deg)}}
.libCard .pvFace{position:absolute;right:6px;bottom:6px;z-index:2;opacity:0;transform:translateY(3px);transition:opacity .18s ease,transform .18s ${EASE};box-shadow:0 1px 4px rgba(30,26,20,.14)}
.libCard:hover .pvFace,.libCard:focus-within .pvFace{opacity:1;transform:none}
.libCard .pvFace button{padding:1px 7px;font-size:10px}
@media (hover:none){.libCard .pvFace{opacity:1;transform:none}}
@media (prefers-reduced-motion:reduce){.libCard .pvFace,.libCard .pvSpin{transition:none;animation:none}}`;

  const faceOf = id => L.own.get(id) || L.face;
  const cards = () => [...document.querySelectorAll("#libView .libCard[data-id]")];
  // a card is drawn again when its sheet was saved since (the Library's row carries when)
  const keyOf = id => { const St = typeof S !== "undefined" ? S : window.CN && CN.S, r = St && St.library && (St.library.rows || []).find(x => x.id === id); return id + "|" + ((r && r.updatedAt) || 0); };
  const segHtml = (face, big) => `<button type="button" data-face="front" class="${face === "front" ? "on" : ""}" aria-pressed="${face === "front"}"${big ? "" : ' title="The front of this sheet"'}>Front</button><button type="button" data-face="back" class="${face === "back" ? "on" : ""}" aria-pressed="${face === "back"}" title="${big ? "Turn every sheet over: each charm's own back engraving, mirrored as the laser sees it" : "Turn this sheet over: each charm's own back engraving"}">${big ? "Back · engraving" : "Back"}</button>`;
  const mark = (seg, face) => seg && seg.querySelectorAll("[data-face]").forEach(b => { const on = b.dataset.face === face; b.classList.toggle("on", on); b.setAttribute("aria-pressed", on ? "true" : "false"); });

  function bar() {
    const b = document.querySelector("#libView > .libBar"); if (!b || b.querySelector("#libFace")) return;
    const seg = document.createElement("div"); seg.className = "owSeg"; seg.id = "libFace"; seg.setAttribute("role", "group"); seg.setAttribute("aria-label", "Side of the sheets");
    seg.innerHTML = segHtml(L.face, true);
    seg.addEventListener("click", e => { const x = e.target.closest("[data-face]"); if (x) turnAll(x.dataset.face); });
    b.appendChild(seg);
    // (the engraving font in idle time, so no card's turn waits on it; a card reads its own record when it is turned)
    if (window.SheetWin && SheetWin.armBack) SheetWin.armBack(seg, null);
  }
  /** A card's picture in a turning box: the saved picture (front), the drawn back over its same box, and its own switch. */
  function prep(card) {
    if (card._lb && card._lb.turn.isConnected) return card._lb;
    const img = card.querySelector("img.pv"); if (!img) return null;
    const turn = document.createElement("span"); turn.className = "pvTurn";
    img.before(turn); turn.appendChild(img);
    // the back takes the picture's own frame: its padding (the rest of the 100 × 50 mm frame) and tray, so the sheet's
    // content box is the same millimetres on both sides
    const back = document.createElement("div"); back.className = "pvBack"; back.setAttribute("aria-hidden", "true");
    back.setAttribute("style", img.getAttribute("style") || ""); back.style.aspectRatio = "auto";
    const sw = document.createElement("div"); sw.className = "owSeg pvFace"; sw.setAttribute("role", "group"); sw.setAttribute("aria-label", "Side of this sheet");
    sw.innerHTML = segHtml(faceOf(card.dataset.id), false);
    sw.addEventListener("click", e => { e.stopPropagation(); const x = e.target.closest("[data-face]"); if (x) turnOne(card, x.dataset.face); });
    turn.append(back, sw);
    card._lb = { turn, back, sw, id: card.dataset.id, spin: null };
    if (L.io) L.io.observe(card);
    return card._lb;
  }
  function spin(lb, on) {
    if (on && !lb.spin) { lb.spin = document.createElement("span"); lb.spin.className = "pvSpin"; lb.spin.title = "Reading this sheet's back engraving…"; lb.turn.appendChild(lb.spin); }
    else if (!on && lb.spin) { lb.spin.remove(); lb.spin = null; }
  }
  /** The side a card shows, at once (no turn): the back asked for when it is not drawn yet. */
  function setFace(card, face) {
    const lb = prep(card); if (!lb) return;
    lb.turn.classList.toggle("back", face === "back"); mark(lb.sw, face);
    if (face === "back") want(card);
  }
  function want(card) {
    const lb = prep(card); if (!lb) return;
    const id = lb.id, kept = L.drawn.get(id);
    if (kept && kept.key === keyOf(id)) {
      if (kept.cv.parentElement !== lb.back) { lb.back.replaceChildren(kept.cv); if (kept.info) try { kept.info.redraw(); } catch (_) {} }
      if (kept.pending) spin(lb, true);
      return;
    }
    if (card._lbIn && !L.queue.includes(card)) { L.queue.push(card); pump(); }
  }
  /** One sheet at a time, only for a card still turned and still in view: a Library of hundreds is never a burst of reads. */
  async function pump() {
    if (L.busy) return;
    let card; while ((card = L.queue.shift()) && !(card.isConnected && card._lbIn && faceOf(card.dataset.id) === "back")) {}
    if (!card || !window.SheetWin || !SheetWin.drawOrder) return;
    const lb = prep(card); if (!lb) return pump();
    const id = lb.id, key = keyOf(id), cv = document.createElement("canvas"), kept = { cv, key, info: null, pending: true };
    L.busy = true; L.drawn.set(id, kept); lb.back.replaceChildren(cv);
    const spinning = () => { for (const c of cards()) if (c.dataset.id === id && c._lb) spin(c._lb, kept.pending || kept.waiting); };
    spinning();
    try {
      kept.info = await SheetWin.drawOrder(cv, id, "", { back: true, bare: true, onWait: t => { kept.waiting = !!t; spinning(); } });
    } catch (e) {
      L.drawn.delete(id);
      const n = document.createElement("span"); n.className = "pvNote"; n.textContent = "The back could not be read"; n.title = String((e && e.message) || e || ""); lb.back.replaceChildren(n);
    } finally {
      kept.pending = false; spinning(); L.busy = false;
      while (L.drawn.size > MAX_KEPT) L.drawn.delete(L.drawn.keys().next().value);
      setTimeout(pump, 40);
    }
  }
  /** Front | Back on one card: its picture turns to its edge, is shown from the other side, and turns back. */
  // one turn at a time per card (Motion.turner): a press while it turns is taken up by that turn — it comes round on the
  // side asked for last — never a second turn started over the first
  function turnCard(card, face, delay) {
    const lb = prep(card); if (!lb) return;
    const shown = () => lb.turn.classList.contains("back") ? "back" : "front";
    if (!(lb.t && lb.t.busy()) && shown() === face) return setFace(card, face);
    if (face === "back") want(card);   // asked for as the turn starts, so the drawing is on its way while it turns
    mark(lb.sw, face);
    if (!window.Motion || !Motion.turner) return setFace(card, face);
    if (!lb.t) lb.t = Motion.turner({ el: () => lb.turn, shown, paint: f => setFace(card, f), still: () => still() || !card._lbIn, persp: "perspective(900px) " });
    lb.t.ask(face, delay || 0);
  }
  function turnOne(card, face) {
    const id = card.dataset.id; if (face === L.face) L.own.delete(id); else L.own.set(id, face);
    turnCard(card, face, 0);
  }
  /** The Library's switch: every card turns, those in view one after another (top left first), the rest at once. */
  function turnAll(face) {
    L.face = face; L.own.clear(); mark(document.getElementById("libFace"), face);
    const all = cards(), seen = all.filter(c => c._lbIn).map(c => ({ c, r: c.getBoundingClientRect() })).sort((a, b) => (a.r.top - b.r.top) || (a.r.left - b.r.left));
    L.queue = [];
    seen.forEach(({ c }, i) => turnCard(c, face, Math.min(i * 45, 540)));
    for (const c of all) if (!c._lbIn) turnCard(c, face, 0);   // (out of sight: at once, or taken up by a turn still going)
  }
  /** New cards (a search, a refresh, the Sets view) come in on the side the Library shows. */
  function sync() {
    L.frame = 0; bar();
    for (const c of cards()) { const had = c._lb && c._lb.turn.isConnected; if (prep(c) && !had) setFace(c, faceOf(c.dataset.id)); }
  }
  const schedule = () => { if (!L.frame) L.frame = requestAnimationFrame(sync); };
  function mount() {
    if (!document.getElementById("libView")) return;
    if (!document.getElementById("libBackCss")) { const s = document.createElement("style"); s.id = "libBackCss"; s.textContent = CSS; document.head.appendChild(s); }
    L.io = window.IntersectionObserver ? new IntersectionObserver(es => {
      for (const e of es) { const c = e.target; c._lbIn = e.isIntersecting; if (c._lbIn && faceOf(c.dataset.id) === "back") want(c); }
    }, { rootMargin: "120px 0px" }) : null;
    // (its own turning boxes, canvases and spinners are not new cards)
    L.mo = new MutationObserver(list => { if (list.some(m => m.addedNodes.length && !(m.target.closest && m.target.closest(".pvTurn")))) schedule(); });
    L.mo.observe(document.getElementById("libView"), { childList: true, subtree: true });
    sync();
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", mount, { once: true }); else mount();
  window.LibraryBacks = { turnAll, face: () => L.face, faceOf, _L: L };
})();
