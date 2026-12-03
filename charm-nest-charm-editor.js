/* charm-nest-charm-editor.js — THE CHARM EDITOR: one charm, its front and its back, every layer in reach (Paul, 27 Oct 2026: "The user needs full control similar to
 * Adobe Illustrator ... over each individual layer contained on any charm ... the ability to individually select and fully manipulate (size, position, rotation,
 * deletion, copy, paste, add/remove text, etc.) each layer of engravings and cut lines, outlines ... e.g. add a date inside a given calendar day square and update the
 * month name located on top of the calendar charm. This means the user needs to be able to zoom into a given charm while maintaining full vector file details and have
 * very fine and accurate control when adding text ... a watered-down version of Adobe Illustrator ... this is already a crowded interface ... I really like the UI and
 * the cleanliness of the UI design of the studio and I would like to replicate this design and functionality as much as possible ... wherever we can borrow a given
 * implementation, take it from the studio and adapt it ... I really liked the design of the icons, work area, etc.").
 *
 * This file is the EDITOR ONLY: a full-window workspace over the page that edits plain data and hands plain data back. It saves nothing, writes no laser file and
 * knows nothing of jobs, pools or sheets; the caller turns the result into records and files. Loads in the page (window.CharmEditor) and in node (module.exports, the
 * model only: node has no page to open a workspace on).
 *
 *   CharmEditor.open(opts) -> Promise<result | null>       null when the person cancels (Cancel, the ×, Esc with nothing selected); asked first when there are changes
 *     opts.title, opts.subtitle      "CALENDAR 86188 · SS" / "order 4213955608 · piece 2 of 3"
 *     opts.faces                     { front?: FaceDoc, back?: FaceDoc }     opts.startFace 'front' | 'back'
 *     opts.faceNames                 { front, back } the tab names (EARTABS, Paul 2 Dec 2026: an earring pair opens as 'Left' / 'Right', one earring on each tab); default Front / Back
 *     opts.linkFaces                 false: the two tabs are two charms (an earring pair), so a cut line changed on one is never made on the other (SHAREDSHAPE is for the faces of ONE charm)
 *     opts.fonts                     [{ key, name }]                         the first is the default for new text
 *                                    (CETEXT, Paul 28 Oct 2026: "I also don't see a way to change the text style and font style and alphabet style inside the charm editor") a font may
 *                                    also say { family (a CSS font-family: its name in the Font menu is drawn in the font itself, as the engraving card's drop-down draws it), kind ("cursive",
 *                                    "script" ...: said beside its name), bold (false: the family has no heavier cut, so Bold is off for it), caps (true: capitals only) }
 *     opts.textToPaths(text, fontKey, sizePt, { align, lineGap, bold, italic, smallCaps }) -> { subpaths, bbox:[x0,y0,x1,y1] }   (CETEXT: the style the text asks for; an engine
 *                                    that knows none of them draws the words plain)
 *                                    the app's font engine: outlines in pt, y down, the anchor (start of the first baseline for 'left') at 0,0. Without it the
 *                                    editor uses CharmEditor.builtinTextToPaths, a plain single-stroke stand-in (for tests and for a page with no font engine)
 *     opts.lockRoles                 default ['cut']: items of these roles open locked (the Layers panel unlocks them); the lock the editor adds is not a change
 *     opts.back                      { label, title, run(result) } (DESIGN & ENGRAVE, Paul 28 Oct 2026: "accessible from the back engraving modal and vice versa from the charm editor back
 *                                    into the back engraving modal"): a clear way back at the head's left, "‹ Back to engraving". It closes the editor as Cancel does (asked first when there
 *                                    are changes, with "Save and go back" offered) and then calls run(result | null) once the workspace is gone; the caller takes the person there
 *     opts.host                      the element the workspace is put in (default the page's body): a modal <dialog> open over the page (the order window) sits in the top layer, over
 *                                    anything in the body, so a caller opening the editor from one hands it that dialog
 *
 *     opts.check(result) -> Promise<null | { title?, text?, lines:[{ face?, id?, text }] }>   (EDITSAVE, Paul 28 Oct 2026: "the editor closed, nothing he did shows"): asked when Save is
 *                                    pressed, before the workspace closes; lines = what the caller cannot keep: the workspace stays open with all the work, the first part named selected
 *                                    on its face, and says each line plainly ("Not saved yet"). null: saved as before. proceed: 'Save anyway' (SHAREDSHAPE, 29 Oct 2026): a choice, not a
 *                                    refusal: a second button that saves the work as it is
 *     opts.base                      { front?, back? } FaceDocs the changes are measured from (default: opts.faces): a save refused after the workspace closed is opened again with the
 *                                    work as faces and what it was opened on as base, so the changes are still changes;  opts.notice  { title?, text?, lines } said as the workspace opens
 *     opts.autosave                  { save(faces|null) -> Promise<at ms>, drop() }  (CEAUTOSAVE, Paul 15 Nov 2026): the open work is handed to save(faces) ~4 s after the last change, one at a time, and when
 *                                    the page is hidden or closed; null = nothing differs from what was opened. A failure is retried and said quietly in the header. drop() is called when the
 *                                    workspace closes without a save (Cancel, Discard). opts.offer { faces, title, text, yes?, no?, answer(yes) }: asked once as the workspace opens; yes puts faces in
 *
 *   FaceDoc  { face:'front'|'back', unitPt:true, frame:{ x0, y0, wPt, hPt }, items:[Item], toCharm? }      points, y down; the frame is the charm's bounding view (shown in mm)
 *            toCharm [a,b,c,d,e,f]: this face's points -> the charm's own points (SHAREDSHAPE, Paul 29 Oct 2026: "it's like the same coin with two different sides"). When BOTH faces
 *            say it, the cut parts (role 'cut': the outline, its holes, its ring: what is cut through the metal) are ONE shape: a cut part changed, added or removed on one face is
 *            the same on the other at once, mirrored as the back always is; when the whole shape moves as one body (a turn, a move, a scale of all of it) the other face's
 *            engravings move with it, as a coin's other side does. In the result a face whose shape only turned or moved as one body (a turned coin, no new shape) is handed
 *            back as it stands on the charm: that turn and move taken off every part of it (see shapeTurn)
 *   Item     { id, kind:'path'|'text'|'group', role:'cut'|'line'|'hatch'|'art', source:'master'|'engrave'|'added', name, hidden, locked,
 *              subpaths:[[op,...],...], stroke, fill, lwPt,              (path; ops ["m",[x,y]] ["l",[x,y]] ["c",p1,p2,p3] ["h"])
 *              text, fontKey, sizePt, align, lineGap,                    (text)
 *              bold, italic, letterCase                                  (CETEXT, 28 Oct 2026: the text's style. bold: the family's heavier cut; italic: the letters slanted; letterCase
 *                                                                         (Paul's "alphabet style"): 'upper' CAPITALS, 'lower' lowercase, 'title' Title Case, 'small' Small Capitals,
 *                                                                         none: as typed. The words stay as typed; the case is how they are drawn)
 *              weightMm, lwPt                                            (27 Oct 2026: a filled text's or hatched part's WEIGHT, mm thicker (+) or thinner (−) than drawn: a text's
 *                                                                         outlines are made at it from its words; a path's geometry already has it in it, so a path that carries it
 *                                                                         is a weighted drawing (words saved and opened again). lwPt: a line's width, pt; none = the laser's 0.25 pt.
 *                                                                         A weight is made with the page's Clipper (window.ClipperLib); without it the Weight field is not offered)
 *              children:[Item],                                          (group)
 *              tx, ty, sx, sy, rot }                                     (every kind: a transform on top of the geometry)
 *     The transform is  T(c + t) · R(rot) · S(sx, sy) · T(-c)  where c is the centre of the TIGHT bounding box of the item's own geometry (Bézier extrema included;
 *     for a group, the union of its children as drawn; for text, the tight box of the outlines textToPaths returns, its bbox only when there is no ink) and rot
 *     is in degrees, clockwise on screen (y down, as SVG and CSS).
 *     So tx, ty move the centre, sx, sy scale about it and rot turns about it. A group's transform applies on top of its children's.
 *     Unknown fields on an item (layer, colours, evenOdd ...) travel through untouched.
 *
 *   result  { faces:{ front, back }, changes:{ front:{ removed:[ids], changed:{ [id]: Item }, added:[Item] }, back:{ ... } } }
 *     faces: the FaceDocs as edited (only the faces that were given). Every item in them carries its own transform; in addition
 *       - a text item carries `subpaths`: its outlines from textToPaths ALREADY TRANSFORMED into face coordinates (group transforms included) and `bbox` — pure
 *         vector; do not apply tx..rot to them again (those fields stay so the text can be edited again: open() makes a text's outlines afresh from its words)
 *       - a path or group item carries `matrix` [a,b,c,d,e,f] (its own transform as an SVG matrix, geometry -> parent) and a path its `pivot` (the c above), so
 *         nobody has to work out a bounding box the same way this file does
 *       - every item carries `bbox`: its tight box as drawn, in face coordinates (pt)
 *     changes, per face, relative to the FaceDocs given in (ids at any depth):
 *       removed  ids that are gone;  added  items whose ids are new (a new group listed once, with its children);
 *       changed  items still there whose own fields or whose group changed (a group is compared on its own fields; its children are listed on their own)
 *     z-order is in `faces`. A path that is turned and then stretched along a slant cannot be said with one turn and two scales: its geometry is redrawn (subpaths
 *     change, transform back to none), exactly as Illustrator does.
 *
 *   opts.select                    (CETEXT) ids selected as the workspace opens on its start face (the engraving card selects the words it handed in, so their text controls are in view)
 *
 *   CharmEditor.current           while a workspace is open: small read-outs for tests and for the caller (face(), items(), selection(), zoom(), clientOf(x, y),
 *                                 box(id), result(), dirty(), tool()); null when closed
 *   CharmEditor.model             the pure parts, for node tests and for the caller (matrix maths, transforms, hit tests, history, clipboard, group/ungroup, diff)
 *   CharmEditor.builtinTextToPaths
 *
 * EXTENSION POINTS (28 Oct 2026, Design & Engrave: the pen, warp, path ops, image and vector import, the text tools and the design library are files of their own that
 * plug in here; Paul: "I just feel like I need more control and abilities that Photoshop and illustrator both have in this application"). A file registers by pushing
 * onto these lists at load time, before or after this file loads (`(window.CharmEditor && CharmEditor.tools || (CharmEditor.tools = [])).push(...)` after it; a plain
 * `window.CharmEditor = { tools: [...] }` set before it is taken in); the lists are read every time a workspace opens.
 *   CharmEditor.tools      [{ id, icon, title, key, cursor, onDown(ctx, ev, p), onMove(ctx, ev, p), onUp(ctx, ev, p), onKey?(ctx, ev), tip?, hint?, flyout?, overlay?(ctx),
 *                            onArm?(ctx), onDisarm?(ctx) }]
 *                          a button on the rail (before More). flyout: tools that name the same flyout share one rail button with a hold / right-click / corner menu, the
 *                          first is the default; flyout 'shapes' joins the Rectangle / Ellipse / Line menu. key: one letter that arms it (the editor's own letters win).
 *                          cursor: the CSS cursor over the work area while it is armed. p = { x, y } in pt (face coordinates). onMove is called while dragging and,
 *                          with no button down, on hover (ev.buttons says which). onKey returns true (or prevents the default) when it used the key ('open': used, and its
 *                          changes stay open for more, as a run of arrow taps is one undo step, until ctx.commit or the next gesture closes them). overlay(ctx)
 *                          returns SVG markup drawn over the charm in screen px (ctx.stageOf, ctx.view); ctx.redraw() asks for it again.
 *   CharmEditor.commands   { [id]: { title, key?, run(ctx), enabled?(ctx), group?, icon?, bar?, menu? } }
 *                          listed by group in the head's Object menu and, when enabled, in the right-click menu; bar: true with an icon puts a button on the property
 *                          bar while enabled; menu: false keeps it to its key. key: 'Mod+Shift+O', 'Alt+P', 'P' (Mod is ⌘ on a Mac, Ctrl elsewhere; the editor's own
 *                          keys win).
 *                          context: false keeps it out of the right-click menu (the Object menu still lists it)
 *                          dbl: true runs it on a double-click of a part with the Select tool when it is enabled for it (the part double-clicked is selected first)
 *   CharmEditor.beforeDuplicate(ctx, ev) -> true   ⌘D asks it first and duplicates only when it did not use the key (charm-nest-ce-ops.js: Transform Again after a
 *                          transform with a copy, the lead's keymap of 28 Oct 2026)
 *   CharmEditor.importers  [{ id, accept: ['.png', 'image/', ...], title, run(ctx, file, info) -> Promise }]
 *                          one Import entry for all of them: the head's Import button (a file picker of every accepted type), a file dropped on the work area
 *                          (info.at = [x, y] pt where it fell) and a file pasted (⌘V with a file or image on the system clipboard; the editor's own copy wins
 *                          over an older clipboard). A file goes to the first importer whose accept matches its extension or its type's prefix.
 *   CharmEditor.panels     [{ id, title, side: 'right', icon?, open?, mount(ctx, el), unmount?(), update?(ctx) }]
 *                          a panel slot to the right of the Layers, tabs when there are several, each with a head button that opens and folds it (remembered);
 *                          mount is called the first time its tab is shown, update (at most once a frame) after the work or the selection changes, unmount on close
 *   CharmEditor.onOpen     [fn(ctx)]              after a workspace opens          CharmEditor.onClose   [fn(ctx, result)]   as it closes (result null: cancelled)
 *   CharmEditor.onChange   [fn(ctx)]              at most once a frame after the work or the selection changed (a panel's update, for a file that has no panel)
 *   CharmEditor.overlays   [fn(ctx) -> svg]       markup over the charm in screen px with the selection furniture, whatever tool is in hand (it runs with every redraw: keep it cheap)
 *   CharmEditor.textLayout { key(it), layout(it, engine), bent(it) }   words the font engine does not lay out alone (letter spacing, words along a path: charm-nest-ce-extras.js).
 *                          key(it): '' when the engine's own outlines are the words, else a string that is part of their cache key; layout -> { subpaths, bbox } | null (null:
 *                          the engine's own); bent(it): the words do not run straight, so a click finds their outlines rather than their box, and a stretch stays a stretch
 *   ctx (one per open workspace; also CharmEditor.current.ctx)
 *     repo                 opts.repo as given ({ kind, sku, size, charmHash, piece?, order?, why? }) or null: the repository entry the drawing came from (charm-nest-ce-repo.js)
 *     doc                  the face being edited as a FaceDoc { face, unitPt, frame, items } (read-only: change it through the calls below)
 *     face() items() selection() frame() zoom() tool()      read-outs, as CharmEditor.current's
 *     select(ids)          the selection
 *     addItems(items, o)   new items on top (o.parent: inside that group; o.select false: the selection stays); returns their ids. Ids, kinds and roles are filled in
 *     replaceItems(map)    Map or { id: item | null } (null removes), at any depth;   removeItems(ids)
 *                          these three change the work AT ONCE (drawn in the same frame) and are gathered into ONE undo step by
 *     commit(label)        which closes the step; one is also made for you when a tool's gesture ends, a command or an importer finishes, the face or the tool changes
 *     clientOf(x, y) -> { x, y } client px;  pointOf(clientX, clientY) -> [x, y] pt;  stageOf(x, y) -> [x, y] px in the work area;  view() -> the pt -> work-area matrix
 *     setZoom(pct, about)  about: { x, y } client px (default the middle of the work area)
 *     geo                  the geometry provider (geo.raw(it), geo.box(it), geo.matrix(it), geo.drawn(it, P)); model: CharmEditor.model; entry(id) -> { it, P, parent }
 *     say(text, ms)        a short line over the work area;  redraw()  the selection furniture and overlays again;  setTool(id);  root, stage  the elements
 *     zoomToBox(bb)        the view on a box [x0, y0, x1, y1] pt, as ⌘2 shows the selection
 *     snap(x, y, ev) -> [x, y]   the point on the smart guides (and the grid when it snaps; Alt held in ev pauses them), the agreeing guides drawn
 *     live({ box: [x0, y0, x1, y1] pt, text?, angle? } | null)   the size chip beside the box (default "W × H mm") and the bar's X / Y / W / H / angle, for a tool's own
 *                          drag (LIVE FEEDBACK below); both are cleared when the tool's gesture ends
 *
 * LIVE FEEDBACK (28 Oct 2026; Paul: "I'm not seeing a real time read out of the size in the work area of the actually selected object and in the X and Y in the menu ... resize
 * every object from its center-point ... by holding the control key"). A size chip beside the selection while a shape is drawn (W × H; a line's length and angle; a polygon's
 * sides), resized (W × H in the part's own axes), moved (X, Y) or turned (the angle), and for a moment after an arrow-key nudge (where it is, how far the run went); the bar's
 * X / Y / W / H / angle follow every frame of all of these. Ctrl (or Alt, or ⌘) on a handle resizes about the centre, Shift keeps the proportions, the two combine, and a
 * modifier pressed or let go mid-drag counts at once (D1). Smart guides snap to the other parts' edges and middles and to the charm's frame, outline and middle, with the gap
 * to the part a guide agrees with measured on it and even spacing in a row (the studio's mkAlignSpacing); a part being drawn snaps too; the Snap switch in the foot (⌘U)
 * turns them off. Hover lights the part under the cursor or under a Layers row; the cursors say the action (move, resize arrows turned with the part, a turn cursor on the
 * turn handle and just outside the corners). The Polygon joins the Shapes menu (↑ ↓ while dragging: sides).
 *
 * WHAT CAME FROM THE STUDIO (Brites Custom Studio, sections/brites-custom-studio.liquid "S" and assets/brites-custom-studio.js "J", brites-custom-studio.css "C",
 * brites-design-language.css "DL"): the design tokens (DL 19-27, C 6529-6536), the rail and its tiles, corner wedge, hold/right-click flyouts, hover cards and
 * wave (S 2108-2251, C 5049-5146, J 18674-19041), the property bar, size box and dropdowns (S 2257-2397, C 3572-3800), the rulers (J 19164-19327), the zoom
 * about the cursor and space/middle-button pan (J 13257-13268, 17201-17211, 18468-18507), the selection furniture (J 12238-12300, C 3948-4034), the transform
 * drags (J 17696-17840: Shift locks the ratio, a centred resize, Shift snaps the turn to 15°), the align engine (J 16670-16957), the snapshot undo (J 11732-11823),
 * the clipboard and keyboard map (J 18558-18615, 21920-21955), the one-textarea text editor (J 13030-13101), the layer rows, eye and lock icons (J 19492-19535, C
 * 4219-4331) and the Cancel / Save pair (S 2807-2815, C 5172-5184, 6654-6674). What the studio does not do, this does: it draws in SVG (crisp at 6400%), it has a
 * true 1 mm grid with 0.1 mm lines when zoomed in, X / Y are a position, and text comes back as outlines.
 *
 * RULERS, GUIDES, ZOOM AND PAN (Paul, 28 Oct 2026: "I also don't see a ruler like we have already in the charm studio ... I also need the ability to zoom into a given
 * feature in the vector file. I need the ability to pan the work area once zoomed in"): the studio's two canvas rulers, and what Illustrator's add to them: the
 * selection's extent marked on both, the cursor on both, ticks from a 1-2-5 ladder down to 0.01 mm, guides dragged out of a ruler (moved by dragging, thrown away by
 * dragging them back onto it, snapped to, kept per face while the charm is open, never saved) and a zero point dragged out of the corner (double-click the corner: back
 * to the charm's top-left; X / Y read from it). The zoom: the Zoom tool (Z: click in, Alt-click out, drag a box, double-click a part), ⌘ + / − / 0 / 1 / 2, the zoom
 * box (typed or a preset), the wheel and a trackpad's pinch about the cursor, 25 % … 6400 %, every step drawn in SVG. The pan: Space or the middle button and drag,
 * the Hand (H), a trackpad's two-finger scroll. CharmEditor.current.guides(face) and .zero() read the guides ({ id, axis: 'x' upright | 'y' level, v pt }) and the zero
 * point ([x, y] pt) out.
 *
 * THE ILLUSTRATOR WORKSPACE (Paul, 28 Oct 2026: "my employees know how to operate Adobe illustrator very well ... replicate the UI for illustrator while also keeping some of the
 * specific functions that are dedicated to our platform ... I'm not looking for you to change the functionality of things"). The frame is Illustrator's, top to bottom: the
 * Application bar (.ce-appbar: the menu bar File … Help, which charm-nest-ce-ai-shell.js fills from its one command catalog, the document's name, Undo / Redo and the commit
 * area Cancel · Send to Sheet… · Save at its right), the Control bar (.ce-props: the selection's kind, Fill / Stroke (the laser role), the stroke and weight, Character and
 * Paragraph for words, the extension buttons, the reference point and X Y W H), the document tabs (.ce-doctabs: Front and Back, the piece as the document), the Tools panel
 * on the left (.ce-rail: Illustrator's tool order and groups, flyouts, single or double column with the » at its top, Fill / Stroke, the screen mode), the rulers and the
 * pasteboard with the artboard on it, the docked panels on the right (.ce-dock, .ce-xpanel) and the status bar (.ce-foot: the zoom, the artboard navigator, the tool in hand).
 * Every data-* hook of before is kept (data-act, data-tool, data-drop, data-tip, data-face, data-opt, data-zoom, data-f ...), every command, tool and key works as before;
 * Illustrator's own keys are added and win where the two differed (M Rectangle, L Ellipse, ⌘2 Lock, ⌘3 Hide, ⌘B Paste in Back: charm-nest-ce-ai-shell.js lists them all).
 *   THEME TOKENS (on .ce-root; one set per UI brightness, .ce-root[data-ui="dark" | "mdark" | "mlight" | "light"], Medium Dark when nothing is chosen, as Illustrator ships;
 *   [data-canvas="white"]: the pasteboard white, Illustrator's Canvas Color). A docked panel uses the same names:
 *     --ai-frame  the application frame and menu bar     --ai-panel  a panel's ground       --ai-panel-hi  a panel's header / tab strip     --ai-pasteboard  round the artboard
 *     --ai-border  the lines between regions               --ai-input  a field's ground       --ai-input-border  a field's edge
 *     --ai-text  --ai-text-dim  --ai-text-disabled          --ai-hover  a row or button under the pointer                  --ai-accent  Spectrum blue (selection, focus)
 *     --ai-accent-text  text on the accent                  --ai-menu  a menu's ground         --ai-menu-hover  a menu row under the pointer (the accent)
 *     --ai-font  Source Sans 3 (vendor/fonts, the closest free match to Adobe Clean)   --ai-fs  12px, the UI's text   --ai-row  24px, a menu or list row
 *   CharmEditor.current.ai   the workspace handle the shell is given (st(), act(name, arg), x ...; charm-nest-ce-ai-shell.js describes it) */
(function (root, factory) {
  const api = factory(root);
  if (typeof module === 'object' && module.exports) module.exports = api; else root.CharmEditor = api;
})(typeof self !== 'undefined' ? self : this, function (root) {
  'use strict';
  const doc = root && root.document ? root.document : null;
  const MM = 25.4 / 72, PT = 72 / 25.4;              // mm per pt, pt per mm
  const PX100 = 96 / 72;                              // CSS px per pt at 100%: true size, as Illustrator's 100% is
  const ZMIN = 0.25, ZMAX = 64;                       // 25% … 6400% (Illustrator's own top; 28 Oct 2026, was 4000%)
  const NUDGE_MM = 0.05, NUDGE_BIG_MM = 1, PASTE_MM = 0.5;   // (Paul, 27 Oct 2026, in another tool the same day: arrows 0.05 mm, Shift + arrow 1 mm; keep it the same)
  const ROLES = ['cut', 'line', 'hatch', 'art'];
  const ROLE_NAME = { cut: 'Cut line', line: 'Line engrave', hatch: 'Hatch engrave', art: 'Artwork' };
  const ROLE_SAYS = { cut: 'the laser cuts through', line: 'engraved along the line', hatch: 'engraved as a fill', art: "the charm's own drawing" };
  const ROLE_SHORT = { cut: 'Cut', line: 'Line', hatch: 'Hatch', art: 'Art' };
  // (a hidden part is not engraved: what the person sees is what the laser does. A cut line hidden stays cut: the outline is the piece itself)
  const eyeSays = it => it.role === 'cut' ? (it.hidden ? 'Show' : 'Hide on screen (the laser still cuts it)') : it.hidden ? 'Show: engraved again' : 'Hide: not engraved';
  const fin = v => typeof v === 'number' && Number.isFinite(v);
  const num = (v, d) => (fin(v) ? v : d);
  const clamp = (v, a, b) => Math.min(b, Math.max(a, v));
  const r9 = v => { const r = Math.round(v * 1e9) / 1e9; return Object.is(r, -0) ? 0 : r; };
  const wrap180 = d => { d = ((d % 360) + 360) % 360; return d > 180 ? d - 360 : d; };
  const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const trim = (v, dp) => String(+(+v).toFixed(dp));
  let idSeq = 0;
  const newId = () => 'ce' + Date.now().toString(36) + (++idSeq).toString(36);

  /* ═══ 0 · THE VIEW'S SHARED PARTS (ENGZOOM, Paul 29 Oct 2026, of the Design & Engrave work area: "There is no zoom/Pan functionality in the engraving preview. Look at how we handle that in the
     charm editor and add the exact same functionality. Also add the same dynamic X, Y Rulers that adapt to the real size as the user zooms in/out"). The rulers' 1-2-5 ladder and their painting,
     Illustrator's ladder of zooms, its presets and the wheel's rule live here, outside the workspace, so the engraving work area (charm-nest-bridge.js) zooms, pans and draws its rulers with this
     very code (CharmEditor.view) and the workspace below uses it unchanged. ═══ */
  const LADDER = [0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 20, 50, 100, 200, 500];
  /** The numbered step (the first at least 46 px apart) and its finest division still 5 px apart: tenths, fifths or halves (a 2 in quarters, so every mark falls on
   *  a number a person would write), with a longer middle tick when the division is even. */
  function ruleSteps(pxmm) {
    let major = LADDER[LADDER.length - 1];
    for (const s of LADDER) if (s * pxmm >= 46) { major = s; break; }
    const lead = Math.round(major / Math.pow(10, Math.floor(Math.log10(major) + 1e-9)));
    let n = 1;
    for (const d of lead === 2 ? [10, 4, 2] : lead === 5 ? [10, 5] : [10, 5, 2]) if (major / d * pxmm >= 5) { n = d; break; }
    return { major, n, minor: major / n, half: n % 2 === 0 ? n / 2 : 0 };
  }
  const ruleNum = u => String(+(Math.abs(u) < 1e-9 ? 0 : u).toFixed(3));
  /* ⌘ + / − and a click of the Zoom tool go up and down Illustrator's own ladder of zooms, so a number on the box is always one a person would pick */
  const ZLADDER = [25, 100 / 3, 50, 200 / 3, 100, 150, 200, 300, 400, 600, 800, 1200, 1600, 2400, 3200, 4800, 6400];
  const ZOOM_PRESETS = [6400, 4000, 2000, 1000, 400, 200, 100, 50];
  /** The next zoom (percent) up (dir > 0) or down the ladder from `p` percent. */
  function stepZoom(p, dir) {
    if (dir > 0) { for (const z of ZLADDER) if (z > p * 1.004) return z; return ZMAX * 100; }
    for (let i = ZLADDER.length - 1; i >= 0; i--) if (ZLADDER[i] < p / 1.004) return ZLADDER[i];
    return ZMIN * 100;
  }
  const fmtZoom = p => (p < 100 ? trim(p, 0) : String(Math.round(p))) + '%';
  /** What a wheel event asks of the view (the studio, J 17201): a bare wheel zooms about the cursor, Shift pans across, ⌘ pans down; a trackpad's two-finger scroll
   *  pans, its pinch arrives as Ctrl and zooms. -> { zoom: factor } | { pan: [dx, dy] } (screen px the view moves by). */
  function wheelOf(e) {
    if (e.ctrlKey) return { zoom: Math.pow(1.01, -clamp(e.deltaY, -60, 60)) };
    const lineMode = e.deltaMode === 1 ? 16 : e.deltaMode === 2 ? 400 : 1;
    const dx = e.deltaX * lineMode, dy = e.deltaY * lineMode;
    if (e.shiftKey) return { pan: [-(dy || dx), 0] };
    if (e.metaKey) return { pan: [0, -dy] };
    const wheelLike = e.deltaMode !== 0 || (Math.abs(e.deltaX) < 0.01 && fin(e.wheelDeltaY) && e.wheelDeltaY !== 0 && Math.abs(e.wheelDeltaY) % 120 === 0);
    if (wheelLike) return { zoom: Math.pow(1.0018, -clamp(dy, -400, 400)) };
    return { pan: [-dx, -dy] };
  }
  /** One ruler painted on its 2d context `c` (already scaled to CSS px): o = { vertical, len, thick (CSS px), origin (where the zero falls, px), pxmm (px per mm), ink, muted, hair, live,
   *  sel ([a, b] px: the extent marked, or null), cursor (px or null), between(c, line) (drawn after the numbers and before the extent's edges: the workspace's guides) }. */
  function paintRuler(c, o) {
    const { vertical, len, thick, origin, pxmm } = o, st = ruleSteps(pxmm);
    const line = (p, from, to) => { if (vertical) { c.moveTo(from, p); c.lineTo(to, p); } else { c.moveTo(p, from); c.lineTo(p, to); } };
    // the extent: a band between its edges under the ticks, and over them (below) its edges full depth and its middle half depth (Illustrator marks the edges; the band reads at a glance)
    const sel = o.sel, sa = sel ? sel[0] : 0, sbd = sel ? sel[1] : 0;
    if (sel) {
      const lo = Math.max(0, Math.min(sa, sbd)), hi = Math.min(len, Math.max(sa, sbd));
      c.fillStyle = 'rgba(38,128,235,.18)';
      if (hi >= lo) { if (vertical) c.fillRect(0, lo, thick, hi - lo); else c.fillRect(lo, 0, hi - lo, thick); }
    }
    // the ticks: each division short, the half longer, the numbered ones the full depth
    const u0 = -origin / pxmm, u1 = (len - origin) / pxmm;
    const i0 = Math.ceil(u0 / st.minor - 1e-6), i1 = Math.min(i0 + 4000, Math.floor(u1 / st.minor + 1e-6));
    c.strokeStyle = o.hair; c.lineWidth = 1; c.beginPath();
    for (let i = i0; i <= i1; i++) {
      const p = Math.round(origin + i * st.minor * pxmm) + 0.5; if (p < 0 || p > len) continue;
      const big = i % st.n === 0, mid = !big && st.half && i % st.half === 0;
      const h = big ? thick - 1 : mid ? Math.min(7, thick * 0.4) : Math.min(4, thick * 0.24);
      line(p, thick - h, thick - 1);
    }
    c.stroke();
    // the numbers, on the numbered ticks; the zero in ink
    const j0 = Math.ceil(u0 / st.major - 1e-6) - 1, j1 = Math.min(j0 + 400, Math.floor(u1 / st.major + 1e-6) + 1);
    for (let j = j0; j <= j1; j++) {
      const u = j * st.major, p = Math.round(origin + u * pxmm); if (p < -40 || p > len + 4) continue;
      c.fillStyle = j === 0 ? o.ink : o.muted;
      if (vertical) { c.save(); c.translate(1.5, p + 2); c.rotate(-Math.PI / 2); c.textAlign = 'right'; c.fillText(ruleNum(u), 0, 0); c.restore(); }
      else { c.textAlign = 'left'; c.fillText(ruleNum(u), p + 2.5, 2); }
    }
    if (o.between) o.between(c, line);
    if (sel) {
      c.strokeStyle = o.live; c.lineWidth = 1; c.beginPath();
      for (const p of [sa, sbd]) { const q = Math.round(p) + 0.5; if (q >= 0 && q <= len) line(q, 0, thick); }
      const m = Math.round((sa + sbd) / 2) + 0.5; if (m >= 0 && m <= len) line(m, thick * 0.5, thick);
      c.stroke();
    }
    // where the cursor is, right now (J 19275)
    if (o.cursor != null) {
      const p = Math.round(o.cursor) + 0.5;
      if (p >= 0 && p <= len) { c.strokeStyle = o.live; c.lineWidth = 1; c.beginPath(); line(p, 0, thick); c.stroke(); }
    }
    return st;
  }

  /* ═══ 1 · matrices (SVG order: [a,b,c,d,e,f] maps x,y to a·x + c·y + e, b·x + d·y + f) ═══ */
  const I = Object.freeze([1, 0, 0, 1, 0, 0]);
  const mul = (m, n) => [m[0] * n[0] + m[2] * n[1], m[1] * n[0] + m[3] * n[1], m[0] * n[2] + m[2] * n[3], m[1] * n[2] + m[3] * n[3],
    m[0] * n[4] + m[2] * n[5] + m[4], m[1] * n[4] + m[3] * n[5] + m[5]];
  const ap = (m, x, y) => [m[0] * x + m[2] * y + m[4], m[1] * x + m[3] * y + m[5]];
  function inv(m) {
    const det = m[0] * m[3] - m[1] * m[2]; if (!det) return null;
    const a = m[3] / det, b = -m[1] / det, c = -m[2] / det, d = m[0] / det;
    return [a, b, c, d, -(a * m[4] + c * m[5]), -(b * m[4] + d * m[5])];
  }
  const tr = (x, y) => [1, 0, 0, 1, x, y];
  const rotM = deg => { const r = deg * Math.PI / 180, c = Math.cos(r), s = Math.sin(r); return [c, s, -s, c, 0, 0]; };
  const scM = (x, y) => [x, 0, 0, y, 0, 0];
  const about = (m, cx, cy) => mul(tr(cx, cy), mul(m, tr(-cx, -cy)));
  const isI = m => Math.abs(m[0] - 1) < 1e-12 && Math.abs(m[1]) < 1e-12 && Math.abs(m[2]) < 1e-12 && Math.abs(m[3] - 1) < 1e-12 && Math.abs(m[4]) < 1e-9 && Math.abs(m[5]) < 1e-9;
  const mkey = m => m.map(v => v.toFixed(9)).join(',');

  /* ═══ 2 · geometry of subpaths ═══ */
  const bez = (a0, a1, a2, a3, t) => { const u = 1 - t; return u * u * u * a0 + 3 * u * u * t * a1 + 3 * u * t * t * a2 + t * t * t * a3; };
  /** The parameters in (0,1) where a cubic's derivative is zero on one axis: its extremes. */
  function cubicExt(a0, a1, a2, a3, add) {
    const d0 = a1 - a0, d1 = a2 - a1, d2 = a3 - a2;
    const A = d0 - 2 * d1 + d2, B = 2 * (d1 - d0), C = d0;
    if (Math.abs(A) < 1e-12) { if (Math.abs(B) > 1e-12) { const t = -C / B; if (t > 0 && t < 1) add(t); } return; }
    const disc = B * B - 4 * A * C; if (disc < 0) return;
    const s = Math.sqrt(disc);
    for (const t of [(-B + s) / (2 * A), (-B - s) / (2 * A)]) if (t > 0 && t < 1) add(t);
  }
  /** The TIGHT bounding box of subpaths, under an optional matrix (an affine map of a cubic is the cubic of its mapped control points, so this is exact). */
  function bboxOf(sps, m) {
    let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
    const add = (x, y) => { if (x < x0) x0 = x; if (x > x1) x1 = x; if (y < y0) y0 = y; if (y > y1) y1 = y; };
    const P = m ? (p => ap(m, p[0], p[1])) : (p => p);
    for (const sub of sps || []) {
      let cur = null, start = null;
      for (const op of sub || []) {
        const k = op && op[0];
        if (k === 'm' || k === 'l') { const p = P(op[1]); add(p[0], p[1]); cur = p; if (k === 'm') start = p; }
        else if (k === 'c') {
          const p1 = P(op[1]), p2 = P(op[2]), p3 = P(op[3]); add(p3[0], p3[1]);
          if (cur) {
            const a = cur;
            cubicExt(a[0], p1[0], p2[0], p3[0], t => add(bez(a[0], p1[0], p2[0], p3[0], t), bez(a[1], p1[1], p2[1], p3[1], t)));
            cubicExt(a[1], p1[1], p2[1], p3[1], t => add(bez(a[0], p1[0], p2[0], p3[0], t), bez(a[1], p1[1], p2[1], p3[1], t)));
          } else { add(p1[0], p1[1]); add(p2[0], p2[1]); }
          cur = p3;
        } else if (k === 'h') cur = start;
      }
    }
    return x0 <= x1 ? [x0, y0, x1, y1] : null;
  }
  const union = (a, b) => (!a ? (b ? b.slice() : null) : !b ? a.slice() : [Math.min(a[0], b[0]), Math.min(a[1], b[1]), Math.max(a[2], b[2]), Math.max(a[3], b[3])]);
  const centreOf = b => (b ? [(b[0] + b[2]) / 2, (b[1] + b[3]) / 2] : [0, 0]);
  function transformSubpaths(sps, m) {
    const P = p => { const q = ap(m, p[0], p[1]); return [r9(q[0]), r9(q[1])]; };
    return (sps || []).map(sub => (sub || []).map(op => {
      const k = op && op[0];
      if (k === 'm' || k === 'l') return [k, P(op[1])];
      if (k === 'c') return ['c', P(op[1]), P(op[2]), P(op[3])];
      return op.slice ? op.slice() : op;
    }));
  }
  /** Polylines of subpaths (cubics cut into short chords), cached by the subpaths array: for hit tests and the marquee. */
  const flatCache = new WeakMap();
  function flatten(sps) {
    if (!sps) return [];
    let f = flatCache.get(sps); if (f) return f;
    f = [];
    for (const sub of sps) {
      let pts = [], closed = false, cur = null;
      for (const op of sub || []) {
        const k = op && op[0];
        if (k === 'm') { if (pts.length >= 2) f.push({ pts, closed }); pts = [op[1][0], op[1][1]]; closed = false; cur = op[1]; }
        else if (k === 'l') { if (!cur) pts = []; pts.push(op[1][0], op[1][1]); cur = op[1]; }
        else if (k === 'c') {
          const a = cur || op[1], p1 = op[1], p2 = op[2], p3 = op[3];
          const len = Math.hypot(p1[0] - a[0], p1[1] - a[1]) + Math.hypot(p2[0] - p1[0], p2[1] - p1[1]) + Math.hypot(p3[0] - p2[0], p3[1] - p2[1]);
          const n = clamp(Math.ceil(len / 0.35), 2, 48);
          if (!cur) pts.push(a[0], a[1]);
          for (let i = 1; i <= n; i++) { const t = i / n; pts.push(bez(a[0], p1[0], p2[0], p3[0], t), bez(a[1], p1[1], p2[1], p3[1], t)); }
          cur = p3;
        } else if (k === 'h') closed = true;
      }
      if (pts.length >= 2) f.push({ pts, closed });
    }
    flatCache.set(sps, f); return f;
  }
  const dCache = new WeakMap();
  /** SVG path data of subpaths (pt, four decimals: a tenth of a micron). */
  function dOf(sps) {
    if (!sps) return '';
    let d = dCache.get(sps); if (d != null) return d;
    const f = v => Math.round(v * 1e4) / 1e4;
    d = '';
    for (const sub of sps) for (const op of sub || []) {
      const k = op && op[0];
      if (k === 'm') d += 'M' + f(op[1][0]) + ' ' + f(op[1][1]);
      else if (k === 'l') d += 'L' + f(op[1][0]) + ' ' + f(op[1][1]);
      else if (k === 'c') d += 'C' + f(op[1][0]) + ' ' + f(op[1][1]) + ' ' + f(op[2][0]) + ' ' + f(op[2][1]) + ' ' + f(op[3][0]) + ' ' + f(op[3][1]);
      else if (k === 'h') d += 'Z';
    }
    dCache.set(sps, d); return d;
  }
  const KAPPA = 0.5522847498;
  const rectSP = (x0, y0, x1, y1) => [[['m', [x0, y0]], ['l', [x1, y0]], ['l', [x1, y1]], ['l', [x0, y1]], ['h']]];
  function ellipseSP(cx, cy, rx, ry) {
    const kx = rx * KAPPA, ky = ry * KAPPA;
    return [[['m', [cx + rx, cy]], ['c', [cx + rx, cy + ky], [cx + kx, cy + ry], [cx, cy + ry]], ['c', [cx - kx, cy + ry], [cx - rx, cy + ky], [cx - rx, cy]],
      ['c', [cx - rx, cy - ky], [cx - kx, cy - ry], [cx, cy - ry]], ['c', [cx + kx, cy - ry], [cx + rx, cy - ky], [cx + rx, cy]], ['h']]];
  }
  const lineSP = (x0, y0, x1, y1) => [[['m', [x0, y0]], ['l', [x1, y1]]]];
  /* a regular polygon of n sides standing on a flat side (Illustrator's Polygon tool), stretched to fill the box a = [x0, y0, x1, y1]; polygonRatio(n): its own width / height */
  const polyUnit = n => { const pts = []; for (let i = 0; i < n; i++) { const t = (90 + 180 / n + i * 360 / n) * Math.PI / 180; pts.push([Math.cos(t), Math.sin(t)]); } return pts; };
  const polygonRatio = n => { const b = bboxOf([polyUnit(n).map((p, i) => [i ? 'l' : 'm', p])]); return (b[2] - b[0]) / (b[3] - b[1]); };
  function polygonSP(a, n) {
    const pts = polyUnit(n), ub = bboxOf([pts.map((p, i) => [i ? 'l' : 'm', p])]);
    const X = v => a[0] + (v - ub[0]) / (ub[2] - ub[0]) * (a[2] - a[0]), Y = v => a[1] + (v - ub[1]) / (ub[3] - ub[1]) * (a[3] - a[1]);
    return [pts.map((p, i) => [i ? 'l' : 'm', [X(p[0]), Y(p[1])]]).concat([['h']])];
  }

  /* ═══ 2b · weight: a filled shape grown or thinned (Paul, 27 Oct 2026: "I need the ability to control the thickness of fonts as the current 'pt' control does not correctly
     control the boldness of the text. I need fine font thickness control over each font") ═══
     A polygon offset of the shape itself, so it works the same for every font (most of the shop's fonts have one weight file, the scripts among them, and none has a lighter one):
     the outlines cut into chords never more than 0.01 pt off the curve, made ONE clean shape (non-zero, as the laser fills them; even-odd when the part says so), then every edge
     moved out by d (in, for a negative d) with mitred corners, by Clipper (vendor/clipper-6.4.2.js, the page's own; charm-nest-monogram.js grows its letters with it). These are the
     outlines the laser gets: nothing is drawn one way and cut another. A weight of nothing is the drawing itself, curves and all. */
  const clipperLib = () => (root && root.ClipperLib) || (typeof require === 'function' ? (() => { try { return require('./vendor/clipper-6.4.2.js'); } catch (e) { return null; } })() : null);
  const canWeigh = () => !!clipperLib();
  const WSC = 1e4, FLAT_PT = 0.01;   // (Clipper works in integers: a ten-thousandth of a point; a chord strays at most 0.01 pt, 3.5 µm, from its curve)
  function ringsOf(sps) {
    const out = [];
    const P = p => ({ X: Math.round(p[0] * WSC), Y: Math.round(p[1] * WSC) });
    for (const sub of sps || []) {
      let ring = [], cur = null;
      const end = () => { if (ring.length >= 3) out.push(ring); ring = []; };
      for (const op of sub || []) {
        const k = op && op[0];
        if (k === 'm') { end(); ring.push(P(op[1])); cur = op[1]; }
        else if (k === 'l') { ring.push(P(op[1])); cur = op[1]; }
        else if (k === 'c') {
          const a = cur || op[1], p1 = op[1], p2 = op[2], p3 = op[3];
          // (n chords keep a cubic within 3/4 · max|second difference| / n² of itself)
          const dd = Math.max(Math.hypot(a[0] - 2 * p1[0] + p2[0], a[1] - 2 * p1[1] + p2[1]), Math.hypot(p1[0] - 2 * p2[0] + p3[0], p1[1] - 2 * p2[1] + p3[1]));
          const n = clamp(Math.ceil(Math.sqrt(0.75 * dd / FLAT_PT)), 1, 64);
          for (let i = 1; i <= n; i++) { const t = i / n; ring.push(P([bez(a[0], p1[0], p2[0], p3[0], t), bez(a[1], p1[1], p2[1], p3[1], t)])); }
          cur = p3;
        }
      }
      end();
    }
    return out;
  }
  /** Subpaths (pt) as a filled shape grown by d pt (thinned for a negative d); the same subpaths when d is nothing or the page has no Clipper. */
  function weighSubpaths(sps, d, evenOdd) {
    const C = clipperLib();
    if (!C || !fin(d) || Math.abs(d) < 1e-6 || !sps || !sps.length) return sps;
    const rings = ringsOf(sps); if (!rings.length) return sps;
    const ft = evenOdd ? C.PolyFillType.pftEvenOdd : C.PolyFillType.pftNonZero;
    const cl = new C.Clipper(), shape = new C.Paths();
    cl.AddPaths(rings, C.PolyType.ptSubject, true);
    if (!cl.Execute(C.ClipType.ctUnion, shape, ft, ft)) return sps;
    const co = new C.ClipperOffset(2, 0.25 * FLAT_PT * WSC), grown = new C.Paths();
    co.AddPaths(shape, C.JoinType.jtMiter, C.EndType.etClosedPolygon);
    co.Execute(grown, d * WSC);
    const out = [];
    for (const ring of C.Clipper.CleanPolygons(grown, 0.002 * WSC)) {
      if (ring.length < 3 || Math.abs(C.Clipper.Area(ring)) < 1e-6 * WSC * WSC) continue;
      out.push(ring.map((q, i) => [i ? 'l' : 'm', [q.X / WSC, q.Y / WSC]]).concat([['h']]));
    }
    return out;
  }
  /** The inked area of filled subpaths, pt² (non-zero): for tests that a heavier weight is more ink. */
  function inkArea(sps) {
    const C = clipperLib(); if (!C) return NaN;
    const cl = new C.Clipper(), shape = new C.Paths();
    cl.AddPaths(ringsOf(sps), C.PolyType.ptSubject, true); cl.Execute(C.ClipType.ctUnion, shape, C.PolyFillType.pftNonZero, C.PolyFillType.pftNonZero);
    return shape.reduce((a, r) => a + C.Clipper.Area(r), 0) / (WSC * WSC);
  }

  /* ═══ 3 · the stand-in font: single strokes on a 4 × 6 grid, outlined as square-capped bars (nonzero fill unions them) ═══ */
  const GLYPHS = {
    A: '0,6 0,2 2,0 4,2 4,6|0,3.6 4,3.6', B: '0,3 3,3 4,4 4,5 3,6 0,6 0,0 3,0 4,1 4,2 3,3', C: '4,1 3,0 1,0 0,1 0,5 1,6 3,6 4,5', D: '0,0 0,6 3,6 4,5 4,1 3,0 0,0',
    E: '4,0 0,0 0,6 4,6|0,3 3,3', F: '4,0 0,0 0,6|0,3 3,3', G: '4,1 3,0 1,0 0,1 0,5 1,6 3,6 4,5 4,3.4 2.2,3.4', H: '0,0 0,6|4,0 4,6|0,3 4,3',
    I: '1,0 3,0|2,0 2,6|1,6 3,6', J: '4,0 4,5 3,6 1,6 0,5', K: '0,0 0,6|4,0 0,3.6|1.4,2.6 4,6', L: '0,0 0,6 4,6', M: '0,6 0,0 2,3 4,0 4,6', N: '0,6 0,0 4,6 4,0',
    O: '1,0 3,0 4,1 4,5 3,6 1,6 0,5 0,1 1,0', P: '0,6 0,0 3,0 4,1 4,2 3,3 0,3', Q: '1,0 3,0 4,1 4,5 3,6 1,6 0,5 0,1 1,0|2.6,4.6 4,6',
    R: '0,6 0,0 3,0 4,1 4,2 3,3 0,3|2,3 4,6', S: '4,1 3,0 1,0 0,1 0,2 1,3 3,3 4,4 4,5 3,6 1,6 0,5', T: '0,0 4,0|2,0 2,6', U: '0,0 0,5 1,6 3,6 4,5 4,0',
    V: '0,0 2,6 4,0', W: '0,0 1,6 2,3 3,6 4,0', X: '0,0 4,6|4,0 0,6', Y: '0,0 2,3 4,0|2,3 2,6', Z: '0,0 4,0 0,6 4,6',
    0: '1,0 3,0 4,1 4,5 3,6 1,6 0,5 0,1 1,0|3.6,0.8 0.4,5.2', 1: '1,1.2 2,0 2,6|1,6 3,6', 2: '0,1 1,0 3,0 4,1 4,2 0,6 4,6',
    3: '0,1 1,0 3,0 4,1 4,2 3,3 1.6,3|3,3 4,4 4,5 3,6 1,6 0,5', 4: '3,6 3,0 0,4 4,4', 5: '4,0 0,0 0,3 3,3 4,4 4,5 3,6 1,6 0,5',
    6: '4,1 3,0 1,0 0,1 0,5 1,6 3,6 4,5 4,4 3,3 0,3', 7: '0,0 4,0 1.6,6', 8: '1,3 0,2 0,1 1,0 3,0 4,1 4,2 3,3 1,3 0,4 0,5 1,6 3,6 4,5 4,4 3,3',
    9: '4,3 1,3 0,2 0,1 1,0 3,0 4,1 4,5 3,6 1,6 0,5', '.': '2,5.7 2,6', ',': '2.1,5.4 1.6,6.9', '-': '1,3 3,3', '/': '4,0 0,6', "'": '2,0 2,1.6',
    '!': '2,0 2,4|2,5.7 2,6', '?': '0,1 1,0 3,0 4,1 4,2 2,3.4 2,4.2|2,5.7 2,6', ':': '2,1.9 2,2.2|2,5.7 2,6', '&': '4,6 1,2 1,1 2,0 3,1 3,2 0,4 0,5 1,6 2,6 4,4',
    '+': '0,3 4,3|2,1 2,5', '#': '1,0 1,6|3,0 3,6|0,2 4,2|0,4 4,4', '"': '1.3,0 1.3,1.6|2.7,0 2.7,1.6', '(': '2.6,0 1.4,1.5 1.4,4.5 2.6,6', ')': '1.4,0 2.6,1.5 2.6,4.5 1.4,6'
  };
  const glyphCache = new Map();
  const strokesOf = ch => {
    if (glyphCache.has(ch)) return glyphCache.get(ch);
    const src = GLYPHS[ch];
    const s = src ? src.split('|').map(run => run.trim().split(/\s+/).map(p => p.split(',').map(Number))) : [[[0, 0], [4, 0], [4, 6], [0, 6], [0, 0]]];
    glyphCache.set(ch, s); return s;
  };
  /** The stand-in for the app's font engine: legible capitals, figures and common marks as filled outlines (each stroke a square-capped bar; all bars wind the same
   *  way, so a nonzero fill makes one shape). Lower case is drawn as small capitals. lineGap is a factor of the size (default 1.25). The anchor is the start of the
   *  first baseline ('left'), its middle ('center') or its end ('right'). */
  function builtinTextToPaths(text, fontKey, sizePt, o) {
    o = o || {};
    const size = fin(+sizePt) && +sizePt > 0 ? +sizePt : 10;
    const u = size * 0.7 / 6, hw = u * (/bold|heavy|black/i.test(String(fontKey || '')) ? 0.62 : 0.46);
    const lead = size * (fin(+o.lineGap) && +o.lineGap > 0 ? +o.lineGap : 1.25);
    const subpaths = [];
    const bar = (ax, ay, bx, by) => {
      let dx = bx - ax, dy = by - ay; const L = Math.hypot(dx, dy);
      if (L < 1e-9) { dx = 1; dy = 0; } else { dx /= L; dy /= L; }
      const nx = -dy * hw, ny = dx * hw, ex = dx * hw, ey = dy * hw;
      subpaths.push([['m', [ax + nx - ex, ay + ny - ey]], ['l', [bx + nx + ex, by + ny + ey]], ['l', [bx - nx + ex, by - ny + ey]], ['l', [ax - nx - ex, ay - ny - ey]], ['h']]);
    };
    const lines = String(text == null ? '' : text).split('\n');
    lines.forEach((line, li) => {
      const chars = Array.from(line);
      const adv = ch => (ch === ' ' ? 3 * u : (/[a-z]/.test(ch) ? 0.86 : 1) * 5.2 * u);
      let width = 0; chars.forEach((ch, i) => { width += i === chars.length - 1 && ch !== ' ' ? (/[a-z]/.test(ch) ? 0.86 : 1) * 4 * u : adv(ch); });
      let x = o.align === 'center' ? -width / 2 : o.align === 'right' ? -width : 0;
      const base = li * lead;
      for (const ch of chars) {
        if (ch !== ' ') {
          const small = /[a-z]/.test(ch), kx = small ? 0.86 : 1, ky = small ? 0.74 : 1;
          for (const run of strokesOf(small ? ch.toUpperCase() : ch)) {
            const pts = run.map(p => [x + p[0] * u * kx, base + (p[1] - 6) * u * ky]);
            if (pts.length === 1) bar(pts[0][0], pts[0][1], pts[0][0], pts[0][1]);
            for (let i = 1; i < pts.length; i++) bar(pts[i - 1][0], pts[i - 1][1], pts[i][0], pts[i][1]);
          }
        }
        x += adv(ch);
      }
    });
    return { subpaths, bbox: bboxOf(subpaths) };
  }

  /* ═══ 4 · items: geometry, transforms ═══ */
  const T0 = it => !num(it.tx, 0) && !num(it.ty, 0) && num(it.sx, 1) === 1 && num(it.sy, 1) === 1 && !num(it.rot, 0);
  /* WEIGHT AND LINE WIDTH (27 Oct 2026). weightMm: how much thicker (thinner, below 0) every stroke of a filled shape is than its own drawing, in mm on the charm: a text's outlines
     are made from its words at that weight every time; a path's geometry already HAS its weight in it (a text saved and opened again comes back as its outlines with the weight it was
     saved with), so a new weight grows it by the difference. lwPt: a line's width; a line that names none is drawn at the width the laser file gives it (LW_LASER_PT). */
  const WT_MIN_MM = -0.3, WT_MAX_MM = 0.6, WT_STEP_MM = 0.01;
  const LW_LASER_PT = 0.25, LW_MIN_MM = 0.01, LW_MAX_MM = 2;   // (0.25 pt: what charm-nest-art-edit.js paintOf and charm-nest-pdf.js artOps write for a line that names no width)
  const weightOf = it => { const w = num(it && it.weightMm, 0); return Math.abs(w) < 1e-9 ? 0 : r9(clamp(w, WT_MIN_MM, WT_MAX_MM)); };
  const lwOf = it => { const v = it && it.lwPt != null && it.lwPt !== '' ? +it.lwPt : NaN; return fin(v) && v >= 0 ? v : LW_LASER_PT; };
  /** Can this part take a weight: a filled text, a hatched path, or filled words saved as their outlines (a path that keeps its words). A line engraving takes a width instead. */
  const weighable = it => !!it && (it.kind === 'text' || (it.kind === 'path' && (it.role === 'hatch' || (it.text != null && String(it.text) !== '')))) && paintFill(it);
  const EMPTY = Object.freeze([]);
  /* TEXT STYLE (CETEXT, Paul 28 Oct 2026: "I also don't see a way to change the text style and font style and alphabet style inside the charm editor as I had requested"): a text's bold
     (the family's heavier cut), italic (its letters slanted) and letter case (Paul's "alphabet style": CAPITALS, lowercase, Title Case, Small Capitals). The words stay as they were typed;
     the case is how they are drawn (Illustrator's All Caps and Small Caps), so "As typed" gives back what was typed. The case is made here for any engine; bold, italic and small
     capitals are asked of the engine (charm-nest-ce-text.js draws them; the stand-in draws them plain). */
  const CASES = ['upper', 'lower', 'title', 'small'];
  const caseOf = it => (it && CASES.includes(it.letterCase) ? it.letterCase : '');
  /** The words in a letter case ('small' is drawn by the engine, from words as typed). Title Case: each word's first letter a capital, the rest lowercase (after a space, a hyphen, a slash or a bracket). */
  function casedText(text, c) {
    const s = String(text == null ? '' : text);
    if (c === 'upper') return s.toLocaleUpperCase();
    if (c === 'lower') return s.toLocaleLowerCase();
    if (c === 'title') return s.toLocaleLowerCase().replace(/(^|[\s\-/([])(\p{L})/gu, (m, a, b) => a + b.toLocaleUpperCase());
    return s;
  }
  const styleKey = it => (it && it.kind === 'text' ? (it.bold ? 'b' : '') + (it.italic ? 'i' : '') + caseOf(it) : '');
  /** The engine as one styled text asks for it: its bold / italic / small capitals in the options (`sig` names the style, for a cache that counts letters: charm-nest-ce-extras.js). */
  function styledEngine(engine, it) {
    const sk = styleKey(it); if (!sk) return engine;
    const st = { bold: !!it.bold, italic: !!it.italic, smallCaps: caseOf(it) === 'small' };
    const f = (t, k, s, o) => engine(t, k, s, Object.assign({}, o, st)); f.sig = sk;
    return f;
  }
  /** The geometry provider: raw outlines of a leaf (a path's own subpaths, a text's outlines from the font engine, cached by its words, font, size, align and line
   *  gap), the raw box of any item and its transform matrix. Every pure function below takes one, so the font engine is a parameter and not a global. */
  function createGeo(textToPaths) {
    const engine = typeof textToPaths === 'function' ? textToPaths : builtinTextToPaths;
    const tcache = new Map(), pcache = new WeakMap();
    function textGeom(it) {
      const words = casedText(it.text, caseOf(it));   // (CETEXT: the words in their letter case, as the engine and a text layout both see them)
      const wt = weightOf(it);
      const lk = layKey(it);   // (28 Oct 2026, Design & Engrave: letter spacing and words along a path, laid out by CharmEditor.textLayout)
      const sk = styleKey(it);
      const key = [words, it.fontKey == null ? '' : it.fontKey, num(it.sizePt, 10), it.align || 'left', it.lineGap == null ? '' : it.lineGap, wt].join('\u0001') + (lk ? '\u0001' + lk : '') + (sk ? '\u0002' + sk : '');
      let g = tcache.get(key);
      if (g) { tcache.delete(key); tcache.set(key, g); return g; }
      let r = null;
      const eng = styledEngine(engine, it);
      if (words.trim()) { try { r = (lk && api.textLayout.layout(words === it.text ? it : Object.assign({}, it, { text: words }), eng)) || eng(words, it.fontKey, num(it.sizePt, 10), { align: it.align || 'left', lineGap: it.lineGap }); } catch (e) { r = null; } }
      let subpaths = r && Array.isArray(r.subpaths) ? r.subpaths : [];
      // (the weight: the font's own drawing grown or thinned by half of it on every edge, so a stroke of the letters is that much thicker; the engine always draws the font's own)
      if (wt && subpaths.length) subpaths = weighSubpaths(subpaths, wt * PT / 2, false);
      // the words' own box is the tight box of their outlines, as a path's is (an engine's bbox may be a layout box, with the ascent and the side bearings in it, and
      // the handles, the pivot and X / Y / W / H must all be about the same box); the engine's is used only when there is no ink
      const b = bboxOf(subpaths) || (r && Array.isArray(r.bbox) && r.bbox.length === 4 && r.bbox.every(fin) && r.bbox[2] >= r.bbox[0] && r.bbox[3] >= r.bbox[1] ? r.bbox.slice() : null);
      g = { subpaths, bbox: b };
      tcache.set(key, g); if (tcache.size > 800) tcache.delete(tcache.keys().next().value);
      return g;
    }
    function raw(it) {
      if (it.kind === 'text') return textGeom(it);
      const sp = Array.isArray(it.subpaths) ? it.subpaths : EMPTY;
      let g = pcache.get(sp);
      if (!g) { g = { subpaths: sp, bbox: bboxOf(sp) }; pcache.set(sp, g); }
      return g;
    }
    function box(it) {
      if (it.kind === 'group') { let b = null; for (const ch of it.children || []) b = union(b, drawn(ch, I)); return b; }
      return raw(it).bbox;
    }
    function matrix(it) {
      if (T0(it)) return I;
      const c = centreOf(box(it));
      const r = num(it.rot, 0) * Math.PI / 180, cs = Math.cos(r), sn = Math.sin(r), sx = num(it.sx, 1), sy = num(it.sy, 1);
      const a = cs * sx, b = sn * sx, cc = -sn * sy, d = cs * sy;
      return [a, b, cc, d, c[0] + num(it.tx, 0) - (a * c[0] + cc * c[1]), c[1] + num(it.ty, 0) - (b * c[0] + d * c[1])];
    }
    /** Tight box as drawn, under the parent's matrix P. */
    function drawn(it, P) {
      const W = mul(P || I, matrix(it));
      if (it.kind === 'group') { let b = null; for (const ch of it.children || []) if (!ch.hidden) b = union(b, drawn(ch, W)); return b; }
      const g = raw(it);
      const b = bboxOf(g.subpaths, W);
      if (b || it.kind !== 'text') return b;
      const q = quadOf(g.bbox, W); return q ? polyBox(q) : null;
    }
    return { raw, box, matrix, drawn, engine, forget: () => tcache.clear() };   // (forget: CE TEXT, 28 Oct 2026: a font the words need arrived, every text is made again from its words)
  }
  const quadOf = (b, W) => (b ? [ap(W, b[0], b[1]), ap(W, b[2], b[1]), ap(W, b[2], b[3]), ap(W, b[0], b[3])] : null);
  const polyBox = q => { let b = null; for (const p of q) b = union(b, [p[0], p[1], p[0], p[1]]); return b; };
  /** CharmEditor.textLayout (the header's EXTENSION POINTS): '' for words the font engine lays out alone; bentText: words that do not run straight (along a path). */
  const textLayoutOn = () => !!(api.textLayout && typeof api.textLayout.key === 'function' && typeof api.textLayout.layout === 'function');
  const layKey = it => { if (it.kind !== 'text' || !textLayoutOn()) return ''; try { return String(api.textLayout.key(it) || ''); } catch (e) { return ''; } };
  const bentText = it => { if (it.kind !== 'text' || !textLayoutOn() || typeof api.textLayout.bent !== 'function') return false; try { return !!api.textLayout.bent(it); } catch (e) { return false; } };

  /** Turn and two scales of a 2 × 2 map (its columns must be at right angles; ortho says whether they were). The sign of sx follows `sign` so a mirrored item stays
   *  mirrored the same way rather than flipping into "turned 180° and mirrored the other way", which draws the same and reads as a change nobody made. */
  function decompose(L, sign) {
    const a = L[0], b = L[1], c = L[2], d = L[3];
    const n1 = Math.hypot(a, b), n2 = Math.hypot(c, d);
    if (n1 < 1e-12 || n2 < 1e-12) return { sx: 1, sy: 1, rot: 0, ortho: false };
    const ortho = Math.abs(a * c + b * d) <= 1e-7 * n1 * n2;
    const sx = (sign < 0 ? -1 : 1) * n1, det = a * d - b * c;
    return { sx, sy: det / sx, rot: wrap180(Math.atan2(b / sx, a / sx) * 180 / Math.PI), ortho };
  }
  /** A leaf with the face-space map M applied on top of its own transform. Exact whenever the result is a turn and two scales; a path that would need a slant is
   *  redrawn (its geometry baked, its transform back to none); a text keeps its turn and the scales that keep its area (text has no slant to give). */
  function composeInto(it, M, geo) {
    const W = mul(M, geo.matrix(it));
    const c = centreOf(geo.box(it));
    const dec = decompose(W, num(it.sx, 1) < 0 ? -1 : 1);
    if (dec.ortho || it.kind === 'text') {
      const pc = ap(W, c[0], c[1]);
      const snap1 = v => (Math.abs(v - 1) < 1e-9 ? 1 : Math.abs(v + 1) < 1e-9 ? -1 : r9(v));
      return Object.assign({}, it, { tx: r9(pc[0] - c[0]), ty: r9(pc[1] - c[1]), sx: snap1(dec.sx), sy: snap1(dec.sy), rot: Math.abs(dec.rot) < 1e-9 ? 0 : r9(dec.rot) });
    }
    return Object.assign({}, it, { subpaths: transformSubpaths(geo.raw(it).subpaths, W), tx: 0, ty: 0, sx: 1, sy: 1, rot: 0 });
  }
  /** M applied to an item from the outside: a leaf takes it (unless locked), a group passes it, with its own transform, down to every leaf and keeps none itself.
   *  So transforms always end on the leaves and a group's own transform is back to none after any edit; `acc` carries the transforms of the groups above.
   *  M null: only the groups' own transforms are pushed down (normalising). force: locks are ignored (the clipboard, normalising). */
  function pushDown(it, M, geo, acc, force) {
    acc = acc || I;
    if (it.kind === 'group') {
      const G = mul(acc, geo.matrix(it));
      const lockAll = !force && !!it.locked;
      let same = T0(it);
      const kids = (it.children || []).map(ch => { const n = pushDown(ch, lockAll ? null : M, geo, G, force); if (n !== ch) same = false; return n; });
      return same ? it : Object.assign({}, it, { tx: 0, ty: 0, sx: 1, sy: 1, rot: 0, children: kids });
    }
    const eff = M && (force || !it.locked) ? mul(M, acc) : acc;
    return isI(eff) ? it : composeInto(it, eff, geo);
  }
  /** Words, font, size or alignment changed: the new outlines are placed so the text's anchor stays where it was on the charm (as Illustrator keeps a point text's
   *  origin), whatever its turn and scale. */
  function retext(it, patch, geo) {
    const n = Object.assign({}, it, patch);
    if (T0(it)) return n;
    const c0 = centreOf(geo.box(it)), c1 = centreOf(geo.box(n));
    const L = geo.matrix(it);
    const lin = (x, y) => [L[0] * x + L[2] * y, L[1] * x + L[3] * y];
    const a = lin(c0[0], c0[1]), b = lin(c1[0], c1[1]);
    n.tx = r9(num(it.tx, 0) + c0[0] - a[0] - c1[0] + b[0]); n.ty = r9(num(it.ty, 0) + c0[1] - a[1] - c1[1] + b[1]);
    return n;
  }
  /** A text stretched evenly takes the stretch into its point size (its outlines are drawn at that size and placed where they were), so the size on the bar is the
   *  size on the charm. Uneven stretches stay as sx / sy. */
  function foldTextScale(it, geo) {
    if (it.kind !== 'text' || bentText(it)) return it;   // (words along a path: their path is in their own drawing, and a stretch of the two stays a stretch)
    const sx = num(it.sx, 1), sy = num(it.sy, 1);
    if (!(sx > 0) || Math.abs(sx - sy) > 1e-6 * sx || Math.abs(sx - 1) < 1e-9) return it;
    const n = retext(Object.assign({}, it, { sx: 1, sy: 1 }), { sizePt: r9(num(it.sizePt, 10) * sx) }, geo);
    // retext kept the anchor under a 1:1 map; with the old scale folded in, the anchor under the OLD map must land where the new map puts it
    const W0 = geo.matrix(it), W1 = geo.matrix(n);
    const p0 = ap(W0, 0, 0), p1 = ap(W1, 0, 0);
    n.tx = r9(num(n.tx, 0) + p0[0] - p1[0]); n.ty = r9(num(n.ty, 0) + p0[1] - p1[1]);
    return n;
  }
  /** A part at a new weight (mm), drawn where it was: a text makes its outlines at that weight from its words; a path's own geometry (which already has its weight in it) is
   *  grown by the difference, in its own frame and so divided by its own scale, and placed so nothing else of it moves. Weight 0 is the part's own drawing (the field goes). */
  function weighItem(it, wMm, geo) {
    if (!weighable(it)) return it;
    const w1 = clamp(r9(+wMm || 0), WT_MIN_MM, WT_MAX_MM), w0 = weightOf(it);
    if (Math.abs(w1 - w0) < 1e-9) return it;
    const bare = n => { if (!n.weightMm) delete n.weightMm; return n; };
    if (it.kind === 'text') return bare(retext(it, { weightMm: w1 }, geo));
    const s = Math.sqrt(Math.abs(num(it.sx, 1) * num(it.sy, 1))) || 1;
    const sp = weighSubpaths(geo.raw(it).subpaths, (w1 - w0) * PT / 2 / s, !!(it.evenOdd || it.even || it.fillRule === 'evenodd'));
    if (sp === geo.raw(it).subpaths) return it;
    return bare(retext(it, { subpaths: sp, weightMm: w1 }, geo));
  }

  /* ═══ 4b · SHAREDSHAPE (Paul, 29 Oct 2026: "the user must always be able to unlock all the layers of any charm ... The back and front views must adapt simultaneously, so if a user is
     changing anything on the back ... that has a cut out or a rotation or anything that would affect also the front view in the front view must naturally adapt an exact same way in real time
     since it's the same charm it's like the same coin with two different sides"): the helpers; the workspace's shareShape uses them ═══ */
  const isM6 = m => Array.isArray(m) && m.length === 6 && m.every(fin);
  /** Every cut part of a tree (role 'cut', not words): id -> { it, P (its groups' matrix) }. */
  function cutLeaves(list, geo) {
    const out = new Map();
    const rec = (l, P) => { for (const it of l || []) { if (!it) continue; if (it.kind === 'group') rec(it.children, mul(P, geo.matrix(it))); else if (it.role === 'cut' && it.kind !== 'text') out.set(it.id, { it, P }); } };
    rec(list, I); return out;
  }
  /** A cut part's path as drawn (its own transform and its groups'), then under M. */
  const drawnCut = (e, geo, M) => transformSubpaths(geo.raw(e.it).subpaths, mul(M || I, mul(e.P, geo.matrix(e.it))));
  /** The points of two paths of the same operators, paired [[from, to]]; null when their operators differ (a path reshaped). */
  function pairPts(a, b) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return null; const out = [];
    for (let i = 0; i < a.length; i++) {
      const p = a[i], q = b[i]; if (!Array.isArray(p) || !Array.isArray(q) || p.length !== q.length) return null;
      for (let j = 0; j < p.length; j++) { const o = p[j], r = q[j]; if (!o || !r || o[0] !== r[0] || o.length !== r.length) return null; for (let k = 1; k < o.length; k++) out.push([o[k], r[k]]); }
    }
    return out;
  }
  /** The one affine map that takes every from to its to (least squares) and its worst miss in pt; null when the points do not pin one down. */
  function fitMap(pairs) {
    if (!pairs || pairs.length < 3) return null;
    let sxx = 0, sxy = 0, syy = 0, sx = 0, sy = 0, n = 0; const bx = [0, 0, 0], by = [0, 0, 0];
    for (const [a, b] of pairs) { const x = +a[0], y = +a[1]; sxx += x * x; sxy += x * y; syy += y * y; sx += x; sy += y; n++; bx[0] += x * b[0]; bx[1] += y * b[0]; bx[2] += b[0]; by[0] += x * b[1]; by[1] += y * b[1]; by[2] += b[1]; }
    const A = [[sxx, sxy, sx], [sxy, syy, sy], [sx, sy, n]];
    const solve = v => { const m = A.map((r, i) => r.concat(v[i])); for (let c = 0; c < 3; c++) { let pv = c; for (let r = c + 1; r < 3; r++) if (Math.abs(m[r][c]) > Math.abs(m[pv][c])) pv = r; if (Math.abs(m[pv][c]) < 1e-12) return null; [m[c], m[pv]] = [m[pv], m[c]]; for (let r = 0; r < 3; r++) if (r !== c) { const f = m[r][c] / m[c][c]; for (let k = c; k < 4; k++) m[r][k] -= f * m[c][k]; } } return [m[0][3] / m[0][0], m[1][3] / m[1][1], m[2][3] / m[2][2]]; };
    const X = solve(bx), Y = solve(by); if (!X || !Y) return null;
    const T = [X[0], Y[0], X[1], Y[1], X[2], Y[2]].map(v => (Math.abs(v) < 1e-12 ? 0 : v)); let miss = 0;
    for (const [a, b] of pairs) { const q = ap(T, +a[0], +a[1]); miss = Math.max(miss, Math.hypot(q[0] - b[0], q[1] - b[1])); }
    return { T, miss };
  }
  const SHAPE_MISS_PT = 0.02;
  /** No move at all, to the fit's own rounding (a lock taken off makes new parts that stand where they stood). */
  const nearI = T => Math.abs(T[0] - 1) < 1e-7 && Math.abs(T[1]) < 1e-7 && Math.abs(T[2]) < 1e-7 && Math.abs(T[3] - 1) < 1e-7 && Math.abs(T[4]) < 1e-6 && Math.abs(T[5]) < 1e-6;
  /** A turn and a move, nothing else (no scale, no mirror). */
  const isRigid = T => Math.abs(T[0] - T[3]) < 1e-4 && Math.abs(T[1] + T[2]) < 1e-4 && Math.abs(T[0] * T[0] + T[1] * T[1] - 1) < 1e-4;
  /** The map the whole shape now stands in against was (both cutLeaves), when every cut part of it is still there and moved as one body; else null. */
  function shapeMove(was, now, geo, M) {
    if (!was.size || was.size !== now.size) return null;
    const pairs = [];
    for (const [id, w] of was) { const e = now.get(id); if (!e) return null; const pp = pairPts(drawnCut(w, geo), drawnCut(e, geo, M)); if (!pp) return null; for (const x of pp) pairs.push(x); }
    const fit = fitMap(pairs);
    return fit && fit.miss < SHAPE_MISS_PT && !nearI(fit.T) ? fit.T : null;
  }
  /** Every part of a tree but its cut parts moved by T on top of all it has (a coin's other side turned with it); the cut parts keep only their groups' transforms, pushed down. */
  function followShape(list, T, geo, acc) {
    acc = acc || I;
    return (list || []).map(it => {
      if (it.kind === 'group') { const G = mul(acc, geo.matrix(it)); return Object.assign({}, it, { tx: 0, ty: 0, sx: 1, sy: 1, rot: 0, children: followShape(it.children || [], T, geo, G) }); }
      if (it.role === 'cut' && it.kind !== 'text') return isI(acc) ? it : composeInto(it, acc, geo);
      return composeInto(it, mul(T, acc), geo);
    });
  }

  /* ═══ 5 · the tree (immutable: every edit makes new arrays and objects where it changes, so a snapshot is a reference) ═══ */
  function walk(items, fn, parent, depth) {
    (items || []).forEach((it, i) => { fn(it, parent || null, i, depth || 0); if (it.kind === 'group') walk(it.children, fn, it, (depth || 0) + 1); });
  }
  /** id -> { it, parent, i, P (the parent's matrix in face space), anc (ancestor ids, top first) } */
  function indexTree(items, geo) {
    const map = new Map();
    const rec = (list, parent, P, anc) => (list || []).forEach((it, i) => {
      map.set(it.id, { it, parent, i, P, anc });
      if (it.kind === 'group') rec(it.children, it, mul(P, geo.matrix(it)), anc.concat(it.id));
    });
    rec(items, null, I, []);
    return map;
  }
  /** Items replaced (map id -> item) or removed (map id -> null), at any depth; a group left empty goes too (unless keepEmpty: a move that empties a group
   *  and fills it again in the same breath must not lose it on the way). */
  function replaceIn(items, map, keepEmpty) {
    let changed = false; const out = [];
    for (const it of items) {
      if (map.has(it.id)) { changed = true; const n = map.get(it.id); if (n) out.push(n); continue; }
      if (it.kind === 'group' && it.children) {
        const ch = replaceIn(it.children, map, keepEmpty);
        if (ch !== it.children) { changed = true; if (ch.length || keepEmpty) out.push(Object.assign({}, it, { children: ch })); continue; }
      }
      out.push(it);
    }
    return changed ? out : items;
  }
  const removeIds = (items, ids, keepEmpty) => replaceIn(items, new Map(ids.map(id => [id, null])), keepEmpty);
  /** Groups with nothing in them taken out. */
  function pruneEmpty(items) {
    let changed = false; const out = [];
    for (const it of items) {
      if (it.kind === 'group') {
        const ch = pruneEmpty(it.children || []);
        if (!ch.length) { changed = true; continue; }
        if (ch !== it.children) { changed = true; out.push(Object.assign({}, it, { children: ch })); continue; }
      }
      out.push(it);
    }
    return changed ? out : items;
  }
  /** The children of a parent (null: the top level) replaced by `list`. */
  function setList(items, parentId, list) {
    if (parentId == null) return list;
    return replaceInDeep(items, parentId, g => Object.assign({}, g, { children: list }));
  }
  function replaceInDeep(items, id, fn) {
    let hit = false;
    const rec = list => list.map(it => {
      if (it.id === id) { hit = true; return fn(it); }
      if (it.kind === 'group' && it.children) { const ch = rec(it.children); if (ch.some((c, i) => c !== it.children[i])) return Object.assign({}, it, { children: ch }); }
      return it;
    });
    const out = rec(items); return hit ? out : items;
  }
  const listOf = (items, parentId, ix) => (parentId == null ? items : ((ix.get(parentId) || {}).it || {}).children || []);
  /** Ids with none of their ancestors also listed (a group and its child both selected would move the child twice). */
  function topmost(ids, ix) {
    const set = new Set(ids.filter(id => ix.has(id)));
    return [...set].filter(id => !ix.get(id).anc.some(a => set.has(a)));
  }
  /** Every ancestor group of these ids with a transform of its own pushes it down to its leaves first, so an edit inside a group works in face space. */
  function normaliseAncestors(items, ids, geo) {
    let ix = indexTree(items, geo);
    for (const id of ids) {
      const e = ix.get(id); if (!e) continue;
      const top = e.anc.find(a => !T0(ix.get(a).it));
      if (!top) continue;
      const t = ix.get(top);
      items = replaceIn(items, new Map([[top, pushDown(t.it, null, geo, t.P, true)]]));
      ix = indexTree(items, geo);
    }
    return items;
  }
  /** Clean copies for the clipboard, each in face space (the groups above it pushed into it). */
  function copyItems(items, ids, geo) {
    const ix = indexTree(items, geo);
    return topmost(ids, ix).map(id => { const e = ix.get(id); return pushDown(e.it, null, geo, e.P, true); });
  }
  function reid(it, idf) {
    const o = Object.assign({}, it, { id: (idf || newId)(), source: 'added' });
    delete o._autoLock; delete o._lockedIn;
    if (it.kind === 'group') o.children = (it.children || []).map(ch => reid(ch, idf));
    return o;
  }
  /** Clipboard items as new items (new ids, source 'added'), moved by dx, dy pt. */
  /* KEEPCOPY (Paul, 22 Nov 2026: "I need the ability to copy a given feature of a charm inside the charm editor, then to close the charm editor open the charm editor on a different piece
     and then be able to paste that back in what I copied in the previous session"): the editor's copy outlives the workspace it was made in, as Illustrator's clipboard outlives a document:
     kept on the page (every workspace opened after it reads it) and in this browser's storage (a reload, another tab of the app), with the frame of the charm it was copied from, so
     pasted on another charm it lands in the same place on THAT charm. A copy too big for the storage still lives on the page. → clipKeep(clip) · clipLatest() → { items, at, ws, frame, mark } | null */
  const CLIP_KEY = 'ce.clip.v1', CLIP_MAX = 4000000;
  let sharedClip = null;
  function clipKeep(c) {
    sharedClip = c;
    try { const ls = root && root.localStorage; if (!ls) return; const str = JSON.stringify(c); if (str.length <= CLIP_MAX) ls.setItem(CLIP_KEY, str); else ls.removeItem(CLIP_KEY); } catch (e) { /* the page keeps it */ }
  }
  function clipLatest() {
    let best = sharedClip;
    try { const o = JSON.parse((root && root.localStorage && root.localStorage.getItem(CLIP_KEY)) || 'null'); if (o && Array.isArray(o.items) && o.items.length && (!best || +o.at > +best.at)) best = o; } catch (e) { /* the page's own */ }
    return best && Array.isArray(best.items) && best.items.length ? best : null;
  }
  const pasteItems = (clip, dx, dy, geo, idf) => (clip || []).map(it => pushDown(reid(it, idf), (dx || dy) ? tr(dx, dy) : null, geo, I, true));
  /** The ids as one new group, in their stacking order, where the topmost of them was. */
  function groupItems(items, ids, geo, gid) {
    items = normaliseAncestors(items, ids, geo);
    let ix = indexTree(items, geo);
    const sel = topmost(ids, ix);
    if (!sel.length) return { items, id: null };
    const order = []; walk(items, it => { if (sel.includes(it.id)) order.push(it.id); });
    const topId = order[order.length - 1], te = ix.get(topId);
    const parentId = te.parent ? te.parent.id : null;
    const sibs = listOf(items, parentId, ix);
    const at = sibs.slice(0, te.i).filter(s => !sel.includes(s.id)).length;
    const kids = order.map(id => ix.get(id).it);
    const roles = {}; kids.forEach(k => { roles[k.role] = (roles[k.role] || 0) + 1; });
    const role = Object.keys(roles).sort((a, b) => roles[b] - roles[a])[0] || 'art';
    const g = { id: gid || newId(), kind: 'group', role, source: 'added', name: 'Group', hidden: false, locked: false, tx: 0, ty: 0, sx: 1, sy: 1, rot: 0, children: kids };
    items = removeIds(items, sel, true);
    ix = indexTree(items, geo);
    const list = listOf(items, parentId, ix).slice();
    list.splice(Math.min(at, list.length), 0, g);
    return { items: pruneEmpty(setList(items, parentId, list)), id: g.id };
  }
  /** The group's children take its place (its transform pushed into them). */
  /* ISLANDS (Paul, 22 Nov 2026: "in the charm editor, I can't seem to ungroup a vectorized image which has several individual pieces in it that are not connected like words or letters,
     and I should be able to ungroup those ... Make sure the group works like an illustrator with the same keyboard shortcut"): a traced picture, or words made into outlines, is ONE path of
     many rings, which Ungroup left alone (it ungrouped groups only). Its separate PIECES are each outline with the holes directly inside it (an O keeps its hole, an A its counter); an
     outline standing inside a hole is a piece of its own. → [[subpath indexes], ...] in the path's own order; one list when the path is one piece. */
  function islandsOf(sps) {
    const R = (sps || []).map((sub, i) => {
      const f = flatten([sub])[0], pts = f ? f.pts : [];
      let a = 0, x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
      for (let k = 0; k + 1 < pts.length; k += 2) { const x = pts[k], y = pts[k + 1], nx = pts[(k + 2) % pts.length], ny = pts[(k + 3) % pts.length]; a += x * ny - nx * y; if (x < x0) x0 = x; if (x > x1) x1 = x; if (y < y0) y0 = y; if (y > y1) y1 = y; }
      return { i, pts, area: Math.abs(a / 2), box: [x0, y0, x1, y1], ring: !!f && pts.length >= 6 };
    });
    const up = R.map((_, i) => i), find = i => { while (up[i] !== i) { up[i] = up[up[i]]; i = up[i]; } return i; }, join = (a, b) => { a = find(a); b = find(b); if (a !== b) up[Math.max(a, b)] = Math.min(a, b); };
    const meet = (p, q) => !(p.box[2] < q.box[0] || q.box[2] < p.box[0] || p.box[3] < q.box[1] || q.box[3] < p.box[1]);
    const inside = (x, y, pts) => { let w = false; for (let k = 0, j = pts.length - 2; k < pts.length; j = k, k += 2) { const ax = pts[k], ay = pts[k + 1], bx = pts[j], by = pts[j + 1]; if ((ay > y) !== (by > y) && x < (bx - ax) * (y - ay) / (by - ay) + ax) w = !w; } return w; };
    const cross = (p, q) => {   // (the two outlines cross or touch: one piece)
      const P = p.pts, Q = q.pts, n = P.length, m = Q.length;
      for (let a = 0; a < n; a += 2) { const ax = P[a], ay = P[a + 1], bx = P[(a + 2) % n], by = P[(a + 3) % n]; if (Math.max(ax, bx) < q.box[0] || Math.min(ax, bx) > q.box[2] || Math.max(ay, by) < q.box[1] || Math.min(ay, by) > q.box[3]) continue;
        for (let c = 0; c < m; c += 2) { const cx = Q[c], cy = Q[c + 1], dx = Q[(c + 2) % m], dy = Q[(c + 3) % m];
          const d1 = (dx - cx) * (ay - cy) - (dy - cy) * (ax - cx), d2 = (dx - cx) * (by - cy) - (dy - cy) * (bx - cx), d3 = (bx - ax) * (cy - ay) - (by - ay) * (cx - ax), d4 = (bx - ax) * (dy - ay) - (by - ay) * (dx - ax);
          if (((d1 > 0) !== (d2 > 0) || d1 === 0 || d2 === 0) && ((d3 > 0) !== (d4 > 0) || d3 === 0 || d4 === 0)) return true; } }
      return false;
    };
    const rings = R.filter(r => r.ring), heavy = rings.reduce((t, r) => t + r.pts.length, 0) > 400000;
    // 1 · outlines that cross or touch are one piece
    if (!heavy) for (let a = 0; a < rings.length; a++) for (let b = a + 1; b < rings.length; b++) if (meet(rings[a], rings[b]) && cross(rings[a], rings[b])) join(rings[a].i, rings[b].i);
    // 2 · a ring wholly inside another (no crossing): its depth among the rings that hold it; a hole (odd) belongs to the smallest that holds it, an outline in a hole (even) is a piece of its own
    for (const r of rings) {
      let best = null, d = 0; const px = r.pts[0], py = r.pts[1];
      for (const o of rings) { if (o === r || !(o.area > r.area) || px < o.box[0] || px > o.box[2] || py < o.box[1] || py > o.box[3] || find(o.i) === find(r.i) || !inside(px, py, o.pts)) continue; d++; if (!best || o.area < best.area) best = o; }
      if (best && d % 2 === 1) join(r.i, best.i);
    }
    const groups = new Map(); for (const r of R) { const k = find(r.i); if (!groups.has(k)) groups.set(k, []); groups.get(k).push(r.i); }
    return [...groups.values()].map(g => g.sort((p, q) => p - q)).sort((p, q) => p[0] - q[0]);
  }
  /** Ungroup a path of several pieces (ISLANDS): one path per piece, each where it was (the same transform, paint and role), in place of the path. → { items, ids } (ids: [] when it is one piece) */
  /* UNGROUPALL (Paul 27 Nov 2026: "The ungroup must ungroup ALL items in a given selection ... the ungroup does not seem to separate the charm hoop from the rest of the charm ... certain black cutting outlines do not
     get fully ungrouped ... Research how illustrator does this and implement the exact same functionality"). Illustrator's Ungroup (Shift+Cmd+G) lifts one level of grouping a press, and a compound path is taken apart
     by Object > Compound Path > Release (Alt+Shift+Cmd+8), which makes every subpath its own path where it stood, with the compound's paint. Here ONE press does all of it for the selection: every group at every depth is
     lifted (ungroupAll) and a path of several pieces is released. A path drawn as LINES only (a stroke, no fill: the black cut lines, a hoop's two rings) is released as Illustrator releases it, every ring its own path,
     so a hoop that crosses its charm's outline comes away from it; a FILLED path keeps a hole with the shape it is cut from (ISLANDS: an O keeps its counter), since a hole released alone would fill in. */
  const lineOnly = it => !!it && !it.fill && !!it.stroke;
  function splitIslands(items, id, geo) {
    const ix = indexTree(items, geo), e = ix.get(id);
    if (!e || e.it.kind !== 'path' || e.it.locked) return { items, ids: [] };
    const groups = lineOnly(e.it) ? (e.it.subpaths || []).map((_, i) => [i]) : islandsOf(e.it.subpaths || []); if (groups.length < 2) return { items, ids: [] };
    // (each piece drawn where it was: the path's own turn and scale go into its points, as Illustrator's pieces stand where they stood; a transform kept on each would turn it about its OWN middle)
    const W = geo.matrix(e.it), base = String(e.it.name || 'Path');
    const parts = groups.map((g, k) => { const n = Object.assign({}, e.it, { id: newId(), name: `${base} ${k + 1}`, subpaths: transformSubpaths(g.map(i => e.it.subpaths[i]), W), tx: 0, ty: 0, sx: 1, sy: 1, rot: 0 }); for (const f of ['shape', 'clipOf', 'matrix', 'pivot', 'bbox']) delete n[f]; return n; });
    const parentId = e.parent ? e.parent.id : null, list = listOf(items, parentId, ix).slice();
    list.splice(e.i, 1, ...parts);
    return { items: setList(items, parentId, list), ids: parts.map(p => p.id) };
  }
  /** What Ungroup takes apart: a group, or a path of several pieces (ISLANDS; a path of one ring never asks). */
  const ungroupable = it => !!it && (it.kind === 'group' || (it.kind === 'path' && !it.locked && (it.subpaths || []).length > 1));
  function ungroupItem(items, gid, geo) {
    items = normaliseAncestors(items, [gid], geo);
    const ix = indexTree(items, geo), e = ix.get(gid);
    if (!e || e.it.kind !== 'group') return { items, ids: [] };
    const flat = pushDown(e.it, null, geo, I, true);
    const parentId = e.parent ? e.parent.id : null;
    const list = listOf(items, parentId, ix).slice();
    list.splice(e.i, 1, ...flat.children);
    return { items: setList(items, parentId, list), ids: flat.children.map(c => c.id) };
  }
  /** UNGROUPALL: the parts `ids` taken apart all the way down, in their places in the stack: every group at every depth lifted (its transform pushed into its children), every path of several pieces among them
   *  released (splitIslands); a locked part stays as it is. → { items, ids (what the selection becomes, in stacking order), split (paths made by releasing) } */
  function ungroupAll(items, ids, geo) {
    let next = items, split = 0;
    const apart = id => {
      const e = indexTree(next, geo).get(id); if (!e) return [];
      if (e.it.kind === 'group' && !e.it.locked) { const r = ungroupItem(next, id, geo); next = r.items; return r.ids.flatMap(apart); }
      if (e.it.kind === 'path' && !e.it.locked) { const r = splitIslands(next, id, geo); if (r.ids.length) { next = r.items; split += r.ids.length; return r.ids; } }
      return [id];
    };
    const out = []; for (const id of ids) out.push(...apart(id));
    return { items: next, ids: out, split };
  }
  /** Stacking order within each parent: 'forward' | 'backward' | 'front' | 'back'. */
  function arrange(items, ids, how, geo) {
    const ix = indexTree(items, geo);
    const sel = topmost(ids, ix), byParent = new Map();
    sel.forEach(id => { const p = ix.get(id).parent; const k = p ? p.id : null; if (!byParent.has(k)) byParent.set(k, []); byParent.get(k).push(id); });
    for (const [pid, mine] of byParent) {
      const list = listOf(items, pid, ix).slice(), on = new Set(mine);
      let out;
      if (how === 'front') out = list.filter(x => !on.has(x.id)).concat(list.filter(x => on.has(x.id)));
      else if (how === 'back') out = list.filter(x => on.has(x.id)).concat(list.filter(x => !on.has(x.id)));
      else {
        out = list;
        if (how === 'forward') { for (let i = out.length - 2; i >= 0; i--) if (on.has(out[i].id) && !on.has(out[i + 1].id)) { const t = out[i]; out[i] = out[i + 1]; out[i + 1] = t; } }
        else { for (let i = 1; i < out.length; i++) if (on.has(out[i].id) && !on.has(out[i - 1].id)) { const t = out[i]; out[i] = out[i - 1]; out[i - 1] = t; } }
      }
      items = setList(items, pid, out);
    }
    return items;
  }

  /* ═══ 6 · hit tests ═══ */
  const paintFill = it => (it.kind === 'text' ? !(it.role === 'line' || it.role === 'cut') : it.role === 'hatch' ? true : it.role === 'art' ? (!!it.fill || !it.stroke) : false);
  const paintStroke = it => (it.kind === 'text' ? (it.role === 'line' || it.role === 'cut') : (it.role === 'cut' || it.role === 'line') ? true : it.role === 'art' ? !!it.stroke : false);
  // (Paul, 28 Oct 2026: "the colour should be a greyscale using the black as base") a traced image's part (artGrey, charm-nest-ce-image.js) is drawn in its own grey, not its role's colour
  const greyOf = it => (it && it.artGrey && Array.isArray(it.fill) && it.fill.length >= 3 ? `rgb(${it.fill.slice(0, 3).map(v => Math.round(clamp(+v || 0, 0, 1) * 255)).join(',')})` : '');
  function distSeg(px, py, ax, ay, bx, by) {
    const dx = bx - ax, dy = by - ay, L = dx * dx + dy * dy;
    let t = L ? ((px - ax) * dx + (py - ay) * dy) / L : 0; t = clamp(t, 0, 1);
    return Math.hypot(px - ax - t * dx, py - ay - t * dy);
  }
  /** Face-space polylines of a leaf (cached for the last matrix it was asked with). */
  const polyCache = new WeakMap();
  function polysOf(it, W, geo) {
    const key = mkey(W), hit = polyCache.get(it);
    if (hit && hit.key === key) return hit;
    const g = geo.raw(it);
    let out;
    if (it.kind === 'text' && !bentText(it)) { const q = quadOf(g.bbox, W); out = q ? [{ pts: [].concat(...q), closed: true }] : []; }   // (words round a circle are found by their letters: their box is the whole circle's top)
    else out = flatten(g.subpaths).map(pl => { const p = new Array(pl.pts.length); for (let i = 0; i < p.length; i += 2) { const q = ap(W, pl.pts[i], pl.pts[i + 1]); p[i] = q[0]; p[i + 1] = q[1]; } return { pts: p, closed: pl.closed }; });
    let b = null; for (const pl of out) for (let i = 0; i < pl.pts.length; i += 2) b = union(b, [pl.pts[i], pl.pts[i + 1], pl.pts[i], pl.pts[i + 1]]);
    const rec = { key, polys: out, box: b }; polyCache.set(it, rec); return rec;
  }
  function hitLeaf(it, W, x, y, tol, geo) {
    const P = polysOf(it, W, geo);
    const lw = paintStroke(it) ? lwOf(it) / 2 : 0, pad = tol + lw;
    if (!P.box || x < P.box[0] - pad || x > P.box[2] + pad || y < P.box[1] - pad || y > P.box[3] + pad) return false;
    const fill = it.kind === 'text' || paintFill(it);
    let wind = 0, best = Infinity;
    for (const pl of P.polys) {
      const p = pl.pts, n = p.length / 2;
      const segs = pl.closed || fill ? n : n - 1;
      for (let i = 0; i < segs; i++) {
        const j = (i + 1) % n, ax = p[2 * i], ay = p[2 * i + 1], bx = p[2 * j], by = p[2 * j + 1];
        if (i < n - 1 || pl.closed) best = Math.min(best, distSeg(x, y, ax, ay, bx, by));
        if (fill) { if (ay <= y) { if (by > y && (bx - ax) * (y - ay) - (x - ax) * (by - ay) > 0) wind++; } else if (by <= y && (bx - ax) * (y - ay) - (x - ax) * (by - ay) < 0) wind--; }
      }
    }
    return (fill && wind !== 0) || best <= pad;
  }
  /** The topmost item under x, y (pt): the top-level item, or with deep the leaf itself (Alt reaches inside a group). Hidden and locked items are not hit. */
  function hitTest(items, x, y, tol, geo, opts) {
    opts = opts || {};
    const rec = (list, P, top) => {
      for (let i = list.length - 1; i >= 0; i--) {
        const it = list[i];
        if (!it || it.hidden || (it.locked && !opts.locked)) continue;
        const W = mul(P, geo.matrix(it));
        if (it.kind === 'group') { const r = rec(it.children || [], W, top || it); if (r) return r; continue; }
        if (opts.filter && !opts.filter(it)) continue;
        if (hitLeaf(it, W, x, y, tol, geo)) return { top: top || it, leaf: it };
      }
      return null;
    };
    const r = rec(items, I, null);
    return r ? (opts.deep ? r.leaf : r.top) : null;
  }
  function segHitsRect(ax, ay, bx, by, r) {
    const inR = (x, y) => x >= r[0] && x <= r[2] && y >= r[1] && y <= r[3];
    if (inR(ax, ay) || inR(bx, by)) return true;
    if (Math.max(ax, bx) < r[0] || Math.min(ax, bx) > r[2] || Math.max(ay, by) < r[1] || Math.min(ay, by) > r[3]) return false;
    const cross = (x1, y1, x2, y2, x3, y3, x4, y4) => {
      const d = (x2 - x1) * (y4 - y3) - (y2 - y1) * (x4 - x3); if (!d) return false;
      const t = ((x3 - x1) * (y4 - y3) - (y3 - y1) * (x4 - x3)) / d, u = ((x3 - x1) * (y2 - y1) - (y3 - y1) * (x2 - x1)) / d;
      return t >= 0 && t <= 1 && u >= 0 && u <= 1;
    };
    return cross(ax, ay, bx, by, r[0], r[1], r[2], r[1]) || cross(ax, ay, bx, by, r[2], r[1], r[2], r[3]) || cross(ax, ay, bx, by, r[0], r[3], r[2], r[3]) || cross(ax, ay, bx, by, r[0], r[1], r[0], r[3]);
  }
  function leafTouches(it, W, r, geo) {
    const P = polysOf(it, W, geo);
    if (!P.box || P.box[2] < r[0] || P.box[0] > r[2] || P.box[3] < r[1] || P.box[1] > r[3]) return false;
    for (const pl of P.polys) {
      const p = pl.pts, n = p.length / 2;
      for (let i = 0; i < (pl.closed ? n : n - 1); i++) { const j = (i + 1) % n; if (segHitsRect(p[2 * i], p[2 * i + 1], p[2 * j], p[2 * j + 1], r)) return true; }
    }
    // the box wholly inside a filled shape (or a text) touches it too
    return (it.kind === 'text' || paintFill(it)) && hitLeaf(it, W, (r[0] + r[2]) / 2, (r[1] + r[3]) / 2, 0, geo);
  }
  /** Everything a box [x0,y0,x1,y1] (pt) touches: top-level items (or leaves with deep), bottom first. Hidden and locked items are left out. */
  function touching(items, rect, geo, opts) {
    opts = opts || {};
    const r = [Math.min(rect[0], rect[2]), Math.min(rect[1], rect[3]), Math.max(rect[0], rect[2]), Math.max(rect[1], rect[3])];
    const out = [];
    const rec = (list, P) => {
      let any = false;
      for (const it of list || []) {
        if (it.hidden || it.locked) continue;
        const W = mul(P, geo.matrix(it));
        const t = it.kind === 'group' ? rec(it.children, W) : (leafTouches(it, W, r, geo) && (opts.deep && out.push(it), true));
        if (t) any = true;
      }
      return any;
    };
    for (const it of items) {
      if (it.hidden || it.locked) continue;
      const W = geo.matrix(it);
      if (it.kind === 'group') { if (opts.deep) rec(it.children, W); else if (rec(it.children, W)) out.push(it); }
      else if (leafTouches(it, W, r, geo)) out.push(it);
    }
    return out;
  }

  /* ═══ 7 · history (the studio's snapshot stack, J 11732-11823; snapshots are references, the tree being immutable) ═══ */
  class History {
    constructor(limit) { this.limit = limit || 120; this.back = []; this.fwd = []; }
    push(snap) { this.back.push(snap); if (this.back.length > this.limit) this.back.shift(); this.fwd.length = 0; }
    peekBack() { return this.back[this.back.length - 1] || null; }
    peekFwd() { return this.fwd[this.fwd.length - 1] || null; }
    undo(current) { if (!this.back.length) return null; this.fwd.push(current); return this.back.pop(); }
    redo(current) { if (!this.fwd.length) return null; this.back.push(current); return this.fwd.pop(); }
    get canUndo() { return this.back.length > 0; }
    get canRedo() { return this.fwd.length > 0; }
  }

  /* ═══ 8 · in and out: the items handed in, the items handed back, and what changed ═══ */
  /** The caller's items as the editor keeps them: copies (the caller's objects are never touched; geometry arrays are shared, never mutated), ids filled in, the roles
   *  in lockRoles locked with a mark that says the lock is the editor's and not a change. */
  function prepIn(items, lockRoles) {
    const lock = new Set(lockRoles || []);
    const rec = it => {
      if (!it || typeof it !== 'object') return null;
      const o = Object.assign({}, it);
      if (o.id == null || o.id === '') o.id = newId(); else o.id = String(o.id);
      if (o.kind !== 'text' && o.kind !== 'group') o.kind = 'path';
      if (!ROLES.includes(o.role)) o.role = o.kind === 'text' ? 'hatch' : 'art';
      if (lock.has(o.role) && !o.locked) { o._autoLock = true; o._lockedIn = !!it.locked; o.locked = true; }
      delete o.fixed;   // (SHAREDSHAPE, Paul 29 Oct 2026: "the user must always be able to unlock all the layers of any charm": no part is held by the editor; a lock is the person's to take off)
      if (o.kind === 'group') o.children = (it.children || []).map(rec).filter(Boolean);
      return o;
    };
    return (items || []).map(rec).filter(Boolean);
  }
  /** Items as they leave: internal marks gone, the editor's own locks taken back off, transforms written out, text outlined in face space, matrices stated. */
  function exportItems(items, geo, P) {
    P = P || I;
    return (items || []).map(it => {
      const o = {};
      for (const k of Object.keys(it)) if (k[0] !== '_') o[k] = it[k];
      if (it._autoLock) o.locked = !!it._lockedIn;
      o.tx = r9(num(it.tx, 0)); o.ty = r9(num(it.ty, 0)); o.sx = r9(num(it.sx, 1)); o.sy = r9(num(it.sy, 1)); o.rot = r9(num(it.rot, 0));
      o.hidden = !!it.hidden; o.locked = !!o.locked;
      const own = geo.matrix(it), W = mul(P, own);
      if (it.kind === 'group') { o.children = exportItems(it.children, geo, W); o.matrix = own.map(r9); }
      else if (it.kind === 'text') { o.subpaths = transformSubpaths(geo.raw(it).subpaths, W); }
      else { o.matrix = own.map(r9); o.pivot = centreOf(geo.box(it)).map(r9); }
      const b = it.kind === 'text' ? bboxOf(o.subpaths) : geo.drawn(it, P);
      o.bbox = b ? b.map(r9) : null;
      return o;
    });
  }
  const SKIP = new Set(['children', 'subpaths', 'matrix', 'pivot', 'bbox']);
  const DEF = { tx: 0, ty: 0, rot: 0, sx: 1, sy: 1, hidden: false, locked: false };
  function sameVal(a, b) {
    if (a === b) return true;
    if (typeof a === 'number' && typeof b === 'number') return Math.abs(a - b) <= 1e-9 * Math.max(1, Math.abs(a), Math.abs(b));
    if (a == null || b == null || typeof a !== 'object' || typeof b !== 'object') return false;
    if (Array.isArray(a) !== Array.isArray(b)) return false;
    const ka = Object.keys(a), kb = Object.keys(b);
    if (ka.length !== kb.length) return false;
    return ka.every(k => sameVal(a[k], b[k]));
  }
  function sameOwn(a, b) {
    if (a === b) return true;
    const keys = new Set(Object.keys(a).concat(Object.keys(b)));
    for (const k of keys) {
      if (SKIP.has(k) || k[0] === '_') continue;
      const va = a[k] === undefined ? DEF[k] : a[k], vb = b[k] === undefined ? DEF[k] : b[k];
      if (!sameVal(va, vb)) return false;
    }
    if (a.kind !== 'text' && a.kind !== 'group' && a.subpaths !== b.subpaths && !sameVal(a.subpaths || [], b.subpaths || [])) return false;
    return true;
  }
  /** What changed from `before` to `after` (both as exportItems gives them). */
  function diffFace(before, after) {
    const A = new Map(), B = new Map();
    walk(before, (it, p) => A.set(it.id, { it, p: p ? p.id : null }));
    walk(after, (it, p) => B.set(it.id, { it, p: p ? p.id : null }));
    const removed = [...A.keys()].filter(id => !B.has(id));
    const added = [], changed = {};
    const newIds = new Set([...B.keys()].filter(id => !A.has(id)));
    for (const [id, b] of B) {
      if (newIds.has(id)) { if (!(b.p && newIds.has(b.p))) added.push(b.it); continue; }
      const a = A.get(id);
      if (a.p !== b.p || !sameOwn(a.it, b.it)) changed[id] = b.it;
    }
    return { removed, changed, added };
  }
  const changeCount = d => d.removed.length + d.added.length + Object.keys(d.changed).length;

  /** Any item's outlines in face space (a group's leaves, a text's glyphs): for a caller that wants geometry and nothing else. */
  function outlinesOf(it, geo, P) {
    const W = mul(P || I, geo.matrix(it));
    if (it.kind === 'group') return [].concat(...(it.children || []).map(ch => outlinesOf(ch, geo, W)));
    return transformSubpaths(geo.raw(it).subpaths, W);
  }

  const model = { MM, PT, I, mul, ap, inv, tr, rotM, scM, about, isI, bboxOf, union, transformSubpaths, flatten, dOf, rectSP, ellipseSP, lineSP,
    createGeo, decompose, composeInto, pushDown, retext, foldTextScale, walk, indexTree, replaceIn, removeIds, pruneEmpty, topmost, normaliseAncestors, copyItems, pasteItems, reid,
    groupItems, ungroupItem, ungroupAll, islandsOf, splitIslands, ungroupable, arrange, hitTest, touching, History, prepIn, exportItems, diffFace, changeCount, outlinesOf, newId, paintFill, paintStroke,
    weighSubpaths, weighItem, weighable, weightOf, lwOf, inkArea, canWeigh, LW_LASER_PT, WT_MIN_MM, WT_MAX_MM };
  Object.assign(model, { polygonSP, polygonRatio });
  Object.assign(model, { casedText, caseOf, styledEngine, CASES });   // (CETEXT, 28 Oct 2026: the text's style, for node tests and the extensions)

  /* ════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════
     9 · THE WORKSPACE
     ════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════ */

  /* The studio's icons, verbatim where the studio has one (S line numbers in the header); the hand, the link and the zoom have none there and are drawn in the same
     hand: 24-unit box, 1.6 stroke, round ends. */
  const SV = (d, extra) => `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"${extra || ''}>${d}</svg>`;
  const IC = {
    select: SV('<path d="m4 3 7 17 2.2-6.8L20 11Z"/>'),
    marquee: SV('<rect x="3.5" y="4.5" width="17" height="15" rx="1" stroke-dasharray="3.2 2.6"/>'),
    text: SV('<path d="M5 7h14"/><path d="M12 7v11"/><path d="M9 18h6"/>'),
    rect: SV('<rect x="3.5" y="5.5" width="17" height="13" rx="1"/>'),
    ellipse: SV('<circle cx="12" cy="12" r="8.5"/>'),
    line: SV('<path d="M4 20 20 4"/>'),
    hand: SV('<path d="M8 12.5V5.6a1.4 1.4 0 0 1 2.8 0V11"/><path d="M10.8 10.6V4.4a1.4 1.4 0 0 1 2.8 0v6.2"/><path d="M13.6 10.8V5.6a1.4 1.4 0 0 1 2.8 0v6"/><path d="M16.4 11.4V8.6a1.4 1.4 0 0 1 2.8 0v5.2a7 7 0 0 1-7 7h-.9a6.4 6.4 0 0 1-5.2-2.7l-2.6-3.7a1.5 1.5 0 0 1 2.3-1.9L8 14.8"/>'),
    more: '<svg viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><circle cx="5" cy="12" r="1.8"/><circle cx="12" cy="12" r="1.8"/><circle cx="19" cy="12" r="1.8"/></svg>',
    undo: SV('<path d="M9 7H4v-5"/><path d="M4.5 7.2A9 9 0 1 1 3 15"/>', ' stroke-width="1.7"'),
    redo: SV('<path d="M15 7h5v-5"/><path d="M19.5 7.2A9 9 0 1 0 21 15"/>', ' stroke-width="1.7"'),
    up: SV('<path d="M12 19V5"/><path d="m6 11 6-6 6 6"/>', ' stroke-width="1.7"'),
    down: SV('<path d="M12 5v14"/><path d="m6 13 6 6 6-6"/>', ' stroke-width="1.7"'),
    group: SV('<path d="M3 8V3h5"/><path d="M16 3h5v5"/><path d="M21 16v5h-5"/><path d="M8 21H3v-5"/><rect x="6.5" y="6.5" width="6" height="6"/><rect x="11.5" y="11.5" width="6" height="6"/>'),
    ungroup: SV('<path d="M3 7V3h4"/><path d="M17 21h4v-4"/><rect x="3" y="9.5" width="7" height="7"/><rect x="14" y="4.5" width="7" height="7"/>'),
    del: SV('<path d="M4 6.5h16"/><path d="M9 6.5V4h6v2.5"/><path d="M6.5 6.5 7.5 20h9l1-13.5"/>'),
    layers: SV('<path d="m12 3 8 4-8 4-8-4Z"/><path d="m4 12 8 4 8-4"/><path d="m4 17 8 4 8-4"/>'),
    back: SV('<path d="M15 5 8 12l7 7"/>', ' stroke-width="1.9"'),   // (opts.back: the head's way back)
    // (weight: a shape and the same shape grown round it, Illustrator's "offset path"; stroke: lines of three widths, its "stroke weight")
    weight: SV('<rect x="8" y="8" width="8" height="8" rx=".6"/><rect x="4" y="4" width="16" height="16" rx="3.2" stroke-dasharray="2.2 2.2"/>'),
    stroke: SV('<path d="M4 6.5h16" stroke-width="1"/><path d="M4 12h16" stroke-width="2"/><path d="M4 17.8h16" stroke-width="3.2"/>', ' stroke-linecap="butt"'),
    link: SV('<path d="M9.5 14.5 14.5 9.5"/><path d="M11 6.6 12.6 5a3.6 3.6 0 0 1 5.1 5.1L16 11.7"/><path d="M13 17.4 11.4 19a3.6 3.6 0 0 1-5.1-5.1L8 12.3"/>'),
    eyeOn: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" aria-hidden="true"><path d="M3 12s3.5-6 9-6 9 6 9 6-3.5 6-9 6-9-6-9-6Z"/><circle cx="12" cy="12" r="2.4"/></svg>',
    eyeOff: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" aria-hidden="true"><path d="M3 3l18 18"/><path d="M10.6 6.3A9.6 9.6 0 0 1 12 6c5 0 9 4.5 9 6a11 11 0 0 1-2.6 3.4"/><path d="M6.2 8.6A11 11 0 0 0 3 12c0 1.5 4 6 9 6a9.5 9.5 0 0 0 3.5-.7"/></svg>',
    lockOn: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" aria-hidden="true"><rect x="4.5" y="10.5" width="15" height="10"/><path d="M8 10.5V7a4 4 0 0 1 8 0v3.5"/></svg>',
    lockOff: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" aria-hidden="true"><rect x="4.5" y="10.5" width="15" height="10"/><path d="M8 10.5V7a4 4 0 0 1 7.5-2"/></svg>',
    folder: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linejoin="round" aria-hidden="true"><path d="M3 7.5A1.5 1.5 0 0 1 4.5 6h4l2 2.5h7A1.5 1.5 0 0 1 19 10v7a1.5 1.5 0 0 1-1.5 1.5h-13A1.5 1.5 0 0 1 3 17Z"/></svg>',
    // (28 Oct 2026, the extension points: a file coming in, the Object menu, a panel at the side, a tool that brings no icon of its own)
    import: SV('<path d="M12 3.5v11"/><path d="m7.5 10 4.5 4.5 4.5-4.5"/><path d="M4 15.5v4h16v-4"/>'),
    object: SV('<rect x="4" y="4" width="7" height="7" rx=".6"/><rect x="13" y="13" width="7" height="7" rx=".6"/><path d="M15 4.5h4.5V9"/><path d="M9 19.5H4.5V15"/>'),
    panel: SV('<rect x="3.5" y="4.5" width="17" height="15" rx="1"/><path d="M14.5 4.5v15"/><path d="M16.5 8.5h2"/><path d="M16.5 11.5h2"/>'),
    tool: SV('<circle cx="12" cy="12" r="7.5"/><path d="M12 8.5v7"/><path d="M8.5 12h7"/>'),
    // (28 Oct 2026, live feedback: the Polygon in the Shapes menu; the magnet of the snapping switch)
    polygon: SV('<path d="M12 3.5 20 9.3 17 19h-10L4 9.3Z"/>'),
    magnet: SV('<path d="M5.5 4v7.5a6.5 6.5 0 0 0 13 0V4h-4v7.5a2.5 2.5 0 0 1-5 0V4Z"/><path d="M5.5 8h4"/><path d="M14.5 8h4"/>'),
    // (CETEXT, 28 Oct 2026: the words' alignment, three lines of text as every editor draws it)
    alignL: SV('<path d="M4 6h16"/><path d="M4 10.5h10"/><path d="M4 15h16"/><path d="M4 19.5h10"/>'),
    alignC: SV('<path d="M4 6h16"/><path d="M7 10.5h10"/><path d="M4 15h16"/><path d="M7 19.5h10"/>'),
    alignR: SV('<path d="M4 6h16"/><path d="M10 10.5h10"/><path d="M4 15h16"/><path d="M10 19.5h10"/>')
  };
  /* the cursor of a turn: a round arrow, white under black so it reads on the charm and on the room (28 Oct 2026: "cursors that say the action") */
  const ROT_CUR = 'url("data:image/svg+xml,' + encodeURIComponent('<svg xmlns="http://www.w3.org/2000/svg" width="24" height="24" viewBox="0 0 24 24" fill="none" stroke-linecap="round" stroke-linejoin="round">'
    + ['white" stroke-width="4', 'black" stroke-width="1.6'].map(k => `<path d="M7.2 16.6A6.6 6.6 0 1 1 17.6 15" stroke="${k}"/><path d="m4.2 14.4 3 2.6 2.7-3" stroke="${k}"/>`).join('') + '</svg>') + '") 12 12, grab';
  const RESIZE_CUR = ['ew-resize', 'nwse-resize', 'ns-resize', 'nesw-resize'];
  /* name · what it does in four words or fewer · the key that arms it (the studio's MK_TIPS, J 18882) */
  const TIPS = {
    select: ['Select', 'Move, resize, rotate', 'V'], marquee: ['Marquee', 'Select what a box touches', 'M'], text: ['Text', 'Click to place words', 'T'],
    shapes: ['Shapes', 'Rectangle, ellipse, line, polygon', 'R'], hand: ['Hand', 'Move around the charm', 'H'], more: ['More', 'Grid, guides, zoom', ''],
    undo: ['Undo', 'Take the last thing back', 'Mod+Z'], redo: ['Redo', 'Put it back', 'Mod+Shift+Z']
  };
  /* the instruction for the tool in hand, in the foot (the studio's MK_HINTS, J 9260) */
  const HINTS = {
    select: 'Click to select · Shift-click adds · drag on empty space to sweep · Ctrl-drag a handle: from the centre · Alt-click reaches inside a group · double-click words to edit',
    marquee: 'Drag a box · everything it touches is selected · Shift adds',
    text: 'Click where the words start, then type · click a text to edit it',
    rect: 'Drag a box · Shift for a square · Ctrl or Alt from the centre', ellipse: 'Drag an oval · Shift for a circle · Ctrl or Alt from the centre',
    line: 'Drag a line · Shift keeps it to 45° · Ctrl or Alt from the middle', polygon: 'Drag a polygon · ↑ ↓ while dragging: more or fewer sides · Shift keeps it regular · Ctrl or Alt from the centre', hand: 'Drag to move around · or hold Space with any tool'
  };
  /* the Zoom tool (28 Oct 2026): a magnifier in the same hand as the rest; Illustrator's Z */
  IC.zoom = SV('<circle cx="10.5" cy="10.5" r="6.3"/><path d="m15.2 15.2 5.3 5.3"/><path d="M7.9 10.5h5.2"/><path d="M10.5 7.9v5.2"/>');
  TIPS.zoom = ['Zoom', 'Click in · Alt-click out · drag a box', 'Z'];
  HINTS.zoom = 'Click to zoom in · Alt-click out · drag a box round what you want to see · double-click a part to fill the view with it';
  /* THE TOOLS PANEL'S ICONS (Illustrator workspace, 28 Oct 2026): the standard metaphors drawn in our own hand, in the weight of Illustrator's panel (a 24-unit box, thin
     outlines, the Selection arrow solid and the Direct Selection arrow hollow); a tool an extension registers is drawn from here when its id is known */
  const SA = (d, extra) => `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.25" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"${extra || ''}>${d}</svg>`;
  const ARROW = 'M7 3.6v15.6l3.9-3.7 2.7 6.1 2.3-1-2.7-6h5.5Z';
  const NIB = '<path d="M11 3.2 6.6 13.1 8.2 17.4h5.6l1.6-4.3Z"/><path d="M11 3.2v7"/><circle cx="11" cy="11.4" r="1.1"/><path d="M8.3 20.2h5.4"/>';
  const AIC = {
    select: SA(`<path d="${ARROW}" fill="currentColor"/>`),
    direct: SA(`<path d="${ARROW}"/>`),
    marquee: SA('<rect x="3.5" y="4.5" width="13" height="10" stroke-dasharray="2.2 1.8"/><path d="M14 12.5v8l2.2-2 1.6 3.3 1.3-.6-1.5-3.2h3Z" fill="currentColor" stroke-width=".8"/>'),
    pen: SA(NIB), anchorAdd: SA(NIB + '<path d="M17 17h5M19.5 14.5v5"/>'), anchorDel: SA(NIB + '<path d="M17 17h5"/>'),
    anchorConvert: SA('<path d="M4 19.5 12 5l8 14.5"/><rect x="10.6" y="3.6" width="2.8" height="2.8" fill="currentColor"/>'),
    text: SA('<path d="M5 6.2V4.5h14v1.7"/><path d="M12 4.5v15"/><path d="M9.3 19.5h5.4"/>'),
    line: SA('<path d="M5 19 19 5"/>'),
    rect: SA('<rect x="4" y="6" width="16" height="12"/>'),
    'shape-rrect': SA('<rect x="4" y="6" width="16" height="12" rx="3.2"/>'),
    ellipse: SA('<ellipse cx="12" cy="12" rx="8" ry="6.5"/>'),
    polygon: SA('<path d="M12 4 19.6 9.5 16.7 19H7.3L4.4 9.5Z"/>'),
    'shape-star': SA('<path d="m12 3.5 2.6 5.6 6 .7-4.5 4.1 1.2 6-5.3-3-5.3 3 1.2-6L3.4 9.8l6-.7Z"/>'),
    'shape-heart': SA('<path d="M12 19.5s-7.5-4.6-7.5-9.6A4 4 0 0 1 12 7.6a4 4 0 0 1 7.5 2.3c0 5-7.5 9.6-7.5 9.6Z"/>'),
    'shape-ring': SA('<circle cx="12" cy="12" r="7.5"/><circle cx="12" cy="12" r="4"/>'),
    'shape-necklace': SA('<circle cx="12" cy="12" r="6.5"/><circle cx="12" cy="12" r="3.8"/>'),   // (HOOPS, 11 Nov 2026: the Necklace Hoop, the small hoop; the Huggie Hoop, the large one)
    'shape-huggie': SA('<circle cx="12" cy="12" r="8.5"/><circle cx="12" cy="12" r="5.5"/>'),
    'shape-bail': SA('<circle cx="12" cy="7.5" r="3.6"/><path d="M6 21v-5.5a6 6 0 0 1 12 0V21"/>'),
    pencil: SA('<path d="M4.5 19.5 5.6 15 15.8 4.8l3.4 3.4L9 18.4Z"/><path d="m13.8 6.8 3.4 3.4"/><path d="m5.6 15 3.4 3.4"/>'),
    // (ER1, Paul 9 Nov 2026: Illustrator's Eraser, its own button after the Scissors (CES3's place): charm-nest-ce-eraser.js)
    eraser: SA('<path d="M14.6 4.1 20 9.5a1.4 1.4 0 0 1 0 2L11.6 19.9H7.4l-3.1-3.1a1.4 1.4 0 0 1 0-2Z"/><path d="m9 9.5 5.6 5.6"/><path d="M11.6 19.9h8.4"/>'),
    scissors: SA('<circle cx="6.5" cy="17" r="2.6"/><circle cx="17.5" cy="17" r="2.6"/><path d="M8.4 15.2 16.5 4.5M15.6 15.2 7.5 4.5"/>'),
    'cw-free': SA('<path d="M5.5 7.5 18 5l1 13.5-13.5 1Z" stroke-dasharray="2 1.5"/><rect x="4" y="6" width="3" height="3" fill="currentColor"/><rect x="16.5" y="3.5" width="3" height="3" fill="currentColor"/><rect x="17.5" y="17" width="3" height="3" fill="currentColor"/><rect x="4" y="18" width="3" height="3" fill="currentColor"/>'),
    'cw-persp': SA('<path d="M8.5 6h7l4 12.5h-15Z"/><path d="M12 6v12.5M6.2 13h11.6" stroke-dasharray="1.6 1.4"/>'),
    'cw-blend': SA('<rect x="3.5" y="12.5" width="6.5" height="6.5"/><circle cx="17" cy="8.5" r="3.6"/><path d="M10 13.5 13.8 11" stroke-dasharray="1.4 1.4"/>'),
    hand: IC.hand,
    zoom: SA('<circle cx="10.5" cy="10.5" r="6.3"/><path d="m15.2 15.2 5.3 5.3"/>'),
    more: '<svg viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><circle cx="6" cy="12" r="1.5"/><circle cx="12" cy="12" r="1.5"/><circle cx="18" cy="12" r="1.5"/></svg>',
    swap: SA('<path d="M6 8.5a4 4 0 0 1 4-4h6"/><path d="m14 2.5 2.2 2-2.2 2"/><path d="m8 6.5-2 2-2-2"/>'),
    screen: SA('<rect x="3.5" y="5" width="17" height="11.5"/><path d="M9 19.5h6M12 16.5v3"/>'),
    cols: '<svg viewBox="0 0 12 8" aria-hidden="true"><path d="M1.5 1 4.5 4 1.5 7M6.5 1l3 3-3 3" fill="none" stroke="currentColor" stroke-width="1.1"/></svg>',
    menu: SA('<path d="M5 7h14M5 12h14M5 17h14"/>'),
    close: SA('<path d="m7 7 10 10M17 7 7 17"/>')
  };
  /* Illustrator's names and letters for the hover cards when the shell is not loaded (charm-nest-ce-ai-shell.js TOOLS has the full list) */
  Object.assign(TIPS, {
    select: ['Selection Tool', 'Select, move, scale and rotate objects', 'V'], marquee: ['Marquee Selection Tool', 'Drag a box: everything it touches is selected', 'Q'],
    text: ['Type Tool', 'Click to place words; click words to edit them', 'T'], line: ['Line Segment Tool', 'Draw straight lines (Shift: 45°)', '\\'],
    rect: ['Rectangle Tool', 'Draw rectangles (Shift: square)', 'M'], ellipse: ['Ellipse Tool', 'Draw ellipses (Shift: circle)', 'L'], polygon: ['Polygon Tool', 'Draw polygons (↑ ↓ while dragging: sides)', ''],
    hand: ['Hand Tool', 'Move around the artboard (or hold Space)', 'H'], zoom: ['Zoom Tool', 'Click to zoom in, Alt-click out, drag a box', 'Z'], more: ['Edit Toolbar', 'Grid, guides, snapping and zoom', '']
  });
  const TOOL_NAME = { select: 'Selection', marquee: 'Marquee Selection', text: 'Type', rect: 'Rectangle', ellipse: 'Ellipse', line: 'Line Segment', polygon: 'Polygon', hand: 'Hand', zoom: 'Zoom' };
  /** Where each tool sits in Illustrator's Tools panel: its slot (tools sharing a slot share a flyout) and the groups, a line between each. */
  const AI_SLOT = { direct: 'direct', pen: 'pen', anchorAdd: 'pen', anchorDel: 'pen', anchorConvert: 'pen', pencil: 'pencil', scissors: 'scissors', eraser: 'eraser', 'cw-free': 'distort', 'cw-persp': 'distort', 'cw-blend': 'blend' };
  const SHAPE_ORDER = ['rect', 'shape-rrect', 'ellipse', 'polygon', 'shape-star', 'shape-heart', 'shape-necklace', 'shape-huggie', 'shape-bail'];
  /** The person's Illustrator preferences (charm-nest-ce-ai-shell.js writes them: Edit ▸ Preferences ▸ User Interface): read here too, so the workspace opens in them. */
  function aiPrefs() {
    let p = null; try { p = JSON.parse((root.localStorage && root.localStorage.getItem('ce.ai')) || 'null'); } catch (e) { p = null; }
    p = p && typeof p === 'object' ? p : {};
    return { ui: ['dark', 'mdark', 'mlight', 'light'].includes(p.ui) ? p.ui : 'mdark', canvas: p.canvas === 'white' ? 'white' : 'match', cols: p.cols === 2 ? 2 : 1 };
  }
  /* (the page's own copy of Source Sans 3, vendor/fonts beside this file: the UI font, loaded once as a FontFace so no stylesheet has to know where the page is) */
  const SCRIPT_BASE = (() => { try { const s = doc && doc.currentScript && doc.currentScript.src; return s ? new URL('.', s).href : ''; } catch (e) { return ''; } })();
  let uiFontAsked = false;
  function loadUiFont() {
    if (uiFontAsked || !doc || !doc.fonts || typeof root.FontFace !== 'function' || !SCRIPT_BASE) return; uiFontAsked = true;
    for (const [w, f] of [['400', 'SourceSans3-Regular.otf'], ['600', 'SourceSans3-Semibold.otf']]) {
      try { const ff = new root.FontFace('CE Source Sans 3', `url("${SCRIPT_BASE}vendor/fonts/${f}")`, { weight: w, style: 'normal' }); doc.fonts.add(ff); ff.load().catch(() => { /* the fallbacks: Adobe Clean where installed, the system's sans */ }); } catch (e) { /* old engines */ }
    }
  }

  const CSS = `
/* CES1: the editor's own top-layer dialog (shown modally last, over every window open): no box of its own, the workspace inside draws everything */
dialog.ce-layer.ce-layer{ position:fixed; inset:0; width:100%; height:100%; max-width:none; max-height:none; margin:0; padding:0; border:0; background:transparent; color:inherit; overflow:visible; outline:none;
  box-shadow:none; border-radius:0; transform:none; opacity:1; animation:none !important; transition:none !important; }
dialog.ce-layer.ce-layer::backdrop{ background:transparent; backdrop-filter:none; animation:none !important; }
.ce-hold{ position:absolute; inset:0; z-index:60; display:flex; align-items:center; justify-content:center; background:rgba(20,20,20,.35); cursor:progress; }
.ce-hold__card{ min-width:240px; padding:14px 18px; background:#2b2b2b; color:#efefef; border:1px solid #1a1a1a; box-shadow:0 10px 30px rgba(0,0,0,.4); font:600 13px/1.4 var(--ai-font,sans-serif); }
.ce-hold__bar{ position:relative; height:4px; margin-top:10px; overflow:hidden; background:#4a4a4a; border-radius:2px; }
.ce-hold__bar i{ position:absolute; top:0; bottom:0; left:-40%; width:40%; background:#378ef0; border-radius:2px; animation:ceHold 1s ease-in-out infinite; }
@keyframes ceHold{ to{ left:100%; } }
@media (prefers-reduced-motion: reduce){ .ce-hold__bar i{ animation-duration:2.4s; } }
.ce-root{
  --ink:#1c1d1d; --paper:#fff; --band:#faf9f7; --hair:#e6e4e0; --muted:#6d6a66; --gold:#a58a52; --gold-lt:#cdb98a;
  --hov:#f2eee4; --hov-line:#c6bfaf; --press:#e6dfcd; --on-hov:#33342f;
  --in:.11s cubic-bezier(.22,.9,.28,1); --press-t:.06s cubic-bezier(.3,.8,.4,1);
  --sans:'Nunito Sans','Helvetica Neue',Helvetica,Arial,sans-serif; --serif:'Cormorant','Hoefler Text',Georgia,serif;
  --rule:17px; --c-cut:#1c1d1d; --c-line:#d4291f; --c-hatch:#1a5fc4; --c-art:#57534e;
  --c-guide:#19a6c6; --c-guide-hot:#0e7f99;
  /* THE ILLUSTRATOR THEME (see the header's THEME TOKENS): Medium Dark, Illustrator's own default */
  --ai-frame:#3f3f3f; --ai-panel:#535353; --ai-panel-hi:#4a4a4a; --ai-pasteboard:#4a4a4a; --ai-border:#383838; --ai-input:#454545; --ai-input-border:#6b6b6b;
  --ai-text:#efefef; --ai-text-dim:#c4c4c4; --ai-text-disabled:#8d8d8d; --ai-hover:#5e5e5e; --ai-accent:#378ef0; --ai-accent-text:#fff;
  --ai-menu:#3d3d3d; --ai-menu-hover:#378ef0; --ai-menu-border:#2f2f2f; --ai-sep:#6a6a6a; --ai-tool-on:#3a3a3a; --ai-ruler:#4f4f4f; --ai-ruler-ink:#d9d9d9; --ai-ruler-tick:#9a9a9a;
  --ai-btn:#6a6a6a; --ai-shadow:0 6px 18px rgba(0,0,0,.45); --ai-sel:#4f80ff; --ai-smart:#e535e5;
  --ai-font:'CE Source Sans 3','Source Sans 3','Source Sans Pro','Adobe Clean',-apple-system,BlinkMacSystemFont,'Segoe UI',system-ui,sans-serif; --ai-fs:12px; --ai-row:24px;
  position:fixed; inset:0; z-index:2147482500; background:rgba(20,20,20,.5);
  font-family:var(--ai-font); font-size:var(--ai-fs); line-height:1.35; color:var(--ink); -webkit-font-smoothing:antialiased; text-align:left;
}
/* (the workspace's own regions take the theme's text colour; a panel or dialog of an extension file keeps the ink it was drawn for) */
.ce-appbar,.ce-props,.ce-doctabs,.ce-rail,.ce-foot,.ce-wrap .ce-rule{ color:var(--ai-text); }
.ce-root[data-ui="dark"]{ --ai-frame:#1f1f1f; --ai-panel:#323232; --ai-panel-hi:#2b2b2b; --ai-pasteboard:#262626; --ai-border:#1a1a1a; --ai-input:#1e1e1e; --ai-input-border:#4a4a4a;
  --ai-text:#e3e3e3; --ai-text-dim:#a9a9a9; --ai-text-disabled:#6c6c6c; --ai-hover:#404040; --ai-menu:#2b2b2b; --ai-menu-border:#121212; --ai-sep:#4a4a4a; --ai-tool-on:#1a1a1a;
  --ai-ruler:#2d2d2d; --ai-ruler-ink:#c8c8c8; --ai-ruler-tick:#777; --ai-btn:#4a4a4a; }
.ce-root[data-ui="mlight"]{ --ai-frame:#a6a6a6; --ai-panel:#b8b8b8; --ai-panel-hi:#adadad; --ai-pasteboard:#a3a3a3; --ai-border:#8e8e8e; --ai-input:#d5d5d5; --ai-input-border:#8a8a8a;
  --ai-text:#1b1b1b; --ai-text-dim:#3d3d3d; --ai-text-disabled:#767676; --ai-hover:#c9c9c9; --ai-accent:#1473e6; --ai-menu:#c6c6c6; --ai-menu-hover:#1473e6; --ai-menu-border:#8a8a8a;
  --ai-sep:#9c9c9c; --ai-tool-on:#9a9a9a; --ai-ruler:#c4c4c4; --ai-ruler-ink:#262626; --ai-ruler-tick:#6a6a6a; --ai-btn:#a0a0a0; --ai-shadow:0 6px 18px rgba(0,0,0,.28); }
.ce-root[data-ui="light"]{ --ai-frame:#e4e4e4; --ai-panel:#f1f1f1; --ai-panel-hi:#e8e8e8; --ai-pasteboard:#e2e2e2; --ai-border:#cbcbcb; --ai-input:#fff; --ai-input-border:#b3b3b3;
  --ai-text:#222; --ai-text-dim:#555; --ai-text-disabled:#a3a3a3; --ai-hover:#e1e1e1; --ai-accent:#1473e6; --ai-menu:#fbfbfb; --ai-menu-hover:#1473e6; --ai-menu-border:#c8c8c8;
  --ai-sep:#dadada; --ai-tool-on:#d0d0d0; --ai-ruler:#f4f4f4; --ai-ruler-ink:#333; --ai-ruler-tick:#8f8f8f; --ai-btn:#e1e1e1; --ai-shadow:0 6px 18px rgba(0,0,0,.18); }
.ce-root[data-canvas="white"]{ --ai-pasteboard:#fff; }
.ce-root *,.ce-root *::before,.ce-root *::after{ box-sizing:border-box; }
.ce-root button{ font-family:inherit; border-radius:0; margin:0; box-shadow:none; text-transform:none; letter-spacing:normal; line-height:1.2; min-width:0; min-height:0; }
.ce-root label{ font:inherit; letter-spacing:normal; text-transform:none; color:inherit; margin:0; }
.ce-root input,.ce-root textarea{ border-radius:0; box-shadow:none; margin:0; }
.ce-root [hidden]{ display:none !important; }
/* ── the frame: Application bar, Control bar, document tabs, the Tools panel at the left, the docked panels at the right, the status bar ── */
.ce-win{
  position:absolute; inset:0; background:var(--ai-frame); overflow:hidden; outline:none;
  display:grid; grid-template-columns:auto minmax(0,1fr) auto auto; grid-template-rows:auto auto auto minmax(0,1fr) auto;
}
.ce-head{ min-width:0; }
.ce-appbar{ grid-area:1/1/2/-1; display:flex; align-items:center; gap:2px; height:32px; padding:0 4px 0 2px; background:var(--ai-frame); border-bottom:1px solid var(--ai-border); position:relative; z-index:3; }
.ce-menubar{ flex:none; display:flex; align-items:stretch; height:100%; }
.ce-mb__t,.ce-mb__all{ flex:none; display:inline-flex; align-items:center; height:100%; padding:0 8px; border:0; background:none; color:var(--ai-text); font-size:var(--ai-fs); cursor:default; border-radius:0; }
.ce-mb__all{ display:none; padding:0 7px; } .ce-mb__all svg{ width:16px; height:16px; }
.ce-mb__t:hover,.ce-mb__all:hover{ background:var(--ai-hover); }
.ce-mb__t.is-open,.ce-mb__all.is-open{ background:var(--ai-menu-hover); color:var(--ai-accent-text); }
.ce-root .ce-mb__t:focus-visible,.ce-root .ce-mb__all:focus-visible{ outline:2px solid var(--ai-accent); outline-offset:-2px; }
.ce-id{ flex:1 1 auto; min-width:0; display:flex; align-items:baseline; justify-content:center; gap:8px; white-space:nowrap; overflow:hidden; padding:0 10px; }
.ce-id h2{ font:600 var(--ai-fs)/1.2 var(--ai-font); margin:0; letter-spacing:0; color:var(--ai-text); flex:none; max-width:55%; overflow:hidden; text-overflow:ellipsis; }
.ce-eyebrow{ font-size:11px; color:var(--ai-text-dim); overflow:hidden; text-overflow:ellipsis; min-width:0; }
.ce-icon{ flex:none; display:inline-flex; align-items:center; justify-content:center; gap:5px; height:24px; min-width:24px; padding:0 4px; border:1px solid transparent; border-radius:3px; background:transparent; color:var(--ai-text); cursor:pointer; font-size:11px; }
.ce-icon svg{ width:16px; height:16px; }
.ce-icon span{ display:none; }
.ce-icon b{ font-size:9px; font-weight:600; background:var(--ai-accent); color:var(--ai-accent-text); padding:0 4px; border-radius:6px; }
.ce-icon:not(.is-on):hover{ background:var(--ai-hover); }
.ce-icon.is-on{ background:var(--ai-tool-on); border-color:var(--ai-border); }
.ce-appbar .ce-drop{ flex:none; }
.ce-close{ width:28px; color:var(--ai-text-dim); } .ce-close svg{ width:14px; height:14px; } .ce-close:hover{ color:var(--ai-text); }
.ce-appbar__sep{ flex:none; width:1px; height:16px; background:var(--ai-sep); margin:0 4px; }
/* (opts.back, 28 Oct 2026: the way back to where the editor was opened from, first in the bar, so it is never taken for one of the editor's own tools) */
.ce-back{ flex:none; display:inline-flex; align-items:center; gap:4px; height:24px; padding:0 10px 0 4px; margin-right:2px; border:1px solid var(--ai-input-border); border-radius:12px; background:transparent; color:var(--ai-text); cursor:pointer; font-size:var(--ai-fs); font-weight:600; white-space:nowrap; }
.ce-back svg{ width:14px; height:14px; } .ce-back:hover{ background:var(--ai-hover); } .ce-back:focus-visible{ outline:2px solid var(--ai-accent); outline-offset:1px; }
@media (max-width:640px){ .ce-back{ padding:0 4px; } .ce-back span{ display:none; } }   /* (a phone: the arrow alone, its words in its title) */
/* the commit area, at the right of the Application bar where Illustrator has its Share button: Cancel and Save as Spectrum buttons */
.ce-hist{ flex:none; display:flex; gap:1px; }
.ce-hist__b{ width:26px; height:24px; border:0; border-radius:3px; background:transparent; cursor:pointer; color:var(--ai-text); display:inline-flex; align-items:center; justify-content:center; }
.ce-hist__b svg{ width:14px; height:14px; }
.ce-hist__b:not(:disabled):hover{ background:var(--ai-hover); }
.ce-hist__b:disabled{ color:var(--ai-text-disabled); cursor:default; }
.ce-actions{ display:flex; gap:6px; flex:none; align-items:center; margin-left:4px; }
.ce-draft{ flex:none; font-size:11px; opacity:.7; white-space:nowrap; margin-left:auto; padding-right:6px; }
.ce-draft:empty{ display:none; }
.ce-btn{ display:inline-flex; align-items:center; justify-content:center; gap:8px; border:1px solid var(--ink); background:var(--ink); color:#fff; cursor:pointer; font-weight:700; font-size:11.5px; text-transform:uppercase !important; letter-spacing:.26em !important; padding:11px 24px; transition:background var(--in), border-color var(--in), color var(--in), transform var(--press-t); }
.ce-btn:active{ transform:translateY(1px); }
.ce-btn--ghost{ background:transparent; border-color:transparent; color:var(--muted); padding:11px 12px; }
.ce-btn--ghost:hover,.ce-btn--ghost:focus-visible{ background:var(--hov); border-color:var(--hov-line); color:var(--ink); }
.ce-btn--gold{ background:var(--gold); border-color:var(--gold); }
.ce-btn--gold:hover{ background:#a2854b; border-color:#a2854b; }
.ce-btn--gold:active{ background:#8f7644; }
.ce-btn--ink:hover{ background:var(--on-hov); border-color:var(--on-hov); }
.ce-appbar .ce-btn,.ce-ask__card .ce-btn,.ce-aibtn{ height:24px; padding:0 12px; border-radius:12px; font:600 var(--ai-fs)/1 var(--ai-font); text-transform:none !important; letter-spacing:0 !important; white-space:nowrap;
  border:1px solid var(--ai-input-border); background:transparent; color:var(--ai-text); transform:none; position:relative; }
.ce-appbar .ce-btn:hover,.ce-ask__card .ce-btn:hover,.ce-aibtn:hover{ background:var(--ai-hover); border-color:var(--ai-text-dim); color:var(--ai-text); }
.ce-appbar .ce-btn--gold,.ce-ask__card .ce-btn--gold,.ce-ask__card .ce-btn--ink,.ce-aibtn--cta{ background:var(--ai-accent); border-color:var(--ai-accent); color:var(--ai-accent-text); }
.ce-appbar .ce-btn--gold:hover,.ce-ask__card .ce-btn--gold:hover,.ce-ask__card .ce-btn--ink:hover,.ce-aibtn--cta:hover{ background:#1a6fd6; border-color:#1a6fd6; color:var(--ai-accent-text); }
.ce-appbar .ce-btn:disabled{ opacity:.55; cursor:default; }
.ce-root .ce-appbar .ce-btn:focus-visible,.ce-root .ce-ask__card .ce-btn:focus-visible,.ce-root .ce-aibtn:focus-visible{ outline:2px solid var(--ai-accent); outline-offset:2px; }
.ce-ask__b:has(> [data-ask="alt"]){ flex-direction:column-reverse; align-items:stretch; gap:8px; }   /* (three answers: one column, "Save and go back" first, then Discard, then Keep editing) */
.ce-short{ display:none; }
/* (27 Oct 2026: a bar that would not fit says the role in one word, Hatch, Line, and the menu says the rest) */
.ce-props.is-tight .ce-long{ display:none; } .ce-props.is-tight .ce-short{ display:inline; }
/* ── the document tabs: Front and Back, the piece as the document (Illustrator's tabs under the Control bar) ── */
.ce-doctabs{ grid-area:3/2/4/3; display:flex; align-items:flex-end; height:26px; padding:0; background:var(--ai-frame); border-bottom:1px solid var(--ai-border); overflow:hidden; }
.ce-doctabs .ce-seg{ display:flex; height:100%; border:0; align-items:stretch; }
.ce-doctabs .ce-seg button{ position:relative; display:inline-flex; align-items:center; gap:0; height:100%; padding:0 14px 0 12px; border:0; border-right:1px solid var(--ai-border); background:var(--ai-panel-hi);
  color:var(--ai-text-dim); font:400 var(--ai-fs)/1 var(--ai-font); cursor:pointer; white-space:nowrap; max-width:46vw; }
.ce-doctabs .ce-seg button.is-on{ background:var(--ai-pasteboard); color:var(--ai-text); }
.ce-doctabs .ce-seg button:not(.is-on):not(:disabled):hover{ background:var(--ai-hover); color:var(--ai-text); }
.ce-doctabs .ce-seg button:disabled{ color:var(--ai-text-disabled); cursor:default; }
.ce-dt__n{ display:inline-block; max-width:24ch; overflow:hidden; text-overflow:ellipsis; vertical-align:bottom; }
.ce-dt__z{ color:var(--ai-text-dim); margin-left:4px; }
/* ── the Tools panel (Illustrator's toolbar: single column, » for two, flyout triangles, Fill / Stroke and the screen mode at its foot) ── */
.ce-rail{ grid-area:3/1/6/2; align-self:stretch; display:flex; flex-direction:column; align-items:center; width:auto; padding:0 0 6px; background:var(--ai-panel); border-right:1px solid var(--ai-border); min-height:0; overflow:visible; position:relative; z-index:2; }
.ce-rail__head{ flex:none; align-self:stretch; display:flex; align-items:center; justify-content:flex-start; height:13px; padding:0 3px; background:var(--ai-panel-hi); border-bottom:1px solid var(--ai-border); }
.ce-rail__cols{ width:14px; height:11px; padding:0; border:0; background:none; color:var(--ai-text-dim); cursor:pointer; display:inline-flex; align-items:center; justify-content:center; }
.ce-rail__cols svg{ width:9px; height:7px; } .ce-rail__cols:hover{ color:var(--ai-text); }
.ce-rail.is-2col .ce-rail__cols svg{ transform:scaleX(-1); }
.ce-tools{ display:grid; grid-template-columns:32px; gap:1px 0; padding:4px 3px 0; justify-items:center; }
.ce-rail.is-2col .ce-tools{ grid-template-columns:32px 32px; }
.ce-tsep{ grid-column:1/-1; justify-self:stretch; height:1px; background:var(--ai-sep); margin:3px 2px; opacity:.7; }
.ce-tool{ position:relative; width:32px; height:28px; padding:0; display:inline-flex; align-items:center; justify-content:center; border:0; border-radius:3px; background:none; cursor:default; color:var(--ai-text); }
.ce-tool svg{ width:20px; height:20px; }
.ce-tool.is-on{ background:var(--ai-tool-on); }
.ce-tool:not(.is-on):hover{ background:var(--ai-hover); }
.ce-rail .ce-drop__b::after{ content:""; position:absolute; right:2px; bottom:2px; width:0; height:0; border-left:4px solid transparent; border-bottom:4px solid currentColor; opacity:.75; pointer-events:none; }
.ce-paint{ flex:none; position:relative; width:52px; height:46px; margin:8px 0 2px; }
.ce-paint__sw{ position:absolute; width:24px; height:24px; padding:0; border:1px solid var(--ai-border); cursor:pointer; background:#fff; }
.ce-paint__sw--fill{ left:6px; top:5px; z-index:1; }
.ce-paint__sw--stroke{ left:18px; top:17px; background:transparent; border:6px solid #000; box-shadow:inset 0 0 0 1px var(--ai-border), 0 0 0 1px var(--ai-border); }
.ce-paint__sw.is-front{ z-index:2; }
.ce-paint__sw.is-none{ background:linear-gradient(to top right,#fff calc(50% - 1px),#e2262b calc(50% - 1px),#e2262b calc(50% + 1px),#fff calc(50% + 1px)) !important; }
.ce-paint__sw--stroke.is-none{ border-color:#fff; background:linear-gradient(to top right,transparent calc(50% - 1px),#e2262b calc(50% - 1px),#e2262b calc(50% + 1px),transparent calc(50% + 1px)) !important; }
.ce-paint__mini{ position:absolute; width:14px; height:14px; padding:0; border:0; background:none; color:var(--ai-text-dim); cursor:pointer; display:inline-flex; align-items:center; justify-content:center; }
.ce-paint__mini svg{ width:12px; height:12px; } .ce-paint__mini:hover{ color:var(--ai-text); }
.ce-paint__mini--swap{ right:2px; top:0; } .ce-paint__mini--def{ left:1px; bottom:0; }
.ce-paint__mini--def i{ position:absolute; width:6px; height:6px; border:1px solid #000; background:#fff; } .ce-paint__mini--def i + i{ left:6px; top:6px; background:#000; border-color:#fff; outline:1px solid #000; }
.ce-scr{ flex:none; width:32px; height:24px; margin-top:4px; border:0; border-radius:3px; background:none; color:var(--ai-text); cursor:pointer; display:inline-flex; align-items:center; justify-content:center; }
.ce-scr svg{ width:18px; height:18px; } .ce-scr:hover{ background:var(--ai-hover); }
/* ── the Control bar (Illustrator's Control panel: what is selected and its properties, one row) ── */
.ce-props{ grid-area:2/1/3/-1; display:flex; align-items:center; flex-wrap:nowrap; gap:6px; min-width:0; height:34px; padding:0 8px; background:var(--ai-panel); border-bottom:1px solid var(--ai-border); overflow:hidden; position:relative; z-index:2; }
.ce-props > *{ flex:0 0 auto; height:22px; }
.ce-props > span:not(.ce-refpt){ display:inline-flex; align-items:center; }
/* (a bar that would not fit sheds, as Illustrator's Control panel does: first the section labels and the long names, then the reference point and the kind) */
.ce-props.is-tight .ce-ctl__lab{ display:none; } .ce-props.is-tight [data-drop="font"] .ce-prop{ min-width:0; } .ce-props.is-tight [data-drop="fstyle"] .ce-prop{ min-width:0; } .ce-props.is-tight .ce-size input{ width:50px; }
.ce-props.is-tighter .ce-refpt,.ce-props.is-tighter .ce-ctl__kind{ display:none; } .ce-props.is-tighter .ce-size input{ width:44px; } .ce-props.is-tighter{ gap:4px; }
.ce-ctl__kind{ flex:none; font-size:var(--ai-fs); color:var(--ai-text); min-width:72px; padding-right:2px; white-space:nowrap; }
.ce-ctl__lab{ flex:none; font-size:var(--ai-fs); color:var(--ai-text-dim); white-space:nowrap; text-decoration:underline dotted; text-underline-offset:2px; text-decoration-color:var(--ai-text-disabled); }
.ce-ctl__sep{ flex:none; width:1px; height:20px; background:var(--ai-sep); opacity:.8; }
.ce-ctl__grow{ flex:1 1 auto !important; min-width:0; }
/* GROUPBTN (Paul, 18 Nov 2026: "I don't see the options to group and ungroup ... the same icons ... placed where an Illustrator-trained user would expect it"): Group (Cmd/Ctrl+G) and Ungroup (Shift+Cmd/Ctrl+G) are in the Object menu, the right-click menu and
   the Properties panel's Quick Actions; the Control bar, which every window width shows, carries them as two icon buttons too, lit by the selection (two or more things: Group; a group: Ungroup). */
.ce-ctl__grp{ display:inline-flex; align-items:center; gap:2px; flex:none; margin:0 6px 0 2px; }
.ce-ctl__ib{ width:28px; height:24px; display:inline-flex; align-items:center; justify-content:center; padding:0; border:1px solid var(--ai-input-border,#6b6b6b); border-radius:4px; background:transparent; color:var(--ai-text,#efefef); cursor:pointer; }
.ce-ctl__ib svg{ width:16px; height:16px; }
.ce-ctl__ib:not(:disabled):hover{ background:rgba(255,255,255,.12); }
.ce-ctl__ib:disabled{ opacity:.38; cursor:default; }
.ce-prop{ display:inline-flex; align-items:center; gap:6px; white-space:nowrap; height:22px; border:1px solid var(--ai-input-border); border-radius:2px; background:var(--ai-input); cursor:pointer; padding:0 6px;
  font-size:var(--ai-fs); font-weight:400; letter-spacing:0; text-transform:none; color:var(--ai-text); flex:0 0 auto; }
.ce-prop:not(:disabled):hover{ border-color:var(--ai-text-dim); }
.ce-prop:disabled{ opacity:.45; cursor:default; }
.ce-prop svg{ width:16px; height:16px; }
.ce-caret{ width:0; height:0; margin-left:2px; flex:none; border-left:3.5px solid transparent; border-right:3.5px solid transparent; border-top:4px solid currentColor; opacity:.8; }
.ce-fontA{ font-size:12px; font-weight:600; letter-spacing:0; text-transform:none; }
.ce-fontname{ max-width:110px; overflow:hidden; text-overflow:ellipsis; }
.ce-props [data-drop="font"] .ce-prop{ min-width:150px; justify-content:space-between; }
.ce-props [data-drop="fstyle"] .ce-prop{ min-width:82px; justify-content:space-between; }
.ce-props [data-drop="role"] .ce-prop{ gap:4px; padding:0 5px 0 3px; }
.ce-ctl__sw{ width:16px; height:16px; flex:none; display:inline-block; border:1px solid var(--ai-border); background:#fff; position:relative; }
.ce-ctl__sw.is-stroke{ background:transparent; border:4px solid #000; box-shadow:0 0 0 1px var(--ai-border); }
.ce-ctl__sw.is-none{ background:linear-gradient(to top right,#fff calc(50% - 1px),#e2262b calc(50% - 1px),#e2262b calc(50% + 1px),#fff calc(50% + 1px)) !important; border-color:var(--ai-border) !important; border-width:1px !important; }
.ce-ctl__para{ display:inline-flex; gap:1px; }
.ce-ctl__para .ce-tsbtn{ min-width:24px; height:22px; padding:0 3px; }
/* (CETEXT, Paul 28 Oct 2026: "the text style and font style and alphabet style": the Font menu is the words' one menu: Style (Bold, Italic, the alignment) and the Alphabet as
   rows of buttons at its top, every engraving font below, each drawn in itself with its kind beside it) */
.ce-menu--text{ min-width:268px; }
.ce-tsrow{ display:flex; align-items:center; gap:3px; padding:2px 10px 6px; }
.ce-tsgap{ width:10px; flex:none; }
.ce-tsbtn{ min-width:30px; height:26px; padding:0 6px; border:1px solid var(--ai-input-border); border-radius:2px; background:var(--ai-input); cursor:pointer; color:var(--ai-text); display:inline-flex; align-items:center; justify-content:center; font-size:13px; line-height:1; flex:none; }
.ce-tsbtn b{ font-weight:800; font-family:Georgia,serif; } .ce-tsbtn i{ font-family:Georgia,serif; font-weight:600; }
.ce-tsbtn svg{ width:15px; height:15px; }
.ce-tsbtn:hover{ border-color:var(--ai-text-dim); }
.ce-tsbtn.is-on{ background:var(--ai-tool-on); border-color:var(--ai-text-dim); color:var(--ai-text); box-shadow:inset 0 0 0 1px var(--ai-accent); }
.ce-tsbtn.is-off{ opacity:.35; cursor:default; }
.ce-tsbtn--case{ font-weight:600; font-size:12.5px; }
.ce-tsname{ margin-left:6px; font-weight:600; color:var(--ai-text); text-transform:none; letter-spacing:0; }
.ce-item.ce-font{ font-size:16px; height:auto; min-height:var(--ai-row); padding:4px 18px 4px 26px; text-transform:none; letter-spacing:0; }
.ce-item.ce-font[data-kind]::after{ content:attr(data-kind); margin-left:auto; padding-left:14px; font:400 10.5px/1 var(--ai-font); color:var(--ai-text-dim); white-space:nowrap; }
.ce-item.ce-font:hover[data-kind]::after{ color:var(--ai-accent-text); }
.ce-menu:has(.ce-font){ min-width:250px; }
/* position and size, then the angle: Illustrator's Transform fields (X: Y: W: H:, the link between W and H, the reference point before them) */
.ce-refpt{ flex:none; display:grid; grid-template-columns:repeat(3,5px); grid-template-rows:repeat(3,5px); gap:1px; padding:1.5px; border:1px solid var(--ai-input-border); border-radius:2px; background:var(--ai-input); }
.ce-refpt button{ width:5px; height:5px; padding:0; border:1px solid var(--ai-text-dim); background:transparent; cursor:pointer; border-radius:0; }
.ce-refpt button.is-on{ background:var(--ai-text); border-color:var(--ai-text); }
.ce-refpt button:hover{ border-color:var(--ai-text); }
.ce-sizes{ display:inline-flex; align-items:center; flex:0 0 auto; gap:4px; height:22px; }
.ce-size{ display:inline-flex; align-items:center; gap:4px; flex:0 0 auto; height:100%; }
.ce-size__f{ display:inline-flex; align-items:center; gap:3px; padding:0; height:100%; cursor:text; }
.ce-size__f > span{ font-size:var(--ai-fs); color:var(--ai-text-dim); }
.ce-size__f > span::after{ content:":"; }
.ce-size__f--rot > span::after{ content:""; }
.ce-size input{ width:58px; height:22px; border:1px solid var(--ai-input-border); border-radius:2px; padding:0 5px; background:var(--ai-input); outline:none; font-family:inherit; font-size:var(--ai-fs); color:var(--ai-text); text-align:left; -moz-appearance:textfield; }
.ce-size input:focus{ border-color:var(--ai-accent); box-shadow:0 0 0 1px var(--ai-accent); }
.ce-size input:disabled{ color:var(--ai-text-disabled); background:transparent; border-color:var(--ai-border); }
.ce-size__sep{ align-self:center; flex:0 0 auto; width:1px; height:20px; background:var(--ai-sep); opacity:.7; margin:0 2px; }
.ce-size__link{ align-self:center; width:18px; height:22px; border:0; background:none; cursor:pointer; color:var(--ai-text-disabled); display:inline-flex; align-items:center; justify-content:center; padding:0; border-radius:2px; }
.ce-size__link svg{ width:13px; height:13px; }
.ce-size__link.is-on{ color:var(--ai-text); }
.ce-size__link:hover{ background:var(--ai-hover); }
.ce-size__u{ padding:0 2px 0 0; font-style:normal; font-size:11px; color:var(--ai-text-dim); line-height:22px; }
.ce-size__f--rot > span{ font-size:14px; line-height:1; position:relative; top:-1px; }
.ce-size__f--rot input{ width:46px; }
.ce-size__u--deg{ font-size:12px; padding:0 2px 0 0; }
.ce-num{ display:inline-flex; align-items:center; gap:4px; height:22px; padding:0 4px 0 2px; border:1px solid var(--ai-input-border); border-radius:2px; background:var(--ai-input); flex:0 0 auto; color:var(--ai-text); }
.ce-num input{ width:38px; border:0; padding:0; outline:none; background:none; font-family:inherit; font-size:var(--ai-fs); color:var(--ai-text); text-align:right; height:auto; }
.ce-num i{ font-style:normal; font-size:11px; color:var(--ai-text-dim); }
.ce-num b{ font-weight:400; color:var(--ai-text-dim); }
.ce-num:focus-within{ border-color:var(--ai-accent); box-shadow:0 0 0 1px var(--ai-accent); }
.ce-num__b{ flex:none; width:20px; height:20px; margin:0; padding:0; border:0; background:none; cursor:pointer; color:var(--ai-text-dim); display:inline-flex; align-items:center; justify-content:center; border-radius:2px; }
.ce-num__b svg{ width:15px; height:15px; }
.ce-num__b:hover{ background:var(--ai-hover); color:var(--ai-text); }
.ce-num__b.is-on{ color:var(--ai-accent); }
.ce-num--thick{ padding:0 4px 0 1px; gap:3px; } .ce-num--thick input{ width:38px; }
.ce-seg{ display:inline-flex; flex:0 0 auto; border:1px solid var(--ai-input-border); border-radius:2px; height:22px; }
.ce-seg button{ border:0; background:var(--ai-input); padding:0 9px; cursor:pointer; font-size:var(--ai-fs); color:var(--ai-text-dim); }
.ce-seg button + button{ border-left:1px solid var(--ai-input-border); }
.ce-seg button.is-on{ background:var(--ai-tool-on); color:var(--ai-text); }
.ce-seg button:not(.is-on):not(:disabled):hover{ background:var(--ai-hover); color:var(--ai-text); }
.ce-seg button:disabled{ opacity:.45; cursor:default; }
.ce-sw{ width:12px; height:12px; flex:none; display:inline-block; position:relative; }
.ce-sw--cut{ border:1.5px solid var(--c-cut); background:#fff; }
.ce-sw--line{ border:1.5px solid var(--c-line); background:#fff; }
.ce-sw--hatch{ background:var(--c-hatch); }
.ce-sw--art{ background:var(--c-art); }
.ce-sw--art.is-outline{ background:#fff; border:1.5px solid var(--c-art); }
.ce-sw--mixed{ background:linear-gradient(135deg,var(--c-line) 0 50%,var(--c-hatch) 50% 100%); }
.ce-sw.is-text{ background:none; border:0; font-size:12px; font-weight:800; line-height:12px; text-align:center; }
.ce-sw.is-text.ce-sw--cut{ color:var(--c-cut); } .ce-sw.is-text.ce-sw--line{ color:var(--c-line); } .ce-sw.is-text.ce-sw--hatch{ color:var(--c-hatch); } .ce-sw.is-text.ce-sw--art{ color:var(--c-art); }
/* ── menus: Illustrator's (one row 24 px, the check column, the name, the shortcut column at the right, ▸ for a submenu; the row under the pointer in Spectrum blue) ── */
.ce-drop{ position:relative; flex:0 0 auto; }
.ce-menu{ position:fixed; z-index:20; min-width:200px; max-height:min(80vh,640px); max-width:min(360px,calc(100vw - 16px)); overflow-y:auto; overflow-x:hidden; background:var(--ai-menu); color:var(--ai-text);
  border:1px solid var(--ai-menu-border); border-radius:4px; padding:4px 0; box-shadow:var(--ai-shadow); font-size:var(--ai-fs); }
.ce-aimenu{ min-width:220px; max-width:min(420px,calc(100vw - 16px)); }
.ce-rail .ce-menu{ min-width:200px; }
.ce-menu__head{ font-size:11px; font-weight:600; color:var(--ai-text-dim); padding:6px 18px 3px 26px; }
.ce-item.ce-alphafind{ display:grid; gap:2px; text-align:left; height:auto; padding:5px 18px 5px 26px; }
.ce-item.ce-alphafind small{ font:400 11px/1.3 "Noto Sans",system-ui,sans-serif; color:var(--ai-text-dim); }
.ce-menu__note{ font-size:11px; line-height:1.5; color:var(--ai-text-dim); padding:7px 18px 4px 26px; border-top:1px solid var(--ai-sep); margin-top:4px; max-width:340px; }
.ce-menu__note b{ color:var(--ai-text); font-weight:600; }
.ce-item{ position:relative; display:flex; align-items:center; gap:8px; width:100%; min-height:var(--ai-row); text-align:left; border:0; background:none; cursor:default; padding:0 18px 0 26px; font-size:var(--ai-fs); color:var(--ai-text); white-space:nowrap; }
.ce-root .ce-item{ min-height:var(--ai-row); line-height:1.25; }
.ce-item svg{ width:16px; height:16px; flex:none; opacity:.85; margin-left:-20px; }
.ce-item em{ font-style:normal; margin-left:auto; padding-left:28px; font-size:var(--ai-fs); color:var(--ai-text-dim); white-space:nowrap; }
.ce-item:hover:not(.is-off),.ce-item:focus-visible:not(.is-off),.ce-aimi.is-open{ background:var(--ai-menu-hover); color:var(--ai-accent-text); outline:none; }
.ce-item:hover:not(.is-off) em,.ce-item:focus-visible:not(.is-off) em,.ce-aimi.is-open em{ color:var(--ai-accent-text); }
.ce-item:focus{ outline:none; }
.ce-item.is-on::before,.ce-aimi.is-chk::before{ content:"✓"; position:absolute; left:9px; top:50%; transform:translateY(-50%); font-size:11px; line-height:1; }
.ce-item.is-on{ font-weight:400; }
.ce-item.is-off{ color:var(--ai-text-disabled); cursor:default; }
.ce-item.is-off em{ color:var(--ai-text-disabled); }
.ce-item--danger:not(.is-off):hover{ background:#d7373f; }
.ce-tick{ display:none; }
.ce-item--tog.is-on::before{ content:"✓"; }
.ce-aimi__l{ overflow:hidden; text-overflow:ellipsis; }
.ce-aimi--sub{ padding-right:24px; }
.ce-aimi--sub::after{ content:""; position:absolute; right:9px; top:50%; margin-top:-4px; border-top:4px solid transparent; border-bottom:4px solid transparent; border-left:5px solid currentColor; opacity:.85; }
.ce-aisub{ position:relative; }
.ce-menu__sep{ height:1px; background:var(--ai-sep); margin:4px 0; }
@keyframes cePopDown{ from{ opacity:0; } to{ opacity:1; } }
.ce-menu.is-in,.ce-menu.is-in--right{ animation:cePopDown .08s linear; }
/* ── the work area: rulers and the pasteboard (C 4939-4995, 5207-5228) ── */
.ce-wrap{ grid-area:4/2/5/3; min-height:0; min-width:0; display:grid; grid-template-columns:var(--rule) minmax(0,1fr); grid-template-rows:var(--rule) minmax(0,1fr); background:var(--ai-pasteboard); }
.ce-wrap.is-norulers{ grid-template-columns:0 minmax(0,1fr); grid-template-rows:0 minmax(0,1fr); }
.ce-wrap.is-norulers .ce-rule{ visibility:hidden; }
.ce-rule{ display:block; background:var(--ai-ruler); min-width:0; min-height:0; width:100%; height:100%; }
.ce-rule__corner{ grid-area:1/1; border-right:1px solid var(--ai-border); border-bottom:1px solid var(--ai-border); font-size:7px; color:var(--ai-ruler-ink); display:flex; align-items:center; justify-content:center; }
.ce-rule--x{ grid-area:1/2; border-bottom:1px solid var(--ai-border); }
.ce-rule--y{ grid-area:2/1; border-right:1px solid var(--ai-border); }
/* (28 Oct 2026) the corner is the zero point's handle, the rulers give guides */
.ce-root button.ce-rule__corner{ padding:0; border-top:0; border-left:0; background:var(--ai-ruler); cursor:crosshair; touch-action:none; position:relative; color:var(--ai-ruler-tick); }
.ce-root button.ce-rule__corner:hover{ color:var(--ai-ruler-ink); background:var(--ai-hover); }
.ce-rule__corner.is-moved::after{ content:""; position:absolute; right:2px; bottom:2px; width:4px; height:4px; background:var(--ai-accent); }
.ce-rule--x{ cursor:row-resize; touch-action:none; } .ce-rule--y{ cursor:col-resize; touch-action:none; }
.ce-view{ position:absolute; left:0; top:0; width:100%; height:100%; overflow:hidden; display:block; pointer-events:none; }
/* (the charm's own paths are never what a press lands on: the editor finds the part under the hand itself, so the browser is spared hit-testing hundreds of curves on every move) */
.ce-art{ pointer-events:none; }
/* a pan slides what is drawn (the workspace's slide()): each sliding layer on the compositor, drawn past its own edges */
.ce-selo{ position:absolute; left:0; top:0; width:100%; height:100%; overflow:hidden; display:block; pointer-events:none; }
.ce-selo .u-sel{ fill:none; stroke:var(--ai-sel); stroke-width:1; }
.ce-stage.is-fastpan .ce-art,.ce-stage.is-fastpan .ce-ui,.ce-stage.is-fastpan .ce-view,.ce-stage.is-fastpan .ce-selo{ overflow:visible; will-change:transform; }
.ce-stage.is-fastpan .ce-paper{ will-change:transform; }
/* A LONG LAYERS LIST COSTS THE ZOOM NOTHING (28 Oct 2026): rows off the list's screen are not drawn at all, and a row's quiet eye and lock are drawn only when the row is under
   the hand or the button has the keys; what they look like does not change. */
.ce-layers .ce-layer,.ce-layers .ce-sw{ position:static; }
.ce-layers .ce-layer{ content-visibility:auto; contain-intrinsic-block-size:auto 31px; }
.ce-layers .ce-layer__b.is-quiet{ opacity:1; } .ce-layers .ce-layer__b.is-quiet svg{ display:none; }
.ce-layers .ce-layer:hover .ce-layer__b.is-quiet svg,.ce-layers .ce-layer__b.is-quiet:focus-visible svg{ display:block; }
.ce-view .v-guide{ stroke:var(--c-guide); stroke-width:1; shape-rendering:crispEdges; }
.ce-view .v-guide.is-hot{ stroke:var(--c-guide-hot); stroke-width:2; }
.ce-view .v-guide.is-off{ stroke-dasharray:3 3; opacity:.55; }
.ce-view .v-zero{ stroke:var(--ai-accent); stroke-width:1; stroke-dasharray:4 3; shape-rendering:crispEdges; }
.ce-view .v-zero-dot{ fill:#fff; stroke:var(--ai-accent); stroke-width:1.5; }
.ce-view .v-zbox{ fill:rgba(28,29,29,.05); stroke:#000; stroke-width:1; stroke-dasharray:2 2; }
.ce-view .v-dim rect{ fill:#4b4b4b; } .ce-view .v-dim text{ fill:#fff; font:400 10px var(--ai-font); }
.ce-stage[data-tool="zoom"]{ cursor:zoom-in; } .ce-stage[data-tool="zoom"].is-alt{ cursor:zoom-out; }
.ce-stage.is-guide-x{ cursor:col-resize; } .ce-stage.is-guide-y{ cursor:row-resize; }
.ce-zoomtype{ display:flex; align-items:center; gap:6px; margin:2px 8px 4px; height:24px; padding:0 6px; border:1px solid var(--ai-input-border); border-radius:2px; background:var(--ai-input); cursor:text; }
.ce-zoomtype:focus-within{ border-color:var(--ai-accent); }
.ce-zoomtype input{ flex:1 1 auto; min-width:0; width:60px; border:0; padding:0; outline:none; background:none; font-family:inherit; font-size:var(--ai-fs); color:var(--ai-text); text-align:right; height:auto; font-variant-numeric:tabular-nums; }
.ce-zoomtype i{ font-style:normal; font-size:11px; color:var(--ai-text-dim); }
.ce-root .ce-zoomtype input:focus-visible{ outline:none; }
/* WHITEAREA (Paul, 24 Nov 2026: "the white background work area should always be larger than the charm. This entire area should be a work area and not just the small square in the center"): white and gridded everywhere */
.ce-stage{ grid-area:2/2; position:relative; overflow:hidden; background:#fff; touch-action:none; user-select:none; -webkit-user-select:none; cursor:default; }
.ce-stage[data-tool="text"]{ cursor:text; }
.ce-stage[data-tool="marquee"],.ce-stage[data-tool="rect"],.ce-stage[data-tool="ellipse"],.ce-stage[data-tool="line"]{ cursor:crosshair; }
.ce-stage[data-tool="hand"],.ce-stage.is-space{ cursor:grab; }
.ce-stage.is-panning{ cursor:grabbing; }
/* the artboard: white, a hairline edge and Illustrator's drop shadow on the pasteboard */
.ce-paper{ position:absolute; pointer-events:none; visibility:hidden; }
.ce-art,.ce-ui{ position:absolute; left:0; top:0; width:100%; height:100%; overflow:hidden; display:block; }
.ce-ui{ pointer-events:none; }
.ce-art .ce-p{ vector-effect:non-scaling-stroke; fill:none; stroke:none; stroke-width:max(calc(var(--lw, .25) * var(--k, 1) * 1px), var(--hair, 1px)); stroke-linejoin:round; stroke-linecap:round; }
.ce-art .ce-p.is-fill.ce-p--cut{ fill:var(--c-cut); } .ce-art .ce-p.is-stroke.ce-p--cut{ stroke:var(--c-cut); }
.ce-art .ce-p.is-fill.ce-p--line{ fill:var(--c-line); } .ce-art .ce-p.is-stroke.ce-p--line{ stroke:var(--c-line); }
.ce-art .ce-p.is-fill.ce-p--hatch{ fill:var(--c-hatch); } .ce-art .ce-p.is-stroke.ce-p--hatch{ stroke:var(--c-hatch); }
.ce-art .ce-p.is-fill.ce-p--art{ fill:var(--c-art); } .ce-art .ce-p.is-stroke.ce-p--art{ stroke:var(--c-art); }
.ce-art .ce-p.is-evenodd{ fill-rule:evenodd; }
.ce-art .ce-grid path{ fill:none; vector-effect:non-scaling-stroke; stroke-width:1px; shape-rendering:crispEdges; }
.ce-art .ce-grid .g-fine{ stroke:rgba(28,29,29,.045); } .ce-art .ce-grid .g-mm{ stroke:rgba(28,29,29,.10); } .ce-art .ce-grid .g-five{ stroke:rgba(28,29,29,.17); }
/* selection furniture, in screen pixels: Illustrator's (the layer colour, light blue: the bounding box, its hollow square handles, the paths selected; the smart guides magenta) */
.ce-ui .u-hover{ fill:none; stroke:var(--ai-sel); stroke-width:1.5; opacity:.95; }
.ce-ui .u-sel{ fill:none; stroke:var(--ai-sel); stroke-width:1; }
.ce-ui .u-box{ fill:none; stroke:var(--ai-sel); stroke-width:1; }
.ce-ui .u-box--under{ fill:none; stroke:rgba(255,255,255,.6); stroke-width:3; }
.ce-ui .u-box.is-many{ stroke:var(--ai-sel); }
.ce-ui .u-h{ fill:#fff; stroke:var(--ai-sel); stroke-width:1; pointer-events:all; }
.ce-ui .u-h[data-h="nw"],.ce-ui .u-h[data-h="se"]{ cursor:nwse-resize; } .ce-ui .u-h[data-h="ne"],.ce-ui .u-h[data-h="sw"]{ cursor:nesw-resize; }
.ce-ui .u-h[data-h="n"],.ce-ui .u-h[data-h="s"]{ cursor:ns-resize; } .ce-ui .u-h[data-h="e"],.ce-ui .u-h[data-h="w"]{ cursor:ew-resize; }
.ce-ui .u-h[data-h="rot"]{ cursor:grab; }
.ce-ui .u-stem{ stroke:var(--ai-sel); stroke-width:1; }
.ce-ui .u-marq{ fill:none; stroke:#000; stroke-width:1; stroke-dasharray:2 2; }
.ce-ui .u-draft{ fill:none; stroke:var(--ai-sel); stroke-width:1; }
.ce-ui .u-gd{ stroke:var(--ai-smart); stroke-width:1; } .ce-ui .u-gd--mid{ stroke:var(--ai-smart); stroke-dasharray:4 3; } .ce-ui .u-gd--frame{ stroke:var(--ai-smart); opacity:.75; }
.ce-ui .u-dim rect{ fill:#4b4b4b; } .ce-ui .u-dim text{ fill:#fff; font:400 10px var(--ai-font); }
/* the one text editor (C 3940-3946) */
.ce-editor{ position:absolute; z-index:6; resize:none; overflow:hidden; background:rgba(255,255,255,.98); border:1px solid var(--ai-sel); box-shadow:0 6px 20px rgba(0,0,0,.28);
  padding:6px 9px; line-height:1.35; color:#1c1d1d; font-family:var(--ai-font); font-size:14px; outline:none; min-width:160px; width:220px; max-width:calc(100% - 12px); }
/* ── the status bar (the document window's foot: the zoom, the artboard navigator, the tool in hand) ── */
.ce-foot{ grid-area:5/2/6/3; display:flex; align-items:center; gap:8px; height:24px; padding:0 6px; background:var(--ai-panel); border-top:1px solid var(--ai-border); min-width:0; font-size:11px; color:var(--ai-text); }
.ce-foot .ce-drop{ flex:none; }
.ce-foot .ce-prop{ height:18px; padding:0 4px; font-size:11px; border-color:var(--ai-input-border); }
.ce-zoomb{ min-width:64px; justify-content:space-between; font-variant-numeric:tabular-nums; }
.ce-abnav{ flex:none; display:inline-flex; align-items:center; gap:0; }
.ce-abnav button{ height:18px; min-width:16px; padding:0 3px; border:0; background:none; color:var(--ai-text); cursor:pointer; font-size:11px; border-radius:2px; display:inline-flex; align-items:center; justify-content:center; }
.ce-abnav button:hover:not(:disabled){ background:var(--ai-hover); } .ce-abnav button:disabled{ color:var(--ai-text-disabled); cursor:default; }
.ce-abnav .ce-abnav__cur{ min-width:58px; height:18px; margin:0 2px; padding:0 4px; border:1px solid var(--ai-input-border); border-radius:2px; background:var(--ai-input); justify-content:space-between; gap:4px; }
.ce-stat__tool{ flex:none; color:var(--ai-text); padding:0 6px; border-left:1px solid var(--ai-sep); border-right:1px solid var(--ai-sep); white-space:nowrap; }
.ce-hint{ flex:1 1 0; min-width:0; font-size:11px; color:var(--ai-text-dim); white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
.ce-snapb{ gap:4px; }
.ce-snapb svg{ width:13px; height:13px; color:var(--ai-text-dim); }
.ce-snapb.is-on{ border-color:var(--ai-text-dim); background:var(--ai-tool-on); }
.ce-snapb.is-on svg{ color:var(--ai-accent); }
@media (max-width:640px){ .ce-snapb span{ display:none; } }
/* ── the dock: layers (C 4095-4331, 6677-6697) ── */
.ce-dock{ grid-area:3/3/6/4; width:clamp(232px,19vw,296px); min-height:0; display:flex; flex-direction:column; border:1px solid var(--hair); background:#fff; color:var(--ink); }
.ce-dock__tabs{ flex:none; display:flex; align-items:stretch; border-bottom:1px solid var(--hair); }
.ce-dock__tab{ flex:1; border:0; background:none; cursor:pointer; padding:11px 6px; font-size:10px; font-weight:700; letter-spacing:.16em; text-transform:uppercase; color:var(--muted); border-bottom:2px solid transparent; }
.ce-dock__tab.is-on{ color:var(--ink); border-bottom-color:var(--gold); }
.ce-dock__tab:not(.is-on):not(:disabled):hover{ background:var(--hov); color:var(--ink); border-bottom-color:var(--gold-lt); }
.ce-dock__tab:disabled{ opacity:.35; cursor:default; }
.ce-dock__tab b{ display:inline-block; margin-left:6px; padding:1px 5px; min-width:16px; background:var(--ink); color:#fff; font-size:9px; font-weight:700; letter-spacing:.04em; vertical-align:1px; }
.ce-dock__tab.is-on b{ background:var(--gold); }
.ce-dock__x{ flex:none; width:38px; border:0; border-left:1px solid var(--hair); background:none; cursor:pointer; font-size:15px; color:var(--muted); }
.ce-dock__x:hover{ background:var(--hov); color:var(--ink); }
.ce-pane__bar{ flex:none; display:flex; gap:3px; padding:7px; border-bottom:1px solid var(--hair); align-items:stretch; }
.ce-act{ flex:1 1 0; min-width:0; display:inline-flex; align-items:center; justify-content:center; border:1px solid var(--hair); background:#fff; cursor:pointer; min-height:30px; padding:0 2px; color:var(--ink); }
.ce-act svg{ width:17px; height:17px; flex:none; }
.ce-act:not(:disabled):hover{ background:var(--hov); border-color:var(--hov-line); }
.ce-act:disabled{ opacity:.32; cursor:default; }
.ce-act--danger:not(:disabled):hover{ background:#fdf1ef; border-color:#e0b4ad; color:#c0392b; }
.ce-act__sep{ flex:0 0 1px; align-self:stretch; background:var(--hair); margin:0 2px; }
.ce-layers{ flex:1 1 auto; min-height:0; overflow-y:auto; padding:5px; touch-action:pan-y; overflow-anchor:none; }
.ce-layer{ position:relative; display:flex; align-items:center; gap:7px; min-height:31px; padding:2px 2px 2px 2px; padding-left:calc(2px + var(--depth,0) * 16px); border:1px solid transparent; background:#fff; cursor:pointer; user-select:none; -webkit-user-select:none;
  transition:background var(--in), border-color var(--in); color:var(--ink); }
.ce-layer + .ce-layer{ margin-top:1px; }
.ce-layer:hover{ background:var(--hov); }
.ce-layer.is-sel{ background:#eddfba; border-color:var(--ink); box-shadow:inset 3px 0 0 0 var(--gold); }
.ce-layer.is-sel:hover{ background:#e6d5a8; }
.ce-layer.is-sel .ce-layer__name{ font-weight:700; }
.ce-layer.is-hidden{ opacity:.5; } .ce-layer.is-hidden.is-sel{ opacity:.85; }
.ce-layer.is-locked .ce-layer__name{ color:var(--muted); }
.ce-layer.is-drop-above{ box-shadow:inset 0 2px 0 0 var(--gold); } .ce-layer.is-drop-below{ box-shadow:inset 0 -2px 0 0 var(--gold); }
.ce-layer.is-dragging{ opacity:.4; }
.ce-layer__grip{ flex:none; width:12px; display:flex; flex-direction:column; gap:2.5px; align-items:center; cursor:grab; padding:5px 0; }
.ce-layer__grip i{ width:9px; height:1.5px; background:var(--hair); display:block; }
.ce-layer:hover .ce-layer__grip i{ background:var(--muted); }
.ce-layer.is-sel .ce-layer__grip i{ background:var(--gold); }
.ce-layer__tw{ flex:none; width:16px; height:22px; border:0; background:none; cursor:pointer; color:var(--muted); font-size:10px; padding:0; }
.ce-layer__fold{ flex:none; width:16px; height:16px; color:var(--ink); display:inline-flex; } .ce-layer__fold svg{ width:16px; height:16px; }
.ce-layer__name{ flex:1 1 auto; min-width:0; font-size:12.5px; line-height:1.3; color:var(--ink); overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.ce-layer__name input{ width:100%; font:inherit; border:1px solid var(--ink); padding:1px 4px; outline:none; }
.ce-layer__new{ flex:none; width:5px; height:5px; border-radius:50%; background:var(--gold); }
.ce-layer__b{ flex:none; width:26px; height:26px; border:0; background:none; cursor:pointer; color:var(--muted); display:inline-flex; align-items:center; justify-content:center; padding:0; }
.ce-layer__b svg{ width:15px; height:15px; }
.ce-layer__b:hover{ background:var(--hov); color:var(--ink); }
.ce-layer__b.is-quiet{ opacity:0; } .ce-layer:hover .ce-layer__b.is-quiet,.ce-layer__b.is-quiet:focus-visible{ opacity:1; }
.ce-layers__empty{ font-size:12px; line-height:1.7; color:var(--muted); padding:20px 12px; text-align:center; }
/* ── the hover card of a tool: Illustrator's rich tool tip (the name, the key, a line on what it does) ── */
.ce-tip{ position:fixed; z-index:30; pointer-events:none; display:block; max-width:260px; padding:6px 9px 7px; background:var(--ai-menu); color:var(--ai-text); border:1px solid var(--ai-menu-border); border-radius:4px;
  box-shadow:var(--ai-shadow); opacity:0; transition:opacity .1s ease-out; font-family:var(--ai-font); }
.ce-tip.is-in{ opacity:1; }
.ce-tip b{ display:block; font-size:var(--ai-fs); font-weight:600; line-height:1.3; }
.ce-tip b i{ font-style:normal; font-weight:400; color:var(--ai-text-dim); margin-left:4px; }
.ce-tip span{ display:block; margin-top:2px; font-size:11px; line-height:1.4; color:var(--ai-text-dim); }
/* ── asking before anything is thrown away: Illustrator's modal dialog ── */
.ce-ask{ position:absolute; inset:0; z-index:40; background:rgba(0,0,0,.35); display:flex; align-items:center; justify-content:center; padding:16px; }
.ce-ask__card{ width:min(400px,100%); background:var(--ai-panel); color:var(--ai-text); border:1px solid var(--ai-menu-border); border-radius:4px; box-shadow:var(--ai-shadow); padding:18px 20px 16px; }
.ce-ask__card h3{ margin:0 0 8px; font:600 14px/1.3 var(--ai-font); color:var(--ai-text); }
.ce-ask__card p{ margin:0 0 16px; font-size:var(--ai-fs); line-height:1.55; color:var(--ai-text-dim); }
.ce-ask__b{ display:flex; justify-content:flex-end; gap:8px; }
.ce-refuse .ce-ask__card{ width:min(460px,100%); border-color:#d7373f; }   /* (EDITSAVE, 28 Oct 2026: what a save cannot keep, said over the open work) */
.ce-refuse__list{ margin:0 0 12px; padding:0 0 0 18px; font-size:var(--ai-fs); line-height:1.55; color:#ff9a8a; } .ce-refuse__list li{ margin:0 0 6px; } .ce-refuse__list b{ font-weight:600; }
.ce-root[data-ui="mlight"] .ce-refuse__list,.ce-root[data-ui="light"] .ce-refuse__list{ color:#b5261e; }
.ce-root :focus-visible{ outline:2px solid var(--ai-accent); outline-offset:1px; }
.ce-root .ce-size input:focus-visible,.ce-root .ce-num input:focus-visible{ outline:none; }
/* ── the extension points (28 Oct 2026): a panel slot right of the Layers, the Control bar's command buttons, a file held over the work area, a line said over it ── */
.ce-xpanel{ grid-area:3/4/6/5; width:clamp(260px,22vw,340px); min-height:0; display:flex; flex-direction:column; border:1px solid var(--hair); background:#fff; color:var(--ink); }
.ce-xpanel__body{ flex:1 1 auto; min-height:0; position:relative; display:flex; flex-direction:column; }
.ce-xpanel__pane{ flex:1 1 auto; min-height:0; overflow:auto; }
.ce-xbar{ display:inline-flex; gap:2px; flex:0 0 auto; }
.ce-xbar .ce-prop{ padding:0 4px; }
.ce-xbar .ce-prop svg{ width:16px; height:16px; }
.ce-stage[data-tool="polygon"]{ cursor:crosshair; }
.ce-stage[data-tool="select"].is-over{ cursor:move; }
.ce-ui .u-h[data-h="rot"],.ce-ui .u-rz{ cursor:${ROT_CUR}; }
.ce-ui .u-rz{ fill:transparent; stroke:none; pointer-events:all; }
.ce-stage.is-busy,.ce-stage.is-busy *{ cursor:var(--gcur,default) !important; }
.ce-ui .u-bdg text{ fill:#fff; font:400 10px var(--ai-font); } .ce-ui .u-bdg--ink rect{ fill:#4b4b4b; } .ce-ui .u-bdg--gap rect{ fill:var(--ai-smart); } .ce-ui .u-gd--gap{ stroke:var(--ai-smart); }
.ce-stage[data-xtool]{ cursor:var(--xcur,crosshair); } .ce-stage[data-xtool].is-space{ cursor:grab; } .ce-stage[data-xtool].is-panning{ cursor:grabbing; }
.ce-stage.is-drop::after{ content:""; position:absolute; inset:8px; border:2px dashed var(--ai-accent); background:rgba(38,128,235,.08); pointer-events:none; }
.ce-say{ position:absolute; left:50%; bottom:14px; z-index:7; transform:translate(-50%,4px); max-width:calc(100% - 28px); padding:7px 14px; background:#4b4b4b; color:#fff; font-size:var(--ai-fs); line-height:1.4; border-radius:4px;
  box-shadow:0 4px 12px rgba(0,0,0,.3); pointer-events:none; opacity:0; transition:opacity .14s ease-out, transform .2s cubic-bezier(.16,1,.3,1); white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
.ce-say.is-in{ opacity:1; transform:translate(-50%,0); }
/* ── Tab hides the panels, Shift+Tab all but the Tools panel; F: the screen modes (Full Screen: the work area alone) ── */
.ce-win.is-nopanels .ce-rail,.ce-win.is-nopanels .ce-props,.ce-win.is-nopanels .ce-dock,.ce-win.is-nopanels .ce-xpanel,.ce-win.is-noside .ce-dock,.ce-win.is-noside .ce-xpanel{ display:none !important; }
.ce-win.is-hide-tools .ce-rail,.ce-win.is-hide-control .ce-props{ display:none !important; }
.ce-scrx{ display:none; position:absolute; right:10px; top:10px; z-index:12; height:24px; padding:0 12px; border:1px solid var(--ai-input-border); border-radius:12px; background:var(--ai-panel); color:var(--ai-text); font:600 var(--ai-fs)/1 var(--ai-font); cursor:pointer; opacity:.55; }
.ce-scrx:hover{ opacity:1; } .ce-win.is-scr-full .ce-scrx{ display:inline-flex; align-items:center; }
.ce-win.is-scr-full .ce-appbar,.ce-win.is-scr-full .ce-props,.ce-win.is-scr-full .ce-doctabs,.ce-win.is-scr-full .ce-rail,.ce-win.is-scr-full .ce-dock,.ce-win.is-scr-full .ce-xpanel,.ce-win.is-scr-full .ce-foot{ display:none !important; }
/* ── dialogs of the shell: Keyboard Shortcuts, Preferences, Help ── */
.ce-aidlg{ position:absolute; inset:0; z-index:45; background:rgba(0,0,0,.35); display:flex; align-items:center; justify-content:center; padding:16px; }
.ce-aidlg__card{ width:min(560px,100%); max-height:calc(100% - 24px); display:flex; flex-direction:column; background:var(--ai-panel); color:var(--ai-text); border:1px solid var(--ai-menu-border); border-radius:4px; box-shadow:var(--ai-shadow); }
.ce-aidlg__card.is-wide{ width:min(720px,100%); height:min(640px,calc(100% - 24px)); }
.ce-aidlg__title{ flex:none; padding:12px 16px 8px; font:600 14px/1.2 var(--ai-font); }
.ce-aidlg__body{ flex:1 1 auto; min-height:0; overflow:auto; padding:4px 16px 8px; display:flex; flex-direction:column; }
.ce-aidlg__foot{ flex:none; display:flex; align-items:center; gap:8px; padding:10px 16px 14px; }
.ce-aidlg__gap{ flex:1 1 auto; }
.ce-aidlg__note{ font-size:11px; color:var(--ai-text-dim); margin:8px 0 0; }
.ce-aiks__top{ display:flex; align-items:center; gap:12px; margin:0 0 8px; }
.ce-aiks__q{ flex:1 1 auto; display:flex; align-items:center; gap:6px; } .ce-aiks__q span{ color:var(--ai-text-dim); }
.ce-aiks__q input{ flex:1 1 auto; height:24px; border:1px solid var(--ai-input-border); border-radius:2px; background:var(--ai-input); color:var(--ai-text); padding:0 6px; font:inherit; outline:none; }
.ce-aiks__q input:focus{ border-color:var(--ai-accent); }
.ce-aiseg{ display:inline-flex; border:1px solid var(--ai-input-border); border-radius:2px; }
.ce-aiseg button{ height:22px; padding:0 10px; border:0; background:var(--ai-input); color:var(--ai-text-dim); cursor:pointer; font:inherit; } .ce-aiseg button + button{ border-left:1px solid var(--ai-input-border); }
.ce-aiseg button.is-on{ background:var(--ai-tool-on); color:var(--ai-text); }
.ce-aiks__scroll{ flex:1 1 auto; min-height:0; overflow:auto; border:1px solid var(--ai-border); background:var(--ai-input); }
.ce-aiks{ width:100%; border-collapse:collapse; font-size:var(--ai-fs); }
.ce-aiks th,.ce-aiks td{ text-align:left; padding:3px 10px; border-bottom:1px solid var(--ai-border); vertical-align:top; }
.ce-aiks thead th{ position:sticky; top:0; background:var(--ai-panel-hi); font-weight:600; z-index:1; }
.ce-aiks td:last-child,.ce-aiks th:last-child{ width:34%; white-space:nowrap; }
.ce-aiks td small{ display:block; color:var(--ai-text-dim); font-size:11px; }
.ce-aiks__g th{ background:var(--ai-panel); color:var(--ai-text); font-weight:600; padding-top:7px; }
.ce-aiks kbd{ font:inherit; color:var(--ai-text); }
.ce-aiks__none{ color:var(--ai-text-dim); padding:12px; }
.ce-aipf{ display:flex; gap:14px; min-height:260px; }
.ce-aipf__nav{ flex:none; width:130px; display:flex; flex-direction:column; gap:1px; border-right:1px solid var(--ai-border); padding-right:6px; }
.ce-aipf__nav button{ text-align:left; height:24px; padding:0 8px; border:0; background:none; color:var(--ai-text); cursor:pointer; font:inherit; border-radius:2px; }
.ce-aipf__nav button.is-on{ background:var(--ai-accent); color:var(--ai-accent-text); } .ce-aipf__nav button:not(.is-on):hover{ background:var(--ai-hover); }
.ce-aipf__pane{ flex:1 1 auto; min-width:0; }
.ce-aipf__pane h4{ margin:0 0 12px; font:600 13px/1.2 var(--ai-font); }
.ce-aipf__row{ display:flex; align-items:center; gap:10px; margin:0 0 14px; flex-wrap:wrap; }
.ce-aipf__lab{ width:100px; text-align:right; color:var(--ai-text); }
.ce-aipf__bright{ display:inline-flex; gap:6px; }
.ce-aibright{ width:26px; height:20px; border:1px solid #777; border-radius:2px; padding:0; cursor:pointer; }
.ce-aibright--dark{ background:#323232; } .ce-aibright--mdark{ background:#535353; } .ce-aibright--mlight{ background:#b8b8b8; } .ce-aibright--light{ background:#f1f1f1; }
.ce-aibright.is-on{ outline:2px solid var(--ai-accent); outline-offset:1px; }
.ce-aipf__val{ color:var(--ai-text-dim); }
.ce-aipf__radios{ display:flex; flex-direction:column; gap:6px; }
.ce-aipf__dl{ display:grid; grid-template-columns:130px 1fr; gap:6px 10px; margin:0 0 14px; } .ce-aipf__dl dt{ color:var(--ai-text-dim); text-align:right; } .ce-aipf__dl dd{ margin:0; }
.ce-aipf__dl small,.ce-aichk small{ color:var(--ai-text-dim); }
.ce-aichk{ display:flex; align-items:center; gap:6px; margin:0 0 8px; cursor:pointer; }
.ce-aichk input{ accent-color:var(--ai-accent); margin:0; }
.ce-aihelp p{ margin:0 0 8px; line-height:1.5; } .ce-aihelp ul{ margin:0; padding-left:18px; line-height:1.55; } .ce-aihelp li{ margin:0 0 6px; } .ce-aihelp b{ font-weight:600; }
/* ── a short window sheds chrome before it sheds the charm ── */
@media (max-height:760px){ .ce-tool{ height:26px; } .ce-paint{ margin-top:4px; } }
@media (max-height:640px){ .ce-tool{ height:23px; } .ce-tool svg{ width:18px; height:18px; } .ce-paint{ height:40px; transform:scale(.88); } }
/* ── narrow: the menus behind one ☰, the panels fold over the room instead of beside it ── */
@media (max-width:1100px){ .ce-id .ce-eyebrow{ display:none; } .ce-mb__t{ padding:0 6px; } }
@media (max-width:900px){
  .ce-rail.is-2col .ce-tools{ grid-template-columns:32px; }
  .ce-dock{ grid-area:auto; position:absolute; z-index:15; right:0; top:92px; bottom:24px; width:min(300px,calc(100% - 56px)); box-shadow:-18px 0 44px rgba(0,0,0,.35); }
  .ce-mb__t{ display:none; } .ce-mb__all{ display:inline-flex; }
  .ce-ctl__lab{ display:none; }
}
@media (max-width:640px){
  .ce-appbar{ padding:0 2px; gap:1px; }
  .ce-id{ padding:0 4px; justify-content:flex-start; }
  .ce-hist{ display:none; }
  .ce-actions{ gap:3px; margin-left:2px; }
  .ce-appbar .ce-btn{ padding:0 8px; }
  .ce-long{ display:none; } .ce-short{ display:inline; }
  .ce-zoomb{ min-width:52px; }
  .ce-tool{ width:30px; height:26px; } .ce-tools{ grid-template-columns:30px; }
  .ce-paint{ width:44px; transform:scale(.85); transform-origin:center top; }
  .ce-props{ gap:5px; row-gap:5px; padding:5px 4px; height:auto; min-height:34px; flex-wrap:wrap; overflow:visible; }
  .ce-sizes,.ce-size{ display:contents; } .ce-ctl__grow{ display:none; }
  .ce-props.is-empty{ display:none; }
  .ce-refpt,.ce-ctl__kind{ display:none; }
  .ce-size input{ width:44px; }
  .ce-hint,.ce-stat__tool{ display:none; }
  .ce-root{ --rule:14px; }
  .ce-dock{ top:58px; right:0; bottom:24px; width:min(300px,calc(100% - 44px)); }
  .ce-dt__n{ max-width:12ch; }
}
@media (prefers-reduced-motion: reduce){ .ce-menu.is-in,.ce-menu.is-in--right{ animation:none; } .ce-tip{ transition:none; } }
@media (max-width:900px){
  .ce-xpanel{ grid-area:auto; position:absolute; z-index:16; right:0; top:92px; bottom:24px; width:min(340px,calc(100% - 56px)); box-shadow:-18px 0 44px rgba(0,0,0,.35); }
}
@media (max-width:640px){ .ce-xpanel{ top:58px; right:0; bottom:24px; width:min(340px,calc(100% - 44px)); } }
`;
  function injectCss() {
    if (doc.getElementById('ceCss')) return;
    const s = doc.createElement('style'); s.id = 'ceCss'; s.textContent = CSS; (doc.head || doc.documentElement).appendChild(s);
    loadUiFont();
  }

  /** The extensions as one opening of the workspace sees them (the header's EXTENSION POINTS): checked, the first of an id kept, the editor's own tool ids left to it. */
  const BUILTIN_TOOLS = ['select', 'marquee', 'text', 'rect', 'ellipse', 'line', 'hand', 'polygon', 'zoom'];
  function extensions() {
    const arr = v => (Array.isArray(v) ? v.filter(x => x && typeof x === 'object' && x.id != null && String(x.id) !== '') : []);
    const uniq = list => { const seen = new Set(); return list.filter(x => { const k = String(x.id); if (seen.has(k)) return false; seen.add(k); return true; }); };
    const fns = v => (Array.isArray(v) ? v.filter(f => typeof f === 'function') : []);
    const cmds = [], c = api.commands && typeof api.commands === 'object' ? api.commands : {};
    for (const id of Object.keys(c)) if (c[id] && typeof c[id].run === 'function') cmds.push({ id, c: c[id] });
    return { tools: uniq(arr(api.tools)).filter(t => !BUILTIN_TOOLS.includes(String(t.id))), commands: cmds, importers: uniq(arr(api.importers)).filter(i => typeof i.run === 'function'),
      panels: uniq(arr(api.panels)).filter(p => typeof p.mount === 'function'), onOpen: fns(api.onOpen), onClose: fns(api.onClose),
      onChange: fns(api.onChange), overlays: fns(api.overlays) };
  }
  /** 'Mod+Shift+O' -> { mod, shift, alt, key: 'o' } (Mod, Cmd, Ctrl, Meta, ⌘ are all the platform's command key, as the editor's own keys take either). */
  function parseKey(s) {
    const parts = String(s || '').split('+').map(p => p.trim()).filter(Boolean); if (!parts.length) return null;
    const k = { mod: false, shift: false, alt: false, key: parts.pop().toLowerCase() };
    for (const p of parts.map(q => q.toLowerCase())) { if (/^(mod|cmd|ctrl|control|meta|⌘)$/.test(p)) k.mod = true; else if (/^(shift|⇧)$/.test(p)) k.shift = true; else if (/^(alt|opt|option|⌥)$/.test(p)) k.alt = true; }
    return k;
  }
  // (a command's key as Illustrator spells it on this computer, ⌥⇧⌘8 or Alt+Shift+Ctrl+8, when charm-nest-ce-ai-shell.js is on the page)
  const keyLabel = s => { if (root && root.CharmEditorAi && typeof root.CharmEditorAi.keyLabel === 'function') return root.CharmEditorAi.keyLabel(s); const k = parseKey(s); return k ? (k.alt ? '⌥' : '') + (k.shift ? '⇧' : '') + (k.mod ? '⌘' : '') + (k.key.length === 1 ? k.key.toUpperCase() : k.key) : ''; };

  let live = null;
  /* CES3: a saved workspace held on screen (opts.hold) until the windows after its Save are answered: { root, layer, overflow, prevFocus } */
  let heldGhost = null;
  /** The held workspace let go (Done, the pop-up answered): it goes, and the page is as it was. `say`: a word on its progress bar instead (it stays). */
  function release(say) {
    const g = heldGhost; if (!g) return false;
    if (typeof say === 'string') { try { const el = g.root.querySelector('[data-hold-say]'); if (el) el.textContent = say; } catch (e) { /* fine */ } return true; }
    heldGhost = null;
    if (g.root.parentNode) g.root.parentNode.removeChild(g.root);
    if (g.layer) { try { if (g.layer.open) g.layer.close(); } catch (e) { /* fine */ } g.layer.remove(); }
    if (!live) { doc.documentElement.style.overflow = g.overflow; try { if (g.prevFocus && g.prevFocus.isConnected && g.prevFocus.focus) g.prevFocus.focus({ preventScroll: true }); } catch (e) { /* fine */ } }
    return true;
  }
  function open(opts) {
    if (!doc || !doc.body) return Promise.reject(new Error('CharmEditor.open needs a page'));
    if (live) return Promise.reject(new Error('CharmEditor is already open'));
    const ghost = heldGhost;
    return new Promise(resolve => {
      live = workspace(opts || {}, v => { live = null; api.current = null; resolve(v); });
      api.current = live;
      if (ghost && heldGhost === ghost) { heldGhost = null; if (ghost.root.parentNode) ghost.root.parentNode.removeChild(ghost.root); if (ghost.layer) { try { if (ghost.layer.open) ghost.layer.close(); } catch (e) { /* fine */ } ghost.layer.remove(); } }   // (Keep editing: the next workspace takes the held one's place)
    });
  }

  function workspace(opts, done) {
    injectCss();
    const geo = createGeo(opts.textToPaths);
    const fonts = (Array.isArray(opts.fonts) ? opts.fonts : []).filter(f => f && f.key != null).map(f => Object.assign({ key: f.key, name: f.name == null ? String(f.key) : String(f.name) },
      typeof f.family === 'string' && f.family ? { family: f.family } : {}, f.kind ? { kind: String(f.kind) } : {}, f.bold === false ? { bold: false } : {}, f.caps ? { caps: true } : {}));   // (CETEXT: drawn in itself, its kind, a heavier cut or none)
    if (!fonts.length) fonts.push({ key: 'sans', name: 'Sans' });
    const lockRoles = Array.isArray(opts.lockRoles) ? opts.lockRoles : ['cut'];
    const S = {
      faces: {}, face: null, sel: [], tool: 'select', shape: 'rect', k: 1, ox: 0, oy: 0, fitted: false,
      hist: new History(120), clip: null, clipAt: 0, clipFrom: null, clipFrame: null, ws: newId(), pasteN: 0, grid: true, snapGrid: false, smart: true, link: true,
      textFont: fonts[0].key, textSize: 8, textWeight: 0, textRole: 'hatch', shapeRole: 'line', lw: LW_LASER_PT, run: null, textStyle: {},   // (CETEXT: the bold / italic / case / alignment of the next words)
      editing: null, g: null, space: false, hover: null, open: new Set(), dock: true, nudgeAt: 0, ask: null
    };
    S.sides = 6; S.flash = null; S.xLive = null;
    // (the Illustrator workspace, 28 Oct 2026: the reference point of X / Y, the rulers shown, the screen mode, the panels hidden with Tab, the Fill / Stroke in front)
    S.ref = [0, 0]; S.rulers = true; S.screen = 'normal'; S.hidePanels = ''; S.hide = { tools: false, control: false }; S.paintFocus = 'fill';
    try { const o = JSON.parse((root.localStorage && root.localStorage.getItem('ce.view')) || 'null'); if (o) { if (o.rulers === false) S.rulers = false; if (Array.isArray(o.ref) && o.ref.length === 2 && o.ref.every(v => v === 0 || v === 0.5 || v === 1)) S.ref = o.ref.slice(); } } catch (e) { /* storage blocked: the defaults */ }
    try { const o = JSON.parse((root.localStorage && root.localStorage.getItem('ce.opts')) || 'null'); if (o) for (const k of ['grid', 'snapGrid', 'smart']) if (typeof o[k] === 'boolean') S[k] = o[k]; } catch (e) { /* storage blocked or empty: the defaults */ }
    for (const f of ['front', 'back']) {
      const fd = opts.faces && opts.faces[f]; if (!fd || typeof fd !== 'object') continue;
      const items = prepIn(fd.items, lockRoles), bd = opts.base && opts.base[f] && Array.isArray(opts.base[f].items) ? opts.base[f] : null;
      // (EDITSAVE: opts.base, the faces the changes are measured from when the work handed in is a save the cloud refused, opened again with everything the person made: its changes stay changes)
      S.faces[f] = { face: f, frame: frameOf((bd && bd.frame) || fd.frame, items), items, base: bd ? prepIn(bd.items, lockRoles) : items, docIn: bd || fd,
        toCharm: isM6(fd.toCharm) ? fd.toCharm.slice() : bd && isM6(bd.toCharm) ? bd.toCharm.slice() : null };
      S.faces[f]._cuts = cutLeaves(items, geo);
    }
    if (!S.faces.front && !S.faces.back) S.faces.front = { face: 'front', frame: { x0: 0, y0: 0, wPt: 72, hPt: 72 }, items: [], base: [], docIn: {} };
    S.face = S.faces[opts.startFace] ? opts.startFace : S.faces.front ? 'front' : 'back';
    // (EARTABS: the tab names: an earring pair's two charms are Left and Right; every other piece's two faces Front and Back)
    const FN = { front: (opts.faceNames && typeof opts.faceNames.front === 'string' && opts.faceNames.front.trim()) || 'Front', back: (opts.faceNames && typeof opts.faceNames.back === 'string' && opts.faceNames.back.trim()) || 'Back' }, fname = f => FN[f === 'back' ? 'back' : 'front'];
    S.linkFaces = opts.linkFaces !== false;
    S.faceNames = FN;   // (the panels name the artboards with it: charm-nest-ce-ai-panels.js)
    { const f = S.faces[S.face].frame; S.textSize = clamp(Math.round(Math.min(f.wPt, f.hPt) / 9 * 2) / 2, 3, 24); }
    try { const v = root.localStorage && root.localStorage.getItem('ce.dock'); if (v === '0') S.dock = false; } catch (e) { /* storage blocked: the panel opens */ }
    if (root.innerWidth && root.innerWidth <= 900) S.dock = false;

    function frameOf(fr, items) {
      if (fr && [fr.x0, fr.y0, fr.wPt, fr.hPt].every(fin) && fr.wPt > 0 && fr.hPt > 0) return { x0: fr.x0, y0: fr.y0, wPt: fr.wPt, hPt: fr.hPt };
      let b = null; for (const it of items) b = union(b, geo.drawn(it, I));
      b = b || [0, 0, 72, 72];
      return { x0: b[0], y0: b[1], wPt: Math.max(1, b[2] - b[0]), hPt: Math.max(1, b[3] - b[1]) };
    }

    /* ── the chrome ── */
    const prevFocus = doc.activeElement, prevOverflow = doc.documentElement.style.overflow;
    const rootEl = doc.createElement('div');
    rootEl.className = 'ce-root';
    const title = opts.title == null ? 'Charm editor' : String(opts.title), subtitle = opts.subtitle == null ? '' : String(opts.subtitle);
    const back = opts.back && opts.back.label ? { label: String(opts.back.label), title: opts.back.title ? String(opts.back.title) : '', run: typeof opts.back.run === 'function' ? opts.back.run : null } : null;
    let wentBack = false;   // (opts.back pressed: run once the workspace is gone)
    const roleItems = ROLES.map(r => `<button class="ce-item" type="button" data-role="${r}" role="menuitemradio"><i class="ce-sw ce-sw--${r}"></i>${ROLE_NAME[r]}<em>${ROLE_SAYS[r]}</em></button>`).join('');
    // (CETEXT, Paul 28 Oct 2026: "font style": every engraving font, its name drawn in the font itself as the engraving card's drop-down draws it, and its kind beside it: cursive, script ...)
    const fontItems = fonts.map(f => `<button class="ce-item ce-font" type="button" data-font="${esc(f.key)}" role="menuitemradio"${f.kind || f.caps ? ` data-kind="${esc([f.kind, f.caps ? 'capitals only' : ''].filter(Boolean).join(' · '))}"` : ''}${f.family ? ` style="font-family:${esc(f.family)}"` : ''} title="${esc(f.name + (f.kind ? ' · ' + f.kind : '') + (f.caps ? ' · capitals only' : '') + (f.bold === false ? ' · one weight (no Bold)' : ''))}">${esc(f.name)}</button>`).join('');
    const CASE_NAME = { '': 'As typed', upper: 'CAPITALS', lower: 'lowercase', title: 'Title Case', small: 'Small Caps' };
    const CASE_SIGN = { '': 'Aa', upper: 'AB', lower: 'ab', title: 'Ab', small: 'Aʙ' }, CASE_SAYS = { '': 'the words as typed', upper: 'every letter a capital', lower: 'every letter small', title: 'each word with a capital', small: 'the small letters as small capitals' };
    const caseItems = ['', 'upper', 'lower', 'title', 'small'].map(c => `<button class="ce-tsbtn ce-tsbtn--case" type="button" data-case="${c}" role="menuitemradio" aria-checked="false" aria-label="${CASE_NAME[c]}" title="${CASE_NAME[c]} · ${CASE_SAYS[c]}">${CASE_SIGN[c]}</button>`).join('');
    /* the extensions' places in the chrome (the header's EXTENSION POINTS): their tools in the Tools panel at their Illustrator places (a flyout of their own, or the
       Rectangle's), the menus and the right-click menu, Import and a button per panel in the Application bar, command buttons on the Control bar, the panel slot right of
       the Layers */
    const X = extensions();
    let aiDock = null;   // (AIDOCK: charm-nest-ce-ai-panels.js's dock on .ce-dock, mounted once the chrome is wired: aiDockMount below)
    const xTool = id => X.tools.find(t => String(t.id) === String(id)) || null;
    const xIcon = t => (t && AIC[String(t.id)] ? AIC[String(t.id)] : t && typeof t.icon === 'string' && /^\s*<svg/i.test(t.icon) ? t.icon : IC.tool);
    const xKeyOf = t => (t.key ? String(t.key).toUpperCase() : '');
    const aiShell = () => (root.CharmEditorAi && typeof root.CharmEditorAi.mount === 'function' ? root.CharmEditorAi : null);
    const keyText = k => { const A = aiShell(); return k ? (A ? A.keyLabel(String(k).length === 1 ? String(k).toUpperCase() : k) : String(k).toUpperCase()) : ''; };
    const toolName = t => { const A = aiShell(), n = A && A.tools[String(t.id)]; return n ? n.name : String(t.title || t.id) + (/tool$/i.test(String(t.title || '')) ? '' : ' Tool'); };
    const xItem = t => `<button class="ce-item" type="button" data-tool="${esc(t.id)}" role="menuitem">${xIcon(t)}${esc(toolName(t))}${xKeyOf(t) ? `<em>${esc(keyText(t.key))}</em>` : ''}</button>`;
    // each extension tool in its Illustrator slot (tools sharing a slot share a flyout); a tool of a slot of its own that came in a flyout keeps a flyout (the old rail's)
    const slots = new Map(), usedDrop = new Set();
    for (const t of X.tools) {
      if (String(t.flyout || '') === 'shapes') continue;
      const k = AI_SLOT[String(t.id)] || ('x:' + (t.flyout ? String(t.flyout) : '#' + t.id));
      if (!slots.has(k)) slots.set(k, { key: k, known: !!AI_SLOT[String(t.id)], tools: [] });
      slots.get(k).tools.push(t);
    }
    const slotHtml = s => {
      if (!s) return '';
      const t = s.tools[0], label = esc(toolName(t)) + (xKeyOf(t) ? ` (${esc(keyText(t.key))})` : '');
      const fly = s.tools.length > 1 || (!s.known && !!t.flyout);
      if (!fly) return `<button class="ce-tool" type="button" data-tool="${esc(t.id)}" data-tip="${esc(t.id)}" aria-label="${label}">${xIcon(t)}</button>`;
      let name = 'x-' + (t.flyout ? String(t.flyout) : String(t.id)); if (usedDrop.has(name)) name = 'x-' + String(t.id); usedDrop.add(name);
      return `<div class="ce-drop" data-drop="${esc(name)}"><button class="ce-tool ce-drop__b" type="button" data-tool="${esc(t.id)}" data-tip="${esc(t.id)}" aria-label="${label}">${xIcon(t)}</button>`
        + `<div class="ce-menu" role="menu" hidden>${s.tools.map(xItem).join('')}</div></div>`;
    };
    const take = k => { const s = slots.get(k); slots.delete(k); return slotHtml(s); };
    const sep = '<i class="ce-tsep" aria-hidden="true"></i>';
    const shapeTools = X.tools.filter(t => String(t.flyout || '') === 'shapes');
    const builtinShape = { rect: `<button class="ce-item" type="button" data-tool="rect" role="menuitem">${AIC.rect}Rectangle Tool<em>${esc(keyText('M'))}</em></button>`,
      ellipse: `<button class="ce-item" type="button" data-tool="ellipse" role="menuitem">${AIC.ellipse}Ellipse Tool<em>${esc(keyText('L'))}</em></button>`,
      polygon: `<button class="ce-item" type="button" data-tool="polygon" role="menuitem">${AIC.polygon}Polygon Tool<em>↑ ↓ sides</em></button>` };
    const shapesMenu = SHAPE_ORDER.map(id => builtinShape[id] || (shapeTools.find(t => String(t.id) === id) ? xItem(shapeTools.find(t => String(t.id) === id)) : ''))
      .concat(shapeTools.filter(t => !SHAPE_ORDER.includes(String(t.id))).map(xItem)).join('');
    const railTools = [
      `<button class="ce-tool is-on" type="button" data-tool="select" data-tip="select" aria-label="Selection Tool (V)">${AIC.select}</button>`, take('direct'),
      `<button class="ce-tool" type="button" data-tool="marquee" data-tip="marquee" aria-label="Marquee Selection Tool (Q)">${AIC.marquee}</button>`, sep,
      take('pen'), `<button class="ce-tool" type="button" data-tool="text" data-tip="text" aria-label="Type Tool (T)">${AIC.text}</button>`,
      `<button class="ce-tool" type="button" data-tool="line" data-tip="line" aria-label="Line Segment Tool (\\)">${AIC.line}</button>`,
      `<div class="ce-drop" data-drop="shapes"><button class="ce-tool ce-drop__b" type="button" data-tool="rect" data-shapes data-tip="rect" aria-label="Rectangle Tool (M), Ellipse Tool (L), Polygon Tool">${AIC.rect}</button><div class="ce-menu" role="menu" hidden>${shapesMenu}</div></div>`,
      take('pencil'), take('scissors'), take('eraser'), sep,   // (CES3: the Eraser, its own button beside the Scissors, as Illustrator's Tools panel shows it)
      take('distort'), take('blend'), sep,
      `<button class="ce-tool" type="button" data-tool="hand" data-tip="hand" aria-label="Hand Tool (H, or hold Space)">${AIC.hand}</button>`,
      `<button class="ce-tool" type="button" data-tool="zoom" data-tip="zoom" aria-label="Zoom Tool (Z)">${AIC.zoom}</button>`
    ];
    const rest = [...slots.values()].map(slotHtml).join('');
    if (rest) railTools.push(sep, rest);
    const xRailHtml = railTools.join('').replace(new RegExp('(' + sep.replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + '){2,}', 'g'), sep);
    const xAccept = [].concat(...X.importers.map(i => (Array.isArray(i.accept) ? i.accept.map(String) : [])));
    const xHeadHtml = `<div class="ce-drop" data-drop="xcmd"${X.commands.some(c => c.c.menu !== false) ? '' : ' hidden'}><button class="ce-icon ce-drop__b" type="button" aria-label="All commands" title="All commands, by group">${IC.object}<span>Object</span></button><div class="ce-menu" role="menu" hidden></div></div>`
      + `<button class="ce-icon" type="button" data-act="import" aria-label="Place a file" title="Place… (${esc(keyText('Mod+Shift+P'))}) · or drop it on the artboard, or paste it: ${esc(xAccept.join(' '))}"${X.importers.length ? '' : ' hidden'}>${IC.import}<span>Import</span></button>`
      + `<input class="ce-file" type="file" multiple hidden tabindex="-1" aria-hidden="true">`
      + X.panels.map(p => `<button class="ce-icon" type="button" data-xpanel="${esc(p.id)}" aria-label="${esc(p.title || p.id)}" title="${esc(p.title || p.id)}">${typeof p.icon === 'string' && /^\s*<svg/i.test(p.icon) ? p.icon : IC.panel}<span>${esc(p.title || p.id)}</span></button>`).join('');
    const xPanelHtml = !X.panels.length ? '' : `<aside class="ce-xpanel" aria-label="Panels" hidden><div class="ce-dock__tabs" role="tablist">`
      + X.panels.map(p => `<button class="ce-dock__tab" type="button" data-xtab="${esc(p.id)}" role="tab" aria-selected="false">${esc(p.title || p.id)}</button>`).join('')
      + `<button class="ce-dock__x" type="button" data-act="xpanel0" aria-label="Fold the panel away" title="Fold the panel away">&raquo;</button></div>`
      + `<div class="ce-xpanel__body">${X.panels.map(p => `<div class="ce-xpanel__pane" data-pane="${esc(p.id)}" role="tabpanel" hidden></div>`).join('')}</div></aside>`;
    const P0 = aiPrefs();
    rootEl.dataset.ui = P0.ui; rootEl.dataset.canvas = P0.canvas;
    let AIS = null;   // (charm-nest-ce-ai-shell.js mounted on this workspace: the menu bar, the right-click menus, Illustrator's keys)
    const docTab = f => `<button type="button" data-face="${f}" role="tab"${S.faces[f] ? '' : ' disabled'} title="${esc(title)} · ${esc(fname(f))}"><span class="ce-dt__n">${esc(title)}</span>: ${esc(fname(f))}<span class="ce-dt__z" data-dtz="${f}"></span></button>`;
    const FS = [6, 7, 8, 9, 10, 11, 12, 14, 18, 21, 24, 36, 48, 60, 72];
    rootEl.innerHTML = `
<div class="ce-win" tabindex="-1" role="dialog" aria-modal="true" aria-label="${esc(title)}">
  <header class="ce-head ce-appbar">
    ${back ? `<button class="ce-back" type="button" data-act="back" title="${esc(back.title || back.label)}">${IC.back}<span>${esc(back.label)}</span></button>` : ''}
    <div class="ce-menubar" role="menubar" aria-label="Menu bar"></div>
    <div class="ce-id"><h2 title="${esc(title)}">${esc(title)}</h2>${subtitle ? `<span class="ce-eyebrow" title="${esc(subtitle)}">${esc(subtitle)}</span>` : ''}</div>
    <button class="ce-icon" type="button" data-act="dock" aria-label="Layers" title="Layers (F7)">${IC.layers}<span>Layers</span></button>
    ${xHeadHtml}
    <div class="ce-hist">
      <button class="ce-hist__b" type="button" data-act="undo" data-tip="undo" aria-label="Undo" title="Undo (${esc(keyText('Mod+Z'))})" disabled>${IC.undo}</button>
      <button class="ce-hist__b" type="button" data-act="redo" data-tip="redo" aria-label="Redo" title="Redo (${esc(keyText('Mod+Shift+Z'))})" disabled>${IC.redo}</button>
    </div>
    <span class="ce-draft" data-draft role="status" aria-live="polite"></span>
    <div class="ce-actions">
      <button class="ce-btn ce-btn--ghost" type="button" data-act="cancel" title="Close without saving (Esc)">Cancel</button>
      <button class="ce-btn ce-btn--gold" type="button" data-act="save" ${opts.saveOff ? `disabled aria-disabled="true" title="${esc(String(opts.saveOff === true ? 'This charm is edited for the Master Charm Repository: press Update repository to save it' : opts.saveOff))}"` : `title="Save (${esc(keyText('Mod+S'))})"`}>Save</button>
    </div>
    <button class="ce-icon ce-close" type="button" data-act="cancel" aria-label="Close without saving" title="Close (Esc)">${AIC.close}</button>
  </header>
  <div class="ce-props" role="toolbar" aria-label="Control">
    <span class="ce-ctl__kind" data-selkind>No Selection</span>
    <div class="ce-drop" data-drop="role" data-when="role" hidden>
      <button class="ce-prop ce-drop__b" type="button" title="Fill and Stroke: what the laser does with it (a stroke is engraved along the line, a fill as a hatch, a cut line is cut through)"><i class="ce-ctl__sw" data-ctlsw="fill"></i><i class="ce-ctl__sw is-stroke" data-ctlsw="stroke"></i><i class="ce-sw" data-rolesw hidden></i><span data-rolename></span><i class="ce-caret"></i></button>
      <div class="ce-menu" role="menu" hidden><div class="ce-menu__head">What the laser does</div>${roleItems}</div>
    </div>
    <label class="ce-num ce-num--thick" data-when="stroke" title="Stroke weight: the line's width on the charm, in mm, as the laser file writes it · ↑ ↓ 0.01 mm, Shift 0.05 mm" hidden><button class="ce-num__b" type="button" data-act="lw0" title="Stroke weight · back to the width it came with" aria-label="Back to the width it came with">${IC.stroke}</button><input data-f="lw" inputmode="decimal" autocomplete="off" spellcheck="false" aria-label="Stroke weight, mm"><i>mm</i></label>
    <label class="ce-num ce-num--thick" data-when="weight" title="Weight: how much thicker (+) or thinner (−) every stroke of the letters is than the font draws them, in mm · ↑ ↓ 0.01 mm, Shift 0.05 mm" hidden><button class="ce-num__b" type="button" data-act="wt0" title="Weight · back to the font's own weight" aria-label="Back to the font's own weight">${IC.weight}</button><input data-f="wt" inputmode="decimal" autocomplete="off" spellcheck="false" aria-label="Weight, mm thicker or thinner than the font draws it"><i>mm</i></label>
    <span class="ce-ctl__lab" data-ai-when="text" hidden>Character:</span>
    <div class="ce-drop" data-drop="font" data-when="text" hidden>
      <button class="ce-prop ce-drop__b" type="button" title="Font family and style: the engraving fonts, Bold, Italic, the alignment, the letter case and other alphabets"><span class="ce-fontA" data-caseA hidden>Aa</span><span class="ce-fontname" data-fontname></span><i class="ce-caret"></i></button>
      <div class="ce-menu ce-menu--text" role="menu" hidden>
        <div class="ce-menu__head">Style</div>
        <div class="ce-tsrow" role="group" aria-label="Style">
          <button class="ce-tsbtn" type="button" data-tstyle="bold" role="menuitemcheckbox" aria-checked="false" aria-label="Bold" title="Bold (${esc(keyText('Mod+Shift+B'))}) · the font's heavier cut, or the letters made thicker where the font has no heavier cut or the words are already cut in it (small words, a capital under 2.2 mm, as the engraving cuts them)"><b>B</b></button><button class="ce-tsbtn" type="button" data-tstyle="italic" role="menuitemcheckbox" aria-checked="false" aria-label="Italic" title="Italic · the letters slanted 12° (${esc(keyText('Mod+I'))}) · none of the engraving fonts has an italic of its own, so its letters are slanted as outlines"><i>I</i></button>
          <span class="ce-tsgap" aria-hidden="true"></span>
          <button class="ce-tsbtn" type="button" data-talign="left" role="menuitemradio" aria-checked="false" aria-label="Align left" title="Align left · the lines start together">${IC.alignL}</button><button class="ce-tsbtn" type="button" data-talign="center" role="menuitemradio" aria-checked="false" aria-label="Align centre" title="Align centre · each line centred">${IC.alignC}</button><button class="ce-tsbtn" type="button" data-talign="right" role="menuitemradio" aria-checked="false" aria-label="Align right" title="Align right · the lines end together">${IC.alignR}</button>
        </div>
        <div class="ce-menu__head">Letter case <span class="ce-tsname" data-tsname>Style</span></div>
        <div class="ce-tsrow ce-tsrow--case" role="group" aria-label="Letter case">${caseItems}</div>
        <div class="ce-menu__head">Other alphabets</div>
        <button class="ce-item ce-alphafind" type="button" data-alphafind title="Letters, words and phrases of other alphabets, found by their English (love, mother, a, alpha …), put in the words">Find letters, words &amp; phrases…<small>Ελληνικά · עברית · العربية · हिन्दी · 中文 · 日本語 · 한국어 · Latin …</small></button>
        <div class="ce-menu__head">Font</div>${fontItems}
        <div class="ce-menu__note">The words you typed are kept: <b>Aa</b> (as typed) gives them back. Every alphabet the engraving has is typed as it is: Greek, Cyrillic, Hebrew, Arabic, Indian scripts, Chinese, Japanese, Korean and emoji, each set in its own font.</div>
      </div>
    </div>
    <div class="ce-drop" data-drop="fstyle" data-ai-when="text" hidden>
      <button class="ce-prop ce-drop__b" type="button" title="Font style"><span data-fstylename>Regular</span><i class="ce-caret"></i></button>
      <div class="ce-menu" role="menu" hidden>${[['regular', 'Regular'], ['bold', 'Bold'], ['italic', 'Italic'], ['bolditalic', 'Bold Italic']].map(([k, n]) => `<button class="ce-item" type="button" data-fstyle="${k}" role="menuitemradio">${n}</button>`).join('')}</div>
    </div>
    <label class="ce-num" data-when="text" title="Font size, points" hidden><input data-f="pt" inputmode="decimal" autocomplete="off" spellcheck="false" aria-label="Font size, points"><i>pt</i></label>
    <div class="ce-drop" data-drop="tsize" data-ai-when="text" hidden>
      <button class="ce-prop ce-drop__b" type="button" title="Font size presets" aria-label="Font size presets" style="padding:0 3px"><i class="ce-caret"></i></button>
      <div class="ce-menu" role="menu" hidden style="min-width:96px">${FS.map(z => `<button class="ce-item" type="button" data-tsize="${z}" role="menuitemradio">${z} pt</button>`).join('')}</div>
    </div>
    <span class="ce-ctl__lab" data-ai-when="text" hidden>Paragraph:</span>
    <div class="ce-ctl__para" data-ai-when="text" role="group" aria-label="Paragraph alignment" hidden><button class="ce-tsbtn" type="button" data-talign="left" aria-label="Align left" title="Align Left (${esc(keyText('Mod+Shift+L'))})">${IC.alignL}</button><button class="ce-tsbtn" type="button" data-talign="center" aria-label="Align center" title="Align Center (${esc(keyText('Mod+Shift+C'))})">${IC.alignC}</button><button class="ce-tsbtn" type="button" data-talign="right" aria-label="Align right" title="Align Right (${esc(keyText('Mod+Shift+R'))})">${IC.alignR}</button></div>
    <div class="ce-xbar" data-when="xbar" hidden></div>
    <span class="ce-ctl__grp" role="group" aria-label="Group">
      <button class="ce-ctl__ib" type="button" data-act="group" data-ctl-group title="Group (${esc(keyText('Mod+G'))})" aria-label="Group" disabled>${IC.group}</button>
      <button class="ce-ctl__ib" type="button" data-act="ungroup" data-ctl-ungroup title="Ungroup (${esc(keyText('Mod+Shift+G'))})" aria-label="Ungroup" disabled>${IC.ungroup}</button>
    </span>
    <span class="ce-ctl__grow ce-grow" aria-hidden="true"></span>
    <span class="ce-ctl__lab" data-ai-transform>Transform:</span>
    <span class="ce-refpt" role="radiogroup" aria-label="Reference point" title="Reference point: the point of the selection X and Y read and W and H keep">${[0, 0.5, 1].map(fy => [0, 0.5, 1].map(fx => `<button type="button" data-refpt="${fx},${fy}" role="radio" aria-label="Reference point ${fy === 0 ? 'top' : fy === 1 ? 'bottom' : 'middle'} ${fx === 0 ? 'left' : fx === 1 ? 'right' : 'centre'}"></button>`).join('')).join('')}</span>
    <div class="ce-sizes" data-size>
      <div class="ce-size">
        <label class="ce-size__f" title="X: the reference point, in mm from the zero point (the charm's left edge unless it was moved: drag it from the rulers' corner)"><span>X</span><input data-f="x" inputmode="decimal" autocomplete="off" spellcheck="false" aria-label="X position, mm" disabled></label>
        <label class="ce-size__f" title="Y: the reference point, in mm from the zero point (the charm's top edge unless it was moved: drag it from the rulers' corner)"><span>Y</span><input data-f="y" inputmode="decimal" autocomplete="off" spellcheck="false" aria-label="Y position, mm" disabled></label>
        <span class="ce-size__sep" aria-hidden="true"></span>
        <label class="ce-size__f" title="Width, mm"><span>W</span><input data-f="w" inputmode="decimal" autocomplete="off" spellcheck="false" aria-label="Width, mm" disabled></label>
        <button class="ce-size__link is-on" type="button" data-act="link" aria-pressed="true" title="Constrain Width and Height Proportions">${IC.link}</button>
        <label class="ce-size__f" title="Height, mm"><span>H</span><input data-f="h" inputmode="decimal" autocomplete="off" spellcheck="false" aria-label="Height, mm" disabled></label>
        <i class="ce-size__u" aria-hidden="true">mm</i>
      </div>
      <div class="ce-size ce-size--rot">
        <span class="ce-size__sep" aria-hidden="true"></span>
        <label class="ce-size__f ce-size__f--rot" title="Rotate: the angle, degrees clockwise, about the centre"><span>&#8635;</span><input data-f="r" inputmode="decimal" autocomplete="off" spellcheck="false" aria-label="Angle, degrees" disabled></label>
        <i class="ce-size__u ce-size__u--deg" aria-hidden="true">&deg;</i>
      </div>
    </div>
  </div>
  <div class="ce-head ce-doctabs" role="tablist" aria-label="Documents">
    <div class="ce-seg" role="presentation">${docTab('front')}${docTab('back')}</div>
  </div>
  <div class="ce-rail${P0.cols === 2 ? ' is-2col' : ''}" role="toolbar" aria-label="Tools" aria-orientation="vertical">
    <div class="ce-rail__head"><button class="ce-rail__cols" type="button" data-act="toolcols" title="Toggle the Toolbar between one and two columns" aria-label="Toggle one or two columns">${AIC.cols}</button></div>
    <div class="ce-tools">
      ${xRailHtml}
      <div class="ce-drop" data-drop="more">
        <button class="ce-tool ce-drop__b" type="button" data-tip="more" aria-label="Edit Toolbar">${AIC.more}</button>
        <div class="ce-menu" role="menu" hidden>
          <div class="ce-menu__head">While you work</div>
          <button class="ce-item ce-item--tog" type="button" data-opt="grid" role="menuitemcheckbox"><i class="ce-tick"></i>Show Grid<em>${esc(keyText("Mod+'"))}</em></button>
          <button class="ce-item ce-item--tog" type="button" data-opt="snapGrid" role="menuitemcheckbox"><i class="ce-tick"></i>Snap to Grid<em>${esc(keyText("Mod+Shift+'"))}</em></button>
          <button class="ce-item ce-item--tog" type="button" data-opt="smart" role="menuitemcheckbox"><i class="ce-tick"></i>Smart Guides<em>${esc(keyText('Mod+U'))}</em></button>
          <button class="ce-item ce-item--tog" type="button" data-opt="showGuides" role="menuitemcheckbox"><i class="ce-tick"></i>Show Guides<em>${esc(keyText('Mod+;'))}</em></button>
          <button class="ce-item ce-item--tog" type="button" data-opt="snapGuides" role="menuitemcheckbox"><i class="ce-tick"></i>Snap to Guides</button>
          <button class="ce-item" type="button" data-view="clearGuides" role="menuitem">Clear Guides</button>
          <button class="ce-item" type="button" data-view="zero0" role="menuitem">Reset Zero Point<em>double-click ⌜</em></button>
          <div class="ce-menu__head">Zoom</div>
          <button class="ce-item" type="button" data-zoom="fit" role="menuitem">Fit Artboard in Window<em>${esc(keyText('Mod+0'))}</em></button>
          <button class="ce-item" type="button" data-zoom="100" role="menuitem">Actual Size<em>${esc(keyText('Mod+1'))}</em></button>
          <button class="ce-item" type="button" data-zoom="sel" role="menuitem">Zoom to Selection<em>${esc(keyText('Shift+2'))}</em></button>
          <div class="ce-menu__head">Layers</div>
          <button class="ce-item" type="button" data-cmd="unlockAll" role="menuitem">Unlock All<em>${esc(keyText('Mod+Alt+2'))}</em></button>
          <button class="ce-item" type="button" data-cmd="showAll" role="menuitem">Show All<em>${esc(keyText('Mod+Alt+3'))}</em></button>
          <div class="ce-menu__note">Hold <b>Space</b> and drag to move around. <b>Alt</b>-click reaches inside a group. Arrows nudge 0.05 mm, <b>Shift</b> 1 mm. <b>Ctrl</b> (or Alt) on a handle resizes from the centre, <b>Shift</b> keeps the proportions.</div>
          <div class="ce-menu__note">Drag from a <b>ruler</b> for a guide, back onto it to remove it. Drag from the <b>corner</b> to move the zero point.</div>
        </div>
      </div>
    </div>
    <div class="ce-paint" data-paint>
      <button class="ce-paint__sw ce-paint__sw--fill is-front" type="button" data-act="paintFill" data-paintsw="fill" title="Fill (X): engraved as a hatch" aria-label="Fill"></button>
      <button class="ce-paint__sw ce-paint__sw--stroke" type="button" data-act="paintStroke" data-paintsw="stroke" title="Stroke (X): engraved along the line" aria-label="Stroke"></button>
      <button class="ce-paint__mini ce-paint__mini--swap" type="button" data-act="swapPaint" title="Swap Fill and Stroke (${esc(keyText('Shift+X'))})" aria-label="Swap Fill and Stroke">${AIC.swap}</button>
      <button class="ce-paint__mini ce-paint__mini--def" type="button" data-act="defaultPaint" title="Default Fill and Stroke (D)" aria-label="Default Fill and Stroke"><i></i><i></i></button>
    </div>
    <button class="ce-scr" type="button" data-act="screen" title="Change Screen Mode (F)" aria-label="Change Screen Mode">${AIC.screen}</button>
  </div>
  <div class="ce-wrap">
    <button class="ce-rule ce-rule__corner" type="button" data-zero title="Zero point · drag it onto the charm to measure from there · double-click: back to the charm's top-left corner" aria-label="Zero point of the rulers">mm</button>
    <canvas class="ce-rule ce-rule--x" aria-hidden="true"></canvas>
    <canvas class="ce-rule ce-rule--y" aria-hidden="true"></canvas>
    <div class="ce-stage" data-tool="select">
      <div class="ce-paper"></div>
      <svg class="ce-art" xmlns="http://www.w3.org/2000/svg" preserveAspectRatio="none" role="img" aria-label="The charm"><g class="ce-grid"></g><g class="ce-items"></g></svg>
      <svg class="ce-view" xmlns="http://www.w3.org/2000/svg" aria-hidden="true"></svg>
      <svg class="ce-selo" xmlns="http://www.w3.org/2000/svg" aria-hidden="true"></svg>
      <svg class="ce-ui" xmlns="http://www.w3.org/2000/svg" aria-hidden="true"></svg>
      <div class="ce-say" role="status" aria-live="polite"></div>
    </div>
  </div>
  <footer class="ce-foot">
    <div class="ce-drop" data-drop="zoom">
      <button class="ce-prop ce-drop__b ce-zoomb" type="button" title="Zoom" aria-label="Zoom"><span data-zoomread>100%</span><i class="ce-caret"></i></button>
      <div class="ce-menu" role="menu" hidden>
        <label class="ce-zoomtype" title="Type a zoom and press Enter · ↑ ↓ step"><input data-zoomtype inputmode="decimal" autocomplete="off" spellcheck="false" aria-label="Zoom, percent"><i>%</i></label>
        <button class="ce-item" type="button" data-zoom="in" role="menuitem">Zoom In<em>${esc(keyText('Mod++'))}</em></button>
        <button class="ce-item" type="button" data-zoom="out" role="menuitem">Zoom Out<em>${esc(keyText('Mod+-'))}</em></button>
        <button class="ce-item" type="button" data-zoom="fit" role="menuitem">Fit Artboard in Window<em>${esc(keyText('Mod+0'))}</em></button>
        <button class="ce-item" type="button" data-zoom="100" role="menuitem">Actual Size<em>${esc(keyText('Mod+1'))}</em></button>
        <button class="ce-item" type="button" data-zoom="sel" role="menuitem">Zoom to Selection<em>${esc(keyText('Shift+2'))}</em></button>
        <div class="ce-menu__sep"></div>
        ${ZOOM_PRESETS.map(z => `<button class="ce-item" type="button" data-zoom="${z}" role="menuitem">${z}%</button>`).join('')}
      </div>
    </div>
    <div class="ce-abnav" role="group" aria-label="Artboard navigation">
      <button type="button" data-ai-face="first" title="First" aria-label="First artboard"><svg viewBox="0 0 10 10" width="9" height="9" aria-hidden="true"><path d="M2 1.5v7M8 1.5 4 5l4 3.5Z" fill="currentColor" stroke="currentColor" stroke-width=".9"/></svg></button>
      <button type="button" data-ai-face="prev" title="Previous" aria-label="Previous artboard"><svg viewBox="0 0 10 10" width="9" height="9" aria-hidden="true"><path d="M7 1.5 3 5l4 3.5Z" fill="currentColor"/></svg></button>
      <button type="button" class="ce-abnav__cur" data-ai-face="toggle" title="The face shown: ${esc(fname('front'))} or ${esc(fname('back'))}" aria-label="Artboard"><span data-ai-facename>1 ${esc(fname('front'))}</span><i class="ce-caret"></i></button>
      <button type="button" data-ai-face="next" title="Next" aria-label="Next artboard"><svg viewBox="0 0 10 10" width="9" height="9" aria-hidden="true"><path d="M3 1.5 7 5l-4 3.5Z" fill="currentColor"/></svg></button>
      <button type="button" data-ai-face="last" title="Last" aria-label="Last artboard"><svg viewBox="0 0 10 10" width="9" height="9" aria-hidden="true"><path d="M8 1.5v7M2 1.5 6 5l-4 3.5Z" fill="currentColor" stroke="currentColor" stroke-width=".9"/></svg></button>
    </div>
    <span class="ce-stat__tool" data-ai-toolname>Selection</span>
    <span class="ce-hint" data-hint></span>
    <button class="ce-prop ce-snapb" type="button" data-opt="smart" title="Smart Guides (${esc(keyText('Mod+U'))}): snap to the other parts and the charm, with the distances shown · Alt pauses them while you drag">${IC.magnet}<span>Snap</span></button>
  </footer>
  <aside class="ce-dock" aria-label="Layers">
    <div class="ce-dock__tabs" role="tablist">
      <button class="ce-dock__tab" type="button" data-face="front" role="tab"${S.faces.front ? '' : ' disabled'}>${esc(fname('front'))}<b data-count="front">0</b></button>
      <button class="ce-dock__tab" type="button" data-face="back" role="tab"${S.faces.back ? '' : ' disabled'}>${esc(fname('back'))}<b data-count="back">0</b></button>
      <button class="ce-dock__x" type="button" data-act="dock" aria-label="Fold the layers away" title="Fold the layers away">&raquo;</button>
    </div>
    <div class="ce-pane__bar">
      <button class="ce-act" type="button" data-act="forward" title="Bring forward (⌘])" aria-label="Bring forward">${IC.up}</button>
      <button class="ce-act" type="button" data-act="backward" title="Send backward (⌘[)" aria-label="Send backward">${IC.down}</button>
      <span class="ce-act__sep" aria-hidden="true"></span>
      <button class="ce-act" type="button" data-act="group" title="Group (⌘G)" aria-label="Group">${IC.group}</button>
      <button class="ce-act" type="button" data-act="ungroup" title="Ungroup (⇧⌘G)" aria-label="Ungroup">${IC.ungroup}</button>
      <span class="ce-act__sep" aria-hidden="true"></span>
      <button class="ce-act ce-act--danger" type="button" data-act="delete" title="Delete (⌫)" aria-label="Delete">${IC.del}</button>
    </div>
    <div class="ce-layers" role="listbox" aria-label="Layers, topmost first" aria-multiselectable="true"></div>
  </aside>
  ${xPanelHtml}
  <div class="ce-menu ce-ctx" role="menu" hidden></div>
  <button class="ce-scrx" type="button" data-act="screen0" title="Back to Normal Screen Mode (F)">Exit Full Screen</button>
</div>`;
    /* CES1 (Paul, 9 Nov 2026: "sometimes when I click the 'Edit Design' button to open the Charm Editor, it opens somewhere in the background, and it's not immediately visible until I close some
       other pop-ups"). A modal <dialog> open over the page (the order window, the sheet window, an engraving or a set preview) sits in the top layer, over anything in the body whatever its z-index;
       the workspace was put in the body (the Design & Engrave tab's, the library's, the custom order's opens) or in the LAST open dialog in the page's order (the piece's open), which is not always
       the one on top. The workspace is now put in a dialog of its own, shown modally LAST: it is the top of the top layer, over every window open, and has the keys at once. A page with no modal
       dialogs (node, an old browser) puts it in opts.host or the body as before. */
    let layer = null;
    if (typeof doc.createElement('dialog').showModal === 'function') {
      layer = doc.createElement('dialog'); layer.className = 'ce-layer'; layer.setAttribute('aria-label', title);
      layer.appendChild(rootEl); doc.body.appendChild(layer);
      try { layer.showModal(); } catch (e) { layer.remove(); layer = null; }
    }
    if (!layer) (opts.host && opts.host.isConnected ? opts.host : doc.body).appendChild(rootEl);   // (opts.host: inside a modal dialog open over the page, which covers the body)
    if (layer) {
      // (Esc is the editor's own key (onKey); the dialog's cancel never closes the workspace, and a close from outside (another script, the browser's own close request) puts it back on top)
      layer.addEventListener('cancel', e => e.preventDefault());
      layer.addEventListener('close', () => { if (!finished && layer.isConnected) { try { layer.showModal(); win.focus({ preventScroll: true }); } catch (e) { /* gone meanwhile */ } } });
    }
    doc.documentElement.style.overflow = 'hidden';
    const $ = s => rootEl.querySelector(s), $$ = s => Array.from(rootEl.querySelectorAll(s));
    const win = $('.ce-win'), stage = $('.ce-stage'), art = $('.ce-art'), gridG = $('.ce-grid'), itemsG = $('.ce-items'), ui = $('.ce-ui'), paper = $('.ce-paper');
    const rx = $('.ce-rule--x'), ry = $('.ce-rule--y'), layersEl = $('.ce-layers'), dock = $('.ce-dock'), ctx = $('.ce-ctx');
    const field = f => $(`[data-f="${f}"]`);
    const dtzEls = $$('[data-dtz]');
    const SVGNS = 'http://www.w3.org/2000/svg';

    /* ── state helpers ── */
    const face = () => S.faces[S.face];
    const items = () => face().items;
    const frame = () => face().frame;
    let ixFor = null, ixMap = null;
    const ix = () => { if (ixFor !== items()) { ixMap = indexTree(items(), geo); ixFor = items(); } return ixMap; };
    const entry = id => ix().get(id) || null;
    const isSelected = id => { if (S.sel.includes(id)) return true; const e = entry(id); return !!(e && e.anc.some(a => S.sel.includes(a))); };
    const selEntries = () => S.sel.map(entry).filter(Boolean);
    const leavesOf = (it, out) => { out = out || []; if (it.kind === 'group') (it.children || []).forEach(c => leavesOf(c, out)); else out.push(it); return out; };
    const selLeaves = () => [].concat(...selEntries().map(e => leavesOf(e.it)));
    /* LOCKSAVE (Paul, 28 Oct 2026): no locked part is ever selected (pickable), as Illustrator ignores locked objects: Select All, the marquee, a click, the Layers' selection square, Select Same,
       Next Object, a script's select. SHAREDSHAPE (Paul, 29 Oct 2026: "Now you made it so I can't unlock the charm layers ... the user must always be able to unlock all the layers of any charm"):
       the locks are the person's: unlocked, a part is selected and changed as any other. And the charm is ONE coin: every new tree of a face hands its shape to the other face (shareShape). */
    function setItems(next) { face().items = next; shareShape(S.face); }
    /** SHAREDSHAPE: the cut parts of face f that changed since it was last seen (moved, reshaped, added, removed) made the same on the other face, mirrored as that face is drawn (the
     *  FaceDocs' toCharm); when the whole shape moved as one body, the other face's engravings move with it (followShape), as the other side of a coin. Its own undo step is this face's:
     *  a snapshot holds both faces. */
    function shareShape(f) {
      const A = S.faces[f]; if (!A) return;
      const now = cutLeaves(A.items, geo), was = A._cuts; A._cuts = now;
      const g = f === 'front' ? 'back' : 'front', B = S.faces[g];
      if (!S.linkFaces || !B || !was || !A.toCharm || !B.toCharm) return;   // (EARTABS: two charms, never one coin)
      const moved = [], gone = [];
      for (const [id, e] of now) { const w = was.get(id); if (!w || w.it !== e.it || mkey(w.P) !== mkey(e.P)) moved.push(id); }
      for (const id of was.keys()) if (!now.has(id)) gone.push(id);
      if (!moved.length && !gone.length) return;
      const toB = inv(B.toCharm); if (!toB) return;
      const AB = mul(toB, A.toCharm);
      let list = B.items, bc = cutLeaves(list, geo);
      // the whole shape moved as one body: the other side's engravings go with it
      if (!gone.length && moved.length === now.size && moved.every(id => was.has(id))) {
        const T = shapeMove(bc, now, geo, AB);
        if (T) { list = followShape(list, T, geo); bc = cutLeaves(list, geo); }
      }
      const repl = new Map(), add = [], have = new Set(); walk(list, it => have.add(it.id));
      for (const id of moved) {
        const a = now.get(id), b = bc.get(id), d = drawnCut(a, geo, AB);
        const shape = P => ({ subpaths: transformSubpaths(d, inv(P) || I), tx: 0, ty: 0, sx: 1, sy: 1, rot: 0, role: 'cut', stroke: a.it.stroke, fill: a.it.fill, lwPt: a.it.lwPt });
        if (b) { const pp = pairPts(drawnCut(b, geo), d); if (pp && pp.every(([u, v]) => Math.abs(u[0] - v[0]) < 1e-6 && Math.abs(u[1] - v[1]) < 1e-6)) continue; repl.set(id, Object.assign({}, b.it, shape(b.P))); }   // (the same shape: nothing to change there)
        else if (!have.has(id)) add.push(Object.assign({}, a.it, shape(I)));
      }
      for (const id of gone) if (bc.has(id)) repl.set(id, null);
      if (repl.size) list = replaceIn(list, repl);
      if (add.length) list = list.concat(add);
      B.items = list; B._cuts = cutLeaves(list, geo);
    }
    /** A face's work as it stands ON the charm: when its whole shape only turned or moved as one body (a turned coin, every cut part where it was relative to the others), that turn and move
     *  is taken off every part of the face, so what the person put on the charm is where it is on the charm and the cut line is the charm's own (no new shape: nothing for a sheet to check). */
    function shapeTurn(F) {
      if (!F.toCharm || !Object.values(S.faces).every(x => x.toCharm)) return F.items;
      const T = shapeMove(cutLeaves(F.base, geo), cutLeaves(F.items, geo), geo);
      const Ti = T && isRigid(T) ? inv(T) : null;
      return Ti ? F.items.map(it => pushDown(it, Ti, geo, I, true)) : F.items;
    }
    /** A snapshot's faces put back as they were (both faces: a shape change reaches the other one). */
    function putBack(s) {
      S.faces[s.face].items = s.items;
      if (s.other && S.faces[s.other.face]) S.faces[s.other.face].items = s.other.items;
      for (const F of Object.values(S.faces)) F._cuts = cutLeaves(F.items, geo);
    }
    /** Can this part be selected: there, not locked, in no locked group. */
    const pickable = (ixm, id) => { const e = ixm.get(id); return !!e && !e.it.locked && !e.anc.some(a => { const x = ixm.get(a); return !!(x && x.it.locked); }); };
    function snapshot(f) { f = f || S.face; const g = f === 'front' ? 'back' : 'front'; return { face: f, items: S.faces[f].items, sel: f === S.face ? S.sel.slice() : [], other: S.faces[g] ? { face: g, items: S.faces[g].items } : null }; }
    function pushUndo() { if (xPending) xCommit(); S.hist.push(snapshot()); S.nudgeAt = 0; syncHist(); }
    function setSel(ids) {
      S.autoSel = null;
      const ixm = ix();
      S.sel = topmost(ids.filter(id => pickable(ixm, id)), ixm);   // (LOCKSAVE: never a locked part)
      S.flash = null; renderUI(); paintLayerSel(true); syncProps();
      xChanged();
    }

    /* ── view: px per pt (k) and where the frame's top-left sits in the room (ox, oy). The SVG's viewBox is set from these, so nothing is ever scaled as a bitmap ── */
    const sb = () => { const r = stage.getBoundingClientRect(); return { l: r.left, t: r.top, w: r.width, h: r.height }; };
    const toStage = (x, y) => { const f = frame(); return [(x - f.x0) * S.k + S.ox, (y - f.y0) * S.k + S.oy]; };
    const fromClient = (cx, cy) => { const b = sb(), f = frame(); return [f.x0 + (cx - b.l - S.ox) / S.k, f.y0 + (cy - b.t - S.oy) / S.k]; };
    const V = () => { const f = frame(); return [S.k, 0, 0, S.k, S.ox - f.x0 * S.k, S.oy - f.y0 * S.k]; };
    const zoomPct = () => S.k / PX100 * 100;
    function clampPan() {
      const b = sb(), f = frame(), fw = f.wPt * S.k, fh = f.hPt * S.k, keep = Math.min(60, b.w / 3, b.h / 3);
      S.ox = clamp(S.ox, keep - fw, b.w - keep); S.oy = clamp(S.oy, keep - fh, b.h - keep);
    }
    function zoomAtStage(k, sx, sy) {
      k = clamp(k, ZMIN * PX100, ZMAX * PX100);
      const f = frame(), px = f.x0 + (sx - S.ox) / S.k, py = f.y0 + (sy - S.oy) / S.k;
      S.k = k; S.ox = sx - (px - f.x0) * k; S.oy = sy - (py - f.y0) * k; S.fitted = false;
      clampPan(); applyView();
    }
    const zoomAtClient = (cx, cy, factor) => { const b = sb(); zoomAtStage(S.k * factor, cx - b.l, cy - b.t); };
    function zoomTo(pct) { const b = sb(); zoomAtStage(pct / 100 * PX100, b.w / 2, b.h / 2); }
    function fit() {
      const b = sb(), f = frame(); if (b.w < 4 || b.h < 4) return;
      const m = clamp(Math.min(b.w, b.h) * 0.07, 14, 44);
      S.k = clamp(Math.min((b.w - 2 * m) / f.wPt, (b.h - 2 * m) / f.hPt), ZMIN * PX100, ZMAX * PX100);
      S.ox = (b.w - f.wPt * S.k) / 2; S.oy = (b.h - f.hPt * S.k) / 2; S.fitted = true; lastStage = b;
      applyView();
    }
    /** The view filled with a box of the charm (pt): `fill` of the room's shorter side (0.6 for ⌘2, the whole of it for a box swept with the Zoom tool). */
    function zoomToBox(bb, fill) {
      if (!bb) return fit();
      const b = sb(), w = Math.max(bb[2] - bb[0], 0.05 * PT), h = Math.max(bb[3] - bb[1], 0.05 * PT), q = fill || 0.6;
      S.k = clamp(Math.min(b.w * q / w, b.h * q / h), ZMIN * PX100, ZMAX * PX100); S.fitted = false;
      const f = frame(), cx = (bb[0] + bb[2]) / 2, cy = (bb[1] + bb[3]) / 2;
      S.ox = b.w / 2 - (cx - f.x0) * S.k; S.oy = b.h / 2 - (cy - f.y0) * S.k; lastStage = b; clampPan(); applyView();
    }
    /* THE CHARM STAYS STILL WHEN THE ROOM CHANGES SIZE. The property bar wraps to a second row when a text is selected (font, size and role join it), and the room
       below it gets shorter. Re-fitting then, or leaving the drawing anchored to the room's own corner, made the charm jump under the hand at the moment of the
       click. So the drawing is held where it is ON SCREEN and the room's edge simply moves over it; only a window resize or folding the Layers re-fits a view that
       was fitted. */
    let lastStage = null;
    function zoomCmd(z) {
      if (z === 'fit') fit(); else if (z === '100') zoomTo(100); else if (z === 'sel') zoomToBox(selBox());
      else if (z === 'in' || z === 'out') { const b = sb(); zoomAtStage(stepZoom(zoomPct(), z === 'in' ? 1 : -1) / 100 * PX100, b.w / 2, b.h / 2); }
      else if (fin(+z)) zoomTo(+z);
    }
    /* (⌘ + / − and a click of the Zoom tool go up and down Illustrator's own ladder of zooms: stepZoom, section 0) */
    function applyView() {
      const b = sb(); if (b.w < 2 || b.h < 2) return;
      if (lastStage && (b.l !== lastStage.l || b.t !== lastStage.t)) { S.ox -= b.l - lastStage.l; S.oy -= b.t - lastStage.t; }
      lastStage = b;
      if (slide(b)) return;
      const f = frame(), vx = f.x0 - S.ox / S.k, vy = f.y0 - S.oy / S.k, vw = b.w / S.k, vh = b.h / S.k;
      art.setAttribute('viewBox', `${vx} ${vy} ${vw} ${vh}`);
      // (a line is drawn at its true width at every zoom, lwPt × px per pt; only a line thinner than one pixel of the screen is held at that pixel, so it stays in sight.
      //  Set only when they change: a pan leaves them alone, so three hundred paths are not restyled on every frame of one)
      const hair = (1 / Math.max(1, +root.devicePixelRatio || 1)) + 'px';
      if (viewK !== S.k || viewHair !== hair) { viewK = S.k; viewHair = hair; art.style.setProperty('--k', String(S.k)); art.style.setProperty('--hair', hair); }
      Object.assign(paper.style, { left: S.ox + 'px', top: S.oy + 'px', width: f.wPt * S.k + 'px', height: f.hPt * S.k + 'px' });
      // (a pan in hand: the frames after this one slide what is drawn now, so the grid reaches half a room beyond each edge for them)
      const sliding = slideFrom();
      if (sliding) drawGrid(vx - vw / 2, vy - vh / 2, vw * 2, vh * 2); else drawGrid(vx, vy, vw, vh);
      queueRulers(); renderUI(); drawView();
      const zr = fmtZoom(zoomPct()), zEl = $('[data-zoomread]'); if (zEl.textContent !== zr) zEl.textContent = zr;
      // (the document tab says its zoom and view, as Illustrator's: "@ 1206% (Preview)")
      for (const el of dtzEls) { const t = el.dataset.dtz === S.face ? ` @ ${zr} (${rootEl.classList.contains('cx-outline') ? 'Outline' : 'Preview'})` : ''; if (el.textContent !== t) el.textContent = t; }
      if (S.editing) placeEditor();
    }
    let viewK = 0, viewHair = '';
    /* A PAN SLIDES WHAT IS DRAWN (28 Oct 2026: smooth on a charm of hundreds of paths). While the hand pans (Space or the middle button and drag, the Hand, a
       two-finger scroll), the charm, its paper and grid and the overlays over them are moved as they are, on the compositor, instead of being drawn again on every
       frame; they are drawn afresh when the hand stops, and after half a room of travel. Each overlay knows where it was drawn (el.__at), so one drawn again in the
       middle of a pan (a hover) is slid from there. A zoom always draws: nothing is ever scaled as a picture. */
    let slid = null, wheelPanT = 0;
    const panning = () => !!(S.g && S.g.kind === 'pan') || !!wheelPanT;
    function slide(b) {
      if (!panning()) { if (slid) { slid = null; stage.classList.remove('is-fastpan'); } return false; }
      if (!slid || slid.k !== S.k || Math.abs(S.ox - slid.ox) > b.w / 2 || Math.abs(S.oy - slid.oy) > b.h / 2) return false;
      const by = (el, at) => { const t = at && at[2] === S.k ? `translate(${S.ox - at[0]}px,${S.oy - at[1]}px)` : ''; if (el.style.transform !== t) el.style.transform = t; };
      by(art, [slid.ox, slid.oy, slid.k]); by(paper, [slid.ox, slid.oy, slid.k]); by(ui, ui.__at); by(viewEl, viewEl.__at); by(seloEl, seloEl.__at);
      queueRulers();
      if (S.editing) placeEditor();
      return true;
    }
    /** The full drawing of the view is being made: the slide (if a pan is in hand) starts from here. */
    function slideFrom() {
      art.style.transform = ''; paper.style.transform = '';
      if (!panning()) { if (slid) { slid = null; stage.classList.remove('is-fastpan'); } return false; }
      slid = { ox: S.ox, oy: S.oy, k: S.k }; stage.classList.add('is-fastpan');
      return true;
    }
    /** An overlay was drawn where the view is now: it stands still until the next slide. */
    function drawnAt(el) { el.__at = [S.ox, S.oy, S.k]; if (el.style.transform) el.style.transform = ''; }
    /** The hand stopped: the view drawn afresh where it ended (the next frame, so the press's own work is done first). */
    function slideEnd() { requestAnimationFrame(() => { if (slid && !panning()) applyView(); }); }

    /* a TRUE millimetre grid: lines every mm from the charm's corner, every 0.1 mm once they are 6 px apart, every 5 mm a shade darker; only where the charm is,
       only what is on screen, one path per weight */
    function drawGrid(vx, vy, vw, vh) {
      if (!S.grid) { gridG.innerHTML = ''; return; }
      const f = frame(), pxmm = S.k * PT;
      const x0 = vx, x1 = vx + vw, y0 = vy, y1 = vy + vh;   // (WHITEAREA: the whole view)
      if (!(x1 > x0 && y1 > y0)) { gridG.innerHTML = ''; return; }
      const fine = pxmm * 0.1 >= 6, mm = pxmm >= 4, five = pxmm * 5 >= 4;
      const lines = (stepMm, skip) => {
        let d = ''; const st = stepMm * PT, R = v => Math.round(v * 1e4) / 1e4;
        const a = Math.ceil((x0 - f.x0) / st - 1e-9), bx = Math.floor((x1 - f.x0) / st + 1e-9);
        if (bx - a < 1500) for (let n = a; n <= bx; n++) { if (skip && n % skip === 0) continue; const x = f.x0 + n * st; d += `M${R(x)} ${R(y0)}V${R(y1)}`; }
        const c = Math.ceil((y0 - f.y0) / st - 1e-9), by = Math.floor((y1 - f.y0) / st + 1e-9);
        if (by - c < 1500) for (let n = c; n <= by; n++) { if (skip && n % skip === 0) continue; const y = f.y0 + n * st; d += `M${R(x0)} ${R(y)}H${R(x1)}`; }
        return d;
      };
      let h = '';
      if (fine) h += `<path class="g-fine" d="${lines(0.1, 10)}"/>`;
      if (mm) h += `<path class="g-mm" d="${lines(1, five ? 5 : 0)}"/>`;
      if (five) h += `<path class="g-five" d="${lines(5, 0)}"/>`; else h += `<path class="g-mm" d="${lines(10, 0)}"/>`;
      gridG.innerHTML = h;
    }

    /* ── the rulers (the studio's mkRulerDraw, J 19196-19291: one routine for both axes, drawn on a canvas, the cursor line) and what Illustrator's have that the
       studio's do not (Paul, 28 Oct 2026: "I also don't see a ruler like we have already in the charm studio"): the selection's extent marked on both, the guides
       on them, ticks in three heights from a 1-2-5 ladder that reaches 0.01 mm (tenths of a millimetre marked from about 1300 %), the numbers read from the zero point ── */
    /* (the ladder, its steps and the painting of one ruler: ruleSteps, paintRuler, section 0) */
    let ruleRaf = 0, cursor = null, ruleFont = '', ruleInk = null, selMemo = { its: null, key: '', b: null };
    const queueRulers = () => { if (!ruleRaf) ruleRaf = requestAnimationFrame(drawRulers); };
    /** The selection's box, worked out again only when the tree or the selection changes (the tree is immutable: the same array is the same drawing). */
    function selExtent() {
      const its = items(), key = S.face + '|' + S.sel.join('|');
      if (selMemo.its !== its || selMemo.key !== key) selMemo = { its, key, b: S.sel.length ? selBox() : null };
      return selMemo.b;
    }
    function drawRulers() {
      ruleRaf = 0;
      if (!rootEl.isConnected) return;
      const dpr = Math.min(2, root.devicePixelRatio || 1);
      // (the colours of the UI brightness in use, Illustrator's rulers: read from the theme once per brightness)
      if (!ruleInk || ruleInk.ui !== rootEl.dataset.ui) { const cs = getComputedStyle(rootEl), v = n => cs.getPropertyValue(n).trim(); ruleInk = { ui: rootEl.dataset.ui, ink: v('--ai-ruler-ink') || '#1c1d1d', tick: v('--ai-ruler-tick') || '#8a8784', live: v('--ai-accent') || '#2680eb' }; }
      const pxmm = S.k * PT, ink = ruleInk.ink, muted = ruleInk.tick, hair = ruleInk.tick, liveC = ruleInk.live, guideC = '#19a6c6';
      // (what is being drawn is marked as it grows, a shape's draft or an extension tool's live box; otherwise the selection)
      const g0 = S.g, live = g0 && g0.kind === 'draw' && g0.live && g0.draft ? bboxOf(g0.draft) : S.xLive && Array.isArray(S.xLive.box) ? S.xLive.box : null;
      const s = sb(), f = frame(), z = zeroPt(), sel = live || selExtent(), gl = S.showGuides ? guides() : [];
      if (!ruleFont) ruleFont = '400 9px ' + (getComputedStyle(rootEl).fontFamily || 'sans-serif');
      corner.classList.toggle('is-moved', !!face().zero);
      const draw = (cv, vertical) => {
        // (the bitmap is the canvas's own box inside its hairline border: sized to the border box it was squeezed a pixel in, and every tick was a little soft)
        const box = cv.getBoundingClientRect(), cw = cv.clientWidth, ch = cv.clientHeight, len = vertical ? ch : cw, thick = vertical ? cw : ch;
        if (len < 4 || thick < 2) return;
        if (cv.width !== Math.round(cw * dpr) || cv.height !== Math.round(ch * dpr)) { cv.width = Math.max(1, Math.round(cw * dpr)); cv.height = Math.max(1, Math.round(ch * dpr)); }
        const c = cv.getContext('2d'); if (!c) return;
        c.setTransform(dpr, 0, 0, dpr, 0, 0); c.clearRect(0, 0, cw, ch);
        c.font = ruleFont; c.textBaseline = 'top';
        // where a point of the charm (pt, on this ruler's axis) falls on the ruler, in the ruler's own px; the numbers count from the zero point
        const at = vertical ? (v => s.t - box.top + S.oy + (v - f.y0) * S.k) : (v => s.l - box.left + S.ox + (v - f.x0) * S.k);
        const origin = at(vertical ? z[1] : z[0]);
        const sa = sel ? at(vertical ? sel[1] : sel[0]) : 0, sbd = sel ? at(vertical ? sel[3] : sel[2]) : 0;
        paintRuler(c, { vertical, len, thick, origin, pxmm, ink, muted, hair, live: liveC, sel: sel ? [sa, sbd] : null, cursor: cursor ? (vertical ? cursor.y - box.top : cursor.x - box.left) : null,
          // the guides across this ruler: a small flag on its inner edge (the top ruler carries the upright guides, at their x)
          between: c => {
            c.fillStyle = guideC;
            for (const g of gl) {
              if (g.axis !== (vertical ? 'y' : 'x')) continue;
              const p = Math.round(at(g.v)) + 0.5; if (p < -4 || p > len + 4) continue;
              c.beginPath();
              if (vertical) { c.moveTo(thick, p - 4); c.lineTo(thick - 5, p); c.lineTo(thick, p + 4); } else { c.moveTo(p - 4, thick); c.lineTo(p, thick - 5); c.lineTo(p + 4, thick); }
              c.closePath(); c.fill();
            }
          } });
      };
      draw(rx, false); draw(ry, true);
    }

    /* ── guides, the zero point and the Zoom tool: the view's own gestures (28 Oct 2026). They draw in their own layer (.ce-view, over the charm and under the
       selection) and listen for themselves: the room's press is taken in the capture phase, before the gestures of the room see it, only when it is theirs.
       A guide: dragged out of a ruler (the top one gives a level guide, the left one an upright one), moved by dragging it, thrown away by dragging it back onto its
       ruler; it settles on the charm's edges and middle, the selection's, every part's and the other guides' within 7 px (Alt: free; Shift: on the ruler's ticks);
       moving things snap to it. Guides belong to a face and last while the charm is open: aids to the eye, never saved, never engraved.
       The zero point: dragged out of the corner where the rulers meet (it settles on the same marks), double-click the corner to put it back at the charm's top-left;
       the rulers and X / Y count from it, as Illustrator's do. ── */
    const viewEl = $('.ce-view'), corner = $('[data-zero]');
    S.showGuides = true; S.snapGuides = true;
    const GUIDE_PX = 4;   // a press this close to a guide picks it up
    let guideSeq = 0, vg = null, hotGuide = null;
    const guides = () => face().guides || (face().guides = []);
    const zeroPt = () => (vg && vg.kind === 'zero' && vg.p) || face().zero || [frame().x0, frame().y0];
    const guidePx = g => (g.axis === 'x' ? toStage(g.v, 0)[0] : toStage(0, g.v)[1]);
    /** The values the moving things snap to on one axis ('x': the upright guides): none when the guides are hidden or their snap is off. */
    const guideSnaps = axis => (S.showGuides && S.snapGuides ? guides().filter(g => g.axis === axis).map(g => ({ v: g.v, kind: 'guide' })) : []);
    /** Is anything there to snap to: smart guides, the grid or a guide. */
    const snapsAny = () => S.smart || S.snapGrid || (S.showGuides && S.snapGuides && guides().length > 0);
    function guideAt(cx, cy) {
      const gl = S.showGuides ? guides() : []; if (!gl.length) return null;
      const b = sb(), px = cx - b.l, py = cy - b.t; let best = null, bd = GUIDE_PX + 0.01;
      for (const g of gl) { const d = Math.abs((g.axis === 'x' ? px : py) - guidePx(g)); if (d < bd) { bd = d; best = g; } }
      return best;
    }
    function viewDim(x, y, text) {
      const b = sb(), w = text.length * 5.9 + 12;
      x = clamp(x, 4, Math.max(4, b.w - w - 4)); y = clamp(y, 4, Math.max(4, b.h - 20));
      return `<g class="v-dim"><rect x="${x.toFixed(1)}" y="${y.toFixed(1)}" width="${w.toFixed(1)}" height="16"/><text x="${(x + 6).toFixed(1)}" y="${(y + 11.5).toFixed(1)}">${esc(text)}</text></g>`;
    }
    function drawView() {
      const b = lastStage || sb(), g = vg, R = v => Math.round(v) + 0.5, W = Math.ceil(b.w), H = Math.ceil(b.h);
      drawnAt(viewEl);
      // (a guide runs a room past each edge: a pan slides this layer as it is)
      const gLine = (axis, p, cls) => (axis === 'x' ? `<line class="${cls}" x1="${R(p)}" y1="${-H}" x2="${R(p)}" y2="${2 * H}"/>` : `<line class="${cls}" x1="${-W}" y1="${R(p)}" x2="${2 * W}" y2="${R(p)}"/>`);
      let h = '';
      if (S.showGuides) for (const gd of guides()) {
        if (g && g.kind === 'guide' && g.gd.id === gd.id && g.moved) continue;
        const p = guidePx(gd), span = gd.axis === 'x' ? b.w : b.h; if (p < -span || p > 2 * span) continue;
        h += gLine(gd.axis, p, 'v-guide' + (hotGuide === gd.id ? ' is-hot' : ''));
      }
      if (g && g.kind === 'guide' && g.moved && g.v != null) {
        const up = g.axis === 'x', p = up ? toStage(g.v, 0)[0] : toStage(0, g.v)[1];
        h += gLine(g.axis, p, 'v-guide is-hot' + (g.off ? ' is-off' : ''));
        if (!g.off) { const z = zeroPt(); h += viewDim(up ? p + 8 : g.lx + 12, up ? g.ly + 12 : p + 8, `${up ? 'X' : 'Y'} ${fmtMm((g.v - z[up ? 0 : 1]) * MM)} mm`); }
      }
      if (g && g.kind === 'zero' && g.p) {
        const p = toStage(g.p[0], g.p[1]);
        h += `<line class="v-zero" x1="${R(p[0])}" y1="0" x2="${R(p[0])}" y2="${H}"/><line class="v-zero" x1="0" y1="${R(p[1])}" x2="${W}" y2="${R(p[1])}"/><circle class="v-zero-dot" cx="${R(p[0])}" cy="${R(p[1])}" r="3.5"/>`;
      }
      if (g && g.kind === 'zbox' && g.live) {
        const x0 = Math.min(g.cx0, g.cx) - b.l, y0 = Math.min(g.cy0, g.cy) - b.t;
        h += `<rect class="v-zbox" x="${R(x0)}" y="${R(y0)}" width="${Math.round(Math.abs(g.cx - g.cx0))}" height="${Math.round(Math.abs(g.cy - g.cy0))}"/>`;
      }
      if (viewEl.__h !== h) { viewEl.__h = h; viewEl.innerHTML = h; }
    }
    /** The value on one axis within 7 screen px of `v` that it settles on, or null. */
    const snapTo = (v, vals) => { let best = null, bd = 7 / S.k; for (const t of vals) { const d = Math.abs(t - v); if (d <= bd) { bd = d; best = t; } } return best; };
    /** What a guide or the zero point settles on: the charm's edges and middle, the selection's, each part's on top (as drawn) and the other guides. Worked out once,
     *  when the drag begins. */
    function viewTargets(skip) {
      const f = frame(), T = { x: [f.x0, f.x0 + f.wPt / 2, f.x0 + f.wPt], y: [f.y0, f.y0 + f.hPt / 2, f.y0 + f.hPt] };
      const add = b => { if (!b) return; T.x.push(b[0], (b[0] + b[2]) / 2, b[2]); T.y.push(b[1], (b[1] + b[3]) / 2, b[3]); };
      add(selExtent());
      let n = 0; for (const it of items()) { if (it.hidden) continue; if (++n > 600) break; add(geo.drawn(it, I)); }
      for (const g of guides()) if (!skip || g.id !== skip.id) T[g.axis].push(g.v);
      return T;
    }
    function startView(e, o) {
      if (S.editing) closeEditor();
      closeMenus(); hideTip();
      vg = Object.assign({ pid: e.pointerId, cx0: e.clientX, cy0: e.clientY, cx: e.clientX, cy: e.clientY }, o);
      try { o.el.setPointerCapture(e.pointerId); } catch (er) { /* fine without */ }
    }
    function startGuide(e, gd, isNew, el) {
      startView(e, { kind: 'guide', gd, axis: gd.axis, isNew, el, v: isNew ? null : gd.v, off: false, moved: false, T: viewTargets(gd) });
      if (!S.showGuides) { S.showGuides = true; syncProps(); }
    }
    function viewMove(e) {
      const g = vg; if (!g) return;
      g.cx = e.clientX; g.cy = e.clientY; cursor = { x: e.clientX, y: e.clientY }; queueRulers();
      const b = sb();
      if (g.kind === 'guide') {
        g.moved = g.moved || Math.hypot(e.clientX - g.cx0, e.clientY - g.cy0) > 2;
        if (!g.moved) return;
        const up = g.axis === 'x', pt = fromClient(e.clientX, e.clientY);
        let v = up ? pt[0] : pt[1];
        g.off = up ? e.clientX < b.l : e.clientY < b.t;   // over its own ruler: it goes when it is let go
        if (e.shiftKey) { const step = ruleSteps(S.k * PT).minor * PT, z0 = zeroPt()[up ? 0 : 1]; v = z0 + Math.round((v - z0) / step) * step; }
        else if (!e.altKey) { const t = snapTo(v, g.T[g.axis]); if (t != null) v = t; }
        g.v = v; g.lx = e.clientX - b.l; g.ly = e.clientY - b.t; hotGuide = null;
      } else if (g.kind === 'zero') {
        const inside = e.clientX >= b.l && e.clientX <= b.l + b.w && e.clientY >= b.t && e.clientY <= b.t + b.h;
        if (!inside) g.p = null;
        else {
          let [x, y] = fromClient(e.clientX, e.clientY);
          if (!e.altKey) { const tx = snapTo(x, g.T.x), ty = snapTo(y, g.T.y); if (tx != null) x = tx; if (ty != null) y = ty; }
          g.p = [x, y];
        }
      } else if (g.kind === 'zbox') {
        if (!g.live && Math.hypot(g.cx - g.cx0, g.cy - g.cy0) > 5) g.live = true;
        g.out = e.altKey;
      }
      drawView();
    }
    function viewEnd(e, cancel) {
      const g = vg; if (!g || g.pid !== e.pointerId) return false;
      vg = null;
      try { g.el.releasePointerCapture(e.pointerId); } catch (er) { /* not captured */ }
      if (!cancel) {
        if (g.kind === 'guide' && g.moved && g.v != null) {
          const list = guides().filter(x => x.id !== g.gd.id);
          if (!g.off) list.push({ id: g.gd.id, axis: g.axis, v: r9(g.v) });
          face().guides = list;
        } else if (g.kind === 'zero' && g.p) setZero(g.p);
        else if (g.kind === 'zbox') {
          if (g.live) {
            const a = fromClient(g.cx0, g.cy0), c = fromClient(g.cx, g.cy);
            zoomToBox([Math.min(a[0], c[0]), Math.min(a[1], c[1]), Math.max(a[0], c[0]), Math.max(a[1], c[1])], 1);
          } else { const s = sb(); zoomAtStage(stepZoom(zoomPct(), g.out ? -1 : 1) / 100 * PX100, g.cx0 - s.l, g.cy0 - s.t); }
        }
      }
      drawView(); queueRulers();
      return true;
    }
    function setZero(p) {
      const f = frame();
      if (!p || (Math.abs(p[0] - f.x0) < 1e-9 && Math.abs(p[1] - f.y0) < 1e-9)) delete face().zero; else face().zero = [r9(p[0]), r9(p[1])];
      queueRulers(); drawView(); syncProps();
    }
    /* THE OUTLINES OF A SELECTION OF MANY, DRAWN ONCE AND KEPT (28 Oct 2026): every part of the selection outlined in gold, in the charm's own coordinates under one
       matrix, the view. A zoom or a pan changes that matrix and nothing else; the outlines are made again only when the selection or the drawing changes (a zoom
       with three hundred parts selected was making three hundred outlines afresh on every frame). */
    const seloEl = $('.ce-selo');
    let seloKey = '', seloFor = null;
    function selOutlines(es) {
      if (!es.length) { if (seloKey) { seloEl.innerHTML = ''; seloKey = ''; seloFor = null; } return; }
      const key = S.face + '|' + es.map(e => e.it.id).join('|');
      if (seloFor !== items() || seloKey !== key) {
        seloFor = items(); seloKey = key;
        let h = '', n = 0;
        const leaf = (lf, M) => { h += `<path d="${dOf(geo.raw(lf).subpaths)}"${isI(M) ? '' : ` transform="matrix(${M.map(v => +v.toFixed(9)).join(' ')})"`} vector-effect="non-scaling-stroke"/>`; n++; };
        const rec = (g, M) => { for (const ch of g.children || []) { if (n > 400 || ch.hidden) continue; const M2 = mul(M, geo.matrix(ch)); if (ch.kind === 'group') rec(ch, M2); else leaf(ch, M2); } };
        let m = 0;
        for (const e of es) { if (m++ > 300) break; const W = mul(e.P, geo.matrix(e.it)); if (e.it.kind === 'group') rec(e.it, W); else leaf(e.it, W); }
        seloEl.innerHTML = `<g class="u-sel">${h}</g>`;
      }
      const g = seloEl.firstChild, t = `matrix(${V().map(v => +v.toFixed(9)).join(' ')})`;
      if (g && g.getAttribute('transform') !== t) g.setAttribute('transform', t);
      drawnAt(seloEl);
    }
    function hoverGuide(e) {
      let on = null;
      if ((S.tool === 'select' || S.tool === 'marquee') && !S.g && !S.space && !(e.target.closest && e.target.closest('[data-h]'))) {
        const gd = guideAt(e.clientX, e.clientY);
        if (gd) { const [x, y] = fromClient(e.clientX, e.clientY); if (!hitAt(x, y, { deep: e.altKey })) on = gd; }
      }
      const was = hotGuide; hotGuide = on ? on.id : null;
      stage.classList.toggle('is-guide-x', !!on && on.axis === 'x'); stage.classList.toggle('is-guide-y', !!on && on.axis === 'y');
      if (was !== hotGuide) drawView();
    }
    function wireView() {
      // the room: the Zoom tool's press, and a press on a guide with a selecting tool (a part under the press wins: a guide laid on an edge is picked up beside it)
      stage.addEventListener('pointerdown', e => {
        if (S.ask || vg || e.button !== 0 || S.space || e.pointerType === 'touch') return;
        if (e.target.closest && e.target.closest('.ce-editor')) return;
        if (S.tool === 'zoom') { e.preventDefault(); e.stopImmediatePropagation(); startView(e, { kind: 'zbox', el: stage, out: e.altKey, live: false }); return; }
        if (S.tool !== 'select' && S.tool !== 'marquee') return;
        const gd = guideAt(e.clientX, e.clientY); if (!gd || (e.target.closest && e.target.closest('[data-h]'))) return;
        const [x, y] = fromClient(e.clientX, e.clientY); if (hitAt(x, y, { deep: e.altKey })) return;
        e.preventDefault(); e.stopImmediatePropagation(); startGuide(e, gd, false, stage);
      }, true);
      stage.addEventListener('pointermove', e => {
        if (S.tool === 'zoom') stage.classList.toggle('is-alt', e.altKey);
        if (vg && vg.el === stage) { e.stopImmediatePropagation(); viewMove(e); } else if (!vg) hoverGuide(e);
      }, true);
      stage.addEventListener('pointerup', e => { if (S.g && S.g.kind === 'pan') slideEnd(); if (vg && vg.el === stage && viewEnd(e)) e.stopImmediatePropagation(); }, true);
      stage.addEventListener('pointercancel', e => { if (S.g && S.g.kind === 'pan') slideEnd(); if (vg && vg.el === stage && viewEnd(e, true)) e.stopImmediatePropagation(); }, true);
      // double-click a part with the Zoom tool: it fills the view
      stage.addEventListener('dblclick', e => {
        if (S.tool !== 'zoom') return;
        e.stopImmediatePropagation();
        const [x, y] = fromClient(e.clientX, e.clientY), hit = hitAt(x, y, { deep: true }), en = hit && entry(hit.id);
        if (en) zoomToBox(geo.drawn(en.it, en.P), 0.8);
      }, true);
      // the rulers give guides; the corner moves the zero point
      for (const [el, axis] of [[rx, 'y'], [ry, 'x'], [corner, null]]) {
        el.addEventListener('pointerdown', e => {
          if (S.ask || vg || e.button !== 0) return;
          e.preventDefault();
          if (axis) startGuide(e, { id: 'g' + (++guideSeq), axis, v: null }, true, el);
          else startView(e, { kind: 'zero', el, p: null, T: viewTargets(null) });
        });
        el.addEventListener('pointermove', e => { if (vg && vg.el === el) viewMove(e); });
        el.addEventListener('pointerup', e => { if (vg && vg.el === el) viewEnd(e); });
        el.addEventListener('pointercancel', e => { if (vg && vg.el === el) viewEnd(e, true); });
        el.addEventListener('wheel', onWheel, { passive: false });
      }
      corner.addEventListener('dblclick', e => { e.preventDefault(); setZero(null); });
      // (Illustrator's: a double-click on the Hand fits the charm, on the Zoom tool it is 100 %)
      $('.ce-rail [data-tool="hand"]').addEventListener('dblclick', () => fit());
      $('.ce-rail [data-tool="zoom"]').addEventListener('dblclick', () => zoomTo(100));
      // (nowhere in the editor does a pinch or ⌘-wheel zoom the PAGE: over the bars and the Layers too it is the charm's or nothing; Safari pinches with gestures)
      rootEl.addEventListener('wheel', e => { if (e.ctrlKey && !e.defaultPrevented) e.preventDefault(); }, { passive: false });
      let gk = null;
      rootEl.addEventListener('gesturestart', e => { e.preventDefault(); gk = e.target.closest && e.target.closest('.ce-stage') ? S.k : null; });
      rootEl.addEventListener('gesturechange', e => { e.preventDefault(); if (gk == null || !fin(e.scale)) return; const b = sb(); zoomAtStage(gk * e.scale, e.clientX - b.l, e.clientY - b.t); });
      rootEl.addEventListener('gestureend', e => { e.preventDefault(); gk = null; });
      // the More menu's guide commands
      rootEl.addEventListener('click', e => {
        const v = e.target.closest && e.target.closest('[data-view]'); if (!v) return;
        closeMenus();
        if (v.dataset.view === 'clearGuides') face().guides = []; else if (v.dataset.view === 'zero0') setZero(null);
        drawView(); queueRulers();
      });
      // the zoom box: the menu opens with the zoom typed in, selected (a phone keeps its keyboard down: the presets are a tap away)
      const zin = $('[data-zoomtype]');
      $('.ce-zoomb').addEventListener('click', e => {
        if (zin.closest('.ce-menu').hidden) return;
        zin.value = trim(zoomPct(), zoomPct() < 100 ? 1 : 0);
        if (e.pointerType !== 'touch') { try { zin.focus({ preventScroll: true }); zin.select(); } catch (er) { /* fine */ } }
      });
      const backToWin = () => { closeMenus(); try { win.focus({ preventScroll: true }); } catch (er) { /* fine */ } };
      zin.__ceKey = e => {
        const k = e.key;
        if (k === 'Enter') { e.preventDefault(); const v = numIn(zin.value); if (fin(v) && v > 0) zoomTo(v); backToWin(); }
        else if (k === 'Escape') { e.preventDefault(); backToWin(); }
        else if (k === 'ArrowUp' || k === 'ArrowDown') { e.preventDefault(); zoomTo(stepZoom(zoomPct(), k === 'ArrowUp' ? 1 : -1)); zin.value = trim(zoomPct(), zoomPct() < 100 ? 1 : 0); zin.select(); }
      };
    }
    /* the view's keys, heard after the editor's own (that one stops the page hearing them, not this): Z for the Zoom tool, ⌘; shows and hides the guides, Alt turns
       the Zoom tool's cursor to zoom out */
    function viewKey(e) {
      if (!rootEl.isConnected || S.ask || S.editing) return;
      const t = e.target; if (t && (t.__ceKey || isField(t))) return;
      if (e.key === 'Alt') { stage.classList.add('is-alt'); return; }
      const meta = e.metaKey || e.ctrlKey;
      if (meta && !e.altKey && (e.key === ';' || e.code === 'Semicolon')) { e.preventDefault(); S.showGuides = !S.showGuides; syncProps(); drawView(); queueRulers(); return; }
      if (!meta && !e.altKey && !e.shiftKey && (e.key === 'z' || e.key === 'Z') && !rootEl.querySelector('.ce-menu:not([hidden])')) { e.preventDefault(); setTool('zoom'); }
    }
    function viewKeyUp(e) { if (e.key === 'Alt' || !e.altKey) stage.classList.remove('is-alt'); }

    /* ── drawing the charm: one element per item, kept by id; an item object that has not changed is not touched (the tree is immutable, so "changed" is "!==") ── */
    const els = new Map();
    function render() {
      const keep = new Set();
      const build = (list, parentEl) => {
        let i = 0;
        for (const it of list) {
          keep.add(it.id);
          const tag = it.kind === 'group' ? 'g' : 'path';
          let el = els.get(it.id);
          if (!el || el.tagName.toLowerCase() !== tag) { el = doc.createElementNS(SVGNS, tag); el.setAttribute('data-id', it.id); els.set(it.id, el); el.__it = null; }
          if (el.__it !== it) {
            const m = geo.matrix(it);
            if (isI(m)) el.removeAttribute('transform'); else el.setAttribute('transform', `matrix(${m.map(v => +v.toFixed(9)).join(' ')})`);
            if (it.hidden) el.setAttribute('display', 'none'); else el.removeAttribute('display');
            if (tag === 'path') {
              const g = geo.raw(it);
              el.setAttribute('d', dOf(g.subpaths) || 'M0 0');
              el.setAttribute('class', `ce-p ce-p--${it.role}${paintFill(it) ? ' is-fill' : ''}${paintStroke(it) ? ' is-stroke' : ''}${it.evenOdd || it.fillRule === 'evenodd' ? ' is-evenodd' : ''}`);
              el.setAttribute('vector-effect', 'non-scaling-stroke');
              el.style.setProperty('--lw', String(lwOf(it)));
              el.style.fill = greyOf(it); if (it.artGrey && it.even === true) el.classList.add('is-evenodd');   // (a traced image's grey, its holes even-odd as the laser file fills them)
            } else el.setAttribute('class', 'ce-g');
            el.__it = it;
          }
          if (parentEl.childNodes[i] !== el) parentEl.insertBefore(el, parentEl.childNodes[i] || null);
          if (it.kind === 'group') build(it.children || [], el);
          i++;
        }
        while (parentEl.childNodes.length > i) parentEl.removeChild(parentEl.lastChild);
      };
      build(items(), itemsG);
      for (const id of [...els.keys()]) if (!keep.has(id)) els.delete(id);
    }

    /* ── the selection, as a box ── */
    function selBox() {
      let b = null;
      for (const e of selEntries()) b = union(b, geo.drawn(e.it, e.P));
      return b;
    }
    /** single: one leaf (its own turned box, handles in its own axes); otherwise the box round everything selected, square to the charm. */
    function selInfo() {
      const es = selEntries(); if (!es.length) return null;
      if (es.length === 1 && es[0].it.kind !== 'group') {
        const e = es[0], W = mul(e.P, geo.matrix(e.it)), rb = geo.box(e.it);
        if (!rb) return null;
        return { single: true, e, W, rb, corners: quadOf(rb, W) };
      }
      const b = selBox(); if (!b) return null;
      return { single: false, b, corners: [[b[0], b[1]], [b[2], b[1]], [b[2], b[3]], [b[0], b[3]]] };
    }
    const HANDLES = [['nw', 0, 0], ['n', 0.5, 0], ['ne', 1, 0], ['e', 1, 0.5], ['se', 1, 1], ['s', 0.5, 1], ['sw', 0, 1], ['w', 0, 0.5]];
    function outline(it, P, cls) {
      const W = mul(V(), mul(P, geo.matrix(it)));
      const leafPath = (lf, M) => `<path class="${cls}" d="${dOf(geo.raw(lf).subpaths)}" transform="matrix(${M.map(v => +v.toFixed(6)).join(' ')})" vector-effect="non-scaling-stroke"/>`;
      if (it.kind !== 'group') return leafPath(it, W);
      let out = '', n = 0;
      const rec = (g, M) => { for (const ch of g.children || []) { if (n > 400 || ch.hidden) continue; const M2 = mul(M, geo.matrix(ch)); if (ch.kind === 'group') rec(ch, M2); else { out += leafPath(ch, M2); n++; } } };
      rec(it, W); return out;
    }
    function renderUI() {
      queueRulers(); drawnAt(ui);   // (the rulers mark the selection's extent: they follow every change of it, in the same frame; a pan slides the furniture from here)
      let h = '';
      const busy = S.g && S.g.live;
      if (S.hover && !busy && !isSelected(S.hover)) { const e = entry(S.hover); if (e && !e.it.hidden) h += outline(e.it, e.P, 'u-hover'); }
      const info = selInfo();
      // (the outlines of a selection of many, or of a group, are kept in a layer of their own and moved by the view: selOutlines)
      { const many = info && !(S.g && S.g.kind === 'marquee') ? selEntries() : []; selOutlines(many.length > 1 || (many.length === 1 && many[0].it.kind === 'group') ? many : []); }
      if (info && !(S.g && S.g.kind === 'marquee')) {
        const es = selEntries();
        const sc = info.corners.map(p => toStage(p[0], p[1]));
        const poly = sc.map(p => p[0].toFixed(1) + ',' + p[1].toFixed(1)).join(' ');
        h += `<polygon class="u-box--under" points="${poly}"/><polygon class="u-box${info.single ? '' : ' is-many'}" points="${poly}"/>`;
        if (!S.editing && S.tool === 'select' && !(S.g && S.g.kind === 'move' && S.g.live)) {
          const lerp = (a, b, t) => [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t];
          const at = (fx, fy) => lerp(lerp(sc[0], sc[1], fx), lerp(sc[3], sc[2], fx), fy);
          const sideW = Math.hypot(sc[1][0] - sc[0][0], sc[1][1] - sc[0][1]), sideH = Math.hypot(sc[3][0] - sc[0][0], sc[3][1] - sc[0][1]);
          const edges = sideW >= 28 && sideH >= 28;   // (a box too small for eight keeps its four corners, as Illustrator's does)
          const top = at(0.5, 0), mid = at(0.5, 0.5);
          let ux = top[0] - mid[0], uy = top[1] - mid[1]; const ul = Math.hypot(ux, uy) || 1; ux /= ul; uy /= ul;
          if (ul < 1) { ux = 0; uy = -1; }
          const rp = [top[0] + ux * 22, top[1] + uy * 22];
          // (28 Oct 2026, cursors that say the action: just outside a corner the part turns, as in Illustrator; each resize arrow points the way its handle pulls, turned with the part)
          for (const c of sc) { const vx = c[0] - mid[0], vy = c[1] - mid[1], L = Math.hypot(vx, vy) || 1; h += `<circle class="u-rz" data-rz="1" cx="${(c[0] + vx / L * 13).toFixed(1)}" cy="${(c[1] + vy / L * 13).toFixed(1)}" r="9"/>`; }
          // (a corner pulls on the diagonal whatever the box's proportions, an edge square to it; both turned and mirrored with the box as drawn)
          const ex = [sc[1][0] - sc[0][0], sc[1][1] - sc[0][1]], ey = [sc[3][0] - sc[0][0], sc[3][1] - sc[0][1]], le = Math.hypot(ex[0], ex[1]) || 1, lf = Math.hypot(ey[0], ey[1]) || 1;
          const curOf = (fx, fy) => { const dx = (fx - 0.5) * ex[0] / le + (fy - 0.5) * ey[0] / lf, dy = (fx - 0.5) * ex[1] / le + (fy - 0.5) * ey[1] / lf; return Math.hypot(dx, dy) < 1e-6 ? '' : RESIZE_CUR[((Math.round(Math.atan2(dy, dx) * 180 / Math.PI / 45) % 4) + 4) % 4]; };
          h += `<line class="u-stem" x1="${top[0].toFixed(1)}" y1="${top[1].toFixed(1)}" x2="${rp[0].toFixed(1)}" y2="${rp[1].toFixed(1)}"/>`;
          h += `<circle class="u-h" data-h="rot" cx="${rp[0].toFixed(1)}" cy="${rp[1].toFixed(1)}" r="5"/>`;
          for (const [name, fx, fy] of HANDLES) {
            if (!edges && name.length === 1) continue;
            const p = at(fx, fy);
            const cur = curOf(fx, fy);
            h += `<rect class="u-h" data-h="${name}"${cur ? ` data-cur="${cur}" style="cursor:${cur}"` : ''} x="${(p[0] - 4.5).toFixed(1)}" y="${(p[1] - 4.5).toFixed(1)}" width="9" height="9"/>`;
          }
        }
      }
      const g = S.g;
      if (g && g.kind === 'marquee' && g.live) {
        const a = toStage(g.x0, g.y0), b = toStage(g.x, g.y);
        h += `<rect class="u-marq" x="${Math.min(a[0], b[0]).toFixed(1)}" y="${Math.min(a[1], b[1]).toFixed(1)}" width="${Math.abs(b[0] - a[0]).toFixed(1)}" height="${Math.abs(b[1] - a[1]).toFixed(1)}"/>`;
      }
      if (g && g.kind === 'draw' && g.live && g.draft) h += `<path class="u-draft" d="${dOf(g.draft)}" transform="matrix(${V().join(' ')})" vector-effect="non-scaling-stroke"/>`;
      if (g && g.guides) h += g.guides;
      if (g && g.readout) h += g.readout;
      if (!g && S.flash) h += readoutSvg(selBox(), S.flash);
      if (S.xLive) h += (S.xLive.guides || '') + (S.xLive.box ? readoutSvg(S.xLive.box, S.xLive.text) : '');
      { const xt = xTool(S.tool); if (xt && typeof xt.overlay === 'function') { try { h += xt.overlay(ectx) || ''; } catch (er) { xErr(xt.id + '.overlay', er); } } }
      for (const fn of X.overlays) { try { h += fn(ectx) || ''; } catch (er) { xErr('overlays', er); } }
      ui.innerHTML = h;
    }

    /* ── the Layers panel: rows topmost first; rebuilt when the items change, the selection painted on by class ── */
    let layersFor = null, layersOpenKey = '';
    const rowName = it => (it.name != null && String(it.name).trim() ? String(it.name) : it.kind === 'text' ? (String(it.text || '').trim() || 'Text') : it.kind === 'group' ? 'Group' : ROLE_NAME[it.role] || 'Path');
    function renderLayers(force) {
      const its = items(), openKey = [...S.open].join('|');
      if (!force && layersFor === its && layersOpenKey === openKey) { paintLayerSel(); return; }
      layersFor = its; layersOpenKey = openKey;
      let h = '';
      const row = (it, depth) => {
        const isG = it.kind === 'group', opn = S.open.has(it.id);
        h += `<div class="ce-layer${it.hidden ? ' is-hidden' : ''}${it.locked ? ' is-locked' : ''}" data-id="${esc(it.id)}" role="option" aria-selected="false" tabindex="-1" style="--depth:${depth}">`
          + `<span class="ce-layer__grip" aria-hidden="true"><i></i><i></i><i></i></span>`
          + (isG ? `<button class="ce-layer__tw" type="button" data-lact="twist" aria-label="${opn ? 'Collapse' : 'Expand'}">${opn ? '▾' : '▸'}</button><span class="ce-layer__fold">${IC.folder}</span>`
            : `<i class="ce-sw ce-sw--${esc(it.role)}${it.kind === 'text' ? ' is-text' : ''}${it.kind === 'path' && it.role === 'art' && !paintFill(it) ? ' is-outline' : ''}" aria-hidden="true">${it.kind === 'text' ? 'T' : ''}</i>`)
          + `<span class="ce-layer__name" title="${esc(rowName(it))} · ${esc(ROLE_NAME[it.role] || '')}">${esc(rowName(it))}</span>`
          + (it.source === 'added' ? '<i class="ce-layer__new" title="Added here"></i>' : '')
          + `<button class="ce-layer__b${it.hidden ? '' : ' is-quiet'}" type="button" data-lact="eye" aria-label="${it.hidden ? 'Show' : 'Hide'}" title="${eyeSays(it)}">${it.hidden ? IC.eyeOff : IC.eyeOn}</button>`
          + `<button class="ce-layer__b${it.locked ? '' : ' is-quiet'}" type="button" data-lact="lock" aria-label="${it.locked ? 'Unlock' : 'Lock'}" title="${it.locked ? 'Unlock' : 'Lock'}">${it.locked ? IC.lockOn : IC.lockOff}</button>`
          + '</div>';
        if (isG && opn) for (let i = it.children.length - 1; i >= 0; i--) row(it.children[i], depth + 1);
      };
      // (AIDOCK: Illustrator's Layers rows, charm-nest-ce-ai-panels.js, when it is loaded: the same classes and data-lact buttons, the same gestures below)
      if (aiDock && typeof aiDock.rowsHtml === 'function') { try { h = aiDock.rowsHtml(its); } catch (er) { xErr('aiDock.rowsHtml', er); h = ''; for (let i = its.length - 1; i >= 0; i--) row(its[i], 0); } }
      else for (let i = its.length - 1; i >= 0; i--) row(its[i], 0);
      layersEl.innerHTML = h || '<div class="ce-layers__empty">Nothing on this side yet.<br>Pick the Text tool and click on the charm.</div>';
      for (const r of layersEl.querySelectorAll('.ce-layer')) { const e = entry(r.dataset.id), g = e && greyOf(e.it), sw = g && r.querySelector('.ce-sw'); if (sw) sw.style.background = g; }   // (a traced image's greys)
      for (const f of ['front', 'back']) { const c = $(`[data-count="${f}"]`); if (c) c.textContent = S.faces[f] ? String(S.faces[f].items.length) : '–'; }
      paintLayerSel();
    }
    function paintLayerSel(reveal) {
      let first = null;
      for (const r of layersEl.querySelectorAll('.ce-layer')) {
        const on = S.sel.includes(r.dataset.id);
        r.classList.toggle('is-sel', on); r.setAttribute('aria-selected', String(on));
        if (on && !first) first = r;
      }
      if (reveal && first && first.scrollIntoView) { try { first.scrollIntoView({ block: 'nearest' }); } catch (e) { /* old engines */ } }
      const n = S.sel.length, es = selEntries();
      $('[data-act="forward"]').disabled = !n; $('[data-act="backward"]').disabled = !n; $('[data-act="delete"]').disabled = !n;
      $('[data-act="group"]').disabled = n < 2; $('[data-act="ungroup"]').disabled = !es.some(e => ungroupable(e.it));
      if (aiDock && typeof aiDock.paint === 'function') { try { aiDock.paint(); } catch (er) { xErr('aiDock.paint', er); } }
    }

    /* ── the property bar ── */
    const fmtMm = v => (Math.abs(v) < 0.0005 ? '0.00' : v.toFixed(2));
    const fmtWt = v => (Math.abs(v) < 0.0005 ? '0.00' : (v > 0 ? '+' : '') + (Math.abs(v * 100 - Math.round(v * 100)) < 1e-6 ? v.toFixed(2) : trim(v, 3)));   // (+0.03 · 0.00 · -0.02)
    const fmtLw = pt => { const mm = pt * MM; return mm < 0.0005 ? '0' : trim(mm, 3); };                                                                         // (0.25 pt reads 0.088)
    const numIn = v => parseFloat(String(v == null ? '' : v).replace(',', '.').replace(/−/g, '-'));
    function sizeRead() {
      const info = selInfo(); if (!info) return null;
      const f = frame();
      // (Illustrator's reference point, the 9-dot locator on the Control bar: X and Y read that point of the box as drawn; the top-left unless another is picked)
      const rx = b => b[0] + S.ref[0] * (b[2] - b[0]), ry = b => b[1] + S.ref[1] * (b[3] - b[1]);
      if (info.single) {
        const it = info.e.it, b = geo.drawn(it, info.e.P), rb = info.rb;
        return { x: (rx(b) - zeroPt()[0]) * MM, y: (ry(b) - zeroPt()[1]) * MM, w: Math.abs(num(it.sx, 1)) * (rb[2] - rb[0]) * MM, h: Math.abs(num(it.sy, 1)) * (rb[3] - rb[1]) * MM, r: wrap180(num(it.rot, 0)) };
      }
      const b = info.b, leaves = selLeaves(), r0 = leaves.length ? wrap180(num(leaves[0].rot, 0)) : 0;
      return { x: (rx(b) - zeroPt()[0]) * MM, y: (ry(b) - zeroPt()[1]) * MM, w: (b[2] - b[0]) * MM, h: (b[3] - b[1]) * MM, r: leaves.every(l => Math.abs(wrap180(num(l.rot, 0)) - r0) < 1e-6) ? r0 : null };
    }
    function syncProps() {
      const s = sizeRead();
      for (const k of ['x', 'y', 'w', 'h', 'r']) {
        const el = field(k); if (doc.activeElement === el && !(S.g && S.g.live)) continue;
        el.disabled = !s;
        el.value = !s ? '' : k === 'r' ? (s.r == null ? '' : trim(s.r, 1)) : fmtMm(s[k]);
      }
      const leaves = selLeaves().filter(l => !l.locked);
      const texts = leaves.filter(l => l.kind === 'text');
      const creating = S.tool === 'text' || S.tool === 'rect' || S.tool === 'ellipse' || S.tool === 'line' || S.tool === 'polygon';
      const showText = texts.length > 0 || (S.tool === 'text' && !S.sel.length);
      $$('[data-when="text"]').forEach(el => { el.hidden = !showText; });
      if (showText) {
        const fk = texts.length ? texts[0].fontKey : S.textFont, same = texts.every(t => t.fontKey === fk);
        const fo = fonts.find(f => f.key === fk);
        $('[data-fontname]').textContent = same ? (fo ? fo.name : (fk == null ? 'Font' : String(fk))) : 'Mixed';
        $('[data-fontname]').style.fontFamily = same && fo && fo.family ? fo.family : '';   // (CETEXT: the font's name in the font itself, as the engraving card's drop-down shows it)
        $$('[data-font]').forEach(b => b.classList.toggle('is-on', same && b.dataset.font === String(fk)));
        const pt = field('pt');
        if (doc.activeElement !== pt) { const sz = texts.length ? num(texts[0].sizePt, 10) : S.textSize; pt.value = texts.every(t => Math.abs(num(t.sizePt, 10) - sz) < 1e-6) ? trim(sz, 2) : ''; }
        // (CETEXT, Paul 28 Oct 2026: the text style, the alignment and the letter case of what is selected (all of it, or "mixed": nothing lit); with nothing selected, of the next words)
        const st = texts.length ? null : S.textStyle, all = (k, v) => (st ? (st[k] || '') === v : texts.every(t => (t[k] || '') === v));
        const noBold = texts.length ? texts.every(t => { const f = fonts.find(x => x.key === t.fontKey); return !!(f && f.bold === false); }) : !!((fonts.find(x => x.key === S.textFont) || {}).bold === false);
        const lit = {};
        for (const b of $$('[data-tstyle]')) { const k = b.dataset.tstyle, on = st ? !!st[k] : texts.every(t => !!t[k]); lit[k] = on; b.classList.toggle('is-on', on && !(k === 'bold' && noBold)); b.setAttribute('aria-checked', String(on)); if (k === 'bold') { b.classList.toggle('is-off', noBold && !on); b.title = noBold ? 'Bold · this font has one weight, no heavier cut' : 'Bold · the font\'s heavier cut (⌘B) · small words (a capital under 2.2 mm) are always cut in it, as the engraving cuts them'; } }
        let al = null;
        for (const b of $$('[data-talign]')) { const v = b.dataset.talign, on = st ? (st.align || 'left') === v : texts.every(t => (t.align || 'left') === v); if (on) al = v; b.classList.toggle('is-on', on); b.setAttribute('aria-checked', String(on)); }
        const cs = ['', ...CASES].find(c => all('letterCase', c));
        $$('[data-case]').forEach(b => { const on = cs != null && b.dataset.case === cs; b.classList.toggle('is-on', on); b.setAttribute('aria-checked', String(on)); });
        // (the Style button says what is set: "Bold · Italic · CAPITALS", "Right", or "Style" for the font's own as typed, left or centred)
        const sum = [lit.bold && !noBold ? 'Bold' : '', lit.italic ? 'Italic' : '', al === 'right' ? 'Right' : al === 'center' ? 'Centred' : '', cs == null ? 'Mixed' : cs ? CASE_NAME[cs] : ''].filter(Boolean);
        $('[data-tsname]').textContent = cs == null ? 'Mixed' : CASE_NAME[cs];
        $('[data-drop="font"] .ce-drop__b').title = 'Font and style: ' + $('[data-fontname]').textContent + (sum.length ? ' · ' + sum.join(' · ') : '') + ' · the engraving fonts, Bold, Italic, the alignment, the letter case (capitals, lowercase, Title Case, small capitals) and other alphabets';
        $('[data-caseA]').textContent = cs == null ? 'Aa' : CASE_SIGN[cs];
      }
      const showRole = leaves.length > 0 || (creating && !S.sel.length);
      $('[data-when="role"]').hidden = !showRole;
      if (showRole) {
        const role = leaves.length ? (leaves.every(l => l.role === leaves[0].role) ? leaves[0].role : 'mixed') : (S.tool === 'text' ? S.textRole : S.shapeRole);
        $('[data-rolesw]').className = 'ce-sw ce-sw--' + role;
        $('[data-rolename]').innerHTML = role === 'mixed' ? 'Mixed' : `<span class="ce-long">${ROLE_NAME[role]}</span><span class="ce-short">${ROLE_SHORT[role]}</span>`;
        $$('[data-role]').forEach(b => b.classList.toggle('is-on', b.dataset.role === role));
      }
      // the thickness of what is selected, each where it means something: a filled text or hatched part has a WEIGHT (its strokes thicker or thinner than drawn), a line a WIDTH
      const newText = S.tool === 'text' && !S.sel.length, lineText = S.textRole === 'line' || S.textRole === 'cut';
      const weighs = leaves.filter(weighable);
      const showWt = canWeigh() && (weighs.length > 0 || (newText && !lineText));
      $('[data-when="weight"]').hidden = !showWt;
      if (showWt) {
        const wt = field('wt'), w = weighs.length ? weightOf(weighs[0]) : S.textWeight, same = weighs.every(l => Math.abs(weightOf(l) - w) < 1e-9);
        if (doc.activeElement !== wt) wt.value = same ? fmtWt(w) : '';
        wt.placeholder = same ? '' : 'Mixed';
        $('[data-act="wt0"]').classList.toggle('is-on', !same || Math.abs(w) > 1e-9);
      }
      const strokes = leaves.filter(paintStroke);
      const showW = strokes.length > 0 || ((S.tool === 'rect' || S.tool === 'ellipse' || S.tool === 'line' || S.tool === 'polygon') && !S.sel.length) || (newText && lineText);
      $('[data-when="stroke"]').hidden = !showW;
      if (showW) {
        const lf = field('lw'), lw = strokes.length ? lwOf(strokes[0]) : S.lw, same = strokes.every(l => Math.abs(lwOf(l) - lw) < 1e-9);
        if (doc.activeElement !== lf) lf.value = same ? fmtLw(lw) : '';
        lf.placeholder = same ? '' : 'Mixed';
      }
      $$('[data-face]').forEach(b => b.classList.toggle('is-on', b.dataset.face === S.face));
      $('[data-act="link"]').classList.toggle('is-on', S.link); $('[data-act="link"]').setAttribute('aria-pressed', String(S.link));
      $$('[data-opt]').forEach(b => { const on = !!S[b.dataset.opt]; b.classList.toggle('is-on', on); b.setAttribute('aria-checked', String(on)); });
      $('[data-act="dock"]').classList.toggle('is-on', S.dock);
      // (a phone has no height to spare for a bar describing nothing: it folds away, as the studio's size box does with nothing selected)
      $('.ce-props').classList.toggle('is-empty', !s && !showText && !showRole && !showW && !showWt);
      if (!(S.g && S.g.live)) xBar();
      aiSync(leaves, texts, showText);
      fitBar();
      if (aiDock && typeof aiDock.update === 'function') aiDock.update();   // (AIDOCK: the panels follow the tool and the bar's state too, at most once a frame)
    }
    /** The Illustrator workspace's read-outs (28 Oct 2026): the Control bar's selection kind, its Fill / Stroke swatches and font style, the Tools panel's Fill / Stroke, the
     *  reference point, the status bar's artboard and the document tabs. */
    function aiSync(leaves, texts, showText) {
      const es = selEntries(), n = es.length;
      const kind = !n ? (S.tool === 'text' ? 'Characters' : 'No Selection') : n > 1 ? (es.every(e => e.it.kind === 'text') ? 'Type' : es.every(e => e.it.kind === 'path') ? 'Paths' : 'Mixed Objects')
        : es[0].it.kind === 'text' ? (S.editing ? 'Characters' : 'Type') : es[0].it.kind === 'group' ? (es[0].it.clipOf ? 'Clip Group' : 'Group') : (es[0].it.subpaths || []).length > 1 ? 'Compound Path' : 'Path';
      const kEl = $('[data-selkind]'); if (kEl.textContent !== kind) kEl.textContent = kind;
      { const g = $('[data-ctl-group]'), u = $('[data-ctl-ungroup]'); if (g) g.disabled = n < 2; if (u) u.disabled = !es.some(e => ungroupable(e.it)); }   // (GROUPBTN; ISLANDS: a path of several pieces too)
      $$('[data-ai-when="text"]').forEach(el => { el.hidden = !showText; });
      // the paint the selection has (or the next shape or words will have): a fill engraves as a hatch, a stroke along the line; the swatch shows the role's colour or None
      const paint = list => {
        if (!list.length) { const r = S.tool === 'text' ? S.textRole : S.shapeRole, it = { kind: S.tool === 'text' ? 'text' : 'path', role: r, fill: r === 'hatch', stroke: r !== 'hatch' }; list = [it]; }
        const col = r => `var(--c-${ROLES.includes(r) ? r : 'art'})`;
        const fills = list.filter(paintFill), strokes = list.filter(paintStroke);
        return { fill: fills.length ? col(fills[0].role) : null, stroke: strokes.length ? col(strokes[0].role) : null };
      };
      const p = paint(leaves);
      for (const el of $$('[data-paintsw], [data-ctlsw]')) {
        const which = el.dataset.paintsw || el.dataset.ctlsw, c = p[which];
        el.classList.toggle('is-none', !c);
        if (which === 'fill') el.style.background = c || ''; else el.style.borderColor = c || '';
      }
      $$('[data-paintsw]').forEach(el => el.classList.toggle('is-front', el.dataset.paintsw === S.paintFocus));
      if (showText) {
        const st = texts.length ? null : S.textStyle, b = st ? !!st.bold : texts.length && texts.every(t => !!t.bold), i = st ? !!st.italic : texts.length && texts.every(t => !!t.italic);
        const mixed = !st && texts.some(t => !!t.bold !== b || !!t.italic !== i);
        const fs = mixed ? '' : b && i ? 'bolditalic' : b ? 'bold' : i ? 'italic' : 'regular';
        $('[data-fstylename]').textContent = mixed ? 'Mixed' : { regular: 'Regular', bold: 'Bold', italic: 'Italic', bolditalic: 'Bold Italic' }[fs];
        $$('[data-fstyle]').forEach(el => el.classList.toggle('is-on', el.dataset.fstyle === fs));
        const sz = texts.length ? num(texts[0].sizePt, 10) : S.textSize;
        $$('[data-tsize]').forEach(el => el.classList.toggle('is-on', Math.abs(+el.dataset.tsize - sz) < 1e-6));
      }
      $$('[data-refpt]').forEach(el => { const on = el.dataset.refpt === S.ref.join(','); el.classList.toggle('is-on', on); el.setAttribute('aria-checked', String(on)); });
      const fn = $('[data-ai-facename]'), fl = (S.face === 'back' ? '2 ' + fname('back') : '1 ' + fname('front')); if (fn.textContent !== fl) fn.textContent = fl;
      const has = ['front', 'back'].filter(f => S.faces[f]);
      for (const b of $$('[data-ai-face]')) { const a = b.dataset.aiFace; b.disabled = a === 'toggle' ? has.length < 2 : (a === 'first' || a === 'prev') ? S.face === has[0] : (a === 'next' || a === 'last') ? S.face === has[has.length - 1] : false; }
      $$('[data-face]').forEach(b => b.setAttribute('aria-selected', String(b.dataset.face === S.face)));
      win.classList.toggle('is-hide-tools', !!S.hide.tools); win.classList.toggle('is-hide-control', !!S.hide.control);
      if (AIS) AIS.sync();
    }
    /** ONE ROW ON A DESK (27 Oct 2026): when what the bar now shows would wrap it (a long font name, the weight beside the size), the role says itself in one word. Measured only
     *  when the bar's contents change, never on every frame of a drag. */
    let barSig = '';
    function fitBar() {
      const bar = $('.ce-props'), vw = doc.documentElement.clientWidth || root.innerWidth || 0;
      const sig = [...bar.children].map(e => (e.hidden ? 0 : 1)).join('') + '|' + $('[data-fontname]').textContent + '|' + $('[data-tsname]').textContent + '|' + $('[data-rolename]').textContent + '|' + vw + '|' + (S.dock ? 1 : 0);
      if (sig === barSig) return; barSig = sig;
      bar.classList.remove('is-tight', 'is-tighter');
      if (vw <= 640) return;   // (a phone's bar wraps by design)
      // (Illustrator workspace: the Control bar is one row that does not wrap; what would run past its end makes it shed its labels, then the reference point and the kind)
      if (bar.scrollWidth > bar.clientWidth + 1) { bar.classList.add('is-tight'); if (bar.scrollWidth > bar.clientWidth + 1) bar.classList.add('is-tighter'); }
    }
    function syncHist() { $('[data-act="undo"]').disabled = !S.hist.canUndo; $('[data-act="redo"]').disabled = !S.hist.canRedo; }
    function setTool(t) {
      if (!['select', 'marquee', 'text', 'rect', 'ellipse', 'line', 'hand', 'polygon', 'zoom'].includes(t) && !xTool(t)) return;
      if (S.editing) closeEditor();
      const was = S.tool; xCommit();
      if (S.autoSel && t !== 'select' && t !== 'hand' && t !== 'zoom' && S.sel.length && S.sel.join() === S.autoSel.join()) setSel([]);
      S.autoSel = null;   // (CETEXT: the words selected as the editor opened only show their controls: a tool that makes something new starts with nothing selected, as it did)
      S.tool = t;
      if (t === 'rect' || t === 'ellipse' || t === 'line' || t === 'polygon') S.shape = t;
      // (the Rectangle's flyout shows the shape last picked, as Illustrator's does; the Line Segment has a button of its own)
      if (t === 'rect' || t === 'ellipse' || t === 'polygon') { const b = $('[data-shapes]'); b.dataset.tool = t; b.dataset.tip = t; b.innerHTML = AIC[t]; }
      xFlyButton(t);
      $$('.ce-tool').forEach(b => b.classList.toggle('is-on', b.dataset.tool === t || (b.hasAttribute('data-shapes') && (t === 'rect' || t === 'ellipse' || t === 'polygon'))));
      stage.dataset.tool = t;
      xArm(was, t);
      $('[data-hint]').textContent = HINTS[t] || (xTool(t) ? String(xTool(t).hint || xTool(t).title || '') : '');
      { const A = aiShell(), nm = (A && A.tools[t] ? A.tools[t].name.replace(/ Tool$/, '') : TOOL_NAME[t] || (xTool(t) ? String(xTool(t).title || t) : t)); $('[data-ai-toolname]').textContent = nm; }
      S.hover = null; renderUI(); syncProps();
    }
    function refresh(opts2) {
      ixFor = null; render(); renderUI(); renderLayers(); syncProps(); syncHist();
      if (opts2 && opts2.reveal) paintLayerSel(true);
      xChanged();
    }

    /* ── edits ── */
    /** One step of history and a new tree. */
    function commit(next, sel) {
      if (next === items()) { if (sel) setSel(sel); return; }
      pushUndo(); setItems(next); ixFor = null; if (sel) { const ixm = ix(); S.sel = topmost(sel.filter(id => pickable(ixm, id)), ixm); } refresh({ reveal: !!sel });
    }
    function restore(s) {
      if (S.editing) closeEditor(true);
      putBack(s);
      if (s.face !== S.face) { S.face = s.face; applyFaceView(); }
      ixFor = null; S.sel = (s.sel || []).filter(id => ix().has(id));
      refresh({ reveal: true });
    }
    function undo() {
      if (S.editing) closeEditor();
      xCommit();
      const top = S.hist.peekBack(); if (!top) return;
      restore(S.hist.undo(snapshot(top.face)));
    }
    function redo() {
      if (S.editing) closeEditor();
      xCommit();
      const top = S.hist.peekFwd(); if (!top) return;
      restore(S.hist.redo(snapshot(top.face)));
    }
    /** The selection moved by dx, dy pt as one undo step; arrows held or tapped in a run are ONE step (a 2 mm nudge is forty taps, and forty steps would push
     *  everything else out of the history). */
    function nudge(dx, dy) {
      const ids = S.sel.filter(id => { const e = entry(id); return e && !e.it.locked; }); if (!ids.length) return;
      const now = Date.now(), run = S.nudgeAt && now - S.nudgeAt < 1200 && S.nudgeSel === ids.join('|');
      if (!run) pushUndo();
      let next = normaliseAncestors(items(), ids, geo);
      const ixm = indexTree(next, geo), M = tr(dx, dy);
      next = replaceIn(next, new Map(ids.map(id => [id, pushDown(ixm.get(id).it, M, geo)])));
      setItems(next); S.nudgeAt = now; S.nudgeSel = ids.join('|');
      refresh();
      flashNudge(run, dx, dy);
    }
    /** THE NUDGE SHOWN (28 Oct 2026): where the selection now is and how far this run of arrow taps has moved it, beside it for a moment. */
    let flashT = 0;
    function flashNudge(run, dx, dy) {
      S.nudgeD = run && S.nudgeD ? [S.nudgeD[0] + dx, S.nudgeD[1] + dy] : [dx, dy];
      const r = sizeRead(); if (!r) return;
      const d = S.nudgeD.map(v => (v < -1e-9 ? '−' : '+') + fmtMm(Math.abs(v) * MM));
      S.flash = `X ${fmtMm(r.x)}  Y ${fmtMm(r.y)} mm · ${d[0]}, ${d[1]}`;
      clearTimeout(flashT); flashT = setTimeout(() => { S.flash = null; if (!S.g) renderUI(); }, 1200);
      renderUI();
    }
    function transformSel(M, opts2) {
      const ids = S.sel.slice(); if (!ids.length) return;
      let next = normaliseAncestors(items(), ids, geo);
      const ixm = indexTree(next, geo);
      next = replaceIn(next, new Map(ids.map(id => { let n = pushDown(ixm.get(id).it, M, geo); if (opts2 && opts2.fold) n = foldAll(n); return [id, n]; })));
      commit(next);
    }
    const foldAll = it => (it.kind === 'group' ? (() => { const ch = it.children.map(foldAll); return ch.every((c, i) => c === it.children[i]) ? it : Object.assign({}, it, { children: ch }); })() : foldTextScale(it, geo));
    /** The leaves under the selection (or the selection's leaves themselves) patched by fn, as one step. */
    function patchLeaves(fn) {
      const map = new Map();
      for (const e of selEntries()) {
        const rec = it => {
          if (it.kind === 'group') { const ch = it.children.map(rec); return ch.every((c, i) => c === it.children[i]) ? it : Object.assign({}, it, { children: ch }); }
          if (it.locked) return it;
          return fn(it) || it;
        };
        const n = rec(e.it); if (n !== e.it) map.set(e.it.id, n);
      }
      if (map.size) commit(replaceIn(items(), map));
    }
    function setRole(role) {
      if (!ROLES.includes(role)) return;
      if (!S.sel.length) { if (S.tool === 'text') S.textRole = role; else S.shapeRole = role; syncProps(); return; }
      patchLeaves(it => {
        const n = Object.assign({}, it, { role });
        if (it.kind === 'path') { if (role === 'hatch') { n.fill = true; n.stroke = false; } else if (role === 'line' || role === 'cut') { n.stroke = true; n.fill = false; } }
        return n;
      });
      if (S.tool === 'text') S.textRole = role;
    }
    /** The leaves under the selection patched by fn, from where a RUN began: arrow taps on a field held or tapped in a run are ONE step of history (as the nudges are), and each tap is
     *  made from the drawing as it was when the run began, so a path's weight is grown once by the run's whole amount, never tap upon tap. */
    function patchRun(key, run, fn) {
      const now = Date.now(), r = S.run, tag = key + '|' + S.face + '|' + S.sel.join('|');
      const live = !!(run && r && r.tag === tag && r.items === items() && now - r.at < 1500);
      const from = live ? r.base : items(), ixm = indexTree(from, geo), map = new Map();
      const rec = it => {
        if (it.kind === 'group') { const ch = (it.children || []).map(rec); return ch.every((c, i) => c === it.children[i]) ? it : Object.assign({}, it, { children: ch }); }
        if (it.locked) return it;
        return fn(it) || it;
      };
      for (const id of S.sel) { const e = ixm.get(id); if (!e) continue; const n = rec(e.it); if (n !== e.it) map.set(id, n); }
      const next = map.size ? replaceIn(from, map) : from;
      if (next === items()) { syncProps(); return; }
      if (!live) pushUndo();
      setItems(next); ixFor = null;
      S.run = run ? { tag, base: from, items: next, at: now } : null;
      refresh();
    }
    /** WEIGHT (27 Oct 2026): the selection's filled words and hatched parts this much thicker (+) or thinner (−) than drawn, mm; with nothing selected, the weight of the next words. */
    function setWeightMm(w, run) {
      if (!fin(w)) { syncProps(); return; }
      w = clamp(Math.round(w * 1000) / 1000, WT_MIN_MM, WT_MAX_MM);
      if (!S.sel.length) { S.textWeight = w; syncProps(); return; }
      patchRun('wt', run, it => (weighable(it) ? weighItem(it, w, geo) : null));
    }
    /** LINE WIDTH (27 Oct 2026): every line of the selection (a text engraved as a line too) this wide on the charm, mm; with nothing selected, the width of the next line drawn. */
    function setStrokeMm(mm, run) {
      if (!fin(mm)) { syncProps(); return; }
      const lw = r9(clamp(Math.round(mm * 1000) / 1000, LW_MIN_MM, LW_MAX_MM) * PT);
      if (!S.sel.length) { S.lw = lw; syncProps(); return; }
      patchRun('lw', run, it => (paintStroke(it) && Math.abs(lwOf(it) - lw) > 1e-9 ? Object.assign({}, it, { lwPt: lw }) : null));
    }
    /** Each line back to the width it came into the editor with (a line that came with none, or a new one: the laser's own). */
    function resetStroke() {
      if (!S.sel.length) { S.lw = LW_LASER_PT; syncProps(); return; }
      const was = indexTree(face().base, geo);
      patchRun('lw0', false, it => {
        if (!paintStroke(it)) return null;
        const b = was.get(it.id), lw = b && b.it.lwPt != null ? b.it.lwPt : undefined;
        if (lw === it.lwPt) return null;
        const n = Object.assign({}, it); if (lw === undefined) delete n.lwPt; else n.lwPt = lw;
        return n;
      });
    }
    function setFont(key) {
      S.textFont = key;
      if (!S.sel.length) { syncProps(); return; }
      patchLeaves(it => (it.kind === 'text' ? retext(it, { fontKey: key }, geo) : null));
    }
    function setTextSize(pt) {
      if (!(pt > 0)) return;
      pt = clamp(pt, 0.5, 400); S.textSize = pt;
      if (!S.sel.length) { syncProps(); return; }
      patchLeaves(it => (it.kind === 'text' ? retext(it, { sizePt: pt }, geo) : null));
    }
    /** TEXT STYLE (CETEXT, Paul 28 Oct 2026: "a way to change the text style and font style and alphabet style inside the charm editor"): the selection's words in bold, italic, a letter
     *  case or an alignment, each one step of the undo, drawn again at once where they stood (retext keeps their middle); with nothing selected, the style of the next words. A style
     *  put back to plain leaves no field behind, so a text set and unset is no change. */
    function setTextStyle(patch) {
      const keys = Object.keys(patch);
      S.textStyle = Object.assign({}, S.textStyle, patch);
      for (const k of keys) if (!S.textStyle[k]) delete S.textStyle[k];
      if (!S.sel.length) { syncProps(); return; }
      const val = (it, k) => (k === 'align' ? it.align || 'left' : it[k] || '');
      patchLeaves(it => {
        if (it.kind !== 'text' || keys.every(k => val(it, k) === (k === 'align' ? patch[k] || 'left' : patch[k] || ''))) return null;
        const n = retext(it, patch, geo);
        for (const k of keys) if (k !== 'align' && !patch[k]) delete n[k];
        return n;
      });
    }
    /** Bold or italic on for the selection's words, or off when every one of them has it already (⌘B, ⌘I, the B and I buttons). Bold is a family's heavier cut: a font with one weight has none. */
    function toggleTextStyle(k) {
      const texts = selLeaves().filter(l => l.kind === 'text' && !l.locked);
      const on = texts.length ? !texts.every(t => !!t[k]) : !S.textStyle[k];
      setTextStyle({ [k]: on || undefined });
    }
    function deleteSel() {
      const ids = S.sel.filter(id => { const e = entry(id); return e && !e.it.locked; }); if (!ids.length) return;
      commit(removeIds(items(), ids), []);
    }
    function selectAll() {
      setSel(items().filter(it => !it.hidden && !it.locked).map(it => it.id));
      if (S.tool !== 'select') setTool('select');
    }
    function copySel() {
      if (!S.sel.length) return false; S.clip = copyItems(items(), S.sel, geo); S.pasteN = 0;
      S.clipAt = Date.now(); S.clipFrom = S.ws; S.clipFrame = Object.assign({}, frame());   // (KEEPCOPY)
      clipKeep({ items: S.clip, at: S.clipAt, ws: S.ws, frame: S.clipFrame, mark: S.clipMark || '' });
      return true;
    }
    /** KEEPCOPY: the newest copy of any workspace (this one's, one closed before it, another tab's) is the one ⌘V pastes. A copy made on ANOTHER charm is taken onto this one
     *  as it comes: moved by its frame's middle to this frame's middle, so it lands in the same place on this charm; from then on it pastes as a copy made here (the first ⌘V
     *  where it was, the next ones stepping on; ⇧⌘V and ⌘B in place). */
    function clipSync() {
      const c = clipLatest(); if (!c || !(+c.at > +S.clipAt)) return;
      const a = c.frame, b = frame(), other = c.ws !== S.ws && a && b, dx = other ? (b.x0 + b.wPt / 2) - (a.x0 + a.wPt / 2) : 0, dy = other ? (b.y0 + b.hPt / 2) - (a.y0 + a.hPt / 2) : 0;
      S.clip = dx || dy ? pasteItems(c.items, dx, dy, geo) : c.items; S.clipAt = +c.at; S.clipFrom = S.ws; S.clipFrame = Object.assign({}, b || {}); S.clipMark = c.mark || S.clipMark;
      S.pasteN = c.ws !== S.ws ? -1 : 0;   // (from another charm: the first ⌘V puts it in the same place)
    }
    function cutSel() { if (copySel()) deleteSel(); }
    function paste(inPlace) {
      clipSync();   // (KEEPCOPY)
      if (!S.clip || !S.clip.length) return;
      if (!inPlace) S.pasteN++;
      const d = inPlace ? 0 : PASTE_MM * PT * Math.max(0, S.pasteN);
      const add = pasteItems(S.clip, d, d, geo);
      commit(items().concat(add), add.map(a => a.id));
    }
    function duplicate() {
      const ids = S.sel.slice(); if (!ids.length) return;
      let next = normaliseAncestors(items(), ids, geo); const made = [];
      const d = PASTE_MM * PT;
      for (const id of topmost(ids, indexTree(next, geo))) {
        const cur = indexTree(next, geo), e = cur.get(id); if (!e) continue;
        const copy = pasteItems([e.it], d, d, geo)[0];
        const pid = e.parent ? e.parent.id : null;
        const list = (pid == null ? next : cur.get(pid).it.children).slice();
        list.splice(list.findIndex(x => x.id === id) + 1, 0, copy); next = setListIn(next, pid, list); made.push(copy.id);
      }
      commit(next, made);
    }
    const setListIn = (its, pid, list) => (pid == null ? list : replaceIn(its, new Map([[pid, Object.assign({}, indexTree(its, geo).get(pid).it, { children: list })]])));
    /** Alt-drag (28 Oct 2026): the selection copied where it is, each copy just above its original, and the copies selected (no step of its own: the drag's is it). */
    function copiesInPlace() {
      const ids = S.sel.filter(id => { const e = entry(id); return e && !e.it.locked; }); if (!ids.length) return;
      let next = normaliseAncestors(items(), ids, geo); const made = [];
      for (const id of topmost(ids, indexTree(next, geo))) {
        const cur = indexTree(next, geo), e = cur.get(id); if (!e) continue;
        const copy = pasteItems([e.it], 0, 0, geo)[0], pid = e.parent ? e.parent.id : null;
        const list = (pid == null ? next : cur.get(pid).it.children).slice();
        list.splice(list.findIndex(x => x.id === id) + 1, 0, copy); next = setListIn(next, pid, list); made.push(copy.id);
      }
      setItems(next); ixFor = null; S.sel = made;
    }
    function arrangeSel(how) { if (S.sel.length) commit(arrange(items(), S.sel, how, geo)); }
    function groupSel() {
      if (S.sel.length < 2) return;
      const r = groupItems(items(), S.sel, geo);
      if (r.id) { S.open.add(r.id); commit(r.items, [r.id]); }
    }
    function ungroupSel() {
      let next = items(); const sel = [];
      let split = 0;
      // (UNGROUPALL: each selected part taken apart all the way down: a group's children, and theirs, and every path of several pieces among them; a locked part stays as it is, as Illustrator leaves it)
      { const r = ungroupAll(next, selEntries().map(e => e.it.id), geo); next = r.items; sel.push(...r.ids); split = r.split; }
      if (next !== items()) commit(next, sel);
      else if (selEntries().some(e => e.it.kind === 'path' && (e.it.subpaths || []).length > 1)) { try { say('This shape is one piece: nothing to ungroup'); } catch (_) { /* the button says it */ } }
    }
    function toggleFlag(id, flag) {
      const e = entry(id); if (!e) return;
      const v = !e.it[flag];
      const set = it => { const n = Object.assign({}, it, { [flag]: v }); if (flag === 'locked') { delete n._autoLock; delete n._lockedIn; } return n; };
      commit(replaceIn(items(), new Map([[id, set(e.it)]])));
      if (v && (flag === 'hidden' || flag === 'locked')) setSel(S.sel.filter(s => s !== id && !(entry(s) && entry(s).anc.includes(id))));
    }
    function setAll(flag, v) {
      const rec = list => {
        let changed = false;
        const out = list.map(it => {
          let n = it;
          if (!!it[flag] !== v) { n = Object.assign({}, it, { [flag]: v }); if (flag === 'locked') { delete n._autoLock; delete n._lockedIn; } }
          if (it.kind === 'group') { const ch = rec(it.children || []); if (ch !== it.children) n = Object.assign({}, n, { children: ch }); }
          if (n !== it) changed = true;
          return n;
        });
        return changed ? out : list;
      };
      commit(rec(items()));
    }
    function rename(id, name) {
      const e = entry(id); if (!e) return;
      const v = String(name || '').trim(); if (v === String(e.it.name || '')) return;
      commit(replaceIn(items(), new Map([[id, Object.assign({}, e.it, { name: v || undefined })]])));
    }
    /** Typed into the bar: X / Y move the selection's box there, W / H size it (the link keeps the proportions), the angle turns it. */
    function commitField(k, raw, anchor) {
      const v = parseFloat(String(raw).replace(',', '.'));
      const s = sizeRead(); if (!s || !fin(v)) { syncProps(); return; }
      const info = selInfo(), b = info.single ? geo.drawn(info.e.it, info.e.P) : info.b;
      // (AIDOCK: anchor [fx, fy], the Transform panel's reference point as fractions of the drawn box: a size keeps that point where it is and a turn is about it, as in
      //  Illustrator; none: the top-left for a size and the middle for a turn, as before)
      const an = Array.isArray(anchor) && anchor.length === 2 && anchor.every(fin) ? anchor : null, fx = an ? an[0] : S.ref[0], fy = an ? an[1] : S.ref[1];   // (one reference point: the Control bar's locator and the Transform panel's are the same, S.ref)
      const at = (bb, f, i) => bb[i] + f * (bb[i + 2] - bb[i]);
      if (k === 'x' || k === 'y') {
        const d = (v - s[k]) * PT; if (Math.abs(d) < 1e-9) return syncProps();
        return transformSel(k === 'x' ? tr(d, 0) : tr(0, d));
      }
      if (k === 'r') {
        const delta = s.r == null ? v : v - s.r; if (Math.abs(delta) < 1e-9) return syncProps();
        const c = an ? [at(b, fx, 0), at(b, fy, 1)] : info.single ? ap(info.W, ...centreOf(info.rb)) : centreOf(info.b);
        return transformSel(about(rotM(delta), c[0], c[1]), { fold: true });
      }
      if ((k === 'w' || k === 'h') && v > 0) {
        const cur = s[k]; if (!(cur > 1e-9) || Math.abs(v - cur) < 1e-9) return syncProps();
        const f = v / cur, kx = k === 'w' ? f : (S.link ? f : 1), ky = k === 'h' ? f : (S.link ? f : 1);
        if (info.single) {
          // in the item's own axes (W and H are its own width and height, whatever its turn); the drawn box's top-left stays where it was
          const id = info.e.it.id, next = normaliseAncestors(items(), [id], geo), en = indexTree(next, geo).get(id);
          const W = mul(en.P, geo.matrix(en.it)), rb = geo.box(en.it);
          let n = pushDown(en.it, mul(W, mul(about(scM(kx, ky), rb[0], rb[1]), inv(W) || I)), geo);
          n = foldTextScale(n, geo);
          const nb = geo.drawn(n, en.P); if (nb) n = pushDown(n, tr(at(b, fx, 0) - at(nb, fx, 0), at(b, fy, 1) - at(nb, fy, 1)), geo);
          return commit(replaceIn(next, new Map([[id, n]])));
        }
        return transformSel(about(scM(kx, ky), at(b, fx, 0), at(b, fy, 1)), { fold: true });
      }
      syncProps();
    }

    /* ── the text editor: one textarea, written to the model on every keystroke (J 13030-13101); placed under the words so the outlines stay in sight ── */
    function openEditor(id, isNew, before) {
      if (S.editing) closeEditor();
      const e = entry(id); if (!e || e.it.kind !== 'text') return;
      const ta = doc.createElement('textarea');
      ta.className = 'ce-editor'; ta.rows = 1; ta.value = e.it.text || ''; ta.spellcheck = false; ta.maxLength = 400;
      ta.placeholder = 'Type the words…'; ta.setAttribute('aria-label', 'Words');
      stage.appendChild(ta);
      S.editing = { id, ta, isNew: !!isNew, before: before || snapshot(), text0: e.it.text || '' };
      const grow = () => { ta.style.height = 'auto'; ta.style.height = Math.min(160, ta.scrollHeight + 2) + 'px'; };
      ta.addEventListener('input', () => { setText(id, ta.value); grow(); placeEditor(); });
      grow(); placeEditor(); renderUI();
      requestAnimationFrame(() => { try { ta.focus(); if (!isNew) ta.select(); } catch (er) { /* gone already */ } });
    }
    function setText(id, text) {
      const e = entry(id); if (!e) return;
      const auto = e.it._autoName || e.it.name == null || e.it.name === e.it.text;
      const n = retext(e.it, { text }, geo);
      if (auto) { n.name = text.split('\n')[0].slice(0, 40) || 'Text'; n._autoName = true; }
      setItems(replaceIn(items(), new Map([[id, n]])));
      ixFor = null; render(); renderUI(); syncProps();
      const row = layersEl.querySelector(`.ce-layer[data-id="${cssEsc(id)}"] .ce-layer__name`); if (row) row.textContent = rowName(n);
    }
    function placeEditor() {
      const ed = S.editing; if (!ed) return;
      const e = entry(ed.id); if (!e) return;
      const b = geo.drawn(e.it, e.P), s = sb(), ta = ed.ta;
      const w = ta.offsetWidth || 220, h = ta.offsetHeight || 34;
      let left, top;
      if (b) { const p0 = toStage(b[0], b[1]), p1 = toStage(b[2], b[3]); left = p0[0]; top = p1[1] + 10; if (top + h > s.h - 6) top = p0[1] - 10 - h; }
      else { const m = mul(e.P, geo.matrix(e.it)), p = toStage(...ap(m, 0, 0)); left = p[0]; top = p[1] + 10; }
      ta.style.left = clamp(left, 6, Math.max(6, s.w - w - 6)) + 'px'; ta.style.top = clamp(top, 6, Math.max(6, s.h - h - 6)) + 'px';
    }
    function closeEditor(silent) {
      const ed = S.editing; if (!ed) return;
      S.editing = null;
      if (ed.ta.parentNode) ed.ta.parentNode.removeChild(ed.ta);
      const e = entry(ed.id);
      if (e && !String(e.it.text || '').trim()) {
        // an empty text is not a text: a new one leaves no trace, an old one emptied is a deletion
        if (ed.isNew) { setItems(ed.before.face === S.face ? ed.before.items : removeIds(items(), [ed.id])); S.sel = S.sel.filter(id => id !== ed.id); }
        else { S.hist.push(ed.before); setItems(removeIds(items(), [ed.id])); S.sel = S.sel.filter(id => id !== ed.id); }
      } else if (e && !silent && (ed.isNew || e.it.text !== ed.text0)) S.hist.push(ed.before);
      ixFor = null; refresh();
      try { win.focus({ preventScroll: true }); } catch (er) { /* focus is a courtesy */ }
    }
    function createText(x, y) {
      const before = snapshot();
      const it = { id: newId(), kind: 'text', role: S.textRole, source: 'added', name: 'Text', _autoName: true, hidden: false, locked: false, text: '', fontKey: S.textFont, sizePt: S.textSize, align: 'left', tx: r9(x), ty: r9(y), sx: 1, sy: 1, rot: 0 };
      if (S.textWeight && canWeigh()) it.weightMm = S.textWeight;
      Object.assign(it, S.textStyle);   // (CETEXT: the bold / italic / case / alignment armed on the bar with nothing selected)
      if ((S.textRole === 'line' || S.textRole === 'cut') && Math.abs(S.lw - LW_LASER_PT) > 1e-9) it.lwPt = S.lw;
      setItems(items().concat(it)); S.sel = [it.id]; ixFor = null;
      refresh();
      openEditor(it.id, true, before);
    }
    /** (CE TEXT, 28 Oct 2026: Paul, "Users also need to be able to add any emoji and any language that we already support as part of the back engraving") a font the words need came
     *  after they were typed (a script font, the emoji outlines, charm-nest-ce-text.js loads them on demand): every text on both faces is drawn again from its words, its anchor where
     *  it was on the charm, as retext keeps it. Not a step of history: the person changed nothing. */
    function refreshText() {
      const was = new Map();
      for (const f of Object.values(S.faces)) walk(f.items, it => { if (it.kind === 'text') was.set(it.id, geo.matrix(it)); });
      geo.forget();
      if (!was.size) return 0;
      for (const f of Object.values(S.faces)) {
        const map = new Map();
        walk(f.items, it => {
          const m0 = was.get(it.id); if (!m0 || it.kind !== 'text') return;
          const m1 = geo.matrix(it), dx = m0[4] - m1[4], dy = m0[5] - m1[5];
          if (Math.abs(dx) > 1e-9 || Math.abs(dy) > 1e-9) map.set(it.id, Object.assign({}, it, { tx: r9(num(it.tx, 0) + dx), ty: r9(num(it.ty, 0) + dy) }));
        });
        if (map.size) f.items = replaceIn(f.items, map);
      }
      for (const id of was.keys()) { const el = els.get(id); if (el) el.__it = null; }   // (the same item, new outlines: its path is drawn again)
      ixFor = null; refresh(); placeEditor();
      return was.size;
    }

    /* ── smart guides (the studio's align engine, J 16670-16957: the charm's edges and middle and the nearest sixty other things, agreement within 7 screen px, Alt
       pauses it, every agreeing line drawn and not only the winner) ── */
    function alignTargets(bb0, all) {
      const f = frame(), out = { x: [], y: [], boxes: [] };
      out.x.push({ v: f.x0, kind: 'frame' }, { v: f.x0 + f.wPt / 2, kind: 'mid' }, { v: f.x0 + f.wPt, kind: 'frame' });
      out.y.push({ v: f.y0, kind: 'frame' }, { v: f.y0 + f.hPt / 2, kind: 'mid' }, { v: f.y0 + f.hPt, kind: 'frame' });
      const ixm = ix(), skip = new Set();
      if (!all) for (const id of S.sel) { const e = ixm.get(id); if (!e) continue; skip.add(id); e.anc.forEach(a => skip.add(a)); walk([e.it], it => skip.add(it.id)); }
      // THE CHARM'S OUTLINE (28 Oct 2026): its biggest cut line, edges and middle, as the frame's own (the frame is the view; the outline is the piece)
      { let ob = null, oa = 0; for (const it of items()) { if (it.role !== 'cut' || it.hidden || skip.has(it.id)) continue; const b = geo.drawn(it, I); const a = b ? (b[2] - b[0]) * (b[3] - b[1]) : 0; if (a > oa) { oa = a; ob = b; } }
        const off = (v, list) => list.every(t => Math.abs(t.v - v) > 1e-6);
        if (ob) { for (const [v, k] of [[ob[0], 'frame'], [(ob[0] + ob[2]) / 2, 'mid'], [ob[2], 'frame']]) if (off(v, out.x)) out.x.push({ v, kind: k }); for (const [v, k] of [[ob[1], 'frame'], [(ob[1] + ob[3]) / 2, 'mid'], [ob[3], 'frame']]) if (off(v, out.y)) out.y.push({ v, kind: k }); } }
      const cand = [], c0 = centreOf(bb0);
      const consider = (it, P) => { if (it.hidden || skip.has(it.id)) return; const b = geo.drawn(it, P); if (!b) return; const c = centreOf(b); cand.push({ b, d: Math.abs(c[0] - c0[0]) + Math.abs(c[1] - c0[1]) }); };
      for (const it of items()) consider(it, I);
      for (const id of S.sel) { const e = ixm.get(id); if (e && e.parent) for (const sib of e.parent.children) consider(sib, e.P); }
      cand.sort((a, b) => a.d - b.d);
      for (const { b } of cand.slice(0, 60)) {
        out.boxes.push(b);
        out.x.push({ v: b[0], kind: 'edge', b }, { v: (b[0] + b[2]) / 2, kind: 'edge', b }, { v: b[2], kind: 'edge', b });
        out.y.push({ v: b[1], kind: 'edge', b }, { v: (b[1] + b[3]) / 2, kind: 'edge', b }, { v: b[3], kind: 'edge', b });
      }
      return out;
    }
    function gridStepPt() { return (S.k * PT * 0.1 >= 6 ? 0.1 : 1) * PT; }
    function solve(bb, T, tol, allowX, allowY) {
      const res = { dx: 0, dy: 0, gx: [], gy: [] };
      const axis = (lo, hi, list, allowed, gridOrigin) => {
        const mine = [{ v: lo, at: 'lo' }, { v: (lo + hi) / 2, at: 'mid' }, { v: hi, at: 'hi' }].filter(m => !allowed || allowed.includes(m.at));
        const pool = list.slice();
        if (S.snapGrid) { const st = gridStepPt(); for (const m of mine) pool.push({ v: gridOrigin + Math.round((m.v - gridOrigin) / st) * st, kind: 'grid' }); }
        let best = null;
        for (const m of mine) for (const t of pool) {
          const ad = Math.abs(t.v - m.v); if (ad > tol) continue;
          const centre = t.kind === 'mid' || m.at === 'mid';
          if (!best || ad < best.ad - 1e-9 || (Math.abs(ad - best.ad) < tol * 0.06 && centre && !best.centre)) best = { ad, centre, d: t.v - m.v };
        }
        if (!best) return null;
        const hits = []; for (const m of mine) for (const t of pool) if (Math.abs((t.v - m.v) - best.d) < 1e-6) hits.push(t);
        return { d: best.d, hits };
      };
      const f = frame();
      const bx = axis(bb[0], bb[2], (S.smart ? T.x : []).concat(guideSnaps('x')), allowX, f.x0), by = axis(bb[1], bb[3], (S.smart ? T.y : []).concat(guideSnaps('y')), allowY, f.y0);
      if (bx) { res.dx = bx.d; res.gx = bx.hits; } if (by) { res.dy = by.d; res.gy = by.hits; }
      return res;
    }
    /* ── LIVE FEEDBACK (28 Oct 2026; Paul: "I'm not seeing a real time read out of the size in the work area of the actually selected object and in the X and Y in the menu
       ... especially all the feedback"): the five fields follow every frame of a draw, drag, resize and turn; the gap to the part a guide agrees with is measured on it,
       and a part dropped between two others in a row snaps to even spacing with both gaps shown (the studio's mkAlignSpacing, J 16773) ── */
    let fieldEls = null;
    function liveFields(r, atRef) {
      if (!fieldEls) fieldEls = ['x', 'y', 'w', 'h', 'r'].map(k => [k, field(k)]);
      if (r && !atRef && (S.ref[0] || S.ref[1])) r = Object.assign({}, r, { x: r.x + S.ref[0] * r.w, y: r.y + S.ref[1] * r.h });   // (the reference point: a box's top-left moved to it; sizeRead()'s values are at it already)
      for (const [k, el] of fieldEls) { el.disabled = !r; el.value = !r ? '' : k === 'r' ? (r.r == null ? '' : trim(r.r, 1)) : fmtMm(r[k]); }
      if (aiDock && typeof aiDock.live === 'function') aiDock.live(r);   // (AIDOCK: the Properties and Transform panels' X / Y / W / H follow every frame too)
    }
    const badgeSvg = (sx, sy, text, cls) => { const w = text.length * 5.6 + 10; return `<g class="u-bdg ${cls}"><rect x="${(sx - w / 2).toFixed(1)}" y="${(sy - 8).toFixed(1)}" width="${w.toFixed(1)}" height="15"/><text x="${(sx - w / 2 + 5).toFixed(1)}" y="${(sy + 3).toFixed(1)}">${esc(text)}</text></g>`; };
    /** The gap between the selection and each part a guide lines it up with, measured along the guide (two at most on each axis; none where they overlap). */
    function gapsSvg(bb, hits) {
      let h = ''; const seen = new Set();
      const one = (vert, g) => {
        const o = g.b; if (!o || seen.has(o) || seen.size >= 4) return;
        let a0, a1;
        if (vert) { if (o[1] >= bb[3]) { a0 = bb[3]; a1 = o[1]; } else if (o[3] <= bb[1]) { a0 = o[3]; a1 = bb[1]; } else return; }
        else if (o[0] >= bb[2]) { a0 = bb[2]; a1 = o[0]; } else if (o[2] <= bb[0]) { a0 = o[2]; a1 = bb[0]; } else return;
        if ((a1 - a0) * S.k < 16) return;
        seen.add(o);
        const p = vert ? toStage(g.v, (a0 + a1) / 2) : toStage((a0 + a1) / 2, g.v);
        h += badgeSvg(p[0], p[1], fmtMm((a1 - a0) * MM), 'u-bdg--ink');
      };
      for (const g of hits.gx || []) one(true, g);
      for (const g of hits.gy || []) one(false, g);
      return h;
    }
    /** Even spacing in a row (horiz) or a column: the nearest part before and after the box that share its row, and the shift that makes the two gaps equal. */
    function spacing(bb, boxes, tol, horiz) {
      const A = horiz ? 0 : 1, B = 1 - A, lo = bb[A], hi = bb[A + 2], c0 = bb[B], c1 = bb[B + 2];
      let before = null, after = null;
      for (const b of boxes || []) {
        const over = Math.min(c1, b[B + 2]) - Math.max(c0, b[B]);
        if (over < Math.min(c1 - c0, b[B + 2] - b[B]) * 0.4) continue;   // (in the same row means in the same row, J 16783)
        if (b[A + 2] <= lo && (!before || b[A + 2] > before[A + 2])) before = b;
        if (b[A] >= hi && (!after || b[A] < after[A])) after = b;
      }
      if (!before || !after) return null;
      const gapA = lo - before[A + 2], gapB = after[A] - hi;
      if (gapA < 0 || gapB < 0 || Math.abs(gapA - gapB) > tol * 2) return null;
      return { delta: (gapA + gapB) / 2 - gapA, before, after, horiz };
    }
    function spacingSvg(bb, sps) {
      let h = '';
      for (const sp of sps) {
        const A = sp.horiz ? 0 : 1, B = 1 - A, mid = (bb[B] + bb[B + 2]) / 2;
        for (const [a0, a1] of [[sp.before[A + 2], bb[A]], [bb[A + 2], sp.after[A]]]) {
          if (a1 - a0 < 1e-6) continue;
          const p = sp.horiz ? toStage(a0, mid) : toStage(mid, a0), q = sp.horiz ? toStage(a1, mid) : toStage(mid, a1);
          h += `<line class="u-gd u-gd--gap" x1="${p[0].toFixed(1)}" y1="${p[1].toFixed(1)}" x2="${q[0].toFixed(1)}" y2="${q[1].toFixed(1)}"/>`;
          h += badgeSvg((p[0] + q[0]) / 2 + (sp.horiz ? 0 : 22), (p[1] + q[1]) / 2 - (sp.horiz ? 11 : 0), fmtMm((a1 - a0) * MM), 'u-bdg--gap');
        }
      }
      return h;
    }
    /** A point snapped to the smart guides and the grid (Alt pauses them), with the guides that agree with it: for drawing, and for the extensions (ctx.snap). */
    function snapPt(x, y, T, e) {
      if ((e && e.altKey) || !snapsAny()) return { x, y, guides: '' };
      const hits = solve([x, y, x, y], T, 7 / S.k, ['lo'], ['lo']);
      return { x: x + hits.dx, y: y + hits.dy, guides: guidesSvg([x + hits.dx, y + hits.dy, x + hits.dx, y + hits.dy], hits) };
    }
    function guidesSvg(bb, hits) {
      let h = ''; const seen = new Set();
      const line = (vert, at, from, to, kind) => {
        const key = (vert ? 'v' : 'h') + at.toFixed(4) + kind; if (seen.has(key)) return; seen.add(key);
        const a = vert ? toStage(at, from) : toStage(from, at), b = vert ? toStage(at, to) : toStage(to, at);
        h += `<line class="u-gd${kind === 'mid' ? ' u-gd--mid' : kind === 'frame' ? ' u-gd--frame' : ''}" x1="${a[0].toFixed(1)}" y1="${a[1].toFixed(1)}" x2="${b[0].toFixed(1)}" y2="${b[1].toFixed(1)}"/>`;
      };
      const f = frame(), pad = 1.5 * PT;
      for (const g of hits.gx || []) { if (g.kind === 'grid') continue; const o = g.b; line(true, g.v, o ? Math.min(bb[1], o[1]) - pad : f.y0, o ? Math.max(bb[3], o[3]) + pad : f.y0 + f.hPt, g.kind); }
      for (const g of hits.gy || []) { if (g.kind === 'grid') continue; const o = g.b; line(false, g.v, o ? Math.min(bb[0], o[0]) - pad : f.x0, o ? Math.max(bb[2], o[2]) + pad : f.x0 + f.wPt, g.kind); }
      return h;
    }
    function readoutSvg(bb, text, cls) {
      if (!bb) return '';
      const a = toStage(bb[0], bb[1]), b = toStage(bb[2], bb[3]), s = sb();
      const w = text.length * 5.9 + 12, x = clamp((a[0] + b[0]) / 2 - w / 2, 4, s.w - w - 4);
      // (the studio's mkAlignReadout: OUTSIDE the selection, so it never covers what is being placed, clear of the handles; above it, past the turn handle, when there is no room below)
      let y = b[1] + 14; if (y + 18 > s.h) y = a[1] - 50; y = clamp(y, 4, Math.max(4, s.h - 20));
      return `<g class="u-dim u-chip${cls ? ' ' + cls : ''}"><rect x="${x.toFixed(1)}" y="${y.toFixed(1)}" width="${w.toFixed(1)}" height="16"/><text x="${(x + 6).toFixed(1)}" y="${(y + 11.5).toFixed(1)}">${esc(text)}</text></g>`;
    }

    /* ── gestures on the room ── */
    const PTRS = new Map();
    function hitAt(x, y, opts2) { return hitTest(items(), x, y, 4 / S.k, geo, opts2 || {}); }
    function begin(g) {
      // the first real movement of a gesture: one step of history, the groups above the selection flattened, the starting tree kept to transform FROM every frame
      pushUndo();
      if (g.copy) copiesInPlace();   // (Alt-drag: the copies are what moves; the copy and the move are one step)
      setItems(normaliseAncestors(items(), S.sel, geo)); ixFor = null;
      g.items0 = items(); g.ix0 = ix();
      g.base = new Map(S.sel.map(id => [id, g.ix0.get(id).it]));
      g.live = true;
    }
    function applyM(g, M, foldText) {
      const map = new Map();
      for (const [id, it] of g.base) { let n = pushDown(it, M, geo); if (foldText) n = foldAll(n); map.set(id, n); }
      setItems(replaceIn(g.items0, map)); ixFor = null; render(); liveFields(sizeRead(), true);
    }
    function onDown(e) {
      if (S.ask) return;
      closeMenus(); hideTip();
      if (e.target.closest && e.target.closest('.ce-editor')) return;
      if (S.editing) closeEditor();
      if (e.pointerType === 'touch') {
        PTRS.set(e.pointerId, { x: e.clientX, y: e.clientY });
        if (PTRS.size === 2) { abandon(); const [a, b] = [...PTRS.values()]; S.g = { kind: 'pinch', d0: Math.hypot(a.x - b.x, a.y - b.y), k0: S.k, cx: (a.x + b.x) / 2, cy: (a.y + b.y) / 2, ox0: S.ox, oy0: S.oy }; return; }
        if (PTRS.size > 2) return;
        clearTimeout(S.lp); const lx = e.clientX, ly = e.clientY;
        S.lp = setTimeout(() => { if (S.g && S.g.live) return; abandon(); openCtx(lx, ly); }, 520);
      }
      if (e.button === 2) return;
      try { stage.setPointerCapture(e.pointerId); } catch (er) { /* fine without */ }
      const [x, y] = fromClient(e.clientX, e.clientY);
      if (e.button === 1 || S.space || S.tool === 'hand') { e.preventDefault(); S.g = { kind: 'pan', cx0: e.clientX, cy0: e.clientY, ox0: S.ox, oy0: S.oy, live: true }; stage.classList.add('is-panning'); return; }
      { const xt = xTool(S.tool); if (xt) { e.preventDefault(); S.g = { kind: 'tool', t: xt, live: true, cx0: e.clientX, cy0: e.clientY }; xCall(xt, 'onDown', e); return; } }
      const h = e.target.closest && e.target.closest('[data-h],[data-rz]');
      // (a handle that is pressed and never dragged was a click on whatever is under it: on a small square the handles cover the neighbours' edges)
      if (S.tool === 'select' && h && S.sel.length) { e.preventDefault(); S.g = { kind: h.dataset.h === 'rot' || h.dataset.rz ? 'rotate' : 'resize', h: h.dataset.h || 'rot', cur: h.dataset.cur, x0: x, y0: y, cx0: e.clientX, cy0: e.clientY, live: false, click: { additive: e.shiftKey || e.metaKey || e.ctrlKey, deep: e.altKey } }; return; }
      if (S.tool === 'select') {
        const additive = e.shiftKey || e.metaKey || e.ctrlKey;
        const hit = hitAt(x, y, { deep: e.altKey });
        if (!hit) { S.g = { kind: 'marquee', x0: x, y0: y, x, y, cx0: e.clientX, cy0: e.clientY, add: additive, base: additive ? S.sel.slice() : [], live: false }; if (!additive && S.sel.length) setSel([]); return; }
        if (additive) { setSel(S.sel.includes(hit.id) ? S.sel.filter(s => s !== hit.id) : S.sel.concat(hit.id)); return; }
        // ALT-DRAG (28 Oct 2026, Illustrator's: research §3 #8): a drag that starts with Alt held moves a COPY and the original stays. Alt on what is already selected keeps
        // the selection for the copy; a click without a drag still reaches inside the group, on the way up
        const inside = e.altKey && isSelected(hit.id) && !S.sel.includes(hit.id) ? hit.id : null;
        if (!inside && (!isSelected(hit.id) || (e.altKey && !S.sel.includes(hit.id)))) setSel([hit.id]);
        S.g = { kind: 'move', x0: x, y0: y, cx0: e.clientX, cy0: e.clientY, live: false, copy: !!e.altKey, inside };
        return;
      }
      if (S.tool === 'marquee') { S.g = { kind: 'marquee', x0: x, y0: y, x, y, cx0: e.clientX, cy0: e.clientY, add: e.shiftKey, base: e.shiftKey ? S.sel.slice() : [], live: false }; return; }
      if (S.tool === 'text') {
        e.preventDefault();
        const t = hitAt(x, y, { deep: true, filter: it => it.kind === 'text' });
        if (t) { setSel([t.id]); openEditor(t.id); } else createText(x, y);
        return;
      }
      if (S.tool === 'rect' || S.tool === 'ellipse' || S.tool === 'line' || S.tool === 'polygon') {
        // (28 Oct 2026: a shape starts on the guide it is near, as Illustrator's smart guides make it; the selection is a target too)
        const T = alignTargets([x, y, x, y], true), s0 = snapPt(x, y, T, e);
        S.g = { kind: 'draw', tool: S.tool, x0: s0.x, y0: s0.y, x, y, cx0: e.clientX, cy0: e.clientY, live: false, T };
      }
    }
    function abandon() {
      const g = S.g; if (!g) return;
      if (g.kind === 'tool') { S.g = null; S.xLive = null; xCommit(); renderUI(); return; }
      stage.classList.remove('is-busy');
      if (g.live && g.items0 && g.kind !== 'pan' && g.kind !== 'pinch') { const s = S.hist.back.pop(); if (s && s.face === S.face) putBack(s); else setItems(g.items0); syncHist(); ixFor = null; render(); renderLayers(); syncProps(); }
      S.g = null; stage.classList.remove('is-panning'); renderUI();
      if (g.kind === 'draw') syncProps();   // (the fields showed the shape being drawn)
    }
    function onMove(e) {
      cursor = { x: e.clientX, y: e.clientY }; queueRulers();
      if (e.pointerType === 'touch' && PTRS.has(e.pointerId)) {
        PTRS.set(e.pointerId, { x: e.clientX, y: e.clientY });
        if (S.g && S.g.kind === 'pinch' && PTRS.size >= 2) {
          const [a, b] = [...PTRS.values()], g = S.g, d = Math.hypot(a.x - b.x, a.y - b.y), cx = (a.x + b.x) / 2, cy = (a.y + b.y) / 2;
          S.ox = g.ox0; S.oy = g.oy0; S.k = g.k0;
          const s = sb(); zoomAtStage(g.k0 * d / Math.max(1, g.d0), g.cx - s.l, g.cy - s.t);
          S.ox += cx - g.cx; S.oy += cy - g.cy; clampPan(); applyView();
          return;
        }
      }
      const g = S.g;
      if (g ? g.kind === 'tool' : xTool(S.tool)) { if (!S.space) xCall(g ? g.t : xTool(S.tool), 'onMove', e); return; }
      if (!g) { hoverAt(e); return; }
      if (Math.hypot(e.clientX - (g.cx0 || e.clientX), e.clientY - (g.cy0 || e.clientY)) > 6) clearTimeout(S.lp);
      if (g.kind === 'pan') { S.ox = g.ox0 + e.clientX - g.cx0; S.oy = g.oy0 + e.clientY - g.cy0; S.fitted = false; clampPan(); applyView(); return; }
      const [x, y] = fromClient(e.clientX, e.clientY);
      const far = Math.hypot(e.clientX - g.cx0, e.clientY - g.cy0) > 3;
      if (g.kind === 'marquee') {
        g.x = x; g.y = y; if (!g.live && !far) return; g.live = true;
        const hit = touching(items(), [g.x0, g.y0, x, y], geo).map(it => it.id);
        const ids = g.add ? g.base.concat(hit.filter(id => !g.base.includes(id))) : hit;
        const ixm = ix(); S.sel = topmost(ids.filter(id => pickable(ixm, id)), ixm); renderUI(); paintLayerSel(); syncProps(); return;
      }
      if (g.kind === 'draw') {
        if (!g.live && !far) return; g.live = true; busy('crosshair'); g.ev = evOf(e);
        // THE SIZE AS IT IS DRAWN (28 Oct 2026): the chip beside the shape and the X / Y / W / H fields follow every frame; the corner snaps to the guides; Ctrl or Alt
        // draws from the centre (D1), Shift a square, a circle, a regular polygon or a line at 45°
        const sp = snapPt(x, y, g.T, e), centred = e.altKey || e.ctrlKey || e.metaKey;
        let x0 = g.x0, y0 = g.y0, x1 = sp.x, y1 = sp.y, text;
        if (g.tool === 'line') {
          if (e.shiftKey) { const a = Math.round(Math.atan2(y1 - y0, x1 - x0) / (Math.PI / 4)) * (Math.PI / 4), L = Math.hypot(x1 - x0, y1 - y0); x1 = x0 + Math.cos(a) * L; y1 = y0 + Math.sin(a) * L; }
          if (centred) { x0 = 2 * g.x0 - x1; y0 = 2 * g.y0 - y1; }
          g.draft = lineSP(x0, y0, x1, y1);
          text = `${fmtMm(Math.hypot(x1 - x0, y1 - y0) * MM)} mm · ${trim(wrap180(Math.atan2(y1 - y0, x1 - x0) * 180 / Math.PI), 1)}°`;
        } else {
          let w = x1 - x0, h = y1 - y0;
          const sides = clamp(Math.round(S.sides) || 6, 3, 24);
          if (e.shiftKey) {
            if (g.tool === 'polygon') { const r = polygonRatio(sides), k = Math.max(Math.abs(w) / r, Math.abs(h)); w = Math.sign(w || 1) * k * r; h = Math.sign(h || 1) * k; }
            else { const k = Math.max(Math.abs(w), Math.abs(h)); w = Math.sign(w || 1) * k; h = Math.sign(h || 1) * k; }
          }
          if (centred) { x0 = g.x0 - w; y0 = g.y0 - h; x1 = g.x0 + w; y1 = g.y0 + h; } else { x1 = x0 + w; y1 = y0 + h; }
          const a = [Math.min(x0, x1), Math.min(y0, y1), Math.max(x0, x1), Math.max(y0, y1)];
          g.draft = g.tool === 'rect' ? rectSP(a[0], a[1], a[2], a[3]) : g.tool === 'polygon' ? polygonSP(a, sides) : ellipseSP((a[0] + a[2]) / 2, (a[1] + a[3]) / 2, (a[2] - a[0]) / 2, (a[3] - a[1]) / 2);
          text = `${fmtMm((a[2] - a[0]) * MM)} × ${fmtMm((a[3] - a[1]) * MM)} mm` + (g.tool === 'polygon' ? ` · ${sides} sides` : '');
        }
        const db = bboxOf(g.draft), f = frame();
        g.guides = sp.guides; g.readout = readoutSvg(db, text);
        if (db) liveFields({ x: (db[0] - zeroPt()[0]) * MM, y: (db[1] - zeroPt()[1]) * MM, w: (db[2] - db[0]) * MM, h: (db[3] - db[1]) * MM, r: 0 });
        renderUI(); return;
      }
      if (!g.live) { if (!far) return; begin(g); g.info0 = selInfo(); g.T = g.kind === 'move' && g.info0 ? alignTargets(g.info0.single ? geo.drawn(g.info0.e.it, g.info0.e.P) : g.info0.b) : null; busy(g.kind === 'move' ? 'move' : g.kind === 'rotate' ? ROT_CUR : g.cur || 'crosshair'); }
      g.ev = evOf(e);
      const info = g.info0; if (!info) return;
      const tol = 7 / S.k, snapOn = !e.altKey;
      const f = frame();
      if (g.kind === 'move') {
        let dx = x - g.x0, dy = y - g.y0;
        const bb0 = info.single ? geo.drawn(info.e.it, info.e.P) : info.b;
        let hits = { gx: [], gy: [] }; const sps = [];
        if (snapOn && snapsAny()) { hits = solve([bb0[0] + dx, bb0[1] + dy, bb0[2] + dx, bb0[3] + dy], g.T, tol); dx += hits.dx; dy += hits.dy; }
        if (snapOn && S.smart && g.T) for (const horiz of [true, false]) {
          const sp = spacing([bb0[0] + dx, bb0[1] + dy, bb0[2] + dx, bb0[3] + dy], g.T.boxes, tol, horiz); if (!sp) continue;
          if (!(horiz ? hits.gx : hits.gy).length) { if (horiz) dx += sp.delta; else dy += sp.delta; }
          sps.push(sp);
        }
        applyM(g, tr(dx, dy));
        const bb = [bb0[0] + dx, bb0[1] + dy, bb0[2] + dx, bb0[3] + dy];
        g.guides = guidesSvg(bb, hits) + gapsSvg(bb, hits) + spacingSvg(bb, sps);
        g.readout = readoutSvg(bb, `X ${fmtMm((bb[0] - zeroPt()[0]) * MM)}  Y ${fmtMm((bb[1] - zeroPt()[1]) * MM)} mm`);
      } else if (g.kind === 'resize') {
        const hx = /w/.test(g.h) ? -1 : /e/.test(g.h) ? 1 : 0, hy = /n/.test(g.h) ? -1 : /s/.test(g.h) ? 1 : 0;
        const centred = e.altKey || e.ctrlKey || e.metaKey;   // (Paul, 28 Oct 2026: "resize every object from its center-point ... by holding the control key while dragging"; Alt too, as in Illustrator: D1)
        // one unturned, unmirrored item is a square box like a selection of several: the same arithmetic, and its edges snap
        const square = info.single && Math.abs(info.W[1]) < 1e-12 && Math.abs(info.W[2]) < 1e-12 && info.W[0] > 0 && info.W[3] > 0;
        if (info.single && !square) {
          // in the item's own axes: the opposite handle stays put (Alt: the centre does)
          const rb = info.rb, Wi = inv(info.W) || I, q = ap(Wi, x, y), q0 = ap(Wi, g.x0, g.y0), cx = (rb[0] + rb[2]) / 2, cy = (rb[1] + rb[3]) / 2;
          const ax = centred ? cx : hx < 0 ? rb[2] : rb[0], ay = centred ? cy : hy < 0 ? rb[3] : rb[1];
          const ex = hx < 0 ? rb[0] : rb[2], ey = hy < 0 ? rb[1] : rb[3];
          // (the edge moves by as much as the hand does: a handle caught off its middle does not jump to the pointer, 28 Oct 2026)
          let kx = hx ? (ex + q[0] - q0[0] - ax) / ((ex - ax) || 1e-9) : 1, ky = hy ? (ey + q[1] - q0[1] - ay) / ((ey - ay) || 1e-9) : 1;
          if (e.shiftKey) { const k = !hx ? ky : !hy ? kx : (Math.abs(kx - 1) > Math.abs(ky - 1) ? kx : ky); kx = k; ky = k; }
          kx = Math.sign(kx || 1) * Math.max(0.01, Math.abs(kx)); ky = Math.sign(ky || 1) * Math.max(0.01, Math.abs(ky));
          applyM(g, mul(info.W, mul(about(scM(kx, ky), ax, ay), Wi))); g.hits = null;
        } else {
          const b = info.single ? polyBox(info.corners) : info.b, cx = (b[0] + b[2]) / 2, cy = (b[1] + b[3]) / 2;
          const ax = centred ? cx : hx < 0 ? b[2] : b[0], ay = centred ? cy : hy < 0 ? b[3] : b[1];
          let ex = hx < 0 ? b[0] : b[2], ey = hy < 0 ? b[1] : b[3];
          let px = ex + (x - g.x0), py = ey + (y - g.y0);   // (the edge moves by as much as the hand does)
          g.hits = null;
          if (snapOn && !(e.shiftKey && hx && hy) && snapsAny()) {
            g.T = g.T || alignTargets(b);
            g.hits = solve([hx ? px : b[0], hy ? py : b[1], hx ? px : b[2], hy ? py : b[3]], g.T, tol, hx ? ['lo'] : [], hy ? ['lo'] : []);
            px += g.hits.dx; py += g.hits.dy;
          }
          let kx = hx ? (px - ax) / ((ex - ax) || 1e-9) : 1, ky = hy ? (py - ay) / ((ey - ay) || 1e-9) : 1;
          if (e.shiftKey) { const k = !hx ? ky : !hy ? kx : (Math.abs(kx - 1) > Math.abs(ky - 1) ? kx : ky); kx = k; ky = k; }
          kx = Math.sign(kx || 1) * Math.max(0.01, Math.abs(kx)); ky = Math.sign(ky || 1) * Math.max(0.01, Math.abs(ky));
          applyM(g, about(scM(kx, ky), ax, ay));
        }
        const nb = selBox(), sr = sizeRead();
        g.guides = g.hits && nb ? guidesSvg(nb, g.hits) + gapsSvg(nb, g.hits) : '';
        g.readout = nb && sr ? readoutSvg(nb, `${fmtMm(sr.w)} × ${fmtMm(sr.h)} mm`) : '';
      } else if (g.kind === 'rotate') {
        const c = info.single ? ap(info.W, ...centreOf(info.rb)) : centreOf(info.b);
        let d = (Math.atan2(y - c[1], x - c[0]) - Math.atan2(g.y0 - c[1], g.x0 - c[0])) * 180 / Math.PI;
        const r0 = info.single ? num(info.e.it.rot, 0) : 0;
        if (e.shiftKey) d = Math.round((r0 + d) / 15) * 15 - r0;
        else if (snapOn) { const a = r0 + d, n = Math.round(a / 90) * 90; if (Math.abs(a - n) < 1.5) d = n - r0; }
        applyM(g, about(rotM(d), c[0], c[1]));
        g.readout = readoutSvg(selBox(), `${trim(wrap180(r0 + d), 1)}°`);
      }
      renderUI();
    }
    function onUp(e) {
      if (e.pointerType === 'touch') { PTRS.delete(e.pointerId); clearTimeout(S.lp); if (S.g && S.g.kind === 'pinch') { if (PTRS.size < 2) S.g = null; return; } }
      try { stage.releasePointerCapture(e.pointerId); } catch (er) { /* not captured */ }
      const g = S.g; if (!g) return;
      S.g = null; stage.classList.remove('is-panning');
      stage.classList.remove('is-busy');
      if (g.kind === 'tool') { xCall(g.t, 'onUp', e); S.xLive = null; xCommit(); renderUI(); return; }
      if (g.kind === 'draw' && g.live && g.draft) {
        const b = bboxOf(g.draft), small = !b || Math.max(b[2] - b[0], b[3] - b[1]) * S.k < 3;
        if (!small) {
          const it = { id: newId(), kind: 'path', role: S.shapeRole, source: 'added', name: { rect: 'Rectangle', ellipse: 'Ellipse', line: 'Line', polygon: 'Polygon' }[g.tool], hidden: false, locked: false,
            subpaths: g.draft.map(sub => sub.map(op => op.map(v => (Array.isArray(v) ? [r9(v[0]), r9(v[1])] : v)))), stroke: S.shapeRole !== 'hatch', fill: S.shapeRole === 'hatch', lwPt: S.lw, tx: 0, ty: 0, sx: 1, sy: 1, rot: 0 };
          commit(items().concat(it), [it.id]); setTool('select');
        }
        renderUI(); syncProps(); return;
      }
      if (g.kind === 'marquee' && !g.live) { renderUI(); return; }
      if (g.kind === 'move' && !g.live && g.inside) { setSel([g.inside]); return; }   // (an Alt-click with no drag reaches inside, as it always has)
      if (!g.live && g.click) {
        const hit = hitAt(g.x0, g.y0, { deep: g.click.deep });
        if (hit && g.click.additive) setSel(S.sel.includes(hit.id) ? S.sel.filter(s => s !== hit.id) : S.sel.concat(hit.id));
        else if (hit && !isSelected(hit.id)) setSel([hit.id]);
        else renderUI();
        return;
      }
      if (g.live && (g.kind === 'resize' || g.kind === 'rotate')) {
        const map = new Map(); for (const id of g.base.keys()) { const en = ix().get(id); if (en) { const n = foldAll(en.it); if (n !== en.it) map.set(id, n); } }
        if (map.size) { setItems(replaceIn(items(), map)); ixFor = null; }
      }
      refresh();
    }
    let hoverRaf = 0, hoverEv = null;
    function hoverAt(e) {
      hoverEv = e; if (hoverRaf) return;
      hoverRaf = requestAnimationFrame(() => {
        hoverRaf = 0; const ev = hoverEv; if (!ev || S.g) return;
        let id = null;
        if ((S.tool === 'select' || S.tool === 'text') && !S.space && !(ev.target.closest && ev.target.closest('[data-h],[data-rz]'))) {
          const [x, y] = fromClient(ev.clientX, ev.clientY);
          const h = hitAt(x, y, S.tool === 'text' ? { deep: true, filter: it => it.kind === 'text' } : { deep: ev.altKey });
          id = h ? h.id : null;
        }
        stage.classList.toggle('is-over', !!id && S.tool === 'select');
        if (id !== S.hover) { S.hover = id; renderUI(); }
      });
    }
    function onWheel(e) {
      e.preventDefault();
      if (S.ask) return;
      // (the studio, J 17201: a bare wheel zooms about the cursor, Shift pans across, ⌘ pans down; a trackpad's two-finger scroll pans, its pinch arrives as Ctrl and zooms)
      // (a scroll that pans is a pan in hand until it has been still for a moment: the view slides meanwhile, and is drawn afresh when it stops)
      const wheelPan = () => { clearTimeout(wheelPanT); wheelPanT = setTimeout(() => { wheelPanT = 0; if (slid) applyView(); }, 140); };
      const wheelZoom = () => { if (wheelPanT) { clearTimeout(wheelPanT); wheelPanT = 0; } };
      const w = wheelOf(e);   // (the rule itself is section 0's: the engraving work area zooms by it too)
      if (w.zoom) { wheelZoom(); zoomAtClient(e.clientX, e.clientY, w.zoom); return; }
      S.fitted = false;
      wheelPan(); S.ox += w.pan[0]; S.oy += w.pan[1]; clampPan(); applyView();
    }
    function onDbl(e) {
      if (S.tool !== 'select') return;
      const [x, y] = fromClient(e.clientX, e.clientY);
      const t = hitAt(x, y, { deep: true });
      if (!t) return;
      if (t.kind === 'text') { setSel([t.id]); openEditor(t.id); return; }
      if (!S.sel.includes(t.id)) setSel([t.id]);
      // (REOPEN, Paul 28 Oct 2026: "I can't seem to bring up the image vector popup modal after the initial Import process") a command that answers a double-click
      // (dbl: true; charm-nest-ce-image.js Re-trace on a traced image) runs on what was double-clicked, when it is enabled for it
      const xd = X.commands.find(c => c.c.dbl && xEnabled(c)); if (xd) xRun(xd.id);
    }

    /* ── menus: the studio's wireDrops (J 18674-18857): placed by script, a rail flyout opens sideways, four ways in for a rail tool (the corner, a press and hold,
       a right-click, a second click on the tool in hand) ── */
    function closeMenus() {
      $$('.ce-menu').forEach(m => { if (!m.hidden) { m.hidden = true; m.classList.remove('is-in', 'is-in--right'); } });
      $$('.ce-drop__b').forEach(b => b.setAttribute('aria-expanded', 'false'));
      if (AIS) AIS.closed();   // (the menu bar's menus go with them)
    }
    function placeMenu(menu, r, rail) {
      const vw = doc.documentElement.clientWidth || root.innerWidth, vh = doc.documentElement.clientHeight || root.innerHeight;
      menu.hidden = false; menu.style.visibility = 'hidden'; menu.style.left = '0px'; menu.style.top = '0px'; menu.style.maxHeight = (vh - 16) + 'px';
      const mr = menu.getBoundingClientRect();
      let left = rail ? r.right + 6 : (r.left > vw * 0.62 ? r.right - mr.width : r.left), top = rail ? r.top - 6 : r.bottom + 5;
      if (left + mr.width > vw - 8) left = rail ? Math.max(8, r.left - 6 - mr.width) : Math.max(8, vw - 8 - mr.width);
      if (left < 8) left = 8;
      // no room under the button (the zoom in the foot): it opens upward from it, as a menu at the bottom of a window does
      if (!rail && top + mr.height > vh - 8 && r.top - 5 - mr.height >= 8) top = r.top - 5 - mr.height;
      if (top + mr.height > vh - 8) top = Math.max(8, vh - 8 - mr.height);
      menu.style.left = left + 'px'; menu.style.top = top + 'px'; menu.style.visibility = '';
      menu.classList.add(rail ? 'is-in--right' : 'is-in');
    }
    function wireDrops() {
      $$('.ce-drop').forEach(drop => {
        const btn = drop.querySelector('.ce-drop__b'), menu = drop.querySelector('.ce-menu'); if (!btn || !menu) return;
        btn.setAttribute('aria-haspopup', 'true'); btn.setAttribute('aria-expanded', 'false');
        const railBtn = !!btn.closest('.ce-rail');
        const inCorner = e => { if (!railBtn || typeof e.clientX !== 'number') return false; const b = btn.getBoundingClientRect(); return b.right - e.clientX <= 13 && b.bottom - e.clientY <= 13; };
        const openMenu = e => {
          if (e) { e.preventDefault(); e.stopPropagation(); }
          const was = !menu.hidden; closeMenus(); if (was) return;
          hideTip(); btn.setAttribute('aria-expanded', 'true');
          syncProps(); if (menu.__fill) menu.__fill(); placeMenu(menu, btn.getBoundingClientRect(), railBtn);
        };
        let hold = 0, heldOpen = false;
        btn.addEventListener('click', e => {
          if (heldOpen) { heldOpen = false; e.preventDefault(); e.stopPropagation(); return; }
          const isTool = btn.classList.contains('ce-tool') && !!btn.dataset.tool;
          if (isTool && !inCorner(e) && !btn.classList.contains('is-on')) return;   // picks the tool (the root's click does it)
          openMenu(e);
        });
        btn.addEventListener('pointerdown', e => { if (!railBtn || e.button) return; clearTimeout(hold); heldOpen = false; hold = setTimeout(() => { hold = 0; heldOpen = true; openMenu(null); }, 340); });
        const drop2 = () => { clearTimeout(hold); hold = 0; };
        btn.addEventListener('pointerup', drop2); btn.addEventListener('pointerleave', drop2); btn.addEventListener('pointercancel', drop2);
        btn.addEventListener('contextmenu', e => { if (railBtn) openMenu(e); });
      });
    }
    /* the object menu: one, raised by a right-click (or a long press) on the object or its row (S 2763-2793) */
    function openCtx(cx, cy, src) {
      closeMenus();
      // (the Illustrator workspace, 28 Oct 2026: Illustrator's contextual menu for what is selected, charm-nest-ce-ai-keys.js, when the page has it and the menu bar's handle)
      { const AK = aiKeys(), w = aiW(); if (AK && w && AK.openContext(ctx, cx, cy, w, src || 'stage')) return; }
      const es = selEntries(), n = es.length, anyText = n === 1 && es[0].it.kind === 'text';
      const lockable = n > 0, anyGroup = es.some(e => ungroupable(e.it));   // (ISLANDS)
      const it = (act, label, key, on, cls) => `<button class="ce-item${on ? '' : ' is-off'}${cls ? ' ' + cls : ''}" type="button" data-ctx="${act}" role="menuitem"${on ? '' : ' aria-disabled="true"'}>${label}${key ? `<em>${key}</em>` : ''}</button>`;
      const name = n === 1 ? rowName(es[0].it) : n > 1 ? `${n} things` : 'Nothing selected';
      ctx.innerHTML = `<div class="ce-menu__head">${esc(name)}</div>`
        + (anyText ? it('edit', 'Edit the words…', 'double-click', true) : '')
        + it('cut', 'Cut', '⌘X', n > 0) + it('copy', 'Copy', '⌘C', n > 0) + it('paste', 'Paste', '⌘V', !!((S.clip && S.clip.length) || clipLatest())) + it('pasteInPlace', 'Paste in place', '⇧⌘V', !!((S.clip && S.clip.length) || clipLatest()))
        + it('dup', 'Duplicate', '⌘D', n > 0) + it('del', 'Delete', '⌫', n > 0, 'ce-item--danger')
        + '<div class="ce-menu__head">Order</div>'
        + it('front', 'Bring to front', '⇧⌘]', n > 0) + it('forward', 'Bring forward', '⌘]', n > 0) + it('backward', 'Send backward', '⌘[', n > 0) + it('back', 'Send to back', '⇧⌘[', n > 0)
        + '<div class="ce-menu__head">Layer</div>'
        + it('group', 'Group', '⌘G', n > 1) + it('ungroup', 'Ungroup', '⇧⌘G', anyGroup)
        + it('lock', 'Lock', '', lockable) + it('hide', 'Hide', '', lockable);
      ctx.innerHTML += xMenuHtml(true);
      placeMenu(ctx, { left: cx, right: cx, top: cy, bottom: cy }, false);
    }
    function ctxAct(a) {
      closeMenus();
      const ids = S.sel.slice();
      if (a === 'edit') { if (ids[0]) openEditor(ids[0]); }
      else if (a === 'cut') cutSel(); else if (a === 'copy') copySel(); else if (a === 'paste') paste(false); else if (a === 'pasteInPlace') paste(true);
      else if (a === 'dup') duplicate(); else if (a === 'del') deleteSel();
      else if (a === 'front' || a === 'forward' || a === 'backward' || a === 'back') arrangeSel(a);
      else if (a === 'group') groupSel(); else if (a === 'ungroup') ungroupSel();
      else if (a === 'lock' || a === 'hide') {
        const flag = a === 'lock' ? 'locked' : 'hidden';
        commit(replaceIn(items(), new Map(ids.map(id => { const n = Object.assign({}, entry(id).it, { [flag]: true }); delete n._autoLock; delete n._lockedIn; return [id, n]; }))), []);
      }
    }

    /* ── hover cards and the wave on the rail (J 18861-19041) ── */
    let tipEl = null, tipTimer = 0;
    function hideTip() { clearTimeout(tipTimer); if (tipEl) tipEl.classList.remove('is-in'); }
    function showTip(btn) {
      const id = btn.dataset.tip, A = AIS && AIS.tip(id);
      const t = A || (TIPS[id] ? [TIPS[id][0], TIPS[id][1], keyText(TIPS[id][2])] : null) || (xTip(id) ? [toolName(xTool(id)), xTip(id)[1], keyText(xTool(id).key)] : null);
      if (!t || rootEl.querySelector('.ce-menu:not([hidden])')) return;
      if (!tipEl) { tipEl = doc.createElement('div'); tipEl.className = 'ce-tip'; rootEl.appendChild(tipEl); }
      // (Illustrator's rich tool tip: "Selection Tool (V)" and a line on what it does)
      tipEl.innerHTML = `<b>${esc(t[0])}${t[2] ? `<i>(${esc(t[2])})</i>` : ''}</b>${t[1] ? `<span>${esc(t[1])}</span>` : ''}`;
      tipEl.style.left = '0px'; tipEl.style.top = '0px';
      const r = btn.getBoundingClientRect(), c = tipEl.getBoundingClientRect(), vw = doc.documentElement.clientWidth || root.innerWidth, vh = doc.documentElement.clientHeight || root.innerHeight;
      let left = r.right + 9; if (left + c.width > vw - 8) left = Math.max(8, r.left - 9 - c.width);
      tipEl.style.left = left + 'px'; tipEl.style.top = Math.min(vh - 8 - c.height, Math.max(8, r.top + r.height / 2 - c.height / 2)) + 'px';
      tipEl.classList.add('is-in');
    }
    function wireRail() {
      const rail = $('.ce-rail');
      const fromMenu = e => !!(e.target.closest && e.target.closest('.ce-menu'));
      rail.addEventListener('pointerover', e => {
        if (fromMenu(e) || e.pointerType === 'touch') { hideTip(); return; }
        const b = e.target.closest('[data-tip]'); if (!b) { hideTip(); return; }
        clearTimeout(tipTimer); tipTimer = setTimeout(() => showTip(b), 260);
      });
      rail.addEventListener('pointerleave', hideTip); rail.addEventListener('pointerdown', hideTip);
      // (Illustrator's Tools panel stands still under the pointer: the studio's magnifying wave is gone with the studio's look)
    }

    /* ── the Layers panel's own gestures: a row selects (⌘ / Shift add), eye and lock, a twisty, a double-click renames, a drag reorders ── */
    function wireLayers() {
      let drag = null;
      layersEl.addEventListener('pointerdown', e => {
        const row = e.target.closest('.ce-layer'); if (!row || e.button) return;
        if (e.target.closest('[data-lact]') || e.target.closest('input')) return;
        drag = { id: row.dataset.id, y0: e.clientY, row, live: false, pid: e.pointerId };
      });
      layersEl.addEventListener('pointermove', e => {
        if (!drag) return;
        if (!drag.live) { if (Math.abs(e.clientY - drag.y0) < 5) return; drag.live = true; drag.row.classList.add('is-dragging'); try { layersEl.setPointerCapture(drag.pid); } catch (er) { /* fine */ } }
        layersEl.querySelectorAll('.is-drop-above,.is-drop-below,.is-drop-into').forEach(r => r.classList.remove('is-drop-above', 'is-drop-below', 'is-drop-into'));
        const over = doc.elementFromPoint(e.clientX, e.clientY), r = over && over.closest && over.closest('.ce-layer');
        drag.target = null;
        if (r && r !== drag.row) {
          const b = r.getBoundingClientRect(), te = entry(r.dataset.id), above = e.clientY < b.top + b.height / 2;
          // (AIDOCK: as in Illustrator's Layers panel, a row let go over the middle of a group's row goes INTO that group, on top of what it holds)
          const into = !!(aiDock && te && te.it.kind === 'group' && (te.it.children || []).length && Math.abs(e.clientY - (b.top + b.height / 2)) < b.height / 4);
          r.classList.add(into ? 'is-drop-into' : above ? 'is-drop-above' : 'is-drop-below'); drag.target = { id: r.dataset.id, above, into };
        }
        const lb = layersEl.getBoundingClientRect(); if (e.clientY < lb.top + 18) layersEl.scrollTop -= 8; else if (e.clientY > lb.bottom - 18) layersEl.scrollTop += 8;
      });
      const end = e => {
        const d = drag; drag = null; if (!d) return;
        try { layersEl.releasePointerCapture(d.pid); } catch (er) { /* fine */ }
        layersEl.querySelectorAll('.is-drop-above,.is-drop-below,.is-drop-into,.is-dragging').forEach(r => r.classList.remove('is-drop-above', 'is-drop-below', 'is-drop-into', 'is-dragging'));
        if (!d.live) { rowClick(d.id, e); return; }
        if (d.target && d.target.into) { const g = entry(d.target.id), kids = g ? g.it.children || [] : []; if (kids.length) moveLayer(d.id, kids[kids.length - 1].id, true); return; }
        if (d.target) moveLayer(d.id, d.target.id, d.target.above);
      };
      // (28 Oct 2026: a row under the pointer lights its part on the charm, as the charm's own hover does)
      layersEl.addEventListener('pointerover', e => { if (drag || S.g) return; const r = e.target.closest('.ce-layer'), id = r ? r.dataset.id : null; if (id !== S.hover) { S.hover = id; renderUI(); } });
      layersEl.addEventListener('pointerleave', () => { if (S.hover && !S.g) { S.hover = null; renderUI(); } });
      layersEl.addEventListener('pointerup', end); layersEl.addEventListener('pointercancel', () => { drag = null; renderLayers(true); });
      layersEl.addEventListener('click', e => {
        const b = e.target.closest('[data-lact]'); if (!b) return;
        const id = b.closest('.ce-layer').dataset.id;
        e.stopPropagation();
        // (AIDOCK: Illustrator's own clicks on a row, ⌥ on the eye or the lock, ⌘ on the eye, the target and the selection square, are the dock file's; a plain one is as before)
        if (aiDock && typeof aiDock.lact === 'function') { let used = false; try { used = aiDock.lact(b.dataset.lact, id, e); } catch (er) { xErr('aiDock.lact', er); } if (used) return; }
        if (b.dataset.lact === 'eye') toggleFlag(id, 'hidden');
        else if (b.dataset.lact === 'lock') toggleFlag(id, 'locked');
        else if (b.dataset.lact === 'twist') { if (S.open.has(id)) S.open.delete(id); else S.open.add(id); renderLayers(); }
      });
      layersEl.addEventListener('dblclick', e => {
        const nameEl = e.target.closest('.ce-layer__name'); if (!nameEl) return;
        const id = nameEl.closest('.ce-layer').dataset.id, en = entry(id); if (!en) return;
        nameEl.innerHTML = `<input type="text" value="${esc(rowName(en.it))}" aria-label="Layer name" maxlength="60">`;
        const inp = nameEl.querySelector('input'); inp.focus(); inp.select();
        let done2 = false;
        const fin2 = keep => { if (done2) return; done2 = true; if (keep) rename(id, inp.value); renderLayers(true); };
        inp.addEventListener('blur', () => fin2(true));
        inp.__ceKey = ev => { if (ev.key === 'Enter') { ev.preventDefault(); fin2(true); } else if (ev.key === 'Escape') { ev.preventDefault(); fin2(false); } };
      });
      layersEl.addEventListener('contextmenu', e => {
        const row = e.target.closest('.ce-layer'); if (!row) return;
        e.preventDefault(); const id = row.dataset.id, en = entry(id);
        if (en && !en.it.locked && !S.sel.includes(id)) setSel([id]);
        openCtx(e.clientX, e.clientY, 'layers');
      });
    }
    function rowClick(id, e) {
      const en = entry(id); if (!en) return;
      if (S.editing) closeEditor();
      if (en.it.locked) { setSel([]); return; }
      if (e.metaKey || e.ctrlKey || e.shiftKey) setSel(S.sel.includes(id) ? S.sel.filter(s => s !== id) : S.sel.concat(id));
      else setSel([id]);
      if (S.tool !== 'select' && S.tool !== 'marquee') setTool('select');
    }
    /** A row dropped above or below another: the item moves next to it, in that row's group (a row is drawn above the one under it: above means later in the list). */
    function moveLayer(id, targetId, above) {
      if (id === targetId) return;
      let next = normaliseAncestors(items(), [id, targetId], geo);
      let ixm = indexTree(next, geo);
      const me = ixm.get(id), te = ixm.get(targetId); if (!me || !te) return;
      if (te.anc.includes(id)) return;   // not into itself
      const moving = pushDown(me.it, null, geo, me.P, true);
      next = removeIds(next, [id], true); ixm = indexTree(next, geo);
      const t2 = ixm.get(targetId); if (!t2) return;
      const pid = t2.parent ? t2.parent.id : null;
      const list = (pid == null ? next : t2.parent.children).slice();
      const at = list.findIndex(x => x.id === targetId);
      list.splice(above ? at + 1 : at, 0, moving);
      commit(pruneEmpty(setListIn(next, pid, list)), [id]);
    }

    /* ── faces ── */
    function applyFaceView() { S.hover = null; ixFor = null; layersFor = null; els.clear(); itemsG.innerHTML = ''; fit(); }
    function switchFace(f) {
      if (!S.faces[f] || f === S.face) return;
      if (S.editing) closeEditor();
      xCommit();
      abandon();
      S.face = f; S.sel = []; applyFaceView(); refresh();
    }

    /* ── keyboard: ONE listener, on the window, in the capture phase, so the page under the editor never sees a key while it is open (the Engraving card's own A,
       S and arrows must not fire behind it), and every key the editor uses is handled here ── */
    const isField = t => t && (/^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName) || t.isContentEditable);
    // (the Illustrator workspace: charm-nest-ce-ai-keys.js and the handle the menu bar is given, CharmEditor.current.ai; either missing, the editor's own keys and menu)
    const aiKeys = () => (root.CharmEditorAiKeys && typeof root.CharmEditorAiKeys.key === 'function' ? root.CharmEditorAiKeys : null);
    const aiW = () => (api.current && api.current.ai && typeof api.current.ai.st === 'function' ? api.current.ai : null);
    // (CE TEXT, 28 Oct 2026: a key pressed in a popover over the editor that is not the editor's own, the emoji picker of the words box, is that popover's: its arrows, Enter and Esc)
    const notOurs = e => { const t = e.target; return !!(t && t.nodeType === 1 && t !== doc.body && t !== doc.documentElement && t !== layer && !rootEl.contains(t)); };   // (CES1: the editor's own dialog is the editor's)
    function onKey(e) {
      if (!rootEl.isConnected) return;
      if (notOurs(e)) return;
      e.stopPropagation();
      const t = e.target, meta = e.metaKey || e.ctrlKey, k = e.key;
      if (S.g && S.g.live && S.g.ev && /^(Shift|Control|Alt|Meta)$/.test(k)) { e.preventDefault(); remodify(e); return; }
      if (S.g && S.g.live && S.g.kind === 'draw' && S.g.tool === 'polygon' && (k === 'ArrowUp' || k === 'ArrowDown')) { e.preventDefault(); S.sides = clamp((Math.round(S.sides) || 6) + (k === 'ArrowUp' ? 1 : -1), 3, 24); remodify(e); return; }
      if (S.ask) { if (k === 'Escape') { e.preventDefault(); S.ask.done(false); } return; }
      if (S.editing && t === S.editing.ta) {
        if (k === 'Escape' || (k === 'Enter' && !e.shiftKey)) { e.preventDefault(); closeEditor(); }
        return;
      }
      if (t && t.__ceKey) { t.__ceKey(e); return; }
      if (isField(t)) { fieldKey(e); return; }
      if (k === 'Escape' && rootEl.querySelector('.ce-menu:not([hidden])')) { e.preventDefault(); closeMenus(); return; }
      { const xt = xTool(S.tool); if (xt && typeof xt.onKey === 'function' && k !== ' ' && e.code !== 'Space') { const r = xCall(xt, 'onKey', e); if (r === 'open') { e.preventDefault(); return; } if (r === true || e.defaultPrevented) { e.preventDefault(); xCommit(); return; } } }
      // (the Illustrator workspace, 28 Oct 2026: Illustrator's keys, charm-nest-ce-ai-keys.js's one dispatcher over the menu bar's catalog, before the editor's own older ones below,
      //  which stay for what the catalog leaves to the editor (the clipboard, undo, the arrows, Delete, Esc, Space) and for a page without that file)
      { const AK = aiKeys(), w = aiW(); if (AK && w) { let used = false; try { used = AK.key(e, w); } catch (er) { xErr('the keys', er); } if (used) return; } }
      if (k === ' ' || e.code === 'Space') { e.preventDefault(); if (!S.space) { S.space = true; stage.classList.add('is-space'); } return; }
      const kl = k.length === 1 ? k.toLowerCase() : k;
      if (meta) {
        if (kl === 'z') { e.preventDefault(); if (e.shiftKey) redo(); else undo(); return; }
        // (⌘Y is Illustrator's Outline view, 28 Oct 2026, Design & Engrave: charm-nest-ce-extras.js; redo is ⇧⌘Z, as in Illustrator)
        if (kl === 'a') { e.preventDefault(); selectAll(); return; }
        if (kl === 'c') { if (!X.importers.length) e.preventDefault(); if (copySel()) xCopied(); return; }
        if (kl === 'x') { if (!X.importers.length) e.preventDefault(); const c0 = S.clip; cutSel(); if (S.clip !== c0) xCopied(); return; }
        if (kl === 'v') { if (X.importers.length) { xPasteSoon(e.shiftKey); return; } e.preventDefault(); paste(e.shiftKey); return; }
        if (kl === 'd') { e.preventDefault(); if (typeof api.beforeDuplicate === 'function' && api.beforeDuplicate(ectx, e) === true) return; duplicate(); return; }
        if (kl === 'g') { e.preventDefault(); if (e.shiftKey) ungroupSel(); else groupSel(); return; }
        if ((kl === 'b' || kl === 'i') && !e.shiftKey && !e.altKey && (selLeaves().some(l => l.kind === 'text') || S.tool === 'text')) { e.preventDefault(); toggleTextStyle(kl === 'b' ? 'bold' : 'italic'); return; }   // (CETEXT: ⌘B / ⌘I, as in every editor)
        if (k === ']' || k === '}' || e.code === 'BracketRight') { e.preventDefault(); arrangeSel(e.shiftKey ? 'front' : 'forward'); return; }
        if (k === '[' || k === '{' || e.code === 'BracketLeft') { e.preventDefault(); arrangeSel(e.shiftKey ? 'back' : 'backward'); return; }
        if (k === '0' || e.code === 'Digit0' || e.code === 'Numpad0') { e.preventDefault(); fit(); return; }
        if (k === '1' || e.code === 'Digit1' || e.code === 'Numpad1') { e.preventDefault(); zoomTo(100); return; }
        if (k === '2' || e.code === 'Digit2' || e.code === 'Numpad2') { e.preventDefault(); zoomToBox(selBox()); return; }
        if (k === '=' || k === '+' || e.code === 'NumpadAdd') { e.preventDefault(); zoomCmd('in'); return; }
        if (k === '-' || k === '_' || e.code === 'NumpadSubtract') { e.preventDefault(); zoomCmd('out'); return; }
        if (kl === 's') { e.preventDefault(); save(); return; }
        if (kl === 'u') { e.preventDefault(); S.smart = !S.smart; saveOpts(); syncProps(); say(S.smart ? 'Smart guides on: parts snap to each other and to the charm' : 'Smart guides off', 1600); return; }
        xKeyRun(e);
        return;
      }
      if (/^Arrow(Left|Right|Up|Down)$/.test(k)) {
        if (!S.sel.length) return;
        e.preventDefault();
        const st = (e.shiftKey ? NUDGE_BIG_MM : NUDGE_MM) * PT;
        nudge(k === 'ArrowLeft' ? -st : k === 'ArrowRight' ? st : 0, k === 'ArrowUp' ? -st : k === 'ArrowDown' ? st : 0);
        return;
      }
      if (k === 'Delete' || k === 'Backspace') { if (S.sel.length) { e.preventDefault(); deleteSel(); } return; }
      if (k === 'Enter') { const es = selEntries(); if (es.length === 1 && es[0].it.kind === 'text') { e.preventDefault(); openEditor(es[0].it.id); } return; }
      if (k === 'Escape') { e.preventDefault(); if (S.g) { abandon(); return; } if (S.sel.length) { setSel([]); return; } if (S.tool !== 'select') { setTool('select'); return; } requestClose(); return; }
      if (e.altKey) { xKeyRun(e); return; }
      // (28 Oct 2026: \ is Illustrator's line too; M and L keep the marquee and the line, which the editor's tests and the live-feedback test press for them)
      const map = { v: 'select', m: 'marquee', t: 'text', r: 'rect', e: 'ellipse', l: 'line', '\\': 'line', h: 'hand' };
      if (map[kl]) { e.preventDefault(); setTool(map[kl]); return; }
      if (k === '!' || (e.shiftKey && e.code === 'Digit1')) { e.preventDefault(); fit(); return; }
      if (k === '@' || (e.shiftKey && e.code === 'Digit2')) { e.preventDefault(); zoomToBox(selBox()); return; }
      xKeyRun(e);
    }
    function onKeyUp(e) {
      if (!rootEl.isConnected) return;
      if (notOurs(e)) return;
      e.stopPropagation();
      { const AK = aiKeys(), w = aiW(); if (AK && w) try { AK.keyUp(e, w); } catch (er) { xErr('the keys', er); } }
      if (e.key === ' ' || e.code === 'Space') { S.space = false; stage.classList.remove('is-space'); }
      if (S.g && S.g.live && S.g.ev && /^(Shift|Control|Alt|Meta)$/.test(e.key)) remodify(e);
    }
    /** The drag in hand made again where the pointer is, with the keys as they now are: Ctrl, Alt or Shift pressed or let go counts at once, not at the next movement. */
    function remodify(ke) { const g = S.g; if (!g || !g.ev) return; onMove(Object.assign({}, g.ev, { shiftKey: ke.shiftKey, altKey: ke.altKey, ctrlKey: ke.ctrlKey, metaKey: ke.metaKey, target: stage })); }
    const evOf = e => ({ clientX: e.clientX, clientY: e.clientY, pointerType: e.pointerType, pointerId: e.pointerId });
    /** The cursor of the gesture in hand, over everything, until the hand lifts. */
    function busy(c) { stage.style.setProperty('--gcur', c); stage.classList.add('is-busy'); }
    function saveOpts() { try { if (root.localStorage) root.localStorage.setItem('ce.opts', JSON.stringify({ grid: S.grid, snapGrid: S.snapGrid, smart: S.smart })); } catch (e) { /* fine */ } }
    function fieldKey(e) {
      const el = e.target, f = el.dataset && el.dataset.f; if (!f) return;
      const k = e.key;
      if (k === 'Enter') { e.preventDefault(); el.blur(); return; }
      if (k === 'Escape') { e.preventDefault(); el.__revert = true; el.blur(); return; }
      if (k === 'ArrowUp' || k === 'ArrowDown') {
        e.preventDefault();
        const up = k === 'ArrowUp' ? 1 : -1;
        const thick = f === 'wt' || f === 'lw';
        const step = f === 'r' ? (e.shiftKey ? 15 : 1) : f === 'pt' ? (e.shiftKey ? 2 : 0.5) : thick ? (e.shiftKey ? 0.05 : WT_STEP_MM) : (e.shiftKey ? 1 : 0.1);
        const base = fin(numIn(el.value)) ? numIn(el.value) : f === 'wt' ? 0 : f === 'lw' ? LW_LASER_PT * MM : 0; let v = Math.round((base + up * step) * 1000) / 1000;
        if (f === 'w' || f === 'h' || f === 'pt') v = Math.max(step, v);
        if (f === 'wt') v = clamp(v, WT_MIN_MM, WT_MAX_MM); if (f === 'lw') v = clamp(v, LW_MIN_MM, LW_MAX_MM);
        el.value = f === 'wt' ? fmtWt(v) : trim(v, 3);
        if (f === 'pt') setTextSize(v); else if (f === 'wt') setWeightMm(v, true); else if (f === 'lw') setStrokeMm(v, true); else commitField(f, v);
        el.__v0 = el.value;
      }
    }

    /* ── closing ── */
    function dirty() {
      for (const f of Object.keys(S.faces)) { const F = S.faces[f]; if (F.items === F.base) continue; if (changeCount(diffFace(exportItems(F.base, geo), exportItems(F.items, geo)))) return true; }
      return false;
    }
    function result() {
      const faces = {}, changes = {};
      for (const f of ['front', 'back']) {
        const F = S.faces[f]; if (!F || !(opts.faces && opts.faces[f])) continue;
        const out = exportItems(shapeTurn(F), geo);   // (SHAREDSHAPE: a turned coin is handed back as it stands on the charm)
        faces[f] = Object.assign({}, F.docIn, { face: f, unitPt: true, frame: Object.assign({}, F.frame), items: out });
        changes[f] = diffFace(exportItems(F.base, geo), out);
      }
      return { faces, changes };
    }
    function ask(o) {
      return new Promise(res => {
        const box = doc.createElement('div'); box.className = 'ce-ask';
        box.innerHTML = `<div class="ce-ask__card" role="alertdialog" aria-modal="true" aria-label="${esc(o.title)}"><h3>${esc(o.title)}</h3><p>${esc(o.text)}</p><div class="ce-ask__b">`
          + `<button class="ce-btn ce-btn--ghost" type="button" data-ask="no">${esc(o.no)}</button><button class="ce-btn ce-btn--ink" type="button" data-ask="yes">${esc(o.yes)}</button>${o.alt ? `<button class="ce-btn ce-btn--gold" type="button" data-ask="alt">${esc(o.alt)}</button>` : ''}</div></div>`;
        win.appendChild(box);
        S.ask = { done: v => { if (!S.ask) return; S.ask = null; box.remove(); try { win.focus({ preventScroll: true }); } catch (e) { /* fine */ } res(v); } };
        box.addEventListener('click', ev => { const b = ev.target.closest('[data-ask]'); if (b) S.ask.done(b.dataset.ask === 'alt' ? 'alt' : b.dataset.ask === 'yes'); else if (ev.target === box) S.ask.done(false); });
        requestAnimationFrame(() => { const nb = box.querySelector(o.focus === 'yes' ? '[data-ask="yes"]' : '[data-ask="no"]'); if (nb) nb.focus(); });
      });
    }
    async function requestClose() {
      if (S.ask) return;
      if (S.editing) closeEditor();
      abandon();
      if (!dirty()) { finish(null); return; }
      // (REPOONLY: a repository edit is kept by Update repository: once the drawing as it stands is in the repository, nothing is lost by closing)
      if (opts.saveOff) { const rp = rootEl.querySelector('.ce-repo'); if (rp && rp.dataset.done === '1' && rp.dataset.dirty !== '1') { finish(null); return; } }
      const yes = await ask({ title: 'Leave without saving?', text: opts.saveOff ? 'The changes you made to this charm are not in the Master Charm Repository. Nothing is kept until you press Update repository.' : 'The changes you made to this charm will be lost. Nothing is kept until you press Save.', yes: 'Discard changes', no: 'Keep editing' });
      if (yes) finish(null);
    }
    /** CES1: the workspace brought in front of every window open now (its dialog shown modally again, last) and given the keys: Edit Design pressed while it is already open. */
    function raise() {
      if (finished) return false;
      if (layer && layer.isConnected) { try { const keep = layer.open; if (keep) { layer.close(); } layer.showModal(); } catch (e) { /* shown as it stands */ } }
      else if (rootEl.parentNode && rootEl.parentNode.lastElementChild !== rootEl) rootEl.parentNode.appendChild(rootEl);
      try { const t = S.editing && S.editing.ta && S.editing.ta.isConnected ? S.editing.ta : S.ask ? rootEl.querySelector('.ce-ask [data-ask]') : win; (t || win).focus({ preventScroll: true }); } catch (e) { /* fine */ }
      return true;
    }
    /** CES1 (Paul, 9 Nov 2026: "if it is already [open] and not given order or piece, then that particular piece or order must open in the charm editor"): another charm is asked for while this one
     *  is open. Nothing changed: the workspace closes at once. Changes: asked over the work: "Save and switch" (saved as Save saves, the caller's own check first: a save it refuses keeps the
     *  workspace open), "Discard and switch", or "Cancel" (nothing else opens). o.what names what is asked for. → Promise<true when the workspace is gone>. */
    async function requestSwitch(o) {
      o = o || {};
      if (finished) return true;
      raise();
      if (S.ask) return false;
      if (S.editing) closeEditor();
      abandon();
      if (!dirty()) { finish(null); return true; }
      const a = await ask({ title: 'Switch to another charm?', text: `You have changes to this charm that are not saved.${o.what ? ` ${o.what} is waiting to open.` : ''} Save them first, or leave them.`, yes: 'Discard and switch', no: 'Cancel', alt: 'Save and switch' });
      if (a === 'alt') { switching = true; try { await save(); } finally { switching = false; } return finished; }
      if (a === true) { finish(null); return true; }
      return false;
    }
    /** opts.back pressed: closed as Cancel closes (asked first when there are changes; "Save and go back" saves), then the caller's run. */
    async function requestBack() {
      if (S.ask || !back) return;
      if (S.editing) closeEditor();
      abandon();
      if (dirty()) {
        const a = await ask({ title: 'Leave without saving?', text: 'The changes you made to this charm will be lost. Nothing is kept until you press Save.', yes: 'Discard changes', no: 'Keep editing', alt: 'Save and go back' });
        if (a === 'alt') { wentBack = true; save(); return; }
        if (a !== true) return;
      }
      wentBack = true; finish(null);
    }
    /* EDITSAVE (Paul, 28 Oct 2026, order 4211572095: "The editor closed, nothing he did shows on the card", the card saying "Not saved · …" after the work was gone): the caller's
       opts.check(result) is asked BEFORE the workspace closes. A save it would refuse leaves the editor open, everything the person made still in it, and says plainly which part and why
       (refuse); only a save it would keep closes the workspace. */
    let checking = false, switching = false;   // (CES1 switching: a "Save and switch": the result says so, so the caller's after-save window does not come up over the charm asked for next)
    async function save() {
      if (S.ask || checking || finished) return;
      // (REPOONLY, Paul 27 Nov 2026: "The Blue Save button should be disabled in this Charm Edit mode": a master opened from the Master Charm Repository is saved by Update repository alone; Save and Mod+S say so)
      if (opts.saveOff) { say(opts.saveOff === true ? 'This charm is edited for the Master Charm Repository: press Update repository to save it' : String(opts.saveOff)); return; }
      if (S.editing) closeEditor();
      abandon();
      const r = result();
      if (typeof opts.check === 'function') {
        // (PICBUSY, Paul 28 Oct 2026: "There must be feedback spinners everywhere": Save says it is saving, with the app's ring, until the save is checked; the pictures elsewhere then say Updating until they are drawn)
        checking = true; const sb = $('[data-act="save"]'), was = sb ? sb.innerHTML : ''; if (sb) { sb.disabled = true; sb.setAttribute('aria-busy', 'true'); sb.innerHTML = ((root.CNPicBusy && root.CNPicBusy.inline) ? root.CNPicBusy.inline() : '') + 'Saving…'; }
        let no = null;
        try { no = await opts.check(r); } catch (e) { no = { lines: [{ text: String((e && e.message) || e || 'the save could not be checked') }] }; }
        finally { checking = false; if (sb) { sb.disabled = false; sb.removeAttribute('aria-busy'); sb.innerHTML = was; } }
        if (finished) return;
        if (no && Array.isArray(no.lines) && no.lines.length) { wentBack = false; refuse(no, r); return; }
      }
      if (switching) r.switched = true;
      finish(r);
    }
    /** What cannot be kept, said over the open workspace: { title?, text?, lines: [{ face?, id?, text }] }. The first part named is selected on its face (and the view goes to that face),
     *  so the person sees which one it is; nothing of the work changes. One button: Keep editing. */
    function refuse(no, r) {
      const lines = (no.lines || []).filter(l => l && l.text).slice(0, 8), first = lines.find(l => l.id != null && S.faces[l.face || S.face]);
      if (first) {
        const f = first.face && S.faces[first.face] ? first.face : S.face; if (f !== S.face) switchFace(f);
        const ids = lines.filter(l => (l.face || f) === f && l.id != null).map(l => String(l.id)).filter(id => { const e = entry(id); return e && !e.it.locked; });
        if (ids.length) setSel(ids);
      }
      const box = doc.createElement('div'); box.className = 'ce-ask ce-refuse';
      const title = no.title || 'Not saved yet';
      box.innerHTML = `<div class="ce-ask__card" role="alertdialog" aria-modal="true" aria-label="${esc(title)}"><h3>${esc(title)}</h3>`
        + `<ul class="ce-refuse__list">${lines.map(l => `<li>${l.face ? `<b>${esc(fname(l.face))}</b> · ` : ''}${esc(l.text)}</li>`).join('')}</ul>`
        + `<p>${esc(no.text || 'Everything you made is still here. Change or delete what is listed, then press Save again.')}</p><div class="ce-ask__b"><button class="ce-btn ce-btn--ink" type="button" data-ask="yes">Keep editing</button>${no.proceed && r ? `<button class="ce-btn ce-btn--gold" type="button" data-ask="go">${esc(String(no.proceed))}</button>` : ''}</div></div>`;
      win.appendChild(box);
      S.ask = { done: () => { if (!S.ask) return; S.ask = null; box.remove(); try { win.focus({ preventScroll: true }); } catch (e) { /* fine */ } } };
      // (SHAREDSHAPE, 29 Oct 2026: a check may offer a choice, no.proceed ("Save anyway"): the save goes on with the work as it is)
      box.addEventListener('click', ev => { const b = ev.target.closest('[data-ask]'); if (b || ev.target === box) { S.ask.done(); if (b && b.dataset.ask === 'go' && no.proceed && r && !finished) finish(r); } });
      requestAnimationFrame(() => { const b = box.querySelector('[data-ask]'); if (b) b.focus(); });
    }
    let finished = false;
    function finish(v) {
      if (finished) return; finished = true;
      autoStop(v);
      root.removeEventListener('keydown', onKey, true); root.removeEventListener('keyup', onKeyUp, true); root.removeEventListener('resize', onResize); root.removeEventListener('blur', onBlur);
      root.removeEventListener('keydown', viewKey, true); root.removeEventListener('keyup', viewKeyUp, true);
      doc.removeEventListener('fullscreenchange', onFullscreen);
      root.removeEventListener('keydown', aiMenuKey, true); root.removeEventListener('keyup', aiMenuKeyUp, true);
      try { if (doc.fullscreenElement === rootEl && doc.exitFullscreen) { const p = doc.exitFullscreen(); if (p && p.catch) p.catch(() => { /* fine */ }); } } catch (e) { /* fine */ }
      if (AIS) { try { AIS.closeAll(); } catch (e) { /* fine */ } AIS = null; }
      xClose(v);
      if (ro) ro.disconnect();
      /* CES3 (Paul, 9 Nov 2026: "the charm editor closes before any pop-ups appear ... Please ensure the editor stays open until all the selections/options have been chosen by the user from all
         relevant popups ... If there needs to be a delay then add a quick progress bar"): opts.hold and a save: the workspace stays where it is, still and covered by a progress bar ("Saving…"),
         under the windows that come after Save, until the caller lets it go (CharmEditor.release) or the next workspace opens in its place (Keep editing). */
      if (opts.hold && v && !wentBack) {
        try { const hb = doc.createElement('div'); hb.className = 'ce-hold'; hb.setAttribute('role', 'status'); hb.innerHTML = '<div class="ce-hold__card"><b data-hold-say>Saving…</b><div class="ce-hold__bar"><i></i></div></div>'; win.appendChild(hb); } catch (e) { /* the workspace as it was */ }
        heldGhost = { root: rootEl, layer, overflow: prevOverflow, prevFocus };
      } else {
        if (rootEl.parentNode) rootEl.parentNode.removeChild(rootEl);
        if (layer) { try { if (layer.open) layer.close(); } catch (e) { /* fine */ } layer.remove(); }   // (CES1: the editor's own top-layer dialog goes with it)
      }
      if (!heldGhost || heldGhost.root !== rootEl) doc.documentElement.style.overflow = prevOverflow;
      if (!heldGhost || heldGhost.root !== rootEl) { try { if (prevFocus && prevFocus.focus) prevFocus.focus({ preventScroll: true }); } catch (e) { /* the page moved on */ } }
      done(v);
      if (wentBack && back && back.run) { try { back.run(v); } catch (e) { /* the caller's own */ } }
    }

    /* ── the extension points (the header's EXTENSION POINTS, 28 Oct 2026): the ctx every tool, command, importer and panel is handed, the one undo step their changes
       gather into, and the chrome that calls them ── */
    let xPending = null, xStale = false;   // (the work as it was before an extension's first change since its last step; the Layers not yet redrawn for live changes)
    const xErr = (where, er) => { try { root.console && root.console.error('CharmEditor extension ' + where + ':', er); } catch (e2) { /* fine */ } };
    function xCall(t, name, e) {
      const fn = t && t[name]; if (typeof fn !== 'function') return undefined;
      const p = e && typeof e.clientX === 'number' ? fromClient(e.clientX, e.clientY) : null;
      try { return fn.call(t, ectx, e, p ? { x: p[0], y: p[1] } : null); } catch (er) { xErr(t.id + '.' + name, er); return undefined; }
    }
    function xApply(next, sel) {
      if (S.editing) closeEditor();
      if (!xPending) xPending = snapshot();
      setItems(next); ixFor = null;
      const ixm = ix(); S.sel = topmost((sel || S.sel).filter(id => pickable(ixm, id)), ixm);
      render(); renderUI(); syncProps(); xStale = true;
    }
    /** The extensions' changes since the last step become ONE step of history (nothing changed: no step). */
    function xCommit(label) {
      const was = xPending; xPending = null;
      const changed = !!was && was.items !== (S.faces[was.face] || {}).items;
      if (changed) { if (label) was.label = String(label); S.hist.push(was); S.nudgeAt = 0; }
      if (changed || xStale) { xStale = false; refresh(); }
      return changed;
    }
    function xAdd(list, o) {
      o = o || {};
      const add = prepIn((Array.isArray(list) ? list : [list]).filter(Boolean).map(it => Object.assign({ source: 'added', hidden: false, locked: false }, it)), []);
      if (!add.length) return [];
      let next = items();
      const pe = o.parent != null ? entry(String(o.parent)) : null;
      if (pe && pe.it.kind === 'group') {
        // inside a group, in face coordinates: the group's transform (and those above it) pushed into its children first
        const pid = pe.it.id; next = normaliseAncestors(next, [pid], geo);
        const g = pushDown(indexTree(next, geo).get(pid).it, null, geo, I, true);
        next = replaceIn(next, new Map([[pid, Object.assign({}, g, { children: (g.children || []).concat(add) })]]));
      } else next = next.concat(add);
      xApply(next, o.select === false ? null : add.map(a => a.id));
      return add.map(a => a.id);
    }
    function xReplace(map) {
      const m = map instanceof Map ? map : new Map(Object.entries(map || {})), clean = new Map();
      for (const [id, it] of m) { const k = String(id); if (!entry(k)) continue; clean.set(k, it ? Object.assign({}, it, { id: it.id != null ? String(it.id) : k }) : null); }
      if (!clean.size) return false;
      xApply(replaceIn(items(), clean), S.sel.filter(id => clean.get(id) !== null)); return true;
    }
    function xRemove(ids) {
      const list = (Array.isArray(ids) ? ids : [ids]).map(String).filter(id => entry(id));
      if (!list.length) return false;
      xApply(removeIds(items(), list), S.sel.filter(id => !list.includes(id))); return true;
    }
    let sayT = 0, sayN = 0;
    /** A short line over the work area (ms 0: until the next one). */
    function alphaFind() {
      const tx = selEntries().filter(e => e.it.kind === 'text'), id = tx.length ? tx[0].it.id : S.editing ? S.editing.id : null;
      if (!id) { say('Select the words first (or add words with the Text tool), then find the letters of another alphabet for them.', 4200); return; }
      if (!S.editing || S.editing.id !== id) openEditor(id);
      // (the words box gets its buttons from charm-nest-ce-text.js as it appears: the finder's own button is pressed once it is there)
      // (the words box opens with its words selected, ready to be typed over: the finder ADDS to them, so the caret goes to their end first)
      let n = 0; const go = () => { const b = stage.querySelector('.ce-tx-alpha'); if (b) { const ta = stage.querySelector('textarea.ce-editor'); if (ta && ta.selectionStart === 0 && ta.selectionEnd === ta.value.length && ta.value) ta.setSelectionRange(ta.value.length, ta.value.length); b.click(); return; } if (++n < 20) root.requestAnimationFrame(go); else say('The other alphabets are not loaded on this page: reload it.', 4200); };
      root.requestAnimationFrame(go);
    }
    function say(text, ms) {
      const el = $('.ce-say'); if (!el) return; sayN++; clearTimeout(sayT);
      if (!text) { el.classList.remove('is-in'); return; }
      el.textContent = String(text); el.classList.add('is-in');
      if (ms !== 0) sayT = setTimeout(() => el.classList.remove('is-in'), fin(ms) && ms > 0 ? ms : 2600);
    }
    const ectx = {
      repo: opts.repo && typeof opts.repo === 'object' ? opts.repo : null,   // (REPOEDIT, 17 Nov 2026: the ONE repository entry this drawing came from, as whoever opened the editor says it: charm-nest-ce-repo.js)
      get doc() { return { face: S.face, unitPt: true, frame: Object.assign({}, frame()), items: items() }; },
      face: () => S.face, items: () => items(), selection: () => S.sel.slice(), frame: () => Object.assign({}, frame()), zoom: () => zoomPct(), tool: () => S.tool,
      select: ids => setSel((Array.isArray(ids) ? ids : ids == null ? [] : [ids]).map(String)),
      addItems: (list, o) => xAdd(list, o), replaceItems: map => xReplace(map), removeItems: ids => xRemove(ids), commit: label => xCommit(label),
      clientOf: (x, y) => { const b = sb(), p = toStage(x, y); return { x: b.l + p[0], y: b.t + p[1] }; },
      pointOf: (cx, cy) => fromClient(cx, cy), stageOf: (x, y) => toStage(x, y), view: () => V(),
      setZoom: (pct, about) => { if (!fin(+pct)) return; const b = sb(); if (about && fin(about.x) && fin(about.y)) zoomAtStage(+pct / 100 * PX100, about.x - b.l, about.y - b.t); else zoomTo(+pct); },
      zoomToBox: bb => { if (Array.isArray(bb) && bb.length === 4 && bb.every(fin)) zoomToBox(bb); },
      geo, model, entry: id => { const e = entry(String(id)); return e ? { it: e.it, P: e.P, parent: e.parent } : null; },
      say: (text, ms) => say(text, ms), redraw: () => { renderUI(); if (!(S.g && S.g.live)) xBar(); }, setTool: id => setTool(String(id)), root: rootEl, stage,
      /* (28 Oct 2026, live feedback for an extension's own gestures) snap(x, y, ev) -> [x, y]: the point on the smart guides (Alt in ev pauses them), the guides drawn with the
         live read-out; live({ box: [x0, y0, x1, y1] pt, text?, angle? } | null): the size chip beside the box (default "W × H mm") and the X / Y / W / H fields; both end with the gesture */
      snap: (x, y, ev) => {
        const f = frame(), far = !xSnap.T || xSnap.items !== items() || Math.hypot(x - xSnap.x, y - xSnap.y) > Math.max(f.wPt, f.hPt) / 4;
        if (far) xSnap = { T: alignTargets([x, y, x, y], true), items: items(), x, y };
        const r = snapPt(x, y, xSnap.T, ev); S.xLive = Object.assign({}, S.xLive, { guides: r.guides }); return [r.x, r.y];
      },
      live: o => {
        if (!o || !Array.isArray(o.box)) { S.xLive = null; renderUI(); return; }
        const b = o.box, f = frame(), w = (b[2] - b[0]) * MM, hh = (b[3] - b[1]) * MM;
        S.xLive = Object.assign({}, S.xLive, { box: b, text: o.text != null ? String(o.text) : `${fmtMm(w)} × ${fmtMm(hh)} mm` });
        liveFields({ x: (b[0] - zeroPt()[0]) * MM, y: (b[1] - zeroPt()[1]) * MM, w, h: hh, r: fin(o.angle) ? o.angle : 0 }); renderUI();
      }
    };
    let xSnap = {};
    // tools
    const xTip = id => { const t = xTool(id); return t ? [String(t.title || t.id), String(t.tip || t.hint || ''), xKeyOf(t)] : null; };
    function xArm(was, now) {
      if (was === now) return;
      const a = xTool(was), b = xTool(now);
      if (a) xCall(a, 'onDisarm');
      S.xLive = null;
      if (b) { stage.dataset.xtool = String(b.id); stage.style.setProperty('--xcur', b.cursor ? String(b.cursor) : 'crosshair'); xCall(b, 'onArm'); } else delete stage.dataset.xtool;
    }
    /** A flyout's rail button shows the tool of it last picked (the Shapes button does this for its own three). */
    function xFlyButton(t) {
      const xt = xTool(t); if (!xt) return;
      for (const drop of $$('.ce-rail .ce-drop')) {
        const btn = drop.querySelector('.ce-drop__b'), item = drop.querySelector(`.ce-menu [data-tool="${cssEsc(String(t))}"]`);
        if (!btn || !item || btn.dataset.tool === String(t)) continue;
        btn.dataset.tool = String(t); btn.innerHTML = xIcon(xt);
        if (/^x-/.test(drop.dataset.drop || '')) btn.dataset.tip = String(t);
      }
    }
    // commands
    const xKeys = X.commands.map(c => ({ c, k: c.c.key ? parseKey(c.c.key) : null })).filter(x => x.k);
    const xEnabled = c => { if (typeof c.c.enabled !== 'function') return true; try { return !!c.c.enabled(ectx); } catch (er) { xErr(c.id + '.enabled', er); return false; } };
    function xRun(id) {
      const c = X.commands.find(x => x.id === id); if (!c || !xEnabled(c)) return;
      if (S.editing) closeEditor();
      abandon(); xCommit();
      const end = () => xCommit(c.c.title || c.id);
      let r; try { r = c.c.run.call(c.c, ectx); } catch (er) { xErr(c.id + '.run', er); }
      if (r && typeof r.then === 'function') r.then(end, er => { xErr(c.id + '.run', er); end(); }); else end();
    }
    function xKeyRun(e) {
      const kl = String(e.key || '').toLowerCase(), code = String(e.code || ''), mod = e.metaKey || e.ctrlKey;
      for (const { c, k } of xKeys) {
        if (k.mod !== mod || k.shift !== !!e.shiftKey || k.alt !== !!e.altKey) continue;
        if (kl !== k.key && code !== 'Key' + k.key.toUpperCase() && code !== 'Digit' + k.key) continue;
        e.preventDefault(); xRun(c.id); return true;
      }
      if (!mod && !e.altKey) for (const t of X.tools) if (t.key && String(t.key).toLowerCase() === kl) { e.preventDefault(); setTool(String(t.id)); return true; }
      return false;
    }
    function xMenuHtml(onlyOn) {
      const groups = new Map();
      for (const c of X.commands) {
        if (c.c.menu === false || (onlyOn && c.c.context === false)) continue;
        const on = xEnabled(c); if (onlyOn && !on) continue;
        const gn = c.c.group ? String(c.c.group) : 'More'; if (!groups.has(gn)) groups.set(gn, []); groups.get(gn).push({ c, on });
      }
      let h = '';
      for (const [gn, list] of groups) {
        h += `<div class="ce-menu__head">${esc(gn)}</div>`;
        for (const { c, on } of list) h += `<button class="ce-item${on ? '' : ' is-off'}" type="button" data-xcmd="${esc(c.id)}" role="menuitem"${on ? '' : ' aria-disabled="true"'}>${typeof c.c.icon === 'string' ? c.c.icon : ''}${esc(c.c.title || c.id)}${c.c.key ? `<em>${esc(keyLabel(c.c.key))}</em>` : ''}</button>`;
      }
      return h;
    }
    let xBarKey = null;
    function xBar() {
      const el = $('.ce-xbar'), bar = X.commands.filter(c => c.c.bar && typeof c.c.icon === 'string');
      if (!el || !bar.length) return;
      // (written again only when what is enabled changes: a command may depend on more than the selection, as the anchors picked with Direct Selection)
      const on = bar.filter(xEnabled), key = on.map(c => c.id).join('|'); if (key === xBarKey) return;
      xBarKey = key;
      el.innerHTML = on.map(c => `<button class="ce-prop" type="button" data-xcmd="${esc(c.id)}" title="${esc(c.c.title || c.id)}${c.c.key ? ' (' + esc(keyLabel(c.c.key)) + ')' : ''}" aria-label="${esc(c.c.title || c.id)}">${c.c.icon}</button>`).join('');
      el.hidden = !on.length;
    }
    // importers: the Import button, a file dropped on the work area, a file pasted
    function xImporterFor(file) {
      const name = String((file && file.name) || '').toLowerCase(), type = String((file && file.type) || '').toLowerCase();
      return X.importers.find(i => (Array.isArray(i.accept) ? i.accept : []).some(a => {
        a = String(a).toLowerCase(); if (!a) return false;
        if (a[0] === '.') return name.endsWith(a);
        const pre = a.replace(/\*$/, ''); return !!type && (pre.endsWith('/') ? type.startsWith(pre) : type === pre);
      })) || null;
    }
    async function xImport(files, info) {
      let any = false;
      for (const f of Array.from(files || []).filter(Boolean)) {
        const imp = xImporterFor(f), nm = f.name || 'the file';
        if (!imp) { say(`${nm} cannot be opened here`); continue; }
        any = true;
        if (S.editing) closeEditor();
        abandon(); xCommit();
        say(`Importing ${nm}…`, 0); const n0 = sayN;
        try { await imp.run(ectx, f, Object.assign({ via: 'button' }, info)); xCommit(imp.title || 'Import'); if (sayN === n0) say(''); }
        catch (er) { xErr(imp.id + '.run', er); xCommit(imp.title || 'Import'); say(`Could not import ${nm}: ${String((er && er.message) || er).slice(0, 120)}`, 5000); }
      }
      return any;
    }
    function xPick() { const inp = $('.ce-file'); if (!inp || !X.importers.length) return; inp.accept = xAccept.join(','); inp.value = ''; inp.click(); }
    let xPasteT = 0, xPasteAt = 0, xCopyArm = false;
    function xCopied() { if (!X.importers.length) return; S.clipMark = 'charm-editor:' + Date.now().toString(36) + ':' + (++idSeq).toString(36); xCopyArm = true; if (S.clip && S.clip.length && S.clipFrom === S.ws) clipKeep({ items: S.clip, at: S.clipAt, ws: S.ws, frame: S.clipFrame, mark: S.clipMark }); }   // (KEEPCOPY)
    /** ⌘V with importers: the paste event says what the system clipboard holds; the editor's own copy wins when it is the newest (the copy event wrote its mark there),
     *  a file or image is imported, and with no paste event at all (a browser that sends none) the editor's own copy is pasted a moment later. */
    function xPasteSoon(shift) { clearTimeout(xPasteT); xPasteT = setTimeout(() => { xPasteT = 0; xPasteAt = Date.now(); paste(shift); }, 150); S.pasteShift = shift; }
    const onCopy = e => {
      if (!rootEl.isConnected || !xCopyArm || isField(e.target)) return;
      xCopyArm = false; e.stopPropagation();
      try { e.clipboardData.setData('text/plain', S.clipMark); e.preventDefault(); } catch (er) { /* fine: the editor's copy still pastes */ }
    };
    const onPaste = e => {
      if (!rootEl.isConnected || S.ask || isField(e.target)) return;
      e.stopPropagation();
      const waited = !!xPasteT; clearTimeout(xPasteT); xPasteT = 0;
      if (!waited && Date.now() - xPasteAt < 1000) return;   // (the editor's own copy was pasted already)
      const cd = e.clipboardData, txt = cd ? cd.getData('text/plain') : '', files = [];
      if (cd) { for (const f of Array.from(cd.files || [])) files.push(f); if (!files.length && cd.items) for (const it of Array.from(cd.items)) if (it.kind === 'file') { const f = it.getAsFile(); if (f) files.push(f); } }
      e.preventDefault();
      clipSync();   // (KEEPCOPY: a copy made in a workspace closed before this one is the editor's own copy too)
      const mine = !!(S.clip && S.clip.length) && (txt === S.clipMark || !files.some(f => xImporterFor(f)));
      if (mine) { paste(!!S.pasteShift); return; }
      if (files.length) xImport(files, { via: 'paste' });
    };
    const hasFiles = e => !!(e.dataTransfer && Array.from(e.dataTransfer.types || []).includes('Files'));
    // panels
    let xPanelOn = null; const xMounted = new Set();
    function xPanel(id) {
      const p = id != null ? X.panels.find(q => String(q.id) === String(id)) : null, el = $('.ce-xpanel'); if (!el) return;
      xPanelOn = p ? String(p.id) : null;
      el.hidden = !p; win.classList.toggle('has-xpanel', !!p);
      $$('[data-xtab]').forEach(b => { const on = b.dataset.xtab === xPanelOn; b.classList.toggle('is-on', on); b.setAttribute('aria-selected', String(on)); });
      $$('[data-xpanel]').forEach(b => b.classList.toggle('is-on', b.dataset.xpanel === xPanelOn));
      $$('.ce-xpanel__pane').forEach(pn => { pn.hidden = pn.dataset.pane !== xPanelOn; });
      if (p && !xMounted.has(xPanelOn)) { xMounted.add(xPanelOn); const pane = $$('.ce-xpanel__pane').find(pn => pn.dataset.pane === xPanelOn); try { p.mount(ectx, pane); } catch (er) { xErr(p.id + '.mount', er); } }
      try { if (root.localStorage && (root.innerWidth || 1000) > 900) root.localStorage.setItem('ce.xpanel', xPanelOn || '0'); } catch (er) { /* fine */ }
      requestAnimationFrame(() => { if (S.fitted) fit(); else applyView(); });
    }
    let xRaf = 0;
    function xChanged() {
      if (xRaf || (!xMounted.size && !X.onChange.length && !aiDock)) return;
      xRaf = requestAnimationFrame(() => { xRaf = 0; if (aiDock && typeof aiDock.update === 'function' && !finished) { try { aiDock.update(); } catch (er) { xErr('aiDock.update', er); } }
        for (const p of X.panels) if (xMounted.has(String(p.id)) && typeof p.update === 'function') { try { p.update(ectx); } catch (er) { xErr(p.id + '.update', er); } }
        for (const fn of X.onChange) { if (finished) break; try { fn(ectx); } catch (er) { xErr('onChange', er); } } });   // (CharmEditor.onChange: in the same frame as the panels' update)
    }
    function xClose(v) {
      clearTimeout(xPasteT); clearTimeout(sayT); if (xRaf) cancelAnimationFrame(xRaf);
      root.removeEventListener('paste', onPaste, true); root.removeEventListener('copy', onCopy, true);
      for (const fn of X.onClose) { try { fn(ectx, v); } catch (er) { xErr('onClose', er); } }
      for (const p of X.panels) if (xMounted.has(String(p.id)) && typeof p.unmount === 'function') { try { p.unmount(); } catch (er) { xErr(p.id + '.unmount', er); } }
      if (aiDock && typeof aiDock.unmount === 'function') { try { aiDock.unmount(); } catch (er) { xErr('aiDock.unmount', er); } }
    }

    /* ── THE ILLUSTRATOR WORKSPACE'S OWN ACTIONS (28 Oct 2026): what the menu bar, the Tools panel's foot and Illustrator's keys ask for that the editor had no single call for.
       Each is made of the editor's own calls (paste, arrange, setRole, setAll ...): nothing here changes what an edit does. ── */
    function saveView() { try { if (root.localStorage) root.localStorage.setItem('ce.view', JSON.stringify({ rulers: S.rulers, ref: S.ref })); } catch (e) { /* fine */ } }
    const refit = () => requestAnimationFrame(() => { if (!rootEl.isConnected) return; if (S.fitted) fit(); else { clampPan(); applyView(); } });
    /** Paste in Back (⌘B): the clipboard where it was copied, under everything. Paste in Front (⌘F) is the editor's paste in place, on top. */
    function pasteBack() { clipSync(); if (!S.clip || !S.clip.length) return; const add = pasteItems(S.clip, 0, 0, geo); commit(add.concat(items()), add.map(a => a.id)); }   // (KEEPCOPY)
    /** View ▸ Rulers (⌘R): the rulers shown or hidden; the charm stays where it is on screen. */
    function setRulers(on) { S.rulers = !!on; $('.ce-wrap').classList.toggle('is-norulers', !S.rulers); saveView(); queueRulers(); requestAnimationFrame(() => { if (rootEl.isConnected) applyView(); }); }
    /** The Toolbar in one column or two (the » at its top; Edit ▸ Preferences ▸ User Interface). */
    function setCols(n, keep) {
      $('.ce-rail').classList.toggle('is-2col', n === 2);
      if (!keep) { const A = aiShell(); if (A) A.setPrefs({ cols: n === 2 ? 2 : 1 }); else try { const p = aiPrefs(); p.cols = n === 2 ? 2 : 1; root.localStorage.setItem('ce.ai', JSON.stringify(p)); } catch (e) { /* fine */ } }
      refit();
    }
    /** F: Normal Screen Mode, Full Screen Mode with Menu Bar (the browser's full screen), Full Screen Mode (the artboard alone); Esc or F comes back. */
    function setScreen(m) {
      const order = ['normal', 'menus', 'full'];
      if (m === 'cycle') m = order[(order.indexOf(S.screen) + 1) % order.length];
      if (!order.includes(m)) return;
      S.screen = m; win.classList.toggle('is-scr-full', m === 'full');
      try {
        const fe = doc.fullscreenElement;
        if (m !== 'normal' && !fe && rootEl.requestFullscreen) { const p = rootEl.requestFullscreen(); if (p && p.catch) p.catch(() => { /* not allowed here: the editor's own full screen still hides the chrome */ }); }
        else if (m === 'normal' && fe === rootEl && doc.exitFullscreen) { const p = doc.exitFullscreen(); if (p && p.catch) p.catch(() => { /* fine */ }); }
      } catch (e) { /* fine */ }
      if (m === 'full') say('Full Screen Mode · F, or Exit Full Screen at the top right, to come back', 2600);
      refit(); if (AIS) AIS.sync();
    }
    const onFullscreen = () => { if (!doc.fullscreenElement && S.screen !== 'normal') { S.screen = 'normal'; win.classList.remove('is-scr-full'); refit(); } };
    /** Tab: every panel hidden (the Tools panel, the Control bar, the docked panels) and back; Shift+Tab: all but the Tools panel and the Control bar. */
    function setPanels(w) { S.hidePanels = w || ''; win.classList.toggle('is-nopanels', S.hidePanels === 'all'); win.classList.toggle('is-noside', S.hidePanels === 'side'); refit(); }
    /** Shift+X: Swap Fill and Stroke. Here a fill is engraved as a hatch and a stroke along the line: the selection's line engraving becomes a hatch and back. */
    function swapPaint() {
      const leaves = selLeaves().filter(l => !l.locked);
      if (!leaves.length) {
        if (!S.sel.length) { const k = S.tool === 'text' ? 'textRole' : 'shapeRole'; S[k] = S[k] === 'hatch' ? 'line' : S[k] === 'line' ? 'hatch' : S[k]; syncProps(); }
        return;
      }
      const roles = new Set(leaves.map(l => l.role));
      if (roles.size === 1 && (roles.has('line') || roles.has('hatch'))) setRole(roles.has('line') ? 'hatch' : 'line');
      else say('Swap Fill and Stroke: select parts engraved the same way (all lines or all hatch fills)', 2600);
    }
    /** D: Default Fill and Stroke: words a hatch fill, shapes a line engraving (a cut line stays a cut line). */
    function defaultPaint() {
      if (!S.sel.length) { S.textRole = 'hatch'; S.shapeRole = 'line'; syncProps(); return; }
      patchLeaves(it => {
        if (it.role === 'cut') return null;
        const role = it.kind === 'text' ? 'hatch' : 'line'; if (it.role === role) return null;
        const n = Object.assign({}, it, { role });
        if (it.kind === 'path') { if (role === 'hatch') { n.fill = true; n.stroke = false; } else { n.stroke = true; n.fill = false; } }
        return n;
      });
    }
    /** The person's brightness, canvas colour and Toolbar columns, as Edit ▸ Preferences ▸ User Interface sets them (at once, as Illustrator's do). */
    function applyPrefs(p) {
      if (!p) return; rootEl.dataset.ui = p.ui; rootEl.dataset.canvas = p.canvas; ruleInk = null; setCols(p.cols === 2 ? 2 : 1, true); queueRulers();
    }
    /** A dialog over the work (Keyboard Shortcuts, Preferences): the editor's keys wait while it is open, as they do for its own questions. */
    function aiModal(box, onClose) {
      win.appendChild(box);
      const done = ok => { if (!S.ask || S.ask.box !== box) return; S.ask = null; box.remove(); try { win.focus({ preventScroll: true }); } catch (e) { /* fine */ } if (onClose) onClose(ok); };
      S.ask = { box, done: v => done(!!v) };
      return done;
    }
    /** The menus' view of the workspace (charm-nest-ce-ai-shell.js reads it as each menu opens). */
    function aiState() {
      const es = selEntries(), leaves = selLeaves(), texts = leaves.filter(l => l.kind === 'text');
      const tsrc = texts.length ? texts[0] : null;
      return {
        n: es.length, anyText: texts.length > 0, anyGroup: es.some(e => e.it.kind === 'group'), anyUngroup: es.some(e => ungroupable(e.it)), anyPath: leaves.some(l => l.kind === 'path'),
        canUndo: S.hist.canUndo, canRedo: S.hist.canRedo, clip: !!((S.clip && S.clip.length) || clipLatest()), face: S.face, faces: ['front', 'back'].filter(f => S.faces[f]), tool: S.tool,
        opts: { grid: !!S.grid, snapGrid: !!S.snapGrid, smart: !!S.smart, showGuides: !!S.showGuides, snapGuides: !!S.snapGuides }, outline: rootEl.classList.contains('cx-outline'),
        rulers: S.rulers, dock: S.dock, xpanel: xPanelOn, panels: X.panels.map(p => ({ id: String(p.id), title: String(p.title || p.id) })), importers: X.importers.length,
        back: back ? back.label : '', screen: S.screen, hidden: { tools: !!S.hide.tools, control: !!S.hide.control }, fonts: fonts.slice(), textTool: S.tool === 'text', editing: !!S.editing,
        font: tsrc ? tsrc.fontKey : S.textFont, size: tsrc ? num(tsrc.sizePt, 10) : S.textSize, style: tsrc ? { bold: !!tsrc.bold, italic: !!tsrc.italic } : { bold: !!S.textStyle.bold, italic: !!S.textStyle.italic },
        align: tsrc ? (tsrc.align || 'left') : (S.textStyle.align || 'left'), letterCase: tsrc ? (tsrc.letterCase || '') : (S.textStyle.letterCase || '')
      };
    }
    function aiAct(name, arg) {
      const run = () => {
        switch (name) {
          case 'undo': return undo(); case 'redo': return redo();
          case 'pasteFront': return paste(true); case 'pasteBack': return pasteBack();
          case 'ctx': return ctxAct(arg);
          case 'selectAll': return selectAll(); case 'deselect': return setSel([]);
          case 'lock': return ctxAct('lock'); case 'hide': return ctxAct('hide');
          case 'unlockAll': return setAll('locked', false); case 'showAll': return setAll('hidden', false);
          case 'tool': return setTool(String(arg));
          case 'face': return switchFace(arg);
          case 'opt': S[arg] = !S[arg]; saveOpts(); syncProps(); drawView(); queueRulers(); return applyView();
          case 'zoom': return zoomCmd(String(arg));
          case 'save': return save(); case 'cancel': return requestClose(); case 'back': return requestBack();
          case 'import': return xPick();
          case 'dock': S.dock = !S.dock; try { if (root.localStorage && (root.innerWidth || 1000) > 900) root.localStorage.setItem('ce.dock', S.dock ? '1' : '0'); } catch (er) { /* fine */ } return layoutDock();
          case 'xpanel': return xPanel(xPanelOn === String(arg) ? null : String(arg));
          case 'font': { const f = fonts.find(x => String(x.key) === String(arg)); if (f) setFont(f.key); return; }
          case 'size': return setTextSize(+arg);
          case 'sizeStep': { const texts = selLeaves().filter(l => l.kind === 'text'), sz = texts.length ? num(texts[0].sizePt, 10) : S.textSize; return setTextSize(Math.max(0.5, Math.round((sz + (arg > 0 ? 2 : -2)) * 2) / 2)); }
          case 'style': return setTextStyle(arg || {});
          case 'toggleStyle': return toggleTextStyle(String(arg));
          case 'role': return setRole(String(arg));
          case 'alphaFind': return alphaFind();
          case 'clearGuides': face().guides = []; drawView(); return queueRulers();
          case 'zero0': setZero(null); drawView(); return queueRulers();
          case 'rulers': return setRulers(!S.rulers);
          case 'paintFocus': S.paintFocus = S.paintFocus === 'fill' ? 'stroke' : 'fill'; return syncProps();
          case 'swapPaint': return swapPaint(); case 'defaultPaint': return defaultPaint();
          case 'screen': return setScreen(String(arg || 'cycle'));
          case 'panels': return setPanels(S.hidePanels === arg ? '' : String(arg));
          case 'panelVis': S.hide[arg] = !S.hide[arg]; syncProps(); return refit();
          case 'say': return say(String(arg || ''), 3200);
        }
      };
      if (S.ask && name !== 'opt') return;
      try { run(); } catch (er) { xErr('menu ' + name, er); }
    }
    const AIW = {
      root: rootEl, win, st: aiState, act: aiAct, closeMenus: () => closeMenus(), modal: aiModal, applyPrefs,
      x: {
        has: id => X.commands.some(c => c.id === id), enabled: id => { const c = X.commands.find(x => x.id === id); return !!c && xEnabled(c); }, run: id => xRun(id),
        title: id => { const c = X.commands.find(x => x.id === id); return c ? String(c.c.title || id) : ''; }, hasTool: id => BUILTIN_TOOLS.includes(String(id)) || !!xTool(id),
        list: () => X.commands.map(c => ({ id: c.id, title: c.c.title, group: c.c.group, key: c.c.key, menu: c.c.menu, context: c.c.context }))
      },
      panelOr: (pid, xid) => X.panels.some(p => String(p.id) === pid) || X.commands.some(c => c.id === xid),
      openPanel: (pid, xid) => { if (X.panels.some(p => String(p.id) === pid)) xPanel(xPanelOn === pid ? null : pid); else if (xid) xRun(xid); }
    };

    /* ── wiring ── */
    const cssEsc =s => (root.CSS && root.CSS.escape ? root.CSS.escape(s) : String(s).replace(/["\\]/g, '\\$&'));
    rootEl.addEventListener('pointerdown', e => {
      if (!e.target.closest('.ce-menu') && !e.target.closest('.ce-drop__b')) closeMenus();
      // (J 13078: the click away is what closes the words, not a blur)
      if (S.editing && !e.target.closest('.ce-editor') && !e.target.closest('.ce-ctx') && !e.target.closest('[data-ce-keeps-words]')) closeEditor();   // (CE TEXT: the words box's own Emoji button keeps it open)
      // on a narrow screen the Layers are a drawer over the room: a press anywhere else folds it away
      if (S.dock && getComputedStyle(dock).position === 'absolute' && !e.target.closest('.ce-dock') && !e.target.closest('[data-act="dock"]') && !e.target.closest('.ce-menu') && !S.ask) { S.dock = false; layoutDock(); }
      if (xPanelOn && !e.target.closest('.ce-xpanel') && !e.target.closest('[data-xpanel]') && !e.target.closest('.ce-menu') && !S.ask && getComputedStyle($('.ce-xpanel')).position === 'absolute') xPanel(null);
    }, true);
    rootEl.addEventListener('click', e => {
      const t = e.target;
      // a pressed button gives the keys back to the editor (Space or Enter must not press it again)
      if (t.closest('button') && !t.closest('.ce-menu:not([hidden])') && !t.closest('.ce-ask')) requestAnimationFrame(() => { if (!S.editing && !isField(doc.activeElement)) try { win.focus({ preventScroll: true }); } catch (er) { /* fine */ } });
      const tool = t.closest('button[data-tool]'); if (tool) { setTool(tool.dataset.tool); if (tool.closest('.ce-menu')) closeMenus(); return; }
      const xcm = t.closest('[data-xcmd]'); if (xcm) { closeMenus(); if (!xcm.classList.contains('is-off')) xRun(xcm.dataset.xcmd); return; }
      const xp = t.closest('[data-xpanel]'); if (xp) { xPanel(xPanelOn === xp.dataset.xpanel ? null : xp.dataset.xpanel); return; }
      const xtab = t.closest('[data-xtab]'); if (xtab) { xPanel(xtab.dataset.xtab); return; }
      const act = t.closest('[data-act]');
      if (act && !act.disabled) {
        const a = act.dataset.act;
        if (a === 'back') { requestBack(); return; }
        if (a === 'undo') undo(); else if (a === 'redo') redo(); else if (a === 'cancel') requestClose(); else if (a === 'save') save();
        else if (a === 'link') { S.link = !S.link; syncProps(); }
        else if (a === 'wt0') setWeightMm(0); else if (a === 'lw0') resetStroke();
        else if (a === 'dock') { S.dock = !S.dock; try { if (root.localStorage && (root.innerWidth || 1000) > 900) root.localStorage.setItem('ce.dock', S.dock ? '1' : '0'); } catch (er) { /* fine */ } layoutDock(); }
        else if (a === 'forward' || a === 'backward') arrangeSel(a); else if (a === 'group') groupSel(); else if (a === 'ungroup') ungroupSel(); else if (a === 'delete') deleteSel();
        else if (a === 'import') xPick(); else if (a === 'xpanel0') xPanel(null);
        // (the Illustrator workspace: the Toolbar's columns, its Fill / Stroke, the screen mode)
        else if (a === 'toolcols') setCols($('.ce-rail').classList.contains('is-2col') ? 1 : 2);
        else if (a === 'paintFill' || a === 'paintStroke') { S.paintFocus = a === 'paintFill' ? 'fill' : 'stroke'; syncProps(); const rb = $('[data-drop="role"] .ce-drop__b'); if (rb && !rb.closest('[hidden]')) rb.click(); }
        else if (a === 'swapPaint') swapPaint(); else if (a === 'defaultPaint') defaultPaint(); else if (a === 'screen') setScreen('cycle'); else if (a === 'screen0') setScreen('normal');
        return;
      }
      const rp = t.closest('[data-refpt]'); if (rp) { S.ref = rp.dataset.refpt.split(',').map(Number); saveView(); syncProps(); return; }
      const fs = t.closest('[data-fstyle]'); if (fs) { closeMenus(); const v = fs.dataset.fstyle; setTextStyle({ bold: /bold/.test(v) || undefined, italic: /italic/.test(v) || undefined }); return; }
      const tz = t.closest('[data-tsize]'); if (tz) { closeMenus(); setTextSize(+tz.dataset.tsize); return; }
      const af2 = t.closest('[data-ai-face]'); if (af2 && !af2.disabled) { const has = ['front', 'back'].filter(f => S.faces[f]), i = has.indexOf(S.face), a2 = af2.dataset.aiFace;
        switchFace(a2 === 'first' ? has[0] : a2 === 'last' ? has[has.length - 1] : a2 === 'prev' ? has[Math.max(0, i - 1)] : a2 === 'next' ? has[Math.min(has.length - 1, i + 1)] : has[(i + 1) % has.length]); return; }
      const fc = t.closest('[data-face]'); if (fc && !fc.disabled) { switchFace(fc.dataset.face); return; }
      const z = t.closest('[data-zoom]'); if (z) { closeMenus(); zoomCmd(z.dataset.zoom); return; }
      const op = t.closest('[data-opt]'); if (op) { S[op.dataset.opt] = !S[op.dataset.opt]; saveOpts(); syncProps(); applyView(); return; }
      const cm = t.closest('[data-cmd]'); if (cm) { closeMenus(); if (cm.dataset.cmd === 'unlockAll') setAll('locked', false); else if (cm.dataset.cmd === 'showAll') setAll('hidden', false); return; }
      const rl = t.closest('[data-role]'); if (rl) { closeMenus(); setRole(rl.dataset.role); return; }
      // (FONTOPEN, Paul 28 Oct 2026: "the dropdown closes every-time I choose an alternate Font style. The dropdown should stay open and the selected font should be updating the text in real-time":
      //  a font picked is drawn on the words at once and the menu stays open, as its Style buttons do; Esc, a press outside or the menu's own button closes it)
      // (ALPHAFIND, Paul 28 Oct 2026: "I also don't see the option to choose a alphabet/language letters/characters": the words selected are opened for typing and the other alphabets' finder,
      //  charm-nest-alphabet-picker.js, opens on them; a pick goes in at the caret)
      const af = t.closest('[data-alphafind]'); if (af) { closeMenus(); alphaFind(); return; }
      const fo = t.closest('[data-font]'); if (fo) { const f = fonts.find(x => String(x.key) === fo.dataset.font); if (f) setFont(f.key); return; }
      // (CETEXT, 28 Oct 2026: Bold / Italic, the alignment and the letter case of the words)
      // (the Style menu stays open: bold, italic, an alignment and a letter case can be set one after the other, each drawn at once)
      const ts = t.closest('[data-tstyle]'); if (ts) { if (!ts.classList.contains('is-off')) toggleTextStyle(ts.dataset.tstyle); return; }
      const ta = t.closest('[data-talign]'); if (ta) { setTextStyle({ align: ta.dataset.talign }); return; }
      const lc = t.closest('[data-case]'); if (lc) { setTextStyle({ letterCase: lc.dataset.case || undefined }); return; }
      const c = t.closest('[data-ctx]'); if (c) { if (!c.classList.contains('is-off')) ctxAct(c.dataset.ctx); return; }
    });
    for (const f of ['x', 'y', 'w', 'h', 'r', 'pt', 'wt', 'lw']) {
      const el = field(f);
      // the number is selected the moment the field is entered (J 16648), so typing replaces it; the click's own mouseup must not collapse that selection to a
      // caret, and a select-all put off to a later frame would land in the middle of whatever is being typed
      el.addEventListener('focus', () => { el.__v0 = el.value; el.__fresh = true; try { el.select(); } catch (e) { /* fine */ } });
      el.addEventListener('mouseup', e => { if (el.__fresh) { el.__fresh = false; e.preventDefault(); } });
      el.addEventListener('input', () => { el.__fresh = false; });
      el.addEventListener('blur', () => {
        S.run = null;   // (a run of arrow taps ends when the field is left: the next visit is a step of its own)
        if (el.__revert) { el.__revert = false; syncProps(); return; }
        if (el.value === el.__v0) return;
        if (f === 'pt') setTextSize(numIn(el.value)); else if (f === 'wt') setWeightMm(numIn(el.value)); else if (f === 'lw') setStrokeMm(numIn(el.value)); else commitField(f, el.value);
      });
    }
    stage.addEventListener('pointerdown', onDown);
    stage.addEventListener('pointermove', onMove);
    stage.addEventListener('pointerup', onUp);
    stage.addEventListener('pointercancel', e => { PTRS.delete(e.pointerId); abandon(); });
    stage.addEventListener('pointerleave', () => { cursor = null; queueRulers(); if (S.hover && !S.g) { S.hover = null; renderUI(); } });
    stage.addEventListener('wheel', onWheel, { passive: false });
    stage.addEventListener('dblclick', onDbl);
    stage.addEventListener('contextmenu', e => {
      e.preventDefault();
      const [x, y] = fromClient(e.clientX, e.clientY);
      const hit = hitAt(x, y, { deep: e.altKey });
      if (hit && !isSelected(hit.id)) setSel([hit.id]);
      openCtx(e.clientX, e.clientY);
    });
    rootEl.addEventListener('contextmenu', e => { if (!e.target.closest('.ce-stage') && !e.target.closest('.ce-layers') && !e.target.closest('.ce-drop__b')) e.preventDefault(); });
    const onResize = () => { closeMenus(); const was = S.fitted; layoutDock(); if (was) fit(); else { clampPan(); applyView(); } };
    const onBlur = () => { S.space = false; stage.classList.remove('is-space'); };
    // (the menu bar's keys come first, while one of its menus is open: ↑ ↓ ← → Enter Esc go to the menu, not to the work; F10, or Alt pressed and let go, opens it)
    const aiMenuKey = e => { if (!AIS || !rootEl.isConnected || S.ask || S.editing || notOurs(e) || (isField(e.target) && !(e.target.closest && e.target.closest('.ce-menu')))) return; if (AIS.menuKey(e)) { e.stopImmediatePropagation(); e.stopPropagation(); } };
    const aiMenuKeyUp = e => { if (!AIS || !rootEl.isConnected || S.ask || notOurs(e)) return; if (AIS.keyUp(e)) { e.stopImmediatePropagation(); e.stopPropagation(); } };
    root.addEventListener('keydown', aiMenuKey, true);
    root.addEventListener('keyup', aiMenuKeyUp, true);
    root.addEventListener('keydown', onKey, true);
    root.addEventListener('keyup', onKeyUp, true);
    root.addEventListener('resize', onResize);
    root.addEventListener('blur', onBlur);
    // the extension points' own wiring: paste and copy (with importers), a file held over the work area, the Import picker, the Object menu filled as it opens
    root.addEventListener('paste', onPaste, true);
    root.addEventListener('copy', onCopy, true);
    stage.addEventListener('dragover', e => { if (!X.importers.length || !hasFiles(e)) return; e.preventDefault(); e.dataTransfer.dropEffect = 'copy'; if (!stage.classList.contains('is-drop')) { stage.classList.add('is-drop'); say('Drop to import', 0); } });
    stage.addEventListener('dragleave', e => { if (e.relatedTarget && stage.contains(e.relatedTarget)) return; if (stage.classList.contains('is-drop')) { stage.classList.remove('is-drop'); say(''); } });
    stage.addEventListener('drop', e => { if (!X.importers.length || !hasFiles(e)) return; e.preventDefault(); e.stopPropagation(); stage.classList.remove('is-drop'); say(''); xImport(e.dataTransfer.files, { via: 'drop', at: fromClient(e.clientX, e.clientY) }); });
    rootEl.addEventListener('dragover', e => { if (hasFiles(e)) e.preventDefault(); });   // (a file let go anywhere else in the editor must not open in the tab and lose the work)
    rootEl.addEventListener('drop', e => { if (hasFiles(e)) e.preventDefault(); });
    { const inp = $('.ce-file'); if (inp) inp.addEventListener('change', () => { if (inp.files && inp.files.length) xImport(inp.files, { via: 'button' }); }); }
    { const m = $('[data-drop="xcmd"] .ce-menu'); if (m) m.__fill = () => { m.innerHTML = xMenuHtml(false) || '<div class="ce-menu__note">Nothing to do here yet.</div>'; }; }
    let ro = null;
    if (root.ResizeObserver) { let first = true; ro = new root.ResizeObserver(() => { if (first) { first = false; return; } applyView(); }); ro.observe(stage); }
    // (any change to the view by hand ends "fitted": a resize then keeps the zoom and the place instead of fitting again)
    /* ── AIDOCK (Paul, 28 Oct 2026: "update the UI for the Entire Charm Editor, all context menus, layer area etc. ... replicate the UI for illustrator ... I'm not looking for you to
       change the functionality"): the right dock as Illustrator's panel dock, built by charm-nest-ce-ai-panels.js (CharmEditor.aiDock) on .ce-dock. It is handed the editor's own
       calls here and every control of it runs one of them; without that file the dock is the one above. ── */
    function aiDockMount() {
      const ad = api.aiDock; if (!ad || typeof ad.mount !== 'function') return;
      const xc = id => X.commands.find(c => c.id === String(id)) || null;
      const D = {
        S, X, IC, ROLES, ROLE_NAME, ROLE_SAYS, ROLE_SHORT, CASE_NAME, CASE_SIGN, fonts, geo, model, ectx, rootEl, win, dock, layersEl, stage, $, $$, esc,
        LW_LASER_PT, LW_MIN_MM, LW_MAX_MM, WT_MIN_MM, WT_MAX_MM,
        items, entry, frame, face: () => S.face, selEntries, selLeaves, isSelected, rowName, eyeSays, greyOf, paintFill, paintStroke, weighable, weightOf, lwOf, canWeigh,
        fmtMm, fmtLw, fmtWt, numIn, sizeRead, zeroPt, selBox, finished: () => finished,
        setSel, rowClick, toggleFlag, setAll, rename, moveLayer, commit, arrangeSel, groupSel, ungroupSel, deleteSel, duplicate, commitField,
        setRole, setFont, setTextSize, setTextStyle, toggleTextStyle, setWeightMm, setStrokeMm, resetStroke, switchFace, fit, zoomCmd, zoomToBox,
        renderLayers, paintLayerSel, syncProps, closeMenus, placeMenu, openCtx, say, layoutDock, hideTip,
        hover: id => { if (S.g || id === S.hover) return; S.hover = id; renderUI(); },
        xPanel: id => xPanel(id), xPanelOn: () => xPanelOn, xRun: id => xRun(String(id)), xHas: id => !!xc(id), xOn: id => { const c = xc(id); return !!c && xEnabled(c); }, xPick: () => xPick(),
        alphaFind: () => alphaFind(), opt: k => { if (typeof S[k] !== 'boolean' && S[k] != null) return; S[k] = !S[k]; saveOpts(); syncProps(); applyView(); }   // (the More menu's data-opt toggle)
      };
      try { aiDock = ad.mount(D) || null; } catch (er) { xErr('aiDock.mount', er); aiDock = null; }
    }
    function layoutDock() { dock.hidden = !S.dock; win.classList.toggle('is-nodock', !S.dock); if (aiDock && typeof aiDock.layout === 'function') { try { aiDock.layout(); } catch (er) { xErr('aiDock.layout', er); } } syncProps(); requestAnimationFrame(() => { if (S.fitted) fit(); else applyView(); }); }
    wireDrops(); wireRail(); wireLayers();
    aiDockMount();
    wireView(); root.addEventListener('keydown', viewKey, true); root.addEventListener('keyup', viewKeyUp, true);
    dock.hidden = !S.dock; win.classList.toggle('is-nodock', !S.dock);
    setTool('select');
    render(); renderLayers(true); syncHist();
    fit(); syncProps();
    if (Array.isArray(opts.select) && opts.select.length) { setSel(opts.select.map(String)); S.autoSel = S.sel.length ? S.sel.slice() : null; }   // (CETEXT: the engraving card's words selected as the editor opens: their text controls are on the bar at once)
    // (the Illustrator workspace: the menu bar, the right-click menus and Illustrator's keys from charm-nest-ce-ai-shell.js when the page has it; the rulers as last left)
    if (aiShell()) { try { AIS = aiShell().mount(AIW); } catch (er) { xErr('the menu bar', er); AIS = null; } }
    if (!S.rulers) $('.ce-wrap').classList.add('is-norulers');
    doc.addEventListener('fullscreenchange', onFullscreen);
    syncProps();
    requestAnimationFrame(() => { fit(); try { win.focus({ preventScroll: true }); } catch (e) { /* fine */ } });
    if (X.panels.length) {
      let want = null; try { want = root.localStorage && root.localStorage.getItem('ce.xpanel'); } catch (e) { /* storage blocked */ }
      const p = want && want !== '0' ? X.panels.find(q => String(q.id) === want) : want === '0' ? null : X.panels.find(q => q.open);
      if (p && !(root.innerWidth && root.innerWidth <= 900)) xPanel(p.id);
    }
    Promise.resolve().then(() => { for (const fn of X.onOpen) { if (finished) break; try { fn(ectx); } catch (er) { xErr('onOpen', er); } } });
    /* CEAUTOSAVE (Paul, 15 Nov 2026: "ensure that everything in the charm editor gets saved onto the cloud as well ... including when I add images and make any and all sorts of changes"): while the
       workspace is open, the work is handed to opts.autosave.save() about 4 s after the last change (one save at a time, again at once when the page is hidden or closed); the header says so, quietly.
       The trees are never changed in place, so "a change" is a face's items being another array. opts.offer: a draft found for this piece, asked once as the workspace opens. */
    const AUTO = opts.autosave && typeof opts.autosave.save === 'function' ? opts.autosave : null;
    let autoTimer = 0, autoBusy = false, autoDue = false, autoAt = 0, autoSeen = null, autoQuiet = false;
    const autoSig = () => Object.keys(S.faces).sort().map(f => S.faces[f].items);
    const autoSay = t => { const el = $('[data-draft]'); if (el && !finished) el.textContent = t; };
    const autoClock = at => { const d = new Date(at || Date.now()); return String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0'); };
    async function autoSave() {
      autoBusy = true; autoSay('Saving draft…');
      try {
        if (S.editing) closeEditor(true);
        const r = dirty() ? result() : null, at = await AUTO.save(r ? r.faces : null);
        autoSay(r ? 'Draft saved to the cloud ' + autoClock(at) : '');
      } catch (e) {
        if (e && e.final) autoSay(String(e.say || 'Draft too large to keep in the cloud'));
        else { autoDue = true; autoAt = Date.now() + 6000; autoSay('Draft not saved (offline): retrying'); }
      } finally { autoBusy = false; }
    }
    function autoTick(force) {
      if (!AUTO || finished || autoQuiet) return;
      const sig = autoSig();
      if (!autoSeen) autoSeen = sig;
      else if (sig.length !== autoSeen.length || sig.some((x, i) => x !== autoSeen[i])) { autoSeen = sig; autoAt = Date.now(); autoDue = true; }
      if (!autoDue || autoBusy || S.g && S.g.live) return;
      if (!force && Date.now() - autoAt < 4000) return;
      autoDue = false; autoSave();
    }
    const autoHide = () => { if (doc.visibilityState === 'hidden') autoTick(true); }, autoPageHide = () => autoTick(true);
    function autoStop(v) {
      if (!AUTO) return;
      clearInterval(autoTimer); autoTimer = 0; autoQuiet = true;
      try { doc.removeEventListener('visibilitychange', autoHide); root.removeEventListener('pagehide', autoPageHide); } catch (e) { /* fine */ }
      if (v === null) { try { Promise.resolve(AUTO.drop && AUTO.drop()).catch(() => { /* the draft stays: the next open offers it */ }); } catch (e) { /* fine */ } }
    }
    if (AUTO) {
      autoSeen = autoSig(); autoTimer = setInterval(() => autoTick(false), 1000);
      doc.addEventListener('visibilitychange', autoHide); root.addEventListener('pagehide', autoPageHide);
    }
    if (opts.offer && opts.offer.faces && typeof opts.offer.faces === 'object') root.requestAnimationFrame(async () => {
      if (finished) return; const o = opts.offer;
      const yes = await ask({ title: o.title || 'Unsaved work', text: o.text || '', yes: o.yes || 'Restore', no: o.no || 'Discard', focus: 'yes' });
      if (finished) return;
      if (yes === true) {
        pushUndo();
        for (const f of Object.keys(o.faces)) { const fd = o.faces[f]; if (S.faces[f] && fd && Array.isArray(fd.items)) S.faces[f].items = prepIn(fd.items, lockRoles); }
        shareShape(S.face); for (const F of Object.values(S.faces)) F._cuts = cutLeaves(F.items, geo);
        S.sel = []; ixFor = null; refresh();
      }
      try { if (typeof o.answer === 'function') o.answer(yes === true); } catch (e) { /* the caller's own */ }
    });
    // (EDITSAVE: a save the cloud refused after the workspace had closed opens it again with the work, and says why at once: opts.notice, as refuse says it)
    if (opts.notice && Array.isArray(opts.notice.lines) && opts.notice.lines.length) root.requestAnimationFrame(() => { if (!finished && !S.ask) refuse(opts.notice); });

    /* read-outs for tests and the caller; nothing here changes the work except through the same calls the buttons make */
    return {
      face: () => S.face,
      items: f => (S.faces[f || S.face] || {}).items || [],
      selection: () => S.sel.slice(),
      zoom: () => zoomPct(),
      tool: () => S.tool,
      guides: f => ((S.faces[f || S.face] || {}).guides || []).map(g => Object.assign({}, g)),
      zero: () => zeroPt().slice(),
      clientOf: (x, y) => { const b = sb(), p = toStage(x, y); return { x: b.l + p[0], y: b.t + p[1] }; },
      ptOf: (cx, cy) => fromClient(cx, cy),
      box: id => { const e = entry(id); return e ? geo.drawn(e.it, e.P) : null; },
      frame: () => Object.assign({}, frame()),
      result: () => result(),
      dirty: () => dirty(),
      history: () => ({ undo: S.hist.back.length, redo: S.hist.fwd.length }),
      setZoom: pct => zoomTo(pct),
      editing: () => (S.editing ? S.editing.id : null),
      ctx: ectx,
      ai: AIW,   // (the Illustrator workspace's handle: charm-nest-ce-ai-shell.js and a docked panel's own menu use it)
      refreshText: () => refreshText(),   // (CE TEXT, 28 Oct 2026: a font the words need has arrived; the texts are drawn again from their words, nothing else changes)
      // (28 Oct 2026, the design library, charm-nest-ce-library.js: it asks "keep your changes?" itself, closes this session as chosen (kept: exactly as Save; left: as
      //  Cancel, nothing asked again) and opens the editor on another design with the same fonts, font engine and locks)
      opts,
      end: keep => { if (S.ask) return; if (keep) save(); else { if (S.editing) closeEditor(true); abandon(); finish(null); } },
      raise: () => raise(),
      requestSwitch: o => requestSwitch(o)
    };
  }

  const api = { open, model, builtinTextToPaths, current: null, version: 1 };
  /** CES1: the workspace open now brought in front of every window and given the keys → whether one is open. */
  api.raise = () => !!(live && typeof live.raise === 'function' && live.raise());
  /** CES3: the saved workspace held under the windows after its Save let go (or, with a string, its progress bar's word changed). */
  api.release = release;
  api.held = () => !!heldGhost;
  // (ENGZOOM, 29 Oct 2026: the view's shared parts, section 0: the Design & Engrave work area zooms, pans and draws its rulers with them)
  api.view = Object.freeze({ PX100, ZMIN, ZMAX, PT, MM, LADDER, ZLADDER, ZOOM_PRESETS, ruleSteps, ruleNum, stepZoom, fmtZoom, wheelOf, paintRuler });
  // the extension points (see the header): empty lists the other files push onto; anything registered before this file loaded is taken in
  Object.assign(api, { tools: [], commands: {}, importers: [], panels: [], onOpen: [], onClose: [] });
  { const pre = root && root.CharmEditor;
    if (pre && typeof pre === 'object') { for (const k of ['tools', 'importers', 'panels', 'onOpen', 'onClose']) if (Array.isArray(pre[k])) api[k].push(...pre[k]); if (pre.commands && typeof pre.commands === 'object') Object.assign(api.commands, pre.commands); } }
  // (28 Oct 2026, Design & Engrave: two more lists and the text layout, the header's EXTENSION POINTS; taken in the same way from a CharmEditor set before this file)
  Object.assign(api, { onChange: [], overlays: [], textLayout: null });
  // (the Illustrator workspace, 28 Oct 2026: CharmEditor.ai is charm-nest-ce-ai-shell.js's catalog, keys and preferences, whichever of the two files loaded first)
  Object.defineProperty(api, 'ai', { enumerable: true, configurable: true, get: () => (root && root.CharmEditorAi) || null, set: () => { /* the shell's own (it sets itself here as it loads) */ } });
  { const pre = root && root.CharmEditor;
    if (pre && typeof pre === 'object') { for (const k of ['onChange', 'overlays']) if (Array.isArray(pre[k])) api[k].push(...pre[k]); if (pre.textLayout && typeof pre.textLayout === 'object') api.textLayout = pre.textLayout; } }
  // (AIDOCK, 28 Oct 2026: the right dock as Illustrator's, charm-nest-ce-ai-panels.js; taken in the same way when it loaded first)
  api.aiDock = null;
  { const pre = root && root.CharmEditor; if (pre && typeof pre === 'object' && pre.aiDock && typeof pre.aiDock.mount === 'function') api.aiDock = pre.aiDock; }
  return api;
});
