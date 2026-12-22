import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import vm from "node:vm";

const source = await fs.readFile(new URL("./main.js", import.meta.url), "utf8");
const node = () => {
  const value = { nodes: [], handlers: {}, style: {} };
  return new Proxy(value, { get(target, name, receiver) {
    if (name === "then") return undefined;
    if (name === "id" && "id" in target) return target.id;
    if (name === "id") return id => { target.id = id; return receiver; };
    if (name in target) return target[name];
    if (name === "child") return child => { target.nodes.push(child); return receiver; };
    if (name === "children") return children => { target.nodes.push(...children); return receiver; };
    if (name === "when") return (condition, fn) => { if (condition) fn(receiver); return receiver; };
    if (String(name).startsWith("on_")) return (...args) => { target.handlers[name] = args.at(-1); return receiver; };
    return (...args) => { target.style[name] = args; return receiver; };
  } });
};
const text = value => typeof value === "string" || typeof value === "number"
  ? String(value)
  : (value?.nodes ?? []).map(text).join("");
const find = (value, id) => value?.id === id ? value : (value?.nodes ?? []).map(child => find(child, id)).find(Boolean) ?? null;

// One copy of the mod. `native: false` is the official binary: no `herdr-ui` module, so its
// loader looks for the file in the mod's own folder (quickjs/mod.rs, AppModules::candidate).
async function open({ tabs, panes = [], props = null, zoom = 1, buttons = false, native = true, commands = [] }) {
  const log = { overlays: [], execs: [], marks: [], runs: [], closed: [], listened: 0, timers: [], dirty: false };
  const scroll = { index: null, off: 0, view: 0, scroll_to_item(i) { this.index = i; }, offset() { return { x: this.off, y: 0 }; }, viewport_size() { return { width: this.view, height: 35 }; } };
  const space = { id: "s1", active: true, tabs };
  const colors = { chrome: "#111111", foreground: "#fff", muted: "#aaa", selected: "#222", border: "#333", hover: "#444", dim: "#aaa", input: "#555", working: "#ff0", blocked: "#f00", done: "#0f0", raised: "#222", popover: "#222" };
  const path = new Proxy({}, { get: (_t, _name, self) => () => self });
  const imports = {
    "gpui-kit": { View: class {}, div: node, svg: node, image: node, PathBuilder: { fill: () => path }, Background: { linear_gradient: () => "gradient" } },
    "gpui-base": { h_flex: node, v_flex: node, Button: { new: id => node().id(id) }, ScrollHandle: { new: () => scroll } },
    ...(native && { "herdr-ui": { PaneDropTab: id => (log.marks.push(["tab", id]), node()), PaneDropBlank: () => (log.marks.push(["blank"]), node()) } }),
    "herdr": {
      spaces: () => [space], panes: () => panes, run: (...args) => { log.runs.push(args); }, openOverlay: spec => { log.overlays.push(spec); return "o1"; }, closeOverlay: id => { log.closed.push(id); },
      props: () => props, theme: () => colors,
      nextCommand: () => { log.listened++; return commands.length ? Promise.resolve(commands.shift()) : new Promise(() => {}); },
      exec: (...args) => { log.execs.push(args); return Promise.resolve({ code: 0 }); }, appHome: () => "C:/Users/u/.config/herdr-app",
      window: () => ({ platform: "windows", titlebar: "none", fullscreen: false, buttons }),
      shared: () => undefined, layout: () => ({ id: "root", children: [] }), settings: () => ({ zoom: log.zoom ?? zoom }),
      checking: () => false, setShared() {},
    },
    "./sidebar.js": {
      SIDEBAR: { id: "sidebar" }, DEFAULT_SIDEBAR_WIDTH: 268, expanded: () => true, findNode: () => null, railWidth: () => 44,
      sidebarMode: () => "rail", sidebarWidthKey: "w", resizeSidebar() {}, rememberWidth() {}, toggleSidebar() {}, hideSidebar() {}, showSidebar() {},
    },
  };
  const context = vm.createContext({ localStorage: { getItem: () => null, setItem() {} }, window: { paint_path: node } });
  const link = async specifier => {
    const exports = imports[specifier];
    if (exports) return new vm.SyntheticModule(Object.keys(exports), function () {
      for (const [key, value] of Object.entries(exports)) this.setExport(key, value);
    }, { context });
    if (specifier.startsWith(".")) throw new Error(`Unexpected import ${specifier}`);
    return new vm.SourceTextModule(await fs.readFile(new URL(`./${specifier}.js`, import.meta.url), "utf8"), { context });
  };
  const mod = new vm.SourceTextModule(source, { context });
  await mod.link(link);
  await mod.evaluate();
  const cx = {
    notify() { log.dirty = true; }, stop_propagation() {}, spawn: fn => { fn(); }, focus_handle: () => ({ focus() {} }),
    timer: { after(_ms, fn) { const timer = { fn, cancel() { timer.fn = () => {}; } }; log.timers.push(timer); return timer; } },
  };
  const view = new mod.namespace.default();
  view.init(props, cx);
  return { ...log, log, view, scroll, space, zoom, cx, render: () => view.render(cx) };
}

async function renderView(title, name = "Claude", named = false) {
  const copy = await open({
    tabs: [{ id: "t1", name, named, active: true, status: null, zoomed: false }],
    panes: [{ pane: "p1", terminal: "term1", tab: "t1", title, program: { name: "Claude", key: "claude", agent: true } }],
  });
  return { ...copy, root: copy.render() };
}
// The visible label; a hidden bold copy beside it only reserves width.
const renderedTab = async (...args) => text(find((await renderView(...args)).root, "tab-name-t1"));

test("unnamed agent tabs keep a leading emoji in the live title", async () => {
  assert.equal(await renderedTab("🚀 Deploy"), "🚀 Deploy");
  assert.equal(await renderedTab("✦ 🚀 Deploy"), "🚀 Deploy");
});

test("a user-assigned tab name still takes precedence over its agent title", async () => {
  assert.equal(await renderedTab("🚀 Deploy", "Release", true), "Release");
});

test("every tab and the unused room carry the native pane drop markers", async () => {
  const { marks } = await renderView("x");
  assert.deepEqual(marks, [["tab", "t1"], ["blank"]]);
});

test("the official binary has no herdr-ui: the row still works, only the markers are empty", async () => {
  const copy = await open({ tabs: strip(3, 1), buttons: true, native: false });
  const root = copy.render();
  for (const id of ["tab-a", "tab-b", "tab-c", "close-b", "tab-new", "close-all", "minimize", "maximize", "close-window"]) assert.ok(find(root, id), id);
  find(root, "tab-c").handlers.on_mouse_up();
  find(root, "close-window").handlers.on_click();
  assert.equal(JSON.stringify(copy.runs), JSON.stringify([["tab.select", { id: "c" }], ["window.close"]]));
  // In the flow, an empty marker would still cost the tab one gap.
  const empty = find(root, "tab-a").nodes.filter(child => !child.nodes.length && typeof child.id !== "string" && !child.style.size);
  assert.equal(empty.length, 1);
  assert.ok(empty[0].style.absolute);
});

test("全部关闭 asks first, and the confirm runs colby-tabs.close-all", async () => {
  const { root, overlays } = await renderView("x");
  find(root, "close-all").handlers.on_click();
  assert.equal(overlays.length, 1);
  assert.equal(overlays[0].mod, "confirm");
  assert.equal(overlays[0].modal, true);
  assert.match(overlays[0].props.detail, /Hub 不会被关闭/);
  assert.equal(JSON.stringify(overlays[0].props.command), JSON.stringify({ name: "colby-tabs.close-all" })); // object from the vm realm
});

// Tabs a, b, c… with one active.
function strip(count, active) {
  return Array.from({ length: count }, (_, i) => ({ id: "abcdefgh"[i], name: `Tab ${i}`, named: true, active: i === active, status: null, zoomed: false }));
}

// Lays the rendered strip out as GPUI does (vendor/gpui-pre div.rs): margins and padding from
// the styles the mod set, extent = outermost child edges plus the strip's own padding.
function place(root, width) {
  const area = find(root, "tab-scroll"), pad = area.style.px?.[0] ?? 0;
  let x = pad;
  const boxes = area.nodes.map(child => {
    const slot = /^tab-slot-(\w+)$/.exec(child.id)?.[1];
    const px = child.style.px?.[0] ?? 0, mx = child.style.mx?.[0] ?? 0;
    const size = slot ? width(slot) + 2 * px : child.style.w[0];
    const box = { slot, child, size, left: x + mx, right: x + mx + size, body: [x + mx + px, x + mx + size - px] };
    x = box.right + mx;
    return box;
  });
  const extent = Math.max(...boxes.map(b => b.right)) - Math.min(...boxes.map(b => b.left)) + 2 * pad;
  return { area, boxes, extent };
}

// Frames until nothing asks for another. `room` is what the strip and its pills share.
function settle(copy, { room, width = () => 100, pill = 40 }) {
  const { log, scroll, view, cx, zoom } = copy, seen = copy.seen ??= new Map();
  const sized = (key, size, handler) => { if (seen.get(key) !== size) { seen.set(key, size); handler?.({ width: size * zoom, height: 35 }, cx); } };
  for (let frame = 0; ; frame++) {
    assert.ok(frame < 12, "the row keeps re-rendering");
    log.dirty = false;
    const root = view.render(cx);
    const { area, boxes, extent } = place(root, width);
    scroll.view = Math.min(extent, room - ["more-left", "more-right"].filter(id => find(root, id)).length * pill);
    if (scroll.index !== null) {
      const box = boxes[scroll.index];
      assert.ok(box, `no strip child ${scroll.index}`);
      if (box.size > scroll.view || box.left < scroll.off) scroll.off = box.left;
      else if (box.right > scroll.off + scroll.view) scroll.off = box.right - scroll.view;
      scroll.index = null;
    }
    scroll.max = Math.max(0, extent - scroll.view);
    scroll.off = Math.min(Math.max(scroll.off, 0), scroll.max);
    sized("strip", scroll.view, area.handlers.on_size_change);
    for (const box of boxes) if (box.slot) sized(box.slot, box.size, box.child.handlers.on_size_change);
    for (const timer of log.timers.splice(0)) timer.fn(cx);
    if (log.dirty || log.timers.length || scroll.index !== null) continue;
    const tabs = boxes.filter(b => b.slot);
    const left = tabs.filter(b => b.body[0] < scroll.off - 1).map(b => b.slot).reverse();
    const right = tabs.filter(b => b.body[0] >= scroll.off - 1 && b.body[1] > scroll.off + scroll.view + 1).map(b => b.slot);
    return { root, extent, left, right, pills: ["more-left", "more-right"].map(id => { const el = find(root, id); return el && text(el); }) };
  }
}
const wanted = ({ left, right }) => [left.length ? `‹ ${left.length}` : null, right.length ? `${right.length} ›` : null];
// Scrolls as a touchpad would, then lets the row settle.
function scrollTo(copy, off, options) {
  copy.scroll.off = off;
  copy.render().handlers.on_scroll_wheel({ delta: { x: 0, y: 0 }, touch_phase: "moved" }, copy.cx);
  return settle(copy, options);
}

test("when every tab fits, nothing is counted and nothing scrolls", async () => {
  for (const compact of [false, true]) for (const count of [1, 4]) for (let active = 0; active < count; active++) {
    const copy = await open({ tabs: strip(count, active) });
    if (compact) copy.render().handlers.on_size_change({ width: 160 }, copy.cx);
    const room = count * 100 + (compact ? 0 : 18);
    let row = settle(copy, { room });
    assert.equal(row.extent, room, `extent, ${count} tabs, active ${active}, compact ${compact}`);
    row = scrollTo(copy, 9, { room });
    assert.equal(copy.scroll.off, 0);
    assert.deepEqual(row.pills, [null, null]);
    assert.equal(copy.view.edges.left.length + copy.view.edges.right.length, 0);
  }
});

test("the counts match the tabs cut on each side at every offset, the active one included", async () => {
  for (const zoom of [1, 1.25]) for (const compact of [false, true]) for (let active = 0; active < 5; active++) {
    // Pills take no room here, so each offset stays where it was put.
    const options = { room: 250, pill: 0, width: id => 80 + 10 * "abcde".indexOf(id) };
    const copy = await open({ tabs: strip(5, active), zoom });
    if (compact) copy.render().handlers.on_size_change({ width: 160 * zoom }, copy.cx);
    settle(copy, options);
    assert.equal(copy.view.compact, compact);
    for (let off = 0; off <= copy.scroll.max; off += 4) {
      const row = scrollTo(copy, off, options);
      assert.equal(copy.scroll.off, off);
      assert.deepEqual(row.pills, compact ? [null, null] : wanted(row), `offset ${off}, active ${active}, compact ${compact}, zoom ${zoom}`);
      assert.equal(`${copy.view.edges.left}|${copy.view.edges.right}`, `${row.left}|${row.right}`);
    }
  }
  const copy = await open({ tabs: strip(5, 0) });
  settle(copy, { room: 250, pill: 0 });
  assert.equal(scrollTo(copy, 109, { room: 250, pill: 0 }).left[0], "a"); // the active tab, off to the left
});

test("the active tab is scrolled into view with its feet, and the row settles beside its pills", async () => {
  for (const compact of [false, true]) for (let active = 0; active < 8; active++) {
    const copy = await open({ tabs: strip(8, active) });
    if (compact) copy.render().handlers.on_size_change({ width: 160 }, copy.cx);
    const row = settle(copy, { room: 360 });
    const box = place(row.root, () => 100).boxes.find(b => b.slot === "abcdefgh"[active]);
    assert.ok(box.left >= copy.scroll.off && box.right <= copy.scroll.off + copy.scroll.view, `active ${active}, compact ${compact}`);
    assert.deepEqual(row.pills, compact ? [null, null] : wanted(row));
    assert.ok(row.left.length + row.right.length > 0);
  }
});

test("the counts never push the active tab's end out, and a short row settles without them", async () => {
  for (let row = 200; row <= 1300; row += 10) for (let active = 0; active < 7; active++) {
    const copy = await open({ tabs: strip(7, active), buttons: true });
    copy.render().handlers.on_size_change({ width: row }, copy.cx);
    // What the row leaves for the strip: edges, window buttons, + and the power button, then the panels.
    const free = row - (copy.render(), copy.view.compact ? 4 + 4 + 68 : 11 + 12 + 116) - 28 - 29;
    const room = Math.max(0, free - (free >= 379 ? 150 : free >= 174 ? 64 : 0));
    const id = "abcdefg"[active];
    // A long title: the active tab is as wide as it may be.
    const width = slot => slot === id ? Math.min(236, find(copy.view.render(copy.cx), `tab-${id}`).style.max_w[0]) : 120;
    const done = settle(copy, { room, width, pill: 42 });
    const box = place(done.root, width).boxes.find(b => b.slot === id);
    assert.ok(box.size <= copy.scroll.view + 0.01 || !room, `row ${row}, active ${active}: ${box.size} in ${copy.scroll.view}`);
    assert.ok(!done.left.includes(id) && !done.right.includes(id), `row ${row}, active ${active}`);
    // Half a 1920 px screen at 125% leaves about 490 px: the counts must be there.
    if (row >= 490) assert.deepEqual(done.pills, wanted(done), `row ${row}, active ${active}`);
  }
});

test("turning compact in the same width, as zooming does, measures again", async () => {
  const copy = await open({ tabs: strip(3, 1) });
  copy.render().handlers.on_size_change({ width: 400 }, copy.cx);
  settle(copy, { room: 200 });
  assert.equal(copy.view.compact, false);
  copy.log.zoom = 2.5;
  copy.render();
  assert.equal(copy.view.compact, true);
  assert.equal(copy.log.timers.length, 1);
});

test("a count opens this mod's own list with the hidden tabs", async () => {
  const copy = await open({ tabs: strip(5, 0) });
  const row = settle(copy, { room: 250 });
  find(row.root, "more-right").handlers.on_click();
  const [{ mod, kind, props }] = copy.overlays;
  assert.deepEqual([mod, kind, [...props.hidden]], ["colby-tabs", "popup", row.right]);
});

test("the list shows the hidden tabs under their Colby titles, selects one and closes", async () => {
  const tabs = strip(4, 0);
  Object.assign(tabs[2], { name: "", named: false });
  const panes = [{ pane: "p", terminal: "t", tab: "c", title: "✦ 🚀 Deploy", program: { name: "Claude", key: "claude", agent: true } }];
  const copy = await open({ tabs, panes, props: { hidden: ["c", "d", "gone"], overlay: "o9" } });
  const root = copy.render();
  assert.deepEqual(root.nodes.map(row => row.id), ["hidden-tab-c", "hidden-tab-d"]);
  assert.equal(text(root), "🚀 DeployTab 3");
  find(root, "hidden-tab-d").handlers.on_click();
  const key = name => root.handlers.on_key_down({ key: name }, copy.cx);
  key("enter"); key("down"); key("enter"); key("down"); key("enter"); key("escape");
  assert.equal(JSON.stringify(copy.runs), JSON.stringify(["d", "c", "d", "c"].map(id => ["tab.select", { id }])));
  assert.deepEqual(copy.closed, Array(5).fill("o9"));
});

test("only the tab row hears 全部关闭; an open list never runs it a second time", async () => {
  const row = await open({ tabs: strip(3, 0), commands: ["other", "close-all"] });
  const list = await open({ tabs: strip(3, 0), commands: ["close-all"], props: { hidden: ["c"], overlay: "o9" } });
  list.render();
  await new Promise(resolve => setTimeout(resolve, 5));
  assert.equal(row.execs.length, 1);
  assert.match(row.execs[0][1].at(-1), /close-all\.ps1$/);
  assert.equal(list.log.listened, 0);
  assert.equal(list.execs.length, 0);
});
