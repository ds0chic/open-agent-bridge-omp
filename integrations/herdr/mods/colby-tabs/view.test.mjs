import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import vm from "node:vm";

const source = await fs.readFile(new URL("./main.js", import.meta.url), "utf8");
const node = () => {
  const value = { nodes: [], handlers: {} };
  return new Proxy(value, { get(target, name, receiver) {
    if (name === "id" && "id" in target) return target.id;
    if (name === "id") return id => { target.id = id; return receiver; };
    if (name in target) return target[name];
    if (name === "child") return child => { target.nodes.push(child); return receiver; };
    if (name === "children") return children => { target.nodes.push(...children); return receiver; };
    if (name === "when") return (condition, fn) => { if (condition) fn(receiver); return receiver; };
    if (String(name).startsWith("on_")) return (...args) => { target.handlers[name] = args.at(-1); return receiver; };
    return () => receiver;
  } });
};
const text = value => typeof value === "string" || typeof value === "number"
  ? String(value)
  : (value?.nodes ?? []).map(text).join("");
const find = (value, id) => value?.id === id ? value : (value?.nodes ?? []).map(child => find(child, id)).find(Boolean) ?? null;

async function renderView(title, name = "Claude", named = false, overlays = [], execs = [], marks = []) {
  const space = { id: "s1", active: true, tabs: [{ id: "t1", name, named, active: true, status: null, zoomed: false }] };
  const pane = { pane: "p1", terminal: "term1", tab: "t1", title, program: { name: "Claude", key: "claude", agent: true } };
  const colors = { chrome: "#111", foreground: "#fff", muted: "#aaa", selected: "#222", border: "#333", hover: "#444", dim: "#aaa", input: "#555", working: "#ff0", blocked: "#f00", done: "#0f0", raised: "#222" };
  const imports = {
    "gpui-kit": { View: class {}, div: node, svg: node, image: node },
    "gpui-base": { h_flex: node, Button: node, Scrollbar: { horizontal: node }, ScrollHandle: { new: () => ({ scroll_to_item() {} }) } },
    "herdr-ui": { PaneDropTab: id => (marks.push(["tab", id]), node()), PaneDropBlank: () => (marks.push(["blank"]), node()) },
    "herdr": {
      spaces: () => [space], panes: () => [pane], run() {}, openOverlay: spec => { overlays.push(spec); return "o1"; }, theme: () => colors,
      nextCommand: () => new Promise(() => {}), exec: (...args) => { execs.push(args); return Promise.resolve({ code: 0 }); }, appHome: () => "C:/Users/u/.config/herdr-app",
      window: () => ({ platform: "windows", titlebar: "none", fullscreen: false, buttons: false }),
      shared: () => undefined, layout: () => ({ id: "root", children: [] }), settings: () => ({ zoom: 1 }),
      checking: () => false, setShared() {},
    },
    "./sidebar.js": {
      SIDEBAR: { id: "sidebar" }, DEFAULT_SIDEBAR_WIDTH: 268, expanded: () => true, findNode: () => null, railWidth: () => 44,
      sidebarMode: () => "rail", sidebarWidthKey: "w", resizeSidebar() {}, rememberWidth() {}, toggleSidebar() {}, hideSidebar() {}, showSidebar() {},
    },
  };
  const context = vm.createContext({ localStorage: { getItem: () => null, setItem() {} } });
  const mod = new vm.SourceTextModule(source, { context });
  await mod.link(specifier => {
    const exports = imports[specifier];
    if (!exports) throw new Error(`Unexpected import ${specifier}`);
    return new vm.SyntheticModule(Object.keys(exports), function () {
      for (const [key, value] of Object.entries(exports)) this.setExport(key, value);
    }, { context });
  });
  await mod.evaluate();
  const view = new mod.namespace.default();
  view.init({}, { spawn() {} });
  return { root: view.render() }; // the node proxy is a thenable: never return it bare from async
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
  const marks = [];
  await renderView("x", "Claude", false, [], [], marks);
  assert.deepEqual(marks, [["tab", "t1"], ["blank"]]);
});

test("全部关闭 asks first, and the confirm runs colby-tabs.close-all", async () => {
  const overlays = [];
  const { root } = await renderView("x", "Claude", false, overlays);
  find(root, "close-all").handlers.on_click();
  assert.equal(overlays.length, 1);
  assert.equal(overlays[0].mod, "confirm");
  assert.equal(overlays[0].modal, true);
  assert.match(overlays[0].props.detail, /Hub 不会被关闭/);
  assert.equal(JSON.stringify(overlays[0].props.command), JSON.stringify({ name: "colby-tabs.close-all" })); // object from the vm realm
});
