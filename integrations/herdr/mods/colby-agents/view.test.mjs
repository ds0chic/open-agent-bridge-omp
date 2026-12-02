import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import vm from "node:vm";

// Only the native host and element builders are doubled; rendering and grouping are real.
async function sidebar(storage = new Map(), tabId = "main", options = {}) {
  const state = { storage, status: "working", pinned: [], calls: [] };
  state.focus = { space: "project", tab: tabId, pane: "pane", terminal: "t1", shown: null, agent: null, cwd: null };
  const program = { name: "OMP", agent: true, icon: "omp.svg", tint: true };
  const space = { id: "project", name: "Project", machine: null, tabs: [{ id: tabId, name: options.tabName ?? "Main", named: options.named ?? true }] };
  const pane = { pane: "pane", terminal: "t1", tab: tabId, program, title: options.title ?? "Worker" };
  const terminal = { address: "t1", name: "Worker", state: "live", parent: null, program };
  const builder = () => {
    const element = { nodes: [], handlers: {}, attributes: {} };
    return new Proxy(element, { get(target, name, receiver) {
      if (name in target) return target[name];
      if (name === "then") return undefined;
      if (name === "when") return (condition, fn) => { if (condition) fn(receiver); return receiver; };
      if (name === "child") return value => { target.nodes.push(value); return receiver; };
      if (name === "children") return values => { target.nodes.push(...values); return receiver; };
      if (String(name).startsWith("on_")) return (...args) => { target.handlers[name] = args.at(-1); return receiver; };
      return (...args) => { target.attributes[name] = args; return receiver; };
    } });
  };
  const colors = { foreground: "#ffffff", muted: "#aaaaaa", dim: "#666666", working: "#e5b65c", blocked: "#ff6666", done: "#77bb88", idle: "#888888", ansi4: "#6699dd", accent: "#6699dd", border: "#333333", input: "#444444", chrome: "#111111", raised: "#222222", hover: "#292929", selected: "#30343a" };
  const host = {
    agents: () => [{ address: "t1", tab: tabId, status: state.status, focused: false, program, seq: 1 }],
    terminals: () => [{ ...terminal, status: state.status }], panes: () => [pane], spaces: () => [space],
    focused: () => state.focus, layout: () => ({ id: "sidebar", size: { px: 268 } }),
    theme: () => colors, window: () => ({ platform: "windows" }),
    shared: key => key === "colby.agents.pinned-tabs" ? state.pinned : undefined,
    setShared: (key, value) => { if (key === "colby.agents.pinned-tabs") state.pinned = value; },
    run: (command, args) => state.calls.push({ command, args }), setAgentOrder() {},
  };
  const context = vm.createContext({ localStorage: { getItem: key => storage.get(key) ?? null, setItem: (key, value) => storage.set(key, value) } });
  const cache = new Map();
  async function load(url) {
    if (cache.has(url.href)) return cache.get(url.href);
    const mod = new vm.SourceTextModule(await fs.readFile(url, "utf8"), { context, identifier: url.href });
    cache.set(url.href, mod);
    await mod.link(async (specifier, parent) => {
      const exports = specifier === "herdr" ? host : specifier === "gpui-kit" ? { View: class {}, div: builder, image: builder, svg: builder } : specifier === "gpui-base" ? { v_flex: builder, h_flex: builder } : null;
      if (!exports) return load(new URL(specifier, parent.identifier));
      return new vm.SyntheticModule(Object.keys(exports), function () { for (const [key, value] of Object.entries(exports)) this.setExport(key, value); }, { context });
    });
    return mod;
  }
  const mod = await load(new URL("./main.js", import.meta.url)); await mod.evaluate();
  const view = new mod.namespace.default();
  const cx = { notify() {}, stop_propagation() {}, timer: { every() {} } };
  view.init({}, cx);
  state.render = () => view.render(cx);
const text = node => typeof node === "string" ? node : (node?.nodes ?? []).map(text).join("");
  state.text = text;
  state.click = id => { const row = find(state.render(), id); assert.ok(row, `Missing ${id}`); row.handlers.on_click({}, cx); };
  return state;
}

// Visible rows only: a closed fold stays mounted at opacity 0 so it can animate.
function find(node, id) {
  if (node?.attributes?.id?.[0] === id) return node;
  if (node?.attributes?.opacity?.[0] === 0) return null;
  for (const child of node?.nodes ?? []) { const found = find(child, id); if (found) return found; }
  return null;
}

function findMounted(node, id) {
  if (node?.attributes?.id?.[0] === id) return node;
  for (const child of node?.nodes ?? []) { const found = findMounted(child, id); if (found) return found; }
  return null;
}

const selectedOpacity = (s, id) => findMounted(s.render(), `selected-${id}`).attributes.opacity[0];

test("fold heights match the rows so nothing is clipped", async () => {
  const s = await sidebar();
  s.click("fold-main");
  const root = s.render();
  assert.deepEqual(findMounted(root, "body-main").attributes.h, [26 + 5]);
  assert.deepEqual(findMounted(root, "body-status-2/space-project").attributes.h, [34 + 26 + 3]);
  assert.deepEqual(findMounted(root, "body-status-2").attributes.h, [26 + 4 + 34 + 26]);
  s.click("fold-main");
  assert.deepEqual(findMounted(s.render(), "body-main").attributes.h, [5]);
  assert.deepEqual(findMounted(s.render(), "body-status-2").attributes.h, [26 + 4 + 34]);
});

test("folded sections stop animating their status marks", async () => {
  const s = await sidebar();
  const spinning = (root, id) => JSON.stringify(findMounted(root, id), (key, value) => key === "spin" ? "SPIN" : value).includes("SPIN");
  assert.equal(spinning(s.render(), "body-main"), false);
  s.click("fold-main");
  assert.equal(spinning(s.render(), "body-main"), true);
  s.click("status-2");
  assert.equal(spinning(s.render(), "body-main"), false);
  assert.equal(spinning(s.render(), "tab-main"), false);
});

// A new tab must stay compact until the user explicitly expands its terminal list.
test("tabs default closed and manual expansion survives status changes, pinning and reload", async () => {
  let s = await sidebar();
  assert.ok(find(s.render(), "tab-main"));
  assert.equal(find(s.render(), "terminal-t1"), null);
  s.click("fold-main");
  assert.ok(find(s.render(), "terminal-t1"));
  s.status = "done";
  assert.ok(find(s.render(), "terminal-t1"));
  s.pinned = ["main"];
  assert.ok(find(s.render(), "terminal-t1"));
  s = await sidebar(s.storage);
  assert.ok(find(s.render(), "terminal-t1"));
  s.click("fold-main");
  assert.equal(find(s.render(), "terminal-t1"), null);
  s = await sidebar(s.storage);
  assert.equal(find(s.render(), "terminal-t1"), null);
});

test("group folding preserves a manually expanded tab and new tabs do not inherit its expansion", async () => {
  const s = await sidebar();
  s.click("fold-main");
  s.click("status-2");
  assert.equal(find(s.render(), "tab-main"), null);
  s.click("status-2");
  assert.ok(find(s.render(), "terminal-t1"));
  const fresh = await sidebar(s.storage, "new");
  assert.ok(find(fresh.render(), "tab-new"));
  assert.equal(find(fresh.render(), "terminal-t1"), null);
});

test("selection follows the shown tab even when collapsed or a mod pane holds focus", async () => {
  const s = await sidebar();
  assert.equal(find(s.render(), "terminal-t1"), null);
  assert.equal(findMounted(s.render(), "selected-main").attributes.bg?.[0], "#30343a");
  assert.equal(selectedOpacity(s, "main"), 1);
  s.click("fold-main");
  assert.equal(selectedOpacity(s, "main"), 1);
  assert.equal(find(s.render(), "terminal-t1").attributes.bg, undefined);
  s.focus = { ...s.focus, pane: "files", terminal: null, agent: null };
  assert.equal(selectedOpacity(s, "main"), 1);
  s.focus = { ...s.focus, space: "other", tab: "elsewhere", terminal: "t1" };
  assert.equal(selectedOpacity(s, "main"), 0);
  s.focus = null;
  assert.equal(selectedOpacity(s, "main"), 0);
});

test("unnamed tabs show live agent titles without stripping a leading emoji", async () => {
  const s = await sidebar(new Map(), "main", { tabName: "OMP", named: false, title: "🚀 Deploy" });
  assert.match(s.text(find(s.render(), "tab-main")), /🚀 Deploy/);
});
