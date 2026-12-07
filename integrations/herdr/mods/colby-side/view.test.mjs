import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import vm from "node:vm";

// Only the host and the element builders are doubled; the list and its grouping are real.
async function sidebar(storage = new Map(), { tabName = "Main", named = true, title = "Worker" } = {}) {
  const state = { storage, status: "working", helper: "idle", pinnedTabs: [], pinnedTerminal: false, tab: "main", calls: [] };
  const program = { name: "OMP", agent: true, icon: "omp.svg", tint: true };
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
  const rows = () => [["t1", state.status, null], ["t2", state.helper, "t1"]];
  const host = {
    agents: () => rows().map(([address, status], seq) => ({ address, tab: "main", space: "project", space_name: "Project", tab_name: tabName,
      pane: `p-${address}`, status, program, seq, pinned: address === "t2" && state.pinnedTerminal })),
    terminals: () => rows().map(([address, status, parent]) => ({ address, parent, status, state: "live", name: address, labels: {} })),
    panes: () => rows().map(([address]) => ({ terminal: address, pane: `p-${address}`, tab: "main", program, title })),
    spaces: () => [{ id: "project", name: "Project", machine: null, tabs: [{ id: "main", name: tabName, named }] }],
    focused: () => ({ tab: state.tab }), window: () => ({ visible: true }), layoutOptions: () => ({}),
    shared: key => key === "colby.agents.pinned-tabs" ? state.pinnedTabs : undefined,
    setShared: (key, value) => { state.pinnedTabs = value; },
    run: (command, args) => state.calls.push({ command, args }), setAgentOrder() {}, hc: async () => ({ code: 0 }),
  };
  const imports = {
    herdr: host,
    "gpui-kit": { div: builder, image: builder, svg: builder },
    "gpui-base": { v_flex: builder, h_flex: builder },
    "./spaces.js": { spaceFace: (_t, name) => ({ mark: builder(), label: name }) },
  };
  const context = vm.createContext({ localStorage: { getItem: key => storage.get(key) ?? null, setItem: (key, value) => storage.set(key, value) } });
  const cache = new Map();
  async function load(url) {
    if (cache.has(url.href)) return cache.get(url.href);
    const mod = new vm.SourceTextModule(await fs.readFile(url, "utf8"), { context, identifier: url.href });
    cache.set(url.href, mod);
    await mod.link(async (specifier, parent) => {
      const exports = imports[specifier];
      if (!exports) return load(new URL(specifier, parent.identifier));
      return new vm.SyntheticModule(Object.keys(exports), function () { for (const [key, value] of Object.entries(exports)) this.setExport(key, value); }, { context });
    });
    return mod;
  }
  const mod = await load(new URL("./agents.js", import.meta.url));
  await mod.evaluate();
  const cx = { notify() {}, stop_propagation() {}, timer: { every() {} } };
  const list = new mod.namespace.AgentList(cx, true);
  state.render = () => ({ nodes: list.rows({ blocked: "#f00", selected: "#333" }, false) });
  state.click = id => { const row = find(state.render(), id); assert.ok(row, `Missing ${id}`); row.handlers.on_click({}, cx); };
  return state;
}

const walk = (node, id, hidden) => {
  if (node?.attributes?.id?.[0] === id) return node;
  if (!hidden && node?.attributes?.opacity?.[0] === 0 && node?.attributes?.overflow_hidden) return null;
  for (const child of node?.nodes ?? []) { const found = walk(child, id, hidden); if (found) return found; }
  return null;
};
// Visible rows only: a closed fold stays mounted at opacity 0 so it can animate.
const find = (node, id) => walk(node, id, false);
const mounted = (node, id) => walk(node, id, true);
const text = node => typeof node === "string" ? node : (node?.nodes ?? []).map(text).join("");
const height = (s, id) => mounted(s.render(), id).attributes.h[0];

test("tabs start closed; expansion survives status changes, tab pins and a reload", async () => {
  let s = await sidebar();
  assert.ok(find(s.render(), "tab-main"));
  assert.equal(find(s.render(), "terminal-t1"), null);
  s.click("tab-fold-main");
  assert.ok(find(s.render(), "terminal-t1"));
  s.status = "done";
  assert.ok(find(s.render(), "terminal-t1"));
  s.click("tab-pin-main");
  assert.deepEqual([...s.pinnedTabs], ["main"]);
  assert.ok(find(s.render(), "agent-section-pinned"));
  assert.ok(find(s.render(), "terminal-t1"));
  s = await sidebar(s.storage);
  assert.ok(find(s.render(), "terminal-t1"));
});

test("fold heights are the sum of the rows inside, so nothing is clipped", async () => {
  const s = await sidebar();
  assert.equal(height(s, "body-status-2"), 26 + 30);
  s.click("tab-fold-main");
  assert.equal(height(s, "terminals-main"), 26 + 26);
  assert.equal(height(s, "body-status-2"), 26 + 30 + 26 + 26);
  s.click("helper-fold-t1");
  assert.equal(height(s, "body-status-2"), 26 + 30 + 26);
  s.click("agent-section-status-2");
  assert.equal(height(s, "body-status-2"), 0);
});

test("a helper that needs you cannot be folded away", async () => {
  const s = await sidebar();
  s.click("tab-fold-main");
  s.click("helper-fold-t1");
  assert.equal(find(s.render(), "terminal-t2"), null);
  s.helper = "blocked";
  assert.ok(find(s.render(), "terminal-t2"));
});

test("a pinned terminal moves to Pinned and appears once; its row opens a peek", async () => {
  const s = await sidebar();
  s.click("tab-fold-main");
  s.pinnedTerminal = true;
  assert.ok(find(s.render(), "agent-t2"));
  assert.equal(find(s.render(), "terminal-t2"), null);
  s.click("terminal-t1");
  s.click("tab-main");
  assert.deepEqual(s.calls.map(c => [c.command, c.args.terminal ?? c.args.id]), [["terminal.peek", "t1"], ["tab.select", "main"]]);
});

test("the highlight follows the shown tab", async () => {
  const s = await sidebar();
  const lit = () => mounted(s.render(), "tab-on-main").attributes.opacity[0];
  assert.equal(lit(), 1);
  s.tab = "elsewhere";
  assert.equal(lit(), 0);
});

test("unnamed tabs show the live agent title without stripping a leading emoji", async () => {
  const s = await sidebar(new Map(), { tabName: "OMP", named: false, title: "🚀 Deploy" });
  assert.match(text(find(s.render(), "tab-main")), /🚀 Deploy/);
});
