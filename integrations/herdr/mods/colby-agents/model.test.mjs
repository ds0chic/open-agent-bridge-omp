import { test } from "node:test";
import assert from "node:assert/strict";
import { buildGroups } from "./model.js";

const space = (id, tabs, machine = null) => ({ id, name: id, machine, tabs: tabs.map(id => ({ id, name: id })) });
const pane = (terminal, tab) => ({ terminal, tab, pane: `p-${terminal}`, program: { name: "OMP", agent: true } });
const agent = (address, tab, status) => ({ address, tab, status, seq: 1 });
const terminal = (address, parent = null) => ({ address, parent, state: "live", name: address, status: "idle" });
const rows = groups => tabRows(groups).flatMap(t => t.terminals);
const tabRows = groups => groups.flatMap(g => g.spaces.flatMap(s => s.tabs));

// A child with its own pane must not also be copied under its parent's tab.
test("child tabs keep actual ownership; only pane-less descendants follow their parent's tab", () => {
  const groups = buildGroups({
    spaces: [space("project", ["main", "review"])],
    panes: [pane("t1", "main"), pane("t2", "review")],
    agents: [agent("t1", "main", "working"), agent("t2", "review", "done")],
    terminals: [terminal("t1"), terminal("t2", "t1"), terminal("t3", "t2"), terminal("t4", "t3")],
  });
  assert.deepEqual(tabRows(groups).map(t => [t.id, t.terminals.map(t => t.address)]), [
    ["review", ["t2", "t3", "t4"]], ["main", ["t1"]],
  ]);
  const child = rows(groups).find(t => t.address === "t2");
  assert.equal(child.status, "done");
  assert.deepEqual(groups.find(g => g.label === "Done").spaces.flatMap(s => s.tabs.map(t => t.id)), ["review"]);
  assert.deepEqual(child.parent, { address: "t1", name: "t1", tab: "main", tabName: "main", space: "project", live: true, pane: "p-t1" });
  assert.equal(rows(groups).find(t => t.address === "t3").background, true);
  assert.equal(new Set(rows(groups).map(t => t.address)).size, 4);
});

test("tab pins are exclusive, survive status changes and keep split terminals together", () => {
  const input = {
    spaces: [space("project", ["main", "review"])],
    panes: [pane("t1", "main"), pane("t2", "main"), pane("t3", "review")],
    agents: [agent("t1", "main", "idle"), agent("t2", "main", "blocked"), agent("t3", "review", "done")],
    terminals: [terminal("t1"), terminal("t2"), terminal("t3")],
    pinned: ["main"],
  };
  let groups = buildGroups(input);
  assert.deepEqual(groups.map(g => [g.label, g.spaces.flatMap(s => s.tabs.map(t => t.id))]), [["Pinned", ["main"]], ["Done", ["review"]]]);
  assert.deepEqual(tabRows(groups)[0].terminals.map(t => t.address), ["t1", "t2"]);
  assert.equal(tabRows(groups)[0].status, "blocked");
  input.agents[1].status = "working";
  groups = buildGroups(input);
  assert.equal(groups[0].label, "Pinned");
  assert.equal(tabRows(groups)[0].status, "working");
  input.pinned = [];
  assert.deepEqual(buildGroups(input).map(g => g.label), ["Done", "Working"]);
});

test("same-named spaces and remote addresses stay distinct; parent can be outside the space", () => {
  const left = space("left", ["main"]), right = space("right", ["vps/main"], "vps");
  left.name = right.name = "same";
  const groups = buildGroups({
    spaces: [left, right],
    panes: [pane("t1", "main"), pane("vps/t1", "vps/main")],
    agents: [agent("t1", "main", "idle"), agent("vps/t1", "vps/main", "working")],
    terminals: [terminal("t1"), terminal("vps/t1", "t1")],
  });
  assert.deepEqual(groups.map(g => [g.label, g.spaces.map(s => [s.id, s.machine])]), [["Working", [["right", "vps"]]], ["Idle", [["left", null]]]]);
  const child = rows(groups).find(t => t.address === "vps/t1");
  assert.equal(child.parent.space, "left");
  assert.equal(child.parent.tabName, "main");
});

test("parked children use their live tab labels when their parent is gone; unrelated terminals stay hidden", () => {
  const child = { ...terminal("t2", "gone"), labels: { "herdr.space": "project", "herdr.tab": "review" } };
  const groups = buildGroups({
    spaces: [space("project", ["review"])], panes: [], agents: [],
    terminals: [child, terminal("unrelated"), { ...terminal("ended", "t2"), state: "exited" }],
  });
  assert.deepEqual(rows(groups).map(t => [t.address, t.background]), [["t2", true]]);
  assert.equal(rows(groups)[0].parent.address, "gone");
  assert.equal(rows(groups)[0].parent.live, false);
});

test("foreground done stays Done, background done stays idle and errors need attention", () => {
  const input = {
    spaces: [space("project", ["main"])], panes: [pane("t1", "main")],
    agents: [agent("t1", "main", "done")],
    terminals: [terminal("t1"), { ...terminal("t2", "t1"), status: "done" }],
  };
  let groups = buildGroups(input);
  assert.equal(groups[0].label, "Done");
  assert.equal(rows(groups)[1].status, "idle");
  input.agents[0].status = "idle";
  groups = buildGroups(input);
  assert.equal(groups[0].label, "Idle");
  assert.equal(tabRows(groups)[0].status, "idle");
  input.terminals[1].status = "error";
  groups = buildGroups(input);
  assert.equal(groups[0].label, "Needs you");
  assert.equal(tabRows(groups)[0].status, "blocked");
});

test("shell split panes are kept within agent tabs and parent cycles cannot duplicate or hang", () => {
  const groups = buildGroups({
    spaces: [space("project", ["main", "shell-only"])],
    panes: [pane("t1", "main"), { ...pane("shell", "main"), program: { name: "PowerShell", shell: true } }, { ...pane("other", "shell-only"), program: { name: "PowerShell", shell: true } }],
    agents: [agent("t1", "main", "working")],
    terminals: [terminal("t1"), terminal("shell"), terminal("other"), terminal("t2", "t3"), terminal("t3", "t2")],
  });
  assert.deepEqual(tabRows(groups).map(t => t.id), ["main"]);
  assert.deepEqual(rows(groups).map(t => t.address), ["t1", "shell"]);
});

test("status is the outermost group across spaces; tabs appear once within each status", () => {
  const groups = buildGroups({
    spaces: [space("a", ["a-done", "a-working"]), space("b", ["b-done", "b-idle"])],
    panes: [pane("t1", "a-done"), pane("t2", "a-working"), pane("t3", "b-done"), pane("t4", "b-idle")],
    agents: [agent("t1", "a-done", "done"), agent("t2", "a-working", "working"), agent("t3", "b-done", "done"), agent("t4", "b-idle", "idle")],
    terminals: [terminal("t1"), terminal("t2"), terminal("t3"), terminal("t4")],
  });
  assert.deepEqual(groups.map(g => [g.label, g.spaces.map(s => [s.id, s.tabs.map(t => t.id)])]), [
    ["Done", [["a", ["a-done"]], ["b", ["b-done"]]]],
    ["Working", [["a", ["a-working"]]]],
    ["Idle", [["b", ["b-idle"]]]],
  ]);
});
