import test from "node:test";
import assert from "node:assert/strict";
import { buildGroups } from "./model.js";

test("foreground agent and pane errors roll up as blocked and outrank done", () => {
  for (const source of ["agent", "pane"]) {
    const program = { name: "OMP", agent: true };
    const groups = buildGroups({
      spaces: [{ id: "s", tabs: [{ id: "error" }, { id: "done" }] }],
      agents: source === "agent" ? [{ address: "t1", tab: "error", status: "error", program }] : [],
      panes: [{ terminal: "t1", tab: "error", pane: "p1", status: "error", program }, { terminal: "t2", tab: "done", pane: "p2", status: "done", program }],
      terminals: [{ address: "t1", state: "live" }, { address: "t2", state: "live" }],
    });
    assert.deepEqual(groups.map(g => g.label), ["Needs you", "Done"]);
    const tab = groups[0].spaces[0].tabs[0];
    assert.equal(tab.status, "blocked");
    assert.equal(tab.terminals[0].status, "blocked");
    assert.equal(tab.rank, 4);
  }
});
