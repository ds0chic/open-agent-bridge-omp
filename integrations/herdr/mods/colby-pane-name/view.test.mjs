import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import vm from "node:vm";

const source = await fs.readFile(new URL("./main.js", import.meta.url), "utf8");

async function dialog(value, { legacyName = "Legacy name", hcResult = { code: 0, stdout: "", stderr: "" } } = {}) {
  const calls = [];
  const closed = [];
  const input = {
    current: value,
    value() { return this.current; },
    set_selected_range() {},
    on() {},
    focus() {},
  };
  const builder = () => {
    const element = { nodes: [], handlers: {}, attributes: {} };
    return new Proxy(element, { get(target, name, receiver) {
      if (name in target) return target[name];
      if (name === "then") return undefined;
      if (name === "child") return child => { target.nodes.push(child); return receiver; };
      if (name === "when") return (condition, fn) => { if (condition) fn(receiver); return receiver; };
      if (String(name).startsWith("on_")) return (...args) => { target.handlers[name] = args.at(-1); return receiver; };
      return () => receiver;
    } });
  };
  const context = vm.createContext({});
  const imports = {
    "gpui-kit": { View: class {}, div: builder },
    "gpui-base": {
      v_flex: builder,
      h_flex: builder,
      InputState: { new: ({ value }) => { input.current = value; return input; } },
      Input: { new: () => builder() },
    },
    herdr: {
      props: () => ({ pane: "p1", terminal: "t1", overlay: "overlay", value, legacyName }),
      closeOverlay: id => closed.push(id),
      theme: () => ({}),
      hc: async args => { calls.push(["hc", args]); return hcResult; },
      run: (command, args) => calls.push(["run", command, args]),
    },
  };
  const mod = new vm.SourceTextModule(source, { context });
  await mod.link(specifier => {
    const exports = imports[specifier];
    if (!exports) throw new Error(`Unexpected import ${specifier}`);
    return new vm.SyntheticModule(Object.keys(exports), function () {
      for (const [name, value] of Object.entries(exports)) this.setExport(name, value);
    }, { context });
  });
  await mod.evaluate();
  const view = new mod.namespace.default();
  const cx = { notify() {}, timer: { after() {} }, focus_handle: () => ({}) };
  view.init({}, cx);
  await view.save(cx);
  return { calls: JSON.parse(JSON.stringify(calls)), closed, view };
}

test("custom dialog saves a pane name through pane.rename and clears the legacy label", async () => {
  const result = await dialog("  Boundary check  ");
  assert.deepEqual(result.calls, [
    ["hc", ["label", "t1", "colby.pane-name="]],
    ["run", "pane.rename", { pane: "p1", name: "Boundary check" }],
  ]);
  assert.deepEqual(result.closed, ["overlay"]);
});

test("clearing the field sends an empty pane.rename name", async () => {
  const result = await dialog("   ");
  assert.deepEqual(result.calls, [
    ["hc", ["label", "t1", "colby.pane-name="]],
    ["run", "pane.rename", { pane: "p1", name: "" }],
  ]);
  assert.deepEqual(result.closed, ["overlay"]);
});

test("legacy-label cleanup failure leaves the dialog open and does not rename", async () => {
  const result = await dialog("", { hcResult: { code: 1, stdout: "", stderr: "label failed" } });
  assert.deepEqual(result.calls, [["hc", ["label", "t1", "colby.pane-name="]]]);
  assert.deepEqual(result.closed, []);
  assert.equal(result.view.error, "label failed");
});
