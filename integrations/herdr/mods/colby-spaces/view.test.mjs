import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import vm from "node:vm";

const source = await fs.readFile(new URL("./main.js", import.meta.url), "utf8");
let commonDir;
const imports = {
  "gpui-kit": { View: class {}, div: () => ({}), svg: () => ({}) },
  "gpui-base": { v_flex() {}, h_flex() {}, ScrollHandle: { new: () => ({}) } },
  "herdr": {
    spaces: () => [], machines: () => [], panes: () => [], run() {}, openOverlay() {}, hc() {},
    exec: async (_program, args) => {
      if (args[0] === "rev-parse") return { code: 0, stdout: `${args.at(-1) === "--show-toplevel" ? "/work/project" : commonDir}\n`, stderr: "" };
      if (args[0] === "symbolic-ref") return { code: 0, stdout: "refs/heads/main\n", stderr: "" };
      if (args[0] === "rev-list") return { code: 1, stdout: "", stderr: "no upstream" };
      throw new Error(`Unexpected git command: ${args.join(" ")}`);
    },
    theme: () => ({}), shared: () => undefined, setShared() {}, watchFolder: async () => {},
    window: () => ({}), layout: () => ({}),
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
const Spaces = mod.namespace.default;

async function repoName(path) {
  commonDir = path;
  const view = new Spaces();
  view.checked = {};
  view.unsure = new Set();
  view.git = {};
  view.watching = new Map();
  const key = JSON.stringify(["vps", "/work/project"]);
  await view.check(key, {});
  return view.git[key]?.name;
}

test("hidden bare worktrees use their checkout folder as the repo name", async () => {
  assert.equal(await repoName("/work/project/.bare"), "project");
});

test("ordinary git directories keep their project name", async () => {
  assert.equal(await repoName("/work/project/.git"), "project");
});
