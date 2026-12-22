import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import vm from "node:vm";

const source = await fs.readFile(new URL("./main.js", import.meta.url), "utf8");
const builder = () => {
  const element = { nodes: [], attributes: {} };
  return new Proxy(element, { get(target, name, receiver) {
    if (name in target) return target[name];
    if (name === "then") return undefined;
    if (name === "when") return (condition, fn) => { if (condition) fn(receiver); return receiver; };
    if (name === "child") return value => { target.nodes.push(value); return receiver; };
    return (...args) => { target.attributes[name] = args; return receiver; };
  } });
};
const find = (node, id) => node?.attributes?.id?.[0] === id ? node : (node?.nodes ?? []).map(child => find(child, id)).find(Boolean) ?? null;

async function dot(updates, narrow) {
  const imports = {
    herdr: { agents: () => [], checking: () => true, keys: () => [], layout: () => null, openOverlay() {}, props: () => ({ part: "foot" }), run() {}, spaces: () => [], theme: () => ({ accent: "#00f" }), updates: () => updates, window: () => null },
    "gpui-kit": { View: class {}, div: builder, image: builder },
    "gpui-base": { h_flex: builder, v_flex: builder, ScrollHandle: {} },
    "./agents.js": { AgentList: class {} }, "./spaces.js": { SpaceList: class {} }, "./bridge/main.js": { default: class {} },
    "./menus.js": { SidebarMenu: class {}, formatShortcut: () => "", icon: builder },
    "./sidebar.js": { SIDEBAR: {}, DEFAULT_SIDEBAR_WIDTH: 268, expanded: () => !narrow, findNode: () => null, sidebarMode: () => "rail", rememberWidth() {}, toggleSidebar() {} },
  };
  const context = vm.createContext({});
  const mod = new vm.SourceTextModule(source, { context });
  await mod.link(specifier => new vm.SyntheticModule(Object.keys(imports[specifier]), function () {
    for (const [key, value] of Object.entries(imports[specifier])) this.setExport(key, value);
  }, { context }));
  await mod.evaluate();
  const view = new mod.namespace.default();
  view.init(null, {});
  return find(view.render(), "sheet-settings").nodes.some(child => child.attributes.rounded_full);
}

test("the Settings dot: an update to restart into, or one waiting for the person to download it", async () => {
  const app = { ready: null, available: null, downloading: false };
  for (const narrow of [false, true]) for (const [mode, change, shown] of [
    ["auto", {}, false],
    ["auto", { ready: "0.1.22" }, true],
    ["notify", { available: "0.1.22" }, true],
    ["off", { available: "0.1.22" }, true],
    ["notify", { available: "0.1.22", downloading: true }, true],
    ["auto", { available: "0.1.22" }, true], // the download failed
    ["auto", { available: "0.1.22", downloading: true }, false],
  ]) assert.equal(await dot({ app: { ...app, ...change }, mode }, narrow), shown, `${mode} ${JSON.stringify(change)}`);
});
