import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import vm from "node:vm";

const source = await fs.readFile(new URL("./relay.js", import.meta.url), "utf8");
const home = "C:\\Users\\test";
const relayDir = home + "\\herdr-bridge";

async function fixture(raw, launch = () => ({code: 0})) {
  const context = vm.createContext({});
  const mod = new vm.SourceTextModule(source, {context});
  const calls = [];
  const host = {home: () => home, readTextFile: async path => {
    assert.equal(path, relayDir + "\\relay.json"); return raw;
  }, exec: async (program, args, opts) => {
    calls.push([program, Array.from(args), opts.timeout]); return launch();
  }};
  await mod.link(name => {
    const values = name === "herdr" ? host : name === "net" ? {default: {}} : assert.fail(name);
    return new vm.SyntheticModule(Object.keys(values), function () {
      for (const [k,v] of Object.entries(values)) this.setExport(k,v);
    }, {context});
  });
  await mod.evaluate();
  return {start: mod.namespace.startRelay, calls};
}

test("relay uses configured local pythonw as a single executable, preserving spaces", async () => {
  const path = "D:\\Python Tools\\pythonw.exe";
  const {start,calls} = await fixture("\uFEFF" + JSON.stringify({pythonw:path}));
  await start();
  assert.deepEqual(calls, [[path, [relayDir + "\\relay.py","--detach"],15000]]);
});

test("legacy relay keeps its interpreter; UI-only install starts nothing", async () => {
  const old = await fixture("{}"); await old.start();
  assert.equal(old.calls[0][0], home + "\\AppData\\Local\\Programs\\Python\\Python313\\pythonw.exe");
  const missing = await fixture(null); await missing.start();
  assert.equal(missing.calls.length,0);
});

test("invalid config or failed launch never falls back to another interpreter", async () => {
  const bad = await fixture(JSON.stringify({pythonw: "py"}));
  await assert.rejects(bad.start(), /absolute local path/); assert.equal(bad.calls.length,0);
  const failed = await fixture(JSON.stringify({pythonw: "D:\\Py\\pythonw.exe"}), () => { throw Error("unavailable"); });
  await assert.rejects(failed.start(), /unavailable/); assert.equal(failed.calls.length,1);
});
