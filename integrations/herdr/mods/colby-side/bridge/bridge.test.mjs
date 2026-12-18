import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import vm from "node:vm";
import { fileURLToPath } from "node:url";
import { bridgeProblemCount, DEFAULT_RULES, sha256 } from "./classify.js";

const agent = (id, remarks = "") => ({ agentId: `agent-${id}`, healthy: true, client: "omp", session: { id, name: id, remarks } });

// Only host I/O and HTTP are replaced. poll(), JSON CAS, binding and reconciliation are real.
async function fixture(t, topology, agents, hooks = {}) {
  const home = (await fs.mkdtemp(`${os.tmpdir()}/herdr-binding-`)).replaceAll("\\", "/");
  t.after(() => fs.rm(home, { recursive: true, force: true }));
  const file = `${home}/bridge-topology.json`;
  await fs.writeFile(file, JSON.stringify(topology));
  const state = { agents, posts: [], urls: [], profiles: [], reads: 0, conflicts: 0, live: [] };
  state.configure = text => fs.writeFile(`${home}/bridge-alerts.json`, text);
  state.read = async () => JSON.parse(await fs.readFile(file, "utf8"));
  state.write = async value => fs.writeFile(file, JSON.stringify(value));
  const host = {
    appHome: () => home, spaces: () => [], panes: () => [], terminals: () => [],
    notify() {}, playSound() {}, setShared(_key, snapshot) { state.snapshot = snapshot; },
    hc: async () => ({ stdout: JSON.stringify({ terminals: state.live }), code: 0 }),
    readTextFile: async path => {
      let text; try { text = await fs.readFile(path, "utf8"); } catch (e) { if (e.code === "ENOENT") text = null; else throw e; }
      if (path === file) { state.reads++; await hooks.afterRead?.(state); }
      return text;
    },
    writeTextFile: async (path, text, expected) => {
      if (path === file) await hooks.beforeWrite?.(state);
      let before; try { before = await fs.readFile(path, "utf8"); } catch(e) { if (e.code === "ENOENT") before = null; else throw e; }
      if (before !== expected) { state.conflicts++; throw new Error("CAS conflict"); }
      await fs.mkdir(path.slice(0, path.lastIndexOf("/")), { recursive: true });
      await fs.writeFile(path, text);
    },
  };
  const fetch = async (url, options) => {
    state.urls.push(url);
    state.profiles.push(options?.headers?.["X-OAB-Profile"]);
    const path = new URL(url).pathname;
    if (path === "/health") return { ok: true, json: async () => ({
      product: "open-agent-bridge", protocolMajor: 2, status: "ok", hub: { protocol: 4, profile: "dev", port: 52371 }
    }) };
    if (path === "/agents") return state.registryDown ? { ok: false, status: 503 } : { ok: true, json: async () => state.agents };
    if (path === "/channel/conversations") return { ok: true, json: async () => state.conversations ?? [] };
    if (path.endsWith("/status")) {
      await hooks.status?.(path);
      return { ok: true, json: async () => ({ state: "accepted" }) };
    }
    assert.equal(path, "/channel/messages");
    const card = JSON.parse(options.body); state.posts.push(card);
    await hooks.afterSend?.(state, card);
    return { ok: true };
  };
  const context = vm.createContext({ fetch });
  const cache = new Map();
  async function load(url) {
    const key = String(url); if (cache.has(key)) return cache.get(key);
    const mod = new vm.SourceTextModule(await fs.readFile(fileURLToPath(url), "utf8"), { context, identifier: key }); cache.set(key, mod);
    await mod.link(async spec => {
      const value = spec === "herdr" ? host : spec === "fs/promises" ? fs : null;
      if (value) return new vm.SyntheticModule(Object.keys(value), function() { for (const [k,v] of Object.entries(value)) this.setExport(k,v); }, { context });
      return load(new URL(spec, url));
    }); return mod;
  }
  const mod = await load(new URL("./bridge.js", import.meta.url)); await mod.evaluate();
  state.record = async (terminal, sessionId) => {
    state.live = [{ address: terminal, state: "live", agent: "omp" }];
    await fs.mkdir(`${home}/recovery/sessions`, { recursive: true });
    await fs.writeFile(`${home}/recovery/sessions/${sha256(`${DEFAULT_RULES.terminalSocket}\n${terminal}`)}.json`, JSON.stringify({ sessionId, processStartedAt: 1 }));
  };
  state.poll = () => mod.namespace.poll();
  return state;
}

test("claim rechecks current ownership before writing", async t => {
  const state = await fixture(t, { roles: [{ name: "r", spawn: { nonce: "n", client: "omp", startedAt: 1 } }], routes: [] }, [agent("s", "bind:n")], {
    afterRead: async s => { if (s.reads === 1) await s.write({ roles: [{ name: "r", spawn: { nonce: "n", client: "omp", startedAt: 1 } }, { name: "owner", session: "s" }], routes: [["owner", "r"]] }); },
  });
  await state.poll();
  const current = await state.read();
  assert.equal(current.roles[0].session, undefined);
  assert.equal(current.roles[1].session, "s");
  assert.deepEqual(current.routes, [["owner", "r"]]);
});

test("a CAS conflict settles on the next poll without stealing a session", async t => {
  let changed = false;
  const state = await fixture(t, { roles: [{ name: "r", spawn: { nonce: "n", client: "omp", startedAt: 1 } }], routes: [] }, [agent("s", "bind:n")], {
    beforeWrite: async s => { if (!changed) { changed = true; const x = await s.read(); x.roles.push({ name: "owner", session: "s" }); await s.write(x); } },
  });
  await state.poll(); await state.poll();
  const current = await state.read();
  assert.equal(state.conflicts, 1);
  assert.equal(current.roles[0].session, undefined);
  assert.equal(current.roles[1].session, "s");
});

test("an old card response cannot clear a newly bound session's pending card", async t => {
  const state = await fixture(t, { roles: [{ name: "r", session: "old", sendCard: 1 }], routes: [] }, [agent("old"), agent("new")], {
    afterSend: async s => s.write({ roles: [{ name: "r", session: "new", terminal: "t2", since: 2, sendCard: 2 }], routes: [] }),
  });
  await state.poll();
  const role = (await state.read()).roles[0];
  assert.equal(state.posts[0].toAgentId, "agent-old");
  assert.equal(role.session, "new"); assert.equal(role.sendCard, 2); assert.equal(role.cardSent, undefined);
});

test("a newer send request for the same session survives an old response", async t => {
  const state = await fixture(t, { roles: [{ name: "r", session: "s", sendCard: 1 }], routes: [] }, [agent("s")], {
    afterSend: async s => s.write({ roles: [{ name: "r", session: "s", sendCard: 2 }], routes: [] }),
  });
  await state.poll();
  assert.equal((await state.read()).roles[0].sendCard, 2);
});

test("a matching card response clears only that request", async t => {
  const state = await fixture(t, { roles: [{ name: "r", session: "s", sendCard: 1, duty: "d" }], routes: [["r", "other"]] }, [agent("s")]);
  await state.poll();
  const x = await state.read();
  assert.equal(state.posts.length, 1); assert.equal(x.roles[0].sendCard, undefined);
  assert.ok(x.roles[0].cardSent); assert.equal(x.roles[0].duty, "d"); assert.deepEqual(x.routes, [["r", "other"]]);
});

test("an exact fork record moves a role while the old session stays healthy and delivers a new card", async t => {
  const state = await fixture(t, { roles: [{ name: "r", session: "old", terminal: "t1", cardSent: "old-card", duty: "d" }], routes: [["lead", "r"]] }, [agent("old"), agent("new")]);
  await state.record("t1", "new");
  await state.poll();
  const current = await state.read();
  assert.equal(current.roles[0].session, "new"); assert.equal(current.roles[0].terminal, "t1");
  assert.notEqual(current.roles[0].cardSent, "old-card");
  assert.equal(state.posts[0].toAgentId, "agent-new");
  assert.deepEqual(current.routes, [["lead", "r"]]);
});

test("exact following rechecks ownership changed since the snapshot", async t => {
  const state = await fixture(t, { roles: [{ name: "r", session: "old", terminal: "t1" }], routes: [] }, [agent("old"), agent("new")], {
    afterRead: async s => { if (s.reads === 1) { const x = await s.read(); x.roles.push({ name: "owner", session: "new" }); await s.write(x); } },
  });
  await state.record("t1", "new"); await state.poll();
  const current = await state.read();
  assert.equal(current.roles[0].session, "old"); assert.equal(current.roles[1].session, "new");
  assert.deepEqual(state.posts, []);
});

test("an unavailable registry counts as a footer problem even without conversation alerts", async t => {
  const state = await fixture(t, { roles: [], routes: [] }, []);
  await state.poll();
  assert.equal(bridgeProblemCount(state.snapshot, "connected"), 0);
  state.registryDown = true;
  await state.poll();
  assert.equal(state.snapshot.down, true);
  assert.equal(bridgeProblemCount(state.snapshot, "connected"), 1);
});

test("configured loopback port applies to status and role cards; IDs are one segment each", async t => {
  const state = await fixture(t, { roles: [{ name: "r", session: "s", sendCard: 1 }], routes: [] }, [agent("s")]);
  await state.configure('\ufeff{"oabPort":52371,"profile":"DeV"}');
  state.conversations = [{ conversationId: "c/一", lastMessage: {
    messageId: "m?#%", fromAgentId: "from", toAgentId: "to", createdAt: Date.now(),
  } }];
  await state.poll();
  assert.equal(state.snapshot.profile, "dev");
  assert.equal(state.posts.length, 1);
  assert.equal(state.urls.length, 5);
  assert.deepEqual(state.profiles, Array(5).fill("dev"));
  assert.ok(state.urls.every(url => url.startsWith("http://127.0.0.1:52371/")));
  assert.ok(state.urls[3].endsWith("/channel/messages/c%2F%E4%B8%80/m%3F%23%25/status"));
  assert.equal(state.snapshot.edges[0].state, "delivering");
});

test("status reads overlap at most four at a time; a failed batch is drained without later work", async t => {
  let active = 0, peak = 0, completed = 0, failing = false;
  const state = await fixture(t, { roles: [], routes: [] }, [], { status: async path => {
    active++;
    peak = Math.max(peak, active);
    try {
      if (failing && path.includes("/m1/")) throw new Error("offline");
      await new Promise(resolve => setImmediate(resolve));
    } finally { active--; completed++; }
  } });
  const at = Date.now();
  state.conversations = Array.from({ length: 83 }, (_, i) => ({ conversationId: "c" + i,
    lastMessage: { messageId: "m" + i, fromAgentId: "a", toAgentId: "b", createdAt: at - i } }));
  await state.poll();
  assert.equal(peak, 4);
  assert.equal(completed, 80);
  assert.deepEqual(Array.from(state.snapshot.edges, e => e.id), state.conversations.slice(0, 80).map(c => c.conversationId));
  failing = true; completed = 0;
  await state.poll();
  assert.equal(completed, 4);
  assert.equal(active, 0);
  assert.equal(state.snapshot.down, true);
  assert.equal(state.snapshot.edges.length, 0);
});

test("malformed custom endpoint never falls back to the default", async t => {
  const state = await fixture(t, { roles: [], routes: [] }, []);
  for (const text of ['{"port":-1}', '{"oabPort":"1234/other"}', '{"profile":"dev"}', '{"profile":null}',
    '{"oabPort":null}', '{"oabPort":52371,"port":4999}', '{']) {
    await state.configure(text);
    await state.poll();
    assert.equal(state.snapshot.down, true);
    assert.deepEqual(state.urls, []);
  }
});

test("a reused port owned by a different Hub profile cannot receive a role card", async t => {
  const state = await fixture(t, { roles: [{ name: "r", session: "s", sendCard: 1 }], routes: [] }, [agent("s")]);
  await state.configure('{"oabPort":52371,"profile":"other"}');
  await state.poll();
  assert.equal(state.snapshot.down, true);
  assert.deepEqual(state.urls, ["http://127.0.0.1:52371/health"]);
  assert.deepEqual(state.posts, []);
});

test("a default profile's legacy custom port stays intact", async t => {
  const state = await fixture(t, { roles: [], routes: [] }, []);
  await state.configure('{"port":52374}');
  await state.poll();
  assert.equal(state.snapshot.port, 52374);
  assert.deepEqual(state.profiles, ["default", "default"]);
  assert.ok(state.urls.every(url => url.startsWith("http://127.0.0.1:52374/")));
});
