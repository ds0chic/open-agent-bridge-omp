import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { EventEmitter, on } from "node:events";
import { writeFileSync } from "node:fs";
import { mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { mock } from "node:test";

// Stub only the socket transport: use the production NDJSON frame handlers,
// readiness callbacks, binding state, and mock native session API methods.
const listeners = new Map();
mock.module("node:net", {
  exports: {
    createServer: (connect) => {
      const server = new EventEmitter();
      let socket;
      server.listen = (path, ready) => {
        socket = path;
        if (process.platform !== "win32") writeFileSync(path, "");
        listeners.set(path, connect);
        ready();
      };
      server.close = () => listeners.delete(socket);
      return server;
    },
  },
});
const { default: plugin } = await import("./agent-bridge.ts");

function inbox(directory) {
  const hash = createHash("sha256").update(directory).digest("hex").slice(0, 12);
  return process.platform === "win32"
    ? "\\\\.\\pipe\\open-agent-bridge-inbox-" + process.pid + "-" + hash
    : join(process.env.XDG_RUNTIME_DIR, "open-agent-bridge", "inbox-" + process.pid + "-" + hash + ".sock");
}

async function request(directory, frame) {
  const socket = new EventEmitter();
  socket.writable = true;
  socket.setEncoding = () => {};
  const handler = listeners.get(inbox(directory));
  assert.equal(typeof handler, "function", "the mock inbox is listening");
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error("inbox did not answer")), 1000);
    socket.write = (raw) => {
      clearTimeout(timeout);
      resolve(JSON.parse(raw));
    };
    handler(socket);
    socket.emit("data", JSON.stringify(frame) + "\n");
  });
}

async function testDir(t, label) {
  const root = await mkdtemp(join(tmpdir(), "oc-"));
  const original = ["XDG_RUNTIME_DIR", "AGENT_BRIDGE_STATE_DIR", "OAB_PROFILE"].map((key) => [key, process.env[key]]);
  process.env.XDG_RUNTIME_DIR = root;
  process.env.AGENT_BRIDGE_STATE_DIR = root;
  process.env.OAB_PROFILE = "default";
  t.after(async () => {
    for (const [key, value] of original) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
    await rm(root, { recursive: true, force: true });
  });
  return join(root, label);
}

const frameTo = (sessionId) => ({ type: "user", id: "test-" + sessionId, sessionId, message: { content: "sample" } });
const liveStatus = (id) => ({ type: "session.status", data: { sessionID: id, status: { type: "busy" } } });

test("OpenCode 2.x advertises only host-observed, in-scope active sessions", async (t) => {
  const directory = await testDir(t, "v2");
  const events = new EventEmitter();
  const seen = [];
  const prompted = [];
  let historyLists = 0;
  let unblockLateRead;
  let promptHook;
  const clean = await plugin.setup({
    location: { directory },
    mcp: {},
    event: {
      subscribe: ({ signal }) => (async function* () {
        for await (const [event] of on(events, "host", { signal })) yield event;
      })(),
    },
    session: {
      list: async () => {
        historyLists++;
        return [{ id: "history", directory }];
      },
      get: async ({ sessionID: id }) => {
        seen.push(id);
        if (id === "late-after-close") {
          await new Promise((resolve) => { unblockLateRead = resolve; });
        }
        return {
          id, location: { directory: id === "foreign" ? directory + "-elsewhere" : directory },
          title: id,
          ...(id === "child" ? { parentID: "opened" } : {}),
        };
      },
      hook: async (name, fn) => {
        assert.equal(name, "prompt");
        promptHook = fn;
        return { dispose: () => { promptHook = undefined; } };
      },
      prompt: async (body) => prompted.push(body),
    },
  });
  try {
    for (const type of ["session.created", "session.updated", "session.viewed", "message.updated"]) {
      events.emit("host", { type, data: { sessionID: "history", title: "Historical only" } });
    }
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual((await request(directory, { type: "ping" })).sessions, []);
    assert.deepEqual((await request(directory, { type: "rebind" })).sessions, []);
    assert.equal(historyLists, 0);
    assert.equal((await request(directory, frameTo("history"))).type, "rejected");
    assert.deepEqual(seen, []);
    for (const id of ["opened", "foreign", "child"]) await promptHook({ sessionID: id });
    assert.deepEqual((await request(directory, { type: "ping" })).sessions, [{ sessionId: "opened", name: "opened" }]);
    assert.equal((await request(directory, frameTo("opened"))).type, "ack");
    assert.deepEqual(prompted, [{ sessionID: "opened", text: "sample" }]);

    events.emit("host", liveStatus("second"));
    events.emit("host", { type: "session.archived", data: { sessionID: "opened" } });
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual((await request(directory, { type: "ping" })).sessions, [{ sessionId: "second", name: "second" }]);
    // A different delivery ID avoids testing the preexisting duplicate-ACK path.
    assert.equal((await request(directory, { ...frameTo("opened"), id: "after-close" })).type, "rejected");
    assert.equal(prompted.length, 1);

    events.emit("host", liveStatus("late-after-close"));
    events.emit("host", { type: "session.archived", data: { sessionID: "late-after-close" } });
    await new Promise((resolve) => setImmediate(resolve));
    unblockLateRead();
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual((await request(directory, { type: "ping" })).sessions, [{ sessionId: "second", name: "second" }]);
  } finally {
    await clean();
  }
  assert.equal(promptHook, undefined);
});

test("OpenCode 1.x ignores history, rejects delivery before activity, and evicts a closed pending observation", async (t) => {
  const directory = await testDir(t, "v1");
  let resolveBlocked;
  let seenReads = 0;
  const pluginHooks = await plugin.server({
    directory,
    client: {
      session: {
        get: async ({ path: { id } }) => {
          seenReads++;
          if (id === "closed-during-look-up") {
            await new Promise((resolve) => { resolveBlocked = resolve; });
          }
          return { data: { id, directory } };
        },
        promptAsync: async () => {},
      },
    },
  });
  try {
    await pluginHooks.event({ event: { type: "session.updated", properties: { info: { id: "history" } } } });
    await pluginHooks.event({ event: { type: "session.status", properties: { sessionID: "history", status: { type: "idle" } } } });
    assert.deepEqual((await request(directory, { type: "ping" })).sessions, []);
    assert.equal((await request(directory, frameTo("history"))).type, "rejected");
    assert.equal(seenReads, 0);
    await pluginHooks.event({ event: { type: "session.status", properties: { sessionID: "busy", status: { type: "busy" } } } });
    await pluginHooks["chat.message"]({ sessionID: "prompt" });
    const blocked = pluginHooks["chat.message"]({ sessionID: "closed-during-look-up" });
    await pluginHooks.event({ event: { type: "session.deleted", properties: { info: { id: "closed-during-look-up" } } } });
    resolveBlocked();
    await blocked;
    assert.deepEqual((await request(directory, { type: "ping" })).sessions.map((s) => s.sessionId).sort(), ["busy", "prompt"]);
  } finally {
    await pluginHooks.dispose();
  }
});

async function syntheticInbox(t, label, promptAsync) {
  const directory = await testDir(t, label);
  const hooks = await plugin.server({
    directory,
    client: { session: {
      get: async ({ path: { id } }) => ({ data: { id, directory } }),
      promptAsync,
    } },
  });
  for (const sessionID of ["A", "B"]) await hooks["chat.message"]({ sessionID });
  return { directory, hooks };
}

test("OpenCode deduplicates a pending and settled delivery per session and attempt", async (t) => {
  const calls = [];
  let release;
  const blocked = new Promise((resolve) => { release = resolve; });
  const { directory, hooks } = await syntheticInbox(t, "dedupe", async ({ path: { id } }) => {
    calls.push(id);
    if (id === "A") await blocked;
  });
  try {
    const a = { ...frameTo("A"), id: "m:1" };
    const first = request(directory, a);
    const duplicate = request(directory, a);
    assert.deepEqual(await request(directory, { ...a, sessionId: "B" }),
      { type: "ack", ok: true, id: "m:1", sessionId: "B" });
    assert.deepEqual(calls, ["A", "B"]);
    assert.equal((await request(directory, { ...a, message: { content: "conflict" } })).type, "unknown");
    release();
    const accepted = { type: "ack", id: "m:1", sessionId: "A", ok: true };
    assert.deepEqual(await first, accepted);
    assert.deepEqual(await duplicate, accepted);
    assert.deepEqual(await request(directory, a), accepted);
    assert.equal((await request(directory, { ...a, message: { content: "conflict" } })).type, "unknown");
    assert.deepEqual(calls, ["A", "B"]);
    assert.equal((await request(directory, { ...a, id: "m:2" })).type, "ack");
    assert.deepEqual(calls, ["A", "B", "A"]);
  } finally {
    release();
    await hooks.dispose();
  }
});

test("OpenCode: an ambiguous callback failure is never a pre-native refusal or a second injection", async (t) => {
  let calls = 0;
  const { directory, hooks } = await syntheticInbox(t, "callback", async ({ path: { id } }) => {
    calls++;
    if (id === "A") throw new Error("simulated callback response loss");
    return { error: "simulated SDK error" };
  });
  try {
    for (const id of ["A", "B"]) {
      const first = await request(directory, frameTo(id));
      assert.equal(first.type, "unknown");
      assert.equal(first.ok, false);
      assert.equal(first.phase, undefined);
      assert.equal(first.sessionId, id);
      assert.deepEqual(await request(directory, frameTo(id)), first);
    }
    assert.equal(calls, 2);
    assert.deepEqual(await request(directory, frameTo("not-open")), {
      type: "rejected", code: "binding_not_current", phase: "pre_native",
      id: "test-not-open", sessionId: "not-open", ok: false,
    });
    assert.equal(calls, 2);
  } finally {
    await hooks.dispose();
  }
});

test("OpenCode bounds outstanding callbacks without blocking pings or refusing duplicates", async (t) => {
  let calls = 0;
  let release;
  const blocked = new Promise((resolve) => { release = resolve; });
  const { directory, hooks } = await syntheticInbox(t, "busy", async () => {
    calls++;
    await blocked;
  });
  try {
    const event = (i) => ({ ...frameTo("A"), id: "delivery-" + i });
    const requests = Array.from({ length: 16 }, (_, i) => request(directory, event(i)));
    const duplicate = request(directory, event(1));
    const busy = await request(directory, event(16));
    assert.equal(busy.code, "inbox_busy");
    assert.equal(busy.phase, "pre_native");
    assert.equal((await request(directory, { type: "ping" })).type, "pong");
    assert.equal(calls, 16);
    release();
    for (const ack of await Promise.all([...requests, duplicate])) assert.equal(ack.type, "ack");
    assert.equal(calls, 16);
  } finally {
    release();
    await hooks.dispose();
  }
});

test("OpenCode named profiles use the normalized, separate Rust inbox namespace", async (t) => {
  const directory = await testDir(t, "scope");
  process.env.OAB_PROFILE = "-Blue";
  const hooks = await plugin.server({ directory, client: { session: {} } });
  const hash = createHash("sha256").update(directory).digest("hex").slice(0, 12);
  const scoped = process.platform === "win32"
    ? "\\\\.\\pipe\\open-agent-bridge-profile--blue-inbox-" + process.pid + "-" + hash
    : join(process.env.AGENT_BRIDGE_STATE_DIR, "profiles", "-blue", "run", "inbox-" + process.pid + "-" + hash + ".sock");
  try {
    assert.equal(typeof listeners.get(scoped), "function");
    assert.equal(listeners.has(inbox(directory)), false);
  } finally {
    await hooks.dispose();
  }
  assert.equal(listeners.has(scoped), false);
});

test("OpenCode debounces session notify writes into events/opencode-<pid>/notify without root churn", async (t) => {
  const directory = await testDir(t, "notify-debounce");
  const events = new EventEmitter();
  const runtimeDir = join(process.env.XDG_RUNTIME_DIR, "open-agent-bridge");
  const notifyPath = join(runtimeDir, "events", `opencode-${process.pid}`, "notify");
  const clean = await plugin.setup({
    location: { directory },
    mcp: {},
    event: {
      subscribe: ({ signal }) => (async function* () {
        for await (const [event] of on(events, "host", { signal })) yield event;
      })(),
    },
    session: {
      get: async ({ sessionID: id }) => ({ id, directory, title: `title-${id}` }),
    },
  });
  try {
    const initial = await readFile(notifyPath, "utf8");
    const rootEntries = await readdir(runtimeDir);
    assert.equal(rootEntries.some((name) => name.startsWith("opencode-event-")), false);

    events.emit("host", liveStatus("S1"));
    await new Promise((r) => setTimeout(r, 20));
    events.emit("host", { type: "session.updated", data: { info: { id: "S1", directory, title: "v2" } } });
    events.emit("host", { type: "session.updated", data: { info: { id: "S1", directory, title: "v3" } } });
    // Still debouncing (<120ms): notify file must not have been overwritten yet.
    assert.equal(await readFile(notifyPath, "utf8"), initial);

    await new Promise((r) => setTimeout(r, 170));
    assert.ok((await readdir(runtimeDir)).every((name) => !name.startsWith("opencode-event-")));
    assert.notEqual(await readFile(notifyPath, "utf8"), initial);
  } finally {
    await clean();
  }
});
