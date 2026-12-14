import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { EventEmitter, on } from "node:events";
import { writeFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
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
  const original = process.env.XDG_RUNTIME_DIR;
  process.env.XDG_RUNTIME_DIR = root;
  t.after(async () => {
    if (original === undefined) delete process.env.XDG_RUNTIME_DIR;
    else process.env.XDG_RUNTIME_DIR = original;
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
