import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { copyFile, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { pathToFileURL } from "node:url";

const timeout = 4_000;
async function until(check, reason = "condition", budget = timeout) {
  const until = performance.now() + budget;
  while (!check()) {
    assert(performance.now() < until, "Timed out waiting for " + reason);
    await delay(10);
  }
}
function environment(t, values) {
  for (const [k, value] of Object.entries(values)) {
    const saved = process.env[k];
    if (value === undefined) delete process.env[k];
    else process.env[k] = value;
    t.after(() => { if (saved === undefined) delete process.env[k]; else process.env[k] = saved; });
  }
}
async function install(t, port, identity = "fixture") {
  assert.notEqual(port, 4999);
  const root = await mkdtemp(join(tmpdir(), "oab-direct-test-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(join(root, "extensions"));
  const ext = join(root, "extensions/open-agent-bridge.mts");
  await copyFile(new URL("./agent-bridge.ts", import.meta.url), ext);
  const config = join(root, "mcp.json");
  const entry = {
    enabled: false, disabled: true, type: "http", url: `http://127.0.0.1:${port}/mcp`,
    headers: { "X-OAB-Profile": "testing", ...(identity ? { "X-OAB-Identity": identity } : {}) },
  };
  const save = async () => writeFile(config, JSON.stringify({ mcpServers: { "open-agent-bridge": entry } }));
  await save();
  const module = await import(pathToFileURL(ext));
  return { module, entry, save };
}

const tools = ["hub_status", "send", "reply", "find_sessions"].map(name =>
  ({ name, inputSchema: { type: "object", properties: { field: { type: "string" } } }, description: "fixture: " + name }));
const result = { content: [{ type: "text", text: "exact reply" }], structuredContent: { value: 42 } };

function packet(op, bytes, final = true) {
  const header = Buffer.alloc(bytes.length < 126 ? 2 : bytes.length < 65536 ? 4 : 10);
  header[0] = (final ? 128 : 0) | op;
  header[1] = header.length === 2 ? bytes.length : header.length === 4 ? 126 : 127;
  if (header.length === 4) header.writeUInt16BE(bytes.length, 2);
  if (header.length === 10) header.writeBigUInt64BE(BigInt(bytes.length), 2);
  return Buffer.concat([header, bytes]);
}
async function listen(t, server) {
  const all = new Set();
  server.on("connection", s => { all.add(s); s.once("close", () => all.delete(s)); });
  t.after(() => {
    for (const s of all) s.destroy();
    server.close();
  });
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const port = server.address().port;
  assert.notEqual(port, 4999);
  return port;
}

async function hubFixture(t) {
  const hub = { calls: [], acks: [], hellos: [], connections: [], pongs: [], generation: 1, rejects: [] };
  const server = createServer((req, res) => {
    let data = "";
    req.setEncoding("utf8");
    req.on("data", chunk => { data += chunk; });
    req.on("end", () => {
      const body = JSON.parse(data);
      const headers = req.headers;
      const token = headers["x-oab-session-token"];
      const actor = headers["x-oab-agent-id"];
      if (token !== hub.current?.sessionToken || actor !== hub.current.agentId) {
        hub.rejects.push({ body, actor, token });
        res.writeHead(403).end();
        return;
      }
      const respond = (v, status = 200) => res.writeHead(status, { "Content-Type": "application/json" }).end(JSON.stringify(v));
      if (req.url === "/channel/ack") {
        hub.acks.push({ body, actor, token });
        const echo = { conversationId: body.conversationId, messageId: body.messageId, actorId: body.actorId,
          actorType: body.actorType, state: body.state, attemptCount: body.attempt, detail: body.detail, timestamp: 123 };
        if (body.state === "unknown") { echo.state = "failed"; echo.detail = "delivery_unknown: " + body.detail; }
        if (hub.ackHook?.(body, echo, res, respond)) return;
        respond(echo);
      } else if (req.url === "/mcp") {
        hub.calls.push({ body, actor, token, headers });
        if (hub.rpcHook?.(body, res, respond)) return;
        respond({ jsonrpc: "2.0", id: body.id, result: body.method === "tools/list" ? { tools } : result });
      } else res.writeHead(404).end();
    });
  });
  server.on("upgrade", (req, socket) => {
    assert.equal(req.url, "/ws?profile=testing&identity=fixture");
    const key = createHash("sha1").update(req.headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
    socket.write(["HTTP/1.1 101 Switching Protocols", "Upgrade: websocket", "Connection: Upgrade",
      "Sec-WebSocket-Accept: " + key, "", ""].join("\r\n"));
    socket.on("error", () => {});
    let buf = Buffer.alloc(0);
    const conn = {
      socket, send: frame => socket.write(packet(1, Buffer.from(JSON.stringify(frame)))),
      close: code => { const b = Buffer.alloc(2); b.writeUInt16BE(code); socket.end(packet(8, b)); },
    };
    hub.connections.push(conn);
    hub.conn = conn;
    socket.on("data", chunk => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 2) {
        const op = buf[0] & 15;
        assert(buf[1] & 128, "client frames must be masked");
        const small = buf[1] & 127;
        const h = small < 126 ? 2 : small === 126 ? 4 : 10;
        if (buf.length < h + 4) return;
        const n = h === 2 ? small : h === 4 ? buf.readUInt16BE(2) : Number(buf.readBigUInt64BE(2));
        if (buf.length < h + 4 + n) return;
        const data = buf.subarray(h + 4, h + 4 + n);
        for (let i = 0; i < n; i++) data[i] ^= buf[h + i % 4];
        buf = buf.subarray(h + 4 + n);
        if (op === 8) { socket.end(packet(8, data)); return; }
        if (op === 10) { hub.pongs.push(data.toString()); continue; }
        assert.equal(op, 1);
        const hello = JSON.parse(data.toString());
        hub.hellos.push(hello);
        const reply = { type: "hello_ok", instanceId: "hub-" + hub.generation, agentId: "omp-" + hello.sessionId.replace(/\W/g, "-"),
          sessionId: hello.sessionId, sessionEpoch: hello.sessionEpoch, sessionToken: "token-" + hub.hellos.length,
          profile: hello.profile, identity: hello.identity, pingIntervalMs: 15000 };
        hub.current = reply;
        if (!hub.helloHook?.(hello, reply, conn)) conn.send(reply);
      }
    });
  });
  hub.port = await listen(t, server);
  hub.frame = (messageId = "msg-1", attempt = 1, other = {}) => ({
    type: "channel.message", targetSessionId: hub.current.sessionId, sessionEpoch: hub.current.sessionEpoch, actorId: hub.current.agentId,
    conversationId: "thread:7", messageId, attempt, deliveryKey: messageId + ":" + attempt,
    deliveryToken: "opaque-" + messageId + "-" + attempt, content: "fixture " + messageId, expectsResponse: true, ...other,
  });
  hub.states = id => hub.acks.filter(a => !id || a.body.messageId === id).map(a => a.body.state);
  return hub;
}

function session(id = "ctx:1") {
  const scene = { id, name: "Synthetic OMP", rows: [{ type: "message", id: "anchor-0", parentId: null }] };
  const manager = {
    getSessionId: () => scene.id, getLeafId: () => scene.rows.at(-1)?.id ?? null, getSessionName: () => scene.name,
    getCwd: () => "/synthetic OMP", getBranch: () => [...scene.rows], getEntry: id => scene.rows.find(r => r.id === id),
  };
  scene.ctx = { agent: { kind: "main" }, sessionManager: manager };
  scene.append = (message, changes = {}) => {
    const row = { id: "entry-α:" + scene.rows.length, parentId: manager.getLeafId(), type: "custom_message", ...message, ...changes };
    scene.rows.push(row);
    return row;
  };
  return scene;
}
async function harness(t, opts = {}) {
  const hub = await hubFixture(t);
  const { module } = await install(t, hub.port);
  const scene = session();
  const hooks = new Map(), registered = new Map(), messages = [];
  const pi = {
    on(name, fn) { hooks.set(name, fn); },
    registerTool(tool) { assert(!registered.has(tool.name), "duplicate OMP tool"); registered.set(tool.name, tool); },
    getAllTools: () => Array.from(registered.values()), typebox: { Type: { Unsafe: schema => schema } },
    sendMessage(message, options) { messages.push({ message, options }); return pi.handler?.(message); },
  };
  module.default(pi);
  const event = (name, ctx = scene.ctx) => hooks.get("session_" + name)?.({}, ctx);
  t.after(() => event("shutdown", {}));
  opts.configure?.(hub, pi, scene);
  const before = performance.now();
  await event("start");
  const startup = performance.now() - before;
  await until(() => registered.size === tools.length, "MCP catalog");
  const tool = name => registered.get("mcp__open_agent_bridge_" + name);
  return { hub, scene, pi, messages, event, tool, startup };
}

test("config follows its installation, never a different profile or process command", async t => {
  environment(t, { AGENT_BRIDGE_IDENTITY: "live-team" });
  const a = await install(t, 55012, null);
  const b = await install(t, 55013, "assigned-team");
  assert.deepEqual(a.module.readBridgeServer(), { port: 55012, profile: "testing", identity: "live-team" });
  assert.deepEqual(b.module.readBridgeServer(), { port: 55013, profile: "testing", identity: "assigned-team" });
  for (const url of ["http://127.0.0.1:0/mcp", "http://127.0.0.1:65536/mcp", "http://elsewhere.invalid:10/mcp",
      "http://127.0.0.1:1234/mcp?other", "http://127.0.0.1:1234@elsewhere.invalid/mcp", ""]) {
    a.entry.url = url;
    await a.save();
    assert.throws(a.module.readBridgeServer, /setup omp/);
  }
  a.entry.url = "http://localhost:55012/mcp";
  await a.save();
  assert.deepEqual(a.module.readBridgeServer(), { port: 55012, profile: "testing", identity: "live-team" });
  a.entry.url = "http://127.0.0.1:55012/mcp";
  a.entry.headers["X-OAB-Profile"] = "../x";
  await a.save();
  assert.throws(a.module.readBridgeServer, /setup omp/);
  const code = await readFile(new URL("./agent-bridge.ts", import.meta.url), "utf8");
  assert.doesNotMatch(code, /node:child_process|powershell|McpProcessClient|nativeReceiptEpoch|OAB_OMP_|omp-session-|\/health\b/iu);
});

// The best of three: a paused runner, or Node loading its WebSocket on first use,
// slows one sample. Each sample imports a fresh copy of the extension, so blocking
// work in the hook, a longer wait or a slower handshake slows all three.
test("session_start holds the host for less than 100 ms", async t => {
  environment(t, { HTTP_PROXY: undefined, HTTPS_PROXY: undefined, ALL_PROXY: undefined,
    http_proxy: undefined, https_proxy: undefined, all_proxy: undefined });
  const samples = [];
  for (let i = 0; i < 3; i++) samples.push((await harness(t)).startup);
  const shown = samples.map(ms => ms.toFixed(1)).join(", ") + " ms";
  t.diagnostic("local direct session_start, three synthetic samples: " + shown);
  assert(Math.min(...samples) < 100, "every startup hook sample exceeded 100 ms: " + shown);
});

test("native WebSocket: exact tool results, stable request key, cancellation and no automatic write retry", async t => {
  environment(t, { HTTP_PROXY: undefined, HTTPS_PROXY: undefined, ALL_PROXY: undefined,
    http_proxy: undefined, https_proxy: undefined, all_proxy: undefined });
  const { hub, tool, event, scene } = await harness(t);
  const hello = hub.hellos[0];
  assert.equal(hello.type, "hello");
  assert.equal(hello.protocolVersion, 4);
  assert.equal(hello.profile, "testing");
  assert.equal(hello.client, "omp");
  assert.equal(hello.identity, "fixture");
  assert.equal(hello.sessionId, scene.id);
  assert.equal(hello.name, scene.name);
  assert.equal(hello.cwd, "/synthetic OMP");
  assert(Number.isSafeInteger(hello.sessionEpoch));
  assert.deepEqual(hub.calls.map(c => c.body.method), ["tools/list"]);
  for (const item of tools) {
    assert.equal(tool(item.name).mcpToolName, item.name);
    assert.deepEqual(tool(item.name).parameters, item.inputSchema);
    assert.equal(tool(item.name).description, item.description);
  }
  const payload = { message: "hi", target: "agent" };
  assert.deepEqual(await tool("send").execute("tool-1", payload), result);
  assert.deepEqual(hub.calls.at(-1).body.params, { name: "send", arguments: payload });
  const unique = hub.calls.at(-1).headers["x-oab-client-message-id"];
  assert.match(unique, /^[a-f0-9]{64}$/);
  await tool("send").execute("tool-1", payload);
  assert.equal(hub.calls.at(-1).headers["x-oab-client-message-id"], unique);
  await tool("reply").execute("tool-reply", payload);
  assert.match(hub.calls.at(-1).headers["x-oab-client-message-id"], /^[a-f0-9]{64}$/);
  assert.notEqual(hub.calls.at(-1).headers["x-oab-client-message-id"], unique);
  await tool("hub_status").execute("status", {});
  assert.equal(hub.calls.at(-1).headers["x-oab-client-message-id"], undefined);
  const before = hub.calls.length;
  const aborted = await tool("reply").execute("x", {}, AbortSignal.abort());
  assert(aborted.isError);
  assert.equal(hub.calls.length, before);
  hub.rpcHook = (body, res) => { if (body.method !== "tools/call") return; res.destroy(); return true; };
  const failed = await tool("reply").execute("lost", { message: "uncertain" });
  assert(failed.isError);
  assert.match(failed.content[0].text, /unconfirmed/i);
  await delay(150);
  assert.equal(hub.calls.length, before + 1);
  assert.equal(hub.rejects.length, 0);
  await event("start", { ...scene.ctx, agent: { kind: "sub" } });
  assert.equal(hub.hellos.length, 1);
});

test("proxy-safe direct fallback handles Ping and fragmented UTF-8 without a native WebSocket", async t => {
  let redirected = 0;
  const proxy = await listen(t, createServer((_req, res) => { redirected++; res.writeHead(502).end(); }));
  environment(t, { HTTP_PROXY: "http://127.0.0.1:" + proxy, NO_PROXY: "", no_proxy: "" });
  const original = globalThis.WebSocket;
  globalThis.WebSocket = undefined;
  t.after(() => { globalThis.WebSocket = original; });
  const { hub, scene, pi, messages, tool } = await harness(t);
  pi.handler = m => scene.append(m);
  assert.deepEqual(await tool("hub_status").execute("query", {}), result);
  const frame = hub.frame("unicode", 1, { content: "🚲".repeat(18_000) });
  const bytes = Buffer.from(JSON.stringify(frame));
  hub.conn.socket.write(Buffer.concat([
    packet(1, bytes.subarray(0, 313), false), packet(9, Buffer.from("alive")), packet(0, bytes.subarray(313)),
  ]));
  await until(() => hub.acks.length >= 2 && hub.pongs.length, "Pong and confirmed insert");
  assert.deepEqual(hub.pongs, ["alive"]);
  assert.equal(messages.length, 1);
  assert.equal(messages[0].message.content, frame.content);
  assert.deepEqual(hub.states(), ["accepted", "native_inserted"]);
  assert.equal(redirected, 0);
});

test("direct fallback sends a multi-byte registration with a 64-bit frame length", async t => {
  const original = globalThis.WebSocket;
  globalThis.WebSocket = undefined;
  t.after(() => { globalThis.WebSocket = original; });
  const name = "桥".repeat(22_000);
  const { hub } = await harness(t, { configure: (_hub, _pi, scene) => { scene.name = name; } });
  assert.equal(hub.hellos.length, 1);
  assert.equal(hub.hellos[0].name, name);
});

test("unpaired Esc never blocks a session, and in-flight duplicates never invoke or certify insertion twice", async t => {
  const { hub, scene, messages, event } = await harness(t);
  await event("before_tree");
  await event("before_branch");
  const f = hub.frame();
  for (const changes of [{ sessionEpoch: 1 }, { targetSessionId: "other" }, { attempt: 0 }, { deliveryToken: "" },
      { deliveryKey: "different:1" }, { actorId: "other" }, { agentId: "other" }]) hub.conn.send({ ...f, ...changes });
  await delay(50);
  assert.equal(messages.length, 0);
  hub.conn.send(f);
  hub.conn.send(f);
  hub.conn.send({ ...f, content: "replaced" });
  await until(() => hub.acks.length, "accepted");
  assert.equal(messages.length, 1);
  assert(hub.states().every(state => state === "accepted"));
  const { message, options } = messages[0];
  assert.deepEqual(options, { triggerTurn: true, deliverAs: "followUp" });
  assert.equal(message.display, true);
  assert.equal(message.details.oabDeliveryKey, "msg-1:1");
  assert.equal(message.details.oabAnchor, "anchor-0");
  assert(!JSON.stringify(message).includes(f.deliveryToken));
  assert(!JSON.stringify(message).includes(hub.current.sessionToken));
  const entry = scene.append(message, { id: "ab24e-01:访客" });
  await until(() => hub.states().includes("native_inserted"), "real branch entry");
  const ack = hub.acks.at(-1).body;
  assert.deepEqual(ack, {
    conversationId: "thread:7", messageId: f.messageId, attempt: 1, actorId: hub.current.agentId, actorType: "client",
    state: "native_inserted", nativeSessionId: f.targetSessionId, sessionEpoch: f.sessionEpoch, deliveryToken: f.deliveryToken,
    nativeEntryId: entry.id,
  });
  await delay(30);
  const count = hub.acks.length;
  hub.conn.send(f);
  await until(() => hub.acks.length > count, "repeat exact proof");
  assert.deepEqual(hub.acks.at(-1).body, ack);
  assert.equal(messages.length, 1);
  hub.conn.send(hub.frame("msg-1", 2));
  await until(() => messages.length === 2, "separate attempt");
  assert.equal(messages.at(-1).message.details.oabDeliveryKey, "msg-1:2");
});

test("queued for over 6 seconds across Hub replacement: one handoff, original proof, new authenticated route", { timeout: 18_000 }, async t => {
  const { hub, scene, messages, pi, tool } = await harness(t);
  pi.handler = () => new Promise(() => {}); // a busy followUp may outlive reconnect
  const first = hub.frame("busy");
  const start = performance.now();
  hub.conn.send(first);
  await until(() => hub.acks.length === 1, "immediate accepted");
  const accepted = hub.acks[0];
  assert.equal(accepted.body.state, "accepted");
  const originalActor = accepted.actor;
  const oldToken = accepted.token;
  hub.generation++;
  hub.conn.socket.destroy();
  await until(() => hub.calls.filter(c => c.body.method === "tools/list").length === 2, "new binding");
  assert(hub.current.sessionEpoch > first.sessionEpoch);
  assert.equal(hub.current.agentId, originalActor);
  assert.notEqual(hub.current.sessionToken, oldToken);
  hub.conn.send(first);
  hub.conn.send(hub.frame("busy"));
  assert.deepEqual(await tool("hub_status").execute("status", {}), result);
  assert.equal(hub.calls.at(-1).token, hub.current.sessionToken);
  await delay(Math.max(0, 6050 - (performance.now() - start)));
  assert.deepEqual(hub.states(), ["accepted"]);
  assert.equal(messages.length, 1);
  const entry = scene.append(messages[0].message);
  await until(() => hub.states().includes("native_inserted"), "post-upgrade proof");
  const seen = hub.acks.at(-1);
  assert.equal(seen.token, hub.current.sessionToken);
  assert.equal(seen.body.sessionEpoch, first.sessionEpoch);
  assert.equal(seen.body.deliveryToken, first.deliveryToken);
  assert.equal(seen.body.nativeEntryId, entry.id);
  assert.equal(messages.length, 1);
  assert.deepEqual(hub.states(), ["accepted", "native_inserted"]);
});

test("lost response, mismatched ACK echo and 503 all retry the original evidence, not the followUp", async t => {
  const { hub, pi, scene, messages } = await harness(t);
  pi.handler = m => scene.append(m);
  hub.ackHook = (body, echo, res, send) => {
    switch (hub.acks.length) {
      case 1: res.destroy(); return true;
      case 2: send({ ...echo, messageId: "unrelated" }); return true;
      case 3: send({ code: "hub_draining" }, 503); return true;
      case 5: res.destroy(); return true;
    }
  };
  hub.conn.send(hub.frame("lost"));
  await until(() => hub.acks.length >= 6, "ordered receipt retries");
  assert.deepEqual(hub.states(), ["accepted", "accepted", "accepted", "accepted", "native_inserted", "native_inserted"]);
  assert.deepEqual(hub.acks[0].body, hub.acks[3].body);
  assert.deepEqual(hub.acks[4].body, hub.acks[5].body);
  assert.equal(messages.length, 1);
});

test("completed branch changes revoke unproven delivery even if SID and leaf look unchanged", async t => {
  const { hub, scene, event, messages } = await harness(t);
  const old = hub.frame("before-tree");
  hub.conn.send(old);
  await until(() => hub.states().includes("accepted"));
  await event("tree");
  await until(() => hub.hellos.length === 2 && hub.states().includes("unknown"), "original unknown after tree");
  assert.equal(hub.hellos.at(-1).type, "session.update");
  assert.equal(hub.connections.length, 1);
  scene.append(messages[0].message);
  hub.conn.send(old);
  hub.conn.send(hub.frame("before-tree"));
  hub.conn.send(hub.frame("after-tree"));
  await until(() => messages.length === 2);
  scene.append(messages[1].message);
  await until(() => hub.states("after-tree").includes("native_inserted"));
  assert(!hub.states("before-tree").includes("native_inserted"));
  assert.equal(messages.length, 2);
});

test("metadata refresh keeps original proof while switching to another SID never borrows its authority", async t => {
  const { hub, scene, event, messages } = await harness(t);
  const f = hub.frame("one");
  hub.conn.send(f);
  await until(() => hub.states("one").includes("accepted"));
  scene.name = "renamed";
  await event("start");
  await until(() => hub.calls.length >= 2);
  scene.append(messages[0].message);
  await until(() => hub.states("one").includes("native_inserted"));
  assert.equal(hub.acks.at(-1).body.sessionEpoch, f.sessionEpoch);
  assert.equal(hub.acks.at(-1).token, hub.current.sessionToken);
  assert.equal(hub.hellos.at(-1).name, "renamed");

  const old = hub.frame("same-id");
  hub.conn.send(old);
  await until(() => hub.states("same-id").includes("accepted"));
  const second = session("ctx:2");
  await event("switch", second.ctx);
  await until(() => hub.calls.length >= 3);
  hub.conn.send(old);
  hub.conn.send(hub.frame("same-id"));
  await until(() => messages.length === 3);
  second.append(messages.at(-1).message);
  await until(() => hub.acks.some(a => a.body.nativeSessionId === second.id && a.body.state === "native_inserted"));
  assert(hub.acks.filter(a => a.token === hub.current.sessionToken).every(a => a.body.nativeSessionId === second.id));
  await event("shutdown", scene.ctx); // late shutdown of old session
  assert.equal(hub.connections.length, 1);
  await event("switch");
  await until(() => hub.calls.length >= 4);
  await until(() => hub.acks.some(a => a.body.messageId === "same-id" && a.body.nativeSessionId === scene.id && a.body.state === "unknown"));
  assert(!hub.acks.some(a => a.body.messageId === "same-id" && a.body.nativeSessionId === scene.id && a.body.state === "native_inserted"));
  assert.equal(messages.length, 3);
});

test("same-key branch dedup requires genuine indexed evidence and not just a matching string", async t => {
  const { hub, scene, messages } = await harness(t);
  const f = hub.frame("restored");
  const expected = createHash("sha256").update(JSON.stringify([
    "testing", "fixture", hub.current.agentId, scene.id, f.conversationId, f.messageId, f.attempt, f.sessionEpoch, "anchor-0",
  ])).digest("hex");
  scene.append({ customType: "open-agent-bridge", content: f.content, display: true,
    details: { oabDeliveryKey: f.deliveryKey, oabOrigin: expected, oabAnchor: "anchor-0" } });
  hub.conn.send(f);
  await until(() => hub.acks.length === 1);
  assert.deepEqual(hub.states(), ["native_inserted"]);
  const ambiguous = hub.frame("ambiguous");
  scene.append({ customType: "open-agent-bridge", content: ambiguous.content, display: true,
    details: { oabDeliveryKey: ambiguous.deliveryKey } });
  hub.conn.send(ambiguous);
  await until(() => hub.states("ambiguous").length);
  assert.deepEqual(hub.states("ambiguous"), ["unknown"]);
  assert.equal(messages.length, 0);
});

test("wrong parent, duplicate key, malformed id, lost anchor, wrong index and hidden/wrong-body entries stay unknown", async t => {
  const { hub, scene, pi, event } = await harness(t);
  const base = scene.rows[0];
  const manager = scene.ctx.sessionManager;
  const getEntry = manager.getEntry;
  for (const fault of ["wrong-type", "hidden", "body", "parent", "missing-parent", "duplicate", "id", "control", "lost-anchor", "index"]) {
    scene.rows = [base];
    manager.getEntry = getEntry;
    pi.handler = msg => {
      const row = scene.append(msg);
      if (fault === "wrong-type") row.customType = "other";
      if (fault === "hidden") row.display = false;
      if (fault === "body") row.content = "other";
      if (fault === "parent") row.parentId = "older";
      if (fault === "missing-parent") delete row.parentId;
      if (fault === "duplicate") scene.append(msg);
      if (fault === "id") row.id = "x".repeat(257);
      if (fault === "control") row.id = "a\u0000b";
      if (fault === "lost-anchor") scene.rows.shift();
      if (fault === "index") manager.getEntry = id => id === row.id ? undefined : getEntry(id);
    };
    hub.conn.send(hub.frame(fault));
    await until(() => hub.states(fault).includes("accepted"));
    await event("start"); // a session event is also an observation opportunity
    await until(() => hub.states(fault).includes("unknown"), fault);
    assert.deepEqual(hub.states(fault), ["accepted", "unknown"]);
  }
});

test("pre-invocation refusal is distinct from ambiguous callback failures and never permits same-attempt reinjection", async t => {
  const { hub, scene, pi, messages } = await harness(t);
  const valid = scene.ctx.sessionManager.getEntry;
  delete scene.ctx.sessionManager.getEntry;
  hub.conn.send(hub.frame("unsupported"));
  await until(() => hub.states("unsupported").length);
  assert.deepEqual(hub.states(), ["failed"]);
  assert.equal(hub.acks[0].body.phase, "pre_native");
  assert.equal(messages.length, 0);
  scene.ctx.sessionManager.getEntry = valid;
  for (const kind of ["throw", "reject"]) {
    const f = hub.frame(kind);
    pi.handler = () => {
      if (kind === "throw") throw new Error("ambiguous");
      return Promise.reject(new Error("ambiguous"));
    };
    hub.conn.send(f);
    await until(() => hub.states(kind).includes("unknown"));
    assert.deepEqual(hub.states(kind), ["accepted", "unknown"]);
    assert.equal(hub.acks.at(-1).body.phase, undefined);
    const n = messages.length;
    await delay(25);
    hub.conn.send(f);
    await until(() => hub.states(kind).length >= 3);
    assert.equal(messages.length, n);
    assert.equal(hub.states(kind).at(-1), "unknown");
  }
});

test("a superseded route does not take ownership back; cancelled calls do not survive a switch", async t => {
  const { hub, event, tool } = await harness(t);
  hub.rpcHook = body => body.method === "tools/call";
  const controller = new AbortController();
  const call = tool("send").execute("cancelled", { message: "body" }, controller.signal);
  await until(() => hub.calls.length >= 2);
  controller.abort();
  assert.match((await call).content[0].text, /unconfirmed/i);
  const another = tool("hub_status").execute("pending", {});
  await until(() => hub.calls.length >= 3);
  await event("switch", session("other").ctx);
  assert((await another).isError);
  await until(() => hub.hellos.length === 2);
  hub.conn.close(4001);
  await delay(300);
  assert.equal(hub.connections.length, 1);
  assert((await tool("hub_status").execute("stopped", {})).isError);
});

test("project seed survives cwd change, Hub replacement and switch-back without changing actor, intent or ACK", async t => {
  const firstCwd = "/synthetic OMP/nested/..";
  const secondCwd = "/other project";
  const { hub, scene, messages, event, tool } = await harness(t, {
    configure(hub, _pi, scene) {
      scene.ctx.sessionManager.getCwd = () => firstCwd;
      hub.helloHook = (frame, reply, conn) => {
        const seed = ["omp-coding-agent", frame.projectKey ?? frame.cwd, frame.identity, frame.sessionId].join("\0");
        reply.agentId = "client-omp-coding-agent-" + createHash("sha256").update(seed).digest("hex").slice(0, 12);
        // A mismatched acknowledgement must never own the pending receipt.
        if (hub.generation === 2 && frame.type === "hello") conn.send({ ...reply, agentId: "different-actor" });
      };
    },
  });
  const actor = hub.current.agentId;
  const lists = () => hub.calls.filter(c => c.body.method === "tools/list").length;
  const send = () => tool("send").execute("same-invocation", { target: "other", message: "same request" });
  assert.equal(hub.hellos[0].projectKey, resolve(firstCwd));
  assert.deepEqual(await send(), result);
  const key = hub.calls.at(-1).headers["x-oab-client-message-id"];
  assert.match(key, /^[0-9a-f]{64}$/);
  const original = hub.frame("busy-project");
  hub.conn.send(original);
  await until(() => hub.states().includes("accepted"));
  scene.ctx.sessionManager.getCwd = () => secondCwd;
  await event("start");
  await until(() => lists() === 2, "metadata refresh");
  hub.generation++;
  hub.conn.socket.destroy();
  await until(() => lists() === 3, "replacement Hub");
  assert.deepEqual(hub.hellos.map(f => f.type), ["hello", "session.update", "hello"]);
  for (const frame of hub.hellos.slice(1)) {
    assert.equal(frame.cwd, secondCwd);
    assert.equal(frame.projectKey, resolve(firstCwd));
    assert.equal(frame.agentId, actor);
  }
  scene.append(messages[0].message);
  await until(() => hub.states().includes("native_inserted"));
  assert.equal(hub.acks.at(-1).actor, actor);
  assert.equal(hub.acks.at(-1).token, hub.current.sessionToken);
  assert.equal(hub.acks.at(-1).body.deliveryToken, original.deliveryToken);
  assert.equal(hub.acks.at(-1).body.sessionEpoch, original.sessionEpoch);
  assert.equal(messages.length, 1);
  assert.deepEqual(await send(), result);
  assert.equal(hub.calls.at(-1).headers["x-oab-client-message-id"], key);
  const other = session("another");
  other.ctx.sessionManager.getCwd = () => secondCwd;
  await event("switch", other.ctx);
  await until(() => lists() === 4);
  assert.equal(hub.hellos.at(-1).projectKey, resolve(secondCwd));
  assert.equal(hub.hellos.at(-1).agentId, undefined);
  await event("switch");
  await until(() => lists() === 5);
  assert.equal(hub.hellos.at(-1).projectKey, resolve(firstCwd));
  assert.equal(hub.hellos.at(-1).agentId, actor);
  assert.deepEqual(hub.rejects, []);
});

test("empty v19.6 branch has a null parent; an appended compaction preserves the original anchor", async t => {
  const { hub, scene, messages, event } = await harness(t, { configure(_hub, _pi, scene) { scene.rows = []; } });
  hub.conn.send(hub.frame("root"));
  await until(() => hub.states("root").includes("accepted"));
  const root = scene.append(messages[0].message);
  assert.equal(root.parentId, null);
  assert.equal(root.details.oabAnchor, null);
  await event("start");
  await until(() => hub.states("root").includes("native_inserted"));
  assert.equal(hub.acks.at(-1).body.nativeEntryId, root.id);

  hub.conn.send(hub.frame("after-compact"));
  await until(() => hub.states("after-compact").includes("accepted"));
  scene.rows.push({ type: "compaction", id: "compact", parentId: root.id, firstKeptEntryId: root.id });
  const late = scene.append(messages[1].message);
  assert.equal(late.parentId, "compact");
  assert.equal(late.details.oabAnchor, root.id);
  await event("start");
  await until(() => hub.states("after-compact").includes("native_inserted"));
  assert.equal(hub.acks.at(-1).body.nativeEntryId, late.id);
  assert.equal(messages.length, 2);
});

test("a single unavailable branch read is shared and retried without discarding other accepted follow-ups", async t => {
  const { hub, scene, messages, event } = await harness(t);
  const frames = [hub.frame("read-a"), hub.frame("read-b")];
  for (const f of frames) hub.conn.send(f);
  await until(() => messages.length === 2 && frames.every(f => hub.states(f.messageId).includes("accepted")));
  const manager = scene.ctx.sessionManager;
  const get = manager.getBranch;
  let reads = 0;
  manager.getBranch = () => { reads++; if (reads === 1) throw new Error("not readable yet"); return get(); };
  await event("start");
  assert.equal(reads, 1, "only one snapshot attempt for the active session in this observation");
  const ids = messages.map(({ message }) => scene.append(message).id);
  await event("start");
  await until(() => frames.every(f => hub.states(f.messageId).includes("native_inserted")));
  for (const [i, f] of frames.entries()) {
    assert.deepEqual(hub.states(f.messageId), ["accepted", "native_inserted"]);
    assert.equal(hub.acks.find(a => a.body.messageId === f.messageId && a.body.state === "native_inserted").body.nativeEntryId, ids[i]);
  }
  assert.equal(messages.length, 2);
});

test("persistently unavailable branch reading ends unknown; duplicate cannot invoke again", async t => {
  const { hub, scene, messages } = await harness(t);
  const f = hub.frame("unreadable");
  hub.conn.send(f);
  await until(() => hub.states(f.messageId).includes("accepted"));
  let reads = 0;
  scene.ctx.sessionManager.getBranch = () => { reads++; throw new Error("unavailable"); };
  await until(() => hub.states(f.messageId).includes("unknown"), "bounded background retry", 6500);
  assert.equal(reads, 3);
  assert.deepEqual(hub.states(f.messageId), ["accepted", "unknown"]);
  assert.equal(hub.acks.at(-1).body.phase, undefined);
  hub.conn.send(f);
  await until(() => hub.states(f.messageId).length === 3);
  assert.equal(hub.states(f.messageId).at(-1), "unknown");
  assert.equal(messages.length, 1);
});

test("a leaf change during a failed read is inconsistent, not a transient retry", async t => {
  const { hub, scene, messages, event } = await harness(t);
  const f = hub.frame("changed-leaf");
  hub.conn.send(f);
  await until(() => hub.states(f.messageId).includes("accepted"));
  let reads = 0;
  scene.ctx.sessionManager.getBranch = () => {
    reads++;
    scene.rows.push({ id: "changed", parentId: "anchor-0", type: "message" });
    throw new Error("interrupted read");
  };
  await event("start");
  await until(() => hub.states(f.messageId).includes("unknown"));
  assert.equal(reads, 1);
  assert.deepEqual(hub.states(f.messageId), ["accepted", "unknown"]);
  assert.equal(messages.length, 1);
});
