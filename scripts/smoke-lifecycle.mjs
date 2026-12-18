// Black-box lifecycle smoke. Run with Node 24+ and a directory containing the
// two built OAB executables. Only a new isolated loopback Hub and mock WS run.
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";
import { once } from "node:events";

const bins = resolve(process.argv[2] ?? "backend/target/debug");
const exe = name => join(bins, name + (process.platform === "win32" ? ".exe" : ""));
const root = await mkdtemp(join(tmpdir(), "oab-life-"));
const db = join(root, "hub.sqlite");
const listener = createServer();
listener.listen(0, "127.0.0.1");
await once(listener, "listening");
const port = listener.address().port;
await new Promise(resolveClose => listener.close(resolveClose));
assert.notEqual(port, 4999);
const url = "http://127.0.0.1:" + port;
const env = {
  PATH: process.env.PATH, SystemRoot: process.env.SystemRoot, WINDIR: process.env.WINDIR,
  TEMP: root, TMP: root, TMPDIR: root, HOME: root, USERPROFILE: root,
  APPDATA: root, LOCALAPPDATA: root, AGENT_BRIDGE_STATE_DIR: root,
  OAB_BACKEND_URL: url, AGENT_BRIDGE_IDENTITY: "smoke", NO_PROXY: "*",
};
// Seed a private V2 fixture before the sole Hub writer opens the database.
const clock = new DatabaseSync(db);
try {
  clock.exec("CREATE TABLE channel_messages(message_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL, created_at INTEGER NOT NULL, payload_json TEXT NOT NULL);" +
    "CREATE TABLE channel_acks(ack_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL, message_id TEXT NOT NULL, timestamp INTEGER NOT NULL, payload_json TEXT NOT NULL);" +
    "CREATE TABLE oab_activity(identity TEXT NOT NULL, client TEXT NOT NULL, session_id TEXT NOT NULL, last_activity_at INTEGER NOT NULL, PRIMARY KEY(identity,client,session_id));" +
    "PRAGMA user_version=2;");
  const seed = clock.prepare("INSERT INTO oab_activity(identity, client, session_id, last_activity_at) VALUES (?,?,?,?)");
  seed.run("smoke", "claude", "sid-a", Date.now() - 181 * 60000);
  seed.run("smoke", "codex", "sid-b", Date.now() - 8 * 86400000);
} finally { clock.close(); }
const hub = spawn(exe("oab-server"), [
  "--headless", "--host", "127.0.0.1", "--port", String(port),
  "--isolated-root", root, "--db", db, "--no-tailscale",
], { env, cwd: root, stdio: "ignore" });
const exited = once(hub, "exit").catch(() => []);
const cli = (...args) => {
  const res = spawnSync(exe("oab"), args, { env, cwd: root, timeout: 10000, encoding: "utf8" });
  assert.equal(res.status, 0, args[0] + ": " + (res.error || res.stderr));
  return JSON.parse(res.stdout);
};
async function until(fn) {
  const max = Date.now() + 10000;
  while (Date.now() < max) {
    if (await fn()) return;
    await delay(25);
  }
  throw new Error("Timed out waiting for an OAB condition");
}
const req = (path, data) => fetch(url + path, {
  method: data ? "POST" : "GET",
  headers: { "Content-Type":"application/json" }, body: data && JSON.stringify(data),
  signal: AbortSignal.timeout(2500), redirect: "error",
});
const rpc = async (name, args) => {
  const res = await req("/mcp", { jsonrpc:"2.0", id:1, method:"tools/call",
    params: { name, arguments: { identity:"smoke", ...args } } });
  const response = await res.json();
  assert(!response.error, JSON.stringify(response));
  return response.result;
};
let ws;
try {
  await until(async () => {
    if (hub.exitCode !== null || !hub.pid) throw new Error("Isolated Hub did not start");
    const res = await req("/api/v1/status").catch(() => null);
    if (!res?.ok) return false;
    // Verify ownership before the first write. Never use a pre-existing Hub.
    assert.equal((await res.json()).dbPath, db);
    return true;
  });
  const ids = ["client-smoke-a", "client-smoke-b"];
  assert.deepEqual(cli("discover", "--json"), []);
  for (const [i, agentId] of ids.entries()) {
    const client = i ? "codex" : "claude";
    const res = await req("/agents/register", {
      agentId, identity:"smoke", entryType:"client", sessionStatus:"bound",
      name:agentId, clientInfo:{ clientName:client, clientVersion:"mock" },
      session:{client, id:i ? "sid-b" : "sid-a"},
    });
    assert(res.ok, "mock registration");
  }
  const messages = [];
  ws = new WebSocket(url.replace("http:", "ws:") + "/ws");
  ws.addEventListener("message", e => messages.push(JSON.parse(e.data)));
  await once(ws, "open", { signal: AbortSignal.timeout(3000) });
  ws.send(JSON.stringify({type:"identify_sessions", agentIds:ids}));
  await until(() => messages.some(m => m.type === "identified_sessions"));
  const listed = state => cli("discover","--state",state,"--json").map(s => s.agentId);
  assert.deepEqual(listed("sleeping"), [ids[0]]);
  assert.deepEqual(listed("deep_sleep"), [ids[1]]);
  assert.deepEqual(listed("active"), []);
  const out = await rpc("find_sessions", {state:"sleeping",view:"pick"});
  assert.equal(JSON.parse(out.content[0].text)[0].agentId, ids[0]);
  assert.equal((await rpc("send", {target:ids[0],message:"never",autoHeal:true})).isError, true);
  assert.equal(cli("wake",ids[0]).changed, true);
  assert.equal(cli("wake",ids[0]).changed, false);
  assert.deepEqual(listed("active"), [ids[0]]);
  assert.deepEqual(listed("deep_sleep"), [ids[1]]);
  assert(!(await rpc("send",{target:ids[0],message:"explicit"})).isError);
  await until(() => messages.some(m => m.type === "channel.message"));
  assert.deepEqual(messages.filter(m => m.type === "channel.message").map(m => m.data.content), ["explicit"]);
  assert(!(await rpc("wake_session",{target:ids[1]})).isError);
  assert.deepEqual(listed("active").sort(), ids);
  ws.close();
  await until(async () => (await (await req("/agents?identity=smoke")).json()).length === 0);
  assert.equal((await rpc("wake_session",{target:ids[1]})).isError, true);
  assert.deepEqual(cli("discover","--json"), []);
  console.log("PASS: isolated oab-server + real oab CLI + MCP + synthetic multi-session WS; no native client");
} finally {
  ws?.close();
  if (hub.exitCode === null && hub.pid) hub.kill();
  await exited;
  await rm(root, { recursive:true, force:true, maxRetries:3 });
}
