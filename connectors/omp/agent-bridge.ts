/**
 * OAB v4: one direct loopback socket per main OMP session. No companion
 * process or private journal. An accepted follow-up isn't evidence of an
 * insertion, and a branch witness isn't evidence of display or durability.
 */
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { Agent, request } from "node:http";
import { connect } from "node:net";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

type Row = {
  id: string; parentId?: string | null; type: string; customType?: string;
  content?: unknown; display?: boolean; details?: unknown;
};
type Manager = {
  getSessionId: () => string | undefined;
  getSessionName?: () => string | undefined;
  getCwd?: () => string;
  getLeafId: () => string | null;
  getBranch: () => readonly Row[];
  getEntry: (id: string) => Row | undefined;
};
type Context = { agent?: { kind?: "main" | "sub" }; cwd?: string; sessionManager?: Manager };
type Tool = { name: string; description?: string; inputSchema: Record<string, unknown> };
type Details = { oabDeliveryKey: string; oabAnchor: string | null; oabOrigin: string };
type Extension = {
  on(event: "session_start" | "session_switch" | "session_branch" | "session_tree" | "session_clear" | "session_shutdown",
    handler: (event: unknown, ctx: Context) => unknown): unknown;
  sendMessage(
    message: { customType: string; content: string; display: boolean; details: Details },
    options: { triggerTurn: boolean; deliverAs: "followUp" },
  ): void | Promise<void>;
  registerTool(tool: {
    name: string; label: string; description?: string; parameters: unknown;
    mcpServerName: string; mcpToolName: string;
    execute: (id: string, params: Record<string, unknown>, signal?: AbortSignal) => Promise<unknown>;
  }): unknown;
  getAllTools(): Array<{ name: string }>;
  typebox: { Type: { Unsafe(schema: Record<string, unknown>): unknown } };
};
type Project = { readonly key: string; agentId?: string };
type Session = {
  id: string; project: Project; cwd: string; name?: string; manager: Manager; life: AbortController;
};
type Registration = {
  session: Session; epoch: number; agentId: string; token: string; life: AbortController;
};
type Json = Record<string, unknown>;
type Config = { port: number; identity: string; profile: string };

const digest = (...parts: unknown[]) => createHash("sha256").update(JSON.stringify(parts)).digest("hex");
const validId = (v: unknown): v is string => typeof v === "string" && v.length > 0 && v.length <= 512
  && [...v].length <= 256 && !/[\p{Cc}\p{Cs}]/u.test(v);
const headerId = (v: unknown): v is string => typeof v === "string" && /^[!-~]{1,256}$/.test(v);
const isObject = (v: unknown): v is Json => v !== null && typeof v === "object" && !Array.isArray(v);

export function readBridgeServer(): Config {
  // Installations are project- or user-scoped. Never select a bridge by CWD
  // or silently redirect a missing non-default profile to the default port.
  const path = fileURLToPath(new URL("../mcp.json", import.meta.url));
  const entry = JSON.parse(readFileSync(path, "utf8")).mcpServers?.["open-agent-bridge"];
  const endpoint = typeof entry?.url === "string" && /^http:\/\/(?:127\.0\.0\.1|localhost):([1-9]\d{0,4})\/mcp$/.exec(entry.url);
  const profile = entry?.headers?.["X-OAB-Profile"];
  const identity = entry?.headers?.["X-OAB-Identity"] ?? process.env.AGENT_BRIDGE_IDENTITY ?? "global";
  if (!endpoint || +endpoint[1] > 65535 || entry.enabled !== false || entry.type !== "http"
    || typeof profile !== "string" || !/^[a-z0-9_-]{1,32}$/.test(profile)
    || typeof identity !== "string" || !/^[a-zA-Z0-9_.:-]+$/.test(identity)) {
    throw new Error("Invalid OMP bridge installation. Run oab setup omp for the intended profile.");
  }
  return { port: Number(endpoint[1]), identity, profile };
}

// Same 1 MiB frame/message limit as the Hub. Both local URL spellings dial 127.0.0.1.
const maxWireBytes = 1 << 20;

type Wire = { send: (text: string) => void; close: () => void };
type Handlers = { open: () => void; message: (text: string) => void; close: (code?: number) => void };

function openSocket({ port, profile, identity }: Config, events: Handlers): Wire {
  const path = "/ws?profile=" + encodeURIComponent(profile) + "&identity=" + encodeURIComponent(identity);
  // Never let a process-wide proxy see a local registration or a token.
  const proxy = ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"].some(key => process.env[key] || process.env[key.toLowerCase()]);
  if (!globalThis.WebSocket || proxy) return directSocket(port, path, events);
  const ws = new globalThis.WebSocket("ws://127.0.0.1:" + port + path);
  ws.onopen = () => events.open();
  ws.onmessage = event => { if (typeof event.data === "string") events.message(event.data); };
  ws.onclose = event => events.close(event.code);
  ws.onerror = () => events.close();
  return ws;
}

// Older Node hosts do not necessarily ship a WebSocket constructor or the
// optional ws package. This narrow fallback speaks the same text protocol
// to a numeric loopback address, including masked client frames and Ping.
function directSocket(port: number, path: string, events: Handlers): Wire {
  const nonce = randomBytes(16).toString("base64");
  const accept = createHash("sha1").update(nonce + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
  const socket = connect(port, "127.0.0.1");
  let upgraded = false;
  let closed = false;
  let input = Buffer.alloc(0);
  let fragmented: Buffer[] = [];
  let length = 0;
  function close(code?: number) {
    if (closed) return;
    closed = true;
    socket.destroy();
    events.close(code);
  }
  function write(op: number, data: Buffer) {
    if (closed || data.length > maxWireBytes) return close();
    const len = data.length;
    const sizeCode = len < 126 ? len : len <= 65535 ? 126 : 127;
    const header = Buffer.alloc(sizeCode < 126 ? 6 : sizeCode === 126 ? 8 : 14);
    header[0] = 0x80 | op;
    header[1] = 0x80 | sizeCode;
    if (sizeCode === 126) header.writeUInt16BE(len, 2);
    if (sizeCode === 127) header.writeBigUInt64BE(BigInt(len), 2);
    const mask = randomBytes(4);
    mask.copy(header, header.length - 4);
    const payload = Buffer.from(data);
    for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
    socket.write(Buffer.concat([header, payload]));
  }
  socket.once("connect", () => socket.write([
    "GET " + path + " HTTP/1.1", `Host: 127.0.0.1:${port}`, "Connection: Upgrade", "Upgrade: websocket",
    "Sec-WebSocket-Version: 13", `Sec-WebSocket-Key: ${nonce}`, "", "",
  ].join("\r\n")));
  socket.once("error", () => close());
  socket.once("close", () => close());
  socket.on("data", chunk => {
    input = Buffer.concat([input, chunk]);
    if (!upgraded) {
      const i = input.indexOf("\r\n\r\n");
      if (i < 0) { if (input.length > 16_384) close(); return; }
      const head = input.toString("latin1", 0, i);
      if (!/^HTTP\/1\.1 101\b/.test(head) || !/^upgrade:\s*websocket\s*$/im.test(head)
        || /^sec-websocket-accept:\s*(\S+)/im.exec(head)?.[1] !== accept) return close();
      input = input.subarray(i + 4);
      upgraded = true;
      events.open();
    }
    while (!closed && input.length >= 2) {
      const op = input[0] & 15;
      const fin = !!(input[0] & 128);
      if ((input[0] & 0x70) || input[1] & 128) return close();
      const n = input[1];
      const h = n < 126 ? 2 : n === 126 ? 4 : 10;
      if (input.length < h) return;
      const len = h === 2 ? n : h === 4 ? input.readUInt16BE(2) : Number(input.readBigUInt64BE(2));
      if (len > maxWireBytes || (op >= 8 && (!fin || len > 125))) return close();
      if (input.length < h + len) return;
      const bytes = input.subarray(h, h + len);
      input = input.subarray(h + len);
      if (op === 8) return close(len >= 2 ? bytes.readUInt16BE() : undefined);
      if (op === 9) { write(10, bytes); continue; }
      if (op === 10) continue;
      if (op !== (fragmented.length ? 0 : 1) || (length += len) > maxWireBytes || fragmented.length >= 1024) return close();
      fragmented.push(bytes);
      if (fin) {
        const payload = Buffer.concat(fragmented);
        fragmented = [];
        length = 0;
        let text: string;
        try { text = new TextDecoder("utf-8", { fatal: true }).decode(payload); }
        catch { return close(); }
        events.message(text);
      }
    }
  });
  return { send: text => text.length > maxWireBytes ? close() : write(1, Buffer.from(text)), close: () => close() };
}

type Post = (reg: Registration, path: "/channel/ack" | "/mcp", body: Json, signal: AbortSignal,
  clientMessageId?: string) => Promise<{ status: number; result?: unknown }>;

function localHttp(port: number) {
  // A private direct agent rather than fetch's configurable global dispatcher.
  // No redirects, per-client proxy policy changes or credential-bearing URLs.
  const agent = new Agent({ keepAlive: true, maxSockets: 40, maxFreeSockets: 6 });
  const post: Post = (reg, path, body, signal, clientMessageId) => new Promise((resolve, reject) => {
    const payload = Buffer.from(JSON.stringify(body));
    const req = request({
      agent, hostname: "127.0.0.1", port, method: "POST", path, signal, headers: {
        "Content-Type": "application/json", "Content-Length": payload.length,
        "X-OAB-Agent-Id": reg.agentId, "X-OAB-Session-Token": reg.token,
        ...(clientMessageId ? { "X-OAB-Client-Message-Id": clientMessageId } : {}),
      },
    }, response => {
      let size = 0;
      const chunks: Buffer[] = [];
      response.on("error", reject);
      response.on("data", (chunk: Buffer) => {
        size += chunk.length;
        if (size > 16 * 1024 * 1024) response.destroy(new Error("Hub response too large"));
        else chunks.push(chunk);
      });
      response.on("end", () => {
        const status = response.statusCode ?? 0;
        if (status !== 200) return resolve({ status });
        try {
          const rpc = JSON.parse(Buffer.concat(chunks).toString("utf8"));
          if (path === "/channel/ack") {
            const unknown = rpc.state === "failed" && typeof rpc.detail === "string" && rpc.detail.startsWith("delivery_unknown:");
            if (rpc.conversationId !== body.conversationId || rpc.messageId !== body.messageId
              || rpc.actorId !== body.actorId || rpc.actorType !== body.actorType || rpc.attemptCount !== body.attempt
              || (unknown ? "unknown" : rpc.state) !== body.state) throw new Error("Unconfirmed acknowledgement");
            return resolve({ status });
          }
          if (rpc.jsonrpc !== "2.0" || rpc.id !== body.id || rpc.error || !("result" in rpc)) {
            throw new Error("Invalid MCP response");
          }
          resolve({ status, result: rpc.result });
        } catch (err) { reject(err); }
      });
    });
    req.once("error", reject);
    req.end(payload);
  });
  return { post, close: () => agent.destroy() };
}

type Delivery = {
  conversationId: string; messageId: string; attempt: number; deliveryToken: string;
  deliveryKey: string; targetSessionId: string; sessionEpoch: number; content: string;
};
type Ack = {
  conversationId: string; messageId: string; attempt: number; deliveryToken: string;
  actorId: string; actorType: "client"; nativeSessionId: string; sessionEpoch: number;
  state: "accepted" | "native_inserted" | "failed" | "unknown"; nativeEntryId?: string; detail?: string; phase?: "pre_native";
};
type Observation = { session: Session; anchor: string | null; content: string; readMisses: number };
type Intent = {
  key: string; signature: string; last: Ack; queue: Ack[]; watching?: Observation;
  invoking?: boolean; sending?: boolean; retry?: NodeJS.Timeout; failures: number;
};
function isDelivery(frame: Json, reg: Registration): frame is Json & Delivery {
  return validId(frame.conversationId) && validId(frame.messageId) && validId(frame.deliveryToken)
    && typeof frame.attempt === "number" && Number.isSafeInteger(frame.attempt) && frame.attempt > 0
    && frame.attempt <= 0xffff_ffff && frame.deliveryKey === `${frame.messageId}:${frame.attempt}`
    && typeof frame.content === "string" && frame.targetSessionId === reg.session.id
    && frame.sessionEpoch === reg.epoch && (frame.agentId === undefined || frame.agentId === reg.agentId)
    && (frame.actorId === undefined || frame.actorId === reg.agentId);
}

function details(scope: Config, ack: Ack, anchor: string | null): Details {
  return {
    oabDeliveryKey: `${ack.messageId}:${ack.attempt}`, oabAnchor: anchor,
    // Non-secret, immutable binding, never a session or delivery token.
    oabOrigin: digest(scope.profile, scope.identity, ack.actorId, ack.nativeSessionId, ack.conversationId,
      ack.messageId, ack.attempt, ack.sessionEpoch, anchor),
  };
}
const unreadableBranch = Symbol("OMP branch temporarily unreadable");
function snapshot(manager: Manager, sid: string) {
  if (manager.getSessionId() !== sid) throw new Error("Stale session");
  const leaf = manager.getLeafId();
  let rows: readonly Row[];
  try { rows = manager.getBranch(); } catch (err) {
    if ((leaf === null || validId(leaf)) && manager.getSessionId() === sid && manager.getLeafId() === leaf) throw unreadableBranch;
    throw err;
  }
  if ((leaf !== null && !validId(leaf)) || (rows.at(-1)?.id ?? null) !== leaf
    || manager.getSessionId() !== sid || manager.getLeafId() !== leaf) throw new Error("Unstable branch");
  return { rows, leaf, manager };
}

// Before injection, also inspect prior entries for this delivery key. After
// injection, require an unbroken path from the *original* leaf, a unique
// matching custom message and agreement with OMP's entry index.
function witness(scope: Config, view: ReturnType<typeof snapshot>, ack: Ack, content: string, original?: string | null) {
  const { rows, leaf, manager } = view;
  const key = `${ack.messageId}:${ack.attempt}`;
  let index = -1;
  for (let i = 0; i < rows.length; i++) {
    const meta = rows[i].details;
    if (!isObject(meta) || meta.oabDeliveryKey !== key) continue;
    if (index !== -1) throw new Error("Duplicate entry");
    index = i;
  }
  const row = rows[index];
  const anchor = original === undefined ? (row?.details as Details | undefined)?.oabAnchor : original;
  if (!row && original === undefined) return;
  if (anchor !== null && !validId(anchor)) throw new Error("Missing branch anchor");
  const start = anchor === null ? -1 : rows.findIndex(r => r.id === anchor);
  const indexedAnchor = anchor === null ? undefined : manager.getEntry(anchor);
  if (anchor !== null && (start < 0 || indexedAnchor?.id !== anchor || indexedAnchor.parentId !== rows[start].parentId
    || rows.findLastIndex(r => r.id === anchor) !== start)) {
    throw new Error("Moved branch anchor");
  }
  for (let i = start + 1; i < rows.length; i++) {
    if (rows[i].parentId !== (rows[i - 1]?.id ?? null)) throw new Error("Broken branch");
  }
  if (!row) return;
  const expected = details(scope, ack, anchor);
  const matches = (r?: Row) => !!r && r.id === row.id && r.parentId === row.parentId
    && r.type === "custom_message" && r.customType === "open-agent-bridge"
    && r.content === content && r.display === true && isObject(r.details)
    && r.details.oabDeliveryKey === key && r.details.oabAnchor === anchor && r.details.oabOrigin === expected.oabOrigin;
  if (index <= start || !validId(row.id) || rows.findIndex(r => r.id === row.id) !== index
    || rows.findLastIndex(r => r.id === row.id) !== index || !matches(row) || !matches(manager.getEntry(row.id))
    || manager.getLeafId() !== leaf || manager.getSessionId() !== ack.nativeSessionId) throw new Error("Contradictory branch");
  return row.id;
}

function receipts(pi: Extension, scope: Config, post: Post, active: () => Registration | undefined, reconnect: () => void) {
  // Queue only the original acknowledgements, never a second host invocation.
  const pending = new Map<string, Intent>();
  const settled = new Map<string, Intent>();
  // A forgotten receipt is not permission to reinject after an off-branch
  // handoff. Keep only a digest, not the message or the host session.
  const invoked = new Set<string>();
  let timer: NodeJS.Timeout | undefined;
  let cadence = 0;
  let stopped = false;

  function compact(item: Intent) {
    if (item.queue.length || item.watching) return;
    pending.delete(item.key);
    settled.set(item.key, item);
    if (settled.size > 512) settled.delete(settled.keys().next().value!);
  }
  async function flush(item: Intent) {
    if (item.sending || item.retry || stopped) return;
    const reg = active();
    if (!reg || reg.agentId !== item.last.actorId || reg.session.id !== item.last.nativeSessionId) return;
    item.sending = true;
    try {
      while (item.queue.length && active() === reg && !stopped) {
        const ack = item.queue[0];
        let status: number;
        try {
          // A registration update may race a previously submitted receipt.
          // Keep its original token for this one bounded request; retries
          // require a fresh, matching SID and actor.
          const signal = AbortSignal.timeout(4000);
          status = (await post(reg, "/channel/ack", ack, signal)).status;
        } catch { status = 0; }
        if (status === 200) {
          item.queue.shift();
          item.failures = 0;
          continue;
        }
        if (active() !== reg || stopped) break;
        if (status === 401 || status === 403) { reconnect(); break; }
        if (status >= 400 && status < 500 && status !== 429) {
          // Never rewrite a rejected proof to make an ACK succeed.
          console.error(`[open-agent-bridge] Hub rejected a delivery receipt (HTTP ${status}).`);
          item.queue.shift();
          continue;
        }
        const ms = status === 503 ? 1000 : Math.min(2000, 100 * 2 ** Math.min(5, item.failures++));
        item.retry = setTimeout(() => { item.retry = undefined; void flush(item); }, ms);
        item.retry.unref?.();
        break;
      }
    } finally {
      item.sending = false;
      compact(item);
      if (active() !== reg && item.queue.length) void flush(item);
    }
  }
  function enqueue(item: Intent, ack: Ack) {
    if (stopped) return;
    settled.delete(item.key);
    pending.set(item.key, item);
    item.last = ack;
    if (!item.queue.includes(ack)) item.queue.push(ack);
    void flush(item);
  }
  function finish(item: Intent, state: Ack["state"], detail?: string, entry?: string) {
    item.watching = undefined;
    enqueue(item, { ...item.last, state, ...(state === "failed" ? { phase: "pre_native" as const } : {}),
      ...(detail ? { detail } : {}), ...(entry ? { nativeEntryId: entry } : {}) });
  }
  function schedule(reset = false) {
    if (reset && cadence !== 1) {
      cadence = 0;
      clearTimeout(timer);
      timer = undefined;
    }
    if (stopped || timer || ![...pending.values()].some(i => i.watching)) return;
    timer = setTimeout(observe, [200, 500, 2000][Math.min(2, cadence++)]);
    timer.unref?.();
  }
  function observe() {
    clearTimeout(timer);
    timer = undefined;
    // Cache both success and failure for this pass: one busy manager read
    // must not be retried independently by every queued handoff.
    let sample: { session: Session; view?: ReturnType<typeof snapshot>; error?: unknown } | undefined;
    for (const item of pending.values()) {
      const watch = item.watching;
      if (!watch || item.invoking) continue;
      const { session, anchor, content } = watch;
      try {
        if (session.life.signal.aborted) throw new Error("Inactive session");
        if (sample?.session !== session) {
          sample = { session };
          try { sample.view = snapshot(session.manager, session.id); } catch (err) { sample.error = err; }
        }
        if (!sample.view) {
          // Retry only a failed read on an unchanged binding. Three consecutive
          // misses end observation as unknown, never as a pre-native failure.
          if (sample.error === unreadableBranch && ++watch.readMisses < 3) continue;
          throw sample.error;
        }
        watch.readMisses = 0;
        const id = witness(scope, sample.view, item.last, content, anchor);
        if (id && item.watching === watch) finish(item, "native_inserted", undefined, id);
      } catch {
        if (item.watching === watch) finish(item, "unknown", "OMP could not verify the original branch");
      }
    }
    schedule();
  }
  function receive(frame: Json, reg: Registration) {
    if (stopped || reg !== active() || !isDelivery(frame, reg)) return;
    const { session } = reg;
    const key = digest(session.id, frame.deliveryKey);
    const signature = digest(reg.agentId, frame.conversationId, frame.deliveryToken, frame.sessionEpoch, frame.content);
    const prior = pending.get(key) ?? settled.get(key);
    if (prior) {
      if (prior.signature === signature) enqueue(prior, prior.last);
      return;
    }
    // Backpressure is per actor: unresolved receipts for an inactive SID
    // must not permanently exhaust a new session's admission budget.
    const outstanding = [...pending.values()].filter(i => i.last.actorId === reg.agentId).length;
    if (outstanding >= 128) return reconnect();
    const ack: Ack = {
      conversationId: frame.conversationId, messageId: frame.messageId, attempt: frame.attempt,
      actorId: reg.agentId, actorType: "client", state: "accepted", nativeSessionId: session.id,
      deliveryToken: frame.deliveryToken, sessionEpoch: frame.sessionEpoch,
    };
    const item: Intent = { key, signature, last: ack, queue: [], failures: 0 };
    const manager = session.manager;
    let anchor: string | null;
    try {
      if (!manager.getBranch || !manager.getLeafId || !manager.getEntry || typeof pi.sendMessage !== "function") {
        return finish(item, invoked.has(key) ? "unknown" : "failed", "OMP branch API unavailable");
      }
      const view = snapshot(manager, session.id);
      anchor = view.leaf;
      const old = witness(scope, view, ack, frame.content);
      if (old) return finish(item, "native_inserted", undefined, old);
      if (invoked.has(key)) return finish(item, "unknown", "Prior OMP handoff without current branch proof");
      if (outstanding >= 64) return finish(item, "failed", "OMP follow-up queue is full");
      if (manager.getSessionId() !== session.id || manager.getLeafId() !== anchor || reg !== active()) return;
    } catch {
      return finish(item, "unknown", "OMP branch evidence is inconsistent");
    }
    // No await between sampling this binding, reserving the intent and
    // handing off. A re-entrant duplicate sees accepted, never a second send.
    invoked.add(key);
    item.watching = { session, anchor, content: frame.content, readMisses: 0 };
    enqueue(item, ack);
    const uncertain = () => {
      if (item.watching) finish(item, "unknown", "OMP follow-up invocation did not confirm insertion");
    };
    try {
      item.invoking = true;
      const queued = pi.sendMessage({
        customType: "open-agent-bridge", content: frame.content, display: true, details: details(scope, ack, anchor),
      }, { triggerTurn: true, deliverAs: "followUp" });
      void Promise.resolve(queued).catch(uncertain);
    } catch { uncertain(); } finally { item.invoking = false; }
    schedule(true);
  }

  return {
    receive, observe,
    resume() {
      stopped = false;
      for (const item of pending.values()) {
        clearTimeout(item.retry);
        item.retry = undefined;
        void flush(item);
      }
      schedule();
    },
    retire(session: Session) {
      session.life.abort();
      for (const item of pending.values()) {
        if (item.watching?.session === session) finish(item, "unknown", "OMP changed session or branch before insertion was witnessed");
      }
    },
    stop() {
      stopped = true;
      clearTimeout(timer);
      timer = undefined;
      for (const item of pending.values()) { clearTimeout(item.retry); item.retry = undefined; }
    },
  };
}

const toolError = (text: string) => ({ content: [{ type: "text", text }], isError: true });

export default function openAgentBridge(pi: Extension): void {
  const config = readBridgeServer();
  const http = localHttp(config.port);
  // This instance has one fixed (profile, identity). A SID keeps the first
  // absolute project seed through cwd changes, navigation and Hub replacement.
  // Never borrow another extension instance's same-SID binding.
  const projects = new Map<string, Project>();
  let session: Session | undefined;
  // Optional acceptance metric. Never include an identity, URL, token or message.
  // Measure the first real registration, not process launch or the hook timeout.
  let firstRegistration: number | undefined;
  let reportedRegistration = false;
  let registered: Registration | undefined;
  let socket: Wire | undefined;
  let opened = false;
  let replaced = false;
  let lastEpoch = 0;
  let retries = 0;
  let nextRequest = 0;
  let runningTools = 0;
  let ready: (() => void) | undefined;
  let connectTimer: NodeJS.Timeout | undefined;
  let listTimer: NodeJS.Timeout | undefined;
  const installed = new Set<string>();
  const ledger = receipts(pi, config, http.post, () => registered, () => disconnect());

  async function call(tool: string, id: string, args: Json, caller?: AbortSignal) {
    if (caller?.aborted) return toolError("Cancelled");
    const bound = session;
    if (!bound || replaced) return toolError("OMP has no active Hub binding.");
    if (runningTools >= 32) return toolError("OMP bridge tool queue is full.");
    runningTools++;
    let submitted = false;
    const writesMessage = ["send", "reply", "message_client_session"].includes(tool);
    try {
      const life = AbortSignal.any([bound.life.signal, ...(caller ? [caller] : []), AbortSignal.timeout(35_000)]);
      const wait = AbortSignal.any([life, AbortSignal.timeout(4000)]);
      while (!registered && !replaced && session === bound) await delay(40, undefined, { signal: wait });
      const reg = registered;
      if (wait.aborted || !reg || reg.session !== bound || session !== bound || bound.manager.getSessionId() !== bound.id) {
        return toolError("OMP is not registered for the current session.");
      }
      // Keep a caller's logical intent stable across an explicit retry, but
      // never replay a write automatically after a lost response.
      const clientId = writesMessage ? digest(config.profile, config.identity, bound.id, reg.agentId, id || randomUUID()) : undefined;
      const signal = AbortSignal.any([life, reg.life.signal]);
      signal.throwIfAborted();
      submitted = true;
      const { status, result } = await http.post(reg, "/mcp", {
        jsonrpc: "2.0", id: ++nextRequest, method: "tools/call", params: { name: tool, arguments: args },
      }, signal, clientId);
      signal.throwIfAborted();
      if (status === 503) return toolError(writesMessage
        ? "Hub restarting. Check message status before retrying." : "Hub restarting. Retry after it reconnects.");
      if (status === 401 || status === 403) {
        if (registered === reg) disconnect();
        return toolError("Hub session expired. Wait for reconnection.");
      }
      if (status !== 200 || !isObject(result) || session !== bound || bound.manager.getSessionId() !== bound.id) {
        throw new Error("Unconfirmed tool result");
      }
      return result;
    } catch {
      if (submitted && writesMessage) return toolError("Delivery unconfirmed. Check message status before retrying.");
      return toolError(caller?.aborted ? "Cancelled" : "OMP could not confirm the Hub response.");
    } finally {
      runningTools--;
    }
  }

  async function loadTools(reg: Registration) {
    try {
      const { status, result } = await http.post(reg, "/mcp", {
        jsonrpc: "2.0", id: ++nextRequest, method: "tools/list", params: {},
      }, AbortSignal.any([reg.life.signal, AbortSignal.timeout(4000)]));
      if (registered !== reg) return;
      if (status === 401 || status === 403) return disconnect();
      if (status !== 200 || !isObject(result) || !Array.isArray(result.tools)) throw new Error("No tool catalog");
      const existing = new Set(pi.getAllTools().map(t => t.name));
      for (const tool of result.tools as Tool[]) {
        if (!tool || typeof tool.name !== "string" || !isObject(tool.inputSchema)) continue;
        const name = "mcp__open_agent_bridge_" + tool.name.replace(/[^a-zA-Z0-9_]/g, "_");
        if (installed.has(name) || existing.has(name)) continue;
        pi.registerTool({
          name, label: tool.name, description: tool.description, parameters: pi.typebox.Type.Unsafe(tool.inputSchema),
          mcpServerName: "open-agent-bridge", mcpToolName: tool.name,
          execute: (id, params, signal) => call(tool.name, id, params, signal),
        });
        installed.add(name);
      }
      ready?.();
    } catch {
      if (registered !== reg) return;
      listTimer = setTimeout(() => { if (registered === reg) void loadTools(reg); }, 1000);
      listTimer.unref?.();
    }
  }

  function unbind() {
    clearTimeout(listTimer);
    registered?.life.abort();
    registered = undefined;
  }
  function disconnect(code?: number) {
    clearTimeout(connectTimer);
    unbind();
    const prior = socket;
    socket = undefined;
    opened = false;
    try { prior?.close(); } catch { /* already closed */ }
    // A newer client took ownership. Repeatedly claiming it back would cause
    // an endless takeover loop. Normal Hub restarts use other close codes.
    if (code === 4001) replaced = true;
    if (!session || replaced) return;
    const ms = Math.min(1500, 100 * 2 ** Math.min(retries++, 4));
    connectTimer = setTimeout(start, ms);
    connectTimer.unref?.();
  }
  function timeout() {
    clearTimeout(connectTimer);
    connectTimer = setTimeout(() => disconnect(), 4000);
    connectTimer.unref?.();
  }
  function announce(type: "hello" | "session.update") {
    if (!session || !socket || !opened) return;
    unbind();
    lastEpoch = Math.max(lastEpoch + 1, Date.now() * 1000);
    timeout();
    try {
      socket.send(JSON.stringify({
        type, protocolVersion: 4, client: "omp", identity: config.identity, profile: config.profile,
        sessionId: session.id, sessionEpoch: lastEpoch, projectKey: session.project.key, agentId: session.project.agentId,
        cwd: session.cwd, name: session.name, pid: process.pid,
        capabilities: ["native_inserted", "channel.ack"],
      }));
    } catch { disconnect(); }
  }
  function message(raw: string) {
    if (!session || raw.length > maxWireBytes) return;
    let frame: unknown;
    try { frame = JSON.parse(raw); } catch { return; }
    if (!isObject(frame)) return;
    if (frame.type === "hello_ok") {
      if (registered || frame.sessionId !== session.id || frame.sessionEpoch !== lastEpoch
        || !headerId(frame.agentId) || !headerId(frame.sessionToken) || !validId(frame.instanceId)
        || (session.project.agentId !== undefined && frame.agentId !== session.project.agentId)
        || (frame.profile !== undefined && frame.profile !== config.profile)
        || (frame.identity !== undefined && frame.identity !== config.identity)) return;
      clearTimeout(connectTimer);
      retries = 0;
      session.project.agentId ??= frame.agentId;
      registered = { session, epoch: lastEpoch, agentId: frame.agentId, token: frame.sessionToken, life: new AbortController() };
      if (firstRegistration !== undefined && !reportedRegistration) {
        const elapsed = Math.floor(performance.now() - firstRegistration);
        reportedRegistration = true;
        process.stderr.write("OAB_V4_OMP_REGISTER_MS=" + elapsed + "\n");
      }
      ledger.resume();
      void loadTools(registered);
    } else if (frame.type === "channel.message" && registered) {
      ledger.receive(frame, registered);
    }
  }
  function start() {
    if (!session || socket || replaced) return;
    timeout();
    try {
      const next = openSocket(config, {
        open: () => { if (next === socket) { opened = true; announce("hello"); } },
        message: raw => { if (next === socket) message(raw); },
        close: code => { if (next === socket) disconnect(code); },
      });
      socket = next;
    } catch { disconnect(); }
  }
  function stop() {
    const prior = session;
    session = undefined;
    if (prior) ledger.retire(prior);
    ledger.stop();
    disconnect();
    http.close();
    ready?.();
  }

  // Only completed host transitions replace a branch. OMP can cancel a
  // before_* event with Esc without ever emitting a matching after event.
  function bind(ctx: Context, navigated: boolean) {
    if (ctx?.agent?.kind === "sub") return;
    const manager = ctx?.sessionManager;
    try {
      const id = manager?.getSessionId?.();
      if (!manager || !validId(id)) return stop();
      const cwd = manager.getCwd?.() ?? ctx.cwd ?? process.cwd();
      const name = manager.getSessionName?.();
      const previous = session;
      if (previous && previous.id === id && !navigated) {
        const changed = previous.cwd !== cwd || previous.name !== name;
        Object.assign(previous, { manager, cwd, name });
        ledger.observe();
        if (changed && opened) announce("session.update");
        else if (!socket && !replaced) start();
        return;
      }
      if (previous) ledger.retire(previous);
      if (previous?.id !== id) replaced = false;
      const project = projects.get(id) ?? { key: resolve(cwd) };
      projects.set(id, project);
      session = { id, project, cwd, name, manager, life: new AbortController() };
      if (opened) announce("session.update");
      else if (!socket) start();
    } catch { stop(); }
  }

  pi.on("session_start", (_event, ctx) => {
    if (ctx?.agent?.kind === "sub") return;
    if (process.env.OAB_TRACE_STARTUP === "1" && !reportedRegistration) firstRegistration ??= performance.now();
    bind(ctx, false);
    // Fast local Hubs can register tools before the first turn. Never hold
    // the startup hook waiting for an offline Hub; normal backoff continues.
    if (!session || replaced || installed.size) return;
    ready?.();
    return new Promise<void>(resolve => {
      const done = () => { clearTimeout(timer); if (ready === done) ready = undefined; resolve(); };
      const timer = setTimeout(done, 75);
      ready = done;
    });
  });
  for (const event of ["session_switch", "session_branch", "session_tree", "session_clear"] as const) {
    pi.on(event, (_event, ctx) => bind(ctx, true));
  }
  pi.on("session_shutdown", (_event, ctx) => {
    if (ctx?.agent?.kind === "sub") return;
    try {
      const id = ctx?.sessionManager?.getSessionId?.();
      if (id && session && id !== session.id) return;
    } catch { /* manager can disappear on teardown */ }
    stop();
  });
}
