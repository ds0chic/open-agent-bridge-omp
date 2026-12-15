/**
 * open-agent-bridge V2 thin extension for OMP (oh-my-pi coding agent).
 *
 * Single-file host shim:
 * 1. Publishes exact `sessionId` to `%LOCALAPPDATA%\open-agent-bridge\run\omp-session-<pid>.json`
 * 2. Listens on `\\.\pipe\open-agent-bridge-inbox-<pid>` (or UDS on POSIX) for:
 *    - `user` frames -> starts a followUp turn in the live session and replies `ack`/`rejected`
 *    - `ping` frames -> replies `pong` with `{ sessionId, projectPath, name }`
 *    - `rebind` frames -> rewrites sidecar & restarts the `oab mcp start` child if dead/missing
 * 3. Starts the MCP entry installed alongside this extension and exposes its tools.
 */

import { chmodSync, createWriteStream, mkdirSync, readFileSync, rmSync } from "node:fs";
import { mkdir, open, readFile, rename, rm } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { createServer } from "node:net";
import { execFile, spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { homedir, tmpdir } from "node:os";
import { basename, dirname, isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";

interface OmpSessionContext {
  mode?: string;
  agent?: { kind?: "main" | "sub" };
  cwd?: string;
  sessionManager?: {
    getSessionFile?: () => string | undefined;
    getSessionId?: () => string | undefined;
    getSessionName?: () => string | undefined;
    getCwd?: () => string;
  };
}

interface OmpExtensionApi {
  on(
    event: "session_start" | "session_switch" | "session_branch" | "session_tree" | "session_shutdown",
    handler: (event: unknown, ctx: OmpSessionContext) => unknown,
  ): unknown;
  sendMessage(
    message: { customType: string; content: string; display: boolean },
    options?: { triggerTurn?: boolean; deliverAs?: "steer" | "followUp" | "nextTurn" },
  ): void;
  registerTool(tool: {
    name: string;
    label: string;
    description?: string;
    parameters: unknown;
    mcpServerName: string;
    mcpToolName: string;
    execute: (_id: string, params: Record<string, unknown>, signal?: AbortSignal) => Promise<unknown>;
  }): unknown;
  getAllTools(): Array<{ name: string }>;
  typebox: { Type: { Unsafe(schema: Record<string, unknown>): unknown } };
}

type McpTool = { name: string; description?: string; inputSchema: Record<string, unknown> };

export class McpProcessClient {
  private child: ChildProcessWithoutNullStreams | null = null;
  private closed = false;
  private buffer = "";
  private nextId = 0;
  private readonly pending = new Map<number, { resolve(value: unknown): void; reject(error: Error): void }>();
  public alive = false;

  private readonly command: string;
  private readonly args: string[];
  private readonly env: NodeJS.ProcessEnv;
  private readonly cwd: string;
  private readonly logPath: string | null;

  constructor(
    command: string,
    args: string[],
    env: NodeJS.ProcessEnv = process.env,
    cwd = process.cwd(),
    logPath: string | null = join(homedir(), ".omp", "agent", "logs", "open-agent-bridge.log"),
  ) {
    this.command = command;
    this.args = args;
    this.env = env;
    this.cwd = cwd;
    this.logPath = logPath;
  }

  async start(signal?: AbortSignal): Promise<McpTool[]> {
    const timeout = AbortSignal.timeout(10_000);
    const startup = signal ? AbortSignal.any([signal, timeout]) : timeout;
    startup.throwIfAborted();
    this.child = spawn(this.command, this.args, { cwd: this.cwd, env: this.env, stdio: "pipe", windowsHide: true });
    this.alive = true;
    this.child.stdout.setEncoding("utf8");
    this.child.stdout.on("data", (chunk: string) => this.onData(chunk));
    this.child.stdin.on("error", (error) => this.failPending(error));
    this.child.once("close", () => { this.closed = true; });
    this.child.on("error", (error) => {
      this.alive = false;
      this.failPending(error);
    });
    this.child.on("exit", (code, signal) => {
      this.alive = false;
      this.failPending(new Error(`MCP server exited (${code ?? signal ?? "unknown"})`));
    });
    this.drainStderr(this.child);
    const onAbort = () => this.failPending(new Error("OMP MCP startup cancelled or timed out"));
    startup.addEventListener("abort", onAbort, { once: true });
    try {
      await this.request("initialize", {
        protocolVersion: "2025-06-18",
        capabilities: {},
        clientInfo: { name: "omp-coding-agent", version: "2.0.0" },
      });
      startup.throwIfAborted();
      this.notify("notifications/initialized");
      const result = (await this.request("tools/list", {})) as { tools?: McpTool[] };
      startup.throwIfAborted();
      return result.tools ?? [];
    } finally {
      startup.removeEventListener("abort", onAbort);
    }
  }

  private drainStderr(child: ChildProcessWithoutNullStreams): void {
    if (this.logPath) {
      try {
        mkdirSync(dirname(this.logPath), { recursive: true });
        const log = createWriteStream(this.logPath, { flags: "a" });
        log.on("error", () => child.stderr.resume());
        child.stderr.pipe(log);
        return;
      } catch {
        // discard rather than print over TUI
      }
    }
    child.stderr.resume();
  }

  callTool(name: string, args: Record<string, unknown>): Promise<unknown> {
    return this.request("tools/call", { name, arguments: args });
  }

  async close(): Promise<void> {
    const child = this.child;
    this.child = null;
    this.alive = false;
    if (!child) return;
    this.failPending(new Error("MCP server closed"));
    child.stdin.destroy();
    child.stdout.destroy();
    child.stderr.destroy();
    if (this.closed || child.exitCode !== null || child.signalCode !== null) return;
    const { promise, resolve } = Promise.withResolvers<void>();
    const finished = () => {
      child.off("exit", finished);
      child.off("close", finished);
      resolve();
    };
    // A failed spawn emits close without exit; an exited child need not wait
    // for a descendant to close the inherited stdio handles.
    child.once("exit", finished);
    child.once("close", finished);
    child.kill();
    await promise;
  }

  private request(method: string, params: unknown): Promise<unknown> {
    const child = this.child;
    if (!child?.stdin.writable) return Promise.reject(new Error("MCP server is not running"));
    if (this.pending.size >= 32) return Promise.reject(new Error("MCP request queue is full"));
    const id = ++this.nextId;
    const { promise, resolve, reject } = Promise.withResolvers<unknown>();
    this.pending.set(id, { resolve, reject });
    child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`, (error) => {
      if (!error) return;
      this.pending.delete(id);
      reject(error);
    });
    return promise;
  }

  private notify(method: string): void {
    this.child?.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", method })}\n`);
  }

  private onData(chunk: string): void {
    this.buffer += chunk;
    for (;;) {
      const newline = this.buffer.indexOf("\n");
      if (Buffer.byteLength(newline === -1 ? this.buffer : this.buffer.slice(0, newline)) > 1_048_576) {
        this.buffer = "";
        this.failPending(new Error("MCP response line too long"));
        this.child?.kill();
        return;
      }
      if (newline === -1) return;
      const line = this.buffer.slice(0, newline);
      this.buffer = this.buffer.slice(newline + 1);
      let message: { id?: number; result?: unknown; error?: { message?: string } };
      try {
        message = JSON.parse(line) as typeof message;
      } catch {
        continue;
      }
      if (typeof message.id !== "number") continue;
      const pending = this.pending.get(message.id);
      if (!pending) continue;
      this.pending.delete(message.id);
      if (message.error) pending.reject(new Error(message.error.message ?? "MCP request failed"));
      else pending.resolve(message.result);
    }
  }

  private failPending(error: Error): void {
    for (const pending of this.pending.values()) pending.reject(error);
    this.pending.clear();
  }
}

const WIN_PIPE_PREFIX = "\\\\.\\pipe\\";
const OWNER = randomUUID();
// Leave time for the bounded MCP handshake within OMP 19.x's 30s startup hook.
const WINDOWS_FALLBACK_GENERATION_TIMEOUT_MS = 15_000;

function hostInboxSocketPath(hostPid: number): string {
  if (process.platform === "win32") return `${WIN_PIPE_PREFIX}open-agent-bridge-inbox-${hostPid}`;
  return join(process.env.XDG_RUNTIME_DIR || tmpdir(), "open-agent-bridge", `inbox-${hostPid}.sock`);
}

export function sessionBindingPath(hostPid: number): string {
  const dir = process.env.XDG_RUNTIME_DIR
    ? join(process.env.XDG_RUNTIME_DIR, "open-agent-bridge")
    : process.platform === "win32"
      ? join(process.env.LOCALAPPDATA as string, "open-agent-bridge", "run")
      : join(tmpdir(), "open-agent-bridge");
  return join(dir, `omp-session-${hostPid}.json`);
}

let currentSessionId: string | null = null;
let currentSessionName: string | undefined;

export function runForGeneration(
  command: string, args: string[], signal: AbortSignal, timeout: number,
  options: { cwd?: string; env?: NodeJS.ProcessEnv } = {},
): Promise<string> {
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise((resolve, reject) => {
    execFile(command, args, {
      encoding: "utf8", windowsHide: true, maxBuffer: 4096, timeout, signal, ...options,
    }, (error, stdout) => error ? reject(error) : resolve(stdout.trim()));
  });
}

export function windowsGenerationFailure(error: unknown, signal: AbortSignal): Error {
  if (signal.aborted) return new DOMException("Windows OMP process generation lookup cancelled", "AbortError");
  const state = error as { killed?: unknown; code?: unknown; signal?: unknown } | null | undefined;
  if (state?.killed === true || state?.code === "ETIMEDOUT") {
    return new Error("Windows OMP process generation lookup exceeded its timeout");
  }
  if (typeof state?.code === "number" && Number.isInteger(state.code)) {
    return new Error("Windows OMP process generation lookup exited (" + state.code + ")");
  }
  if (state?.code === "ENOENT" || state?.code === "EACCES" || state?.code === "EPERM") {
    return new Error("Windows OMP process generation lookup could not start (" + state.code + ")");
  }
  if (typeof state?.signal === "string") return new Error("Windows OMP process generation lookup was terminated");
  return new Error("Windows OMP process generation lookup failed");
}

function windowsGeneration(value: unknown): string | undefined {
  if (typeof value !== "string" || !/^[1-9][0-9]{0,19}$/.test(value)) return undefined;
  return BigInt(value) <= 0xffff_ffff_ffff_ffffn ? value : undefined;
}

export function parseWindowsParentOwner(output: string, selfPid: number): string | undefined {
  try {
    const value = JSON.parse(output) as { pid?: unknown; procStart?: unknown } | null;
    return value?.pid === selfPid ? windowsGeneration(value.procStart) : undefined;
  } catch {
    return undefined;
  }
}

export function windowsGenerationCommand(): string {
  // Bypass PowerShell cmdlet discovery; read the same OS FILETIME for ourselves.
  return "$ErrorActionPreference='Stop'; $owner=[System.Diagnostics.Process]::GetProcessById(" + process.pid
    + "); try { [Console]::Out.WriteLine($owner.StartTime.ToUniversalTime().ToFileTimeUtc().ToString("
    + "[System.Globalization.CultureInfo]::InvariantCulture)) } finally { $owner.Dispose() }";
}

// Capture once per host process. FILETIME / procfs startticks match oab-sys.
async function hostGeneration(entry: BridgeEntry | undefined, signal: AbortSignal): Promise<string> {
  if (process.platform === "win32") {
    // Do not run extra argv against arbitrary custom commands, launch scripts or PATH entries.
    if (
      entry && entry.env?.OAB_OMP_PARENT_OWNER === entry.command
      && /^[A-Za-z]:[\\/]/.test(entry.command)
      && /^(?:oab|open-agent-bridge)\.exe$/i.test(basename(entry.command))
      && entry.args[0] === "mcp" && entry.args[1] === "start"
    ) {
      try {
        const proof = await runForGeneration(entry.command, ["omp", "parent-owner"], signal, 1_500, {
          cwd: dirname(entry.command),
        });
        const token = parseWindowsParentOwner(proof, process.pid);
        if (token !== undefined) return token;
      } catch {
        // Older companion, unavailable or failed native lookup; use the same OS value below.
      }
    }
    signal.throwIfAborted();
    const systemRoot = process.env.SystemRoot;
    if (!systemRoot || !isAbsolute(systemRoot)) throw new Error("Windows system directory unavailable");
    const ps = join(systemRoot, "System32", "WindowsPowerShell", "v1.0", "powershell.exe");
    const token = windowsGeneration(await runForGeneration(ps, [
      "-NoProfile", "-NonInteractive", "-Command", windowsGenerationCommand(),
    ], signal, WINDOWS_FALLBACK_GENERATION_TIMEOUT_MS).catch(error => { throw windowsGenerationFailure(error, signal); }));
    if (token === undefined) throw new Error("could not verify the OMP process generation");
    return token;
  }
  if (process.platform === "linux") {
    const stat = await readFile("/proc/self/stat", { encoding: "utf8", signal });
    const close = stat.lastIndexOf(")");
    const start = close === -1 ? undefined : stat.slice(close + 1).trim().split(/\s+/)[19];
    if (!start || !/^[0-9]+$/.test(start)) throw new Error("OMP procfs start time unavailable");
    return start;
  }
  const start = await runForGeneration("/bin/ps", ["-o", "lstart=", "-p", String(process.pid)], signal, 5_000, {
    env: { ...process.env, LC_ALL: "C" },
  });
  if (!start) throw new Error("OMP process start time unavailable");
  return start;
}

async function publishSessionBinding(
  sessionId: string, name: string | undefined, projectPath: string, procStart: string,
  signal: AbortSignal, isCurrent: () => boolean,
): Promise<boolean> {
  const path = sessionBindingPath(process.pid);
  const temporary = path + "." + OWNER + "." + randomUUID() + ".tmp";
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  if (!isCurrent()) return false;
  const file = await open(temporary, "wx", 0o600);
  let staged = true;
  try {
    try {
      await file.writeFile(JSON.stringify({
        version: 1,
        client: "omp",
        sessionId,
        ...(name ? { name } : {}),
        projectPath,
        updatedAt: Date.now(),
        owner: OWNER,
        pid: process.pid,
        pidDomain: process.platform + ":" + (process.env.COMPUTERNAME || process.env.HOSTNAME || "localhost").toLowerCase(),
        procStart,
      }, null, 2) + "\n");
    } finally {
      await file.close();
    }
    for (let attempt = 1; isCurrent(); attempt++) {
      try {
        await rename(temporary, path);
        staged = false;
        return isCurrent();
      } catch (err) {
        const code = (err as NodeJS.ErrnoException).code;
        if (attempt >= 50 || (code !== "EPERM" && code !== "EBUSY" && code !== "EACCES")) throw err;
        await delay(2, undefined, { signal });
      }
    }
    return false;
  } finally {
    // This name belongs to us only after the exclusive open succeeded.
    if (staged) await rm(temporary, { force: true }).catch(() => {});
  }
}

async function removeSessionBinding(): Promise<void> {
  const path = sessionBindingPath(process.pid);
  let record: { owner?: unknown } | null;
  try {
    record = JSON.parse(await readFile(path, "utf8")) as typeof record;
  } catch {
    return; // Missing or unowned: do not remove it.
  }
  if (record?.owner === OWNER) await rm(path, { force: true });
}

type CurrentBinding = { sessionId: string; name?: string; projectPath: string };

function bindHostInbox(
  hostPid: number,
  readyRevision: () => number | undefined,
  onMessage: (content: string) => void,
  onRebind: () => Promise<CurrentBinding>,
): Promise<() => void> {
  const path = hostInboxSocketPath(hostPid);
  const isPipe = path.startsWith(WIN_PIPE_PREFIX);
  if (!isPipe) {
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
    rmSync(path, { force: true });
  }
  const settled = new Map<string, string | undefined>();
  const inflight = new Map<string, Promise<string | undefined>>();
  const binding = () => {
    const revision = readyRevision();
    const sessionId = currentSessionId;
    return revision !== undefined && sessionId ? { revision, sessionId } : undefined;
  };
  const isReady = () => binding() !== undefined;
  const server = createServer((conn) => {
    let buf = "";
    conn.setEncoding("utf8");
    conn.on("error", () => {});
    const reply = (frame: Record<string, unknown>) => {
      if (conn.destroyed || !conn.writable) return;
      if (conn.writableLength >= 1_048_576) { conn.destroy(); return; }
      conn.write(`${JSON.stringify(frame)}\n`);
    };
    const deliver = (key: string | undefined, content: string, original: NonNullable<ReturnType<typeof binding>>): Promise<string | undefined> => {
      if (key) {
        const pending = inflight.get(key);
        if (pending) return pending;
      }
      const attempt = (async () => {
        // Keep the result associated with the published binding we admitted.
        // If that revision changes while the host callback runs, neither an
        // ACK for the new session nor a replay of the old work is safe.
        const bindingChanged = () => {
          const active = binding();
          return !active || active.sessionId !== original.sessionId || active.revision !== original.revision;
        };
        let reason: string | undefined;
        try {
          await onMessage(content);
        } catch (err) {
          reason = err instanceof Error ? err.message : String(err);
        }
        const unknown = bindingChanged();
        if (unknown) reason = "delivery unknown: OMP session binding changed during handoff";
        if (key && (reason === undefined || unknown)) {
          settled.set(key, reason);
          if (settled.size > 500) {
            const oldest = settled.keys().next().value;
            if (oldest !== undefined) settled.delete(oldest);
          }
        }
        return reason;
      })();
      if (key) {
        inflight.set(key, attempt);
        void attempt.finally(() => inflight.delete(key));
      }
      return attempt;
    };
    let pendingFrames = 0;
    const handleFrame = (line: string) => {
      let frame: { type?: string; id?: string; sessionId?: string; message?: { content?: unknown } };
      try {
        frame = JSON.parse(line) as typeof frame;
      } catch {
        return;
      }
      // Recovery may repair an unpublished revision. It cannot deliver a turn
      // or claim a live route until the latest binding has actually published.
      if (frame.type === "rebind") {
        void onRebind().then(
          (info) => {
            if (isReady() && info.sessionId === currentSessionId) {
              reply({ type: "rebound", ok: true, ...info });
            } else {
              reply({ type: "rejected", reason: "OMP binding is not current" });
            }
          },
          (err) => reply({ type: "rejected", reason: String(err) }),
        );
        return;
      }
      if (!isReady()) {
        reply({ type: "rejected", ...(frame.id ? { id: frame.id } : {}), reason: "OMP binding is not current" });
        return;
      }
      if (frame.type === "ping") {
        reply({
          type: "pong",
          sessionId: currentSessionId,
          ...(currentSessionName ? { name: currentSessionName } : {}),
        });
        return;
      }
      if (frame.type !== "user" || typeof frame.message?.content !== "string") return;
      const id = frame.id;
      const original = binding();
      if (!original || (frame.sessionId !== undefined && frame.sessionId !== original.sessionId)) {
        reply({
          type: "rejected",
          ...(id ? { id } : {}),
          reason: `frame targets session ${frame.sessionId}; live session is ${original?.sessionId ?? "unbound"}`,
        });
        return;
      }
      const key = id ? JSON.stringify([original.sessionId, id]) : undefined;
      const finish = (reason: string | undefined) => reply(reason === undefined
        ? { type: "ack", ...(id ? { id } : {}), ok: true, sessionId: original.sessionId }
        : { type: "rejected", ...(id ? { id } : {}), reason, sessionId: original.sessionId });
      if (key && settled.has(key)) {
        finish(settled.get(key));
        return;
      }
      if (pendingFrames >= 16) { reply({ type: "rejected", id, reason: "inbox is busy" }); return; }
      pendingFrames++;
      void deliver(key, frame.message.content, original).then((reason) => {
        pendingFrames--;
        finish(reason);
      });
    };
    const processFrames = (flush: boolean) => {
      const parts = buf.split("\n");
      buf = flush ? "" : (parts.pop() ?? "");
      if (Buffer.byteLength(buf) > 1_048_576) { conn.destroy(); return; }
      for (const line of parts) {
        if (Buffer.byteLength(line) > 1_048_576) { conn.destroy(); return; }
        if (!line.trim()) continue;
        handleFrame(line);
      }
    };
    conn.on("data", (chunk) => {
      buf += chunk;
      processFrames(false);
    });
    conn.on("end", () => processFrames(true));
  });
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(path, () => {
      if (!isPipe) chmodSync(path, 0o600);
      resolve(() => {
        server.close();
        if (!isPipe) rmSync(path, { force: true });
      });
    });
  });
}

async function listenHostInbox(
  hostPid: number,
  signal: AbortSignal,
  readyRevision: () => number | undefined,
  onMessage: (content: string) => void,
  onRebind: () => Promise<CurrentBinding>,
): Promise<() => void> {
  for (let attempt = 0; ; attempt++) {
    signal.throwIfAborted();
    try {
      return await bindHostInbox(hostPid, readyRevision, onMessage, onRebind);
    } catch (err) {
      if (attempt >= 4 || (err as NodeJS.ErrnoException).code !== "EADDRINUSE") throw err;
      await delay(100, undefined, { signal });
    }
  }
}

type BridgeEntry = { command: string; args: string[]; env?: Record<string, string>; cwd: string };

export function readBridgeServer(): BridgeEntry {
  // Both global and project setup install extensions/ and mcp.json under the same root.
  const path = fileURLToPath(new URL("../mcp.json", import.meta.url));
  const config = JSON.parse(readFileSync(path, "utf8")) as {
    mcpServers?: Record<string, { command?: unknown; args?: unknown; env?: Record<string, string>; cwd?: string }>;
  };
  const entry = config.mcpServers?.["open-agent-bridge"];
  if (typeof entry?.command !== "string" || !Array.isArray(entry.args) || !entry.args.every((arg) => typeof arg === "string")) {
    throw new Error(`Invalid open-agent-bridge MCP entry in ${path}`);
  }
  return { command: entry.command, args: entry.args, env: entry.env, cwd: resolve(dirname(path), entry.cwd ?? ".") };
}

export default function openAgentBridge(pi: OmpExtensionApi): void {
  let close: (() => void) | null = null;
  let projectPath: string | undefined;
  let mcpClient: McpProcessClient | null = null;
  let lifecycle: AbortController | null = null;
  let connecting: AbortController | null = null;
  let procStart: string | undefined;
  let revision = 0;
  let published = -1;
  let pending = Promise.resolve();

  // Serialize mutations across session events, pipe rebinds, tool calls, and
  // teardown. A superseded request cannot advertise a new listener/child.
  function enqueue<T>(task: () => Promise<T>): Promise<T> {
    const result = pending.then(task);
    pending = result.then(() => {}, () => {});
    return result;
  }

  function reconcile(signal: AbortSignal, wanted: number, refresh = false): Promise<boolean> {
    return enqueue(async () => {
      const isCurrent = () => !signal.aborted && wanted === revision;
      const path = projectPath;
      const sessionId = currentSessionId;
      if (!isCurrent() || !path || !sessionId) return false;
      if (!refresh && published === wanted && close && mcpClient?.alive) return true;

      let entry: BridgeEntry | undefined;
      let configError: unknown;
      if (!procStart || !mcpClient?.alive) {
        try {
          entry = readBridgeServer();
        } catch (error) {
          configError = error;
        }
      }
      try {
        if (refresh || published !== wanted) {
          published = -1;
          procStart ??= await hostGeneration(entry, signal);
          if (!isCurrent()) return false;
          const didPublish = await publishSessionBinding(
            sessionId, currentSessionName, path, procStart, signal, isCurrent,
          );
          if (!didPublish) return false;
          published = wanted;
        }
        if (!close) {
          const bound = await listenHostInbox(
            process.pid,
            signal,
            () => !signal.aborted && published === revision ? revision : undefined,
            (content) => pi.sendMessage(
              { customType: "open-agent-bridge", content, display: true },
              { triggerTurn: true, deliverAs: "followUp" },
            ),
            async () => {
              const wanted = revision;
              const ready = await reconcile(signal, wanted, true);
              if (!ready || signal.aborted || published !== wanted || wanted !== revision || !currentSessionId || !projectPath) {
                throw new Error("OMP binding is not current");
              }
              return { sessionId: currentSessionId, name: currentSessionName, projectPath };
            },
          );
          if (!isCurrent()) {
            bound();
            return false;
          }
          close = bound;
        }
        // MCP initialize starts registration. Keep it behind the real sidecar
        // and live inbox; tools/list is not proof of backend registration.
        if (!isCurrent()) return false;
        if (mcpClient?.alive) return true;
        if (mcpClient) {
          await mcpClient.close();
          mcpClient = null;
        }
        if (!isCurrent()) return false;
        if (configError) throw configError;
        entry ??= readBridgeServer();
        const client = new McpProcessClient(
          entry.command,
          entry.args,
          { ...process.env, ...entry.env, AGENT_BRIDGE_PROJECT: path },
          entry.cwd,
        );
        const attempt = new AbortController();
        connecting = attempt;
        try {
          const tools = await client.start(AbortSignal.any([signal, attempt.signal]));
          if (!isCurrent()) {
            await client.close();
            return false;
          }
          mcpClient = client;
          for (const tool of tools) {
            const name = "mcp__open_agent_bridge_" + tool.name.replace(/[^a-zA-Z0-9_]/g, "_");
            if (pi.getAllTools().some((existing) => existing.name === name)) continue;
            pi.registerTool({
              name,
              label: tool.name,
              description: tool.description,
              parameters: pi.typebox.Type.Unsafe(tool.inputSchema),
              mcpServerName: "open-agent-bridge",
              mcpToolName: tool.name,
              execute: async (_id, params, callerSignal) => {
                const current = lifecycle;
                if (callerSignal?.aborted) return { content: [{ type: "text", text: "Cancelled" }], isError: true };
                if (current && (!mcpClient?.alive || published !== revision)) {
                  await reconcile(current.signal, revision);
                }
                if (callerSignal?.aborted) return { content: [{ type: "text", text: "Cancelled" }], isError: true };
                if (!current || current.signal.aborted || !mcpClient?.alive || published !== revision) {
                  throw new Error("OMP MCP bridge is not bound to the current session");
                }
                return await mcpClient.callTool(tool.name, params);
              },
            });
          }
          return true;
        } catch (error) {
          mcpClient = null;
          await client.close();
          throw error;
        } finally {
          connecting = null;
        }
      } catch (error) {
        if (!isCurrent()) return false;
        throw error;
      }
    });
  }

  async function updateBinding(ctx: OmpSessionContext, sessionId: string): Promise<void> {
    const active = lifecycle;
    if (!active) return;
    const sameSession = sessionId === currentSessionId;
    const name = ctx.sessionManager?.getSessionName?.() ?? (sameSession ? currentSessionName : undefined);
    const path = ctx.sessionManager?.getCwd?.() ?? ctx.cwd ?? projectPath ?? process.cwd();
    const changed = !sameSession || name !== currentSessionName || path !== projectPath;
    if (changed) {
      currentSessionId = sessionId;
      currentSessionName = name;
      projectPath = path;
      ++revision;
      connecting?.abort();
    }
    try {
      await reconcile(active.signal, revision, !changed && published === revision && !connecting);
    } catch (error) {
      if (!active.signal.aborted) console.error("[open-agent-bridge] could not start or refresh the OMP bridge: " + String(error));
    }
  }

  function stopCurrent(): Promise<void> {
    if (!lifecycle) return Promise.resolve();
    lifecycle.abort();
    lifecycle = null;
    projectPath = undefined;
    currentSessionId = null;
    currentSessionName = undefined;
    ++revision;
    return enqueue(async () => {
      try {
        close?.();
      } finally {
        close = null;
        try {
          await mcpClient?.close();
        } finally {
          mcpClient = null;
          await removeSessionBinding();
        }
      }
    });
  }

  const startOrRebind = async (_event: unknown, ctx: OmpSessionContext) => {
    if (ctx?.agent?.kind === "sub") return;
    const sessionId = ctx?.sessionManager?.getSessionId?.() ?? currentSessionId;
    if (sessionId) await updateBinding(ctx, sessionId);
  };

  pi.on("session_start", async (_event, ctx) => {
    if (ctx?.agent?.kind === "sub") return;
    const sessionId = ctx?.sessionManager?.getSessionId?.();
    if (!sessionId) {
      // A new host event without an identity must not inherit the previous route.
      const stopped = stopCurrent();
      lifecycle = new AbortController();
      await stopped;
      return;
    }
    lifecycle ??= new AbortController();
    await updateBinding(ctx, sessionId);
  });
  pi.on("session_switch", startOrRebind);
  pi.on("session_branch", startOrRebind);
  pi.on("session_tree", startOrRebind);

  pi.on("session_shutdown", async (_event, ctx) => {
    if (ctx?.agent?.kind === "sub") return;
    const shutdownSessionId = ctx.sessionManager?.getSessionId?.();
    if (shutdownSessionId && currentSessionId && shutdownSessionId !== currentSessionId) return;
    await stopCurrent();
  });
}
