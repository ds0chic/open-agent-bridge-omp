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

import { chmodSync, createWriteStream, existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { createServer } from "node:net";
import { execFileSync, spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { homedir, tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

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
  private buffer = "";
  private nextId = 0;
  private readonly pending = new Map<number, { resolve(value: unknown): void; reject(error: Error): void }>();
  public alive = false;

  constructor(
    private readonly command: string,
    private readonly args: string[],
    private readonly env: NodeJS.ProcessEnv = process.env,
    private readonly cwd = process.cwd(),
    private readonly logPath: string | null = join(homedir(), ".omp", "agent", "logs", "open-agent-bridge.log"),
  ) {}

  async start(): Promise<McpTool[]> {
    this.child = spawn(this.command, this.args, { cwd: this.cwd, env: this.env, stdio: "pipe", windowsHide: true });
    this.alive = true;
    this.child.stdout.setEncoding("utf8");
    this.child.stdout.on("data", (chunk: string) => this.onData(chunk));
    this.child.on("error", (error) => {
      this.alive = false;
      this.failPending(error);
    });
    this.child.on("exit", (code, signal) => {
      this.alive = false;
      this.failPending(new Error(`MCP server exited (${code ?? signal ?? "unknown"})`));
    });
    this.drainStderr(this.child);
    await this.request("initialize", {
      protocolVersion: "2025-06-18",
      capabilities: {},
      clientInfo: { name: "omp-coding-agent", version: "2.0.0" },
    });
    this.notify("notifications/initialized");
    const result = (await this.request("tools/list", {})) as { tools?: McpTool[] };
    return result.tools ?? [];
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
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    const { promise, resolve } = Promise.withResolvers<void>();
    child.once("exit", resolve);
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

const RENAME_RETRY_LIMIT = 50;
const RENAME_RETRY_WAIT_MS = 2;
const retryCell = new Int32Array(new SharedArrayBuffer(4));

function renameWithRetry(from: string, to: string): void {
  for (let attempt = 1; ; attempt++) {
    try {
      renameSync(from, to);
      return;
    } catch (err) {
      const code = (err as NodeJS.ErrnoException).code;
      if (attempt >= RENAME_RETRY_LIMIT || (code !== "EPERM" && code !== "EBUSY" && code !== "EACCES")) throw err;
      Atomics.wait(retryCell, 0, 0, RENAME_RETRY_WAIT_MS);
    }
  }
}

// Capture once per host process. FILETIME / procfs startticks match oab-sys.
function hostGeneration(): string {
  if (process.platform === "win32") {
    const ps = join(process.env.SystemRoot as string, "System32", "WindowsPowerShell", "v1.0", "powershell.exe");
    return execFileSync(ps, ["-NoProfile", "-NonInteractive", "-Command", `(Get-Process -Id ${process.pid}).StartTime.ToUniversalTime().ToFileTimeUtc()`], { encoding: "utf8", windowsHide: true }).trim();
  }
  if (process.platform === "linux") {
    const stat = readFileSync("/proc/self/stat", "utf8");
    return stat.slice(stat.lastIndexOf(")") + 1).trim().split(/\s+/)[19];
  }
  return execFileSync("/bin/ps", ["-o", "lstart=", "-p", String(process.pid)], { encoding: "utf8", env: { ...process.env, LC_ALL: "C" } }).trim();
}
let procStart: string | undefined;

function writeSessionBinding(ctx: OmpSessionContext | null, projectPath: string | undefined): void {
  const sessionId = ctx?.sessionManager?.getSessionId?.() ?? currentSessionId;
  if (!sessionId) return;
  currentSessionId = sessionId;
  const name = ctx?.sessionManager?.getSessionName?.() ?? currentSessionName;
  currentSessionName = name;
  const path = sessionBindingPath(process.pid);
  let temporary: string | null = null;
  try {
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
    temporary = `${path}.${OWNER}.tmp`;
    writeFileSync(
      temporary,
      `${JSON.stringify(
        {
          version: 1,
          client: "omp",
          sessionId,
          ...(name ? { name } : {}),
          ...(projectPath ? { projectPath } : {}),
          updatedAt: Date.now(),
          owner: OWNER,
          pid: process.pid,
          pidDomain: `${process.platform}:${(process.env.COMPUTERNAME || process.env.HOSTNAME || "localhost").toLowerCase()}`,
          procStart: procStart ??= hostGeneration(),
        },
        null,
        2,
      )}\n`,
      { mode: 0o600 },
    );
    renameWithRetry(temporary, path);
    temporary = null;
  } catch (err) {
    console.error(`[open-agent-bridge] could not publish the OMP session id: ${String(err)}`);
  } finally {
    if (temporary) {
      try {
        rmSync(temporary, { force: true });
      } catch {
        // ignore
      }
    }
  }
}

function removeSessionBinding(): void {
  const path = sessionBindingPath(process.pid);
  try {
    const record: unknown = JSON.parse(readFileSync(path, "utf8"));
    if (record && typeof record === "object" && "owner" in record && record.owner !== OWNER) return;
  } catch {
    return;
  }
  rmSync(path, { force: true });
  currentSessionId = null;
}

function bindHostInbox(
  hostPid: number,
  onMessage: (content: string) => void,
  onRebind: () => Promise<{ projectPath?: string }>,
): Promise<() => void> {
  const path = hostInboxSocketPath(hostPid);
  const isPipe = path.startsWith(WIN_PIPE_PREFIX);
  if (!isPipe) {
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
    rmSync(path, { force: true });
  }
  const accepted = new Set<string>();
  const inflight = new Map<string, Promise<string | undefined>>();
  const server = createServer((conn) => {
    let buf = "";
    conn.setEncoding("utf8");
    conn.on("error", () => {});
    const reply = (frame: Record<string, unknown>) => {
      if (conn.destroyed || !conn.writable) return;
      if (conn.writableLength >= 1_048_576) { conn.destroy(); return; }
      conn.write(`${JSON.stringify(frame)}\n`);
    };
    const deliver = (id: string | undefined, content: string): Promise<string | undefined> => {
      if (id) {
        const pending = inflight.get(id);
        if (pending) return pending;
      }
      const attempt = (async () => {
        try {
          await onMessage(content);
          if (id) {
            accepted.add(id);
            if (accepted.size > 500) accepted.delete(accepted.values().next().value as string);
          }
          return undefined;
        } catch (err) {
          return err instanceof Error ? err.message : String(err);
        }
      })();
      if (id) {
        inflight.set(id, attempt);
        void attempt.finally(() => inflight.delete(id));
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
      if (frame.type === "ping") {
        reply({
          type: "pong",
          sessionId: currentSessionId,
          ...(currentSessionName ? { name: currentSessionName } : {}),
        });
        return;
      }
      if (frame.type === "rebind") {
        void onRebind().then(
          (info) =>
            reply({
              type: "rebound",
              ok: true,
              sessionId: currentSessionId,
              ...(currentSessionName ? { name: currentSessionName } : {}),
              ...(info.projectPath ? { projectPath: info.projectPath } : {}),
            }),
          (err) => reply({ type: "rejected", reason: String(err) }),
        );
        return;
      }
      if (frame.type !== "user" || typeof frame.message?.content !== "string") return;
      const id = frame.id;
      if (frame.sessionId !== undefined && frame.sessionId !== currentSessionId) {
        reply({
          type: "rejected",
          ...(id ? { id } : {}),
          reason: `frame targets session ${frame.sessionId}; live session is ${currentSessionId ?? "unbound"}`,
        });
        return;
      }
      if (id && accepted.has(id)) {
        reply({ type: "ack", id, ok: true, ...(currentSessionId ? { sessionId: currentSessionId } : {}) });
        return;
      }
      if (pendingFrames >= 16) { reply({ type: "rejected", id, reason: "inbox is busy" }); return; }
      pendingFrames++;
      void deliver(id, frame.message.content).then((reason) => {
        pendingFrames--;
        if (reason === undefined) {
          reply({
            type: "ack",
            ...(id ? { id } : {}),
            ok: true,
            ...(currentSessionId ? { sessionId: currentSessionId } : {}),
          });
        } else {
          reply({ type: "rejected", ...(id ? { id } : {}), reason: `OMP did not accept the frame: ${reason}` });
        }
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
  onMessage: (content: string) => void,
  onRebind: () => Promise<{ projectPath?: string }>,
): Promise<() => void> {
  for (let attempt = 0; ; attempt++) {
    try {
      return await bindHostInbox(hostPid, onMessage, onRebind);
    } catch (err) {
      if (attempt >= 4 || (err as NodeJS.ErrnoException).code !== "EADDRINUSE") throw err;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  }
}

export function readBridgeServer(): { command: string; args: string[]; env?: Record<string, string>; cwd: string } {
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

  const startBridgeTools = async () => {
    if (mcpClient?.alive || !projectPath) return;
    if (mcpClient) {
      await mcpClient.close().catch(() => {});
      mcpClient = null;
    }
    let client: McpProcessClient | null = null;
    try {
      const entry = readBridgeServer();
      const toolClient = new McpProcessClient(
        entry.command,
        entry.args,
        { ...process.env, ...entry.env, AGENT_BRIDGE_PROJECT: projectPath },
        entry.cwd,
      );
      client = toolClient;
      mcpClient = toolClient;
      const tools = await toolClient.start();
      for (const tool of tools) {
        const name = `mcp__open_agent_bridge_${tool.name.replace(/[^a-zA-Z0-9_]/g, "_")}`;
        if (pi.getAllTools().some((existing) => existing.name === name)) continue;
        pi.registerTool({
          name,
          label: tool.name,
          description: tool.description,
          parameters: pi.typebox.Type.Unsafe(tool.inputSchema),
          mcpServerName: "open-agent-bridge",
          mcpToolName: tool.name,
          execute: async (_id, params, signal) => {
            if (signal?.aborted) return { content: [{ type: "text", text: "Cancelled" }], isError: true };
            if (!mcpClient?.alive) await startBridgeTools();
            return await (mcpClient ?? toolClient).callTool(tool.name, params);
          },
        });
      }
    } catch (err) {
      mcpClient = null;
      void client?.close();
      console.error(`[open-agent-bridge] could not start the OMP MCP connection: ${String(err)}`);
    }
  };

  const startOrRebind = async (_event: unknown, ctx: OmpSessionContext) => {
    if (ctx?.agent?.kind === "sub") return;
    writeSessionBinding(ctx, projectPath);
    if (!close) {
      try {
        close = await listenHostInbox(
          process.pid,
          (content) =>
            pi.sendMessage(
              { customType: "open-agent-bridge", content, display: true },
              { triggerTurn: true, deliverAs: "followUp" },
            ),
          async () => {
            writeSessionBinding(null, projectPath);
            await startBridgeTools();
            return { projectPath };
          },
        );
      } catch (err) {
        console.error(`[open-agent-bridge] could not open the OMP inbox socket: ${String(err)}`);
      }
    }
    await startBridgeTools();
  };

  pi.on("session_start", async (event, ctx) => {
    if (ctx?.agent?.kind === "sub") return;
    projectPath = ctx.sessionManager?.getCwd?.() ?? ctx.cwd ?? process.cwd();
    await startOrRebind(event, ctx);
  });
  pi.on("session_switch", startOrRebind);
  pi.on("session_branch", startOrRebind);
  pi.on("session_tree", startOrRebind);

  pi.on("session_shutdown", async (_event, ctx) => {
    if (ctx?.agent?.kind === "sub") return;
    const shutdownSessionId = ctx.sessionManager?.getSessionId?.();
    if (shutdownSessionId && currentSessionId && shutdownSessionId !== currentSessionId) return;
    close?.();
    close = null;
    await mcpClient?.close();
    mcpClient = null;
    projectPath = undefined;
    removeSessionBinding();
  });
}
