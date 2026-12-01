/**
 * open-agent-bridge extension for OMP (oh-my-pi coding agent).
 *
 * Installed as a single file by `oab omp install-extension` (or `oab init
 * --client omp`) into ~/.omp/agent/extensions/ or a project's .omp/extensions/.
 * OMP loads .ts directly; there is no build step and no npm dependency.
 *
 * OMP's MCP manager is lazy and inaccessible through ExtensionAPI. The
 * installer keeps the MCP command in mcp.json but disables OMP's copy; this
 * extension starts it at session_start and exposes its tools in-process.
 * OMP also ignores MCP notifications, so the connection runs as a child of the
 * OMP host, which lets the adapter use the host PID and exact session sidecar.
 *
 * The child adapter routes incoming messages to this file's host inbox socket.
 * The extension wraps messages with the reply template and starts a turn —
 * queued behind any work in progress (`followUp`), the way Claude Code queues
 * peer messages. Routing, the identity wall and acknowledgements stay in the
 * adapter.
 *
 * Exact addressing: a frame is accepted only when its `sessionId` matches the
 * session OMP is currently running. After /new, /branch, /resume or a session
 * switch, frames written for the old session are rejected instead of starting
 * a turn in the wrong conversation. The sidecar (`omp-session-<pid>.json`) is
 * how the adapter learns the current id without guessing.
 */

import { chmodSync, createWriteStream, existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { createServer } from "node:net";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { homedir, tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";

/** The slice of OMP's ExtensionAPI this file uses (OMP passes the real one). */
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
    event:
      | "session_start"
      | "session_switch"
      | "session_branch"
      | "session_tree"
      | "session_shutdown",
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

/** Small stdio MCP client; the extension owns the MCP child because OMP's MCP manager is lazy. */
export class McpProcessClient {
  private child: ChildProcessWithoutNullStreams | null = null;
  private buffer = "";
  private nextId = 0;
  private readonly pending = new Map<number, { resolve(value: unknown): void; reject(error: Error): void }>();

  constructor(
    private readonly command: string,
    private readonly args: string[],
    private readonly env: NodeJS.ProcessEnv = process.env,
    private readonly cwd = process.cwd(),
    // The child's diagnostics go to a log file: writing them to the host's
    // stderr prints them over OMP's TUI.
    private readonly logPath: string | null = join(homedir(), ".omp", "agent", "logs", "open-agent-bridge.log"),
  ) {}

  async start(): Promise<McpTool[]> {
    this.child = spawn(this.command, this.args, { cwd: this.cwd, env: this.env, stdio: "pipe", windowsHide: true });
    this.child.stdout.setEncoding("utf8");
    this.child.stdout.on("data", (chunk: string) => this.onData(chunk));
    this.child.on("error", (error) => this.failPending(error));
    this.child.on("exit", (code, signal) => this.failPending(new Error(`MCP server exited (${code ?? signal ?? "unknown"})`)));
    this.drainStderr(this.child);
    await this.request("initialize", {
      protocolVersion: "2025-06-18",
      capabilities: {},
      clientInfo: { name: "omp-coding-agent", version: "1" },
    });
    this.notify("notifications/initialized");
    const result = await this.request("tools/list", {}) as { tools?: McpTool[] };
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
        // fall through: discard rather than print over the TUI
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
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    const { promise, resolve } = Promise.withResolvers<void>();
    child.once("exit", resolve);
    child.kill();
    await promise;
  }

  private request(method: string, params: unknown): Promise<unknown> {
    const child = this.child;
    if (!child?.stdin.writable) return Promise.reject(new Error("MCP server is not running"));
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
      if (newline === -1) return;
      const line = this.buffer.slice(0, newline);
      this.buffer = this.buffer.slice(newline + 1);
      let message: { id?: number; result?: unknown; error?: { message?: string } };
      try { message = JSON.parse(line) as typeof message; } catch { continue; }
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

// Keep in sync with src/client/host-inbox-socket.ts (this file is installed standalone).
function hostInboxSocketPath(hostPid: number): string {
  if (process.platform === "win32") return `${WIN_PIPE_PREFIX}open-agent-bridge-inbox-${hostPid}`;
  return join(process.env.XDG_RUNTIME_DIR || tmpdir(), "open-agent-bridge", `inbox-${hostPid}.sock`);
}

// Keep in sync with src/client/native-session.ts (this file is installed standalone).
export function sessionBindingPath(hostPid: number): string {
  const dir = process.env.XDG_RUNTIME_DIR
    ? join(process.env.XDG_RUNTIME_DIR, "open-agent-bridge")
    : process.platform === "win32"
      ? join(process.env.LOCALAPPDATA as string, "open-agent-bridge", "run")
      : join(tmpdir(), "open-agent-bridge");
  return join(dir, `omp-session-${hostPid}.json`);
}

let currentSessionId: string | null = null;

// Windows rejects rename-over while a concurrent reader holds the target
// (EPERM/EBUSY/EACCES). Retry briefly instead of unlinking the target first:
// an unlink exposes an absent binding to the adapter during every /new.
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
      if (
        attempt >= RENAME_RETRY_LIMIT ||
        (code !== "EPERM" && code !== "EBUSY" && code !== "EACCES")
      ) {
        throw err;
      }
      Atomics.wait(retryCell, 0, 0, RENAME_RETRY_WAIT_MS);
    }
  }
}

function writeSessionBinding(ctx: OmpSessionContext, projectPath: string | undefined): void {
  const sessionId = ctx.sessionManager?.getSessionId?.();
  if (!sessionId) return;
  currentSessionId = sessionId;
  const name = ctx.sessionManager?.getSessionName?.();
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
        },
        null,
        2,
      )}\n`,
      { mode: 0o600 },
    );
    // Rename-over is atomic for a reader; retry the Windows sharing violation.
    renameWithRetry(temporary, path);
    temporary = null;
  } catch (err) {
    console.error(`[open-agent-bridge] could not publish the OMP session id: ${String(err)}`);
  } finally {
    if (temporary) {
      try { rmSync(temporary, { force: true }); } catch { /* ignore */ }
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

function bindHostInbox(hostPid: number, onMessage: (content: string) => void): Promise<() => void> {
  const path = hostInboxSocketPath(hostPid);
  const isPipe = path.startsWith(WIN_PIPE_PREFIX);
  if (!isPipe) {
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
    rmSync(path, { force: true });
  }
  // Only ids the host actually accepted are remembered; a rejected attempt must
  // stay retryable. In-flight attempts coalesce concurrent duplicates, so two
  // adapters (or a registry replay) still start one turn.
  const accepted = new Set<string>();
  const inflight = new Map<string, Promise<string | undefined>>();
  const server = createServer((conn) => {
    let buf = "";
    conn.setEncoding("utf8");
    // A caller may disconnect while we answer; never crash the host process.
    conn.on("error", () => {});
    const reply = (frame: Record<string, unknown>) => {
      if (conn.destroyed || !conn.writable) return;
      conn.write(`${JSON.stringify(frame)}\n`, () => {});
    };
    /** Start the turn and answer with the rejection reason, or undefined when
     *  OMP accepted it. The id is remembered only after acceptance. */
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
        // A synchronous throw settles `attempt` before the first await, so the
        // in-flight entry is released from the promise, not inside the IIFE.
        inflight.set(id, attempt);
        void attempt.finally(() => inflight.delete(id));
      }
      return attempt;
    };
    // Parse newline-delimited frames as they arrive. Waiting for `end` would
    // deadlock the adapter, which keeps the connection open until it gets the
    // ack that proves this session accepted the turn.
    const handleFrame = (line: string) => {
      let frame: { type?: string; id?: string; sessionId?: string; message?: { content?: unknown } };
      try {
        frame = JSON.parse(line) as typeof frame;
      } catch {
        return; // not a frame — ignore
      }
      if (frame.type !== "user" || typeof frame.message?.content !== "string") return;
      const id = frame.id;
      // Exact addressing: never start a turn for a frame bound to another
      // session (the adapter is looking at a stale sidecar after a switch).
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
      void deliver(id, frame.message.content).then((reason) => {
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
      for (const line of parts) {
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

/** A named pipe outlives `server.close()` for a moment, so a reload can see
 *  EADDRINUSE; retry briefly instead of leaving the session without an inbox. */
async function listenHostInbox(hostPid: number, onMessage: (content: string) => void): Promise<() => void> {
  for (let attempt = 0; ; attempt++) {
    try {
      return await bindHostInbox(hostPid, onMessage);
    } catch (err) {
      if (attempt >= 4 || (err as NodeJS.ErrnoException).code !== "EADDRINUSE") throw err;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  }
}

function ompMcpConfigPaths(projectPath: string): string[] {
  const configRoot = process.env.PI_CONFIG_DIR ? resolve(process.env.PI_CONFIG_DIR) : join(homedir(), ".omp");
  const profile = process.env.OMP_PROFILE ?? process.env.PI_PROFILE;
  const agentDir = process.env.PI_CODING_AGENT_DIR
    ? resolve(process.env.PI_CODING_AGENT_DIR)
    : profile
      ? join(configRoot, "profiles", profile, "agent")
      : join(configRoot, "agent");
  const userConfig = join(agentDir, "mcp.json");
  const projectConfig = join(projectPath, ".omp", "mcp.json");
  return projectConfig === userConfig ? [projectConfig] : [projectConfig, userConfig];
}

function readBridgeServer(projectPath: string): { command: string; args?: string[]; env?: Record<string, string>; cwd?: string } {
  const paths = ompMcpConfigPaths(projectPath);
  for (const path of paths) {
    if (!existsSync(path)) continue;
    const config = JSON.parse(readFileSync(path, "utf8")) as {
      mcpServers?: Record<string, { command?: unknown; args?: unknown; env?: unknown; cwd?: unknown }>;
    };
    const entry = config.mcpServers?.["open-agent-bridge"];
    if (!entry) continue;
    if (typeof entry.command !== "string" || !Array.isArray(entry.args)) {
      throw new Error(`open-agent-bridge MCP entry is invalid in ${path}`);
    }
    return {
      command: entry.command,
      args: entry.args.filter((arg): arg is string => typeof arg === "string"),
      ...(entry.env && typeof entry.env === "object" ? { env: entry.env as Record<string, string> } : {}),
      ...(typeof entry.cwd === "string" ? { cwd: entry.cwd } : {}),
    };
  }
  throw new Error(`open-agent-bridge MCP entry not found in ${paths.join(" or ")}`);
}
export default function openAgentBridge(pi: OmpExtensionApi): void {
  let close: (() => void) | null = null;
  let projectPath: string | undefined;
  let mcpClient: McpProcessClient | null = null;

  const startBridgeTools = async () => {
    if (mcpClient || !projectPath) return;
    let client: McpProcessClient | null = null;
    try {
      const entry = readBridgeServer(projectPath);
      const toolClient = new McpProcessClient(
        entry.command,
        entry.args ?? [],
        { ...process.env, ...(entry.env ?? {}) },
        entry.cwd ?? projectPath,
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
            return await toolClient.callTool(tool.name, params);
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
    // A subagent session must not overwrite the main session's binding.
    if (ctx?.agent?.kind === "sub") return;
    writeSessionBinding(ctx, projectPath);
    if (!close) {
      try {
        close = await listenHostInbox(process.pid, (content) =>
          pi.sendMessage(
            { customType: "open-agent-bridge", content, display: true },
            { triggerTurn: true, deliverAs: "followUp" },
          ),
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
  // These fire on the same process: only the session id changes.
  pi.on("session_switch", startOrRebind);
  pi.on("session_branch", startOrRebind);
  pi.on("session_tree", startOrRebind);

  pi.on("session_shutdown", async (_event, ctx) => {
    // A subagent runner shares this module's OWNER/currentSessionId with the
    // main session. Its shutdown must not close the main inbox or remove the
    // main binding.
    if (ctx?.agent?.kind === "sub") return;
    // A shutdown for a session that is no longer bound (switch/branch already
    // published a newer id) must not remove the newer binding.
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
