import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import openAgentBridge, { McpProcessClient } from "../client/omp-extension/agent-bridge.js";
import { hostInboxSocketPath, deliverViaHostInbox } from "../client/host-inbox-socket.js";
import { ompSessionBindingPath, readSessionBinding } from "../client/native-session.js";

describe("OMP extension MCP process client", () => {
  it("initializes a dedicated stdio MCP child and proxies tool calls", async () => {
    const child = new McpProcessClient(process.execPath, ["-e", String.raw`
      let buffer = "";
      process.stdin.setEncoding("utf8");
      process.stdin.on("data", chunk => {
        buffer += chunk;
        for (const [index, line] of buffer.split("\n").entries()) {
          if (index === buffer.split("\n").length - 1) { buffer = line; break; }
          const request = JSON.parse(line);
          if (request.id === undefined) continue;
          const result = request.method === "initialize"
            ? request.params.clientInfo?.name === "omp-coding-agent"
              ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "fixture", version: "1" } }
              : undefined
            : request.method === "tools/list"
              ? { tools: [{ name: "echo", description: "Echo input", inputSchema: { type: "object", properties: { text: { type: "string" } }, required: ["text"] } }] }
              : { content: [{ type: "text", text: request.params.arguments.text }] };
          if (request.method === "initialize" && !result) {
            process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: request.id, error: { code: -1, message: "unsupported MCP client" } }) + "\n");
            continue;
          }
          process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: request.id, result }) + "\n");
        }
      });
    `]);
    try {
      const tools = await child.start();
      expect(tools.map((tool) => tool.name)).toEqual(["echo"]);
      await expect(child.callTool("echo", { text: "native session" })).resolves.toMatchObject({
        content: [{ type: "text", text: "native session" }],
      });
    } finally {
      await child.close();
    }
  }, 10_000);

  it("writes the child's stderr to the log file instead of the OMP terminal", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oab-omp-log-"));
    const logPath = join(dir, "logs", "open-agent-bridge.log");
    const hostStderr = vi.spyOn(process.stderr, "write");
    const child = new McpProcessClient(
      process.execPath,
      ["-e", String.raw`
        process.stderr.write("[MCP] Synced 152 conversation(s) from registry to local store\n");
        process.stdin.setEncoding("utf8");
        let buffer = "";
        process.stdin.on("data", chunk => {
          buffer += chunk;
          const lines = buffer.split("\n");
          buffer = lines.pop();
          for (const line of lines) {
            const request = JSON.parse(line);
            if (request.id === undefined) continue;
            const result = request.method === "tools/list" ? { tools: [] } : {};
            process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: request.id, result }) + "\n");
          }
        });
      `],
      process.env,
      process.cwd(),
      logPath,
    );
    try {
      await child.start();
      await vi.waitFor(() => {
        expect(existsSync(logPath) && readFileSync(logPath, "utf8")).toContain("Synced 152 conversation(s)");
      });
      expect(hostStderr.mock.calls.some(([chunk]) => String(chunk).includes("Synced 152"))).toBe(false);
    } finally {
      hostStderr.mockRestore();
      await child.close();
      rmSync(dir, { recursive: true, force: true });
    }
  }, 10_000);
});

/**
 * Exercises the standalone OMP extension exactly as OMP loads it: the test
 * drives the same lifecycle events (session_start/switch/branch/tree/shutdown)
 * and writes/reads the real inbox socket. This is the live contract, not a
 * mock: a stale frame must be rejected and an accepted one must start a turn.
 */

type Handler = (event: unknown, ctx: unknown) => unknown;

const runtimeDirs: string[] = [];
const savedRuntime = process.env.XDG_RUNTIME_DIR;

function context(sessionId: string, name?: string) {
  return {
    mode: "tui",
    agent: { kind: "main" as const },
    cwd: "/proj",
    // OMP exposes the session's current directory independently of ctx.cwd.
    sessionManager: {
      getSessionFile: () => `/sessions/${sessionId}.jsonl`,
      getSessionId: () => sessionId,
      getSessionName: () => name,
      getCwd: () => "/proj",
    },
  };
}

afterEach(() => {
  for (const dir of runtimeDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
  if (savedRuntime === undefined) delete process.env.XDG_RUNTIME_DIR;
  else process.env.XDG_RUNTIME_DIR = savedRuntime;
  vi.useRealTimers();
});

describe("OMP extension native session lifecycle", () => {
  it("publishes the exact id/name and accepts only the live session", async () => {
    const runtime = mkdtempSync(join(tmpdir(), "oab-omp-ext-"));
    runtimeDirs.push(runtime);
    process.env.XDG_RUNTIME_DIR = runtime;

    const handlers = new Map<string, Handler>();
    const turned: string[] = [];
    const api = {
      on: (event: string, handler: Handler) => {
        handlers.set(event, handler);
      },
      sendMessage: (message: { content: string }) => {
        turned.push(message.content);
      },
    };
    openAgentBridge(api as never);
    const handler = (name: string): Handler => {
      const found = handlers.get(name);
      if (!found) throw new Error(`handler ${name} was not registered`);
      return found;
    };

    await handler("session_start")(null, context("s1", "review"));

    const sidecar = readSessionBinding(ompSessionBindingPath(process.pid, process.env));
    expect(sidecar).toMatchObject({ client: "omp", sessionId: "s1", name: "review", projectPath: "/proj" });

    const socketPath = hostInboxSocketPath(process.pid, process.env);
    const accepted = await deliverViaHostInbox("hello", { socketPath, id: "m1", sessionId: "s1" });
    expect(accepted.ok).toBe(true);
    expect(turned).toEqual(["hello"]);

    // A frame left over from another session never starts a turn.
    const stale = await deliverViaHostInbox("stale", { socketPath, id: "m2", sessionId: "other" });
    expect(stale.ok).toBe(false);
    expect(stale.detail).toMatch(/live session is s1/i);
    expect(turned).toEqual(["hello"]);

    // switch/branch only changes the id; the same process socket stays open.
    await handler("session_switch")(null, context("s2", "second"));
    expect(readSessionBinding(ompSessionBindingPath(process.pid, process.env))?.sessionId).toBe("s2");
    const nowStale = await deliverViaHostInbox("old", { socketPath, id: "m3", sessionId: "s1" });
    expect(nowStale.ok).toBe(false);
    const fresh = await deliverViaHostInbox("new", { socketPath, id: "m4", sessionId: "s2" });
    expect(fresh.ok).toBe(true);
    expect(turned).toEqual(["hello", "new"]);

    await handler("session_shutdown")(null, context("s2"));
    expect(existsSync(ompSessionBindingPath(process.pid, process.env))).toBe(false);
    // A second shutdown is harmless.
    await handler("session_shutdown")(null, context("s2"));
  });

  it("reads the directory at startup without polling while idle", async () => {
    const runtime = mkdtempSync(join(tmpdir(), "oab-omp-ext-"));
    runtimeDirs.push(runtime);
    process.env.XDG_RUNTIME_DIR = runtime;
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    const handlers = new Map<string, Handler>();
    openAgentBridge({
      on: (event: string, handler: Handler) => handlers.set(event, handler),
      sendMessage: vi.fn(),
    } as never);
    let cwd = "/current";
    let directoryReads = 0;
    const ctx = context("moved-session");
    ctx.sessionManager.getCwd = () => {
      directoryReads++;
      return cwd;
    };
    try {
      await handlers.get("session_start")!(null, ctx);
      expect(readSessionBinding(ompSessionBindingPath(process.pid))?.projectPath).toBe("/current");
      cwd = "/moved";
      await handlers.get("session_switch")!(null, ctx);
      await handlers.get("session_tree")!(null, ctx);
      await vi.advanceTimersByTimeAsync(60_000);
      expect(directoryReads).toBe(1);
      expect(readSessionBinding(ompSessionBindingPath(process.pid))).toMatchObject({
        sessionId: "moved-session", projectPath: "/current",
      });
      await handlers.get("session_shutdown")!(null, ctx);
      await handlers.get("session_start")!(null, ctx);
      expect(directoryReads).toBe(2);
      expect(readSessionBinding(ompSessionBindingPath(process.pid))).toMatchObject({
        sessionId: "moved-session", projectPath: "/moved",
      });
    } finally {
      await handlers.get("session_shutdown")!(null, ctx);
    }
  });

  it("ignores subagent sessions so they cannot overwrite the main binding", async () => {
    const runtime = mkdtempSync(join(tmpdir(), "oab-omp-ext-"));
    runtimeDirs.push(runtime);
    process.env.XDG_RUNTIME_DIR = runtime;

    const handlers = new Map<string, Handler>();
    const api = {
      on: (event: string, handler: Handler) => {
        handlers.set(event, handler);
      },
      sendMessage: vi.fn(),
    };
    openAgentBridge(api as never);
    const handler = (name: string): Handler => {
      const found = handlers.get(name);
      if (!found) throw new Error(`handler ${name} was not registered`);
      return found;
    };
    await handler("session_start")(null, context("main-session", "main"));
    await handler("session_start")(
      null,
      { ...context("sub-session", "sub"), agent: { kind: "sub" } },
    );
    expect(readSessionBinding(ompSessionBindingPath(process.pid, process.env))?.sessionId).toBe("main-session");
    await handler("session_shutdown")(null, context("main-session"));
  });

  it("keeps the main binding and inbox routable when a subagent session shuts down", async () => {
    const runtime = mkdtempSync(join(tmpdir(), "oab-omp-ext-"));
    runtimeDirs.push(runtime);
    process.env.XDG_RUNTIME_DIR = runtime;

    // OMP rebinds the extension factory per session, so the main and subagent
    // runners have their own handler instances over one process-wide module.
    const bind = () => {
      const handlers = new Map<string, Handler>();
      const sendMessage = vi.fn();
      openAgentBridge({
        on: (event: string, handler: Handler) => handlers.set(event, handler),
        sendMessage,
      } as never);
      const handler = (name: string): Handler => {
        const found = handlers.get(name);
        if (!found) throw new Error(`handler ${name} was not registered`);
        return found;
      };
      return { handler, sendMessage };
    };
    const main = bind();
    const sub = bind();

    await main.handler("session_start")(null, context("main-session", "main"));
    const subContext = { ...context("sub-session", "task"), agent: { kind: "sub" as const } };
    await sub.handler("session_start")(null, subContext);
    expect(readSessionBinding(ompSessionBindingPath(process.pid, process.env))?.sessionId).toBe("main-session");

    await sub.handler("session_shutdown")(null, subContext);

    // The real OMP CLI run reproduced exactly this: after the first `task`
    // subagent finished, the main sidecar was gone and a frame addressed to
    // the still-live main session was rejected as "live session is unbound".
    expect(readSessionBinding(ompSessionBindingPath(process.pid, process.env))).toMatchObject({
      sessionId: "main-session",
    });
    const delivered = await deliverViaHostInbox("after the subagent", {
      socketPath: hostInboxSocketPath(process.pid, process.env),
      id: "after-sub-shutdown",
      sessionId: "main-session",
    });
    expect(delivered).toMatchObject({ ok: true, kind: "accepted" });
    expect(main.sendMessage).toHaveBeenCalledTimes(1);

    await main.handler("session_shutdown")(null, context("main-session"));
    expect(existsSync(ompSessionBindingPath(process.pid, process.env))).toBe(false);
  });
});
describe("OMP extension startup connection", () => {
  it("starts the configured bridge and registers its tools in session_start", async () => {
    const runtime = mkdtempSync(join(tmpdir(), "oab-omp-autoconnect-"));
    runtimeDirs.push(runtime);
    process.env.XDG_RUNTIME_DIR = runtime;
    const projectPath = join(runtime, "project");
    const configDir = join(projectPath, ".omp");
    mkdirSync(configDir, { recursive: true });
    writeFileSync(join(configDir, "mcp.json"), JSON.stringify({
      mcpServers: { "open-agent-bridge": {
        command: process.execPath,
        args: ["-e", String.raw`
          process.stdin.setEncoding("utf8");
          process.stdin.on("data", chunk => {
            for (const line of chunk.trim().split("\n")) {
              const request = JSON.parse(line);
              if (request.id === undefined) continue;
              const result = request.method === "initialize"
                ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "fixture", version: "1" } }
                : request.method === "tools/list"
                  ? { tools: [{ name: "session_info", description: "Current native session", inputSchema: { type: "object", properties: {} } }] }
                  : { content: [{ type: "text", text: "online" }] };
              process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: request.id, result }) + "\n");
            }
          });
        `], env: {}, enabled: false,
      } },
    }));

    const handlers = new Map<string, Handler>();
    const registered: Array<{ name: string; execute: (_id: string, params: Record<string, unknown>) => Promise<unknown> }> = [];
    const api = {
      on: (event: string, handler: Handler) => handlers.set(event, handler),
      sendMessage: vi.fn(),
      getAllTools: () => registered,
      registerTool: (tool: (typeof registered)[number]) => registered.push(tool),
      typebox: { Type: { Unsafe: (schema: Record<string, unknown>) => schema } },
    };
    openAgentBridge(api as never);
    const ctx = context("lazy-session", "fresh");
    ctx.cwd = projectPath;
    ctx.sessionManager.getCwd = () => projectPath;
    try {
      await handlers.get("session_start")?.(null, ctx);
      expect(readSessionBinding(ompSessionBindingPath(process.pid))).toMatchObject({
        client: "omp", sessionId: "lazy-session", projectPath,
      });
      expect(registered.map((tool) => tool.name)).toContain("mcp__open_agent_bridge_session_info");
      await expect(registered[0]?.execute("call", {})).resolves.toMatchObject({
        content: [{ type: "text", text: "online" }],
      });
    } finally {
      await handlers.get("session_shutdown")?.(null, ctx);
    }
  }, 10_000);
});
