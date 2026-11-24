import { createServer, type Server } from "node:http";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocketServer, type WebSocket } from "ws";
import {
  codexDaemonSocketPath,
  codexSupportsDaemon,
  deliverViaCodexThread,
} from "../client/codex-daemon-socket.js";

// A fake app-server on loopback TCP — never the user's real one.
interface FakeAppServer {
  url: string;
  turnStarts: Array<Record<string, unknown>>;
  close: () => Promise<void>;
}

function fakeAppServer(
  threads: Array<{ id: string; cwd?: string; status: string }>,
  options: {
    /** Reply with a JSON-RPC error for thread/read. */
    missingThread?: boolean;
    /** Send thread/status/changed idle after the read. */
    idleAfterMs?: number;
  } = {},
): Promise<FakeAppServer> {
  const http: Server = createServer();
  const wss = new WebSocketServer({ server: http });
  const turnStarts: Array<Record<string, unknown>> = [];
  wss.on("connection", (ws: WebSocket) => {
    ws.on("message", (raw) => {
      const msg = JSON.parse(String(raw)) as { id?: number; method: string; params: Record<string, unknown> };
      if (msg.id === undefined) return;
      const reply = (result: unknown) => ws.send(JSON.stringify({ id: msg.id, result }));
      const fail = (message: string) => ws.send(JSON.stringify({ id: msg.id, error: { message } }));
      if (msg.method === "initialize") reply({ userAgent: "fake" });
      if (msg.method === "thread/read") {
        if (options.missingThread) {
          fail("thread not found");
          return;
        }
        const thread = threads.find((t) => t.id === msg.params.threadId);
        if (!thread) {
          fail("thread not found");
          return;
        }
        reply({ thread: { id: thread.id, cwd: thread.cwd, status: { type: thread.status } } });
        if (options.idleAfterMs !== undefined) {
          setTimeout(() => {
            ws.send(
              JSON.stringify({
                method: "thread/status/changed",
                params: { threadId: thread.id, status: { type: "idle" } },
              }),
            );
          }, options.idleAfterMs);
        }
      }
      if (msg.method === "turn/start") {
        turnStarts.push(msg.params);
        reply({ turn: { id: "turn-1", status: "inProgress" } });
      }
    });
  });
  return new Promise((resolve) =>
    http.listen(0, "127.0.0.1", () => {
      const address = http.address();
      const port = typeof address === "object" && address ? address.port : 0;
      resolve({
        url: `ws://127.0.0.1:${port}`,
        turnStarts,
        close: () =>
          new Promise((r) => {
            wss.close();
            http.close(() => r());
          }),
      });
    }),
  );
}

const MINE = "01a1afdf-be50-77d1-97d1-e03a0f5573f2";
const OTHER = "01a1afdf-0000-7000-8000-000000000000";

describe("deliverViaCodexThread", () => {
  let server: FakeAppServer | null = null;

  afterEach(async () => {
    await server?.close();
    server = null;
  });

  it("starts a turn on the EXACT thread id even when another thread shares the directory", async () => {
    server = await fakeAppServer([
      { id: OTHER, cwd: "/proj", status: "idle" },
      { id: MINE, cwd: "/proj", status: "idle" },
    ]);
    const result = await deliverViaCodexThread("hello codex", { wsUrl: server.url, threadId: MINE });
    expect(result.ok).toBe(true);
    expect(server.turnStarts).toEqual([{ threadId: MINE, input: [{ type: "text", text: "hello codex" }] }]);
  });

  it("rejects when the exact thread is not loaded on the endpoint (no cwd fallback)", async () => {
    server = await fakeAppServer([{ id: OTHER, cwd: "/proj", status: "idle" }]);
    const result = await deliverViaCodexThread("x", { wsUrl: server.url, threadId: MINE });
    expect(result.ok).toBe(false);
    expect(result.detail).toContain(MINE);
    expect(server.turnStarts).toHaveLength(0);
  });

  it("waits for a busy exact thread to become idle", async () => {
    server = await fakeAppServer([{ id: MINE, cwd: "/proj", status: "active" }], { idleAfterMs: 100 });
    const result = await deliverViaCodexThread("queued", {
      wsUrl: server.url,
      threadId: MINE,
      idleWaitMs: 2_000,
    });
    expect(result.ok).toBe(true);
    expect(server.turnStarts.map((t) => t.threadId)).toEqual([MINE]);
  });

  it("reports a rejected turn instead of claiming delivery", async () => {
    server = await fakeAppServer([{ id: MINE, cwd: "/proj", status: "idle" }], { missingThread: true });
    const result = await deliverViaCodexThread("x", { wsUrl: server.url, threadId: MINE });
    expect(result.ok).toBe(false);
    expect(result.detail).toContain("not available");
  });

  it("fails visibly when the endpoint is unreachable", async () => {
    const result = await deliverViaCodexThread("x", {
      wsUrl: "ws://127.0.0.1:1",
      threadId: MINE,
      discoveryTimeoutMs: 200,
    });
    expect(result.ok).toBe(false);
  });
});

describe("codexSupportsDaemon", () => {
  it("only claims the shared-daemon TUI from 0.162", () => {
    expect(codexSupportsDaemon("codex-cli 0.162.1")).toBe(true);
    expect(codexSupportsDaemon("codex-cli 0.162.0")).toBe(true);
    expect(codexSupportsDaemon("codex-cli 0.146.0")).toBe(false);
    expect(codexSupportsDaemon("codex-cli 0.142.5")).toBe(false);
    expect(codexSupportsDaemon("codex-cli 1.0.0")).toBe(true);
    expect(codexSupportsDaemon(undefined)).toBe(true);
  });
});

describe("codexDaemonSocketPath", () => {
  it("is null when the control socket does not exist", () => {
    const home = mkdtempSync(join(tmpdir(), "oab-codex-home-"));
    try {
      expect(codexDaemonSocketPath({ CODEX_HOME: home })).toBeNull();
      const path = join(home, "app-server-control", "app-server-control.sock");
      mkdirSync(join(home, "app-server-control"), { recursive: true });
      writeFileSync(path, "");
      expect(codexDaemonSocketPath({ CODEX_HOME: home })).toBe(path);
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });
});
