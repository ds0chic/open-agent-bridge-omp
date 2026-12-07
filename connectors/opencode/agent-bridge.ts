/**
 * open-agent-bridge V2 thin plugin for OpenCode (2.x and 1.x >= 1.18.29).
 * Supports `user`, `ping`, and `rebind` frames on the host inbox socket.
 */

import { createHash } from "node:crypto";
import { chmodSync, mkdirSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

const MCP_ENTRY = {
  type: "local",
  command: ["oab", "mcp", "start"],
  ...(process.env.AGENT_BRIDGE_IDENTITY ? { environment: { AGENT_BRIDGE_IDENTITY: process.env.AGENT_BRIDGE_IDENTITY } } : {}),
};

const WIN_PIPE_PREFIX = "\\\\.\\pipe\\";

function listenHostInbox(
  directory: string,
  onMessage: (content: string, sessionId: string) => unknown,
  getSessionId: () => string | undefined,
): Promise<() => void> {
  const scope = createHash("sha256").update(directory).digest("hex").slice(0, 12);
  const path =
    process.platform === "win32"
      ? `${WIN_PIPE_PREFIX}open-agent-bridge-inbox-${process.pid}-${scope}`
      : join(process.env.XDG_RUNTIME_DIR || tmpdir(), "open-agent-bridge", `inbox-${process.pid}-${scope}.sock`);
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
    const deliver = (id: string | undefined, content: string, sessionId: string): Promise<string | undefined> => {
      if (id) {
        const pending = inflight.get(id);
        if (pending) return pending;
      }
      const attempt = (async () => {
        try {
          await onMessage(content, sessionId);
          if (id) {
            accepted.add(id);
            if (accepted.size > 500) accepted.delete(accepted.values().next().value as string);
          }
          return undefined;
        } catch (err) {
          return err instanceof Error ? err.message : String(err);
        } finally {
          if (id) inflight.delete(id);
        }
      })();
      if (id) inflight.set(id, attempt);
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
        reply({ type: "pong", sessionId: getSessionId(), projectPath: directory });
        return;
      }
      if (frame.type === "rebind") {
        reply({ type: "rebound", ok: true, sessionId: getSessionId(), projectPath: directory });
        return;
      }
      if (frame.type !== "user" || typeof frame.message?.content !== "string") return;
      const id = frame.id;
      if (!frame.sessionId || frame.sessionId !== getSessionId()) {
        reply({ type: "rejected", id, reason: "OpenCode session changed" });
        return;
      }
      if (id && accepted.has(id)) {
        reply({ type: "ack", id, ok: true });
        return;
      }
      if (pendingFrames >= 16) { reply({ type: "rejected", id, reason: "inbox is busy" }); return; }
      pendingFrames++;
      void deliver(id, frame.message.content, frame.sessionId).then((reason) => {
        pendingFrames--;
        if (reason === undefined) reply({ type: "ack", ...(id ? { id } : {}), ok: true });
        else reply({ type: "rejected", ...(id ? { id } : {}), reason: `OpenCode did not accept the frame: ${reason}` });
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
      const close = () => {
        server.close();
        if (!isPipe) rmSync(path, { force: true });
      };
      process.once("exit", close);
      resolve(close);
    });
  });
}

// biome-ignore lint/suspicious/noExplicitAny: OpenCode event shapes differ between versions
function sessionOf(event: any): string | undefined {
  const p = event?.properties ?? event?.data ?? event;
  return p?.sessionID ?? (String(event?.type ?? "").startsWith("session.") ? p?.info?.id ?? p?.id : undefined);
}

// biome-ignore lint/suspicious/noExplicitAny: OpenCode plugin context is provided at runtime
async function setup(ctx: any): Promise<() => void> {
  await ctx.mcp.transform((editor: { get(n: string): unknown; set(n: string, c: unknown): void }) => {
    if (!editor.get("open-agent-bridge")) editor.set("open-agent-bridge", MCP_ENTRY);
  });

  let active: string | undefined;
  const controller = new AbortController();
  void (async () => {
    try {
      for await (const event of ctx.event.subscribe({ signal: controller.signal })) active = sessionOf(event) ?? active;
    } catch {
      // stream closed on unload
    }
  })();

  const closeInbox = await listenHostInbox(
    ctx.directory,
    async (text, id) => {
      await ctx.client.session.promptAsync({ path: { id }, body: { parts: [{ type: "text", text }] } });
    },
    () => active,
  );

  return () => {
    controller.abort();
    closeInbox();
  };
}

export default {
  id: "open-agent-bridge",
  setup,
  // biome-ignore lint/suspicious/noExplicitAny: OpenCode 1.x fallback
  async server(input: { directory: string; client: any }) {
    let active: string | undefined;
    const closeInbox = await listenHostInbox(
      input.directory,
      async (text, id) => {
        await input.client.session.promptAsync({ path: { id }, body: { parts: [{ type: "text", text }] } });
      },
      () => active,
    );
    return {
      event: async ({ event }: { event: unknown }) => { active = sessionOf(event) ?? active; },
      config: async (cfg: { mcp?: Record<string, unknown> }) => {
        cfg.mcp ??= {};
        cfg.mcp["open-agent-bridge"] ??= MCP_ENTRY;
      },
      dispose: closeInbox,
    };
  },
};
