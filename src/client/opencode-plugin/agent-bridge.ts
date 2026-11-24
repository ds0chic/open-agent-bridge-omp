/**
 * open-agent-bridge plugin for OpenCode (2.x, and 1.x from 1.18.29).
 *
 * Auto-loaded from .opencode/plugins/ or ~/.config/opencode/plugins/ — no
 * entry needed in opencode.json(c). Node / Bun built-ins only, no npm install.
 *
 * 1. Registers the open-agent-bridge MCP server (an existing entry wins), so the
 *    model gets list_agents / message_client_session / channel_inbox / reply.
 * 2. Opens a host inbox socket for this OpenCode server process and project.
 *    The MCP adapter is the server's child: it writes each incoming channel
 *    message there, already wrapped with the reply template, and the plugin
 *    queues it as a prompt in the active session. Routing, the identity wall
 *    and acks stay in the adapter, so the plugin registers nothing itself.
 *
 * One default export serves both plugin APIs: OpenCode 2 reads `id` + `setup`,
 * OpenCode 1 (≥ 1.18.29) calls `server()`.
 */

import { createHash } from "node:crypto";
import { chmodSync, mkdirSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

const MCP_ENTRY = {
  type: "local",
  command: ["open-agent-bridge", "mcp", "start"],
  ...(process.env.AGENT_BRIDGE_IDENTITY ? { environment: { AGENT_BRIDGE_IDENTITY: process.env.AGENT_BRIDGE_IDENTITY } } : {}),
};

const WIN_PIPE_PREFIX = "\\\\.\\pipe\\";

// Keep in sync with src/client/host-inbox-socket.ts (this file is installed standalone).
// One OpenCode server can host several projects, so the socket is scoped by directory.
function listenHostInbox(directory: string, onMessage: (content: string) => unknown): Promise<() => void> {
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
  // Only ids the host actually accepted are remembered; a rejected attempt must
  // stay retryable. In-flight attempts coalesce concurrent duplicates.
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
     *  OpenCode accepted it. */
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
        } finally {
          if (id) inflight.delete(id);
        }
      })();
      if (id) inflight.set(id, attempt);
      return attempt;
    };
    const handleFrame = (line: string) => {
      let frame: { type?: string; id?: string; message?: { content?: unknown } };
      try {
        frame = JSON.parse(line) as typeof frame;
      } catch {
        return; // not a frame — ignore
      }
      if (frame.type !== "user" || typeof frame.message?.content !== "string") return;
      const id = frame.id;
      if (id && accepted.has(id)) {
        reply({ type: "ack", id, ok: true });
        return;
      }
      void deliver(id, frame.message.content).then((reason) => {
        if (reason === undefined) reply({ type: "ack", ...(id ? { id } : {}), ok: true });
        else reply({ type: "rejected", ...(id ? { id } : {}), reason: `OpenCode did not accept the frame: ${reason}` });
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
      const close = () => {
        server.close();
        if (!isPipe) rmSync(path, { force: true });
      };
      process.once("exit", close);
      resolve(close);
    });
  });
}

/** The session id an event refers to, whatever its envelope looks like. */
// biome-ignore lint/suspicious/noExplicitAny: event shapes differ between OpenCode versions
function sessionOf(event: any): string | undefined {
  const p = event?.properties ?? event?.data ?? event;
  return p?.sessionID ?? (String(event?.type ?? "").startsWith("session.") ? p?.info?.id ?? p?.id : undefined);
}

// ── OpenCode 2 ────────────────────────────────────────────────────────────────

// biome-ignore lint/suspicious/noExplicitAny: OpenCode's plugin context is not a dependency here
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

  const directory: string = ctx.location.directory;
  let bridgeSession: string | undefined;

  /** The session the user is working in, if it belongs to this project. The
   *  event stream is server-wide, so a session id alone is not enough. */
  async function activeHere(): Promise<string | undefined> {
    if (!active) return undefined;
    try {
      const info = await ctx.session.get({ sessionID: active });
      const where = info?.directory ?? info?.location?.directory;
      return where === undefined || where === directory ? active : undefined;
    } catch {
      return undefined;
    }
  }

  const closeInbox = await listenHostInbox(directory, async (text) => {
    // With no session open (TUI on its home screen) the message must still run:
    // open a session of its own, like the Codex bridge's thread, and reuse it.
    let sessionID = await activeHere();
    if (!sessionID) {
      bridgeSession ??= (await ctx.session.create({ title: "open-agent-bridge" }))?.id;
      sessionID = bridgeSession;
    }
    if (!sessionID) throw new Error("OpenCode provided no session for the channel message");
    // "queue", not the default "steer": never mix a peer's message into the user's running turn.
    await ctx.session.prompt({ sessionID, text, delivery: "queue" });
  });

  return () => {
    controller.abort();
    closeInbox();
  };
}

// ── OpenCode 1 (≥ 1.18.29) ────────────────────────────────────────────────────

// biome-ignore lint/suspicious/noExplicitAny: OpenCode's plugin input is not a dependency here
async function server(ctx: any) {
  let active: string | undefined;
  await listenHostInbox(ctx.directory ?? process.cwd(), async (text) => {
    let id = active;
    if (!id) {
      const sessions = await ctx.client.session.list();
      id = Array.isArray(sessions) ? sessions[sessions.length - 1]?.id : undefined;
    }
    if (!id) throw new Error("OpenCode reported no active session for the channel message");
    await ctx.client.session.prompt_async({ id, parts: [{ type: "text", text }], noReply: false });
  });
  return {
    // biome-ignore lint/suspicious/noExplicitAny: OpenCode's Config type is not a dependency here
    async config(cfg: any) {
      cfg.mcp ??= {};
      cfg.mcp["open-agent-bridge"] ??= { ...MCP_ENTRY, enabled: true };
    },
    async event(input: { event: unknown }) {
      active = sessionOf(input.event) ?? active;
    },
  };
}

export default { id: "open-agent-bridge", setup, server };
