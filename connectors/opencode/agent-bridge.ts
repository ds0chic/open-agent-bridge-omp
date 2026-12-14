/**
 * open-agent-bridge V2 thin plugin for OpenCode (2.x native `setup(ctx)` and 1.x `server(input)` fallback).
 * Supports `user`, `ping`, and `rebind` frames on the per-directory host inbox socket,
 * directory-scoped live activity tracking, and multi-session coexistence.
 */

import { createHash } from "node:crypto";
import { chmodSync, mkdirSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

const MCP_ENTRY = {
  type: "local",
  command: ["oab", "mcp", "start"],
  ...(process.env.AGENT_BRIDGE_IDENTITY
    ? { environment: { AGENT_BRIDGE_IDENTITY: process.env.AGENT_BRIDGE_IDENTITY } }
    : {}),
};

const WIN_PIPE_PREFIX = "\\\\.\\pipe\\";
const MAX_TRACKED_SESSIONS = 24;

interface SessionMetadata {
  id?: string;
  title?: string;
  directory?: string;
  location?: { directory?: string };
  parentID?: string | null;
  archived?: boolean;
  time?: { archived?: number | null };
}

interface TrackedSession {
  id: string;
  title?: string;
  updatedAt: number;
}

function normDir(dir: string | undefined | null): string {
  if (!dir) return "";
  const slashed = String(dir).replace(/\\/g, "/").replace(/\/+$/, "");
  return process.platform === "win32" ? slashed.toLowerCase() : slashed;
}

// biome-ignore lint/suspicious/noExplicitAny: OpenCode plugin contexts differ between 1.x and 2.x
function resolveDirectory(ctx: any): string {
  const raw = ctx?.location?.directory ?? ctx?.directory ?? process.cwd();
  return typeof raw === "string" && raw.trim().length > 0 ? raw : process.cwd();
}

function createSessionTracker(directory: string, readSession: (id: string) => Promise<SessionMetadata | undefined>) {
  const dirKey = normDir(directory);
  const sessions = new Map<string, TrackedSession>();
  const pending = new Map<string, symbol>();
  let activeId: string | undefined;
  let disposed = false;

  const prune = () => {
    if (sessions.size <= MAX_TRACKED_SESSIONS) return;
    const sorted = [...sessions.values()].sort((a, b) => b.updatedAt - a.updatedAt);
    for (const s of sorted.slice(MAX_TRACKED_SESSIONS)) {
      if (s.id !== activeId) sessions.delete(s.id);
    }
  };

  const touch = (id: string | undefined, title?: string) => {
    if (!id || typeof id !== "string") return;
    const prev = sessions.get(id);
    const cleanTitle = typeof title === "string" && title.trim() ? title.trim() : prev?.title;
    sessions.set(id, { id, title: cleanTitle, updatedAt: Date.now() });
    activeId = id;
    prune();
  };

  const remove = (id: string | undefined) => {
    if (!id) return;
    pending.delete(id);
    sessions.delete(id);
    if (activeId === id) {
      const next = [...sessions.values()].sort((a, b) => b.updatedAt - a.updatedAt)[0];
      activeId = next?.id;
    }
  };

  const listSnapshot = (): Array<{ sessionId: string; name?: string }> => {
    const ordered = [...sessions.values()].sort((a, b) => {
      if (a.id === activeId) return -1;
      if (b.id === activeId) return 1;
      return b.updatedAt - a.updatedAt;
    });
    return ordered.map((s) => (s.title ? { sessionId: s.id, name: s.title } : { sessionId: s.id }));
  };

  const getActive = (): { sessionId?: string; name?: string } => {
    const cur = activeId ? sessions.get(activeId) : undefined;
    return { sessionId: cur?.id ?? activeId, name: cur?.title };
  };

  const has = (id: string): boolean => sessions.has(id);

  const dispose = () => {
    disposed = true;
    pending.clear();
    sessions.clear();
    activeId = undefined;
  };

  const observeLiveActivity = async (id: unknown) => {
    if (disposed || typeof id !== "string" || !id || pending.has(id)) return;
    // The host hook/status event proves activity. Metadata is used ONLY to
    // confirm scope, archive state and top-level lineage, never as presence.
    const marker = Symbol();
    pending.set(id, marker);
    try {
      const info = await readSession(id);
      if (pending.get(id) !== marker) return; // closed while the read was in flight
      const sessionDirectory = info?.location?.directory ?? info?.directory;
      if (info?.id === id && !info.parentID && !info.time?.archived && !info.archived
          && typeof sessionDirectory === "string" && normDir(sessionDirectory) === dirKey) {
        touch(id, info.title);
      }
    } catch {
      // Fail closed if the workspace or lineage can't be proven.
    } finally {
      if (pending.get(id) === marker) pending.delete(id);
    }
  };

  // The v1 Bus wraps event fields in properties; the v2 SDK uses data.
  // biome-ignore lint/suspicious/noExplicitAny: version-specific native event shapes
  const ingestEvent = async (event: any) => {
    if (disposed || !event || typeof event !== "object") return;
    const p = event.properties ?? event.data ?? event;
    const info = p.info ?? p.session;
    const evDir = event.location?.directory ?? p.location?.directory ?? p.directory
      ?? info?.location?.directory ?? info?.directory;
    if (typeof evDir === "string" && evDir && normDir(evDir) !== dirKey) return;

    const sid = p.sessionID ?? info?.id;
    if (typeof sid !== "string" || !sid) return;
    if (["session.closed", "session.deleted", "session.removed", "session.archived"].includes(event.type)
        || info?.time?.archived || info?.archived || p.archived === true) {
      remove(sid);
      return;
    }
    if (info?.parentID || p.parentID) return;
    if (event.type === "session.status" && p.status?.type === "busy") {
      // This is an ephemeral execution event, not a replayable history entry.
      await observeLiveActivity(sid);
    } else if ((event.type === "session.updated" || event.type === "session.renamed") && has(sid)) {
      const title = info?.title ?? p.title;
      if (typeof title === "string") sessions.get(sid)!.title = title.trim() || undefined;
    }
  };

  return { listSnapshot, getActive, has, ingestEvent, observeLiveActivity, dispose };
}

function listenHostInbox(
  directory: string,
  onMessage: (content: string, sessionId: string) => unknown,
  getSnapshot: () => { sessionId?: string; name?: string; sessions: Array<{ sessionId: string; name?: string }> },
  verifySession: (sessionId: string) => boolean,
): Promise<() => void> {
  const scope = createHash("sha256").update(directory || process.cwd()).digest("hex").slice(0, 12);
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
      if (conn.writableLength >= 1_048_576) {
        conn.destroy();
        return;
      }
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
        const snap = getSnapshot();
        reply({
          type: "pong",
          sessionId: snap.sessionId,
          ...(snap.name ? { name: snap.name } : {}),
          projectPath: directory,
          sessions: snap.sessions,
        });
        return;
      }
      if (frame.type === "rebind") {
        const snap = getSnapshot();
        reply({
          type: "rebound",
          ok: true,
          sessionId: snap.sessionId,
          ...(snap.name ? { name: snap.name } : {}),
          projectPath: directory,
          sessions: snap.sessions,
        });
        return;
      }
      if (frame.type !== "user" || typeof frame.message?.content !== "string") return;
      const id = frame.id;
      const targetSid = frame.sessionId;
      const content = frame.message.content;
      if (!targetSid) {
        reply({ type: "rejected", id, reason: "OpenCode sessionId is required" });
        return;
      }
      if (id && accepted.has(id)) {
        reply({ type: "ack", id, ok: true });
        return;
      }
      if (pendingFrames >= 16) {
        reply({ type: "rejected", id, reason: "inbox is busy" });
        return;
      }
      pendingFrames++;
      void (async () => {
        try {
          const valid = verifySession(targetSid);
          if (!valid) {
            reply({ type: "rejected", ...(id ? { id } : {}), reason: "OpenCode session is not currently bound in this directory" });
            return;
          }
          const reason = await deliver(id, content, targetSid);
          if (reason === undefined) reply({ type: "ack", ...(id ? { id } : {}), ok: true });
          else reply({ type: "rejected", ...(id ? { id } : {}), reason: `OpenCode did not accept the frame: ${reason}` });
        } finally {
          pendingFrames--;
        }
      })();
    };
    const processFrames = (flush: boolean) => {
      const parts = buf.split("\n");
      buf = flush ? "" : (parts.pop() ?? "");
      if (Buffer.byteLength(buf) > 1_048_576) {
        conn.destroy();
        return;
      }
      for (const line of parts) {
        if (Buffer.byteLength(line) > 1_048_576) {
          conn.destroy();
          return;
        }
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
        process.removeListener("exit", close);
        server.close();
        if (!isPipe) rmSync(path, { force: true });
      };
      process.once("exit", close);
      resolve(close);
    });
  });
}

// biome-ignore lint/suspicious/noExplicitAny: OpenCode 2.x plugin context provided at runtime
async function setup(ctx: any): Promise<() => Promise<void>> {
  const mcpReg = await ctx.mcp?.transform?.(
    (editor: { get(n: string): unknown; set(n: string, c: unknown): void }) => {
      if (!editor.get("open-agent-bridge")) editor.set("open-agent-bridge", MCP_ENTRY);
    },
  );

  // OpenCode 2.x exposes workspace path at `ctx.location.directory` (`ctx.directory` is undefined).
  const directory = resolveDirectory(ctx);
  const tracker = createSessionTracker(directory, (id) => ctx.session?.get?.({ sessionID: id }));

  const controller = new AbortController();
  let promptReg: { dispose?: () => Promise<void> | void } | undefined;
  try {
    promptReg = await ctx.session?.hook?.("prompt", (event: { sessionID: string }) =>
      tracker.observeLiveActivity(event.sessionID),
    );
  } catch {
    // Older hosts can still report ephemeral busy events.
  }
  const disposeBindings = async () => {
    tracker.dispose();
    controller.abort();
    await Promise.allSettled([promptReg, mcpReg].map(async (registration) => registration?.dispose?.()));
  };
  void (async () => {
    try {
      const stream = ctx.event?.subscribe?.({ signal: controller.signal });
      if (stream) {
        for await (const event of stream) {
          // Keep observing close/archive while a positive activity lookup is
          // still pending. A late lookup cannot re-admit a closed session.
          void tracker.ingestEvent(event);
        }
      }
    } catch {
      // stream closed on unload
    }
  })();

  const closeInbox = await listenHostInbox(
    directory,
    async (text, id) => {
      if (typeof ctx.session?.prompt === "function") {
        await ctx.session.prompt({ sessionID: id, text });
      } else if (typeof ctx.client?.session?.promptAsync === "function") {
        await ctx.client.session.promptAsync({ path: { id }, body: { parts: [{ type: "text", text }] } });
      } else {
        throw new Error("OpenCode context exposes neither ctx.session.prompt nor ctx.client.session.promptAsync");
      }
    },
    () => {
      const active = tracker.getActive();
      return { sessionId: active.sessionId, name: active.name, sessions: tracker.listSnapshot() };
    },
    (sessionId) => tracker.has(sessionId),
  ).catch(async (error) => {
    await disposeBindings();
    throw error;
  });

  return async () => {
    const disposal = disposeBindings();
    closeInbox();
    await disposal;
  };
}

export default {
  id: "open-agent-bridge",
  setup,
  // biome-ignore lint/suspicious/noExplicitAny: OpenCode 1.x fallback
  async server(input: { directory?: string; location?: { directory?: string }; client: any }) {
    const directory = resolveDirectory(input);
    const tracker = createSessionTracker(directory, async (id) => {
      const result = await input.client.session.get?.({ path: { id }, query: { directory } });
      return result?.data ?? result;
    });
    const closeInbox = await listenHostInbox(
      directory,
      async (text, id) => {
        await input.client.session.promptAsync({ path: { id }, body: { parts: [{ type: "text", text }] } });
      },
      () => {
        const active = tracker.getActive();
        return { sessionId: active.sessionId, name: active.name, sessions: tracker.listSnapshot() };
      },
      (sessionId) => tracker.has(sessionId),
    );
    return {
      event: async ({ event }: { event: unknown }) => {
        await tracker.ingestEvent(event);
      },
      "chat.message": ({ sessionID }: { sessionID: string }) => tracker.observeLiveActivity(sessionID),
      config: async (cfg: { mcp?: Record<string, unknown> }) => {
        cfg.mcp ??= {};
        cfg.mcp["open-agent-bridge"] ??= MCP_ENTRY;
      },
      dispose: () => {
        tracker.dispose();
        closeInbox();
      },
    };
  },
};
