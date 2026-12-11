/**
 * open-agent-bridge V2 thin plugin for OpenCode (2.x native `setup(ctx)` and 1.x `server(input)` fallback).
 * Supports `user`, `ping`, and `rebind` frames on the per-directory host inbox socket,
 * directory-scoped event isolation, startup session discovery, and multi-session coexistence.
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
const STARTUP_SEED_MAX = 4;
const STARTUP_RECENT_WINDOW_MS = 2 * 60 * 60 * 1000;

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

function createSessionTracker(directory: string) {
  const dirKey = normDir(directory);
  const sessions = new Map<string, TrackedSession>();
  let activeId: string | undefined;

  const prune = () => {
    if (sessions.size <= MAX_TRACKED_SESSIONS) return;
    const sorted = [...sessions.values()].sort((a, b) => b.updatedAt - a.updatedAt);
    for (const s of sorted.slice(MAX_TRACKED_SESSIONS)) {
      if (s.id !== activeId) sessions.delete(s.id);
    }
  };

  const touch = (id: string | undefined, title?: string, makeActive = true, updatedAt?: number) => {
    if (!id || typeof id !== "string") return;
    const prev = sessions.get(id);
    const cleanTitle = typeof title === "string" && title.trim() ? title.trim() : prev?.title;
    const ts = typeof updatedAt === "number" && Number.isFinite(updatedAt) ? updatedAt : Date.now();
    sessions.set(id, { id, title: cleanTitle, updatedAt: Math.max(ts, prev?.updatedAt ?? 0) });
    if (makeActive || !activeId) activeId = id;
    prune();
  };

  const remove = (id: string | undefined) => {
    if (!id) return;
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

  // biome-ignore lint/suspicious/noExplicitAny: OpenCode event shapes differ between versions
  const ingestEvent = (event: any) => {
    if (!event || typeof event !== "object") return;
    const evDir = event?.location?.directory ?? event?.properties?.directory ?? event?.data?.directory;
    if (typeof evDir === "string" && evDir && normDir(evDir) !== dirKey) return;

    const evType = String(event?.type ?? "");
    const p = event?.properties ?? event?.data ?? event;
    const info = p?.info ?? p?.session;
    // Skip subagent child sessions so background subagents never hijack top-level sessions
    if (info?.parentID || p?.parentID) return;

    const sid: string | undefined =
      p?.sessionID ??
      p?.part?.sessionID ??
      p?.message?.sessionID ??
      (evType.startsWith("session.") ? info?.id ?? p?.id : undefined);

    if (typeof sid !== "string" || !sid) return;

    if (evType === "session.deleted" || evType === "session.removed" || info?.time?.archived || p?.archived === true) {
      remove(sid);
      return;
    }

    const title = info?.title ?? p?.title;
    touch(sid, title, true);
  };

  // biome-ignore lint/suspicious/noExplicitAny: OpenCode v2 session.list returns { data: Session[] } or Session[]
  const seedFromList = (listed: any) => {
    const items = Array.isArray(listed) ? listed : Array.isArray(listed?.data) ? listed.data : [];
    const now = Date.now();
    const normTs = (s: any): number => {
      const raw = Number(s?.time?.updated ?? s?.time?.created ?? 0);
      if (!Number.isFinite(raw) || raw <= 0) return 0;
      return raw < 1e12 ? raw * 1000 : raw;
    };
    const sorted = [...items]
      .filter((s) => s && typeof s.id === "string" && !s.parentID && !s.time?.archived && !s.archived)
      .filter((s) => {
        const sDir = s?.location?.directory ?? s?.directory;
        return !sDir || normDir(sDir) === dirKey;
      })
      .map((s) => ({ s, ts: normTs(s) }))
      .sort((a, b) => b.ts - a.ts);

    const selected = sorted.filter(
      (entry, idx) => idx === 0 || (idx < STARTUP_SEED_MAX && entry.ts > 0 && now - entry.ts <= STARTUP_RECENT_WINDOW_MS),
    );

    for (let i = selected.length - 1; i >= 0; i--) {
      const { s, ts } = selected[i];
      touch(s.id, s.title, i === 0, ts || now);
    }
  };

  return { dirKey, touch, remove, listSnapshot, getActive, has, ingestEvent, seedFromList };
}

function listenHostInbox(
  directory: string,
  onMessage: (content: string, sessionId: string) => unknown,
  getSnapshot: () => { sessionId?: string; name?: string; sessions: Array<{ sessionId: string; name?: string }> },
  verifySession: (sessionId: string) => Promise<boolean>,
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
          const valid = await verifySession(targetSid);
          if (!valid) {
            reply({ type: "rejected", ...(id ? { id } : {}), reason: "OpenCode session changed or not in directory" });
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
  const tracker = createSessionTracker(directory);

  // Immediately discover existing sessions in this directory on startup (no need to wait for first turn).
  try {
    const listed = await ctx.session?.list?.({ directory, limit: MAX_TRACKED_SESSIONS });
    tracker.seedFromList(listed);
  } catch {
    // Older/minimal hosts may not expose session.list at setup time
  }

  const controller = new AbortController();
  void (async () => {
    try {
      const stream = ctx.event?.subscribe?.({ signal: controller.signal });
      if (stream) {
        for await (const event of stream) tracker.ingestEvent(event);
      }
    } catch {
      // stream closed on unload
    }
  })();

  const verifySession = async (sessionId: string): Promise<boolean> => {
    if (tracker.has(sessionId)) return true;
    if (typeof ctx.session?.get === "function") {
      try {
        const info = await ctx.session.get({ sessionID: sessionId });
        if (!info || info.time?.archived || info.archived) return false;
        const sDir = info?.location?.directory ?? info?.directory;
        if (sDir && normDir(sDir) !== tracker.dirKey) return false;
        tracker.touch(sessionId, info.title, false);
        return true;
      } catch {
        return false;
      }
    }
    return tracker.getActive().sessionId === sessionId;
  };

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
    verifySession,
  );

  return async () => {
    controller.abort();
    closeInbox();
    try {
      await mcpReg?.dispose?.();
    } catch {
      // ignore dispose errors on shutdown
    }
  };
}

export default {
  id: "open-agent-bridge",
  setup,
  // biome-ignore lint/suspicious/noExplicitAny: OpenCode 1.x fallback
  async server(input: { directory?: string; location?: { directory?: string }; client: any }) {
    const directory = resolveDirectory(input);
    const tracker = createSessionTracker(directory);
    const closeInbox = await listenHostInbox(
      directory,
      async (text, id) => {
        await input.client.session.promptAsync({ path: { id }, body: { parts: [{ type: "text", text }] } });
      },
      () => {
        const active = tracker.getActive();
        return { sessionId: active.sessionId, name: active.name, sessions: tracker.listSnapshot() };
      },
      async (sessionId) => tracker.has(sessionId) || tracker.getActive().sessionId === sessionId,
    );
    return {
      event: async ({ event }: { event: unknown }) => {
        tracker.ingestEvent(event);
      },
      config: async (cfg: { mcp?: Record<string, unknown> }) => {
        cfg.mcp ??= {};
        cfg.mcp["open-agent-bridge"] ??= MCP_ENTRY;
      },
      dispose: closeInbox,
    };
  },
};
