/**
 * open-agent-bridge V4 thin plugin for OpenCode (2.x native `setup(ctx)` and 1.x `server(input)` fallback).
 * Supports `user`, `ping`, and `rebind` frames on the per-directory host inbox socket,
 * directory-scoped live activity tracking, and multi-session coexistence.
 */

import { createHash } from "node:crypto";
import { chmodSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { homedir, tmpdir } from "node:os";
import { dirname, join } from "node:path";

// Forward routing only. Explicit setup arguments still take precedence.
const routingEnv: Record<string, string> = {};
for (const key of ["AGENT_BRIDGE_IDENTITY", "OAB_PROFILE", "OAB_BACKEND_URL", "OAB_PORT",
  "AGENT_BRIDGE_STATE_DIR", "XDG_RUNTIME_DIR"]) {
  const value = process.env[key];
  if (value?.trim()) routingEnv[key] = value;
}
const MCP_ENTRY = {
  type: "local",
  command: ["oab", "mcp", "start"],
  ...(Object.keys(routingEnv).length ? { environment: routingEnv } : {}),
};

const WIN_PIPE_PREFIX = "\\\\.\\pipe\\";
const MAX_TRACKED_SESSIONS = 24;

// Match the Rust connector's profile, including an explicit setup override.
// The marker is an edge only: no session, message or credential is stored.
function runtime() {
  const flag = MCP_ENTRY.command.indexOf("--profile");
  const selected = MCP_ENTRY.command.find((arg) => arg.startsWith("--profile="))?.slice("--profile=".length);
  const raw = selected ?? (flag < 0 ? process.env.OAB_PROFILE : MCP_ENTRY.command[flag + 1]) ?? "default";
  if (!/^[a-zA-Z0-9_-]{1,32}$/.test(raw)) throw new Error("Invalid OAB profile");
  const profile = raw.toLowerCase();
  if (/^(con|aux|prn|nul|com[1-9]|lpt[1-9])$/.test(profile)) throw new Error("Reserved OAB profile");
  const base = process.env.AGENT_BRIDGE_STATE_DIR || join(homedir(), ".open-agent-bridge");
  const directory = profile !== "default"
    ? join(base, "profiles", profile, "run")
    : process.env.XDG_RUNTIME_DIR
      ? join(process.env.XDG_RUNTIME_DIR, "open-agent-bridge")
      : process.platform === "win32" && process.env.LOCALAPPDATA
        ? join(process.env.LOCALAPPDATA, "open-agent-bridge", "run")
        : join(tmpdir(), "open-agent-bridge");
  const pipePrefix = profile !== "default"
    ? 'open-agent-bridge-profile-' + profile + '-inbox-'
    : "open-agent-bridge-inbox-";
  return { directory, pipePrefix };
}

const BINDING_NOTIFY_DEBOUNCE_MS = 120;
let bindingNotifyTimer: ReturnType<typeof setTimeout> | undefined;

function writeBindingNotify() {
  try {
    const marker = join(runtime().directory, "events", `opencode-${process.pid}`, "notify");
    mkdirSync(dirname(marker), { recursive: true, mode: 0o700 });
    writeFileSync(marker, `${Date.now()}\n`, { mode: 0o600 });
  } catch {
    // A tool call or a WS reconnect also resolves the exact host binding.
  }
}

function flushBindingChange() {
  if (bindingNotifyTimer !== undefined) {
    clearTimeout(bindingNotifyTimer);
    bindingNotifyTimer = undefined;
  }
  writeBindingNotify();
}

function signalBindingChange() {
  if (bindingNotifyTimer !== undefined) clearTimeout(bindingNotifyTimer);
  bindingNotifyTimer = setTimeout(() => {
    bindingNotifyTimer = undefined;
    writeBindingNotify();
  }, BINDING_NOTIFY_DEBOUNCE_MS);
  bindingNotifyTimer.unref?.();
}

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
    const changed = !prev || prev.title !== cleanTitle || id !== activeId;
    activeId = id;
    prune();
    if (changed) signalBindingChange();
  };

  const remove = (id: string | undefined) => {
    if (!id) return;
    pending.delete(id);
    if (!sessions.delete(id)) return;
    signalBindingChange();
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
      if (typeof title === "string" && sessions.get(sid)!.title !== (title.trim() || undefined)) {
        sessions.get(sid)!.title = title.trim() || undefined;
        signalBindingChange();
      }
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
      ? `${WIN_PIPE_PREFIX}${runtime().pipePrefix}${process.pid}-${scope}`
      : join(runtime().directory, `inbox-${process.pid}-${scope}.sock`);
  const isPipe = path.startsWith(WIN_PIPE_PREFIX);
  if (!isPipe) {
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
    rmSync(path, { force: true });
  }
  type Outcome = "accepted" | "stale" | "unknown";
  const settled = new Map<string, { digest: string; result: Outcome }>();
  const inflight = new Map<string, { digest: string; promise: Promise<Outcome> }>();
  const deliver = (key: string, digest: string, content: string, sessionId: string): Promise<Outcome> => {
    // Install the claim before a synchronous native exception or reentrant
    // delivery. Revalidate after deferral and immediately before the callback.
    const promise = Promise.resolve().then(async (): Promise<Outcome> => {
      let result: Outcome;
      if (!verifySession(sessionId)) {
        result = "stale";
      } else {
        try {
          await onMessage(content, sessionId);
          result = "accepted";
        } catch {
          // The prompt may already have been accepted. Do not replay it.
          result = "unknown";
        }
      }
      settled.set(key, { digest, result });
      if (settled.size > 500) settled.delete(settled.keys().next().value as string);
      inflight.delete(key);
      return result;
    });
    inflight.set(key, { digest, promise });
    return promise;
  };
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
      const sessionId = frame.sessionId;
      const content = frame.message.content;
      const reject = (code: string) => reply({
        type: "rejected", ok: false, id, sessionId, phase: "pre_native", code,
      });
      if (typeof id !== "string" || !id || typeof sessionId !== "string" || !sessionId) {
        reject("binding_not_current");
        return;
      }
      const key = JSON.stringify([sessionId, id]);
      const digest = createHash("sha256").update(content).digest("hex");
      const finish = (outcome: Outcome) => {
        if (outcome === "stale") reject("binding_not_current");
        else if (outcome === "accepted") reply({ type: "ack", id, sessionId, ok: true });
        else reply({ type: "unknown", id, sessionId, ok: false, reason: "Native handoff unconfirmed" });
      };
      const previous = settled.get(key);
      if (previous) {
        finish(previous.digest === digest ? previous.result : "unknown");
        return;
      }
      const pending = inflight.get(key);
      if (pending) {
        // A conflicting frame or a saturated duplicate wait is not proof of
        // pre-native failure: the original prompt is already in progress.
        if (pendingFrames >= 16 || pending.digest !== digest) {
          finish("unknown");
          return;
        }
      } else if (!verifySession(sessionId)) {
        reject("binding_not_current");
        return;
      } else if (pendingFrames >= 16 || inflight.size >= 16) {
        reject("inbox_busy");
        return;
      }
      pendingFrames++;
      const attempt = pending?.promise ?? deliver(key, digest, content, sessionId);
      void attempt.then(finish).finally(() => { pendingFrames--; });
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
      flushBindingChange();
      const close = () => {
        process.removeListener("exit", close);
        server.close();
        if (!isPipe) rmSync(path, { force: true });
        flushBindingChange();
      };
      process.once("exit", close);
      resolve(close);
    });
  });
}

// Some OpenCode SDK builds resolve with an error object instead of throwing.
function checkPromptResult(value: unknown) {
  if (value && typeof value === "object" && ("error" in value && value.error != null
    || "ok" in value && value.ok === false)) {
    throw new Error("OpenCode did not confirm the prompt");
  }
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
        checkPromptResult(await ctx.session.prompt({ sessionID: id, text }));
      } else if (typeof ctx.client?.session?.promptAsync === "function") {
        checkPromptResult(await ctx.client.session.promptAsync({ path: { id }, body: { parts: [{ type: "text", text }] } }));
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
        checkPromptResult(await input.client.session.promptAsync({ path: { id }, body: { parts: [{ type: "text", text }] } }));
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
