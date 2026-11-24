/**
 * Host inbox sockets — native delivery for agents whose "start a turn" API only
 * exists inside their own process: an OpenCode plugin, an OMP
 * extension, an Antigravity sidecar.
 *
 * That in-host component listens on a socket named after the agent's pid. The
 * MCP adapter is a child of the same agent, so it finds the socket from
 * `process.ppid` and writes the same NDJSON frames it writes to Claude Code's
 * inbox socket (`{"type":"user","message":{"role":"user","content":...}}`).
 * The adapter keeps routing, the identity wall and acks; the host component
 * only turns a frame into a turn.
 *
 * POSIX: a Unix domain socket under `$XDG_RUNTIME_DIR/open-agent-bridge/` (or
 * `tmpdir()`), directory 0700 and socket 0600, so only the same user can write.
 * Windows has no Unix domain sockets in Node (a path there fails with EACCES),
 * so both sides use a named pipe instead; the default pipe DACL already limits
 * access to the creating user.
 *
 * Standalone copies of `listenHostInbox` live in the OpenCode plugin and the
 * OMP extension (both are installed as single files) — keep them in sync.
 */

import { createHash } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, readdirSync, rmSync } from "node:fs";
import { createConnection, createServer, type Server } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

const WIN_PIPE_PREFIX = "\\\\.\\pipe\\";

/**
 * `inbox-<pid>.sock` (or the `open-agent-bridge-inbox-<pid>` named pipe on
 * Windows), or with `-<dirhash>` when one host process serves several projects
 * (OpenCode 2's server runs a plugin instance per directory) — the adapter
 * knows its directory, so it can compute either.
 */
export function hostInboxSocketPath(
  hostPid: number,
  env: NodeJS.ProcessEnv = process.env,
  directory?: string,
): string {
  const scope = directory ? `-${createHash("sha256").update(directory).digest("hex").slice(0, 12)}` : "";
  if (process.platform === "win32") return `${WIN_PIPE_PREFIX}open-agent-bridge-inbox-${hostPid}${scope}`;
  return join(env.XDG_RUNTIME_DIR || tmpdir(), "open-agent-bridge", `inbox-${hostPid}${scope}.sock`);
}

/** Whether an in-host component currently listens on `path`. Named pipes are
 *  not filesystem entries, so they are probed through the pipe namespace. */
function hostInboxAvailable(path: string): boolean {
  if (!path.startsWith(WIN_PIPE_PREFIX)) return existsSync(path);
  try {
    return readdirSync(WIN_PIPE_PREFIX).includes(path.slice(WIN_PIPE_PREFIX.length));
  } catch {
    return false;
  }
}

/** The inbox socket the parent agent's in-host component opened for `directory`, if any. */
export function parentHostInboxSocket(env: NodeJS.ProcessEnv = process.env, directory?: string): string | null {
  for (const path of [
    ...(directory ? [hostInboxSocketPath(process.ppid, env, directory)] : []),
    hostInboxSocketPath(process.ppid, env),
  ]) {
    if (hostInboxAvailable(path)) return path;
  }
  return null;
}

export interface HostInboxDeliveryOptions {
  socketPath: string;
  /** Channel message id, echoed by the host so duplicates dedupe. */
  id?: string;
  /** Exact native session the message is addressed to. The host rejects the
   *  frame when its live session no longer matches. */
  sessionId?: string;
  timeoutMs?: number;
}

export interface HostInboxDeliveryResult {
  ok: boolean;
  detail: string;
  /** `pre_native` = the frame was never accepted (or was explicitly rejected).
   *  `unknown` = written, but no ack arrived; a turn may have started. */
  kind: "accepted" | "pre_native" | "unknown";
}

/**
 * Deliver a turn to a host inbox socket and wait for the in-host component to
 * confirm it accepted the frame for the session it is currently running.
 *
 * Unlike the fire-and-forget write used for Claude Code, this requires an ack:
 * "the socket was open" is not proof that the session still exists, and a
 * message must not be acknowledged when it would never become a turn.
 */
export function deliverViaHostInbox(
  content: string,
  options: HostInboxDeliveryOptions,
): Promise<HostInboxDeliveryResult> {
  return new Promise((resolve) => {
    let settled = false;
    let wrote = false;
    let buffer = "";
    const socket = createConnection(options.socketPath);
    const done = (ok: boolean, detail: string, kind: HostInboxDeliveryResult["kind"]) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      resolve({ ok, detail, kind });
    };
    const timer = setTimeout(
      () =>
        done(
          false,
          `no acknowledgement from the host session within ${options.timeoutMs ?? 5_000}ms`,
          wrote ? "unknown" : "pre_native",
        ),
      options.timeoutMs ?? 5_000,
    );

    socket.on("connect", () => {
      const frame = {
        type: "user",
        ...(options.id ? { id: options.id } : {}),
        ...(options.sessionId ? { sessionId: options.sessionId } : {}),
        message: { role: "user", content },
      };
      // Do not half-close yet: the host answers with an ack on the same
      // connection (Windows pipes fail the ack write after a FIN).
      wrote = true;
      socket.write(`${JSON.stringify(frame)}\n`, () => {});
    });
    socket.on("data", (chunk) => {
      buffer += chunk.toString("utf8");
      for (const line of buffer.split("\n")) {
        if (!line.trim()) continue;
        try {
          const frame = JSON.parse(line) as { type?: string; id?: string; ok?: boolean; reason?: string };
          if (frame.id !== undefined && options.id !== undefined && frame.id !== options.id) continue;
          if (frame.type === "ack" && frame.ok !== false)
            done(true, "turn accepted by the live session", "accepted");
          else if (frame.type === "rejected")
            done(false, frame.reason ?? "host session rejected the frame", "pre_native");
        } catch {
          // not a frame — ignore
        }
      }
    });
    socket.on("error", (err) =>
      done(false, `inbox socket error: ${err.message}`, wrote ? "unknown" : "pre_native"),
    );
    socket.on("close", () =>
      done(false, "host closed the inbox socket before acknowledging", wrote ? "unknown" : "pre_native"),
    );
  });
}

/**
 * Listen on the inbox socket of `hostPid` and call `onMessage` with the content
 * of every `user` frame. `onMessage` starts the turn; it may be async, and the
 * frame is acknowledged only after it resolves (a throw/rejection is answered
 * with `rejected`). Returns a close function that also removes the socket.
 */
export function listenHostInbox(
  hostPid: number,
  onMessage: (content: string) => unknown,
  env: NodeJS.ProcessEnv = process.env,
  getSessionId?: () => string | null | undefined,
): Promise<() => void> {
  const path = hostInboxSocketPath(hostPid, env);
  const isPipe = path.startsWith(WIN_PIPE_PREFIX);
  if (!isPipe) {
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
    rmSync(path, { force: true }); // a previous run of the same pid cannot still be listening
  }
  // Only ids the host actually accepted are remembered; a rejected attempt must
  // stay retryable. In-flight attempts coalesce concurrent duplicates, so two
  // adapters (or a sync replay) still start one turn.
  const accepted = new Set<string>();
  const inflight = new Map<string, Promise<string | undefined>>();
  const server: Server = createServer((conn) => {
    let buf = "";
    conn.setEncoding("utf8");
    // The peer may close immediately after writing (legacy fire-and-forget
    // callers); never let an ack write crash the host process.
    conn.on("error", () => {});
    const reply = (frame: Record<string, unknown>) => {
      if (conn.destroyed || !conn.writable) return;
      conn.write(`${JSON.stringify(frame)}\n`, () => {});
    };
    /** Start the turn and answer with the rejection reason, or undefined when
     *  the host accepted it. An accepted id is remembered only at this point,
     *  so "the socket was open" never counts as delivery. */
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
      let frame: { type?: string; id?: string; sessionId?: string; message?: { content?: unknown } };
      try {
        frame = JSON.parse(line) as typeof frame;
      } catch {
        return; // not a frame — ignore
      }
      if (frame.type !== "user" || typeof frame.message?.content !== "string") return;
      const id = frame.id;
      // Exact addressing: a frame written for another native session must
      // never start a turn here (a /new, /branch or /resume switched it).
      const expected = getSessionId?.();
      if (frame.sessionId !== undefined && expected !== undefined && frame.sessionId !== expected) {
        reply({
          type: "rejected",
          ...(id ? { id } : {}),
          reason: `frame targets session ${frame.sessionId}; live session is ${expected}`,
        });
        return;
      }
      if (id && accepted.has(id)) {
        reply({ type: "ack", id, ok: true, ...(expected ? { sessionId: expected } : {}) });
        return;
      }
      void deliver(id, frame.message.content).then((reason) => {
        if (reason === undefined) {
          reply({ type: "ack", ...(id ? { id } : {}), ok: true, ...(expected ? { sessionId: expected } : {}) });
        } else {
          reply({ type: "rejected", ...(id ? { id } : {}), reason: `host session did not accept the frame: ${reason}` });
        }
      });
    };
    const processFrames = (flush: boolean) => {
      const parts = buf.split("\n");
      // Keep the trailing partial frame unless the peer is done writing.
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
