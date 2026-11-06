/**
 * Host inbox sockets — native delivery for agents whose "start a turn" API only
 * exists inside their own process: an OpenCode plugin, a pi extension, an OMP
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
 * Standalone copies of `listenHostInbox` live in the OpenCode plugin, the pi
 * extension and the OMP extension (all are installed as single files) — keep
 * them in sync.
 */

import { createHash } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, readdirSync, rmSync } from "node:fs";
import { createServer, type Server } from "node:net";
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

/**
 * Listen on the inbox socket of `hostPid` and call `onMessage` with the content
 * of every `user` frame. Returns a close function that also removes the socket.
 */
export function listenHostInbox(
  hostPid: number,
  onMessage: (content: string) => void,
  env: NodeJS.ProcessEnv = process.env,
): Promise<() => void> {
  const path = hostInboxSocketPath(hostPid, env);
  const isPipe = path.startsWith(WIN_PIPE_PREFIX);
  if (!isPipe) {
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
    rmSync(path, { force: true }); // a previous run of the same pid cannot still be listening
  }
  const seen = new Set<string>();
  const server: Server = createServer((conn) => {
    let buf = "";
    conn.setEncoding("utf8");
    conn.on("data", (chunk) => {
      buf += chunk;
    });
    conn.on("end", () => {
      for (const line of buf.split("\n")) {
        if (!line.trim()) continue;
        try {
          const frame = JSON.parse(line) as { type?: string; id?: string; message?: { content?: unknown } };
          if (frame.type !== "user" || typeof frame.message?.content !== "string") continue;
          // Two adapters in one agent (an old MCP entry next to the plugin's) or a
          // registry replay write the same message twice; start its turn once.
          if (frame.id) {
            if (seen.has(frame.id)) continue;
            seen.add(frame.id);
            if (seen.size > 500) seen.delete(seen.values().next().value as string);
          }
          onMessage(frame.message.content);
        } catch {
          // not a frame — ignore
        }
      }
    });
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
