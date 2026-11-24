/**
 * Claude Code native inbox-socket delivery (cross-session messaging, CC ≥ 2.1.224).
 *
 * Every Claude Code session with cross-session messaging binds a Unix inbox
 * socket and exports its path + auth token to child processes as
 * `CLAUDE_CODE_MESSAGING_SOCKET` / `CLAUDE_CODE_MESSAGING_TOKEN`. The MCP
 * adapter is spawned by the session itself, so it inherits both (verified
 * empirically against CC 2.1.231 on Linux).
 *
 * The wire protocol is newline-delimited JSON, documented by Claude Code's own
 * startup log line:
 *
 *   {"type":"auth","token":"<CLAUDE_CODE_MESSAGING_TOKEN>"}
 *   {"type":"user","message":{"role":"user","content":"..."}}
 *
 * A `user` frame injected this way starts a real turn in the live session —
 * even when it is idle — which is strictly more reliable than the
 * `notifications/claude/channel` MCP notification (only read when Claude
 * happens to look at it). The auth token marks the write as coming from the
 * session's own child, so Claude Code delivers it under the own-child rules
 * on every platform, including bypassPermissions sessions.
 */

import { createConnection } from "node:net";

export interface ClaudeInboxSocketOptions {
  socketPath?: string;
  token?: string;
  timeoutMs?: number;
  /** Channel message id, sent only to host inbox sockets so duplicate writes dedupe. */
  id?: string;
}

/**
 * True when `claude --version` output names a release with cross-session
 * messaging (≥ 2.1.224), i.e. one that does not need the legacy
 * `--dangerously-load-development-channels` flag for push delivery.
 */
export function claudeSupportsInboxSocket(versionOutput: string | null | undefined): boolean {
  const m = /(\d+)\.(\d+)\.(\d+)/.exec(versionOutput ?? "");
  // ponytail: unknown version → assume modern; `oab claude --legacy-channels` forces the old path.
  if (!m) return true;
  const [major, minor, patch] = m.slice(1).map(Number);
  return major * 1e6 + minor * 1e3 + patch >= 2_001_224;
}

/** True when this process inherited a Claude Code inbox socket. */
export function claudeInboxSocketAvailable(env: NodeJS.ProcessEnv = process.env): boolean {
  return Boolean(env.CLAUDE_CODE_MESSAGING_SOCKET);
}

/**
 * True when two inbox-socket selectors address the same session socket.
 *
 * The NDJSON `user` frame carries no recipient id, so the socket is the only
 * recipient selector the protocol has. Windows pipe names are
 * case-insensitive and may be written with or without the `\\.\pipe\` prefix,
 * so the session-unique final segment (`cc-msg-…`) decides; POSIX paths are
 * compared verbatim.
 */
export function sameClaudeInboxSocket(
  a: string | undefined,
  b: string | undefined,
  platform: NodeJS.Platform = process.platform,
): boolean {
  if (!a || !b) return false;
  const left = a.replace(/\0+$/, "").trim();
  const right = b.replace(/\0+$/, "").trim();
  if (left.length === 0 || right.length === 0) return false;
  if (platform !== "win32") return left === right;
  if (left.toLowerCase() === right.toLowerCase()) return true;
  // The session-unique pipe segment (cc-msg-…) decides, independent of the
  // `\\.\pipe\` namespace prefix a caller may add.
  const leftSegment = left.toLowerCase().replace(/\\+$/, "").split("\\").pop() ?? "";
  const rightSegment = right.toLowerCase().replace(/\\+$/, "").split("\\").pop() ?? "";
  return leftSegment === rightSegment;
}

/**
 * Inject `content` as a fresh user turn into the owning Claude Code session.
 * Resolves `true` when both frames were written and the connection closed
 * cleanly; `false` on any failure (missing socket, connect error, timeout) so
 * the caller can fall back to MCP-notification delivery. Never throws.
 *
 * The same NDJSON frames feed the host inbox sockets of OpenCode, OMP and
 * Antigravity (host-inbox-socket.ts). With an explicit `socketPath` the token
 * comes only from `options`: an inherited Claude Code token must never be
 * written to another agent's socket.
 */
export function deliverViaClaudeInboxSocket(
  content: string,
  options: ClaudeInboxSocketOptions = {},
): Promise<boolean> {
  const socketPath = options.socketPath ?? process.env.CLAUDE_CODE_MESSAGING_SOCKET;
  const token = options.socketPath ? options.token : (options.token ?? process.env.CLAUDE_CODE_MESSAGING_TOKEN);
  if (!socketPath) return Promise.resolve(false);

  return new Promise((resolve) => {
    let settled = false;
    const done = (ok: boolean) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      resolve(ok);
    };

    // ponytail: 3s flat timeout — local UDS either answers instantly or never.
    const timer = setTimeout(() => done(false), options.timeoutMs ?? 3_000);

    const socket = createConnection(socketPath, () => {
      const frames =
        (token ? `${JSON.stringify({ type: "auth", token })}\n` : "") +
        `${JSON.stringify({ type: "user", ...(options.id ? { id: options.id } : {}), message: { role: "user", content } })}\n`;
      socket.end(frames, () => done(true));
    });
    socket.on("error", () => done(false));
  });
}
