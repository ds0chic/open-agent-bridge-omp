/**
 * open-agent-bridge extension for OMP (oh-my-pi coding agent).
 *
 * Installed as a single file by `oab omp install-extension` (or `oab init
 * --client omp`) into ~/.omp/agent/extensions/ or a project's .omp/extensions/.
 * OMP loads .ts directly; there is no build step and no npm dependency.
 *
 * OMP has no extension API to register an MCP server, and its MCP client ignores
 * `notifications/*`, so the two halves of the bridge are installed separately:
 *
 * 1. `oab omp install-extension` writes the MCP server entry to the OMP MCP
 *    config (.omp/mcp.json, or ~/.omp/agent/mcp.json) — that is where the
 *    model gets list_agents / message_client_session / channel_inbox / reply.
 * 2. This file opens the OMP process's host inbox socket. The MCP adapter is
 *    OMP's child: it writes each incoming channel message there, already wrapped
 *    with the reply template, and this extension starts a turn with it — queued
 *    behind any work in progress (`followUp`), the way Claude Code queues peer
 *    messages. Routing, the identity wall and acks all stay in the adapter.
 */

import { chmodSync, mkdirSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

/** The slice of OMP's ExtensionAPI this file uses (OMP passes the real one). */
interface OmpExtensionApi {
  on(event: "session_start" | "session_shutdown", handler: () => unknown): unknown;
  sendMessage(
    message: { customType: string; content: string; display: boolean },
    options?: { triggerTurn?: boolean; deliverAs?: "steer" | "followUp" | "nextTurn" },
  ): void;
}

const WIN_PIPE_PREFIX = "\\\\.\\pipe\\";

// Keep in sync with src/client/host-inbox-socket.ts (this file is installed standalone).
function hostInboxSocketPath(hostPid: number): string {
  if (process.platform === "win32") return `${WIN_PIPE_PREFIX}open-agent-bridge-inbox-${hostPid}`;
  return join(process.env.XDG_RUNTIME_DIR || tmpdir(), "open-agent-bridge", `inbox-${hostPid}.sock`);
}

function bindHostInbox(hostPid: number, onMessage: (content: string) => void): Promise<() => void> {
  const path = hostInboxSocketPath(hostPid);
  const isPipe = path.startsWith(WIN_PIPE_PREFIX);
  if (!isPipe) {
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
    rmSync(path, { force: true });
  }
  const seen = new Set<string>();
  const server = createServer((conn) => {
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
          // Two adapters in one agent (an old MCP entry next to a plugin's) or a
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

/** A named pipe outlives `server.close()` for a moment, so a reload can see
 *  EADDRINUSE; retry briefly instead of leaving the session without an inbox. */
async function listenHostInbox(hostPid: number, onMessage: (content: string) => void): Promise<() => void> {
  for (let attempt = 0; ; attempt++) {
    try {
      return await bindHostInbox(hostPid, onMessage);
    } catch (err) {
      if (attempt >= 4 || (err as NodeJS.ErrnoException).code !== "EADDRINUSE") throw err;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  }
}

export default function openAgentBridge(pi: OmpExtensionApi): void {
  let close: (() => void) | null = null;
  pi.on("session_start", async () => {
    close?.(); // /reload, /new and /resume fire shutdown → start; never leave two listeners
    close = null;
    try {
      close = await listenHostInbox(process.pid, (content) =>
        pi.sendMessage(
          { customType: "open-agent-bridge", content, display: true },
          { triggerTurn: true, deliverAs: "followUp" },
        ),
      );
    } catch (err) {
      // The adapter keeps the message pending and retries; say why delivery is off.
      console.error(`[open-agent-bridge] could not open the OMP inbox socket: ${String(err)}`);
    }
  });
  pi.on("session_shutdown", () => {
    close?.();
    close = null;
  });
}
