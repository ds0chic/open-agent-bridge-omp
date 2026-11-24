/**
 * Codex native delivery through an explicit app-server endpoint.
 *
 * Delivery is addressed by the host-assigned *thread id*: the launch wrapper
 * (`oab codex start`) knows the thread it created, writes it to a binding file
 * keyed by the explicit WS endpoint, and the adapter reads that file. There is
 * no project-directory matching and no creation-time heuristic here — either
 * the exact thread answers `thread/read`, or delivery fails visibly.
 *
 * Codex 0.142 / 0.142.5 exposes `codex app-server --listen ws://IP:PORT` and
 * `codex --remote ws://…`, which works on Windows. The upstream daemon-control
 * socket assumes Unix (`ws+unix://`) and is deliberately not used.
 */

import { existsSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { WebSocket } from "ws";

interface RpcMessage {
  id?: number;
  method?: string;
  params?: Record<string, unknown>;
  result?: Record<string, unknown>;
  error?: { message?: string };
}

interface ThreadSummary {
  id: string;
  status?: { type?: string };
}

export interface CodexThreadDeliveryOptions {
  /** Explicit app-server WebSocket endpoint, e.g. ws://127.0.0.1:4500. */
  wsUrl: string;
  /** Host-assigned Codex thread id. Never guessed. */
  threadId: string;
  /** How long to wait for a busy thread to become idle. Default 60 s. */
  idleWaitMs?: number;
  /** How long the app-server gets to answer discovery. Default 10 s. */
  discoveryTimeoutMs?: number;
}

export interface CodexDeliveryResult {
  ok: boolean;
  detail: string;
  /** `accepted` = turn/start response received. `pre_native` = provably not
   *  submitted (discovery/rejection). `unknown` = submitted but the response
   *  was lost; the session may have received it. */
  kind: "accepted" | "pre_native" | "unknown";
}

/**
 * True when `codex --version` output names a release whose TUI can attach to a
 * standalone app-server daemon (≥ 0.162). Kept for diagnostics; exact delivery
 * through an explicit WS endpoint does not depend on it.
 */
export function codexSupportsDaemon(versionOutput: string | null | undefined): boolean {
  const m = /(\d+)\.(\d+)\.(\d+)/.exec(versionOutput ?? "");
  // ponytail: unknown version → assume modern; `oab codex start` covers older ones.
  if (!m) return true;
  const [major, minor, patch] = m.slice(1).map(Number);
  return major * 1e6 + minor * 1e3 + patch >= 162_000;
}

/** The daemon-control socket, or null when no Codex daemon is running. Kept
 *  for diagnostics only — Windows cannot use ws+unix. */
export function codexDaemonSocketPath(env: NodeJS.ProcessEnv = process.env): string | null {
  const home = env.CODEX_HOME ?? join(homedir(), ".codex");
  const path = join(home, "app-server-control", "app-server-control.sock");
  return existsSync(path) ? path : null;
}

/**
 * Start a turn with `content` on the exact Codex thread.
 *
 * Resolves `ok:false` with a human-readable reason when the endpoint is
 * unreachable, the thread is not loaded there, the thread stayed busy past
 * `idleWaitMs`, or `turn/start` was refused. Never throws. The caller must turn
 * a failure into an explicit delivery failure — not a pending reply.
 */
export function deliverViaCodexThread(
  content: string,
  options: CodexThreadDeliveryOptions,
): Promise<CodexDeliveryResult> {
  return new Promise((resolve) => {
    const ws = new WebSocket(options.wsUrl);
    const pending = new Map<number, (msg: RpcMessage) => void>();
    let nextId = 0;
    let started = false;
    let turnSubmitted = false;
    let settled = false;
    let discoveryTimer: NodeJS.Timeout | null = null;

    const done = (ok: boolean, detail: string, kind: CodexDeliveryResult["kind"]) => {
      if (settled) return;
      settled = true;
      if (discoveryTimer) clearTimeout(discoveryTimer);
      clearTimeout(idleTimer);
      try {
        ws.close();
      } catch {
        /* already closed */
      }
      resolve({ ok, detail, kind });
    };

    const idleTimer = setTimeout(
      () =>
        done(
          false,
          `Codex thread ${options.threadId} stayed busy past ${options.idleWaitMs ?? 60_000}ms`,
          turnSubmitted ? "unknown" : "pre_native",
        ),
      options.idleWaitMs ?? 60_000,
    );

    const call = (method: string, params: Record<string, unknown>) =>
      new Promise<RpcMessage>((res) => {
        const id = ++nextId;
        pending.set(id, res);
        ws.send(JSON.stringify({ id, method, params }));
      });

    const startTurn = async () => {
      if (started || settled) return;
      started = true;
      turnSubmitted = true;
      try {
        const response = await call("turn/start", {
          threadId: options.threadId,
          input: [{ type: "text", text: content }],
        });
        if (response.error) {
          done(
            false,
            `turn/start on thread ${options.threadId} was rejected: ${response.error.message ?? "unknown error"}`,
            "pre_native",
          );
        } else {
          done(true, `turn started on Codex thread ${options.threadId}`, "accepted");
        }
      } catch (err) {
        done(false, `turn/start failed: ${err instanceof Error ? err.message : String(err)}`, "unknown");
      }
    };

    ws.on("message", (raw) => {
      let msg: RpcMessage;
      try {
        msg = JSON.parse(String(raw)) as RpcMessage;
      } catch {
        return;
      }
      if (msg.id !== undefined) {
        pending.get(msg.id)?.(msg);
        pending.delete(msg.id);
        return;
      }
      const changed = msg.params?.threadId;
      const status = (msg.params?.status as { type?: string } | undefined)?.type;
      if (msg.method === "thread/status/changed" && changed === options.threadId && status === "idle") {
        void startTurn();
      }
    });
    ws.on("error", (err) =>
      done(false, `Codex app-server ${options.wsUrl} error: ${err.message}`, turnSubmitted ? "unknown" : "pre_native"),
    );
    ws.on("close", () =>
      done(
        false,
        `Codex app-server ${options.wsUrl} closed before the turn/start response`,
        turnSubmitted ? "unknown" : "pre_native",
      ),
    );
    ws.on("open", async () => {
      discoveryTimer = setTimeout(
        () => done(false, `Codex app-server ${options.wsUrl} did not answer discovery within ${options.discoveryTimeoutMs ?? 10_000}ms`, "pre_native"),
        options.discoveryTimeoutMs ?? 10_000,
      );
      try {
        await call("initialize", { clientInfo: { name: "open-agent-bridge", version: "0.1.0" } });
        ws.send(JSON.stringify({ method: "initialized" }));
        // `thread/read` on the exact id: a thread that is not loaded here cannot
        // receive the message, so the failure is reported instead of guessed.
        const read = await call("thread/read", { threadId: options.threadId });
        if (read.error) {
          done(
            false,
            `Codex thread ${options.threadId} is not available on ${options.wsUrl}: ${read.error.message ?? "not found"}`,
            "pre_native",
          );
          return;
        }
        if (discoveryTimer) {
          clearTimeout(discoveryTimer);
          discoveryTimer = null;
        }
        const thread = (read.result?.thread ?? read.result) as ThreadSummary | undefined;
        const status = thread?.status?.type;
        if (status === "idle") await startTurn();
        // active → wait for thread/status/changed idle (the idle timer bounds it).
        // Unknown status → attempt the turn; turn/start decides.
        else if (status !== "active") await startTurn();
      } catch (err) {
        done(false, `Codex discovery failed: ${err instanceof Error ? err.message : String(err)}`, "pre_native");
      }
    });
  });
}
