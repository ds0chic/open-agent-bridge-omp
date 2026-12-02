/**
 * Grok Build delivery: a new turn in the live session through Grok's leader.
 *
 * Grok runs every stdio MCP server per session and passes `GROK_SESSION_ID`,
 * so the adapter knows its exact session. Starting a turn needs the agent that
 * holds that session. With `[cli] use_leader = true` one leader process
 * (`grok agent leader`) hosts the sessions of every attached client (TUI, IDE,
 * desktop) and is the parent of their MCP servers. A second client sending
 * `session/prompt` for the session id is queued by the session itself (FIFO
 * behind a running turn) and fanned out to every subscriber, so the TUI shows
 * the prompt and the turn.
 *
 * Without leader mode the session lives inside its own `grok` process and has
 * no inbound channel; delivery then fails visibly instead of starting a second
 * agent on the same session file.
 */
import { spawn } from "node:child_process";
import { readdirSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";

export function grokHome(env: NodeJS.ProcessEnv = process.env): string {
  return env.GROK_HOME || join(homedir(), ".grok");
}

/** True when `hostPid` is a running leader: a `leader*.lock` names it. The lock
 *  is written by the process holding it, so a match proves leader mode for the
 *  MCP server that `hostPid` spawned. */
export function isGrokLeader(hostPid: number, env: NodeJS.ProcessEnv = process.env): boolean {
  const home = grokHome(env);
  return readdirSync(home)
    .filter((name) => name.startsWith("leader") && name.endsWith(".lock"))
    .some((name) => readFileSync(join(home, name), "utf8").trim() === String(hostPid));
}

const QUEUE_CHANGED = "_x.ai/queue/changed";

/** Whether a `_x.ai/queue/changed` payload holds `text`, running or waiting. */
function queues(params: { runningText?: string; entries?: Array<{ text?: string }> }, text: string): boolean {
  return params.runningText === text || (params.entries ?? []).some((entry) => entry.text === text);
}

export type GrokDeliveryResult = { ok: boolean; kind: "accepted" | "pre_native" | "unknown"; detail: string };

export interface GrokDeliveryOptions {
  sessionId: string;
  /** Executable for the ACP client; `grok` on PATH by default. */
  command?: string;
  /** Arguments that start the ACP client; tests point them at a fake leader. */
  args?: string[];
  timeoutMs?: number;
}

/** Send `text` as a prompt to the leader-hosted session. Resolves `accepted`
 *  once the session reports it (queue change or session update), and fails on
 *  an ACP error such as an unknown session (not hosted by this leader). */
export function deliverViaGrokLeader(text: string, options: GrokDeliveryOptions): Promise<GrokDeliveryResult> {
  const { sessionId, command = "grok", args = ["agent", "--leader", "stdio"], timeoutMs = 15_000 } = options;
  // `--leader` connects to the running leader; the caller checked it is our parent.
  const child = spawn(command, args, {
    stdio: ["pipe", "pipe", "ignore"],
    windowsHide: true,
  });
  const send = (message: Record<string, unknown>) => child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", ...message })}\n`);

  return new Promise<GrokDeliveryResult>((resolve) => {
    let settled = false;
    const finish = (result: GrokDeliveryResult) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      child.stdin.end();
      child.kill();
      resolve(result);
    };
    const timer = setTimeout(
      () => finish({ ok: false, kind: "unknown", detail: `no answer from the Grok leader within ${timeoutMs} ms` }),
      timeoutMs,
    );
    child.on("error", (err) => finish({ ok: false, kind: "pre_native", detail: `cannot start ${command}: ${err.message}` }));
    child.on("exit", (code) =>
      finish({ ok: false, kind: "unknown", detail: `Grok ACP client exited (code ${code}) before the session took the prompt` }),
    );

    createInterface({ input: child.stdout }).on("line", (line) => {
      if (!line.startsWith("{")) return;
      const message = JSON.parse(line) as {
        id?: number;
        method?: string;
        params?: { sessionId?: string; runningText?: string; entries?: Array<{ text?: string }> };
        result?: unknown;
        error?: { message?: string; data?: unknown };
      };
      if (message.id === 1 && message.error) {
        finish({ ok: false, kind: "pre_native", detail: `Grok leader refused initialize: ${message.error.message}` });
        return;
      }
      if (message.id === 1) {
        send({
          id: 2,
          method: "session/prompt",
          params: { sessionId, prompt: [{ type: "text", text }] },
        });
        return;
      }
      if (message.id === 2 && message.error) {
        const reason = [message.error.message, message.error.data].filter(Boolean).join(": ");
        finish({ ok: false, kind: "pre_native", detail: `Grok session ${sessionId} refused the prompt: ${reason}` });
        return;
      }
      // The prompt's response only comes when its turn ends. The session's queue
      // broadcast names the prompt as soon as it is queued or running; other
      // updates on the session (a turn already running) prove nothing.
      if (message.id === 2 || (message.method === QUEUE_CHANGED && message.params?.sessionId === sessionId && queues(message.params, text))) {
        finish({ ok: true, kind: "accepted", detail: "queued in the live Grok session via its leader" });
      }
    });

    send({
      id: 1,
      method: "initialize",
      params: {
        protocolVersion: 1,
        clientCapabilities: {},
        clientInfo: { name: "open-agent-bridge", version: "1" },
      },
    });
  });
}
