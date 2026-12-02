/**
 * Exact native-session identity for the clients that expose one.
 *
 * The bridge used to address a session by its project directory (plus, for
 * Codex, whichever thread was created closest to the adapter process). Both are
 * guesses: two sessions can live in the same directory, and a resumed thread
 * keeps its old creation time. This module binds the registry entry to the
 * *host-assigned* session id instead:
 *
 *   Claude Code  `sessions/<pid>.json` in the CLI's own config directory: the
 *                host process publishes its live session UUID with the process
 *                creation token that proves which PID wrote it. No hook is
 *                involved; /clear, /resume and --fork-session rewrite the same
 *                record, which the adapter re-reads at every boundary.
 *   Codex        the app-server thread id, learned from the launch wrapper and
 *                written to a binding file keyed by the explicit WS endpoint.
 *   OMP          `sessionManager.getSessionId()`, written by the extension on
 *                every session lifecycle event (start/switch/branch/tree).
 *
 * Nothing here stores a transient transport credential. Binding records carry
 * only the exact id, an optional human name/remarks, and where to deliver.
 */

import { createHash, randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { homedir, tmpdir } from "node:os";
import { dirname, join } from "node:path";
import {
  checkProcessIdentity,
  localPidDomain,
  systemProcessIdentity,
  type ProcessIdentityProbe,
} from "./process-identity.js";

export type NativeSessionClient = "claude" | "codex" | "omp" | "antigravity" | "grok";

/** Clients where delivery is addressed by native session id. Their sessions are
 *  never resolved by project directory, bridge heuristics, or creation time. */
export const EXACT_SESSION_CLIENTS: ReadonlySet<string> = new Set(["claude", "codex", "omp", "antigravity", "grok"]);

/** Public, non-secret transport description. Persisted in the registry entry so
 *  a sender can see *how* a session is reachable without exposing its token. */
export interface SessionTransportMetadata {
  kind: "socket" | "ws" | "stdio";
  /** Explicit endpoint (e.g. the app-server WS URL). Never contains a secret. */
  endpoint?: string;
}

export interface SessionBinding {
  client: NativeSessionClient;
  /** Host-assigned session/thread id. Never synthesized by the bridge. */
  id: string;
  name?: string;
  remarks?: string;
  transport?: SessionTransportMetadata;
}

/** On-disk record written by the in-host component / launch wrapper. */
export interface SessionBindingRecord {
  version: 1;
  client: NativeSessionClient;
  sessionId: string;
  name?: string;
  remarks?: string;
  projectPath?: string;
  /** Explicit delivery endpoint, when the transport needs one (codex WS). */
  endpoint?: string;
  updatedAt: number;
  /** Opaque owner token so a stale component cannot delete the live sidecar. */
  owner?: string;
}

export interface ResolvedSessionBinding {
  binding: SessionBinding;
  /** Sidecar that produced the binding, when there was one. */
  sourcePath: string | null;
  /** Current project published by the exact OMP host, independent of launch roots. */
  projectPath?: string;
}

/** Shape of Claude Code's own `sessions/<pid>.json`. */
export interface ClaudeNativeSessionRecord {
  pid: number;
  sessionId: string;
  cwd?: string;
  /** Process creation token; keep it a string (a FILETIME exceeds 2^53). */
  procStart: string;
  /** `<platform>:<lowercase hostname>` of the machine that wrote the record. */
  pidDomain: string;
  name?: string;
  nameSource?: string;
  /** Per-session inbox socket the host advertises (named pipe on Windows). */
  messagingSocketPath?: string;
}

/** Where session sidecars live. On Windows not under %TEMP%: temp cleanup
 *  (Storage Sense, disk cleanup) deleted every live OMP sidecar on 2026-12-01
 *  and each adapter read that as "session unbound" and deregistered. */
export function sessionRuntimeDir(env: NodeJS.ProcessEnv = process.env): string {
  if (env.XDG_RUNTIME_DIR) return join(env.XDG_RUNTIME_DIR, "open-agent-bridge");
  if (process.platform === "win32") return join(env.LOCALAPPDATA as string, "open-agent-bridge", "run");
  return join(tmpdir(), "open-agent-bridge");
}

/** Sidecar written by the OMP extension for its own host process. */
export function ompSessionBindingPath(hostPid: number, env: NodeJS.ProcessEnv = process.env): string {
  return join(sessionRuntimeDir(env), `omp-session-${hostPid}.json`);
}

/** Claude Code's config root. `CLAUDE_CONFIG_DIR` redirects both the config and
 *  the `sessions/` directory, so a disposable config never mixes records. */
/** Antigravity's live conversation, written by `oab antigravity attach` / its
 *  hooks and keyed by the Antigravity process that also spawned this adapter. */
export function agyConversationPath(agyPid: number, env: NodeJS.ProcessEnv = process.env): string {
  return join(sessionRuntimeDir(env), `agy-${agyPid}.json`);
}

export function claudeConfigDir(env: NodeJS.ProcessEnv = process.env): string {
  return env.CLAUDE_CONFIG_DIR || join(homedir(), ".claude");
}

/** The native record the Claude Code host process writes for itself. It is the
 *  only source of the live session id: no hook, env or directory fallback. */
export function claudeNativeSessionPath(hostPid: number, env: NodeJS.ProcessEnv = process.env): string {
  return join(claudeConfigDir(env), "sessions", `${hostPid}.json`);
}

/** Persistent (survives reboot) directory for launch-written bindings. */
function sessionStateDir(env: NodeJS.ProcessEnv = process.env): string {
  return join(env.AGENT_BRIDGE_STATE_DIR || join(homedir(), ".open-agent-bridge"), "sessions");
}

/** Codex bindings are keyed by the explicit WS endpoint the launch wrapper used. */
export function codexSessionBindingPath(wsUrl: string, env: NodeJS.ProcessEnv = process.env): string {
  const digest = createHash("sha256").update(wsUrl).digest("hex").slice(0, 16);
  return join(sessionStateDir(env), `codex-${digest}.json`);
}

/** Windows reports a sharing violation while another process holds the sidecar
 *  during an atomic replace. Retry the operation briefly instead of treating
 *  that as a missing binding (read) or a failed publish (rename). */
const BINDING_RETRY_LIMIT = 50;
const BINDING_RETRY_WAIT_MS = 2;
const bindingRetryCell = new Int32Array(new SharedArrayBuffer(4));
const TRANSIENT_READ_CODES: Readonly<Record<string, true>> = { EPERM: true, EBUSY: true };
const TRANSIENT_RENAME_CODES: Readonly<Record<string, true>> = { EPERM: true, EBUSY: true, EACCES: true };

function retryBindingIo<T>(operation: () => T, transientCodes: Readonly<Record<string, true>>): T {
  for (let attempt = 1; ; attempt++) {
    try {
      return operation();
    } catch (err) {
      if (attempt >= BINDING_RETRY_LIMIT || transientCodes[(err as NodeJS.ErrnoException).code ?? ""] !== true) {
        throw err;
      }
      Atomics.wait(bindingRetryCell, 0, 0, BINDING_RETRY_WAIT_MS);
    }
  }
}

export function readSessionBinding(path: string): SessionBindingRecord | null {
  let raw: string;
  try {
    raw = retryBindingIo(() => readFileSync(path, "utf8"), TRANSIENT_READ_CODES);
  } catch (err) {
    // Missing is a valid state; every other final error is surfaced so a caller
    // can never mistake an unreadable live binding for an absent one.
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw err;
  }
  let parsed: Partial<SessionBindingRecord>;
  try {
    parsed = JSON.parse(raw) as Partial<SessionBindingRecord>;
  } catch {
    return null;
  }
  if (
    parsed.version !== 1 ||
    typeof parsed.client !== "string" ||
    typeof parsed.sessionId !== "string" ||
    parsed.sessionId.length === 0
  ) {
    return null;
  }
  return {
    version: 1,
    client: parsed.client,
    sessionId: parsed.sessionId,
    ...(typeof parsed.name === "string" ? { name: parsed.name } : {}),
    ...(typeof parsed.remarks === "string" ? { remarks: parsed.remarks } : {}),
    ...(typeof parsed.projectPath === "string" ? { projectPath: parsed.projectPath } : {}),
    ...(typeof parsed.endpoint === "string" ? { endpoint: parsed.endpoint } : {}),
    updatedAt: typeof parsed.updatedAt === "number" ? parsed.updatedAt : 0,
    ...(typeof parsed.owner === "string" ? { owner: parsed.owner } : {}),
  };
}

/** Write atomically so a reader never sees a half-written binding. */
export function writeSessionBinding(path: string, record: SessionBindingRecord): void {
  mkdirSync(dirname(path), { recursive: true });
  const temporary = `${path}.${process.pid}.${randomUUID()}.tmp`;
  try {
    writeFileSync(temporary, `${JSON.stringify(record, null, 2)}\n`, { mode: 0o600 });
    // Rename-over is atomic for a reader; retry the Windows sharing violation
    // instead of unlinking the target (which would expose an absent binding).
    retryBindingIo(() => renameSync(temporary, path), TRANSIENT_RENAME_CODES);
  } finally {
    rmSync(temporary, { force: true });
  }
}

/** Remove a sidecar only when it still belongs to `owner` (or when no owner is
 *  given). A failed read proves nothing about ownership: never delete the live
 *  session's record because its owner could not be verified. */
export function removeSessionBinding(path: string, owner?: string): void {
  if (!existsSync(path)) return;
  if (owner !== undefined) {
    const current = readSessionBinding(path);
    if (!current || current.owner !== owner) return;
  }
  rmSync(path, { force: true });
}

/** Resolve a binding file without letting a persistent I/O error abort the
 *  caller (the MCP adapter re-checks this on a timer); the failure is logged so
 *  it is not silently mistaken for an unpublished session. */
function readHostBinding(path: string): SessionBindingRecord | null {
  try {
    return readSessionBinding(path);
  } catch (err) {
    console.error(`[native-session] cannot read ${path}: ${err instanceof Error ? err.message : String(err)}`);
    return null;
  }
}

/** Parse Claude's own record. Anything unexpected is rejected, never repaired:
 *  a guessed session id is worse than an unbound session. */
function readClaudeNativeRecord(path: string): ClaudeNativeSessionRecord | null {
  let raw: string;
  try {
    raw = retryBindingIo(() => readFileSync(path, "utf8"), TRANSIENT_READ_CODES);
  } catch (err) {
    // Missing is a valid state (the host deleted it on /exit).
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw err;
  }
  let parsed: Record<string, unknown>;
  try {
    parsed = JSON.parse(raw) as Record<string, unknown>;
  } catch {
    return null;
  }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) return null;
  const { pid, sessionId, procStart, pidDomain } = parsed;
  if (typeof pid !== "number" || !Number.isInteger(pid) || pid <= 0) return null;
  if (typeof sessionId !== "string" || sessionId.length === 0) return null;
  // Compare the token as a string: a FILETIME is larger than Number.MAX_SAFE_INTEGER.
  if (typeof procStart !== "string" || !/^\d{1,25}$/.test(procStart)) return null;
  if (typeof pidDomain !== "string" || pidDomain.length === 0) return null;
  return {
    pid,
    sessionId,
    procStart,
    pidDomain,
    ...(typeof parsed.cwd === "string" ? { cwd: parsed.cwd } : {}),
    ...(typeof parsed.name === "string" ? { name: parsed.name } : {}),
    ...(typeof parsed.nameSource === "string" ? { nameSource: parsed.nameSource } : {}),
    ...(typeof parsed.messagingSocketPath === "string" && parsed.messagingSocketPath.length > 0
      ? { messagingSocketPath: parsed.messagingSocketPath }
      : {}),
  };
}

export interface ClaudeNativeSessionOptions {
  env?: NodeJS.ProcessEnv;
  /** Test/platform seam for the OS process check. */
  processIdentity?: ProcessIdentityProbe;
}

/**
 * Resolve the Claude Code session owned by `hostPid` from the host's own native
 * record. Returns null when the record is absent, malformed, from another
 * machine, or no longer belongs to that live PID — the caller must fail closed.
 *
 * `hostPid` is the MCP adapter's parent: Claude spawns the server directly, so
 * the parent PID selects exactly its own `sessions/<pid>.json`.
 */
export function readClaudeNativeSession(
  hostPid: number,
  options: ClaudeNativeSessionOptions = {},
): ResolvedSessionBinding | null {
  if (!Number.isInteger(hostPid) || hostPid <= 0) return null;
  const env = options.env ?? process.env;
  const probe = options.processIdentity ?? systemProcessIdentity;
  const path = claudeNativeSessionPath(hostPid, env);

  let record: ClaudeNativeSessionRecord | null;
  try {
    record = readClaudeNativeRecord(path);
  } catch (err) {
    console.error(`[native-session] cannot read ${path}: ${err instanceof Error ? err.message : String(err)}`);
    return null;
  }
  if (!record) return null;
  // The file name is the PID; a record naming another PID is not ours.
  if (record.pid !== hostPid) return null;
  // A synced/copied config from another host must never bind a local PID.
  if (record.pidDomain !== localPidDomain(probe.platform)) return null;
  // Alive alone is not enough: prove the PID still belongs to the process that
  // wrote the token, so a recycled PID cannot resurrect a dead session.
  const identity = checkProcessIdentity(hostPid, record.procStart, probe);
  if (!identity.ok) return null;

  // Only an operator-chosen name is authoritative; Claude derives a directory
  // name for unnamed sessions and that must not overwrite a stored one.
  const name = record.nameSource === "user" ? record.name : undefined;
  return {
    binding: {
      client: "claude",
      id: record.sessionId,
      ...(name ? { name } : {}),
      transport: record.messagingSocketPath
        ? { kind: "socket", endpoint: record.messagingSocketPath }
        : { kind: "socket" },
    },
    sourcePath: path,
    ...(record.cwd ? { projectPath: record.cwd } : {}),
  };
}

function toBinding(
  client: NativeSessionClient,
  record: SessionBindingRecord,
  transport?: SessionTransportMetadata,
): SessionBinding {
  return {
    client,
    id: record.sessionId,
    ...(record.name ? { name: record.name } : {}),
    ...(record.remarks ? { remarks: record.remarks } : {}),
    ...(transport
      ? { transport }
      : record.endpoint
        ? { transport: { kind: "ws" as const, endpoint: record.endpoint } }
        : {}),
  };
}

/**
 * Resolve the exact native session for `client` from host context.
 *
 * Returns null when the host did not expose an id. The caller MUST fail closed
 * in that case: a session without a native id is not addressable.
 */
export function resolveHostSessionBinding(
  client: string,
  options: { env?: NodeJS.ProcessEnv; hostPid?: number; processIdentity?: ProcessIdentityProbe } = {},
): ResolvedSessionBinding | null {
  const env = options.env ?? process.env;
  const hostPid = options.hostPid ?? process.ppid;

  if (client === "claude") {
    // The live host process writes sessions/<ppid>.json itself. That record is
    // the only exact source: it is rewritten by /clear, /resume and
    // --fork-session, and validated against the live PID's creation token. No
    // hook sidecar and no inherited session-id fallback is consulted.
    return readClaudeNativeSession(hostPid, {
      env,
      ...(options.processIdentity ? { processIdentity: options.processIdentity } : {}),
    });
  }

  if (client === "omp") {
    // The parent PID selects the exact host. Its live cwd can differ from the
    // MCP child's launch roots after /move or resume.
    const sidecarPath = ompSessionBindingPath(hostPid, env);
    const record = readHostBinding(sidecarPath);
    if (record?.client !== "omp") return null;
    return {
      binding: toBinding("omp", record, { kind: "socket" }),
      sourcePath: sidecarPath,
      ...(record.projectPath ? { projectPath: record.projectPath } : {}),
    };
  }

  if (client === "antigravity") {
    // `attach` (run by Antigravity's agent) records the conversation it runs
    // in; its cascade id is the native session id. Before attach there is none.
    const sourcePath = agyConversationPath(hostPid, env);
    if (!existsSync(sourcePath)) return null;
    const record = JSON.parse(readFileSync(sourcePath, "utf8")) as { cascadeId: string; projectPath?: string };
    return {
      binding: { client: "antigravity", id: record.cascadeId },
      sourcePath,
      ...(record.projectPath ? { projectPath: record.projectPath } : {}),
    };
  }

  if (client === "grok") {
    // Grok Build starts each stdio MCP server per session and passes its id;
    // the server is reaped with the session, so the id never changes under it.
    const id = env.GROK_SESSION_ID;
    if (!id) return null;
    return { binding: { client: "grok", id }, sourcePath: null };
  }

  if (client === "codex") {
    const wsUrl = env.AGENT_BRIDGE_CODEX_WS_URL;
    // Explicit id (e.g. set by an attach command or an operator) wins.
    const explicitId = env.AGENT_BRIDGE_CODEX_THREAD_ID;
    if (explicitId) {
      return {
        binding: {
          client: "codex",
          id: explicitId,
          transport: wsUrl ? { kind: "ws", endpoint: wsUrl } : { kind: "stdio" },
        },
        sourcePath: null,
      };
    }
    if (!wsUrl) return null;
    const sidecarPath = codexSessionBindingPath(wsUrl, env);
    const record = readHostBinding(sidecarPath);
    if (record?.client !== "codex") return null;
    return {
      binding: toBinding("codex", record, { kind: "ws", endpoint: record.endpoint ?? wsUrl }),
      sourcePath: sidecarPath,
    };
  }

  return null;
}

/** True when `a` and `b` address the same native session. */
export function sameNativeSession(a: SessionBinding | null | undefined, b: SessionBinding | null | undefined): boolean {
  return Boolean(a && b && a.client === b.client && a.id === b.id);
}

