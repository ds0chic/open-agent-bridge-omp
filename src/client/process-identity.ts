/**
 * Exact OS identity of the process that owns a native client session.
 *
 * Claude Code publishes `sessions/<pid>.json` next to its config. The record
 * names the PID, the native session UUID, and the *process creation token* the
 * CLI read from the OS (`procStart`). Comparing that token with a freshly read
 * token for the live PID proves the record belongs to the process we are bound
 * to — not to a recycled PID left behind by a crashed session.
 *
 * Windows exposes the token as the raw FILETIME from `GetProcessTimes`.
 * `Get-Process … .StartTime.ToFileTime()` returns the same value; it is the
 * only practical way to read it from Node (there is no built-in binding, and
 * `Get-CimInstance` truncates the last 9 ticks, which makes equal processes
 * compare unequal). The command is profile-free and argument-safe.
 *
 * On other platforms there is no verified source for the same token, so the
 * check fails closed and the session stays unbound rather than accepting a
 * liveness-only guess that a reused PID would defeat.
 */

import { execFileSync } from "node:child_process";
import { hostname } from "node:os";

/** Injectable boundary for tests and for platforms with a cheaper probe. */
export interface ProcessIdentityProbe {
  readonly platform: NodeJS.Platform;
  isAlive(pid: number): boolean;
  /** Exact creation token the OS reports for `pid`, or null if unreadable. */
  creationToken(pid: number): string | null;
}

export interface ProcessIdentityResult {
  ok: boolean;
  /** True only when the creation token was compared, not just liveness. */
  exact: boolean;
  reason: string;
}

/** Claude's `pidDomain` field: `<platform>:<lowercase hostname>`. */
export function localPidDomain(
  platform: NodeJS.Platform = process.platform,
  host: string = hostname(),
): string {
  return `${platform}:${host.toLowerCase()}`;
}

/** `kill(pid, 0)` is the portable liveness probe; EPERM still means "alive". */
export function isProcessAlive(pid: number): boolean {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return (err as NodeJS.ErrnoException).code === "EPERM";
  }
}

const TOKEN_TTL_MS = 10_000;
const MISSING_TOKEN_TTL_MS = 2_000;
const tokenCache = new Map<string, { value: string | null; at: number }>();

/**
 * Read the exact creation token for a live PID. Cached briefly: the delivery
 * boundary re-reads the native record on every message, and a session id does
 * not change without the record changing (which bypasses this cache anyway).
 */
export function readProcessCreationToken(
  pid: number,
  platform: NodeJS.Platform = process.platform,
): string | null {
  // ponytail: Windows-only reader. Other platforms report "unavailable" instead
  // of inventing a token format Claude does not compare against.
  if (platform !== "win32" || !Number.isInteger(pid) || pid <= 0) return null;

  const key = `${platform}:${pid}`;
  const cached = tokenCache.get(key);
  if (cached && Date.now() - cached.at < (cached.value === null ? MISSING_TOKEN_TTL_MS : TOKEN_TTL_MS)) {
    return cached.value;
  }

  let value: string | null = null;
  try {
    const root = process.env.SystemRoot ?? process.env.windir;
    const powershell = root
      ? `${root}\\System32\\WindowsPowerShell\\v1.0\\powershell.exe`
      : "powershell.exe";
    const output = execFileSync(
      powershell,
      ["-NoProfile", "-NonInteractive", "-Command", `(Get-Process -Id ${pid} -ErrorAction Stop).StartTime.ToFileTime()`],
      { encoding: "utf8", timeout: 5_000, windowsHide: true },
    );
    const token = output.trim();
    // FILETIME decimal, e.g. 134389275201165482. Anything else is not a token.
    if (/^\d{10,25}$/.test(token)) value = token;
  } catch {
    value = null;
  }
  tokenCache.set(key, { value, at: Date.now() });
  return value;
}

export const systemProcessIdentity: ProcessIdentityProbe = {
  platform: process.platform,
  isAlive: isProcessAlive,
  creationToken: (pid) => readProcessCreationToken(pid),
};

/**
 * Verify that `pid` is the process the native record was written for.
 *
 * Fails closed: a live PID with an unreadable token is rejected on Windows,
 * because "alive" alone cannot distinguish the original process from a reused
 * PID. The returned `exact` flag records whether a token was actually compared.
 */
export function checkProcessIdentity(
  pid: number,
  expectedToken: string,
  probe: ProcessIdentityProbe = systemProcessIdentity,
): ProcessIdentityResult {
  if (!Number.isInteger(pid) || pid <= 0) {
    return { ok: false, exact: false, reason: `invalid pid ${String(pid)}` };
  }
  if (typeof expectedToken !== "string" || expectedToken.length === 0) {
    return { ok: false, exact: false, reason: "native record has no process creation token" };
  }
  if (!probe.isAlive(pid)) {
    return { ok: false, exact: false, reason: `process ${pid} is not alive` };
  }
  if (probe.platform !== "win32") {
    // No verified creation-token source on this platform. Liveness alone cannot
    // distinguish the original process from a reused PID, so the binding is
    // refused instead of accepting a weaker check.
    return {
      ok: false,
      exact: false,
      reason: `no exact process-creation-token source on ${probe.platform}; refusing to bind`,
    };
  }
  const actual = probe.creationToken(pid);
  if (actual === null) {
    return { ok: false, exact: false, reason: `cannot read the creation token of process ${pid}` };
  }
  if (actual !== expectedToken) {
    return {
      ok: false,
      exact: true,
      reason: `process ${pid} creation token ${actual} does not match the record's ${expectedToken}`,
    };
  }
  return { ok: true, exact: true, reason: `process ${pid} creation token matches` };
}
