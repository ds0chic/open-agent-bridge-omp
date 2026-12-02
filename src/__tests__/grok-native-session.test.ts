import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, describe, expect, it } from "vitest";
import { DefaultClientProfileResolver } from "../client/client-profile-resolver.js";
import { deliverViaGrokLeader, isGrokLeader } from "../client/grok-leader-client.js";
import { EXACT_SESSION_CLIENTS, resolveHostSessionBinding } from "../client/native-session.js";
import { getPeerType } from "../mcp/adapter.js";
import type { RegistryEntry } from "../types/messages.js";

const fakeLeader = join(dirname(fileURLToPath(import.meta.url)), "fixtures", "fake-grok-leader.mjs");
const dirs: string[] = [];
afterEach(() => {
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true });
});

function grokHome(): string {
  const dir = mkdtempSync(join(tmpdir(), "oab-grok-"));
  dirs.push(dir);
  return dir;
}

describe("Grok Build native session", () => {
  it("is an exact-session client bound by GROK_SESSION_ID", () => {
    expect(EXACT_SESSION_CLIENTS.has("grok")).toBe(true);
    const resolved = resolveHostSessionBinding("grok", { env: { GROK_SESSION_ID: "019de1aa-5c" }, hostPid: 4100 });
    expect(resolved?.binding).toEqual({ client: "grok", id: "019de1aa-5c" });
    expect(resolveHostSessionBinding("grok", { env: {}, hostPid: 4100 })).toBeNull();
  });

  it("recognizes its MCP client name", () => {
    const resolver = new DefaultClientProfileResolver();
    expect(resolver.resolve({ clientName: "grok-shell-open-agent-bridge" }).id).toBe("grok");
    expect(resolver.resolve({ clientName: "grok" }).id).toBe("grok");
    const entry = { agentId: "client-grok-1", clientInfo: { clientName: "grok-shell-open-agent-bridge" } } as RegistryEntry;
    expect(getPeerType(entry)).toBe("grok-code");
  });

  it("accepts once the leader runs the prompt in the target session, before the turn ends", async () => {
    const result = await deliverViaGrokLeader("hello grok", {
      sessionId: "s-1",
      command: process.execPath,
      args: [fakeLeader, "queue"],
      timeoutMs: 5_000,
    });
    expect(result).toMatchObject({ ok: true, kind: "accepted" });
  });

  it("fails pre_native when the leader does not host the session", async () => {
    const result = await deliverViaGrokLeader("hello grok", {
      sessionId: "s-gone",
      command: process.execPath,
      args: [fakeLeader, "unknown"],
      timeoutMs: 5_000,
    });
    expect(result.kind).toBe("pre_native");
    expect(result.detail).toContain("unknown session id: s-gone");
  });

  it("treats only the pid named in a leader lock as a leader", () => {
    const home = grokHome();
    writeFileSync(join(home, "leader-a1b2.lock"), "4100\n");
    writeFileSync(join(home, "config.toml"), "4200");
    expect(isGrokLeader(4100, { GROK_HOME: home })).toBe(true);
    expect(isGrokLeader(4200, { GROK_HOME: home })).toBe(false);
    expect(isGrokLeader(4100, { GROK_HOME: grokHome() })).toBe(false);
  });
});
