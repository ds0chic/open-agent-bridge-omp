import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { ClientSessionStore } from "../registry/client-session-store.js";
import {
  codexSessionBindingPath,
  ompSessionBindingPath,
  readSessionBinding,
  resolveHostSessionBinding,
  sameNativeSession,
  writeSessionBinding,
} from "../client/native-session.js";
import { buildStableClientAgentId } from "../mcp/adapter.js";

const dirs: string[] = [];

function tempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "oab-session-"));
  dirs.push(dir);
  return dir;
}

afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

describe("native session address", () => {
  it.each(["claude-code", "codex-mcp-client", "omp-coding-agent"])("keeps %s's address when its native session resumes in another directory", (client) => {
    const original = buildStableClientAgentId(client, "/proj", "global", "session-1");
    const resumed = buildStableClientAgentId(client, "/moved", "global", "session-1");
    expect(resumed).toBe(original);
  });

  it("rebinds to a different agentId for a new/forked/cleared session", () => {
    const original = buildStableClientAgentId("claude-code", "/proj", "global", "session-1");
    const forked = buildStableClientAgentId("claude-code", "/proj", "global", "session-2");
    expect(forked).not.toBe(original);
  });

  it("keeps the identity namespace wall", () => {
    expect(buildStableClientAgentId("codex", "/proj", "ticket-1", "thread-1")).not.toBe(
      buildStableClientAgentId("codex", "/proj", "ticket-2", "thread-1"),
    );
  });

  it("distinguishes native client types even when their session ids match", () => {
    expect(buildStableClientAgentId("claude-code", "/proj", "global", "shared-id")).not.toBe(
      buildStableClientAgentId("omp-coding-agent", "/proj", "global", "shared-id"),
    );
    expect(sameNativeSession({ client: "codex", id: "t1" }, { client: "codex", id: "t1" })).toBe(true);
    expect(sameNativeSession({ client: "codex", id: "t1" }, { client: "codex", id: "t2" })).toBe(false);
    expect(sameNativeSession({ client: "codex", id: "t1" }, { client: "omp", id: "t1" })).toBe(false);
  });
});

describe("session binding persistence", () => {
  it("round-trips name/remarks by native id and not by directory", () => {
    const store = new ClientSessionStore(join(tempDir(), "registry.sqlite"));
    try {
      store.upsert({ client: "omp", sessionId: "s1", identity: "global", name: "reviewer", remarks: "checks PRs" });
      expect(store.get("omp", "s1", "global")).toMatchObject({ name: "reviewer", remarks: "checks PRs" });
      expect(store.get("omp", "s2", "global")).toBeUndefined();

      // A resumed registration without metadata must not erase it.
      store.upsert({ client: "omp", sessionId: "s1", identity: "global" });
      expect(store.get("omp", "s1", "global")).toMatchObject({ name: "reviewer", remarks: "checks PRs" });
    } finally {
      store.close();
    }
  });
});

describe("host binding discovery", () => {
  it("fails closed for Claude without a native session record", () => {
    // An inherited CLAUDE_CODE_SESSION_ID is not a binding: after /clear or a
    // restart it names a dead session. Only the host-written record may bind.
    const env = {
      CLAUDE_CONFIG_DIR: tempDir(),
      CLAUDE_CODE_SESSION_ID: "inherited-stale",
      CLAUDE_CODE_SESSION_NAME: "review",
    } as NodeJS.ProcessEnv;
    expect(resolveHostSessionBinding("claude", { env, hostPid: 4242 })).toBeNull();
  });

  it("fails closed for OMP without an extension sidecar", () => {
    const env = { XDG_RUNTIME_DIR: tempDir() } as NodeJS.ProcessEnv;
    expect(resolveHostSessionBinding("omp", { env, hostPid: 4242 })).toBeNull();
  });

  it("reads the exact OMP id from the extension sidecar", () => {
    const runtime = tempDir();
    const env = { XDG_RUNTIME_DIR: runtime } as NodeJS.ProcessEnv;
    writeSessionBinding(ompSessionBindingPath(4242, env), {
      version: 1,
      client: "omp",
      sessionId: "omp-session",
      projectPath: "/proj",
      updatedAt: Date.now(),
    });
    expect(resolveHostSessionBinding("omp", { env, hostPid: 4242 })?.binding.id).toBe(
      "omp-session",
    );
    expect(resolveHostSessionBinding("omp", { env, hostPid: 4242 })).toMatchObject({
      binding: { client: "omp", id: "omp-session" }, projectPath: "/proj",
    });
  });

  it("reads Codex's thread id from the launch binding keyed by the WS endpoint", () => {
    const state = tempDir();
    const wsUrl = "ws://127.0.0.1:4500";
    const env = { AGENT_BRIDGE_STATE_DIR: state, AGENT_BRIDGE_CODEX_WS_URL: wsUrl } as NodeJS.ProcessEnv;
    writeSessionBinding(codexSessionBindingPath(wsUrl, env), {
      version: 1,
      client: "codex",
      sessionId: "thread-1",
      endpoint: "ws://127.0.0.1:4500",
      updatedAt: Date.now(),
    });
    const resolved = resolveHostSessionBinding("codex", { env });
    expect(resolved?.binding).toMatchObject({
      client: "codex",
      id: "thread-1",
      transport: { kind: "ws", endpoint: "ws://127.0.0.1:4500" },
    });
  });

  it("fails closed for Codex without an explicit endpoint or id", () => {
    expect(resolveHostSessionBinding("codex", { env: {} as NodeJS.ProcessEnv })).toBeNull();
  });
});

describe("binding sidecar hygiene", () => {
  it("never stores transient credentials", () => {
    const path = join(tempDir(), "x.json");
    writeSessionBinding(path, {
      version: 1,
      client: "omp",
      sessionId: "s1",
      name: "n",
      updatedAt: Date.now(),
    });
    const raw = readSessionBinding(path);
    expect(raw).toBeDefined();
    expect(JSON.stringify(raw)).not.toMatch(/token|secret|password|socket/i);
  });
});

