import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { sameClaudeInboxSocket } from "../client/claude-inbox-socket.js";
import {
  claudeNativeSessionPath,
  readClaudeNativeSession,
  resolveHostSessionBinding,
  type ClaudeNativeSessionRecord,
  type SessionBinding,
} from "../client/native-session.js";
import { ClaudeClientProfile } from "../client/profiles/claude-client-profile.js";
import { McpAgentBridge } from "../mcp/adapter.js";
import {
  checkProcessIdentity,
  localPidDomain,
  readProcessCreationToken,
  type ProcessIdentityProbe,
} from "../client/process-identity.js";

const dirs: string[] = [];

function tempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "oab-claude-record-"));
  dirs.push(dir);
  return dir;
}

afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
  vi.unstubAllEnvs();
});

const TOKEN = "134389275201165482";
const SESSION_A = "11111111-1111-4111-8111-111111111111";
const SESSION_B = "22222222-2222-4222-8222-222222222222";

/** Deterministic stand-in for the OS read; the real reader has its own probe. */
function probe(overrides: Partial<ProcessIdentityProbe> = {}): ProcessIdentityProbe {
  return {
    platform: "win32",
    isAlive: () => true,
    creationToken: () => TOKEN,
    ...overrides,
  };
}

function writeRecord(dir: string, pid: number, overrides: Partial<ClaudeNativeSessionRecord> = {}): string {
  const sessions = join(dir, "sessions");
  mkdirSync(sessions, { recursive: true });
  const path = join(sessions, `${pid}.json`);
  const record: ClaudeNativeSessionRecord = {
    pid,
    sessionId: SESSION_A,
    cwd: "C:\\proj",
    procStart: TOKEN,
    pidDomain: localPidDomain("win32"),
    name: "reviewer",
    nameSource: "user",
    messagingSocketPath: `\\\\.\\pipe\\LOCAL\\cc-msg-${SESSION_A.replace(/-/g, "").slice(0, 8)}`,
    ...overrides,
  };
  // A number procStart is a real rejection case, so keep the raw shape.
  writeFileSync(path, `${JSON.stringify(record)}\n`);
  return path;
}

function resolve(dir: string, pid = 4242, identity = probe()) {
  return resolveHostSessionBinding("claude", {
    env: { CLAUDE_CONFIG_DIR: dir } as NodeJS.ProcessEnv,
    hostPid: pid,
    processIdentity: identity,
  });
}

describe("Claude native session record", () => {
  it("binds the host's own record and keeps the exact id, project, name and socket", () => {
    const dir = tempDir();
    const path = writeRecord(dir, 4242);
    const resolved = resolve(dir);

    expect(resolved?.binding).toMatchObject({
      client: "claude",
      id: SESSION_A,
      name: "reviewer",
      transport: { kind: "socket" },
    });
    expect(resolved?.sourcePath).toBe(path);
    expect(resolved?.projectPath).toBe("C:\\proj");
    expect(resolved?.binding.transport?.endpoint).toContain("cc-msg-");
  });

  it("honours CLAUDE_CONFIG_DIR and reads the record by the adapter's parent pid", () => {
    const dir = tempDir();
    expect(claudeNativeSessionPath(4242, { CLAUDE_CONFIG_DIR: dir } as NodeJS.ProcessEnv)).toBe(
      join(dir, "sessions", "4242.json"),
    );
    writeRecord(dir, 4242);
    expect(resolve(dir, 4242)?.binding.id).toBe(SESSION_A);
    // Same config, different PID: never borrow another process's session.
    expect(resolve(dir, 4243)?.binding.id).toBeUndefined();
    expect(resolve(dir, 4243)).toBeNull();
  });

  it("rejects a record whose PID field does not match the file/owner PID", () => {
    const dir = tempDir();
    writeRecord(dir, 4242, { pid: 9999 });
    expect(resolve(dir, 4242)).toBeNull();
  });

  it("rejects a record written on another machine", () => {
    const dir = tempDir();
    writeRecord(dir, 4242, { pidDomain: "win32:some-other-host" });
    expect(resolve(dir, 4242)).toBeNull();
  });

  it("rejects a recycled PID whose creation token differs", () => {
    const dir = tempDir();
    writeRecord(dir, 4242, { procStart: "134389274000000000" });
    // The PID is alive, but it is not the process that wrote this record.
    expect(resolve(dir)).toBeNull();
  });

  it("rejects a dead PID even when the token is right", () => {
    const dir = tempDir();
    writeRecord(dir, 4242);
    expect(resolve(dir, 4242, probe({ isAlive: () => false }))).toBeNull();
  });

  it("fails closed when the OS token cannot be read", () => {
    const dir = tempDir();
    writeRecord(dir, 4242);
    expect(resolve(dir, 4242, probe({ creationToken: () => null }))).toBeNull();
  });

  it("rejects a missing, non-numeric or numeric procStart", () => {
    for (const procStart of [undefined, 42, "not-a-token", ""]) {
      const dir = tempDir();
      writeRecord(dir, 4242, { procStart: procStart as unknown as string });
      expect(resolve(dir)).toBeNull();
    }
  });

  it("rejects a record without a usable session id", () => {
    for (const sessionId of [undefined, "", 42]) {
      const dir = tempDir();
      writeRecord(dir, 4242, { sessionId: sessionId as unknown as string });
      expect(resolve(dir)).toBeNull();
    }
  });

  it("uses only an operator-chosen name, never the directory-derived one", () => {
    const dir = tempDir();
    writeRecord(dir, 4242, { name: "work-9c", nameSource: "derived" });
    expect(resolve(dir)?.binding.name).toBeUndefined();

    writeRecord(dir, 4242, { name: "hookfree-B", nameSource: "user" });
    expect(resolve(dir)?.binding.name).toBe("hookfree-B");
  });

  it("covers /clear: the same PID file rewritten by the CLI rebinds to the new UUID", () => {
    const dir = tempDir();
    writeRecord(dir, 4242, { sessionId: SESSION_A });
    expect(resolve(dir)?.binding.id).toBe(SESSION_A);

    writeRecord(dir, 4242, { sessionId: SESSION_B });
    expect(resolve(dir)?.binding.id).toBe(SESSION_B);
  });

  it("covers restart --resume: same UUID, new process creation token", () => {
    const dir = tempDir();
    writeRecord(dir, 4242, { sessionId: SESSION_B, procStart: TOKEN });
    expect(resolve(dir)?.binding.id).toBe(SESSION_B);

    const restarted = "134389300000000001";
    writeRecord(dir, 4242, { sessionId: SESSION_B, procStart: restarted });
    expect(resolve(dir, 4242, probe({ creationToken: () => restarted }))?.binding.id).toBe(SESSION_B);
    // The record is only accepted with the token of its own process.
    expect(resolve(dir, 4242, probe({ creationToken: () => TOKEN }))).toBeNull();
  });

  it("ignores an inherited CLAUDE_CODE_SESSION_ID even when the record is absent", () => {
    const dir = tempDir();
    const resolved = resolveHostSessionBinding("claude", {
      env: {
        CLAUDE_CONFIG_DIR: dir,
        CLAUDE_CODE_SESSION_ID: SESSION_B,
      } as NodeJS.ProcessEnv,
      hostPid: 4242,
      processIdentity: probe(),
    });
    expect(resolved).toBeNull();
  });

  it("returns null for a missing record instead of throwing", () => {
    expect(readClaudeNativeSession(4242, { env: { CLAUDE_CONFIG_DIR: tempDir() } as NodeJS.ProcessEnv })).toBeNull();
  });
});

describe("exact process identity (real OS probe)", () => {
  const liveToken = readProcessCreationToken(process.pid);

  it.skipIf(process.platform !== "win32" || liveToken === null)(
    "matches the current process's raw creation token and rejects a different one",
    () => {
      const dir = tempDir();
      writeRecord(dir, process.pid, { procStart: liveToken as string, pidDomain: localPidDomain() });

      const resolved = resolve(dir, process.pid, {
        platform: process.platform,
        isAlive: () => true,
        creationToken: (pid) => readProcessCreationToken(pid, process.platform),
      });
      expect(resolved?.binding.id).toBe(SESSION_A);

      // One tick off is a different process, not a rounding difference.
      const off = `${BigInt(liveToken as string) + 1n}`;
      writeRecord(dir, process.pid, { procStart: off, pidDomain: localPidDomain() });
      expect(
        resolve(dir, process.pid, {
          platform: process.platform,
          isAlive: () => true,
          creationToken: (pid) => readProcessCreationToken(pid, process.platform),
        }),
      ).toBeNull();
    },
  );

  it.skipIf(process.platform !== "win32" || liveToken === null)(
    "reports a non-live PID as rejected without inventing a token",
    () => {
      const result = checkProcessIdentity(0x7ffffffe, liveToken as string);
      expect(result.ok).toBe(false);
    },
  );
});

describe("recipient socket selector", () => {
  it("accepts the same Windows pipe written with or without the namespace prefix", () => {
    const bare = "cc-msg-5beba12f69a2d1da69f1a0d263a8611b";
    expect(sameClaudeInboxSocket(`\\\\.\\pipe\\LOCAL\\${bare}`, `\\\\.\\pipe\\LOCAL\\${bare}`, "win32")).toBe(true);
    expect(sameClaudeInboxSocket(`\\\\.\\pipe\\LOCAL\\${bare}`, bare, "win32")).toBe(true);
    expect(sameClaudeInboxSocket(`\\\\.\\pipe\\LOCAL\\${bare}`.toUpperCase(), `\\\\.\\pipe\\LOCAL\\${bare}`, "win32")).toBe(true);
  });

  it("rejects a socket that belongs to another session", () => {
    expect(
      sameClaudeInboxSocket("\\\\.\\pipe\\LOCAL\\cc-msg-session-a", "\\\\.\\pipe\\LOCAL\\cc-msg-session-b", "win32"),
    ).toBe(false);
    expect(sameClaudeInboxSocket("/tmp/cc-msg-a.sock", "/tmp/cc-msg-b.sock", "linux")).toBe(false);
  });

  it("compares POSIX paths verbatim", () => {
    expect(sameClaudeInboxSocket("/tmp/cc-msg-a.sock", "/tmp/cc-msg-a.sock", "darwin")).toBe(true);
    expect(sameClaudeInboxSocket("/tmp/CC-msg-a.sock", "/tmp/cc-msg-a.sock", "darwin")).toBe(false);
  });
});

describe("adapter delivery boundary", () => {
  it("rebinds to the record's session instead of delivering to the previous id", async () => {
    const dir = tempDir();
    const parent = process.ppid;
    const token = readProcessCreationToken(parent);
    // Only Windows has a creation-token reader; elsewhere a record never binds
    // ("platform handling" below), and the probe tests above cover an unreadable token.
    if (process.platform !== "win32" || token === null) return;
    vi.stubEnv("CLAUDE_CONFIG_DIR", dir);
    writeRecord(dir, parent, { procStart: token ?? TOKEN, pidDomain: localPidDomain() });

    const bridge = new McpAgentBridge({ auto: false, projectPath: "/proj", identity: "global" });
    const subject = bridge as unknown as {
      clientProfile: ClaudeClientProfile;
      nativeSession: SessionBinding | null;
      clientAgentId: string | null;
      sessionRebindInFlight: boolean;
      refreshNativeSession: () => boolean;
      rebindNativeSession: (next: { binding: SessionBinding } | null) => Promise<void>;
    };
    subject.clientProfile = new ClaudeClientProfile();
    subject.nativeSession = { client: "claude", id: "previous" };
    subject.clientAgentId = "client-previous";

    const seen: Array<{ binding: SessionBinding }> = [];
    subject.rebindNativeSession = async (next) => {
      if (next) seen.push(next);
    };

    // A message for the new session must not be delivered to the old one.
    expect(subject.refreshNativeSession()).toBe(true);
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(seen[0]?.binding.id).toBe(SESSION_A);
  });
});

describe("platform handling", () => {
  it("refuses to bind when the platform has no exact creation-token source", () => {
    const dir = tempDir();
    writeRecord(dir, 4242, { pidDomain: localPidDomain("linux") });
    const probeLinux: ProcessIdentityProbe = {
      platform: "linux",
      isAlive: () => true,
      creationToken: () => null,
    };
    // A live PID is not enough: a reused PID would pass that check.
    expect(resolve(dir, 4242, probeLinux)).toBeNull();
  });

  it("reports the unsupported-platform check as rejected", () => {
    const result = checkProcessIdentity(4242, TOKEN, {
      platform: "darwin",
      isAlive: () => true,
      creationToken: () => null,
    });
    expect(result.ok).toBe(false);
    expect(result.exact).toBe(false);
  });
});
