/**
 * M-A regressions at the real adapter boundary: the real McpAgentBridge
 * delivery path (in a child process whose ppid owns the host socket) writes to
 * the real standalone OpenCode listener running in this process. The host
 * API stubs are the only fake; they decide acceptance/rejection, and the
 * assertions read the acks the adapter actually posted.
 */
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import openCodePlugin from "../client/opencode-plugin/agent-bridge.js";

const REPO_ROOT = fileURLToPath(new URL("../../", import.meta.url));
const CHILD = fileURLToPath(new URL("./fixtures/host-inbox-adapter-child.ts", import.meta.url));

let runtime: string;
let savedRuntime: string | undefined;
const cleanup: Array<() => void> = [];

beforeEach(() => {
  runtime = mkdtempSync(join(tmpdir(), "oab-host-ack-"));
  savedRuntime = process.env.XDG_RUNTIME_DIR;
  process.env.XDG_RUNTIME_DIR = runtime;
});

afterEach(() => {
  while (cleanup.length) cleanup.pop()?.();
  if (savedRuntime === undefined) delete process.env.XDG_RUNTIME_DIR;
  else process.env.XDG_RUNTIME_DIR = savedRuntime;
  rmSync(runtime, { recursive: true, force: true });
});

type Ack = { state: string; detail?: string; atMs: number };

function spawnAdapter(client: "opencode", projectDir: string, messageId: string): Promise<Ack[]> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ["--import", "tsx", CHILD, client, projectDir, messageId, "1200"], {
      cwd: REPO_ROOT,
      env: { ...process.env },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let out = "";
    let err = "";
    const timer = setTimeout(() => child.kill(), 10_000);
    child.stdout.on("data", (d) => (out += d));
    child.stderr.on("data", (d) => (err += d));
    child.on("error", (e) => {
      clearTimeout(timer);
      reject(e);
    });
    child.on("close", () => {
      clearTimeout(timer);
      const line = out.split("\n").find((l) => l.startsWith("ACKS="));
      if (!line) {
        reject(new Error(`adapter child produced no ACKS line; stdout=${out} stderr=${err}`));
        return;
      }
      resolve(JSON.parse(line.slice("ACKS=".length)) as Ack[]);
    });
  });
}

function displayed(acks: Ack[]): Ack[] {
  return acks.filter((a) => a.state === "displayed_to_client");
}

type HostApi = {
  list: () => Promise<Array<{ id: string }>>;
  prompt: (sessionID: string, text: string) => Promise<void>;
  get?: (sessionID: string) => Promise<{ directory?: string } | undefined>;
  create?: () => Promise<{ id: string }>;
};

async function startOpenCode1(dir: string, api: HostApi): Promise<void> {
  await openCodePlugin.server({
    directory: dir,
    client: { session: { list: api.list, prompt_async: api.prompt } },
  });
}

async function startOpenCode2(dir: string, api: HostApi): Promise<void> {
  const close = await openCodePlugin.setup({
    mcp: { transform: async (fn: (editor: { get: (name: string) => unknown; set: (name: string, config: unknown) => void }) => void) => fn({ get: () => undefined, set: () => {} }) },
    location: { directory: dir },
    event: {
      subscribe: (opts: { signal: AbortSignal }) => ({
        [Symbol.asyncIterator]: async function* () {
          yield { type: "session.updated", properties: { sessionID: "s1" } };
          await new Promise<void>((resolve) =>
            opts.signal.addEventListener("abort", () => resolve(), { once: true }),
          );
        },
      }),
    },
    session: {
      get: api.get ?? (async () => ({ directory: dir })),
      create: api.create ?? (async () => ({ id: "s1" })),
      prompt: (args: { text: string }) => api.prompt("s1", args.text),
    },
  });
  cleanup.push(close);
}

describe("adapter host-inbox delivery ack semantics", () => {
  it("does not ack displayed when OpenCode 1 prompt_async rejects", async () => {
    const dir = mkdtempSync(join(runtime, "oc1-reject-"));
    let prompts = 0;
    await startOpenCode1(dir, {
      list: async () => [{ id: "s1" }],
      prompt: async () => {
        prompts++;
        throw new Error("prompt_async rejected");
      },
    });
    const acks = await spawnAdapter("opencode", dir, "msg-oc1-reject");
    expect(displayed(acks)).toHaveLength(0);
    expect(prompts).toBe(1);
  });

  it("does not ack displayed when OpenCode 1 finds no session", async () => {
    const dir = mkdtempSync(join(runtime, "oc1-nosession-"));
    let prompts = 0;
    await startOpenCode1(dir, {
      list: async () => [],
      prompt: async () => {
        prompts++;
      },
    });
    const acks = await spawnAdapter("opencode", dir, "msg-oc1-nosession");
    expect(displayed(acks)).toHaveLength(0);
    expect(prompts).toBe(0);
  });

  it("does not ack displayed when OpenCode 1 session.list rejects", async () => {
    const dir = mkdtempSync(join(runtime, "oc1-listfail-"));
    let prompts = 0;
    await startOpenCode1(dir, {
      list: async () => {
        throw new Error("session list rejected");
      },
      prompt: async () => {
        prompts++;
      },
    });
    const acks = await spawnAdapter("opencode", dir, "msg-oc1-listfail");
    expect(displayed(acks)).toHaveLength(0);
    expect(prompts).toBe(0);
  });

  it("does not ack displayed when OpenCode 2 prompt rejects", async () => {
    const dir = mkdtempSync(join(runtime, "oc2-reject-"));
    let prompts = 0;
    await startOpenCode2(dir, {
      list: async () => [{ id: "s1" }],
      prompt: async () => {
        prompts++;
        throw new Error("session prompt rejected");
      },
    });
    const acks = await spawnAdapter("opencode", dir, "msg-oc2-reject");
    expect(displayed(acks)).toHaveLength(0);
    expect(prompts).toBe(1);
  });

  it("lets the same message succeed after an explicit rejection", async () => {
    let reject = true;
    let prompts = 0;
    const dir = mkdtempSync(join(runtime, "retry-"));
    await startOpenCode1(dir, {
      list: async () => [{ id: "s1" }],
      prompt: async () => {
        prompts++;
        if (reject) throw new Error("prompt_async rejected");
      },
    });

    const first = await spawnAdapter("opencode", dir, "msg-retry-same");
    expect(displayed(first)).toHaveLength(0);

    reject = false;
    const second = await spawnAdapter("opencode", dir, "msg-retry-same");
    expect(displayed(second)).toHaveLength(1);
    expect(prompts).toBe(2);
  });

  it("does not acknowledge before a delayed async host accepts", async () => {
    const dir = mkdtempSync(join(runtime, "delayed-"));
    let prompts = 0;
    await startOpenCode1(dir, {
      list: async () => [{ id: "s1" }],
      prompt: async () => {
        prompts++;
        await new Promise((resolve) => setTimeout(resolve, 200));
      },
    });
    const acks = await spawnAdapter("opencode", dir, "msg-delayed");
    expect(prompts).toBe(1);
    const shown = displayed(acks);
    expect(shown).toHaveLength(1);
    expect(shown[0].atMs).toBeGreaterThanOrEqual(150);
  });
});