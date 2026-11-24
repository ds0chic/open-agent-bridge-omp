/**
 * M-B regressions at the real CLI surface: a malformed existing config must
 * fail loudly with a nonzero exit, name the path and the parse failure, and
 * leave the original bytes untouched — no "written"/"merged"/"Done" success
 * line. Fresh creation must keep working.
 */
import { spawn } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, describe, expect, it } from "vitest";

const REPO_ROOT = fileURLToPath(new URL("../../", import.meta.url));
const TSX = join(REPO_ROOT, "node_modules", "tsx", "dist", "cli.mjs");
const ENTRY = join(REPO_ROOT, "src", "cli", "index.ts");
const MALFORMED = "{ not json\n";

const roots: string[] = [];

afterEach(() => {
  while (roots.length) rmSync(roots.pop() as string, { recursive: true, force: true });
});

function tempRoot(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  roots.push(dir);
  return dir;
}

function runCli(args: string[], cwd: string): Promise<{ code: number | null; stdout: string; stderr: string }> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [TSX, ENTRY, ...args], {
      cwd,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    const timer = setTimeout(() => child.kill(), 30_000);
    child.stdout.on("data", (d) => (stdout += d));
    child.stderr.on("data", (d) => (stderr += d));
    child.on("error", (err) => {
      clearTimeout(timer);
      reject(err);
    });
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve({ code, stdout, stderr });
    });
  });
}

describe("mcp config --write with a malformed existing file", () => {
  it("exits nonzero, names path and parse failure, keeps bytes, prints no success", async () => {
    const dir = tempRoot("oab-mb-cli-");
    const target = join(dir, ".mcp.json");
    writeFileSync(target, MALFORMED, "utf-8");

    const result = await runCli(["mcp", "config", "--write"], dir);

    expect(result.code).not.toBe(0);
    expect(result.stderr).toContain(target);
    expect(result.stderr).toMatch(/invalid JSON/i);
    expect(result.stdout).not.toMatch(/\.mcp\.json written|\.mcp\.json updated/);
    expect(readFileSync(target, "utf-8")).toBe(MALFORMED);
  }, 30_000);

  it("still creates a fresh .mcp.json when none exists", async () => {
    const dir = tempRoot("oab-mb-cli-fresh-");
    const target = join(dir, ".mcp.json");

    const result = await runCli(["mcp", "config", "--write"], dir);

    expect(result.code).toBe(0);
    expect(result.stdout).toContain(".mcp.json written");
    const config = JSON.parse(readFileSync(target, "utf-8")) as { mcpServers?: Record<string, unknown> };
    expect(config.mcpServers?.["open-agent-bridge"]).toBeDefined();
  }, 30_000);
});

describe("opencode install-plugin with a malformed package.json", () => {
  it("exits nonzero before merging, keeps the manifest bytes, prints no Done", async () => {
    const dir = tempRoot("oab-mb-opencode-");
    mkdirSync(join(dir, ".opencode"), { recursive: true });
    const manifest = join(dir, ".opencode", "package.json");
    writeFileSync(manifest, MALFORMED, "utf-8");

    const result = await runCli(["opencode", "install-plugin", "--project", dir], REPO_ROOT);

    expect(result.code).not.toBe(0);
    expect(result.stderr).toContain(manifest);
    expect(result.stderr).toMatch(/invalid JSON/i);
    expect(result.stdout).not.toMatch(/Merged dependencies|Done!/);
    expect(readFileSync(manifest, "utf-8")).toBe(MALFORMED);
  }, 30_000);
});