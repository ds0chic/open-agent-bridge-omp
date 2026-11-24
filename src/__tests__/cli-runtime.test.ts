import { describe, it, expect, beforeEach, afterEach } from "vitest";
import { mkdtempSync, rmSync, existsSync } from "node:fs";
import { createServer } from "node:http";
import type { Server } from "node:http";
import { tmpdir } from "node:os";
import { join, sep } from "node:path";
import {
  resolveCliEntry,
  readDaemonMeta,
  writeDaemonMeta,
  clearDaemonMeta,
  readPid,
  metaFilePath,
  isPidAlive,
  whichBinary,
  isOnPath,
  ensureRegistry,
} from "../cli/lib/runtime.js";

describe("resolveCliEntry", () => {
  it("points at an existing compiled entry, never at src/cli/index.js", () => {
    const entry = resolveCliEntry();
    expect(entry).toMatch(/cli[\\/]index\.js$/);
    expect(existsSync(entry)).toBe(true);
    // Regression: a source run (tsx) used to return the nonexistent
    // src/cli/index.js, which made the spawned MCP server die with
    // MODULE_NOT_FOUND.
    expect(entry.split(sep)).toContain("dist");
  });
});

describe("daemon meta", () => {
  let dir: string;

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), "oab-rt-"));
  });

  afterEach(() => {
    rmSync(dir, { recursive: true, force: true });
  });

  it("round-trips pid + port", () => {
    writeDaemonMeta(dir, { pid: 12345, port: 4998 });
    expect(readDaemonMeta(dir)).toEqual({ pid: 12345, port: 4998 });
    expect(readPid(dir)).toBe(12345);
  });

  it("returns null when no meta file exists", () => {
    expect(readDaemonMeta(dir)).toBeNull();
    expect(readPid(dir)).toBeNull();
  });

  it("clears the meta file", () => {
    writeDaemonMeta(dir, { pid: 1, port: 4999 });
    expect(existsSync(metaFilePath(dir))).toBe(true);
    clearDaemonMeta(dir);
    expect(existsSync(metaFilePath(dir))).toBe(false);
    expect(readDaemonMeta(dir)).toBeNull();
  });

  it("treats a corrupt/invalid meta file as absent", () => {
    writeDaemonMeta(dir, { pid: -1, port: 4999 });
    expect(readDaemonMeta(dir)).toBeNull();
  });
});

describe("isPidAlive", () => {
  it("is true for the current process", () => {
    expect(isPidAlive(process.pid)).toBe(true);
  });

  it("is false for an almost-certainly-dead PID", () => {
    expect(isPidAlive(2_147_483_646)).toBe(false);
  });
});

describe("whichBinary / isOnPath", () => {
  it("resolves a binary that exists (node)", () => {
    expect(whichBinary("node")).not.toBeNull();
    expect(isOnPath("node")).toBe(true);
  });

  it("returns null for a non-existent binary", () => {
    expect(whichBinary("oab-definitely-not-a-real-binary-xyz")).toBeNull();
    expect(isOnPath("oab-definitely-not-a-real-binary-xyz")).toBe(false);
  });
});

describe("ensureRegistry", () => {
  // A supervisor that cannot tell "already running" from "down" spawns a second
  // registry. The launchers must answer from /health before they spawn anything;
  // a registry spawned by someone else must be reused, never duplicated.
  let dir: string;
  let server: Server;
  let port: number;

  beforeEach(async () => {
    dir = mkdtempSync(join(tmpdir(), "oab-ensure-"));
    server = createServer((req, res) => {
      if (req.url === "/health") {
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify({ status: "ok", agents: 0 }));
        return;
      }
      res.statusCode = 404;
      res.end();
    });
    const listening = Promise.withResolvers<void>();
    server.listen(0, "127.0.0.1", () => listening.resolve());
    await listening.promise;
    const address = server.address();
    if (address === null || typeof address === "string") {
      throw new Error("test registry did not bind a TCP address");
    }
    port = address.port;
  });

  afterEach(async () => {
    const closed = Promise.withResolvers<void>();
    server.close(() => closed.resolve());
    await closed.promise;
    rmSync(dir, { recursive: true, force: true });
  });

  it("reuses a healthy registry and never starts a daemon", async () => {
    const result = await ensureRegistry({ port, cwd: dir, registryUrl: `http://127.0.0.1:${port}` });
    expect(result.started).toBe(false);
    // startDaemon writes the pid file before it polls; no file means no spawn.
    expect(readDaemonMeta(dir)).toBeNull();
    expect(server.listening).toBe(true);
  });
});
