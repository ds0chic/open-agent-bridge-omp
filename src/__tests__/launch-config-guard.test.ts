import { spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { RegistryServer } from "../registry/server.js";

/**
 * M-B expansion: `oab claude` rewrites an existing `.mcp.json` entry to pin the
 * registry URL. An unreadable file must not be treated as "nothing to pin" and
 * silently ignored while the launcher reports success — no launch, no write,
 * path + meaningful error and a nonzero CLI exit.
 *
 * Drives the real CLI against an owned private registry and cwd; the ccr
 * launcher points at a throwaway script whose only effect is a marker file, so
 * "did the launcher continue past the config failure" is observable. The
 * registry runs in this process, so the CLI child is spawned asynchronously —
 * a blocking spawn would starve the registry's accept loop.
 */

const WIN = process.platform === "win32";
const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

interface CliRun {
	code: number | null;
	signal: NodeJS.Signals | null;
	stdout: string;
	stderr: string;
}

function runCli(args: string[], cwd: string, timeoutMs: number): Promise<CliRun> {
	const { promise, resolve, reject } = Promise.withResolvers<CliRun>();
	const child = spawn(process.execPath, args, { cwd, stdio: ["ignore", "pipe", "pipe"] });
	let stdout = "";
	let stderr = "";
	child.stdout?.on("data", (chunk: Buffer | string) => {
		stdout += String(chunk);
	});
	child.stderr?.on("data", (chunk: Buffer | string) => {
		stderr += String(chunk);
	});
	const timer = setTimeout(() => {
		child.kill();
		reject(new Error(`CLI did not exit within ${timeoutMs}ms; stdout=${stdout} stderr=${stderr}`));
	}, timeoutMs);
	child.on("error", (err) => {
		clearTimeout(timer);
		reject(err);
	});
	child.on("close", (code, signal) => {
		clearTimeout(timer);
		resolve({ code, signal, stdout, stderr });
	});
	return promise;
}

describe.skipIf(!WIN)("launch command config guard", () => {
	it("fails closed instead of launching with an unreadable .mcp.json", async () => {
		const dir = mkdtempSync(join(tmpdir(), "oab-launch-guard-"));
		cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
		const project = join(dir, "project");
		mkdirSync(project, { recursive: true });
		const marker = join(dir, "launched.marker");
		const script = join(dir, "launch.ps1");
		writeFileSync(script, `New-Item -ItemType File -Path '${marker}' -Force | Out-Null\n`, "utf8");
		const mcpPath = join(project, ".mcp.json");
		const invalid = '{"mcpServers": {"open-agent-bridge": {"args": [\n';
		writeFileSync(mcpPath, invalid, "utf8");
		const before = readFileSync(mcpPath);

		const registry = new RegistryServer(0, join(dir, "registry.sqlite"));
		cleanups.push(() => registry.stop());
		await registry.start();
		// Test harness: learn the private server's bound port from its socket.
		const privateServer = registry as unknown as { httpServer: { address(): { port: number } } };
		const port = privateServer.httpServer.address().port;

		const repo = process.cwd();
		const result = await runCli(
			[
				join(repo, "node_modules", "tsx", "dist", "cli.mjs"),
				join(repo, "src", "cli", "index.ts"),
				"claude",
				"--project",
				project,
				"--port",
				String(port),
				"--launcher",
				"ccr",
				"--ccr-script",
				script,
			],
			dir,
			20_000,
		);

		expect.soft(readFileSync(mcpPath)).toEqual(before);
		expect.soft(existsSync(marker)).toBe(false);
		// A timed-out/null status must fail, never count as "nonzero exit".
		expect.soft(result.signal).toBeNull();
		expect.soft(typeof result.code).toBe("number");
		expect.soft(result.code).not.toBe(0);
		expect.soft(result.stderr).toContain(mcpPath);
		expect.soft(result.stderr).toMatch(/invalid JSON/i);
	}, 45_000);
});
