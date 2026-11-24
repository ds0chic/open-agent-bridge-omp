import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { writeCodexProjectConfig, writeMcpConfig } from "../cli/lib/mcp-config.js";

/**
 * M-B expansion writers. A user config that parses but is the wrong shape must
 * not be reported as updated (or fail with a bare TypeError): the writer must
 * name the path and refuse, leaving the bytes untouched. Likewise the Codex
 * section check must match a real TOML section, not a comment or string value.
 */

const dirs: string[] = [];
const entry = { command: "node", args: ["cli.js", "mcp", "start"], env: { AGENT_BRIDGE_PROJECT: "/p" } };

function tempDir(): string {
	const dir = mkdtempSync(join(tmpdir(), "oab-config-guard-"));
	dirs.push(dir);
	return dir;
}

afterEach(() => {
	for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

function writeFailure(action: () => void): Error {
	try {
		action();
	} catch (err) {
		return err as Error;
	}
	throw new Error("expected the config writer to refuse this file");
}

describe("writeMcpConfig wrong-shape roots", () => {
	it("refuses an array root and leaves the bytes untouched", () => {
		const path = join(tempDir(), ".mcp.json");
		writeFileSync(path, "[]\n", "utf8");
		const before = readFileSync(path);

		const error = writeFailure(() => writeMcpConfig(path, entry));

		expect(error.message).toContain(path);
		expect(error.message).toMatch(/invalid JSON|object|root/i);
		expect(readFileSync(path)).toEqual(before);
	});

	it("refuses a null root with a path-bearing error instead of a raw TypeError", () => {
		const path = join(tempDir(), ".mcp.json");
		writeFileSync(path, "null\n", "utf8");
		const before = readFileSync(path);

		const error = writeFailure(() => writeMcpConfig(path, entry));

		expect(error.message).toContain(path);
		expect(error.message).toMatch(/invalid JSON|object|root/i);
		expect(readFileSync(path)).toEqual(before);
	});

	it("refuses a non-object mcpServers value instead of silently dropping the entry", () => {
		const path = join(tempDir(), ".mcp.json");
		writeFileSync(path, '{"mcpServers":[],"keep":1}\n', "utf8");
		const before = readFileSync(path);

		const error = writeFailure(() => writeMcpConfig(path, entry));

		expect(error.message).toContain(path);
		expect(error.message).toMatch(/invalid JSON|object|mcpServers/i);
		expect(readFileSync(path)).toEqual(before);
	});

	it("still merges into a valid object without clobbering unrelated data", () => {
		const path = join(tempDir(), ".mcp.json");
		writeFileSync(path, '{"mcpServers":{"other":{"command":"x"}},"keep":1}\n', "utf8");

		expect(writeMcpConfig(path, entry)).toEqual({ merged: true });
		const written = JSON.parse(readFileSync(path, "utf8")) as {
			mcpServers: Record<string, unknown>;
			keep: number;
		};
		expect(written.mcpServers["open-agent-bridge"]).toEqual(entry);
		expect(written.mcpServers.other).toEqual({ command: "x" });
		expect(written.keep).toBe(1);
	});
});

describe("writeCodexProjectConfig section detection", () => {
	it("writes the real section when the name only appears in a comment", () => {
		const project = tempDir();
		const path = join(project, ".codex", "config.toml");
		mkdirSync(join(project, ".codex"), { recursive: true });
		writeFileSync(path, "# [mcp_servers.open-agent-bridge]\nmodel = \"x\"\n", "utf8");

		const result = writeCodexProjectConfig(project, entry);

		expect(result.written).toBe(true);
		const text = readFileSync(path, "utf8");
		expect(text).toContain("\n[mcp_servers.open-agent-bridge]");
		expect(text).toContain("AGENT_BRIDGE_PROJECT");
		expect(text).toContain("# [mcp_servers.open-agent-bridge]");
	});

	it("writes the real section when the name only appears in a string value", () => {
		const project = tempDir();
		const dir = join(project, ".codex");
		mkdirSync(dir, { recursive: true });
		const path = join(dir, "config.toml");
		writeFileSync(path, 'name = "[mcp_servers.open-agent-bridge]"\n', "utf8");

		const result = writeCodexProjectConfig(project, entry);

		expect(result.written).toBe(true);
		expect(readFileSync(path, "utf8")).toContain("\n[mcp_servers.open-agent-bridge]");
	});

	it("leaves a real existing section alone and writes a fresh file", () => {
		const project = tempDir();
		const dir = join(project, ".codex");
		mkdirSync(dir, { recursive: true });
		const path = join(dir, "config.toml");
		writeFileSync(path, "[mcp_servers.open-agent-bridge]\ncommand = \"node\"\n", "utf8");

		expect(writeCodexProjectConfig(project, entry)).toEqual({ path, written: false });
		expect(readFileSync(path, "utf8")).toBe('[mcp_servers.open-agent-bridge]\ncommand = "node"\n');

		const freshProject = tempDir();
		const fresh = writeCodexProjectConfig(freshProject, entry);
		expect(fresh.written).toBe(true);
		expect(readFileSync(fresh.path, "utf8")).toContain("[mcp_servers.open-agent-bridge]");
	});
});
