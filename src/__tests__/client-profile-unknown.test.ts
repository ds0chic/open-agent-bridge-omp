import { describe, expect, it } from "vitest";
import { DefaultClientProfileResolver } from "../client/client-profile-resolver.js";

/**
 * R-UNKNOWN: an unrecognized MCP client must never silently inherit Codex's
 * profile. Codex has exact-session/push semantics; mislabeling an unknown
 * client as Codex silently changes delivery, addressing and resend behavior.
 *
 * The known names below are the literals currently produced by the supported
 * clients (OMP -> omp-coding-agent, Claude Code -> claude-code, Codex inner ->
 * codex-mcp-client, OpenCode -> opencode, Antigravity -> antigravity/agy).
 * They must keep resolving exactly as before.
 */

describe("client profile resolution", () => {
  const resolver = new DefaultClientProfileResolver();

  it.each([
    ["claude-code", "claude"],
    ["claude", "claude"],
    ["codex", "codex"],
    ["codex-cli", "codex"],
    ["codex-mcp-client", "codex"],
    ["opencode", "opencode"],
    ["antigravity", "antigravity"],
    ["agy", "antigravity"],
    ["omp-coding-agent", "omp"],
    ["omp", "omp"],
  ])("resolves the real client name %s to the %s profile", (clientName, expectedId) => {
    expect(resolver.resolve({ clientName }).id).toBe(expectedId);
  });

  it.each(["vscode-llm", "some-future-client"])(
    "rejects unknown client %s instead of silently returning the Codex profile",
    (clientName) => {
      expect(() => resolver.resolve({ clientName })).toThrow(/unsupported|unknown/i);
    },
  );
});
