import { describe, expect, it } from "vitest";
import { buildStableClientAgentId } from "../mcp/adapter.js";

/** Clients without a native session id retain project-scoped addresses. */

describe("buildStableClientAgentId", () => {
  it("keeps non-session-bound clients in different projects distinct", () => {
    expect(buildStableClientAgentId("antigravity-client", "/w/a", "ticket-1")).not.toBe(
      buildStableClientAgentId("antigravity-client", "/w/b", "ticket-1"),
    );
  });

  it("produces different ids for different identities (same client+project)", () => {
    const a = buildStableClientAgentId("antigravity-client", "/w/a", "ticket-1");
    const b = buildStableClientAgentId("antigravity-client", "/w/a", "ticket-2");
    expect(a).not.toBe(b);
  });

  it("treats omitted identity as 'global'", () => {
    expect(buildStableClientAgentId("claude-code", "/w/a")).toBe(
      buildStableClientAgentId("claude-code", "/w/a", "global"),
    );
  });

  it("keeps the client- prefix and clientName for readability", () => {
    expect(buildStableClientAgentId("codex-cli", "/w/a", "global")).toMatch(/^client-codex-cli-[0-9a-f]{12}$/);
  });
});
