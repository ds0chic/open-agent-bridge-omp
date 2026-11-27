import { describe, expect, it } from "vitest";
import { tuiConversationThreadId } from "../client/codex-app-server-bridge.js";

// Real Codex 0.172 sequence (bridge log 2026-11-27): the TUI started its
// conversation thread, then an ephemeral helper thread that the app-server
// closed ~60s later. Delivery must stay on the conversation thread.
describe("tuiConversationThreadId", () => {
  it("adopts the TUI's conversation thread", () => {
    expect(tuiConversationThreadId({ thread: { id: "01a21c0d-main", ephemeral: false } })).toBe("01a21c0d-main");
    expect(tuiConversationThreadId({ thread: { id: "01a21c0d-main" } })).toBe("01a21c0d-main");
    expect(tuiConversationThreadId({ threadId: "flat-id" })).toBe("flat-id");
  });

  it("ignores an ephemeral helper thread", () => {
    expect(
      tuiConversationThreadId({ thread: { id: "01a21c0f-helper", ephemeral: true, environments: [] } }),
    ).toBeNull();
  });

  it("ignores results without a thread id", () => {
    expect(tuiConversationThreadId(undefined)).toBeNull();
    expect(tuiConversationThreadId({ thread: {} })).toBeNull();
    expect(tuiConversationThreadId("x")).toBeNull();
  });
});
