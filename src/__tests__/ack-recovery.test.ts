import { afterEach, describe, expect, it, vi } from "vitest";
import { McpAgentBridge } from "../mcp/adapter.js";

/**
 * O3 terminal-ACK recovery beyond the fast retry budget.
 *
 * Current production code retries a terminal ACK 30 times at 2 s (60 s) and
 * then gives up: a registry outage longer than that leaves the message
 * `unknown` until the process restarts. The required behavior is a bounded
 * fast phase followed by slow probes (10–30 s) until success or close, with
 * the pending terminal ACK queued/coalesced and replayable on reconnect.
 *
 * This test uses an explicitly labeled synthetic transport boundary (the
 * runtime's `acknowledgeMessage`), not the real registry, and advances fake
 * timers only in bounded steps (never runAll with perpetual timers).
 */

type TerminalAck = {
  conversationId: string;
  messageId: string;
  state: "failed";
  actorId: string;
  actorType: "bridge";
  attemptCount?: number;
  detail?: string;
};

type AckSubject = {
  clientAgentId: string | null;
  channelRuntime: {
    acknowledgeMessage: (ack: unknown) => Promise<void>;
    handleRawMessage: (raw: string) => void;
  };
  postChannelAck: (ack: TerminalAck) => Promise<void>;
};

const cleanups: Array<() => void> = [];

afterEach(() => {
  for (const cleanup of cleanups.splice(0).reverse()) cleanup();
  vi.useRealTimers();
});

describe("terminal ACK recovery beyond the fast budget", () => {
  it("keeps probing past 60 s and accepts the ACK after the outage", async () => {
    vi.useFakeTimers();
    const bridge = new McpAgentBridge({ auto: false, projectPath: "/proj", identity: "global" });
    const subject = bridge as unknown as AckSubject;

    let calls = 0;
    let outage = true;
    const accepted: unknown[] = [];
    subject.channelRuntime.acknowledgeMessage = async (ack) => {
      calls++;
      if (outage) throw new Error("Channel ack failed: synthetic outage");
      accepted.push(ack);
    };

    const pending = subject.postChannelAck({
      conversationId: "conv-ack-recovery",
      messageId: "msg-ack-recovery",
      state: "failed",
      actorId: "client-omp",
      actorType: "bridge",
      detail: "native delivery rejected",
    });

    // Cross the old 30 × 2 s = 60 s budget and let one 10 s slow probe fire.
    await vi.advanceTimersByTimeAsync(75_000);
    expect(calls).toBeGreaterThan(30);

    outage = false;
    // Slow probes are at most 30 s apart.
    await vi.advanceTimersByTimeAsync(35_000);
    await pending;

    expect(accepted).toHaveLength(1);
    expect(accepted[0]).toMatchObject({
      conversationId: "conv-ack-recovery",
      messageId: "msg-ack-recovery",
      state: "failed",
      actorId: "client-omp",
      actorType: "bridge",
    });
  }, 30_000);

  it("replays a queued terminal ACK once on WS re-identify and coalesces duplicates", async () => {
    vi.useFakeTimers();
    const bridge = new McpAgentBridge({ auto: false, projectPath: "/proj", identity: "global" });
    const subject = bridge as unknown as AckSubject;
    subject.clientAgentId = "client-omp";

    let outage = true;
    const accepted: unknown[] = [];
    subject.channelRuntime.acknowledgeMessage = async (ack) => {
      if (outage) throw new Error("Channel ack failed: synthetic outage");
      accepted.push(ack);
    };

    const ack: TerminalAck = {
      conversationId: "conv-ack-replay",
      messageId: "msg-ack-replay",
      state: "failed",
      actorId: "client-omp",
      actorType: "bridge",
      attemptCount: 2,
      detail: "native delivery rejected",
    };
    // Two identical semantic ACKs must coalesce into one pending queue entry.
    const first = subject.postChannelAck(ack);
    const second = subject.postChannelAck({ ...ack });
    await vi.advanceTimersByTimeAsync(75_000);
    expect(accepted).toHaveLength(0);

    outage = false;
    subject.channelRuntime.handleRawMessage(JSON.stringify({ type: "identified", agentId: "client-omp" }));
    await vi.advanceTimersByTimeAsync(0);
    await Promise.resolve();
    await Promise.all([first, second]);

    expect(accepted).toHaveLength(1);
    expect(accepted[0]).toMatchObject(ack);
  }, 30_000);
});
