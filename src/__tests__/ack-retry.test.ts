import { describe, expect, it, vi } from "vitest";
import { McpAgentBridge } from "../mcp/adapter.js";

/**
 * D-09 (real repro, recovery role): a lost terminal ACK POST (registry down or
 * 500) is only logged, so a pre-native `failed` ack never reaches the registry,
 * the message stays `unknown` and non-resendable, and nothing retries after the
 * registry heals. The adapter must retry a terminal ack until the registry
 * accepts it.
 */

describe("terminal channel ack retry", () => {
	it("retries a failed ack POST until the registry accepts it", async () => {
		vi.useFakeTimers();
		const bridge = new McpAgentBridge({ auto: false, projectPath: "/proj", identity: "global" });
		const subject = bridge as unknown as {
			channelRuntime: { acknowledgeMessage: (ack: unknown) => Promise<void> };
			postChannelAck: (ack: {
				conversationId: string;
				messageId: string;
				state: "failed";
				actorId: string;
				actorType: "bridge";
				detail?: string;
			}) => Promise<void>;
		};
		let calls = 0;
		const accepted: unknown[] = [];
		subject.channelRuntime = {
			acknowledgeMessage: async (ack) => {
				calls++;
				if (calls === 1) throw new Error("Channel ack failed: 500");
				accepted.push(ack);
			},
		};
		try {
			const pending = subject.postChannelAck({
				conversationId: "conv-ack",
				messageId: "msg-ack",
				state: "failed",
				actorId: "client-omp",
				actorType: "bridge",
				detail: "native delivery rejected",
			});
			await vi.advanceTimersByTimeAsync(15_000);
			await pending;

			expect(calls).toBeGreaterThanOrEqual(2);
			expect(accepted).toHaveLength(1);
		} finally {
			vi.useRealTimers();
		}
	});
});
