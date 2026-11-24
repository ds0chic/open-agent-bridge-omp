import { describe, expect, it, vi } from "vitest";
import { ChannelClientRuntime } from "../client/channel-client-runtime.js";

/**
 * D-04 (real repro, recovery role): a `ws` error nulls the runtime's socket and
 * the following close event is ignored, so `scheduleReconnect` never runs. A
 * transient WS error must not permanently cancel reconnection.
 */

describe("ChannelClientRuntime reconnect after a socket error", () => {
	it("reconnects when an error precedes the close of the same socket", async () => {
		vi.useFakeTimers();
		let connects = 0;
		const transport = {
			connectWebSocket: (handlers: { onError: () => void; onClose: (code: number) => void }) => {
				connects++;
				setTimeout(() => handlers.onError(), 0);
				setTimeout(() => handlers.onClose(1006), 1);
				return { readyState: 0, close: () => {} };
			},
			registerClient: vi.fn(async () => {}),
			deregisterClient: vi.fn(async () => true),
			identifyWebSocket: vi.fn(),
			sendHeartbeat: vi.fn(async () => {}),
		};
		const runtime = new ChannelClientRuntime({
			transport: transport as never,
			reconnectDelayMs: 10,
			maxReconnectAttempts: 5,
		});
		try {
			runtime.connect();
			await vi.advanceTimersByTimeAsync(2_000);
			expect(connects).toBeGreaterThan(1);
		} finally {
			await runtime.destroyRuntime();
			vi.useRealTimers();
		}
	});
});
