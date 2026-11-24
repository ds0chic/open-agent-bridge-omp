import { describe, expect, it, vi } from "vitest";
import { ChannelClientRuntime } from "../client/channel-client-runtime.js";

/**
 * D-05 (real repro, recovery role): after the reconnect budget is exhausted the
 * runtime keeps the row healthy but never opens another socket, so the session
 * stays unreachable until it restarts. A registry that comes back after the
 * budget must still be picked up automatically (slow probe), without changing
 * the "registry survives repeated flaps" contract.
 */

describe("ChannelClientRuntime reconnect budget", () => {
	it("keeps probing after the fast retry budget is exhausted", async () => {
		vi.useFakeTimers();
		let connects = 0;
		const transport = {
			connectWebSocket: (handlers: { onClose: (code: number) => void }) => {
				connects++;
				setTimeout(() => handlers.onClose(1006), 0);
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
			maxReconnectAttempts: 3,
		});
		try {
			runtime.connect();
			await vi.advanceTimersByTimeAsync(5_000);
			const exhausted = connects;
			expect(exhausted).toBeGreaterThan(1);

			// The registry is reachable again; the runtime must try again on its own.
			await vi.advanceTimersByTimeAsync(120_000);
			expect(connects).toBeGreaterThan(exhausted);
		} finally {
			await runtime.destroyRuntime();
			vi.useRealTimers();
		}
	});
});
