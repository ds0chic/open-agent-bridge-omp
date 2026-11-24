import { afterEach, describe, expect, it, vi } from "vitest";
import { ChannelClientRuntime } from "../client/channel-client-runtime.js";
import type { AgentRegistration } from "../types/messages.js";

/**
 * R-DIAG: re-registration/rebind/heartbeat failures were swallowed, so an
 * operator saw a healthy-looking client that could not receive. The failure
 * must name the operation, the target and the error; a later healthy heartbeat
 * must stay quiet (no log spam).
 */

const registration = {
	agentId: "client-diag-target",
	name: "proj",
	url: "",
	wsUrl: "",
	port: 0,
	projectPath: "/proj",
	projectName: "proj",
	projectType: "node",
	identity: "global",
} as unknown as AgentRegistration;

function transportStub() {
	return {
		connectWebSocket: () => ({ readyState: 1, close: () => {} }),
		registerClient: vi.fn(async () => {}),
		deregisterClient: vi.fn(async () => true),
		identifyWebSocket: vi.fn(),
		sendHeartbeat: vi.fn(async () => {}),
	};
}

afterEach(() => {
	vi.useRealTimers();
	vi.restoreAllMocks();
});

function loggedText(spy: { mock: { calls: unknown[][] } }): string {
	return spy.mock.calls
		.map((call) => call.map((part) => (typeof part === "string" ? part : String(part))).join(" "))
		.join("\n");
}

describe("ChannelClientRuntime diagnostics", () => {
	it("surfaces a failed re-registration with operation, target and error", async () => {
		const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});
		const transport = transportStub();
		const runtime = new ChannelClientRuntime({ transport: transport as never });
		try {
			await runtime.activateClient(registration, 60_000);

			transport.registerClient.mockRejectedValueOnce(new Error("ECONNREFUSED 127.0.0.1:4999"));
			await expect(runtime.refreshRegistration()).resolves.toBeUndefined();

			const text = loggedText(consoleError);
			expect(text).toMatch(/refresh|re-?register|rebind/i);
			expect(text).toContain("client-diag-target");
			expect(text).toContain("ECONNREFUSED");

			// Recovery: the next successful refresh re-identifies the live socket.
			transport.identifyWebSocket.mockClear();
			await runtime.refreshRegistration();
			expect(transport.identifyWebSocket).toHaveBeenCalled();
		} finally {
			await runtime.destroyRuntime();
		}
	});

	it("surfaces a failed heartbeat re-registration, then stays quiet when healthy", async () => {
		vi.useFakeTimers();
		const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});
		const transport = transportStub();
		const runtime = new ChannelClientRuntime({ transport: transport as never });
		try {
			await runtime.activateClient(registration, 1_000);

			transport.sendHeartbeat.mockRejectedValueOnce(new Error("heartbeat socket closed"));
			transport.registerClient.mockRejectedValueOnce(new Error("re-register failed"));
			await vi.advanceTimersByTimeAsync(1_000);

			const text = loggedText(consoleError);
			expect(text).toMatch(/heartbeat/i);
			expect(text).toContain("client-diag-target");
			expect(text).toContain("re-register failed");

			consoleError.mockClear();
			transport.sendHeartbeat.mockClear();
			await vi.advanceTimersByTimeAsync(1_000);
			expect(transport.sendHeartbeat).toHaveBeenCalledTimes(1);
			expect(loggedText(consoleError)).toBe("");
		} finally {
			await runtime.destroyRuntime();
		}
	});
});
