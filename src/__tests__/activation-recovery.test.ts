import { afterEach, describe, expect, it, vi } from "vitest";
import { ChannelClientRuntime } from "../client/channel-client-runtime.js";
import type { AgentRegistration } from "../types/messages.js";

/**
 * O3 (checklist: recovery after the finite activation budget). `activateClient`
 * spends ~7.7 s on fast retries and then used to give up permanently: the
 * client stayed unregistered with no timer, so only a process restart healed
 * it. The contract now: after the fast budget the runtime keeps probing on a
 * slow schedule (10–30 s) until success, deactivation or disposal, and a
 * retired session is never re-registered.
 *
 * The transport is a boundary stub; timers and the runtime state machine are
 * real.
 */

const registrationA = { agentId: "client-activation-a" } as AgentRegistration;
const registrationB = { agentId: "client-activation-b" } as AgentRegistration;

function transportStub() {
	let healthy = false;
	const attempts: string[] = [];
	const successes: string[] = [];
	const identify = vi.fn();
	const transport = {
		registerClient: vi.fn(async (registration: AgentRegistration) => {
			attempts.push(registration.agentId);
			if (!healthy) throw new Error("registry unavailable during activation");
			successes.push(registration.agentId);
		}),
		deregisterClient: vi.fn(async () => true),
		identifyWebSocket: identify,
		sendHeartbeat: vi.fn(async () => {}),
		connectWebSocket: () => ({ readyState: 1, close: () => {} }),
	};
	return {
		transport: transport as never,
		attempts,
		successes,
		identify,
		heal: () => {
			healthy = true;
		},
	};
}

afterEach(() => {
	vi.useRealTimers();
	vi.restoreAllMocks();
});

async function exhaustFastBudget(runtime: ChannelClientRuntime): Promise<void> {
	const activation = runtime.activateClient(registrationA, 60_000).catch(() => "rejected" as const);
	await vi.advanceTimersByTimeAsync(8_000);
	await activation;
}

describe("activation recovery after the fast retry budget", () => {
	it("keeps probing and registers once the registry returns", async () => {
		vi.useFakeTimers();
		const fake = transportStub();
		const runtime = new ChannelClientRuntime({ transport: fake.transport, reconnectDelayMs: 5_000 });

		try {
			await exhaustFastBudget(runtime);
			const afterBudget = fake.attempts.length;
			expect(afterBudget).toBeGreaterThan(1);
			expect(fake.successes).toEqual([]);

			// Registry comes back more than 7.7 s after the first failure.
			fake.heal();
			const identifyBefore = fake.identify.mock.calls.length;
			await vi.advanceTimersByTimeAsync(35_000);

			expect(fake.attempts.length).toBeGreaterThan(afterBudget);
			expect(fake.successes).toEqual(["client-activation-a"]);
			expect(fake.identify.mock.calls.length).toBeGreaterThan(identifyBefore);
		} finally {
			await runtime.destroyRuntime();
		}
	});

	it("stops probing after deactivation", async () => {
		vi.useFakeTimers();
		const fake = transportStub();
		const runtime = new ChannelClientRuntime({ transport: fake.transport, reconnectDelayMs: 5_000 });

		try {
			await exhaustFastBudget(runtime);
			await runtime.deactivateClient();
			const afterDeactivate = fake.attempts.length;

			fake.heal();
			await vi.advanceTimersByTimeAsync(120_000);
			expect(fake.attempts.length).toBe(afterDeactivate);
		} finally {
			await runtime.destroyRuntime();
		}
	});

	it("does not resurrect the retired session after rebinding", async () => {
		vi.useFakeTimers();
		const fake = transportStub();
		const runtime = new ChannelClientRuntime({ transport: fake.transport, reconnectDelayMs: 5_000 });

		try {
			await exhaustFastBudget(runtime);
			fake.heal();
			await runtime.activateClient(registrationB, 60_000);
			expect(fake.successes).toEqual(["client-activation-b"]);

			const attemptsB = fake.attempts.length;
			await vi.advanceTimersByTimeAsync(120_000);
			expect(fake.attempts.slice(attemptsB)).not.toContain("client-activation-a");
		} finally {
			await runtime.destroyRuntime();
		}
	});
});
