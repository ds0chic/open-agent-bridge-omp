import { describe, expect, it, vi } from "vitest";
import { ChannelClientRuntime } from "../client/channel-client-runtime.js";
import { OmpClientProfile } from "../client/profiles/omp-client-profile.js";
import { McpAgentBridge } from "../mcp/adapter.js";
import type { AgentRegistration } from "../types/messages.js";

/**
 * D-08 / ID-5 (real repro, recovery role): a transient registry rejection
 * (HTTP 500) during activation or during a native-session rebind leaves the
 * adapter believing it is registered while no row and no WS mapping exist, and
 * nothing retries. One transient failure must heal by itself.
 */

const registration = { agentId: "client-retry" } as AgentRegistration;

function fakeTransport(register: (call: number) => Promise<void>) {
	let calls = 0;
	return {
		calls: () => calls,
		transport: {
			registerClient: vi.fn(async () => {
				calls++;
				await register(calls);
			}),
			deregisterClient: vi.fn(async () => true),
			identifyWebSocket: vi.fn(),
			sendHeartbeat: vi.fn(async () => {}),
			connectWebSocket: () => ({ readyState: 1, close: () => {} }),
		},
	};
}

describe("transient registration failures heal without a restart", () => {
	it("D-08: activates through one transient registration error", async () => {
		const fake = fakeTransport(async (call) => {
			if (call === 1) throw new Error("HTTP 500 registering client");
		});
		const runtime = new ChannelClientRuntime({ transport: fake.transport as never });
		try {
			await runtime.activateClient(registration, 60_000);
			expect(fake.calls()).toBeGreaterThanOrEqual(2);
			expect(fake.transport.identifyWebSocket).toHaveBeenCalled();
			expect(runtime.getWebSocket()).not.toBeNull();
		} finally {
			await runtime.destroyRuntime();
		}
	});

	it("ID-5: rebinds to a new native session after one transient registration error", async () => {
		const fake = fakeTransport(async (call) => {
			if (call === 1) throw new Error("HTTP 500 registering client");
		});
		const runtime = new ChannelClientRuntime({ transport: fake.transport as never });
		const bridge = new McpAgentBridge({ auto: false, projectPath: "/proj", identity: "global" });
		const subject = bridge as unknown as {
			clientProfile: OmpClientProfile;
			clientAgentId: string | null;
			nativeSession: { client: "omp"; id: string } | null;
			detectedClientName: string;
			detectedClientVersion: string;
			detectedProjectName: string;
			detectedProjectType: string;
			resolvedProjectPath: string;
			retiredAgentIds: Set<string>;
			channelRuntime: ChannelClientRuntime;
			syncRegistryToLocalStore: () => Promise<void>;
			rebindNativeSession: (next: { binding: { client: "omp"; id: string } } | null) => Promise<void>;
		};
		subject.clientProfile = new OmpClientProfile();
		subject.clientAgentId = "client-old-session";
		subject.nativeSession = { client: "omp", id: "session-old" };
		subject.detectedClientName = "omp-coding-agent";
		subject.detectedClientVersion = "18.18.0";
		subject.detectedProjectName = "proj";
		subject.detectedProjectType = "node";
		subject.resolvedProjectPath = "/proj";
		subject.retiredAgentIds = new Set();
		subject.channelRuntime = runtime;
		subject.syncRegistryToLocalStore = vi.fn(async () => {});
		try {
			await subject.rebindNativeSession({ binding: { client: "omp", id: "session-new" } });
			expect(fake.calls()).toBeGreaterThanOrEqual(2);
			expect(subject.clientAgentId).not.toBe("client-old-session");
			expect(runtime.getWebSocket()).not.toBeNull();
		} finally {
			await runtime.destroyRuntime();
		}
	});
});
