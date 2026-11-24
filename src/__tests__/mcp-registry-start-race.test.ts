import { beforeEach, describe, expect, it, vi } from "vitest";

const instances: FakeRegistry[] = [];
let startResults: Array<Error | null> = [];

class FakeRegistry {
	stop = vi.fn(async () => {});
	constructor() {
		instances.push(this);
	}
	async start(): Promise<void> {
		const result = startResults.shift() ?? null;
		if (result) throw result;
	}
}

vi.mock("../registry/server.js", () => ({ RegistryServer: FakeRegistry }));

const { McpAgentBridge } = await import("../mcp/adapter.js");

const portTaken = () => Object.assign(new Error("port taken"), { code: "EADDRINUSE" });

function bridgeWith(available: boolean[]) {
	const bridge = new McpAgentBridge({ auto: true, projectPath: "/proj", identity: "global" });
	const internals = bridge as unknown as {
		registry: { isAvailable(): Promise<boolean> };
		embeddedRegistry: unknown;
		ensureInfrastructure(): Promise<void>;
	};
	internals.registry = { isAvailable: async () => available.shift() ?? false };
	return internals;
}

describe("embedded registry startup race", () => {
	beforeEach(() => {
		instances.length = 0;
		startResults = [];
	});

	it("joins the registry another adapter just started", async () => {
		startResults = [portTaken()];
		const bridge = bridgeWith([false, true]);

		await expect(bridge.ensureInfrastructure()).resolves.toBeUndefined();

		expect(bridge.embeddedRegistry).toBeNull();
		expect(instances).toHaveLength(1);
		expect(instances[0]?.stop).toHaveBeenCalledOnce();
	});

	it("takes over when the port holder went away", async () => {
		startResults = [portTaken(), null];
		const bridge = bridgeWith([false, false]);

		await bridge.ensureInfrastructure();

		expect(instances).toHaveLength(2);
		expect(bridge.embeddedRegistry).toBe(instances[1]);
	});

	it("does not retry unrelated startup failures", async () => {
		startResults = [new Error("disk full")];
		const bridge = bridgeWith([false]);

		await expect(bridge.ensureInfrastructure()).rejects.toThrow("disk full");
		expect(instances).toHaveLength(1);
	});
});
