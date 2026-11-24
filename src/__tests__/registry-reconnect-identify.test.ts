import { describe, expect, it, vi } from "vitest";
import { ChannelClientRuntime } from "../client/channel-client-runtime.js";
import type { AgentRegistration } from "../types/messages.js";

/**
 * A registry restart drops the row and the WebSocket mapping. The adapter gets
 * `ws.open` on reconnect; it must re-register and re-identify immediately, not
 * wait for the 30s heartbeat, or the target looks healthy while being unable to
 * receive targeted messages.
 */
describe("ChannelClientRuntime reconnect", () => {
  it("re-registers and re-identifies on a fresh socket", async () => {
    const registration = { agentId: "client-a" } as AgentRegistration;
    const registered: AgentRegistration[] = [];
    const identified: string[] = [];
    const transport = {
      registerClient: vi.fn(async (r: AgentRegistration) => {
        registered.push(r);
      }),
      deregisterClient: vi.fn(async () => true),
      identifyWebSocket: vi.fn((_ws: unknown, agentId: string) => {
        identified.push(agentId);
      }),
    };
    const runtime = new ChannelClientRuntime({ transport: transport as never });
    const internals = runtime as unknown as {
      currentAgentId: string | null;
      activeRegistration: AgentRegistration | null;
      ws: { readyState: number } | null;
      refreshRegistration: () => Promise<void>;
    };
    internals.currentAgentId = "client-a";
    internals.activeRegistration = registration;
    internals.ws = { readyState: 1 };

    await internals.refreshRegistration();

    expect(registered).toEqual([registration]);
    expect(identified).toEqual(["client-a"]);
  });

  it("is a no-op before the client identifies itself", async () => {
    const transport = {
      registerClient: vi.fn(),
      deregisterClient: vi.fn(),
      identifyWebSocket: vi.fn(),
    };
    const runtime = new ChannelClientRuntime({ transport: transport as never });
    await (runtime as unknown as { refreshRegistration: () => Promise<void> }).refreshRegistration();
    expect(transport.registerClient).not.toHaveBeenCalled();
  });
});
