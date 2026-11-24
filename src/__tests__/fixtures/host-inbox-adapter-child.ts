/**
 * Test fixture: run the REAL adapter delivery path in this process, which is a
 * child of the test process (its ppid owns the host inbox socket). The host
 * API is never mocked here — the listener the parent runs decides whether the
 * frame becomes a turn; this process only reports the acks it posted.
 *
 * argv: <client: "opencode"> <projectDir> <messageId> [waitMs]
 */
import { OpenCodeClientProfile } from "../../client/profiles/opencode-client-profile.js";
import { McpAgentBridge } from "../../mcp/adapter.js";

const [client, projectDir, messageId, waitArg] = process.argv.slice(2);
const waitMs = Number(waitArg ?? 1200);
const startedAt = Date.now();

const bridge = new McpAgentBridge({ auto: false, projectPath: projectDir, identity: "global" });

type AdapterInternals = {
  clientProfile: unknown;
  resolvedProjectPath: string;
  postChannelAck: (ack: {
    conversationId: string;
    messageId: string;
    state: string;
    detail?: string;
    actorId: string;
    actorType: "bridge";
    timestamp: number;
    attemptCount?: number;
  }) => Promise<void>;
  deliverChannelMessage: (message: unknown) => void;
};

const internals = bridge as unknown as AdapterInternals;
internals.clientProfile = new OpenCodeClientProfile();
internals.resolvedProjectPath = projectDir;

const acks: Array<{ state: string; detail?: string; atMs: number }> = [];
internals.postChannelAck = async (ack) => {
  acks.push({ state: ack.state, detail: ack.detail, atMs: Date.now() - startedAt });
};

internals.deliverChannelMessage({
  conversationId: "conv-host-ack-test",
  messageId,
  fromAgentId: "client-sender",
  kind: "chat",
  content: "hello from the adapter",
  createdAt: Date.now(),
});

setTimeout(() => {
  console.log(`ACKS=${JSON.stringify(acks)}`);
  process.exit(0);
}, waitMs);
