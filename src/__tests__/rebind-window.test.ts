import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { listenHostInbox } from "../client/host-inbox-socket.js";
import { ompSessionBindingPath, writeSessionBinding, type SessionBinding } from "../client/native-session.js";
import { OmpClientProfile } from "../client/profiles/omp-client-profile.js";
import { McpAgentBridge } from "../mcp/adapter.js";
import type { ChannelMessage } from "../types/messages.js";

/**
 * D-07 (real repro, recovery role): while a rebind is in flight,
 * `refreshNativeSession()` returns true regardless of the target, so a message
 * addressed to the CURRENT new native id is failed as "native session changed".
 * Only retired/not-current targets may be rejected.
 */

const runtimeDirs: string[] = [];
const savedRuntime = process.env.XDG_RUNTIME_DIR;
afterEach(() => {
	for (const dir of runtimeDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
	if (savedRuntime === undefined) delete process.env.XDG_RUNTIME_DIR;
	else process.env.XDG_RUNTIME_DIR = savedRuntime;
});

function message(overrides: Partial<ChannelMessage> = {}): ChannelMessage {
	return {
		conversationId: "conv-rebind",
		messageId: "msg-rebind-window",
		fromAgentId: "client-sender",
		kind: "chat",
		content: "hello during rebind",
		createdAt: 0,
		...overrides,
	};
}

describe("delivery during a native-session rebind", () => {
	it("delivers a message addressed to the current id while the rebind is in flight", async () => {
		const runtime = mkdtempSync(join(tmpdir(), "oab-rebind-window-"));
		runtimeDirs.push(runtime);
		process.env.XDG_RUNTIME_DIR = runtime;

		const received: string[] = [];
		const close = await listenHostInbox(
			process.ppid,
			(content) => received.push(content),
			process.env,
			() => "session-live",
		);
		try {
			const binding: SessionBinding = { client: "omp", id: "session-live" };
			writeSessionBinding(ompSessionBindingPath(process.ppid, process.env), {
				version: 1,
				client: "omp",
				sessionId: binding.id,
				projectPath: "/proj",
				updatedAt: Date.now(),
			});

			const bridge = new McpAgentBridge({ auto: false, projectPath: "/proj", identity: "global" });
			const subject = bridge as unknown as {
				clientProfile: OmpClientProfile;
				clientAgentId: string | null;
				nativeSession: SessionBinding | null;
				resolvedProjectPath: string;
				sessionRebindInFlight: boolean;
				deliverChannelMessage: (m: ChannelMessage) => void;
				postChannelAck: (ack: { state: string; detail?: string }) => Promise<void>;
			};
			subject.clientProfile = new OmpClientProfile();
			subject.resolvedProjectPath = "/proj";
			subject.nativeSession = binding;
			subject.clientAgentId = "client-current-session";
			subject.sessionRebindInFlight = true;
			const acks: Array<{ state: string; detail?: string }> = [];
			subject.postChannelAck = async (ack) => {
				acks.push(ack);
			};

			subject.deliverChannelMessage(message({ toAgentId: "client-current-session" }));
			await new Promise((resolve) => setTimeout(resolve, 200));

			expect(received).toHaveLength(1);
			expect(received[0]).toContain("hello during rebind");
			expect(acks.at(-1)).toMatchObject({ state: "displayed_to_client" });
			expect(acks.some((ack) => ack.state === "failed")).toBe(false);
		} finally {
			close();
		}
	}, 30_000);
});
