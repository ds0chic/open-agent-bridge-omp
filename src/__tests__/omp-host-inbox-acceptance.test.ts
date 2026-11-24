import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import openAgentBridge from "../client/omp-extension/agent-bridge.js";
import { deliverViaHostInbox, hostInboxSocketPath } from "../client/host-inbox-socket.js";

/**
 * M-A contract expansion: the OMP listener must speak the same ack/rejected
 * protocol as the OpenCode listener. A turn that was not accepted must be
 * rejected (and remain retryable), never acknowledged as delivered; an id is
 * remembered only after acceptance.
 */

type Handler = (event: unknown, ctx: unknown) => unknown;

const runtimeDirs: string[] = [];
const savedRuntime = process.env.XDG_RUNTIME_DIR;

function context(sessionId: string) {
	return {
		mode: "tui",
		agent: { kind: "main" as const },
		cwd: "/proj",
		sessionManager: {
			getSessionId: () => sessionId,
			getSessionName: () => "review",
			getCwd: () => "/proj",
		},
	};
}

afterEach(() => {
	for (const dir of runtimeDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
	if (savedRuntime === undefined) delete process.env.XDG_RUNTIME_DIR;
	else process.env.XDG_RUNTIME_DIR = savedRuntime;
	vi.restoreAllMocks();
});

describe("OMP host inbox acceptance protocol", () => {
	it("rejects a turn the host failed to start and accepts the retry", async () => {
		const runtime = mkdtempSync(join(tmpdir(), "oab-omp-ack-"));
		runtimeDirs.push(runtime);
		process.env.XDG_RUNTIME_DIR = runtime;

		const handlers = new Map<string, Handler>();
		const turned: string[] = [];
		let failNext = true;
		openAgentBridge({
			on: (event: string, handler: Handler) => handlers.set(event, handler),
			sendMessage: (message: { content: string }) => {
				if (failNext) {
					failNext = false;
					throw new Error("OMP refused the follow-up turn");
				}
				turned.push(message.content);
			},
		} as never);

		const handler = (name: string): Handler => {
			const found = handlers.get(name);
			if (!found) throw new Error(`handler ${name} was not registered`);
			return found;
		};
		await handler("session_start")(null, context("s1"));

		const socketPath = hostInboxSocketPath(process.pid, process.env);
		const rejected = await deliverViaHostInbox("first attempt", {
			socketPath,
			id: "m-fail",
			sessionId: "s1",
			timeoutMs: 400,
		});
		expect(rejected.ok).toBe(false);
		expect(rejected.kind).toBe("pre_native");
		expect(rejected.detail).toMatch(/refused the follow-up turn|reject/i);
		expect(turned).toEqual([]);

		const retried = await deliverViaHostInbox("first attempt", {
			socketPath,
			id: "m-fail",
			sessionId: "s1",
			timeoutMs: 400,
		});
		expect(retried).toMatchObject({ ok: true, kind: "accepted" });
		expect(turned).toEqual(["first attempt"]);

		await handler("session_shutdown")(null, context("s1"));
	});
});
