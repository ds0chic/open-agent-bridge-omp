import { mkdtempSync, rmSync } from "node:fs";
import { createConnection } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { deliverViaHostInbox, hostInboxSocketPath, listenHostInbox } from "../client/host-inbox-socket.js";
import openCodePlugin from "../client/opencode-plugin/agent-bridge.js";
import openAgentBridge from "../client/omp-extension/agent-bridge.js";

/**
 * O7: the standalone host-inbox listeners (standard helper, OMP extension,
 * OpenCode 1, OpenCode 2) must speak the same frame contract. Standalone
 * single-file packaging is preserved, so the implementations stay separate —
 * this suite drives the SAME NDJSON frames through real private sockets and
 * asserts the same observable answers. The host "start a turn" callback is the
 * only fixture boundary; sockets, framing and listeners are the production
 * code.
 *
 * Cases: accept only after the callback resolves; reject a callback error and
 * keep the id retryable; one turn for an accepted duplicate and for concurrent
 * duplicates; no ack before an async callback settles; non-frame lines are
 * ignored without swallowing the next frame; exact-session listeners reject a
 * frame bound to another session.
 */

interface Harness {
	socketPath: string;
	turns: string[];
	stop: () => Promise<void>;
}

interface HostOptions {
	/** Async callback: the listener must not ack before it settles. */
	asyncCallback?: boolean;
	/** Listener knows the live native session and can reject mismatches. */
	exactSession?: boolean;
	/** OpenCode 1 session lookup override (empty list or a failure). */
	list?: () => Promise<Array<{ id: string }>>;
}

type TurnFn = (content: string) => Promise<void> | void;

interface Implementation {
	name: string;
	/** The host API is asynchronous (standard/OpenCode); OMP is synchronous. */
	async: boolean;
	start: (turn: TurnFn, options: HostOptions) => Promise<Harness>;
}

let runtime: string;
let savedRuntime: string | undefined;
let pidCounter = 700_000;
const cleanups: Array<() => Promise<void> | void> = [];

beforeEach(() => {
	runtime = mkdtempSync(join(tmpdir(), "oab-frame-contract-"));
	savedRuntime = process.env.XDG_RUNTIME_DIR;
	process.env.XDG_RUNTIME_DIR = runtime;
});

afterEach(async () => {
	while (cleanups.length) await cleanups.pop()?.();
	if (savedRuntime === undefined) delete process.env.XDG_RUNTIME_DIR;
	else process.env.XDG_RUNTIME_DIR = savedRuntime;
	rmSync(runtime, { recursive: true, force: true });
});

async function startStandard(turn: TurnFn, options: HostOptions): Promise<Harness> {
	const pid = ++pidCounter;
	const turns: string[] = [];
	const session = options.exactSession ? "session-live" : undefined;
	const close = await listenHostInbox(
		pid,
		async (content) => {
			turns.push(content);
			await turn(content);
		},
		process.env,
		options.exactSession ? () => session : undefined,
	);
	cleanups.push(() => close());
	return { socketPath: hostInboxSocketPath(pid, process.env), turns, stop: async () => {} };
}

async function startOmp(turn: TurnFn, _options: HostOptions): Promise<Harness> {
	const turns: string[] = [];
	const handlers = new Map<string, (event: unknown, ctx: unknown) => unknown>();
	openAgentBridge({
		on: (event: string, handler: (event: unknown, ctx: unknown) => unknown) => handlers.set(event, handler),
		sendMessage: (message: { content: string }) => {
			turns.push(message.content);
			// OMP's extension API is synchronous; a throw is the rejection path.
			const pending = turn(message.content);
			if (pending && typeof (pending as Promise<void>).then === "function") {
				void (pending as Promise<void>).catch(() => {});
			}
		},
	} as never);
	const context = {
		mode: "tui",
		agent: { kind: "main" as const },
		cwd: "/proj",
		sessionManager: {
			getSessionId: () => "session-live",
			getSessionName: () => "contract",
			getCwd: () => "/proj",
		},
	};
	await handlers.get("session_start")?.(null, context);
	cleanups.push(async () => {
		await handlers.get("session_shutdown")?.(null, context);
		await new Promise((resolve) => setTimeout(resolve, 30));
	});
	return {
		socketPath: hostInboxSocketPath(process.pid, process.env),
		turns,
		stop: async () => {},
	};
}

async function startOpenCode1(turn: TurnFn, options: HostOptions = {}): Promise<Harness> {
	const dir = mkdtempSync(join(runtime, "oc1-"));
	const turns: string[] = [];
	await openCodePlugin.server({
		directory: dir,
		client: {
			session: {
				list: options.list ?? (async () => [{ id: "s1" }]),
				prompt_async: (args: { parts: Array<{ text: string }> }) => {
					const text = args.parts.map((part) => part.text).join("");
					turns.push(text);
					return turn(text);
				},
			},
		},
	} as never);
	return { socketPath: hostInboxSocketPath(process.pid, process.env, dir), turns, stop: async () => {} };
}

async function startOpenCode2(turn: TurnFn): Promise<Harness> {
	const dir = mkdtempSync(join(runtime, "oc2-"));
	const turns: string[] = [];
	const close = await openCodePlugin.setup({
		mcp: {
			transform: async (fn: (editor: { get: (n: string) => unknown; set: (n: string, c: unknown) => void }) => void) =>
				fn({ get: () => undefined, set: () => {} }),
		},
		location: { directory: dir },
		event: {
			subscribe: (opts: { signal: AbortSignal }) => ({
				[Symbol.asyncIterator]: async function* () {
					yield { type: "session.updated", properties: { sessionID: "s1" } };
					await new Promise<void>((resolve) => opts.signal.addEventListener("abort", () => resolve(), { once: true }));
				},
			}),
		},
		session: {
			get: async () => ({ directory: dir }),
			create: async () => ({ id: "s1" }),
			prompt: (args: { text: string }) => {
				turns.push(args.text);
				return turn(args.text);
			},
		},
	} as never);
	cleanups.push(() => close());
	return { socketPath: hostInboxSocketPath(process.pid, process.env, dir), turns, stop: async () => {} };
}

const implementations: Implementation[] = [
	{ name: "standard helper", async: true, start: startStandard },
	{ name: "OMP extension", async: false, start: startOmp },
	{ name: "OpenCode 1", async: true, start: startOpenCode1 },
	{ name: "OpenCode 2", async: true, start: startOpenCode2 },
];

/** Raw NDJSON exchange: resolves when an ack/rejected frame arrives. */
function exchange(socketPath: string, frames: string, id: string): Promise<string> {
	const { promise, resolve } = Promise.withResolvers<string>();
	const socket = createConnection(socketPath);
	let data = "";
	const finish = () => {
		socket.destroy();
		resolve(data);
	};
	const timer = setTimeout(finish, 3_000);
	socket.on("data", (chunk) => {
		data += chunk;
		if (data.includes(`"id":"${id}"`)) {
			clearTimeout(timer);
			finish();
		}
	});
	socket.on("error", () => {
		clearTimeout(timer);
		finish();
	});
	socket.on("connect", () => socket.write(frames));
	return promise;
}

function userFrame(id: string, content: string, sessionId?: string): string {
	return JSON.stringify({
		type: "user",
		...(id ? { id } : {}),
		...(sessionId ? { sessionId } : {}),
		message: { role: "user", content },
	});
}

describe.each(implementations)("host-inbox frame contract: $name", (implementation) => {
	it("acknowledges only after the host callback accepts", async () => {
		let started = 0;
		const turn: TurnFn = implementation.async
			? async () => {
					started++;
					await new Promise((resolve) => setTimeout(resolve, 100));
				}
			: () => {
					started++;
				};
		const host = await implementation.start(turn, { asyncCallback: implementation.async });
		const begin = Date.now();
		const result = await deliverViaHostInbox("hello", {
			socketPath: host.socketPath,
			id: `accept-${implementation.name}`,
			timeoutMs: 2_000,
		});
		expect(result).toMatchObject({ ok: true, kind: "accepted" });
		expect(started).toBe(1);
		if (implementation.async) {
			expect(Date.now() - begin).toBeGreaterThanOrEqual(80);
		}
		await host.stop();
	});

	it("rejects a callback error and keeps the id retryable", async () => {
		let calls = 0;
		const turn: TurnFn = implementation.async
			? async () => {
					calls++;
					if (calls === 1) throw new Error("host refused this turn");
				}
			: () => {
					calls++;
					if (calls === 1) throw new Error("host refused this turn");
				};
		const host = await implementation.start(turn, { asyncCallback: implementation.async });
		const id = `retry-${implementation.name}`;
		const rejected = await deliverViaHostInbox("first", { socketPath: host.socketPath, id, timeoutMs: 2_000 });
		expect(rejected).toMatchObject({ ok: false, kind: "pre_native" });
		expect(rejected.detail).toContain("host refused this turn");

		const accepted = await deliverViaHostInbox("first", { socketPath: host.socketPath, id, timeoutMs: 2_000 });
		expect(accepted).toMatchObject({ ok: true, kind: "accepted" });
		expect(calls).toBe(2);
		await host.stop();
	});

	it("acknowledges an accepted duplicate without a second turn", async () => {
		let calls = 0;
		const host = await implementation.start(async () => {
			calls++;
		}, {});
		const id = `dup-${implementation.name}`;
		const first = await deliverViaHostInbox("hello", { socketPath: host.socketPath, id, timeoutMs: 2_000 });
		const second = await deliverViaHostInbox("hello", { socketPath: host.socketPath, id, timeoutMs: 2_000 });
		expect(first).toMatchObject({ ok: true, kind: "accepted" });
		expect(second).toMatchObject({ ok: true, kind: "accepted" });
		expect(calls).toBe(1);
		await host.stop();
	});

	it("coalesces concurrent duplicates into one turn", async () => {
		let calls = 0;
		const host = await implementation.start(
			async () => {
				calls++;
				await new Promise((resolve) => setTimeout(resolve, 60));
			},
			{ asyncCallback: true },
		);
		const id = `concurrent-${implementation.name}`;
		const [first, second] = await Promise.all([
			deliverViaHostInbox("hello", { socketPath: host.socketPath, id, timeoutMs: 2_000 }),
			deliverViaHostInbox("hello", { socketPath: host.socketPath, id, timeoutMs: 2_000 }),
		]);
		expect(first).toMatchObject({ ok: true, kind: "accepted" });
		expect(second).toMatchObject({ ok: true, kind: "accepted" });
		expect(calls).toBe(1);
		await host.stop();
	});

	it("ignores a non-frame line without swallowing the next frame", async () => {
		const host = await implementation.start(async () => {}, {});
		const id = `nonframe-${implementation.name}`;
		const response = await exchange(host.socketPath, `not json at all\n${userFrame(id, "after bad line")}\n`, id);
		expect(response).toContain('"type":"ack"');
		expect(response).toContain(id);
		await host.stop();
	});

	it.skipIf(implementation.name === "OpenCode 1" || implementation.name === "OpenCode 2")(
		"rejects a frame bound to another native session",
		async () => {
			const host = await implementation.start(async () => {}, { exactSession: true });
			const id = `mismatch-${implementation.name}`;
			const result = await deliverViaHostInbox("hello", {
				socketPath: host.socketPath,
				id,
				sessionId: "session-other",
				timeoutMs: 2_000,
			});
			expect(result).toMatchObject({ ok: false, kind: "pre_native" });
			expect(result.detail).toMatch(/live session/i);
			expect(host.turns).toEqual([]);
			await host.stop();
		},
	);
});

describe("host session resolution (OpenCode 1)", () => {
	it("rejects and starts no turn when the host reports no session", async () => {
		let turns = 0;
		const host = await startOpenCode1(
			async () => {
				turns++;
			},
			{ list: async () => [] },
		);
		const result = await deliverViaHostInbox("hello", {
			socketPath: host.socketPath,
			id: "oc1-no-session",
			timeoutMs: 2_000,
		});
		expect(result).toMatchObject({ ok: false, kind: "pre_native" });
		expect(turns).toBe(0);
	});

	it("rejects and starts no turn when session listing fails", async () => {
		let turns = 0;
		const host = await startOpenCode1(
			async () => {
				turns++;
			},
			{
				list: async () => {
					throw new Error("session list rejected");
				},
			},
		);
		const result = await deliverViaHostInbox("hello", {
			socketPath: host.socketPath,
			id: "oc1-list-failure",
			timeoutMs: 2_000,
		});
		expect(result).toMatchObject({ ok: false, kind: "pre_native" });
		expect(result.detail).toContain("session list rejected");
		expect(turns).toBe(0);
	});
});
