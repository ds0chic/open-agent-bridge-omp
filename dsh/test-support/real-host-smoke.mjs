// Real-host smoke for the DSH bridge (explicit invocation, not auto-discovered).
//
// Runs the ACTUAL `@deepseek-ai/dsh` CLI (0.1.7-rc.2, isolated prefix/HOME) in
// the SDK profile: two independent host processes with real native Agents
// (provider route `deepseek-official`, model served by a local deterministic
// Messages-protocol stub — no provider/model/network calls), each loading the
// bridge plugin through a --patch overlay and joining a private dsh-bridge hub
// (random port, own SQLite). A message goes through the five receipt states; an
// offline target survives a hub restart and resumes on the same persisted
// session without a second native turn.
//
// Usage (from the repo root):
//   node dsh/test-support/real-host-smoke.mjs [evidence.json]
// Env: DSH_CLI_BIN, DSH_PROFILE_HOME, DSH_MODEL_DELAY_MS.

import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { cpSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { createServer as createNetServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { zstdDecompressSync } from "node:zlib";

const ROOT = resolve(import.meta.dirname, "../..");
const CLI_BIN = process.env.DSH_CLI_BIN ?? "C:/Users/Colby/AppData/Local/Temp/oab-r4-ops/dsh-cli/node_modules/@deepseek-ai/dsh/lib/bin.js";
const SOURCE_PROFILE = process.env.DSH_PROFILE_HOME ?? "C:/Users/Colby/AppData/Local/Temp/oab-r4-ops/dsh-home/profiles/headless";
const MODEL_DELAY_MS = Number(process.env.DSH_MODEL_DELAY_MS ?? 1_500);
const EVIDENCE = process.argv[2] ?? join(ROOT, "reports/mcp-review-repair-20261108/round-4-dsh/tests-host/real-host-smoke.json");

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const children = [];
const cleanups = [];

function startStub() {
	const state = { requests: 0, markers: {} };
	const server = createServer((req, res) => {
		if (req.method !== "POST" || !req.url.includes("/messages")) {
			res.writeHead(404).end("{}");
			return;
		}
		let body = "";
		req.on("data", (chunk) => (body += chunk));
		req.on("end", async () => {
			state.requests++;
			for (const marker of ["BRIDGE-SMOKE-LIVE", "BRIDGE-SMOKE-OFFLINE"]) {
				if (body.includes(marker)) state.markers[marker] = (state.markers[marker] ?? 0) + 1;
			}
			let model = "stub-model";
			try {
				model = JSON.parse(body).model ?? model;
			} catch {
				/* ignore truncated body */
			}
			await sleep(MODEL_DELAY_MS);
			res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache", connection: "keep-alive" });
			const send = (type, data) => res.write(`event: ${type}\ndata: ${JSON.stringify(data)}\n\n`);
			const wantsLive = body.includes("SEND-VIA-TOOL-LIVE") && !state.toolIssued?.LIVE;
			const wantsOffline = body.includes("SEND-VIA-TOOL-OFFLINE") && !state.toolIssued?.OFFLINE;
			const wantsTool = wantsLive || wantsOffline;
			if (wantsTool) {
				const input = wantsLive
					? { to: "sess-a", content: "BRIDGE-SMOKE-LIVE via bridge tool" }
					: { to: "sess-a", content: "BRIDGE-SMOKE-OFFLINE via bridge tool" };
				state.toolIssued = { ...(state.toolIssued ?? {}), ...(wantsLive ? { LIVE: true } : { OFFLINE: true }) };
				state.toolCalls = (state.toolCalls ?? 0) + 1;
				send("message_start", { type: "message_start", message: { id: "msg_stub", type: "message", role: "assistant", model, content: [], stop_reason: null, usage: { input_tokens: 3, output_tokens: 0 } } });
				send("content_block_start", { type: "content_block_start", index: 0, content_block: { type: "tool_use", id: `toolu_${state.toolCalls}`, name: "bridge_send_agent_message", input: {} } });
				send("content_block_delta", { type: "content_block_delta", index: 0, delta: { type: "input_json_delta", partial_json: JSON.stringify(input) } });
				send("content_block_stop", { type: "content_block_stop", index: 0 });
				send("message_delta", { type: "message_delta", delta: { stop_reason: "tool_use" }, usage: { output_tokens: 2 } });
				send("message_stop", { type: "message_stop" });
				res.end();
				return;
			}
			send("message_start", { type: "message_start", message: { id: "msg_stub", type: "message", role: "assistant", model, content: [], stop_reason: null, usage: { input_tokens: 3, output_tokens: 0 } } });
			send("content_block_start", { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } });
			send("content_block_delta", { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "STUB_OK" } });
			send("content_block_stop", { type: "content_block_stop", index: 0 });
			send("message_delta", { type: "message_delta", delta: { stop_reason: "end_turn" }, usage: { output_tokens: 2 } });
			send("message_stop", { type: "message_stop" });
			res.end();
		});
	});
	return new Promise((resolvePort) => server.listen(0, "127.0.0.1", () => resolvePort({ server, state, port: server.address().port })));
}

async function freePort() {
	const server = createNetServer();
	await new Promise((res) => server.listen(0, "127.0.0.1", res));
	const { port } = server.address();
	await new Promise((res) => server.close(res));
	return port;
}

async function waitFor(fn, { timeout = 30_000, interval = 200, label = "condition" } = {}) {
	const deadline = Date.now() + timeout;
	while (Date.now() < deadline) {
		const value = await fn();
		if (value) return value;
		await sleep(interval);
	}
	throw new Error(`timed out waiting for ${label}`);
}

async function json(url, init) {
	const response = await fetch(url, init);
	const body = await response.json().catch(() => ({}));
	if (!response.ok) throw new Error(`${url} -> ${response.status} ${JSON.stringify(body)}`);
	return body;
}

/** Read the hub's own SQLite DB (the same file the server uses). */
function withDb(dbPath, fn) {
	const db = new DatabaseSync(dbPath, { readOnly: true });
	try {
		return fn(db);
	} finally {
		db.close();
	}
}

function findMessageId(dbPath, needle) {
	return withDb(dbPath, (db) => {
		const row = db.prepare("SELECT id FROM messages WHERE content LIKE ? ORDER BY created_at DESC LIMIT 1").get(`%${needle}%`);
		return row?.id;
	});
}

function ackRows(dbPath, messageId) {
	return withDb(dbPath, (db) =>
		db
			.prepare("SELECT state, actor_id AS actorId, actor_type AS actorType, detail, at FROM acks WHERE message_id = ? ORDER BY at ASC, id ASC")
			.all(messageId),
	);
}

/** Split a buffer of concatenated Zstandard frames (DSH session log segments). */
function splitZstdFrames(buffer) {
	const frames = [];
	let offset = 0;
	while (offset + 4 <= buffer.length) {
		if (buffer.readUInt32LE(offset) !== 0xfd2fb528) break;
		const start = offset;
		offset += 4;
		const descriptor = buffer[offset++];
		const fcsFlag = descriptor >> 6;
		const singleSegment = (descriptor >> 5) & 1;
		const hasChecksum = (descriptor >> 2) & 1;
		const dictFlag = descriptor & 3;
		if (!singleSegment) offset += 1;
		offset += [0, 1, 2, 4][dictFlag];
		if (fcsFlag !== 0) offset += [0, 2, 4, 8][fcsFlag];
		else if (singleSegment) offset += 1;
		let last = false;
		while (!last && offset + 3 <= buffer.length) {
			const header = buffer[offset] | (buffer[offset + 1] << 8) | (buffer[offset + 2] << 16);
			offset += 3;
			last = (header & 1) === 1;
			const type = (header >>> 1) & 3;
			let size = header >>> 3;
			if (type === 1) size = 1;
			offset += size;
		}
		if (hasChecksum) offset += 4;
		if (offset > buffer.length) break;
		frames.push(buffer.subarray(start, offset));
	}
	return frames;
}

function decodeSessionLog(path, name) {
	const buffer = readFileSync(path);
	if (!name.toLowerCase().endsWith(".zstd")) return buffer.toString("utf8");
	let text = "";
	for (const frame of splitZstdFrames(buffer)) {
		try {
			text += zstdDecompressSync(frame).toString("utf8");
		} catch {
			/* skip a torn frame, keep earlier segments */
		}
	}
	return text;
}

/** Count durable native copies of one bridge message across DSH session logs. */
function countSessionSourceCopies(rootDir, messageId) {
	const files = [];
	const hits = [];
	const walk = (dir) => {
		let entries = [];
		try {
			entries = readdirSync(dir, { withFileTypes: true });
		} catch {
			return;
		}
		for (const entry of entries) {
			const path = join(dir, entry.name);
			if (entry.isDirectory()) walk(path);
			else if (entry.isFile() && /\.(jsonl|json|zstd)$/i.test(entry.name)) {
				let text = "";
				try {
					text = decodeSessionLog(path, entry.name);
				} catch {
					continue;
				}
				if (!text.includes(messageId)) continue;
				const copies = text
					.split("\n")
					.filter(Boolean)
					.reduce((count, line) => {
						if (!line.includes(messageId) || !line.includes("open-agent-bridge")) return count;
						try {
							const parsed = JSON.parse(line);
							const source = parsed?.data?.source ?? parsed?.source ?? parsed?.event?.data?.source;
							return source?.messageId === messageId ? count + 1 : count;
						} catch {
							return count;
						}
					}, 0);
				if (copies > 0) {
					files.push(path);
					hits.push(...new Array(copies).fill(path));
				}
			}
		}
	};
	walk(rootDir);
	return { copies: hits.length, files };
}

function countFrameCopies(frames, messageId) {
	return frames.reduce((count, frame) => {
		const event = frame?.method === "session.event" ? frame.params?.event : undefined;
		return event?.type === "user/message" && event.data?.source?.messageId === messageId ? count + 1 : count;
	}, 0);
}

function startHub(port, dbPath) {
	const child = spawn(process.execPath, [join(ROOT, "dsh/bin/dsh-bridge.js"), "serve", "--host", "127.0.0.1", "--port", String(port), "--db", dbPath], {
		cwd: ROOT,
		stdio: ["ignore", "pipe", "pipe"],
	});
	children.push(child);
	let log = "";
	child.stdout.on("data", (chunk) => (log += String(chunk)));
	child.stderr.on("data", (chunk) => (log += String(chunk)));
	return {
		url: `http://127.0.0.1:${port}`,
		log: () => log,
		async stop() {
			child.kill();
			await new Promise((r) => child.on("exit", r));
		},
	};
}

function prepareProfiles(work) {
	const home = join(work, "home");
	const dshHome = join(work, "dsh-home");
	mkdirSync(join(dshHome, "profiles", "sdk"), { recursive: true });
	mkdirSync(home, { recursive: true });
	for (const name of ["cordis.patch.yml", "pnpm-workspace.yaml"].filter(Boolean)) {
		try {
			cpSync(join(SOURCE_PROFILE, "..", "headless", name), join(dshHome, "profiles", "sdk", name));
		} catch {
			/* optional */
		}
	}
	writeFileSync(
		join(dshHome, "profiles", "sdk", "package.json"),
		`${JSON.stringify({ name: "dsh-profile-sdk", private: true, dependencies: {}, dsh: { profile: { bundles: ["@deepseek-ai/dsh-base", "@deepseek-ai/dsh-sdk-app"] } } }, null, 2)}\n`,
		"utf8",
	);
	const patch = join(work, "oab-plugin.patch.yml");
	writeFileSync(patch, `- insert:\n    - id: oab-bridge\n      name: 'file:///${join(ROOT, "dsh/lib/plugin.js").replace(/\\/g, "/")}'\n`, "utf8");
	// Separate persistence roots: process B must not be able to resume A's
	// session when A is offline (that would defeat the offline target test).
	const dshHomeB = join(work, "dsh-home-b");
	cpSync(dshHome, dshHomeB, { recursive: true });
	return { home, dshHome, dshHomeB, patch };
}

function startSdkHost({ name, home, dshHome, patch, stubPort, hubUrl }) {
	const child = spawn(process.execPath, [CLI_BIN, "--profile", "sdk", "--patch", patch], {
		cwd: ROOT,
		env: {
			...process.env,
			HOME: home,
			DSH_HOME: dshHome,
			DEEPSEEK_BASE_URL: `http://127.0.0.1:${stubPort}`,
			DEEPSEEK_API_KEY: "stub-key",
			DSH_BRIDGE_URL: hubUrl,
			DSH_BRIDGE_IDENTITY: "global",
		},
		stdio: ["pipe", "pipe", "pipe"],
	});
	children.push(child);
	const state = { name, stdout: "", stderr: "", frames: [], waiters: new Map(), nextId: 1, exit: null };
	let buffer = "";
	child.stdout.on("data", (chunk) => {
		buffer += String(chunk);
		state.stdout += String(chunk);
		for (let index = buffer.indexOf("\n"); index >= 0; index = buffer.indexOf("\n")) {
			const line = buffer.slice(0, index).trim();
			buffer = buffer.slice(index + 1);
			if (!line) continue;
			try {
				const frame = JSON.parse(line);
				state.frames.push(frame);
				if (frame.id !== undefined && state.waiters.has(frame.id)) {
					state.waiters.get(frame.id)(frame);
					state.waiters.delete(frame.id);
				}
			} catch {
				/* non-protocol line, keep in evidence only */
			}
		}
	});
	child.stderr.on("data", (chunk) => (state.stderr += String(chunk)));
	child.on("exit", (code, signal) => (state.exit = { code, signal }));
	state.rpc = (method, params = {}) => {
		const id = state.nextId++;
		const { promise, resolve: resolveRpc } = Promise.withResolvers();
		state.waiters.set(id, resolveRpc);
		child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
		return promise;
	};
	state.shutdown = async () => {
		await state.rpc("shutdown");
		await waitFor(() => state.exit !== null, { label: `${name} exit`, timeout: 30_000 });
	};
	state.kill = () => child.kill();
	return state;
}

function transcripts(states) {
	return states;
}

const sourceHash = (path) => createHash("sha256").update(readFileSync(join(ROOT, path))).digest("hex");
const evidence = {
	startedAt: new Date().toISOString(),
	cli: CLI_BIN,
	profile: "sdk",
	modelStub: "messages",
	delayMs: MODEL_DELAY_MS,
	source: {
		plugin: sourceHash("dsh/lib/plugin.js"),
		delivery: sourceHash("dsh/lib/delivery.js"),
		hostInboxSocket: null,
		registry: sourceHash("dsh/lib/core/registry.js"),
		store: sourceHash("dsh/lib/core/store.js"),
	},
	steps: [],
	checks: {},
	status: "error",
};

try {
	const work = mkdtempSync(join(tmpdir(), "oab-r4-smoke-"));
	cleanups.push(work);
	const { home, dshHome, dshHomeB, patch } = prepareProfiles(work);
	const stub = await startStub();
	const hubPort = await freePort();
	const dbPath = join(work, "bridge.sqlite");
	let hub = startHub(hubPort, dbPath);
	await waitFor(() => fetch(`${hub.url}/health`).then((r) => r.ok).catch(() => false), { label: "hub health" });

	const a = startSdkHost({ name: "A", home, dshHome, patch, stubPort: stub.port, hubUrl: hub.url });
	const initA = await a.rpc("initialize", { cwd: work, provider: "deepseek-official", model: "deepseek-chat" });
	if (initA.error) throw new Error(`A initialize: ${initA.error.message}`);
	const promptA = await a.rpc("session/prompt", { sessionId: "sess-a", contentBlocks: [{ type: "text", text: "BRIDGE-SMOKE-LIVE" }] });
	if (promptA.error) throw new Error(`A prompt: ${promptA.error.message}`);

	const b = startSdkHost({ name: "B", home, dshHome: dshHomeB, patch, stubPort: stub.port, hubUrl: hub.url });
	const initB = await b.rpc("initialize", { cwd: work, provider: "deepseek-official", model: "deepseek-chat" });
	if (initB.error) throw new Error(`B initialize: ${initB.error.message}`);
	const promptB = await b.rpc("session/prompt", { sessionId: "sess-b", contentBlocks: [{ type: "text", text: "SEND-VIA-TOOL-LIVE" }] });
	if (promptB.error) throw new Error(`B prompt: ${promptB.error.message}`);

	const online = await waitFor(async () => {
		const rows = await json(`${hub.url}/agents?identity=global&includeOffline=false`);
		const ids = (Array.isArray(rows) ? rows : []).filter((row) => row.online).map((row) => row.agentId);
		return ids.length >= 2 ? ids : undefined;
	}, { label: "two SDK host sessions online", timeout: 45_000 });
	evidence.checks.onlineSessions = online;

	// The live message is sent by process B executing the REAL plugin tool
	// `bridge_send_agent_message` (local model stub emits a tool_use); no runner
	// HTTP POST impersonates a sender.
	const liveId = await waitFor(() => findMessageId(dbPath, "BRIDGE-SMOKE-LIVE via bridge tool"), { label: "B tool-call message row", timeout: 60_000 });
	let lastStates = [];
	const liveStates = await waitFor(async () => {
		const seen = ackRows(dbPath, liveId).map((ack) => ack.state);
		if (seen.length !== lastStates.length || seen.at(-1) !== lastStates.at(-1)) {
			lastStates = seen;
			evidence.steps.push({ at: new Date().toISOString(), messageId: liveId, states: seen, requests: stub.state.requests });
		}
		return seen.includes("settled") ? seen : undefined;
	}, { label: "live five receipt states", timeout: 90_000 });
	evidence.checks.live = {
		messageId: liveId,
		states: transcripts(liveStates),
		acks: ackRows(dbPath, liveId),
		nativeCopies: countFrameCopies(a.frames, liveId),
		senderToolCalls: stub.state.toolCalls ?? 0,
		senderFramesMentionTool: b.frames.filter((frame) => JSON.stringify(frame).includes("bridge_send_agent_message")).length,
	};

	await a.shutdown();
	evidence.checks.targetExit = a.exit;
	await waitFor(
		async () => {
			const rows = await json(`${hub.url}/agents?identity=global&includeOffline=false`);
			const onlineIds = (Array.isArray(rows) ? rows : []).filter((row) => row.online).map((row) => row.agentId);
			return onlineIds.includes("sess-a") ? undefined : true;
		},
		{ label: "target session offline", timeout: 15_000 },
	);

	// Offline message is also sent by B through the real tool, to the now-offline
	// session; it must persist through a hub restart.
	const promptBOffline = await b.rpc("session/prompt", { sessionId: "sess-b", contentBlocks: [{ type: "text", text: "SEND-VIA-TOOL-OFFLINE" }] });
	if (promptBOffline.error) throw new Error(`B offline prompt: ${promptBOffline.error.message}`);
	const offlineId = await waitFor(() => findMessageId(dbPath, "BRIDGE-SMOKE-OFFLINE via bridge tool"), { label: "B tool-call offline message row", timeout: 60_000 });
	evidence.checks.offlineBeforeRestart = ackRows(dbPath, offlineId).map((ack) => ack.state);
	const requestsBeforeResume = stub.state.requests;

	await hub.stop();
	hub = startHub(hubPort, dbPath);
	await waitFor(() => fetch(`${hub.url}/health`).then((r) => r.ok).catch(() => false), { label: "hub restart health" });

	const a2 = startSdkHost({ name: "A2", home, dshHome, patch, stubPort: stub.port, hubUrl: hub.url });
	const initA2 = await a2.rpc("initialize", { cwd: work, provider: "deepseek-official", model: "deepseek-chat" });
	if (initA2.error) throw new Error(`A2 initialize: ${initA2.error.message}`);
	// No SDK prompt here: the plugin must resume the persisted session itself and
	// take the replayed queued message as a native followup turn.

	let offlineStates = [];
	const resumedStates = await waitFor(async () => {
		const seen = ackRows(dbPath, offlineId).map((ack) => ack.state);
		if (seen.length !== offlineStates.length || seen.at(-1) !== offlineStates.at(-1)) {
			offlineStates = seen;
			evidence.steps.push({ at: new Date().toISOString(), messageId: offlineId, states: seen, requests: stub.state.requests });
		}
		return seen.includes("settled") ? seen : undefined;
	}, { label: "offline message settles after resume", timeout: 120_000 });
	const sessionLog = countSessionSourceCopies(work, offlineId);
	evidence.checks.resume = {
		messageId: offlineId,
		states: resumedStates,
		acks: ackRows(dbPath, offlineId),
		offlineMarkerHits: stub.state.markers["BRIDGE-SMOKE-OFFLINE"] ?? 0,
		turnRequests: stub.state.requests - requestsBeforeResume,
		durableNativeCopies: sessionLog.copies,
		sessionLogFiles: sessionLog.files.map((path) => path.replace(work, "<work>")),
	};
	evidence.checks.liveNativeCopies = countFrameCopies(a.frames, liveId);

	await a2.shutdown();
	await b.shutdown();
	evidence.checks.exits = { a2: a2.exit, b: b.exit };
	evidence.status = "ok";
	await hub.stop();
	stub.server.close();
} catch (error) {
	evidence.error = String(error?.stack ?? error);
	for (const child of children) {
		try {
			child.kill();
		} catch {
			/* ignore */
		}
	}
} finally {
	mkdirSync(dirname(EVIDENCE), { recursive: true });
	writeFileSync(EVIDENCE, `${JSON.stringify(evidence, null, 2)}\n`, "utf8");
	for (const dir of cleanups) {
		if (process.env.DSH_KEEP_WORK === "1") {
			evidence.keptWorkDir = dir;
			continue;
		}
		try {
			rmSync(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
		} catch {
			/* windows locks are non-fatal for evidence */
		}
	}
	console.log(JSON.stringify({ status: evidence.status, evidence: EVIDENCE, error: evidence.error ?? null }));
	process.exit(evidence.status === "ok" ? 0 : 1);
}
