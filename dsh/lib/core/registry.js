// The bridge hub: HTTP for clients that cannot hold a socket (CLI, MCP adapter)
// and WebSocket for DSH processes, which receive `deliver` frames and turn them
// into native agent input.
//
// Routing rules:
//   - a message is only visible inside its own identity namespace (hard wall);
//   - a targeted message goes to the live session, else to any live DSH process
//     whose catalog contains that session (the plugin resumes it), else it stays
//     `queued` until such a process connects;
//   - a message without a target is broadcast to every other live session.
// Every hop writes a receipt, so `GET /channel/messages/:id/receipts` explains
// exactly where a message is.
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { WebSocketServer } from "ws";

const DEFAULT_PORT = 7517;

function json(res, status, body) {
	const text = JSON.stringify(body);
	res.writeHead(status, { "content-type": "application/json; charset=utf-8", "content-length": Buffer.byteLength(text) });
	res.end(text);
}

async function readJson(req, limit = 1_000_000) {
	let size = 0;
	const chunks = [];
	for await (const chunk of req) {
		size += chunk.length;
		if (size > limit) throw new Error("body too large");
		chunks.push(chunk);
	}
	if (chunks.length === 0) return {};
	return JSON.parse(Buffer.concat(chunks).toString("utf8"));
}

/**
 * @param {object} options
 * @param {ReturnType<import("./store.js").openStore>} options.store
 * @param {number} [options.port]
 * @param {string} [options.host]
 */
export async function startRegistry({ store, port = DEFAULT_PORT, host = "127.0.0.1", logger = console }) {
	const connections = new Map(); // ws -> { pid, host, identity, processName, sessions:Set, catalog:Set, alive }
	const wss = new WebSocketServer({ noServer: true });

	const liveSessions = new Map(); // agentId -> ws
	const connectionForAgent = (agentId) => {
		const direct = liveSessions.get(agentId);
		if (direct && direct.readyState === 1) return direct;
		for (const [ws, conn] of connections) {
			if (ws.readyState === 1 && conn.catalog.has(agentId) && conn.identity === (store.getSession(agentId)?.identity ?? conn.identity)) return ws;
		}
		return undefined;
	};

	const sendFrame = (ws, frame) => {
		try {
			ws.send(JSON.stringify(frame));
			return true;
		} catch {
			return false;
		}
	};

	/** Push one message to the process that can deliver it. Returns the receipt state. */
	function routeMessage(message, { excludeWs } = {}) {
		const identity = message.identity ?? "global";

		if (!message.toAgentId) {
			let delivered = 0;
			for (const [ws, conn] of connections) {
				if (ws.readyState !== 1 || ws === excludeWs || conn.identity !== identity) continue;
				for (const sessionId of conn.sessions) {
					if (sessionId === message.fromAgentId) continue;
					if (
						sendFrame(ws, {
							type: "deliver",
							sessionId,
							message: {
								messageId: message.messageId,
								conversationId: message.conversationId,
								fromAgentId: message.fromAgentId,
								fromAgentName: message.fromAgentName,
								content: message.content,
								kind: message.kind,
								mode: message.mode,
								identity,
								createdAt: message.createdAt,
								meta: message.meta,
							},
						})
					) {
						delivered += 1;
					}
				}
			}
			if (delivered > 0) {
				store.addAck({
					messageId: message.messageId,
					state: "routed",
					actorId: "registry",
					actorType: "bridge",
					detail: `broadcast to ${delivered} live session(s)`,
				});
				return "routed";
			}
			return "queued";
		}

		const ws = connectionForAgent(message.toAgentId);
		if (ws && ws.readyState === 1 && connections.get(ws)?.identity === identity) {
			const sessionId = message.toAgentId;
			if (
				sendFrame(ws, {
					type: "deliver",
					sessionId,
					message: {
						messageId: message.messageId,
						conversationId: message.conversationId,
						fromAgentId: message.fromAgentId,
						fromAgentName: message.fromAgentName,
						content: message.content,
						kind: message.kind,
						mode: message.mode,
						identity,
						createdAt: message.createdAt,
						meta: message.meta,
					},
				})
			) {
				store.addAck({
					messageId: message.messageId,
					state: "routed",
					actorId: "registry",
					actorType: "bridge",
					detail: "pushed to the owning DSH session",
				});
				return "routed";
			}
		}

		// MCP clients poll their inbox over HTTP: hand the message over now, but
		// only inside the target's identity namespace (the inbox is scoped too).
		const target = store.getSession(message.toAgentId);
		if (target?.kind === "mcp" && target.identity === identity) {
			store.addAck({
				messageId: message.messageId,
				state: "routed",
				actorId: "registry",
				actorType: "bridge",
				detail: "queued in the MCP client inbox",
			});
			return "routed";
		}

		return "queued";
	}

	/** Flush messages that were waiting for a process/catalog to come online.
	 *  `replayUnaccepted` additionally re-sends targeted rows that were routed to
	 *  a process that disconnected before its accepted ACK (reconnect/restart
	 *  recovery). Later catalog refreshes on the same socket must pass false so a
	 *  still-pending ACK cannot cause a duplicate native turn. */
	function deliverPending(limit = 200, { replayUnaccepted = false } = {}) {
		const queued = replayUnaccepted ? store.replayable(limit) : store.queued(limit);
		let flushed = 0;
		for (const message of queued) {
			const state = routeMessage(message);
			if (state !== "queued") flushed += 1;
		}
		return flushed;
	}

	const server = createServer(async (req, res) => {
		const url = new URL(req.url ?? "/", `http://${req.headers.host ?? "localhost"}`);
		const route = `${req.method} ${url.pathname}`;
		try {
			if (route === "GET /health") {
				return json(res, 200, { status: "ok", product: "dsh-bridge", protocolMajor: 1, sessions: store.listSessions().length, connections: connections.size });
			}
			if (route === "GET /stats") {
				return json(res, 200, { ...store.stats(), connections: connections.size });
			}
			if (route === "GET /agents") {
				const identity = url.searchParams.get("identity") ?? undefined;
				const includeOffline = url.searchParams.get("includeOffline") !== "false";
				const sessions = store.listSessions({ identity, includeOffline }).map((session) => ({
					...session,
					online: liveSessions.has(session.agentId) || [...connections.values()].some((c) => c.catalog.has(session.agentId)),
				}));
				return json(res, 200, sessions);
			}
			if (route === "POST /agents") {
				const body = await readJson(req);
				if (!body.agentId) return json(res, 400, { error: "agentId is required" });
				const session = store.registerSession({
					agentId: body.agentId,
					kind: body.kind ?? "mcp",
					name: body.name ?? body.agentId,
					project: body.project ?? "",
					identity: body.identity ?? "global",
					pid: body.pid ?? process.pid,
					host: body.host ?? "127.0.0.1",
					status: "online",
				});
				return json(res, 200, session);
			}
			const offline = /^POST \/agents\/([^/]+)\/offline$/.exec(route);
			if (offline) {
				store.touchSession(decodeURIComponent(offline[1]), "offline");
				return json(res, 200, { ok: true });
			}
			const heartbeat = /^POST \/agents\/([^/]+)\/heartbeat$/.exec(route);
			if (heartbeat) {
				const agentId = decodeURIComponent(heartbeat[1]);
				store.touchSession(agentId, "online");
				return json(res, 200, { ok: true });
			}
			if (route === "POST /channel/messages") {
				const body = await readJson(req);
				if (!body.fromAgentId || typeof body.content !== "string" || body.content.length === 0) {
					return json(res, 400, { error: "fromAgentId and content are required" });
				}
				const conversationId = body.conversationId ?? randomUUID();
				const { created, message: stored } = store.createMessage({
					messageId: body.messageId ?? randomUUID(),
					conversationId,
					replyTo: body.replyTo,
					fromAgentId: body.fromAgentId,
					fromAgentName: body.fromAgentName ?? "",
					toAgentId: body.toAgentId,
					kind: body.kind ?? "chat",
					mode: body.mode === "steer" || body.mode === "inject" ? body.mode : "followup",
					content: body.content,
					meta: body.meta,
					identity: body.identity ?? "global",
					requiresAck: body.requiresAck,
					expectsResponse: body.expectsResponse,
					expiresAt: body.expiresAt,
				});
				const state = created ? routeMessage(stored) : stored.state;
				return json(res, 201, { created, message: { ...stored, state }, delivered: state !== "queued" });
			}
			const conversation = /^GET \/channel\/conversations\/([^/]+)$/.exec(route);
			if (conversation) {
				const id = decodeURIComponent(conversation[1]);
				const meta = store.getConversation(id);
				if (!meta) return json(res, 404, { error: "conversation not found" });
				const messages = store.listConversationMessages(id).map((message) => ({
					...message,
					receipts: store.listAcks(message.messageId),
				}));
				return json(res, 200, { ...meta, messages });
			}
			if (route === "GET /channel/conversations") {
				const agentId = url.searchParams.get("agentId");
				const identity = url.searchParams.get("identity") ?? "global";
				const pendingOnly = url.searchParams.get("pendingOnly") !== "false";
				const limit = Number(url.searchParams.get("limit") ?? 25);
				if (!agentId) return json(res, 400, { error: "agentId is required" });
				return json(res, 200, store.inbox(agentId, { identity, pendingOnly, limit }));
			}
			if (route === "POST /channel/read") {
				const body = await readJson(req);
				if (!body.agentId) return json(res, 400, { error: "agentId is required" });
				return json(res, 200, store.read(body.agentId, { conversationId: body.conversationId, identity: body.identity }));
			}
			const receipts = /^GET \/channel\/messages\/([^/]+)\/receipts$/.exec(route);
			if (receipts) {
				const messageId = decodeURIComponent(receipts[1]);
				const message = store.getMessage(messageId);
				if (!message) return json(res, 404, { error: "message not found" });
				return json(res, 200, { message, receipts: store.listAcks(messageId) });
			}
			const messageById = /^GET \/channel\/messages\/([^/]+)$/.exec(route);
			if (messageById) {
				const message = store.getMessage(decodeURIComponent(messageById[1]));
				return message ? json(res, 200, message) : json(res, 404, { error: "message not found" });
			}
			if (route === "POST /channel/acks") {
				const body = await readJson(req);
				if (!body.messageId || !body.state) return json(res, 400, { error: "messageId and state are required" });
				try {
					const ack = store.addAck({
						messageId: body.messageId,
						state: body.state,
						actorId: body.actorId ?? "",
						actorType: body.actorType ?? "client",
						detail: body.detail ?? "",
					});
					return json(res, 200, ack);
				} catch (error) {
					return json(res, 400, { error: String(error.message ?? error) });
				}
			}
			return json(res, 404, { error: `no route for ${route}` });
		} catch (error) {
			logger.error?.(`[bridge] ${route} failed: ${String(error?.stack ?? error)}`);
			return json(res, 500, { error: String(error?.message ?? error) });
		}
	});

	server.on("upgrade", (req, socket, head) => {
		const url = new URL(req.url ?? "/", `http://${req.headers.host ?? "localhost"}`);
		if (url.pathname !== "/ws") {
			socket.destroy();
			return;
		}
		wss.handleUpgrade(req, socket, head, (ws) => wss.emit("connection", ws, req));
	});

	wss.on("connection", (ws) => {
		const conn = { pid: null, host: null, identity: "global", processName: "", sessions: new Set(), catalog: new Set(), helloSent: false };
		connections.set(ws, conn);

		const closeWith = (code, reason) => {
			try {
				ws.close(code, reason);
			} catch {
				/* ignore */
			}
		};

		ws.on("message", (raw) => {
			let frame;
			try {
				frame = JSON.parse(String(raw));
			} catch {
				return;
			}
			if (frame.type === "hello" || frame.type === "catalog") {
				if (typeof frame.pid === "number") conn.pid = frame.pid;
				if (typeof frame.host === "string") conn.host = frame.host;
				if (typeof frame.identity === "string") conn.identity = frame.identity;
				if (typeof frame.processName === "string") conn.processName = frame.processName;
				if (Array.isArray(frame.sessions)) {
					conn.sessions = new Set(frame.sessions.map(String));
					for (const agentId of conn.sessions) {
						liveSessions.set(agentId, ws);
						store.registerSession({
							agentId,
							kind: "dsh",
							name: frame.names?.[agentId] ?? store.getSession(agentId)?.name ?? agentId,
							project: frame.projects?.[agentId] ?? store.getSession(agentId)?.project ?? "",
							identity: conn.identity,
							pid: conn.pid,
							host: conn.host,
							status: "online",
							catalog: frame.catalog ?? [],
						});
					}
				}
				if (Array.isArray(frame.catalog)) {
					conn.catalog = new Set(frame.catalog.map(String));
					// Remember the catalog on every session this process serves, so a
					// process that dies can still be reached after it restarts.
					for (const agentId of conn.sessions) {
						const known = store.getSession(agentId);
						if (known) store.registerSession({ ...known, catalog: frame.catalog, status: "online" });
					}
				}
				sendFrame(ws, { type: "welcome", identity: conn.identity, sessions: [...conn.sessions] });
				// The first hello establishes the connection: replay rows that were
				// routed to a process that vanished before accepting them. Catalog
				// refreshes on the same socket only flush newly queued rows.
				const firstHello = !conn.helloSent;
				conn.helloSent = true;
				deliverPending(200, { replayUnaccepted: firstHello });
				return;
			}
			if (frame.type === "ack") {
				if (!frame.messageId || !frame.state) return;
				const message = store.getMessage(frame.messageId);
				if (!message) {
					logger.warn?.(`[bridge] ack for unknown message ${frame.messageId} ignored`);
					return;
				}
				const actorId = String(frame.actorId ?? "");
				const ownsSession = conn.sessions.has(actorId) || conn.catalog.has(actorId);
				const identity = message.identity ?? "global";
				const wrongTarget = Boolean(message.toAgentId && message.toAgentId !== actorId);
				if (identity !== conn.identity || !ownsSession || wrongTarget) {
					logger.warn?.(
						`[bridge] ack rejected: ${conn.processName || conn.pid || "socket"} does not own ${frame.messageId} as ${actorId || "<empty>"}`,
					);
					return;
				}
				try {
					store.addAck({
						messageId: frame.messageId,
						state: frame.state,
						actorId,
						actorType: frame.actorType ?? "client",
						detail: frame.detail ?? "",
					});
				} catch (error) {
					logger.warn?.(`[bridge] ack rejected: ${String(error?.message ?? error)}`);
				}
				return;
			}
			if (frame.type === "ping") sendFrame(ws, { type: "pong" });
		});

		ws.on("close", () => {
			connections.delete(ws);
			for (const agentId of conn.sessions) {
				if (liveSessions.get(agentId) === ws) liveSessions.delete(agentId);
				store.touchSession(agentId, "offline");
			}
		});
		ws.on("error", () => closeWith(1011, "socket error"));
	});

	await new Promise((resolve, reject) => {
		server.once("error", reject);
		server.listen(port, host, resolve);
	});
	const address = server.address();
	const actualPort = typeof address === "object" && address ? address.port : port;

	const keepAlive = setInterval(() => {
		for (const ws of connections.keys()) {
			if (ws.readyState === 1) sendFrame(ws, { type: "ping" });
		}
	}, 30_000);
	keepAlive.unref?.();

	return {
		port: actualPort,
		url: `http://${host}:${actualPort}`,
		connections,
		deliverPending,
		routeMessage,
		async close() {
			clearInterval(keepAlive);
			for (const ws of connections.keys()) {
				try {
					ws.close(1001, "server closing");
				} catch {
					/* ignore */
				}
			}
			await new Promise((resolve) => wss.close(resolve));
			await new Promise((resolve) => server.close(resolve));
		},
	};
}
