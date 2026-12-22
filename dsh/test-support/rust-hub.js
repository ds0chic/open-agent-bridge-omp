// In-memory stand-in for the parts of the Rust Hub that the DSH plugin talks
// to: `/health`, the `/ws` handshake, `/channel/ack` and the native tool routes.
// `test/hub-contract.test.js` holds it and the real `oab-server` to the same
// answers; behaviour that only the real Hub has is tested in
// `test/oab-server.test.js`.
//
// `legacy: true` models a Hub from before V4: no instance, no session token.
// `holdWelcome: true` leaves every hello unanswered until `hub.welcome()`.

import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { WebSocketServer } from "ws";

/** A session that is online elsewhere: sends to it are stored, nothing is pushed. */
export const REMOTE = "remote-sender";

const refuse = (status, error) => { throw Object.assign(new Error(error), { status }); };

export async function startRustHub({ port = 0, host = "127.0.0.1", profile = "default", legacy = false, holdWelcome = false } = {}) {
	const connections = new Map(); // ws -> { token, sessions, identity, request }
	const messages = [];
	const hub = {
		profile, connections, messages, holdWelcome, instanceId: randomUUID(),
		/** Every HTTP request except `/health`: { path, headers, body }. */
		requests: [],
		/** Receipts the Hub recorded, as the plugin posted them. */
		acks: [],
		hellos: [],
		/** Newest plugin socket, on the Hub's side. */
		socket: undefined,
		/** `(path, body) => status | "drop" | response body`; falsy means no fault. */
		fault: undefined,
	};
	const received = (path) => hub.requests.filter((request) => request.path === path);
	Object.defineProperty(hub, "ackAttempts", { get: () => received("/channel/ack").length });

	const owner = (id) => [...connections.values()].find(({ sessions }) => sessions.includes(id));

	/** The session that the headers prove; undefined for an anonymous caller. */
	function authenticate(headers) {
		const { "x-oab-agent-id": plain, "x-oab-agent-id-encoded": encoded, "x-oab-session-token": token } = headers;
		if (plain && encoded) refuse(400, "two agent IDs");
		const id = plain ?? (encoded && decodeURIComponent(encoded));
		if (token !== (id && owner(id)?.token)) refuse(401, "invalid session credentials");
		return owner(id) && id;
	}

	/** A tool call may act only as the session that the headers prove. */
	function authorize(headers, claimed) {
		if (legacy) return;
		const id = authenticate(headers);
		if (id ? id !== claimed : owner(claimed)) refuse(id ? 403 : 401, "invalid request identity or session token");
	}

	function acknowledge(headers, body) {
		if (!legacy) {
			const id = authenticate(headers);
			const message = messages.find((entry) => entry.messageId === body.messageId);
			if (id !== body.actorId || message?.toAgentId !== id || message.conversationId !== body.conversationId
				|| message.identity !== body.identity || message.attemptCount !== body.attemptCount) {
				refuse(409, "receipt conflicts with the original message");
			}
		}
		hub.acks.push(body);
		const { conversationId, messageId, state, actorId, actorType, attemptCount, detail } = body;
		return {
			conversationId, messageId, state, actorId, actorType, timestamp: Date.now(), attemptCount,
			detail: state === "unknown" ? `delivery_unknown: ${detail}` : detail,
		};
	}

	/** Record a message without routing it. */
	hub.store = (fields) => {
		const message = {
			messageId: randomUUID(), conversationId: randomUUID(), fromAgentId: REMOTE, kind: "chat",
			identity: "global", attemptCount: 1, createdAt: Date.now(), ...fields,
		};
		messages.push(message);
		return message;
	};
	/** Send one raw frame, by default to the newest plugin socket. */
	hub.send = (frame, ws = hub.socket) => ws.send(JSON.stringify(frame));
	/** Push the frame of a stored message to its owner; a repeat is a redelivery. */
	hub.redeliver = (message) => {
		const target = [...connections].find(([, { sessions }]) => sessions.includes(message.toAgentId));
		if (!target) throw new Error(`no live session ${message.toAgentId}`);
		hub.send({ type: "deliver", sessionId: message.toAgentId, message }, target[0]);
	};
	/** Route one message from a remote sender, as the Hub does for an exact live target. */
	hub.deliver = (fields) => {
		const message = hub.store(fields);
		hub.redeliver(message);
		return message;
	};
	hub.acksFor = (messageId) => hub.acks.filter((ack) => ack.messageId === messageId);

	function route({ method, headers }, path, body) {
		if (path === "/channel/ack") return [200, acknowledge(headers, body)];
		if (path === "/api/v1/send") {
			authorize(headers, body.fromAgentId);
			const { fromAgentId, fromAgentName, target, message: content, mode, identity } = body;
			if (!content.trim()) refuse(400, "`message` must not be empty.");
			if (target !== REMOTE && owner(target)?.identity !== identity) refuse(409, `No live session is exactly ${target}; the message was not stored.`);
			const conversationId = [fromAgentId, target].sort().join(" and "); // one per pair
			const message = hub.store({ fromAgentId, fromAgentName, toAgentId: target, conversationId, content, mode, identity });
			if (target !== REMOTE) hub.redeliver(message);
			return [201, { message }];
		}
		if (path === "/api/v1/reply") {
			authorize(headers, body.fromAgentId);
			const { fromAgentId, fromAgentName, agentId: toAgentId, conversationId, replyTo, message: content, identity } = body;
			const message = hub.store({ fromAgentId, fromAgentName, toAgentId, conversationId, replyTo, content, identity });
			if (owner(toAgentId)) hub.redeliver(message);
			return [201, { message }];
		}
		const [, session] = /^\/api\/v1\/sessions\/([^/]+)\/inbox$/.exec(path) ?? [];
		if (session && method === "GET") return [200, messages.filter((message) => message.toAgentId === decodeURIComponent(session)).reverse()];
		const [, messageId, status] = /^\/channel\/messages\/(?:[^/]+\/)?([^/]+?)(\/status)?$/.exec(path) ?? [];
		const message = messages.find((entry) => entry.messageId === messageId);
		if (!message) refuse(404, "not found");
		if (status) return [200, { state: hub.acksFor(messageId).at(-1)?.state ?? "dispatched", deliveredEarlier: false }];
		return [200, {
			conversationId: message.conversationId,
			messages: messages.filter((entry) => entry.conversationId === message.conversationId),
			acknowledgements: hub.acks.filter((ack) => ack.conversationId === message.conversationId),
		}];
	}

	const server = createServer(async (req, res) => {
		let raw = "";
		for await (const chunk of req) raw += chunk;
		const body = raw ? JSON.parse(raw) : undefined;
		const { pathname: path } = new URL(req.url, "http://hub");
		const respond = (status, value) => {
			res.writeHead(status, { "content-type": "application/json" });
			res.end(JSON.stringify(value));
		};
		try {
			const wanted = req.headers["x-oab-profile"];
			if (!legacy && wanted && wanted.toLowerCase() !== profile) refuse(409, "wrong Hub profile");
			if (path === "/health") {
				return respond(200, {
					status: "ok", product: "open-agent-bridge", protocolMajor: 2,
					...(legacy ? {} : { hub: { instanceId: hub.instanceId, profile, protocol: 4, port: server.address().port } }),
				});
			}
			hub.requests.push({ path, headers: req.headers, body });
			const fault = hub.fault?.(path, body);
			if (fault === "drop") return res.destroy();
			if (typeof fault === "number") refuse(fault, "injected fault");
			respond(...(fault ? [200, fault] : route(req, path, body)));
		} catch (error) {
			respond(error.status ?? 500, { error: error.message });
		}
	});

	/** Confirm the newest hello of a socket. */
	hub.welcome = (ws = hub.socket) => {
		const connection = connections.get(ws);
		const { identity, sessions } = connection.hello;
		Object.assign(connection, { identity, sessions });
		hub.send({ type: "welcome", identity, sessions, ...(legacy ? {} : { instanceId: hub.instanceId, sessionToken: connection.token }) }, ws);
	};

	const wss = new WebSocketServer({ server, path: "/ws" });
	wss.on("connection", (ws, request) => {
		const connection = { token: randomUUID(), sessions: [], request };
		connections.set(ws, connection);
		hub.socket = ws;
		ws.on("close", () => connections.delete(ws));
		if (!legacy) hub.send({ type: "snapshot", protocolVersion: 4, profile, instanceId: hub.instanceId, agents: [] }, ws);
		ws.on("message", (data) => {
			const frame = JSON.parse(String(data));
			if (frame.type === "pong") return ws.emit("frame-pong");
			if (frame.type !== "hello") return;
			hub.hellos.push(frame);
			connection.hello = frame;
			if (frame.sessions.some((id) => ![undefined, connection].includes(owner(id)))) {
				return hub.send({ type: "error", error: "session already owned" }, ws);
			}
			if (!hub.holdWelcome) hub.welcome(ws);
		});
	});

	await new Promise((resolve, reject) => {
		server.once("error", reject);
		server.listen(port, host, resolve);
	});
	hub.port = server.address().port;
	hub.url = `http://127.0.0.1:${hub.port}`;
	/** Connected plugins that completed the handshake. */
	hub.ready = () => hub.hellos.length > 0 && connections.size === 1;
	/** Resolves when the plugin has handled every frame sent so far. */
	hub.flush = (ws = hub.socket) => new Promise((resolve) => {
		ws.once("frame-pong", resolve);
		hub.send({ type: "ping" }, ws);
	});
	hub.dropConnections = () => {
		for (const ws of connections.keys()) ws.terminate();
	};
	hub.close = async () => {
		hub.dropConnections();
		await new Promise((resolve) => wss.close(resolve));
		server.closeAllConnections();
		await new Promise((resolve) => server.close(resolve));
	};
	return hub;
}
