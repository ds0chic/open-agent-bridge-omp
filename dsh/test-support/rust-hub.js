// In-memory stand-in for the parts of the Rust Hub that the DSH plugin talks
// to: `/health`, the `/ws` handshake, `/channel/ack` and the native tool routes.
// It enforces the V4 ownership headers, so a plugin that writes without a
// current welcome fails here as it does against `oab-server`.
//
// `legacy: true` models a Hub from before V4: no instance, no session token.

import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { WebSocketServer } from "ws";

export async function startRustHub({ port = 0, host = "127.0.0.1", profile = "default", legacy = false } = {}) {
	const instanceId = randomUUID();
	const connections = new Map(); // ws -> { token, sessions }
	const messages = [];
	const hub = { connections, messages, acks: [], ackAttempts: 0, failAcks: false, hellos: [] };

	const owns = (req, actorId) => legacy || [...connections.values()].some((connection) =>
		connection.token === req.headers["x-oab-session-token"]
		&& req.headers["x-oab-agent-id"] === actorId && connection.sessions.includes(actorId));

	function push(message) {
		for (const [ws, { sessions }] of connections) {
			if (!sessions.includes(message.toAgentId)) continue;
			ws.send(JSON.stringify({ type: "deliver", sessionId: message.toAgentId, message }));
			return true;
		}
		return false;
	}

	/** Route one message from a remote sender, as the Hub does for an exact live target. */
	hub.deliver = (fields) => {
		const message = {
			messageId: randomUUID(), conversationId: randomUUID(), fromAgentId: "remote-sender",
			identity: "global", attemptCount: 1, createdAt: Date.now(), ...fields,
		};
		messages.push(message);
		if (!push(message)) throw new Error(`no live session ${message.toAgentId}`);
		return message;
	};
	/** Repeat the frame of an already routed message. */
	hub.redeliver = (message) => push(message);
	hub.acksFor = (messageId) => hub.acks.filter((ack) => ack.messageId === messageId);

	const server = createServer(async (req, res) => {
		let raw = "";
		for await (const chunk of req) raw += chunk;
		const body = raw ? JSON.parse(raw) : undefined;
		const url = new URL(req.url, "http://hub");
		const respond = (status, value) => {
			res.writeHead(status, { "content-type": "application/json" });
			res.end(JSON.stringify(value));
		};
		if (url.pathname === "/health") {
			return respond(200, {
				status: "ok", product: "open-agent-bridge", protocolMajor: 2,
				...(legacy ? {} : { hub: { instanceId, profile, protocol: 4, port: server.address().port } }),
			});
		}
		if (url.pathname === "/channel/ack") {
			hub.ackAttempts++;
			if (hub.failAcks) return respond(503, { code: "hub_draining" });
			if (!owns(req, body.actorId)) return respond(409, { error: "not the bound actor" });
			hub.acks.push(body);
			return respond(200, body.state === "unknown"
				? { ...body, state: "failed", detail: `delivery_unknown: ${body.detail}` } : body);
		}
		if (url.pathname === "/api/v1/send") {
			if (!owns(req, body.fromAgentId)) return respond(409, { error: "not the bound actor" });
			const { fromAgentId, fromAgentName, target, message: content, mode, identity } = body;
			return respond(201, { message: hub.deliver({ fromAgentId, fromAgentName, toAgentId: target, content, mode, identity }) });
		}
		const inbox = /^\/api\/v1\/sessions\/([^/]+)\/inbox$/.exec(url.pathname);
		if (inbox) return respond(200, messages.filter((message) => message.toAgentId === decodeURIComponent(inbox[1])).reverse());
		const status = /^\/channel\/messages\/[^/]+\/([^/]+)\/status$/.exec(url.pathname);
		if (status) return respond(200, { state: hub.acksFor(status[1]).at(-1)?.state ?? "delivered_to_bridge", deliveredEarlier: true });
		respond(404, { error: "not found" });
	});

	const wss = new WebSocketServer({ server, path: "/ws" });
	wss.on("connection", (ws) => {
		const connection = { token: randomUUID(), sessions: [] };
		connections.set(ws, connection);
		ws.on("close", () => connections.delete(ws));
		if (!legacy) ws.send(JSON.stringify({ type: "snapshot", protocolVersion: 4, profile, instanceId, agents: [] }));
		ws.on("message", (data) => {
			const frame = JSON.parse(String(data));
			if (frame.type !== "hello") return;
			hub.hellos.push(frame);
			connection.sessions = frame.sessions;
			ws.send(JSON.stringify({
				type: "welcome", identity: frame.identity, sessions: frame.sessions,
				...(legacy ? {} : { instanceId, sessionToken: connection.token }),
			}));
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
