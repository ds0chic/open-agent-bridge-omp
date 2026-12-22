// Native DSH tools use the Rust hub's identity-scoped REST contract.
import { createHash, randomUUID } from "node:crypto";

// The host's ToolRunContext.callId is the logical intent. A second deliberate
// call with identical text has a new key. Legacy hosts without it get one key
// for this invocation only; no automatic write retry is performed.
function intentKey(callId) {
	if (typeof callId !== "string" || !callId) return randomUUID();
	return "dsh-" + createHash("sha256").update(callId).digest("hex");
}

export function v2Client(call, identity, generation = () => 0) {
	const scoped = (path) => `${path}?identity=${encodeURIComponent(identity())}`;
	async function submit(path, body, key) {
		try {
			const { message } = await call(path, {
				method: "POST", headers: { "X-OAB-Client-Message-Id": key }, body: JSON.stringify(body),
			}, body.fromAgentId);
			if (!message?.messageId || !message.conversationId) throw new Error("Missing Hub receipt");
			return message;
		} catch (error) {
			if (error.status && error.status < 500) throw error;
			throw new Error("Submission outcome unknown for " + key + "; check the original conversation before retrying.", { cause: error });
		}
	}
	const inboxPath = (agentId, suffix = "") => scoped(`/api/v1/sessions/${encodeURIComponent(agentId)}/inbox${suffix}`);

	async function receipts(messageId) {
		const snapshot = await call(scoped(`/channel/messages/${encodeURIComponent(messageId)}`));
		return {
			message: snapshot.messages.find((message) => message.messageId === messageId),
			receipts: snapshot.acknowledgements.filter((ack) => ack.messageId === messageId),
		};
	}

	return {
		receipts,
		async list(me, agents, includeOffline) {
			const sessions = await call(scoped("/api/v1/sessions"));
			return sessions.flatMap((row) => {
				const agentId = row.agentId ?? row.nativeSessionId;
				const bridgeState = row.bridgeState;
				const transportOnline = bridgeState === "online" || bridgeState === "surrogate_online";
				const lifecycle = row.lifecycle;
				const sleeping = lifecycle?.state === "sleeping" || lifecycle?.state === "deep_sleep";
				// A point-to-point send reactivates a connected session that sleeps.
				const sendable = Boolean(row.agentId && transportOnline);
				if (!agentId || (!sendable && !includeOffline)) return [];
				const status = transportOnline
					? (sleeping ? lifecycle.state : (agents.get(agentId)?.status ?? "online"))
					: "offline";
				return [{ agentId, title: row.name, project: row.projectPath, identity: row.identity,
					kind: row.harness, status, bridgeState, ...(lifecycle ? { lifecycle } : {}),
					sendable, self: agentId === me }];
			});
		},
		async send(fromAgentId, fromAgentName, args, callId) {
			const scope = generation();
			const key = intentKey(callId);
			const { messageId, conversationId } = await submit("/api/v1/send", { target: args.to, fromAgentId, fromAgentName,
				message: args.content, mode: args.mode, identity: identity(), autoHeal: false, expectsResponse: args.expectsResponse }, key);
			const recorded = { messageId, conversationId, clientMessageId: key };
			// A failed follow-up read must not invite the model to send again.
			try {
				if (scope !== generation()) throw new Error("Bridge endpoint changed");
				const path = "/channel/messages/" + encodeURIComponent(conversationId) + "/" + encodeURIComponent(messageId) + "/status";
				const status = await call(scoped(path));
				return { ...recorded, state: status.state ?? status.lastAckState ?? "stored", delivered: status.deliveredEarlier };
			} catch {
				return { ...recorded, state: "unknown", text: "Stored; check receipts by messageId. Do not repeat the send." };
			}
		},
		async reply(fromAgentId, fromAgentName, args, callId) {
			const scope = generation();
			const key = intentKey(callId);
			const { message: original } = await receipts(args.messageId);
			if (scope !== generation() || !original) throw new Error("Original message unavailable on this Hub");
			const message = await submit("/api/v1/reply", { fromAgentId, fromAgentName, agentId: original.fromAgentId,
				conversationId: original.conversationId, replyTo: original.messageId, message: args.content, identity: identity() }, key);
			return { messageId: message.messageId, conversationId: message.conversationId, clientMessageId: key };
		},
		async inbox(agentId, args) {
			const limit = args?.limit ?? 25;
			const messages = await call(`${inboxPath(agentId)}&pending=${args?.pendingOnly !== false}`);
			const groups = new Map();
			for (const message of messages) {
				const { conversationId, messageId, fromAgentId, createdAt } = message;
				let entry = groups.get(conversationId);
				if (!entry) {
					if (groups.size >= limit) continue;
					entry = { conversationId, lastMessage: message, lastMessageAt: createdAt, messages: [],
						replyWith: { messageId, conversationId, toAgentId: fromAgentId } };
					groups.set(conversationId, entry);
				}
				entry.messages.push(message);
			}
			const conversations = Array.from(groups.values(), (entry) => ({ ...entry, unread: entry.messages.length, messages: entry.messages.reverse() }));
			return { agentId, identity: identity(), count: conversations.length, conversations };
		},
		clear: (agentId, conversationId, messageIds) => call(inboxPath(agentId, messageIds === undefined ? "" : "/read"), {
			method: "POST", body: JSON.stringify({ conversationId, messageIds }),
		}, agentId),
	};
}
