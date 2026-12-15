// Native DSH tools use the Rust hub's identity-scoped REST contract.
export function v2Client(call, identity) {
	const scoped = (path) => `${path}?identity=${encodeURIComponent(identity())}`;
	const post = (path, body) => call(path, { method: "POST", body: JSON.stringify(body) });
	const inboxPath = (agentId) => scoped(`/api/v1/sessions/${encodeURIComponent(agentId)}/inbox`);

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
				const sendable = Boolean(row.agentId && transportOnline && !sleeping);
				if (!agentId || (!sendable && !includeOffline)) return [];
				const status = transportOnline
					? (sleeping ? lifecycle.state : (agents.get(agentId)?.status ?? "online"))
					: "offline";
				return [{ agentId, title: row.name, project: row.projectPath, identity: row.identity,
					kind: row.harness, status, bridgeState, ...(lifecycle ? { lifecycle } : {}),
					sendable, self: agentId === me }];
			});
		},
		async send(fromAgentId, fromAgentName, args) {
			const { message } = await post("/api/v1/send", { target: args.to, fromAgentId, fromAgentName,
				message: args.content, mode: args.mode, identity: identity(), autoHeal: false, expectsResponse: args.expectsResponse });
			const { messageId, conversationId } = message;
			const status = await call(scoped(`/channel/messages/${encodeURIComponent(conversationId)}/${encodeURIComponent(messageId)}/status`));
			return { messageId, conversationId, state: status.lastAckState ?? "stored", delivered: status.deliveredEarlier };
		},
		async reply(fromAgentId, fromAgentName, args) {
			const { message: original } = await receipts(args.messageId);
			const { message } = await post("/api/v1/reply", { fromAgentId, fromAgentName, agentId: original.fromAgentId,
				conversationId: original.conversationId, replyTo: original.messageId, message: args.content, identity: identity() });
			return { messageId: message.messageId, conversationId: message.conversationId };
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
		clear: (agentId, conversationId) => post(inboxPath(agentId), { conversationId }),
	};
}
