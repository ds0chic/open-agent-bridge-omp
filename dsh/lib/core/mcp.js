// Minimal MCP (Model Context Protocol) stdio server for the bridge. Implements
// the tool surface only — enough for Claude Code, Codex, OMP and any other MCP
// client to reach DSH sessions. Newline-delimited JSON-RPC 2.0, no SDK dependency.
//
// The adapter registers itself as an `mcp` session, so DSH agents can address it
// like any other peer (`bridge_send_agent_message` → this inbox) and it can
// address them back.
import { createInterface } from "node:readline";

const PROTOCOL_VERSION = "2025-06-18";

const GUIDE = `# open-agent-bridge for DeepSeek Harness

Tools:
- list_agents(): every session on the hub (DSH sessions + MCP clients), with status.
- message_client_session(clientId|project, message, mode?): message a peer.
  mode=followup (default) starts a new turn; steer/inject need a running target.
- channel_inbox(): unread conversations for this MCP client, with reply addresses.
- reply(messageId, message): answer an inbound message inside its conversation.
- channel_receipts(messageId): queued -> routed -> accepted -> claimed -> settled.

Delivery is cross-process: a message for a DSH session reaches whichever DSH
process owns it, and an unloaded session is resumed before delivery. If no DSH
process is running, the message stays queued in SQLite and is delivered when one
connects.`;

function tool(name, description, inputSchema) {
	return { name, description, inputSchema };
}

const TOOLS = [
	tool("agent_bridge_guide", "Read this bridge's usage guide.", { type: "object", properties: {} }),
	tool("list_agents", "List sessions on the bridge hub.", {
		type: "object",
		properties: {
			includeOffline: { type: "boolean", description: "Include sessions with no live process (default true)." },
		},
	}),
	tool("message_client_session", "Send a message to another session.", {
		type: "object",
		properties: {
			clientId: { type: "string", description: "Exact target agentId (preferred)." },
			project: { type: "string", description: "Project name/path substring when clientId is unknown." },
			message: { type: "string", description: "Message text." },
			mode: { type: "string", enum: ["followup", "inject", "steer"], description: "Default followup." },
			expectsResponse: { type: "boolean", description: "Whether a reply is required." },
		},
		required: ["message"],
	}),
	tool("channel_inbox", "List unread conversations for this MCP client.", {
		type: "object",
		properties: {
			pendingOnly: { type: "boolean", description: "Hide failed/discarded messages (default true)." },
			limit: { type: "number", description: "Max conversations (default 25)." },
		},
	}),
	tool("reply", "Reply to an inbound message.", {
		type: "object",
		properties: {
			messageId: { type: "string", description: "messageId from channel_inbox.replyWith." },
			message: { type: "string", description: "Reply text." },
		},
		required: ["messageId", "message"],
	}),
	tool("channel_receipts", "Receipt trail for one message.", {
		type: "object",
		properties: { messageId: { type: "string" } },
		required: ["messageId"],
	}),
	tool("channel_clear", "Mark bridge conversations read for this MCP client.", {
		type: "object",
		properties: { conversationId: { type: "string" } },
	}),
];

function textResult(value) {
	return {
		content: [{ type: "text", text: typeof value === "string" ? value : JSON.stringify(value, null, 2) }],
	};
}

function errorResult(message) {
	return { content: [{ type: "text", text: `error: ${message}` }], isError: true };
}

/**
 * @param {{registryUrl?: string, identity?: string, name?: string, stdin?: NodeJS.ReadableStream, stdout?: NodeJS.WritableStream, logger?: Console}} options
 */
export async function runMcpServer(options = {}) {
	const registryUrl = (options.registryUrl ?? process.env.DSH_BRIDGE_URL ?? "http://127.0.0.1:7517").replace(/\/+$/, "");
	const identity = options.identity ?? process.env.DSH_BRIDGE_IDENTITY ?? "global";
	const selfId = options.agentId ?? `mcp-${process.pid}`;
	const selfName = options.name ?? `mcp-${process.pid}`;
	const logger = options.logger ?? console;
	const stdin = options.stdin ?? process.stdin;
	const stdout = options.stdout ?? process.stdout;

	async function call(path, init = {}) {
		const response = await fetch(`${registryUrl}${path}`, {
			...init,
			headers: { "content-type": "application/json", ...(init.headers ?? {}) },
			signal: AbortSignal.timeout(15_000),
		});
		const body = await response.json().catch(() => ({}));
		if (!response.ok) throw new Error(body?.error ?? `bridge returned ${response.status}`);
		return body;
	}

	const HEARTBEAT_MS = 10_000;

	async function registerSelf() {
		await call("/agents", {
			method: "POST",
			body: JSON.stringify({ agentId: selfId, kind: "mcp", name: selfName, identity, pid: process.pid, host: "127.0.0.1" }),
		});
	}

	function reportFailure(operation, error) {
		logger.error?.(
			`[mcp] ${operation} ${selfId} at ${registryUrl} failed: ${String(error?.message ?? error)}`,
		);
	}

	// One periodic tick both refreshes the heartbeat and re-upserts the session:
	// an upsert restores the row after a hub restart with a fresh database, and
	// retries an initial registration once an unreachable hub comes back.
	let registeredOnce = false;
	async function heartbeatTick() {
		try {
			const rows = await call(`/agents?identity=${encodeURIComponent(identity)}&includeOffline=true`);
			if (registeredOnce && !rows.some((row) => row.agentId === selfId)) {
				reportFailure("re-register", `${selfId} is missing from the hub (hub restarted with a fresh database?)`);
			}
		} catch {
			// The upsert below reports an unreachable hub once, with operation/target/error.
		}
		try {
			await registerSelf();
			registeredOnce = true;
		} catch (error) {
			registeredOnce = false;
			reportFailure("register", error);
		}
		try {
			await call(`/agents/${encodeURIComponent(selfId)}/heartbeat`, { method: "POST" });
		} catch (error) {
			reportFailure("heartbeat", error);
		}
	}

	void heartbeatTick();
	const heartbeat = setInterval(() => {
		void heartbeatTick();
	}, HEARTBEAT_MS);
	heartbeat.unref?.();

	async function listAgents(args = {}) {
		await registerSelf().catch(() => {});
		const rows = await call(
			`/agents?identity=${encodeURIComponent(identity)}&includeOffline=${args.includeOffline === false ? "false" : "true"}`,
		);
		return rows.map((row) => ({
			agentId: row.agentId,
			name: row.name,
			kind: row.kind,
			project: row.project,
			status: row.online ? row.status || "online" : "offline",
			self: row.agentId === selfId,
		}));
	}

	async function resolveTarget(args) {
		const agents = await listAgents({ includeOffline: true });
		if (args.clientId) {
			const wanted = String(args.clientId);
			const exact = agents.find((agent) => agent.agentId === wanted);
			if (exact) return exact;
			const matches = agents.filter((agent) => agent.agentId.startsWith(wanted));
			if (matches.length === 0) throw new Error(`no session matches clientId "${wanted}"`);
			if (matches.length > 1) {
				throw new Error(
					`clientId "${wanted}" is ambiguous: matches ${matches.length} sessions (${matches
						.map((agent) => agent.agentId)
						.join(", ")})`,
				);
			}
			return matches[0];
		}
		if (!args.project) throw new Error("clientId or project is required");
		const needle = String(args.project).toLowerCase();
		const matches = agents.filter(
			(agent) =>
				agent.agentId !== selfId &&
				(agent.project?.toLowerCase().includes(needle) || agent.name?.toLowerCase().includes(needle)),
		);
		if (matches.length === 0) throw new Error(`no session matches project "${args.project}"`);
		if (matches.length > 1) {
			throw new Error(
				`project "${args.project}" is ambiguous: matches ${matches.length} sessions (${matches
					.map((agent) => agent.agentId)
					.join(", ")})`,
			);
		}
		return matches[0];
	}

	async function dispatch(name, args) {
		switch (name) {
			case "agent_bridge_guide":
				return textResult(GUIDE);
			case "list_agents":
				return textResult(await listAgents(args));
			case "message_client_session": {
				if (!args.message) throw new Error("message is required");
				const target = await resolveTarget(args);
				const body = await call("/channel/messages", {
					method: "POST",
					body: JSON.stringify({
						fromAgentId: selfId,
						fromAgentName: selfName,
						toAgentId: target.agentId,
						content: String(args.message),
						mode: args.mode ?? "followup",
						identity,
						expectsResponse: Boolean(args.expectsResponse),
						requiresAck: true,
					}),
				});
				return textResult({
					to: target.agentId,
					messageId: body.message.messageId,
					conversationId: body.message.conversationId,
					state: body.message.state,
					delivered: body.delivered,
				});
			}
			case "channel_inbox":
				await registerSelf().catch(() => {});
				return textResult(
					await call(
						`/channel/conversations?agentId=${encodeURIComponent(selfId)}&identity=${encodeURIComponent(identity)}&pendingOnly=${args.pendingOnly === false ? "false" : "true"}&limit=${Number(args.limit ?? 25)}`,
					),
				);
			case "reply": {
				if (!args.messageId) throw new Error("messageId is required");
				const original = await call(`/channel/messages/${encodeURIComponent(args.messageId)}`);
				if (original.identity !== undefined && original.identity !== identity) {
					throw new Error(
						`message "${args.messageId}" belongs to identity "${original.identity}", not "${identity}"`,
					);
				}
				// A directed message may only be answered by its addressee; broadcasts
				// (no toAgentId) may be answered from the inbox that surfaced them.
				if (original.toAgentId && original.toAgentId !== selfId) {
					throw new Error(
						`message "${args.messageId}" is addressed to "${original.toAgentId}", not this MCP client "${selfId}"`,
					);
				}
				const body = await call("/channel/messages", {
					method: "POST",
					body: JSON.stringify({
						fromAgentId: selfId,
						fromAgentName: selfName,
						toAgentId: original.fromAgentId,
						conversationId: original.conversationId,
						replyTo: original.messageId,
						content: String(args.message ?? ""),
						identity,
						requiresAck: true,
					}),
				});
				return textResult({ messageId: body.message.messageId, state: body.message.state });
			}
			case "channel_receipts":
				return textResult(await call(`/channel/messages/${encodeURIComponent(String(args.messageId))}/receipts`));
			case "channel_clear":
				await registerSelf().catch(() => {});
				return textResult(
					await call("/channel/read", {
						method: "POST",
						body: JSON.stringify({ agentId: selfId, identity, conversationId: args.conversationId }),
					}),
				);
			default:
				throw new Error(`unknown tool: ${name}`);
		}
	}

	const write = (message) => {
		stdout.write(`${JSON.stringify(message)}\n`);
	};

	async function handle(message) {
		if (!message || typeof message.method !== "string") return;
		const { id, method, params } = message;
		const respond = (result) => {
			if (id !== undefined) write({ jsonrpc: "2.0", id, result });
		};
		const fail = (code, error) => {
			if (id !== undefined) write({ jsonrpc: "2.0", id, error: { code, message: error } });
		};

		switch (method) {
			case "initialize":
				respond({
					protocolVersion: params?.protocolVersion ?? PROTOCOL_VERSION,
					capabilities: { tools: {} },
					serverInfo: { name: "dsh-open-agent-bridge", version: "0.1.0" },
				});
				return;
			case "ping":
				respond({});
				return;
			case "tools/list":
				respond({ tools: TOOLS });
				return;
			case "tools/call": {
				const name = params?.name;
				const args = params?.arguments ?? {};
				try {
					respond(await dispatch(name, args));
				} catch (error) {
					respond(errorResult(String(error?.message ?? error)));
				}
				return;
			}
			case "resources/list":
				respond({ resources: [] });
				return;
			case "prompts/list":
				respond({ prompts: [] });
				return;
			default:
				// Notifications (no id) and unsupported methods are ignored; MCP clients
				// tolerate an empty response for optional surfaces.
				if (id !== undefined && !method.startsWith("notifications/")) fail(-32601, `method not found: ${method}`);
		}
	}

	const rl = createInterface({ input: stdin, crlfDelay: Infinity });
	rl.on("line", (line) => {
		if (!line.trim()) return;
		let message;
		try {
			message = JSON.parse(line);
		} catch {
			return;
		}
		void handle(message).catch((error) => logger.error?.(`[mcp] ${String(error?.stack ?? error)}`));
	});
	rl.on("close", () => {
		clearInterval(heartbeat);
		call(`/agents/${encodeURIComponent(selfId)}/offline`, { method: "POST" }).catch(() => {});
	});

	return { selfId, stop: () => rl.close() };
}
