#!/usr/bin/env node
// CLI for the DSH bridge: run the hub, run the MCP adapter, or poke it by hand.
//
//   dsh-bridge serve [--host 127.0.0.1] [--port 7517] [--db <path>]
//   dsh-bridge mcp   [--registry-url <url>] [--identity <ns>] [--name <label>]
//   dsh-bridge status|agents
//   dsh-bridge send <to> <message> [--from <id>] [--mode followup|steer|inject]
//   dsh-bridge inbox <agentId> [--pendingOnly false] [--limit 25]
//   dsh-bridge read <agentId> [conversationId]
//   dsh-bridge receipts <messageId>
import { openStore } from "../lib/core/store.js";
import { startRegistry } from "../lib/core/registry.js";
import { runMcpServer } from "../lib/core/mcp.js";

const argv = process.argv.slice(2);
const command = argv[0];
const rest = argv.slice(1);

function flags(args) {
	const out = {};
	for (let i = 0; i < args.length; i++) {
		const arg = args[i];
		if (!arg.startsWith("--")) continue;
		const [key, inline] = arg.slice(2).split("=");
		if (inline !== undefined) out[key] = inline;
		else if (args[i + 1] !== undefined && !args[i + 1].startsWith("--")) out[key] = args[++i];
		else out[key] = "true";
	}
	return out;
}

function positional(args) {
	const out = [];
	for (let i = 0; i < args.length; i++) {
		const arg = args[i];
		if (arg.startsWith("--")) {
			const inline = arg.slice(2).split("=")[1] !== undefined;
			if (!inline && args[i + 1] !== undefined && !args[i + 1].startsWith("--")) i++;
			continue;
		}
		out.push(arg);
	}
	return out;
}

const options = flags(rest);
const args = positional(rest);
const identity = options.identity ?? process.env.DSH_BRIDGE_IDENTITY ?? "global";
const registryUrl = (options["registry-url"] ?? process.env.DSH_BRIDGE_URL ?? "http://127.0.0.1:7517").replace(/\/+$/, "");

async function http(path, init) {
	const response = await fetch(`${registryUrl}${path}`, {
		...init,
		headers: { "content-type": "application/json", ...(init?.headers ?? {}) },
		signal: AbortSignal.timeout(15_000),
	});
	const body = await response.json().catch(() => ({}));
	if (!response.ok) throw new Error(body?.error ?? `bridge returned ${response.status}`);
	return body;
}

function print(value) {
	process.stdout.write(`${typeof value === "string" ? value : JSON.stringify(value, null, 2)}\n`);
}

async function main() {
	switch (command) {
		case "serve": {
			const store = openStore({ path: options.db });
			const registry = await startRegistry({
				store,
				port: Number(options.port ?? process.env.DSH_BRIDGE_PORT ?? 7517),
				host: options.host ?? "127.0.0.1",
			});
			process.stderr.write(`[dsh-bridge] listening on ${registry.url} (db: ${store.path})\n`);
			print({ url: registry.url, db: store.path, pid: process.pid });
			const shutdown = async () => {
				await registry.close().catch(() => {});
				store.close();
				process.exit(0);
			};
			process.on("SIGINT", shutdown);
			process.on("SIGTERM", shutdown);
			return;
		}
		case "mcp":
			await runMcpServer({
				registryUrl,
				identity,
				name: options.name ?? `mcp-${process.pid}`,
				agentId: options.agentId ?? `mcp-${process.pid}`,
			});
			return;
		case "status": {
			const [health, stats] = await Promise.all([http("/health"), http("/stats")]);
			print({ ...health, ...stats, registryUrl });
			return;
		}
		case "agents": {
			print(await http(`/agents?identity=${encodeURIComponent(identity)}&includeOffline=${options.includeOffline ?? "true"}`));
			return;
		}
		case "send": {
			const [to, ...words] = args;
			const message = words.join(" ");
			if (!to || !message) throw new Error("usage: dsh-bridge send <to> <message>");
			const body = await http("/channel/messages", {
				method: "POST",
				body: JSON.stringify({
					fromAgentId: options.from ?? `cli-${process.pid}`,
					fromAgentName: options.name ?? `cli-${process.pid}`,
					toAgentId: to,
					content: message,
					mode: options.mode ?? "followup",
					identity,
					requiresAck: true,
				}),
			});
			print({ messageId: body.message.messageId, state: body.message.state, delivered: body.delivered });
			return;
		}
		case "inbox": {
			const [agentId] = args;
			if (!agentId) throw new Error("usage: dsh-bridge inbox <agentId>");
			print(
				await http(
					`/channel/conversations?agentId=${encodeURIComponent(agentId)}&identity=${encodeURIComponent(identity)}&pendingOnly=${options.pendingOnly ?? "true"}&limit=${Number(options.limit ?? 25)}`,
				),
			);
			return;
		}
		case "read": {
			const [agentId, conversationId] = args;
			if (!agentId) throw new Error("usage: dsh-bridge read <agentId> [conversationId]");
			print(await http("/channel/read", { method: "POST", body: JSON.stringify({ agentId, conversationId, identity }) }));
			return;
		}
		case "receipts": {
			const [messageId] = args;
			if (!messageId) throw new Error("usage: dsh-bridge receipts <messageId>");
			print(await http(`/channel/messages/${encodeURIComponent(messageId)}/receipts`));
			return;
		}
		default:
			print(`dsh-bridge <serve|mcp|status|agents|send|inbox|read|receipts>\n\nRun \`dsh-bridge serve\` for the hub, \`dsh-bridge mcp\` for an MCP client config.`);
	}
}

main().catch((error) => {
	process.stderr.write(`dsh-bridge: ${String(error?.message ?? error)}\n`);
	process.exit(1);
});
