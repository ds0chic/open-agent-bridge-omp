// SQLite persistence for the DSH bridge: sessions, conversations, messages and
// delivery receipts. Uses Node's built-in node:sqlite (Node 24), so the daemon
// has no native dependency.
//
// Receipts are append-only: every transition is one row in `acks`, while the
// message row keeps the highest state reached so routing and inbox queries stay
// O(1). `failed` / `discarded` are terminal and can be written from any state.
import { mkdirSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";

export const ACK_STATES = ["queued", "routed", "accepted", "claimed", "settled", "read", "failed", "discarded"];

const RANK = { queued: 0, routed: 1, accepted: 2, claimed: 3, settled: 4, read: 4, failed: 5, discarded: 5 };
const TERMINAL = new Set(["failed", "discarded"]);
/** Receipts that describe a native/host outcome. A retried POST after a lost
 *  response must not duplicate them; transport history (queued/routed) stays
 *  append-only because each hop is real routing evidence. */
const NATIVE_RECEIPTS = new Set(["accepted", "claimed", "settled", "read", "failed", "discarded"]);

export function defaultDbPath(env = process.env) {
	return join(env.DSH_OPEN_AGENT_BRIDGE_DIR ?? join(homedir(), ".dsh-open-agent-bridge"), "bridge.sqlite");
}

const now = () => Date.now();

/** @param {{path?: string, env?: NodeJS.ProcessEnv}} [options] */
export function openStore(options = {}) {
	const path = options.path ?? defaultDbPath(options.env);
	if (path !== ":memory:") mkdirSync(dirname(path), { recursive: true });
	const db = new DatabaseSync(path);
	db.exec("PRAGMA journal_mode = WAL");
	db.exec("PRAGMA foreign_keys = ON");
	db.exec(`
		CREATE TABLE IF NOT EXISTS sessions (
			agent_id TEXT PRIMARY KEY,
			kind TEXT NOT NULL DEFAULT 'dsh',
			name TEXT NOT NULL DEFAULT '',
			project TEXT NOT NULL DEFAULT '',
			identity TEXT NOT NULL DEFAULT 'global',
			pid INTEGER,
			host TEXT,
			status TEXT NOT NULL DEFAULT 'offline',
			catalog_json TEXT NOT NULL DEFAULT '[]',
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL,
			last_seen INTEGER NOT NULL
		);
		CREATE TABLE IF NOT EXISTS conversations (
			id TEXT PRIMARY KEY,
			created_at INTEGER NOT NULL,
			last_message_at INTEGER NOT NULL
		);
		CREATE TABLE IF NOT EXISTS messages (
			id TEXT PRIMARY KEY,
			conversation_id TEXT NOT NULL,
			reply_to TEXT,
			from_agent_id TEXT NOT NULL,
			from_agent_name TEXT NOT NULL DEFAULT '',
			to_agent_id TEXT,
			kind TEXT NOT NULL DEFAULT 'chat',
			mode TEXT NOT NULL DEFAULT 'followup',
			content TEXT NOT NULL,
			meta_json TEXT NOT NULL DEFAULT '{}',
			identity TEXT NOT NULL DEFAULT 'global',
			requires_ack INTEGER NOT NULL DEFAULT 0,
			expects_response INTEGER NOT NULL DEFAULT 0,
			state TEXT NOT NULL DEFAULT 'queued',
			created_at INTEGER NOT NULL,
			expires_at INTEGER
		);
		CREATE INDEX IF NOT EXISTS messages_to ON messages (to_agent_id, created_at);
		CREATE INDEX IF NOT EXISTS messages_conversation ON messages (conversation_id, created_at);
		CREATE TABLE IF NOT EXISTS acks (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			message_id TEXT NOT NULL,
			state TEXT NOT NULL,
			actor_id TEXT NOT NULL DEFAULT '',
			actor_type TEXT NOT NULL DEFAULT 'bridge',
			detail TEXT NOT NULL DEFAULT '',
			at INTEGER NOT NULL
		);
		CREATE INDEX IF NOT EXISTS acks_message ON acks (message_id, at);
		CREATE INDEX IF NOT EXISTS acks_actor_state ON acks (actor_id, state);
	`);

	const stmt = {
		upsertSession: db.prepare(`
			INSERT INTO sessions (agent_id, kind, name, project, identity, pid, host, status, catalog_json, created_at, updated_at, last_seen)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(agent_id) DO UPDATE SET
				kind = excluded.kind,
				name = excluded.name,
				project = excluded.project,
				identity = excluded.identity,
				pid = excluded.pid,
				host = excluded.host,
				status = excluded.status,
				catalog_json = excluded.catalog_json,
				updated_at = excluded.updated_at,
				last_seen = excluded.last_seen
		`),
		getSession: db.prepare("SELECT * FROM sessions WHERE agent_id = ?"),
		listSessions: db.prepare("SELECT * FROM sessions ORDER BY last_seen DESC"),
		touchSession: db.prepare("UPDATE sessions SET status = ?, last_seen = ?, updated_at = ? WHERE agent_id = ?"),
		markOfflineByPid: db.prepare("UPDATE sessions SET status = 'offline', updated_at = ? WHERE pid = ?"),
		insertConversation: db.prepare("INSERT OR IGNORE INTO conversations (id, created_at, last_message_at) VALUES (?, ?, ?)"),
		touchConversation: db.prepare("UPDATE conversations SET last_message_at = ? WHERE id = ?"),
		getConversation: db.prepare("SELECT * FROM conversations WHERE id = ?"),
		insertMessage: db.prepare(`
			INSERT INTO messages (id, conversation_id, reply_to, from_agent_id, from_agent_name, to_agent_id, kind, mode,
				content, meta_json, identity, requires_ack, expects_response, state, created_at, expires_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?)
		`),
		getMessage: db.prepare("SELECT * FROM messages WHERE id = ?"),
		listConversationMessages: db.prepare("SELECT * FROM messages WHERE conversation_id = ? ORDER BY created_at ASC"),
		setMessageState: db.prepare("UPDATE messages SET state = ? WHERE id = ?"),
		queuedFor: db.prepare("SELECT * FROM messages WHERE state = 'queued' ORDER BY created_at ASC LIMIT ?"),
		queuedTargeted: db.prepare(
			"SELECT * FROM messages WHERE state = 'queued' AND to_agent_id = ? ORDER BY created_at ASC LIMIT ?",
		),
		replayable: db.prepare(`
			SELECT * FROM messages m
			WHERE (m.state = 'queued' OR (m.state = 'routed' AND m.to_agent_id IS NOT NULL))
			  AND NOT EXISTS (
				SELECT 1 FROM acks a
				WHERE a.message_id = m.id
				  AND a.state IN ('accepted', 'claimed', 'settled', 'read', 'failed', 'discarded')
			  )
			ORDER BY m.created_at ASC
			LIMIT ?
		`),
		insertAck: db.prepare(
			"INSERT INTO acks (message_id, state, actor_id, actor_type, detail, at) VALUES (?, ?, ?, ?, ?, ?)",
		),
		insertNativeAckIfAbsent: db.prepare(`
			INSERT INTO acks (message_id, state, actor_id, actor_type, detail, at)
			SELECT ?, ?, ?, ?, ?, ?
			WHERE NOT EXISTS (
				SELECT 1 FROM acks WHERE message_id = ? AND state = ? AND actor_id = ? AND actor_type = ?
			)
		`),
		listAcks: db.prepare("SELECT * FROM acks WHERE message_id = ? ORDER BY at ASC, id ASC"),
		hasAck: db.prepare("SELECT 1 AS found FROM acks WHERE message_id = ? AND state = ? AND actor_id = ? LIMIT 1"),
		counts: db.prepare("SELECT (SELECT COUNT(*) FROM messages) AS messages, (SELECT COUNT(*) FROM sessions) AS sessions"),
	};

	const parseSession = (row) => ({
		agentId: row.agent_id,
		kind: row.kind,
		name: row.name,
		project: row.project,
		identity: row.identity,
		pid: row.pid,
		host: row.host,
		status: row.status,
		catalog: JSON.parse(row.catalog_json || "[]"),
		createdAt: row.created_at,
		updatedAt: row.updated_at,
		lastSeen: row.last_seen,
	});

	const parseMessage = (row) =>
		row
			? {
					messageId: row.id,
					conversationId: row.conversation_id,
					replyTo: row.reply_to ?? undefined,
					fromAgentId: row.from_agent_id,
					fromAgentName: row.from_agent_name,
					toAgentId: row.to_agent_id ?? undefined,
					kind: row.kind,
					mode: row.mode,
					content: row.content,
					meta: JSON.parse(row.meta_json || "{}"),
					identity: row.identity,
					requiresAck: Boolean(row.requires_ack),
					expectsResponse: Boolean(row.expects_response),
					state: row.state,
					createdAt: row.created_at,
					expiresAt: row.expires_at ?? undefined,
				}
			: null;

	const parseAck = (row) => ({
		messageId: row.message_id,
		state: row.state,
		actorId: row.actor_id,
		actorType: row.actor_type,
		detail: row.detail,
		at: row.at,
	});

	const api = {
		path,

		registerSession(input) {
			const at = now();
			const existing = stmt.getSession.get(input.agentId);
			stmt.upsertSession.run(
				input.agentId,
				input.kind ?? existing?.kind ?? "dsh",
				input.name ?? existing?.name ?? "",
				input.project ?? existing?.project ?? "",
				input.identity ?? existing?.identity ?? "global",
				input.pid ?? existing?.pid ?? null,
				input.host ?? existing?.host ?? null,
				input.status ?? existing?.status ?? "online",
				JSON.stringify(input.catalog ?? JSON.parse(existing?.catalog_json ?? "[]")),
				existing?.created_at ?? at,
				at,
				at,
			);
			return api.getSession(input.agentId);
		},

		getSession(agentId) {
			const row = stmt.getSession.get(agentId);
			return row ? parseSession(row) : null;
		},

		listSessions(filter = {}) {
			let rows = stmt.listSessions.all().map(parseSession);
			if (filter.identity) rows = rows.filter((s) => s.identity === filter.identity);
			if (filter.includeOffline === false) rows = rows.filter((s) => s.status !== "offline");
			return rows;
		},

		touchSession(agentId, status = "online") {
			stmt.touchSession.run(status, now(), now(), agentId);
		},

		markOfflineByPid(pid) {
			stmt.markOfflineByPid.run(now(), pid);
		},

		/** A conversation is created on first use and touched on every message. */
		ensureConversation(id) {
			const at = now();
			stmt.insertConversation.run(id, at, at);
			return api.getConversation(id);
		},

		getConversation(id) {
			const row = stmt.getConversation.get(id);
			return row
				? { conversationId: row.id, createdAt: row.created_at, lastMessageAt: row.last_message_at }
				: null;
		},

		/** Insert a message once; a repeated messageId returns the stored row. */
		createMessage(input) {
			const existing = stmt.getMessage.get(input.messageId);
			if (existing) return { created: false, message: parseMessage(existing) };
			const at = input.createdAt ?? now();
			api.ensureConversation(input.conversationId);
			stmt.insertMessage.run(
				input.messageId,
				input.conversationId,
				input.replyTo ?? null,
				input.fromAgentId,
				input.fromAgentName ?? "",
				input.toAgentId ?? null,
				input.kind ?? "chat",
				input.mode ?? "followup",
				input.content,
				JSON.stringify(input.meta ?? {}),
				input.identity ?? "global",
				input.requiresAck ? 1 : 0,
				input.expectsResponse ? 1 : 0,
				at,
				input.expiresAt ?? null,
			);
			stmt.touchConversation.run(at, input.conversationId);
			const message = api.getMessage(input.messageId);
			api.addAck({ messageId: message.messageId, state: "queued", actorId: input.fromAgentId, actorType: "bridge", detail: "stored" });
			return { created: true, message };
		},

		getMessage(messageId) {
			return parseMessage(stmt.getMessage.get(messageId));
		},

		listConversationMessages(conversationId) {
			return stmt.listConversationMessages.all(conversationId).map(parseMessage);
		},

		/** Append a receipt; the message row advances only forward. Native/host
		 *  receipts are idempotent per (message, state, actor): a retried POST
		 *  after a lost response keeps one semantic row. Transport receipts
		 *  (queued/routed) remain append-only hop evidence. */
		addAck({ messageId, state, actorId = "", actorType = "bridge", detail = "" }) {
			if (!ACK_STATES.includes(state)) throw new Error(`unknown ack state: ${state}`);
			const message = api.getMessage(messageId);
			if (!message) throw new Error(`unknown message: ${messageId}`);
			const at = now();
			if (NATIVE_RECEIPTS.has(state)) {
				const result = stmt.insertNativeAckIfAbsent.run(
					messageId,
					state,
					actorId,
					actorType,
					detail,
					at,
					messageId,
					state,
					actorId,
					actorType,
				);
				if (Number(result.changes ?? 0) === 0) {
					const existing = api
						.listAcks(messageId)
						.find((ack) => ack.state === state && ack.actorId === actorId && ack.actorType === actorType);
					return existing ?? { messageId, state, actorId, actorType, detail, at };
				}
			} else {
				stmt.insertAck.run(messageId, state, actorId, actorType, detail, at);
			}
			const current = RANK[message.state] ?? 0;
			if (TERMINAL.has(state) || RANK[state] > current) {
				stmt.setMessageState.run(TERMINAL.has(state) ? state : state, messageId);
			}
			return { messageId, state, actorId, actorType, detail, at };
		},

		listAcks(messageId) {
			return stmt.listAcks.all(messageId).map(parseAck);
		},

		hasAck(messageId, state, actorId) {
			return Boolean(stmt.hasAck.get(messageId, state, actorId));
		},

		/** Undelivered messages, oldest first. `toAgentId` narrows to one target. */
		queued(limit = 100, toAgentId = undefined) {
			const rows = toAgentId
				? stmt.queuedTargeted.all(toAgentId, limit)
				: stmt.queuedFor.all(limit);
			return rows.map(parseMessage);
		},

		/** Messages still awaiting native acceptance: queued rows plus targeted
		 *  rows that were routed to a process that disconnected before ACK.
		 *  accepted/claimed/settled/read/failed/discarded receipts exclude a row,
		 *  so a host-accepted message is never replayed. Broadcast rows are not
		 *  replayed after routing (they reached every live session already). */
		replayable(limit = 100) {
			return stmt.replayable.all(limit).map(parseMessage);
		},

		/** Inbox view for one session: unread messages grouped by conversation. */
		inbox(agentId, { identity = "global", pendingOnly = true, limit = 25 } = {}) {
			const rows = db
				.prepare(
					`SELECT * FROM messages
					 WHERE identity = ?
					   AND (to_agent_id = ? OR to_agent_id IS NULL)
					   AND from_agent_id != ?
					 ORDER BY created_at DESC
					 LIMIT 500`,
				)
				.all(identity, agentId, agentId)
				.map(parseMessage)
				.filter((m) => !api.hasAck(m.messageId, "read", agentId))
				.filter((m) => (pendingOnly ? !TERMINAL.has(m.state) : true));

			const byConversation = new Map();
			for (const message of rows) {
				const entry = byConversation.get(message.conversationId) ?? { messages: [] };
				entry.messages.push(message);
				byConversation.set(message.conversationId, entry);
			}
			const conversations = [...byConversation.entries()]
				.map(([conversationId, entry]) => {
					const messages = entry.messages.sort((a, b) => a.createdAt - b.createdAt);
					const last = messages[messages.length - 1];
					return {
						conversationId,
						unread: messages.length,
						lastMessageAt: last.createdAt,
						lastMessage: last,
						replyWith: { messageId: last.messageId, conversationId, toAgentId: last.fromAgentId },
						messages,
					};
				})
				.sort((a, b) => b.lastMessageAt - a.lastMessageAt)
				.slice(0, limit);
			return { agentId, identity, count: conversations.length, conversations };
		},

		/** Mark a conversation (or all) read for one session. */
		read(agentId, { conversationId, identity = "global" } = {}) {
			const rows = api.inbox(agentId, { identity, pendingOnly: false, limit: 1000 }).conversations;
			let marked = 0;
			for (const conversation of rows) {
				if (conversationId && conversation.conversationId !== conversationId) continue;
				for (const message of conversation.messages) {
					if (api.hasAck(message.messageId, "read", agentId)) continue;
					api.addAck({
						messageId: message.messageId,
						state: "read",
						actorId: agentId,
						actorType: "client",
						detail: "inbox read",
					});
					marked += 1;
				}
			}
			return { marked };
		},

		stats() {
			const counts = stmt.counts.get();
			return { path, messages: counts.messages, sessions: counts.sessions };
		},

		close() {
			db.close();
		},
	};

	return api;
}
