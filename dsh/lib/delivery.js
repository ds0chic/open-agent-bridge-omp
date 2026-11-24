// Delivery helpers for the DSH half of the bridge. Pure functions plus one
// reconciler, so they can be unit-tested without a Harness process.
//
// A delivered message is a native user-role message built by the host
// (`createUserMessage` + `freezeMessage`). Its source marks the bridge as the
// provenance, and a one-line header keeps the sender reachable by the model.
// Receipts come from the target's own inbox log:
//   pending   still queued in next-turn/next-step
//   claimed   an inbox splice removed it (a turn claimed it)
//   discarded the splice outcome was `canceled`
//   unknown   not in this snapshot (already settled, or never inserted)

export const RELAY_KIND = "open-agent-bridge";

const HEADER = "open-agent-bridge";

/** Model-visible projection of the typed message source. */
export function buildRelayText(message) {
	const header = JSON.stringify({
		messageId: message.messageId,
		conversationId: message.conversationId,
		fromAgentId: message.fromAgentId,
		...(message.fromAgentName ? { fromAgentName: message.fromAgentName } : {}),
	});
	return `<${HEADER}>${header}</${HEADER}>\n\n${message.content}`;
}

/** Typed source carried on the native message (durable/UI truth). */
export function buildRelaySource(message) {
	return {
		kind: RELAY_KIND,
		form: "relay",
		protocolVersion: 1,
		senderSessionId: message.fromAgentId,
		...(message.fromAgentName ? { senderTitle: message.fromAgentName } : {}),
		messageId: message.messageId,
		conversationId: message.conversationId,
	};
}

/**
 * Choose the native call for one delivery. `steer`/`inject` only make sense on a
 * running agent; anything else falls back to `followup` and says so.
 */
export function chooseMode(agent, requested) {
	const mode = requested === "steer" || requested === "inject" ? requested : "followup";
	if (mode !== "followup" && agent?.status !== "running") {
		return { mode: "followup", downgradedFrom: mode };
	}
	return { mode, downgradedFrom: undefined };
}

/** Durable session events across the shipped Agent versions: the 0.1.1 host
 *  exposes a mutable `session.events` array, the 0.1.7 CLI exposes snapshot
 *  methods over the same log. */
export function sessionEvents(agent) {
	const session = agent?.session;
	if (Array.isArray(session?.events)) return session.events;
	if (typeof session?.snapshotEvents === "function") return session.snapshotEvents();
	if (typeof session?.ownEvents === "function") return session.ownEvents();
	return [];
}

/** Find an already-inserted native copy of one bridge message. */
export function findNativeDelivery(agent, messageId) {
	if (!messageId) return undefined;
	const matches = (message) =>
		message?.source?.kind === RELAY_KIND && message.source.messageId === messageId ? message : undefined;
	for (const pending of [agent?.inbox?.nextTurn, agent?.inbox?.nextStep]) {
		for (const message of pending ?? []) {
			const found = matches(message);
			if (found) return found;
		}
	}
	const events = sessionEvents(agent);
	for (let index = events.length - 1; index >= 0; index--) {
		const inserted = events[index]?.data?.inserted;
		if (!Array.isArray(inserted)) continue;
		for (const message of inserted) {
			const found = matches(message);
			if (found) return found;
		}
	}
	return undefined;
}

function thenable(value) {
	return value && typeof value.then === "function" ? value : undefined;
}

/**
 * Hand a bridge message to a live agent.
 * @param agent  DSH Agent handle (followup/steer/inject + status)
 * @param message bridge message
 * @param deps   { createMessage } returns the native UserMessage; tests inject one
 */
export function deliverToAgent(agent, message, deps) {
	if (typeof deps?.createMessage !== "function") throw new Error("deliverToAgent needs a createMessage dependency");
	const existing = findNativeDelivery(agent, message.messageId);
	if (existing) {
		return { mode: "followup", downgradedFrom: undefined, nativeMessageId: existing.id, alreadyAccepted: true };
	}
	const { mode, downgradedFrom } = chooseMode(agent, message.mode);
	const native = deps.createMessage({ text: buildRelayText(message), source: buildRelaySource(message) });
	// The shipped API is synchronous void; a host/test that returns a thenable is
	// treated as a deferred acceptance and must be awaited before acknowledging.
	const acceptance =
		mode === "steer" ? agent.steer(native) : mode === "inject" ? agent.inject(native) : agent.followup(native);
	const pending = thenable(acceptance);
	// The host may re-identify the stored message; prefer the durable/live copy
	// that actually carries our bridge source.
	const stored = findNativeDelivery(agent, message.messageId);
	return {
		mode,
		downgradedFrom,
		nativeMessageId: stored?.id ?? native?.id,
		...(pending ? { acceptance: pending } : {}),
	};
}

/** Fold `agent/inbox/spliced` events into claimed/discarded id sets. */
export function foldInbox(events) {
	const claimed = new Set();
	const discarded = new Set();
	const pending = { "next-turn": [], "next-step": [] };
	for (const event of events ?? []) {
		if (!event || event.type !== "agent/inbox/spliced") continue;
		const data = event.data ?? {};
		const list = pending[data.target];
		if (!Array.isArray(list)) continue;
		const removed = list.splice(data.start ?? 0, data.removedCount ?? 0, ...(data.inserted ?? []));
		const bucket = data.outcome === "canceled" ? discarded : claimed;
		for (const item of removed) if (item?.id) bucket.add(item.id);
	}
	return { pending, claimed, discarded };
}

/** Receipt state of one message for a live agent, from its inbox + event log. */
export function receiptState(agent, messageId) {
	const live = [
		...(agent?.inbox?.nextTurn ?? []).map((m) => m.id),
		...(agent?.inbox?.nextStep ?? []).map((m) => m.id),
	];
	const events = sessionEvents(agent);
	// Array-style hosts have a seed prefix to skip; snapshot() already starts at 0.
	const seedLength = Array.isArray(agent?.session?.events) ? (agent?.session?.header?.seedLength ?? 0) : 0;
	const state = foldInbox(events.slice(seedLength));
	const ids = [...state.pending["next-turn"], ...state.pending["next-step"]].map((m) => m.id);
	if (live.includes(messageId) || ids.includes(messageId)) return "pending";
	if (state.discarded.has(messageId)) return "discarded";
	if (state.claimed.has(messageId)) return "claimed";
	return "unknown";
}

/**
 * Report `claimed`/`discarded` once the target inbox shows the transition, then
 * `settled` when the agent reaches quiescence. Never throws; the caller's timer
 * and abort handle are its own.
 */
export async function reconcileReceipt({
	agent,
	messageId,
	onState,
	pollMs = 500,
	timeoutMs = 5 * 60_000,
	settleTimeoutMs = 10 * 60_000,
	signal,
}) {
	const aborted = new Promise((resolve) => signal?.addEventListener?.("abort", resolve, { once: true }));
	const sleep = (ms) =>
		Promise.race([
			new Promise((resolve) => {
				const timer = setTimeout(resolve, ms);
				timer.unref?.();
			}),
			aborted,
		]);

	const deadline = Date.now() + timeoutMs;
	let observed = "pending";
	while (Date.now() < deadline && !signal?.aborted) {
		const state = receiptState(agent, messageId);
		if (state === "claimed" || state === "discarded") {
			observed = state;
			await onState?.(state);
			break;
		}
		await sleep(pollMs);
	}
	if (observed !== "claimed") return observed;

	if (signal?.aborted) return observed;
	if (typeof agent?.whenIdle === "function") {
		const idle = agent.whenIdle().then(() => "settled");
		const cap = sleep(settleTimeoutMs).then(() => observed);
		const settled = await Promise.race([idle, cap]);
		if (settled === "settled") {
			await onState?.("settled");
			return "settled";
		}
	}
	return observed;
}
