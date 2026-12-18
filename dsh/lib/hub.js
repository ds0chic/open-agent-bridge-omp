// Rust Hub transport only. A welcome authorizes exactly the live sessions
// advertised by this socket. History, an agent name or a previous connection
// never grants access to the V4 write path.
import { Agent, request } from "node:http";
import { WebSocket as DirectSocket } from "ws";

function local(url) {
	return url.protocol === "http:" && ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname)
		&& !url.username && !url.password;
}

export function profileOf(config) {
	const name = config.profile;
	if (typeof name !== "string" || !/^[a-zA-Z0-9_-]{1,32}$/.test(name) || /^(con|aux|prn|nul|com[1-9]|lpt[1-9])$/i.test(name)) {
		throw new Error("Invalid OAB profile");
	}
	return name.toLowerCase();
}

export class Hub {
	// Do not depend on the user's environment proxy or replace a host-global
	// dispatcher. Both HTTP and the WS handshake reuse this local-only pool.
	#agent = new Agent({ keepAlive: true, proxyEnv: {} });
	#instance;
	#lease;
	#offered = new Map();
	#awaiting;
	#catalogDirty = false;

	get v4() { return Boolean(this.#instance); }

	reset() {
		this.detach();
		this.#instance = undefined;
	}

	detach() {
		this.#lease = undefined;
		this.#offered.clear();
		this.#awaiting = undefined;
		this.#catalogDirty = false;
	}

	close() {
		this.reset();
		this.#agent.destroy();
	}

	verify(info, config, base) {
		const profile = profileOf(config);
		if (!info) {
			if (this.v4 || profile !== "default") throw new Error("Expected a V4 Hub with a matching profile");
			return;
		}
		const url = new URL(base);
		if (info.protocol !== 4 || !local(url) || info.profile !== profile || info.port !== Number(url.port || 80)
			|| typeof info.instanceId !== "string" || !info.instanceId) throw new Error("Wrong Hub profile or instance");
		if (info.instanceId !== this.#instance) this.detach();
		this.#instance = info.instanceId;
	}

	async fetch(url, config, init) {
		const target = new URL(url);
		if (config.backend !== "v2" || !local(target)) {
			if (this.v4) throw new Error("V4 credentials require a local Hub");
			return fetch(target.href, init);
		}
		const headers = { ...init.headers, "X-OAB-Profile": profileOf(config) };
		const response = await new Promise((resolve, reject) => {
			const req = request(target, { method: init.method, signal: init.signal, headers, agent: this.#agent }, resolve);
			req.on("error", reject);
			req.end(init.body);
		});
		const chunks = [];
		for await (const chunk of response) chunks.push(chunk);
		const body = Buffer.concat(chunks).toString("utf8");
		const status = response.statusCode;
		return { ok: status >= 200 && status < 300, status, text: () => body, json: () => JSON.parse(body) };
	}

	connect(url, config) {
		this.detach();
		if (!this.v4) return new WebSocket(url);
		const profile = profileOf(config);
		url.searchParams.set("profile", profile);
		url.searchParams.set("identity", config.identity);
		return new DirectSocket(url, { agent: this.#agent, headers: { "X-OAB-Profile": profile } });
	}

	snapshot(frame, config) {
		if (frame.profile !== profileOf(config) || typeof frame.instanceId !== "string" || !frame.instanceId
			|| (this.v4 && frame.instanceId !== this.#instance)) throw new Error("Hub changed during handshake");
		this.#instance = frame.instanceId;
	}

	offer(ws, sessions, agents) {
		// V4 welcomes have no request ID. Keep exactly one immutable offer
		// until it is acknowledged; after that, rebuild from the current catalog.
		if (this.v4 && this.#awaiting === ws) {
			this.#catalogDirty = true;
			return false;
		}
		this.#awaiting = ws;
		this.#offered = new Map(sessions.map((id) => [id, agents.get(id)]));
		return true;
	}

	welcome(ws, frame, config, agents) {
		if (config.backend !== "v2") return;
		if (!this.v4 && frame.sessionToken === undefined) return; // V2
		if (!this.v4 || this.#awaiting !== ws || frame.identity !== config.identity || frame.instanceId !== this.#instance
			|| !Array.isArray(frame.sessions) || frame.sessions.some((id) => !this.#offered.has(id))
			|| typeof frame.sessionToken !== "string" || !/^[!-~]+$/.test(frame.sessionToken)) {
			throw new Error("Invalid Hub session ownership");
		}
		const live = new Map();
		for (const id of frame.sessions) {
			const offered = this.#offered.get(id);
			if (offered && offered === agents.get(id)) live.set(id, offered);
		}
		this.#lease = { ws, token: frame.sessionToken, live };
		this.#awaiting = undefined;
		const dirty = this.#catalogDirty;
		this.#catalogDirty = false;
		return dirty;
	}

	owns(ws, id, agents) {
		const agent = agents.get(id);
		return Boolean(agent && ws?.readyState === 1 && this.#lease?.ws === ws
			&& this.#lease.live.get(id) === agent && this.#offered.get(id) === agent);
	}

	headers(ws, id, agents) {
		if (!this.v4 || id === undefined) return {};
		if (!this.owns(ws, id, agents)) {
			throw Object.assign(new Error("DSH session is not registered on this connection"), { status: 409 });
		}
		const headers = { "X-OAB-Session-Token": this.#lease.token };
		if (/^[!-~]+$/.test(id)) {
			headers["X-OAB-Agent-Id"] = id;
		} else {
			// RFC 3986 UTF-8, matching the Hub header codec. Send one ID form.
			headers["X-OAB-Agent-Id-Encoded"] = encodeURIComponent(id).replace(/[!'()*]/g,
				(c) => "%" + c.charCodeAt(0).toString(16).toUpperCase());
		}
		return headers;
	}
}
