// Pure rules for open-agent-bridge conversations. No host calls, so it can be tested alone.

import { roleCard, roleFile } from "./card.js";

export const DEFAULT_RULES = {
  windowHours: 6,
  stuckAfterSeconds: 120,
  waitingAfterMinutes: 15,
  notify: { failed: true, stuck: true, unknown: true, waiting: false, drift: true },
  sound: true,
  // $HC_TERMINAL_SOCKET inside a Herdr terminal; with the address it names the OMP recovery record.
  // Machine values (this socket, the launchers) belong in `<appHome>/bridge-alerts.json`, which
  // replaces each top-level key; integrations/herdr/install.ps1 in open-agent-bridge writes them.
  terminalSocket: "\\\\.\\pipe\\herdr-core-default.sock",
  // How the role reconcile starts a new terminal. `system` is the flag for a per-session system
  // prompt; a client without one gets its role card over the bridge once it is bound.
  launchers: {
    omp: { argv: ["omp"], system: "--append-system-prompt", prompt: true },
    claude: { argv: ["oab", "claude"], system: "--append-system-prompt", prompt: true },
    codex: { argv: ["oab", "wrap", "codex"], prompt: true },
  },
};

export const TOPOLOGY_AGENT = "colby-topology";

// Plain SHA-256: mods have no node:crypto, and the OMP recovery records are named by it.
export function sha256(text) {
  const primes = [];
  for (let n = 2; primes.length < 64; n++) if (primes.every((p) => n % p)) primes.push(n);
  const frac = (x) => ((x - Math.floor(x)) * 4294967296) >>> 0;
  const K = primes.map((p) => frac(Math.cbrt(p)));
  const H = primes.slice(0, 8).map((p) => frac(Math.sqrt(p)));
  const bytes = [...encodeURIComponent(text).replace(/%([0-9A-F]{2})/g, (_m, hex) => String.fromCharCode(parseInt(hex, 16)))].map((c) => c.charCodeAt(0));
  const bits = bytes.length * 8;
  bytes.push(0x80);
  while (bytes.length % 64 !== 56) bytes.push(0);
  for (let i = 7; i >= 0; i--) bytes.push(i >= 4 ? 0 : (bits >>> (i * 8)) & 255);
  const rot = (x, n) => (x >>> n) | (x << (32 - n));
  for (let at = 0; at < bytes.length; at += 64) {
    const w = [];
    for (let i = 0; i < 64; i++) {
      if (i < 16) w[i] = ((bytes[at + i * 4] << 24) | (bytes[at + i * 4 + 1] << 16) | (bytes[at + i * 4 + 2] << 8) | bytes[at + i * 4 + 3]) >>> 0;
      else w[i] = (w[i - 16] + (rot(w[i - 15], 7) ^ rot(w[i - 15], 18) ^ (w[i - 15] >>> 3)) + w[i - 7] + (rot(w[i - 2], 17) ^ rot(w[i - 2], 19) ^ (w[i - 2] >>> 10))) >>> 0;
    }
    let [a, b, c, d, e, f, g, h] = H;
    for (let i = 0; i < 64; i++) {
      const t1 = (h + (rot(e, 6) ^ rot(e, 11) ^ rot(e, 25)) + ((e & f) ^ (~e & g)) + K[i] + w[i]) >>> 0;
      const t2 = ((rot(a, 2) ^ rot(a, 13) ^ rot(a, 22)) + ((a & b) ^ (a & c) ^ (b & c))) >>> 0;
      h = g; g = f; f = e; e = (d + t1) >>> 0; d = c; c = b; b = a; a = (t1 + t2) >>> 0;
    }
    [a, b, c, d, e, f, g, h].forEach((v, i) => { H[i] = (H[i] + v) >>> 0; });
  }
  return H.map((v) => v.toString(16).padStart(8, "0")).join("");
}

// Which terminal each session runs in, from the records OMP itself writes for its own terminal.
// After a resume the old terminal's record can linger, so the process started last holds the session.
export function terminalsOfSessions(records) {
  const held = new Map();
  for (const r of records) {
    if (!r.sessionId) continue;
    const prior = held.get(r.sessionId);
    if (!prior || time(r.startedAt) > time(prior.startedAt)) held.set(r.sessionId, r);
  }
  return new Map([...held].map(([session, r]) => [session, r.address]));
}

export function mergeRules(raw) {
  return { ...DEFAULT_RULES, ...raw, notify: { ...DEFAULT_RULES.notify, ...raw?.notify } };
}

// A missing config is the legacy default. A broken custom config must never
// switch polling or role cards to another user's/default Hub.
export function hubEndpoint(config) {
  const profile = config.profile === undefined ? "default" : config.profile;
  if (typeof profile !== "string" || !/^[a-zA-Z0-9_-]{1,32}$/.test(profile) || /^(con|prn|aux|nul|(?:com|lpt)[1-9])$/i.test(profile)) throw new Error("Invalid OAB profile");
  if (config.oabPort !== undefined && config.port !== undefined && config.port !== config.oabPort) throw new Error("Conflicting OAB ports");
  const port = config.oabPort !== undefined ? config.oabPort : config.port !== undefined ? config.port :
    profile.toLowerCase() === "default" ? 4999 : null;
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error("Invalid OAB port");
  return { base: "http://127.0.0.1:" + port, port, profile: profile.toLowerCase() };
}

function segment(id) {
  if (typeof id !== "string" || !id || id === "." || id === ".." || /[\x00-\x1f\x7f]/.test(id)) throw new Error("Invalid message path");
  return encodeURIComponent(id);
}

export function statusPath(conv) {
  return "/channel/messages/" + segment(conv.conversationId) + "/" + segment(conv.lastMessage.messageId) + "/status";
}

export const time = (value) => (typeof value === "number" ? value : Date.parse(value) || 0);

// `status` is GET /channel/messages/:conv/:msg/status, the registry's own classification.
// `delivered_to_bridge` alone never means the session saw the message.
export function classify(conv, status, now, rules) {
  const age = now - time(conv.lastMessage.createdAt);
  if (status.state === "failed") return "failed";
  // The list row carries the expiry bit; the per-message status read is newer.
  // Neither a later insertion/reply nor an uncertain failed ACK is a timeout.
  if (status.state === "unknown" && status.lastAckState === "failed") return "unknown";
  const sameAttempt = status.attemptCount == null || status.attemptCount === (conv.lastMessage.attemptCount ?? 1);
  const expired = sameAttempt && conv.expired === true && !["answered", "native_inserted", "displayed", "displayed_to_client"].includes(status.state);
  if (expired || conv.status === "expired" || status.state === "expired") return "expired";
  if (status.state === "unknown") {
    if (age < rules.stuckAfterSeconds * 1000) return "delivering";
    return status.lastAckState === "delivered_to_bridge" ? "stuck" : "unknown";
  }
  if (status.state === "answered") return "ok";
  // accepted only means the receiver owns a queued item. Neither this nor a
  // successful bridge write proves insertion into a session, display or reply.
  if (["queued", "dispatched", "delivered_to_bridge", "accepted"].includes(status.state)) {
    return age >= rules.stuckAfterSeconds * 1000 ? "stuck" : "delivering";
  }
  if (!["native_inserted", "displayed", "displayed_to_client", "delivered"].includes(status.state)) return "unknown";
  if (!conv.lastMessage.expectsResponse) return "ok";
  return age >= rules.waitingAfterMinutes * 60000 ? "late" : "waiting";
}

const RULE_OF = { failed: "failed", stuck: "stuck", unknown: "unknown", late: "waiting" };

export const notifies = (state, rules) => Boolean(RULE_OF[state] && rules.notify[RULE_OF[state]]);
export const isProblem = (state, rules) => state === "failed" || state === "stuck" || state === "unknown" || (state === "late" && rules.notify.waiting);

export function nodeOf(agent) {
  const name = agent.session?.name?.trim();
  const short = agent.agentId.slice(-8);
  const cut = name ? name.lastIndexOf(":") : -1;
  const auto = cut > 0 && /\s/.test(name[cut + 1] ?? ""); // "HERDR: Fix it" is a title, not task:role
  return {
    id: agent.agentId,
    name: name ?? null,
    title: name ? (cut > 0 && !auto ? name.slice(cut + 1) : name) : `${agent.projectName ?? "session"} ${short}`,
    sub: name ? (cut > 0 && !auto ? name.slice(0, cut) : agent.projectName ?? short) : [short, agent.projectName].filter(Boolean).join(" · "), // the id first: titles of unnamed sessions truncate alike
    client: agent.session?.client ?? "",
    session: agent.session?.id ?? null,
    offline: !agent.healthy,
  };
}

export function parseTopology(text) {
  if (text === null || text === undefined) return { roles: [], routes: [] };
  try {
    const raw = JSON.parse(text);
    return {
      roles: (Array.isArray(raw.roles) ? raw.roles : []).filter((r) => r && typeof r.name === "string" && r.name),
      routes: (Array.isArray(raw.routes) ? raw.routes : []).filter((r) => Array.isArray(r) && r.length === 2),
    };
  } catch { return { roles: [], routes: [], invalid: true }; }
}

export const routeKey = (a, b) => [a, b].sort().join("\n");

// What a session is told about its place. An unset permission is left out, so the
// standing rules in AGENTS.md still apply to it.
export { roleCard, roleFile };

// A role's file name depends on its name alone: it is already written into cards and system prompts, so it
// must not move when other roles come and go. The hash keeps names that clean to the same text apart (and
// "A" from "a" on a case-insensitive disk); the readable part is only for the person browsing the folder.
export function roleSlug(name) {
  const readable = name.toLowerCase().replace(/[^a-z0-9_-]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 24);
  return `${readable ? `${readable}-` : ""}${sha256(name).slice(0, 16)}`;
}

export const rolesDir = (home) => `${home.replace(/\\/g, "/")}/topology/roles`;

// role name -> absolute path of its role file, with "/" separators.
export const rolePaths = (topology, home) => new Map(topology.roles.map((r) => [r.name, `${rolesDir(home)}/${roleSlug(r.name)}.md`]));

// What to write and delete so the folder holds exactly one up-to-date file per role.
// `existing` is path -> text of the .md files now in the folder; a file is only touched when it differs.
export function planRoleFiles(topology, home, existing) {
  const paths = rolePaths(topology, home);
  const want = new Map(topology.roles.map((r) => [paths.get(r.name), roleFile(r, topology)]));
  return {
    write: [...want].filter(([path, text]) => existing.get(path) !== text).map(([path, text]) => ({ path, text, expected: existing.get(path) ?? null })),
    remove: [...existing.keys()].filter((path) => path.endsWith(".md") && !want.has(path)),
  };
}

// A role whose session is gone follows its terminal to the session that terminal now runs, but only on the
// terminal's exact record (`terminalOf`: session -> terminal address), never by name, folder or pid.
// Returns the edits to apply; the patch asks for the role card to be sent again.
export function followSessions(topology, agents, terminalOf, now) {
  const healthy = new Set(agents.filter((a) => a.healthy && a.session?.id).map((a) => a.session.id));
  const taken = new Set(topology.roles.map((r) => r.session).filter(Boolean));
  const follows = [];
  for (const role of topology.roles) {
    if (!role.terminal || !role.session) continue;
    const there = [...terminalOf].filter(([, terminal]) => terminal === role.terminal).map(([session]) => session);
    if (there.length !== 1) continue; // two records on one terminal is not an exact answer
    const [session] = there;
    if (session === role.session || !healthy.has(session) || taken.has(session)) continue;
    taken.add(session);
    follows.push({ name: role.name, from: role.session, patch: { session, since: now, sendCard: now } });
  }
  return follows;
}

function hash(text) {
  let h = 5381;
  for (let i = 0; i < text.length; i++) h = (h * 33 + text.charCodeAt(i)) >>> 0;
  return h.toString(36);
}

// Only when someone asked (`sendCard`): saving a change never interrupts a session by itself.
export function pendingCards(topology, agents, files = new Map()) {
  const bySession = new Map(agents.filter((a) => a.session?.id && a.healthy).map((a) => [a.session.id, a]));
  return topology.roles.flatMap((role) => {
    const agent = role.session ? bySession.get(role.session) : null;
    if (!agent || !role.sendCard) return [];
    const text = roleCard(role, topology, files.get(role.name));
    return [{ role: role.name, session: role.session, token: role.sendCard, to: agent.agentId, text, id: hash(`${role.session}\n${role.sendCard}\n${text}`) }];
  });
}

// The first message makes the new session claim its role with a one-off token, so the
// role is tied to exactly that session and never matched by folder or name.
export function spawnArgs(role, launcher, card, space, profile = "default") {
  const { nonce, folder, task } = role.spawn;
  const slug = role.name.toLowerCase().replace(/[^a-z0-9_-]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 26);
  const first = `先调用 open-agent-bridge 的 manage_session，参数 action="update"，name="${role.name}"，remarks="bind:${nonce}"。然后开始工作。\n\n${task || "等待上游分配任务。"}`;
  const argv = [...launcher.argv];
  const codex = argv.length === 3 && /(?:^|[\\/])oab(?:\.exe)?$/i.test(argv[0]) &&
    ((argv[1] === "wrap" && argv[2] === "codex") || (argv[1] === "codex" && argv[2] === "start"));
  if (codex) {
    // hc sets --cwd. For relative or omitted folders the wrapper resolves its
    // absolute working directory, not a second copy of a relative folder.
    argv.splice(1, 2, "wrap", "codex");
    if (folder && /^(?:[a-z]:[\\/]|\/|\\\\)/i.test(folder)) argv.push("--project", folder);
    if (role.name.startsWith("-")) argv.push("--name=" + role.name);
    else argv.push("--name", role.name);
    if (profile.startsWith("-")) argv.push("--profile=" + profile);
    else argv.push("--profile", profile);
    // Pass the claim prompt to the underlying Codex
    // client, not to clap's wrapper. The role card arrives only after binding.
    if (launcher.prompt !== false) argv.push("--", first);
  } else {
    if (launcher.system) argv.push(`${launcher.system}=${card}`);
    if (launcher.prompt) argv.push(first);
  }
  return ["run", "--bg", "--json", "--no-parent", "--name", `${slug || "role"}-${nonce.slice(0, 4)}`, ...(folder ? ["--cwd", folder] : []), ...(space ? ["--label", `herdr.space=${space}`] : []), "--", ...argv];
}

export function claimOf(role, agents, topology = { roles: [] }) {
  if (role.session || !role.spawn?.nonce) return undefined;
  const token = `bind:${role.spawn.nonce}`;
  const candidates = new Map();
  for (const agent of agents) {
    const session = agent.session;
    if (!agent.healthy || !session?.id || typeof session.remarks !== "string" || !session.remarks.split(/\s+/).includes(token)) continue;
    if (topology.roles.some(r => r.name !== role.name && r.session === session.id)) continue;
    if (!candidates.has(session.id)) candidates.set(session.id, agent);
  }
  return candidates.size === 1 ? candidates.values().next().value : undefined;
}

// Which Space each terminal is in, from Herdr's own panes.
export function spaceOfTerminals(spaces, panes) {
  const tabs = new Map(spaces.flatMap((s) => s.tabs.map((t) => [t.id, s.id])));
  return new Map(panes.filter((p) => p.terminal && tabs.has(p.tab)).map((p) => [p.terminal, tabs.get(p.tab)]));
}

// Detection only: nothing here stops a session, it only says when one left its place.
// gone: the bound session id no longer exists (ended, or /clear and fork gave a new id).
export function applyTopology(snapshot, topology, agents, rules, terminals = [], spaceOf = new Map(), terminalOf = new Map()) {
  const held = new Set(topology.roles.map((r) => r.terminal).filter(Boolean));
  const cwdOf = new Map(terminals.map((t) => [t.address, t.cwd]));
  const bySession = new Map(agents.filter((a) => a.session?.id).map((a) => [a.session.id, a]));
  const nodes = new Map(snapshot.nodes.map((n) => [n.id, n]));
  const roleOfNode = new Map(), nodeOfRole = new Map();
  const roles = topology.roles.map((role) => {
    const agent = role.session ? bySession.get(role.session) : null;
    const drift = !role.session ? "unbound" : !agent ? "gone" : !agent.healthy ? "offline" : role.expectName && agent.session.name !== role.expectName ? "renamed" : null;
    const id = agent?.agentId ?? `role:${role.name}`;
    if (!nodes.has(id)) nodes.set(id, agent ? nodeOf(agent) : { id, title: role.name.split(":").pop(), sub: role.name, name: role.name, client: "", session: role.session ?? null, offline: true });
    const node = nodes.get(id);
    if (role.label) { node.title = role.label; node.sub = role.name; }
    node.role = role.name;
    node.drift = drift;
    node.duty = role.duty ?? null;
    node.canTerminal = role.canTerminal;
    node.canSubagent = role.canSubagent;
    node.prompt = role.prompt;
    node.sending = Boolean(role.sendCard);
    node.terminal = role.terminal ?? terminalOf.get(role.session) ?? null;
    node.space = spaceOf.get(node.terminal) ?? role.space ?? null; // where the terminal really is wins
    node.cwd = cwdOf.get(node.terminal) ?? null;
    node.carded = role.cardSent ? true : false;
    node.starting = role.spawn ? (role.spawn.error ? "failed" : role.spawn.startedAt ? "starting" : "queued") : null;
    node.spawnError = role.spawn?.error ?? null;
    // hc records each terminal's parent exactly. A child that holds a role was declared.
    const stray = role.canTerminal === false && role.terminal ? terminals.filter((t) => t.parent === role.terminal && !held.has(t.address)).map((t) => t.address) : [];
    node.stray = stray;
    roleOfNode.set(id, role);
    nodeOfRole.set(role.name, id);
    return { name: role.name, drift, node: id, stray };
  });
  const allowed = new Map(topology.routes.map((route) => [routeKey(route[0], route[1]), route]));
  const seen = new Set();
  const edges = snapshot.edges.map((edge) => {
    const a = roleOfNode.get(edge.from), b = roleOfNode.get(edge.to);
    if (a && b) seen.add(routeKey(a.name, b.name));
    if (!a && !b) return edge;
    const route = a && b ? allowed.get(routeKey(a.name, b.name)) : null;
    if (route) return { ...edge, off: false, up: nodeOfRole.get(route[0]), down: nodeOfRole.get(route[1]) };
    const opensWorkers = (r) => r?.workers || r?.canTerminal === true;
    if (opensWorkers(a) && !b || opensWorkers(b) && !a) return { ...edge, off: false }; // a worker opened for this round
    return { ...edge, off: edge.at >= Math.max(a?.since ?? 0, b?.since ?? 0) };
  });
  for (const [a, b] of topology.routes) {
    if (seen.has(routeKey(a, b)) || !nodeOfRole.has(a) || !nodeOfRole.has(b) || a === b) continue;
    edges.push({ id: `plan:${routeKey(a, b)}`, message: null, from: nodeOfRole.get(a), to: nodeOfRole.get(b), up: nodeOfRole.get(a), down: nodeOfRole.get(b), state: "planned", planned: true, at: 0, attempts: 0, resendable: false, reason: null, ack: null, roles: [a, b] });
  }
  // A live session with no role and no recent message still gets a card, so it can be given a role.
  // By session id, because one session can register more than one agent.
  const listed = new Set([...nodes.values()].map((n) => n.session).filter(Boolean));
  for (const agent of agents) {
    if (!agent.healthy || !agent.session?.id || listed.has(agent.session.id)) continue;
    listed.add(agent.session.id);
    nodes.set(agent.agentId, nodeOf(agent));
  }
  const remarkOf = new Map(terminals.filter((t) => t.remark).map((t) => [t.address, t.remark]));
  const named = new Set(topology.roles.map((r) => r.name));
  for (const node of nodes.values()) {
    const terminal = !node.role && terminalOf.get(node.session);
    if (terminal && spaceOf.has(terminal)) {
      node.terminal = terminal;
      node.space = spaceOf.get(terminal);
      node.cwd = cwdOf.get(terminal) ?? null;
    }
    const remark = remarkOf.get(node.terminal);
    if (!remark) continue;
    node.title = remark; // the name the person gave this terminal beats any other
    if (!node.role && !named.has(remark)) { node.name = remark; named.add(remark); } // role names must stay unique
  }
  const left = roles.filter((r) => (r.drift && r.drift !== "unbound") || r.stray.length);
  const off = edges.filter((e) => e.off);
  return {
    ...snapshot, nodes: [...nodes.values()], edges, roles, invalid: Boolean(topology.invalid),
    idle: agents.filter((a) => a.healthy && !nodes.has(a.agentId) && !listed.has(a.session?.id)).length,
    problems: snapshot.problems + (rules.notify.drift ? left.length + off.length : 0),
  };
}

export const bridgeProblemCount = (snapshot, relay) => (snapshot?.problems ?? 0)
  + Number(snapshot?.down === true) + Number(relay === "off" || relay === "down");

// Metadata only: this is written to shared state on disk, so message text stays out.
export function buildSnapshot(agents, items, now, rules) {
  const known = new Map(agents.map((a) => [a.agentId, nodeOf(a)]));
  const nodes = new Map();
  const use = (id, label) => {
    if (!nodes.has(id)) nodes.set(id, known.get(id) ?? { id, name: null, title: label || id.slice(-8), sub: `…${id.slice(-8)}`, client: "", session: null, offline: true });
  };
  const edges = [];
  for (const { conv, status } of items) {
    const m = conv.lastMessage;
    if (!m.toAgentId || m.toAgentId === m.fromAgentId || m.fromAgentId === TOPOLOGY_AGENT) continue;
    use(m.fromAgentId, m.fromAgentName);
    use(m.toAgentId);
    edges.push({
      id: conv.conversationId, message: m.messageId, from: m.fromAgentId, to: m.toAgentId,
      state: classify(conv, status, now, rules), at: time(m.createdAt), attempts: status.attemptCount ?? 0,
      resendable: Boolean(status.resendable), reason: status.resendBlockReason ?? null, ack: status.lastAckState ?? null,
    });
  }
  edges.sort((a, b) => b.at - a.at);
  return {
    down: false, windowHours: rules.windowHours, nodes: [...nodes.values()], edges,
    idle: agents.filter((a) => a.healthy && !nodes.has(a.agentId)).length,
    problems: edges.filter((e) => isProblem(e.state, rules)).length,
  };
}
