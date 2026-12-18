// Polls the registry from the Colby sidebar footer and publishes its snapshot.

import { appHome, hc, notify, panes, playSound, readTextFile, setShared, spaces, terminals as herdrTerminals, writeTextFile } from "herdr";
import * as fs from "fs/promises";
import { syncVersions } from "./versions.js";
import { bindRole } from "./binding.js";
import { TOPOLOGY_AGENT, hubEndpoint, statusPath, applyTopology, buildSnapshot, claimOf, followSessions, mergeRules, notifies, parseTopology, pendingCards, planRoleFiles, roleCard, rolePaths, rolesDir, sha256, spaceOfTerminals, spawnArgs, terminalsOfSessions, time } from "./classify.js";

const MAX_CONVERSATIONS = 80;
const STATUS_BATCH = 4;

// Module scope on purpose: it outlives a layout switch but not an app restart, so
// switching pages never repeats a toast and problems older than this run never raise one.
const seen = new Set();
let armed = false;
let published = "";

async function get({ base, profile }, path) {
  const response = await fetch(base + path, { headers: { "X-OAB-Profile": profile } });
  if (!response.ok) throw new Error(`${path}: ${response.status}`);
  return response.json();
}

async function rules() {
  const text = await readTextFile(`${appHome()}/bridge-alerts.json`);
  if (text == null) return mergeRules({});
  const raw = JSON.parse(text.replace(/^\uFEFF/, ""));
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) throw new Error("Invalid bridge-alerts.json");
  return mergeRules(raw);
}

function publish(snapshot) {
  const text = JSON.stringify(snapshot);
  if (text === published) return; // setShared re-renders every mod
  published = text;
  setShared("colby.bridge", snapshot);
}

const DRIFT = { gone: "原会话已不存在", offline: "会话已离线", renamed: "会话改了名字" };

function alertsFor(snapshot, config) {
  const names = new Map(snapshot.nodes.map((n) => [n.id, n.title]));
  const pair = (e) => `${names.get(e.from)} → ${names.get(e.to)}`;
  const raised = snapshot.edges.filter((e) => notifies(e.state, config))
    .map((e) => ({ key: `${e.message}:${e.state}`, body: `${pair(e)} · ${e.state}`, error: e.state === "failed" }));
  if (config.notify.drift) {
    for (const r of snapshot.roles) if (DRIFT[r.drift]) raised.push({ key: `drift:${r.name}:${r.drift}`, body: `角色 ${r.name}：${DRIFT[r.drift]}`, error: true });
    for (const r of snapshot.roles) for (const child of r.stray) raised.push({ key: `stray:${r.name}:${child}`, body: `角色 ${r.name} 开了未声明的子终端 ${child}`, error: true });
    for (const e of snapshot.edges) if (e.off) raised.push({ key: `off:${e.id}`, body: `${pair(e)} · 不在拓扑内`, error: false });
  }
  return raised;
}

function alert(raised, config) {
  const fresh = armed ? raised.filter((item) => !seen.has(item.key)) : [];
  seen.clear();
  for (const item of raised) seen.add(item.key);
  armed = true;
  if (!fresh.length) return;
  notify({
    title: fresh.length === 1 ? "协作拓扑需要处理" : `协作拓扑有 ${fresh.length} 项需要处理`,
    body: fresh.map((item) => item.body).join("\n"),
    level: fresh.some((item) => item.error) ? "error" : "warning",
  });
  if (config.sound) playSound("blocked");
}

const topologyFile = () => `${appHome()}/bridge-topology.json`;

async function recordVersion(text) {
  const path = `${appHome()}/bridge-topology.history.json`;
  const before = await readTextFile(path);
  const next = syncVersions(before ?? "", text, Date.now());
  if (next !== null) await writeTextFile(path, next, before);
}

// Recompute against the current topology; a CAS conflict is reread on the next poll.
async function editRole(name, change) {
  const before = await readTextFile(topologyFile());
  const raw = JSON.parse(before);
  const current = raw.roles.find(r => r.name === name);
  if (!current) return;
  const next = change(current, raw);
  if (next === current) return;
  raw.roles = raw.roles.map(r => r === current ? next : r);
  await writeTextFile(topologyFile(), `${JSON.stringify(raw, null, 2)}\n`, before);
}

async function terminalList() {
  try {
    const parsed = JSON.parse((await hc(["ls", "--json"])).stdout);
    const remarks = new Map(herdrTerminals().map((t) => [t.address, t.labels?.["colby.pane-name"]]));
    return (parsed.terminals ?? parsed).map((t) => ({ ...t, remark: remarks.get(t.address) }));
  } catch { return []; }
}

// A terminal with no record, or an unreadable one, simply stays unplaced.
async function recordedSessions(terminals, config) {
  const records = [];
  for (const t of terminals.filter((x) => x.state === "live" && /^omp(\.exe)?$/i.test(String(x.agent)))) {
    try {
      const text = await readTextFile(`${appHome()}/recovery/sessions/${sha256(`${config.terminalSocket}\n${t.address}`)}.json`);
      if (text === null) continue;
      const record = JSON.parse(text);
      records.push({ address: t.address, sessionId: record.sessionId, startedAt: record.processStartedAt });
    } catch { /* being rewritten; the next poll reads it */ }
  }
  return terminalsOfSessions(records);
}

async function start(role, topology, config) {
  const nonce = role.spawn.nonce ?? Math.random().toString(36).slice(2, 12);
  await editRole(role.name, (r) => ({ ...r, spawn: { ...r.spawn, nonce, startedAt: Date.now() } })); // claim first, so two polls can't start it twice
  const launcher = config.launchers[role.spawn.client];
  try {
    if (!launcher) throw new Error(`没有 ${role.spawn.client} 的启动方式`);
    const space = role.spawn.space ?? spaces().find((s) => s.active)?.id ?? null;
    const claimed = { ...role, spawn: { ...role.spawn, nonce } };
    const result = await hc(spawnArgs(claimed, launcher, roleCard(role, topology, rolePaths(topology, appHome()).get(role.name)), space, config.endpoint.profile));
    if (result.code !== 0) throw new Error(result.stderr || result.stdout || `hc 退出码 ${result.code}`);
    const address = JSON.parse(result.stdout).address;
    await editRole(role.name, (r) => ({ ...r, terminal: address }));
  } catch (error) {
    await editRole(role.name, (r) => ({ ...r, spawn: { ...r.spawn, error: String(error.message ?? error).slice(0, 300) } }));
  }
}

// Keeps one role file per role, which a session rereads after its context was compressed. The clients get no
// hook for this, so the watcher does it. Only this folder is ever listed or deleted from.
async function syncRoleFiles(topology) {
  const home = appHome(), dir = rolesDir(home);
  const existing = new Map();
  for (const name of (await fs.readdir(dir).catch(() => [])).filter((n) => n.endsWith(".md"))) existing.set(`${dir}/${name}`, await readTextFile(`${dir}/${name}`));
  const { write, remove } = planRoleFiles(topology, home, existing);
  for (const file of write) await writeTextFile(file.path, file.text, file.expected).catch(() => {}); // a conflict settles on the next poll
  for (const path of remove) await fs.unlink(path).catch(() => {});
  if (!topology.roles.length) for (const folder of [dir, dir.replace(/\/roles$/, "")]) await fs.rmdir(folder).catch(() => {}); // no roles, no trace
}

async function sendCard({ base, profile }, card) {
  const response = await fetch(`${base}/channel/messages`, {
    method: "POST", headers: { "content-type": "application/json", "X-OAB-Profile": profile },
    body: JSON.stringify({ messageId: `role-card-${card.role}-${card.id}`, fromAgentId: TOPOLOGY_AGENT, fromAgentName: "协作拓扑", toAgentId: card.to, kind: "chat", content: card.text, createdAt: Date.now(), requiresAck: true, expectsResponse: false }),
  });
  if (!response.ok) throw new Error(String(response.status));
}

// Applies the file: starts queued terminals, ties new sessions to their roles, tells sessions about changes.
async function reconcile(topology, agents, config, sessionTerminals) {
  for (const role of topology.roles.filter((r) => r.spawn && !r.spawn.startedAt && !r.spawn.error && !r.session).slice(0, 3)) await start(role, topology, config);
  for (const role of topology.roles) {
    await editRole(role.name, (r, current) => {
      const agent = claimOf(r, agents, current);
      if (!agent) return r;
      const next = bindRole(current, r.name, agent.session.id, Date.now(), sessionTerminals.get(agent.session.id) ?? r.terminal ?? null).roles.find(x => x.name === r.name);
      if (config.launchers[r.spawn?.client]?.system) delete next.sendCard; // supplied at startup
      return next;
    });
  }
  for (const role of topology.roles) {
    await editRole(role.name, (r, current) => {
      const follow = followSessions(current, agents, sessionTerminals, Date.now()).find(x => x.name === r.name);
      return follow ? bindRole(current, r.name, follow.patch.session, follow.patch.since, r.terminal).roles.find(x => x.name === r.name) : r;
    });
  }
  const current = parseTopology(await readTextFile(topologyFile()));
  for (const card of pendingCards(current, agents, rolePaths(current, appHome()))) {
    try {
      await sendCard(config.endpoint, card);
      await editRole(card.role, (r) => {
        if (r.session !== card.session || r.sendCard !== card.token) return r;
        const { sendCard: _sent, ...rest } = r;
        return { ...rest, cardSent: card.id };
      });
    } catch { /* the next poll rereads pending requests */ }
  }
}

export async function poll() {
  let config;
  try {
    config = await rules();
    config.endpoint = hubEndpoint(config);
    const { port, profile } = config.endpoint;
    if (profile !== "default") {
      const health = await get(config.endpoint, "/health");
      if (health.product !== "open-agent-bridge" || health.protocolMajor !== 2 || health.status !== "ok" || health.hub?.protocol !== 4 ||
          health.hub.profile !== profile || health.hub.port !== port) throw new Error("Wrong OAB profile or port");
    }
    const now = Date.now();
    const agentsRaw = await get(config.endpoint, "/agents?entryType=client");
    const conversations = await get(config.endpoint, "/channel/conversations");
    const recent = conversations
      .filter((c) => c.lastMessage && now - time(c.lastMessage.createdAt) < config.windowHours * 3600000)
      .sort((a, b) => time(b.lastMessage.createdAt) - time(a.lastMessage.createdAt))
      .slice(0, MAX_CONVERSATIONS);
    const items = [];
    // Herdr fetch already caps each HTTP request. Drain each small batch before
    // the next (or a failed poll), without changing snapshot order or completeness.
    for (let i = 0; i < recent.length; i += STATUS_BATCH) {
      const batch = await Promise.allSettled(recent.slice(i, i + STATUS_BATCH).map(async conv =>
        ({ conv, status: await get(config.endpoint, statusPath(conv)) })));
      for (const item of batch) {
        if (item.status === "rejected") throw item.reason;
        items.push(item.value);
      }
    }
    const agents = agentsRaw.agents ?? agentsRaw;
    const topologyText = await readTextFile(topologyFile());
    const topology = parseTopology(topologyText);
    if (topologyText !== null) await recordVersion(topologyText).catch(() => {}); // so an agent's edit can be undone too
    const terminals = await terminalList();
    const sessionTerminals = await recordedSessions(terminals, config);
    const snapshot = applyTopology(buildSnapshot(agents, items, now, config), topology, agents, config, terminals, spaceOfTerminals(spaces(), panes()), sessionTerminals);
    const alerts = alertsFor(snapshot, config);
    publish({ ...snapshot, port, profile, alerts: alerts.map(item => item.body) });
    alert(alerts, config);
    if (!topology.invalid) { // a half-written file must not delete every role file
      await syncRoleFiles(topology).catch(() => {}); // before reconcile, so a terminal it starts finds its file
      await reconcile(topology, agents, config, sessionTerminals).catch(() => {}); // a write conflict settles on the next poll
    }
  } catch {
    publish({ down: true, port: config?.endpoint?.port, windowHours: config?.windowHours, nodes: [], edges: [], roles: [], idle: 0, problems: 0 });
  }
}
