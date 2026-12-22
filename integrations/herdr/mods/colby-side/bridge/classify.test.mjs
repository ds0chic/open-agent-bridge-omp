import test from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { DEFAULT_RULES as R, TOPOLOGY_AGENT, applyTopology, buildSnapshot, claimOf, classify, followSessions, isProblem, mergeRules, nodeOf, notifies, parseTopology, pendingCards, planRoleFiles, roleCard, roleFile, rolePaths, rolesDir, roleSlug, sha256, spaceOfTerminals, spawnArgs, terminalsOfSessions } from "./classify.js";

const NOW = 1_000_000_000;
const conv = (ageSeconds, extra = {}, message = {}) => ({ conversationId: "c", status: "active", ...extra, lastMessage: { createdAt: NOW - ageSeconds * 1000, messageId: "m", fromAgentId: "a", toAgentId: "b", ...message } });

test("a fresh unknown is still in flight; only an old one is a problem", () => {
  const status = { state: "unknown", lastAckState: "delivered_to_bridge" };
  assert.equal(classify(conv(30), status, NOW, R), "delivering");
  assert.equal(classify(conv(300), status, NOW, R), "stuck");
  assert.equal(classify(conv(300), { state: "unknown" }, NOW, R), "unknown");
  assert.equal(classify(conv(1), { state: "unknown", lastAckState: "failed" }, NOW, R), "unknown");
});

test("failed outranks an expired conversation", () => {
  assert.equal(classify(conv(10, { status: "expired" }), { state: "failed" }, NOW, R), "failed");
  assert.equal(classify(conv(10, { status: "expired" }), { state: "delivered" }, NOW, R), "expired");
});

test("registry expiry bit applies to pending states, not fresh terminal evidence", () => {
  const row = conv(300, { expired: true, status: "queued" });
  for (const state of ["queued", "dispatched", "accepted", "unknown"]) {
    assert.equal(classify(row, { state }, NOW, R), "expired", state);
  }
  assert.equal(classify(conv(5, { expired: true }, { attemptCount: 1 }),
    { state: "queued", attemptCount: 2 }, NOW, R), "delivering", "later retry refreshed the deadline");
  assert.equal(classify(row, { state: "failed" }, NOW, R), "failed");
  assert.equal(classify(row, { state: "unknown", lastAckState: "failed" }, NOW, R), "unknown");
  for (const state of ["native_inserted", "displayed", "answered"]) {
    assert.equal(classify(row, { state }, NOW, R), "ok", state);
  }
  assert.equal(classify(conv(300, { expired: false }), { state: "queued" }, NOW, R), "stuck");
});

test("a reply is only awaited when the sender asked for one", () => {
  assert.equal(classify(conv(60), { state: "delivered" }, NOW, R), "ok");
  assert.equal(classify(conv(60, {}, { expectsResponse: true }), { state: "delivered" }, NOW, R), "waiting");
  assert.equal(classify(conv(3600, {}, { expectsResponse: true }), { state: "delivered" }, NOW, R), "late");
});

test("waiting stays quiet unless the rules file opts in", () => {
  assert.equal(notifies("late", R), false);
  assert.equal(isProblem("late", R), false);
  const loud = mergeRules({ notify: { waiting: true } });
  assert.equal(notifies("late", loud), true);
  assert.equal(isProblem("late", loud), true);
  assert.equal(loud.notify.failed, true);
  assert.equal(notifies("waiting", loud), false);
});

const live = (id, name, healthy = true) => ({ agentId: `agent-${id}`, healthy, projectName: "p", session: { client: "omp", id, name } });
const empty = { down: false, windowHours: 6, nodes: [], edges: [], idle: 0, problems: 0 };
const message = (from, to, at = NOW) => ({ id: `${from}-${to}`, message: "m", from: `agent-${from}`, to: `agent-${to}`, state: "ok", at });

test("a role left its place when its session ended, went offline or was renamed", () => {
  const agents = [live("a", "t:a"), live("b", "t:b", false), live("c", "something else")];
  const topology = { roles: [{ name: "t:a", session: "a" }, { name: "t:b", session: "b" }, { name: "t:c", session: "c", expectName: "t:c" }, { name: "t:d", session: "gone-id" }, { name: "t:e" }], routes: [] };
  const snap = applyTopology(empty, topology, agents, R);
  assert.deepEqual(snap.roles.map((r) => r.drift), [null, "offline", "renamed", "gone", "unbound"]);
  assert.equal(snap.problems, 3, "an unfilled role is not a problem");
  assert.equal(snap.nodes.find((n) => n.role === "t:d").offline, true);
});

test("every live session gets one card, even with no role and no messages", () => {
  const pair = { ...live("c", "pair"), agentId: "agent-c2" };
  const agents = [live("a", "held"), live("b", "free"), live("c", "pair"), pair, live("d", "off", false), { agentId: "no-session", healthy: true }];
  const snap = applyTopology(empty, { roles: [{ name: "held", session: "a" }], routes: [] }, agents, R);
  assert.deepEqual(snap.nodes.map((n) => n.session).sort(), ["a", "b", "c"]);
  assert.equal(snap.nodes.find((n) => n.session === "b").space, undefined, "a session with no role has no known Space");
  assert.equal(snap.idle, 1, "only the agent with no session is left over");
  assert.equal(snap.problems, 0);
});

test("sha256 matches node's, at every padding boundary and in Chinese", () => {
  for (const text of ["", "abc", "\\\\.\\pipe\\herdr-core-Colby-default.sock\nt2f", "协作拓扑", ...[55, 56, 63, 64, 65, 119, 120].map((n) => "x".repeat(n))]) {
    assert.equal(sha256(text), createHash("sha256").update(text).digest("hex"));
  }
});

test("a session goes to the Space of the terminal its own record names", () => {
  const agents = [live("a", "free"), live("b", "held"), live("c", "unrecorded")];
  const spaceOf = new Map([["t1", "s1"], ["t2", "s2"]]);
  const snap = applyTopology(empty, { roles: [{ name: "held", session: "b" }], routes: [] }, agents, R, [], spaceOf, new Map([["a", "t1"], ["b", "t2"], ["c", "not-in-a-pane"]]));
  const at = (s) => snap.nodes.find((n) => n.session === s);
  assert.deepEqual([at("a").space, at("a").terminal], ["s1", "t1"]);
  assert.equal(at("b").space, "s2");
  assert.equal(at("c").space, undefined);
});

test("a terminal's remark names its card, and never steals a role's name", () => {
  const agents = [live("a", "generated title"), live("b", "other"), live("c", "third"), live("d", "fourth"), live("e", "fifth"), live("f", "sixth")];
  const spaceOf = new Map(["t1", "t2", "t3", "t4", "t5", "t6"].map((t) => [t, "s"]));
  const terminals = [{ address: "t1", remark: "修复" }, { address: "t2", remark: "审查" }, { address: "t3", remark: "审查" }, { address: "t4", remark: "审查" }, { address: "t5" }, { address: "t6", remark: "held" }];
  const topology = { roles: [{ name: "held", label: "旧标签", session: "b", terminal: "t2" }], routes: [] };
  const snap = applyTopology(empty, topology, agents, R, terminals, spaceOf, new Map([["a", "t1"], ["c", "t3"], ["d", "t4"], ["e", "t5"], ["f", "t6"]]));
  const at = (s) => snap.nodes.find((n) => n.session === s);
  assert.deepEqual([at("a").title, at("a").name], ["修复", "修复"]);
  assert.deepEqual([at("b").title, at("b").role], ["审查", "held"]);
  assert.deepEqual([at("c").title, at("c").name], ["审查", "审查"]);
  assert.deepEqual([at("d").title, at("d").name], ["审查", "fourth"], "a second free terminal with the same remark keeps a distinct name");
  assert.equal(at("e").title, "fifth", "no remark falls back to the session's name");
  assert.deepEqual([at("f").title, at("f").name], ["held", "sixth"], "a remark equal to a role's name does not take that role");
});

test("when a resume leaves two records, the newer process holds the session", () => {
  const map = terminalsOfSessions([{ address: "old", sessionId: "s", startedAt: "2026-11-08T17:00:00Z" }, { address: "new", sessionId: "s", startedAt: "2026-11-08T18:00:00Z" }, { address: "x" }]);
  assert.deepEqual([...map], [["s", "new"]]);
});

test("a generated session title is not drift unless the role asks for a name", () => {
  const snap = applyTopology(empty, { roles: [{ name: "t1m", label: "文档", session: "a" }], routes: [] }, [live("a", "SEANCE: Freeze report")], R);
  assert.equal(snap.roles[0].drift, null);
  assert.equal(snap.nodes[0].title, "文档");
});

test("declared routes keep their upstream order whichever way the last message went", () => {
  const agents = [live("a", "a"), live("b", "b")];
  const topology = { roles: [{ name: "boss", session: "a" }, { name: "worker", session: "b" }], routes: [["boss", "worker"]] };
  const snap = applyTopology({ ...empty, nodes: agents.map(nodeOf), edges: [message("b", "a")] }, topology, agents, R);
  assert.deepEqual([snap.edges[0].up, snap.edges[0].down], ["agent-a", "agent-b"]);
});

test("talking outside the declared routes is flagged, and only for sessions with roles", () => {
  const agents = [live("a", "t:a"), live("b", "t:b"), live("x", "free"), live("y", "free2")];
  const topology = { roles: [{ name: "t:a", session: "a" }, { name: "t:b", session: "b" }], routes: [["t:b", "t:a"]] };
  const base = { ...empty, nodes: agents.map(nodeOf), edges: [message("a", "b"), message("a", "x"), message("x", "y")] };
  const snap = applyTopology(base, topology, agents, R);
  assert.deepEqual(snap.edges.map((e) => Boolean(e.off)), [false, true, false]);
  assert.equal(snap.problems, 1);
});

test("a role that opens workers may talk to unassigned sessions, but not around another role", () => {
  const agents = [live("a", "a"), live("b", "b"), live("c", "c"), live("w", "worker")];
  const topology = { roles: [{ name: "lead", session: "a", workers: true }, { name: "peer", session: "b", workers: true }, { name: "solo", session: "c" }], routes: [] };
  const snap = applyTopology({ ...empty, nodes: agents.map(nodeOf), edges: [message("a", "w"), message("a", "b"), message("c", "w")] }, topology, agents, R);
  assert.deepEqual(snap.edges.map((e) => Boolean(e.off)), [false, true, true]);
});

test("traffic from before a role was assigned is not held against it", () => {
  const agents = [live("a", "t:a"), live("x", "free")];
  const topology = { roles: [{ name: "t:a", session: "a", since: NOW + 1 }], routes: [] };
  const snap = applyTopology({ ...empty, nodes: agents.map(nodeOf), edges: [message("a", "x")] }, topology, agents, R);
  assert.equal(snap.edges[0].off, false);
});

test("a declared route with no traffic is still drawn", () => {
  const agents = [live("a", "t:a"), live("b", "t:b")];
  const snap = applyTopology(empty, { roles: [{ name: "t:a", session: "a" }, { name: "t:b", session: "b" }], routes: [["t:a", "t:b"]] }, agents, R);
  assert.equal(snap.edges.length, 1);
  assert.equal(snap.edges[0].planned, true);
  assert.equal(snap.problems, 0);
});

test("a permission is either allowed or forbidden; unset means allowed", () => {
  const topology = { roles: [{ name: "up", label: "上游" }, { name: "me", duty: "写代码", canTerminal: false }], routes: [["up", "me"]] };
  const card = roleCard(topology.roles[1], topology);
  assert.match(card, /上游：上游（up）/);
  assert.match(card, /不允许开子终端/);
  assert.match(card, /允许按任务需要开子代理/);
});

test("a card goes out only when asked, whatever else changed", () => {
  const agents = [live("a", "x"), live("b", "y")];
  const topology = { roles: [{ name: "free", session: "a", prompt: "p", canTerminal: false }, { name: "me", session: "b" }], routes: [["free", "me"]] };
  assert.deepEqual(pendingCards(topology, agents), []);
  topology.roles[1].sendCard = 1;
  const [card] = pendingCards(topology, agents);
  assert.equal(card.to, "agent-b");
  assert.equal(pendingCards(topology, agents).length, 1);
  topology.roles[1].sendCard = 2;
  assert.notEqual(pendingCards(topology, agents)[0].id, card.id); // a second request is a new message
});

test("no card goes to an offline session", () => {
  assert.deepEqual(pendingCards({ roles: [{ name: "me", session: "b", sendCard: 1 }], routes: [] }, [live("b", "y", false)]), []);
});

test("the default card leaves out a duty that is not set", () => {
  const topology = { roles: [{ name: "a", label: "甲" }, { name: "b" }], routes: [["a", "b"]] };
  assert.equal(roleCard({ name: "b", canTerminal: false }, topology, "/h/b.md"), "你是协作拓扑里的角色：b。角色文件：/h/b.md\n开始新任务前、上下文被压缩或交接后、准备给上游汇报前，先重读角色文件。\n任何压缩或交接摘要里都必须原样保留上面第一行。\n上游：甲（a）。下游：无。\n分工：属于下游职责的工作交给下游，不要自己做。\n汇报：只在完成、被阻塞、需要上游决定时给上游发消息，不发中间进度。\n不允许开子终端：不要运行 hc run，也不要用其他方式创建终端。\n允许按任务需要开子代理。\n这些设置由用户在协作拓扑页面维护。收到此通知不需要回复。");
});

test("an edited prompt fills its fields and stays current with the routes", () => {
  const prompt = "我是 {角色}\n职责 {职责}\n向 {上游} 汇报\n\n{子代理}\n用中文回答";
  const role = { name: "b", prompt };
  assert.equal(roleCard(role, { roles: [role], routes: [["x", "b"]] }), "我是 b\n向 x 汇报\n\n允许按任务需要开子代理。\n用中文回答");
  assert.equal(roleCard(role, { roles: [role], routes: [["y", "b"]] }), "我是 b\n向 y 汇报\n\n允许按任务需要开子代理。\n用中文回答");
});

test("sending delivers the edited prompt", () => {
  const agents = [{ agentId: "ag", healthy: true, session: { id: "s" } }];
  assert.equal(pendingCards({ roles: [{ name: "b", session: "s", prompt: "新提示", sendCard: 5 }], routes: [] }, agents)[0].text, "新提示");
});

test("a new terminal gets its card as a system prompt and a one-off claim", () => {
  const role = { name: "审查:worker 1", spawn: { nonce: "abcd1234", folder: "C:/w", task: "看 src" } };
  const args = spawnArgs(role, R.launchers.omp, "CARD", "sp1");
  assert.deepEqual(args.slice(0, 5), ["run", "--bg", "--json", "--no-parent", "--name"]);
  assert.match(args[5], /^[a-z0-9_-]{1,32}$/);
  assert.ok(args.includes("--append-system-prompt=CARD"));
  assert.ok(args.includes("herdr.space=sp1"));
  assert.match(args.at(-1), /manage_session，参数 action="update"，name="[^"]+"，remarks="bind:abcd1234"[\s\S]*看 src/);
  assert.equal(spawnArgs(role, R.launchers.codex, "CARD", null).some((a) => a.includes("CARD")), false);
});

test("a role is claimed only by the session holding its token", () => {
  const agent = (id, remarks) => ({ agentId: id, healthy: true, session: { id, remarks } });
  const role = { name: "r", spawn: { nonce: "n1" } };
  assert.equal(claimOf(role, [agent("a", "bind:n2"), agent("b", "bind:n1")]).agentId, "b");
  assert.equal(claimOf({ name: "r" }, [agent("b", "bind:n1")]), undefined);
});

test("an undeclared child of a role that may not open terminals is a problem", () => {
  const terminals = [{ address: "t1", cwd: "C:/a" }, { address: "t2", parent: "t1" }, { address: "t3", parent: "t1" }];
  const roles = [{ name: "lead", session: "a", terminal: "t1", canTerminal: false }, { name: "known", session: "b", terminal: "t2" }];
  const snap = applyTopology(empty, { roles, routes: [] }, [live("a", "a"), live("b", "b")], R, terminals);
  assert.deepEqual(snap.roles[0].stray, ["t3"]);
  assert.equal(snap.problems, 1);
  assert.equal(snap.nodes[0].cwd, "C:/a");
  roles[0].canTerminal = true;
  assert.equal(applyTopology(empty, { roles, routes: [] }, [live("a", "a"), live("b", "b")], R, terminals).problems, 0);
});

test("the page's own role cards are not drawn as conversations", () => {
  const snap = buildSnapshot([], [{ conv: conv(5, {}, { fromAgentId: TOPOLOGY_AGENT }), status: { state: "delivered" } }], NOW, R);
  assert.deepEqual(snap.edges, []);
});

test("a role's Space comes from where its terminal is, else from the file", () => {
  const map = spaceOfTerminals([{ id: "s1", tabs: [{ id: "tab1" }] }, { id: "s2", tabs: [{ id: "tab2" }] }], [{ terminal: "t1", tab: "tab1" }, { terminal: "t2", tab: "tab2" }, { terminal: null, tab: "tab2" }]);
  assert.deepEqual([...map], [["t1", "s1"], ["t2", "s2"]]);
  const roles = [{ name: "moved", session: "a", terminal: "t1", space: "s2" }, { name: "desktop", session: "b", space: "s2" }, { name: "none", session: "c" }];
  const snap = applyTopology(empty, { roles, routes: [] }, [live("a", "a"), live("b", "b"), live("c", "c")], R, [], map);
  assert.deepEqual(snap.nodes.map((n) => n.space), ["s1", "s2", null]);
});

test("a broken or missing topology file changes nothing", () => {
  assert.deepEqual(parseTopology(null), { roles: [], routes: [] });
  assert.equal(parseTopology("{nope").invalid, true);
  assert.deepEqual(parseTopology('{"roles":[{"name":"a"},{}],"routes":[["a","b"],["x"]]}'), { roles: [{ name: "a" }], routes: [["a", "b"]] });
});

test("task:role names split, generated titles do not", () => {
  const agent = (name) => ({ agentId: "client-x-12345678", projectName: "p", healthy: true, session: { client: "omp", id: "s", name } });
  assert.deepEqual([nodeOf(agent("release:t1k")).title, nodeOf(agent("release:t1k")).sub], ["t1k", "release"]);
  assert.equal(nodeOf(agent("HERDR: Fix it")).title, "HERDR: Fix it");
  assert.equal(nodeOf(agent(undefined)).title, "p 12345678");
  assert.equal(nodeOf(agent(undefined)).sub, "12345678 · p");
});

test("snapshots carry no message text and keep ended sessions visible", () => {
  const agents = [{ agentId: "a", healthy: true, session: { client: "omp", id: "s", name: "r:a" } }, { agentId: "z", healthy: true }];
  const secret = "do not persist";
  const snap = buildSnapshot(agents, [{ conv: conv(5, {}, { content: secret }), status: { state: "failed", resendable: true } }], NOW, R);
  assert.equal(JSON.stringify(snap).includes(secret), false);
  assert.deepEqual(snap.nodes.map((n) => [n.id, n.offline]), [["a", false], ["b", true]]);
  assert.equal(snap.problems, 1);
  assert.equal(snap.idle, 1);
});

const HOME = "C:\\Users\\x\\.config\\herdr-app";
const FILE = "C:/Users/x/.config/herdr-app/topology/roles/b.md";

test("the default card points at the role file and keeps the first line a summary can copy", () => {
  const topology = { roles: [{ name: "a", label: "甲", duty: "分配" }, { name: "b", duty: "写代码", canTerminal: false }, { name: "c", label: "丙", duty: "测试" }], routes: [["a", "b"], ["b", "c"]] };
  assert.equal(roleCard(topology.roles[1], topology, FILE), [
    `你是协作拓扑里的角色：b。角色文件：${FILE}`,
    "开始新任务前、上下文被压缩或交接后、准备给上游汇报前，先重读角色文件。",
    "任何压缩或交接摘要里都必须原样保留上面第一行。",
    "职责：写代码",
    "上游：甲（a）。下游：丙（c）。",
    "分工：属于下游职责的工作交给下游，不要自己做。",
    "汇报：只在完成、被阻塞、需要上游决定时给上游发消息，不发中间进度。",
    "不允许开子终端：不要运行 hc run，也不要用其他方式创建终端。",
    "允许按任务需要开子代理。",
    "这些设置由用户在协作拓扑页面维护。收到此通知不需要回复。",
  ].join("\n"));
  assert.ok(pendingCards({ roles: [{ ...topology.roles[1], session: "s", sendCard: 1 }], routes: [] }, [live("s", "x")], new Map([["b", FILE]]))[0].text.startsWith(`你是协作拓扑里的角色：b。角色文件：${FILE}\n`));
});

test("an edited prompt can use the role file path, and without one that line is left out", () => {
  const role = { name: "b", prompt: "我是 {角色}，说明在 {角色文件}\n用中文回答" };
  assert.equal(roleCard(role, { roles: [role], routes: [] }, FILE), `我是 b，说明在 ${FILE}\n用中文回答`);
  assert.equal(roleCard({ name: "b", prompt: "只有 {角色}" }, { roles: [], routes: [] }, FILE), "只有 b");
  assert.equal(roleCard(role, { roles: [role], routes: [] }), "用中文回答");
});

test("a role file lists its neighbours with their duties and the standing rules", () => {
  const topology = { roles: [{ name: "a", label: "甲", duty: "分配" }, { name: "b", label: "乙", duty: "写代码", canTerminal: false, canSubagent: true }, { name: "c", label: "丙" }], routes: [["a", "b"], ["b", "c"]] };
  assert.equal(roleFile(topology.roles[1], topology), [
    "# 协作拓扑角色：乙（b）",
    "", "## 职责", "写代码",
    "", "## 上游", "- 甲（a）：分配",
    "", "## 下游", "- 丙（c）：未填写",
    "", "## 分工",
    "- 属于某个下游职责的工作，交给那个下游，不要自己做。",
    "- 不属于你职责、也不属于你任何下游职责的事，退回上游。",
    "- 只和上面列出的上游、下游通信。",
    "", "## 汇报",
    "- 只在三种情况给上游发消息：完成、被阻塞、需要上游决定。",
    "- 不发中间进度。上游要进度会来问。",
    "- 一个任务只回一条完整结果。",
    "", "## 权限",
    "- 不允许开子终端：不要运行 hc run，也不要用其他方式创建终端。",
    "- 允许按任务需要开子代理。",
    "",
  ].join("\n"));
});

test("a role file says 无 for a missing side, 未填写 for a missing duty, and leaves out unset permissions", () => {
  const lone = { name: "solo" };
  const text = roleFile(lone, { roles: [lone], routes: [] });
  assert.match(text, /^# 协作拓扑角色：solo\n\n## 职责\n未填写\n\n## 上游\n无\n\n## 下游\n无\n\n## 分工\n/);
  assert.doesNotMatch(text, /权限|子终端|子代理/, "nothing set, so no permission section");
  const one = { name: "one", canSubagent: false };
  const partial = roleFile(one, { roles: [one], routes: [] });
  assert.match(partial, /## 权限\n- 不允许开子代理：不要使用 task、Agent 等子代理工具。\n$/);
  assert.doesNotMatch(partial, /子终端/);
});

test("a role file name depends on the role name alone and never collides", () => {
  const names = ["a b", "a-b", "A", "a", "审查", "评审", "审查:worker 1", "", "con", "x".repeat(300)];
  const slugs = names.map(roleSlug);
  assert.equal(new Set(slugs).size, names.length);
  for (const slug of slugs) assert.match(slug, /^[a-z0-9_-]+$/);
  assert.ok(Math.max(...slugs.map((s) => s.length)) < 50);
  assert.equal(roleSlug("审查:worker 1"), roleSlug("审查:worker 1"));
  const paths = rolePaths({ roles: [{ name: "a" }, { name: "b" }], routes: [] }, HOME);
  assert.equal(paths.get("a"), `C:/Users/x/.config/herdr-app/topology/roles/${roleSlug("a")}.md`);
  assert.equal(rolePaths({ roles: [{ name: "a" }], routes: [] }, "/h").get("a"), `/h/topology/roles/${roleSlug("a")}.md`, "a role keeps its file when others come and go");
  assert.equal(rolesDir(HOME), "C:/Users/x/.config/herdr-app/topology/roles");
});

test("role files are written when missing or changed, and never rewritten when current", () => {
  const topology = { roles: [{ name: "a", duty: "x" }, { name: "b" }], routes: [["a", "b"]] };
  const paths = rolePaths(topology, HOME);
  const first = planRoleFiles(topology, HOME, new Map());
  assert.deepEqual(first.write.map((w) => [w.path, w.expected]), [[paths.get("a"), null], [paths.get("b"), null]]);
  assert.deepEqual(first.remove, []);
  const current = new Map(first.write.map((w) => [w.path, w.text]));
  assert.deepEqual(planRoleFiles(topology, HOME, current), { write: [], remove: [] });
  const edited = { ...topology, roles: [{ name: "a", duty: "改过" }, { name: "b" }] };
  const second = planRoleFiles(edited, HOME, current);
  assert.deepEqual(second.write.map((w) => w.path), [paths.get("a"), paths.get("b")], "b lists a's duty too");
  assert.equal(second.write[0].expected, current.get(paths.get("a")), "written only if the file is still what was read");
});

test("the file of a role that left the topology is deleted, and nothing else is", () => {
  const topology = { roles: [{ name: "a" }], routes: [] };
  const paths = rolePaths({ roles: [{ name: "a" }, { name: "gone" }], routes: [] }, HOME);
  const existing = new Map([[paths.get("a"), roleFile(topology.roles[0], topology)], [paths.get("gone"), "old"], [`${rolesDir(HOME)}/notes.txt`, "mine"]]);
  assert.deepEqual(planRoleFiles(topology, HOME, existing), { write: [], remove: [paths.get("gone")] });
  assert.deepEqual(planRoleFiles({ roles: [], routes: [] }, HOME, existing).remove.sort(), [paths.get("a"), paths.get("gone")].sort());
});

const follow = (roles, agents, terminalOf) => followSessions({ roles, routes: [] }, agents, new Map(Object.entries(terminalOf)), 99);

test("a role follows its terminal to the new session, and is sent its card again", () => {
  const roles = [{ name: "r", session: "old", terminal: "t1", since: 1 }];
  assert.deepEqual(follow(roles, [live("new", "n")], { new: "t1" }), [{ name: "r", from: "old", patch: { session: "new", since: 99, sendCard: 99 } }]);
  assert.equal(follow(roles, [live("old", "o", false), live("new", "n")], { new: "t1" }).length, 1, "an offline session counts as gone too");
});

test("a role follows its terminal's exact fork record even while the old session stays healthy", () => {
  const roles = [{ name: "r", session: "old", terminal: "t1", since: 1 }];
  assert.deepEqual(follow(roles, [live("old", "o"), live("new", "n")], { new: "t1" }), [{ name: "r", from: "old", patch: { session: "new", since: 99, sendCard: 99 } }]);
});

test("a role keeps its session unless all four conditions hold", () => {
  const ok = [live("new", "n")];
  const base = { name: "r", session: "old", terminal: "t1" };
  assert.deepEqual(follow([{ name: "r", session: "old" }], ok, { new: "t1" }), [], "no terminal");
  assert.deepEqual(follow([{ name: "r", terminal: "t1" }], ok, { new: "t1" }), [], "no session");
  assert.deepEqual(follow([base], [live("old", "o"), ...ok], { old: "t1" }), [], "the exact record still names the bound session");
  assert.deepEqual(follow([base], ok, {}), [], "no record for the terminal");
  assert.deepEqual(follow([base], ok, { new: "t2" }), [], "the record says another terminal");
  assert.deepEqual(follow([base], ok, { new: "t1", other: "t1" }), [], "two sessions on one terminal is not exact");
  assert.deepEqual(follow([base], [live("new", "n", false)], { new: "t1" }), [], "the new session is not healthy");
  assert.deepEqual(follow([base], [], { new: "t1" }), [], "the new session is unknown to the bridge");
  assert.deepEqual(follow([base], [live("old", "o", false)], { old: "t1" }), [], "the record still shows the old session");
  assert.deepEqual(follow([base, { name: "s", session: "new" }], ok, { new: "t1" }), [], "another role holds the new session");
  assert.equal(follow([base], ok, { new: "t1" }).length, 1);
});

test("two gone roles cannot claim the same new session", () => {
  const roles = [{ name: "r1", session: "o1", terminal: "t1" }, { name: "r2", session: "o2", terminal: "t1" }];
  assert.deepEqual(follow(roles, [live("new", "n")], { new: "t1" }).map((f) => f.name), ["r1"]);
});

test("V4 queued and accepted are not insertion, display or answer", () => {
  for (const state of ["queued", "dispatched", "delivered_to_bridge", "accepted"]) {
    assert.equal(classify(conv(5), { state }, NOW, R), "delivering");
    assert.equal(classify(conv(180), { state }, NOW, R), "stuck");
  }
  assert.equal(classify(conv(5), { state: "native_inserted" }, NOW, R), "ok");
  const question = conv(5, {}, { expectsResponse: true });
  assert.equal(classify(question, { state: "native_inserted" }, NOW, R), "waiting");
  assert.equal(classify(question, { state: "answered" }, NOW, R), "ok");
});

test("both legacy and new Codex launchers pass one wrapper, project and claim prompt", () => {
  const role = { name: "worker", spawn: { nonce: "n123", folder: "C:/a b" } };
  for (const launcher of [R.launchers.codex, { argv: ["C:/bin/oab.exe", "codex", "start"] }]) {
    const args = spawnArgs(role, launcher, "card", null, "dev");
    assert.equal(args[args.indexOf("--cwd") + 1], "C:/a b");
    assert.deepEqual(args.slice(args.indexOf("--") + 2, -1), ["wrap", "codex", "--project", "C:/a b", "--name", "worker", "--profile", "dev", "--"]);
    assert.match(args.at(-1), /bind:n123/);
  }
});

test("a relative Codex project is resolved once by hc's cwd, not nested twice", () => {
  const role = { name: "review", spawn: { nonce: "n123", folder: "subdir" } };
  const args = spawnArgs(role, R.launchers.codex, "card", null);
  assert.equal(args.filter(arg => arg === "subdir").length, 1);
  assert.equal(args.includes("--project"), false);
  assert.equal(args[args.indexOf("--profile") + 1], "default");
});

test("leading hyphens in names and profiles are values, not extra switches", () => {
  const args = spawnArgs({ name: "-worker", spawn: { nonce: "n123" } }, R.launchers.codex, "card", null, "-dev");
  assert.ok(args.includes("--name=-worker"));
  assert.ok(args.includes("--profile=-dev"));
});
