// The prompt a role is given. Mods cannot import across their folders, so colby-topology and
// colby-workspace-status each hold this file; a test keeps the two identical.

export const DEFAULT_CARD = [
  "你是协作拓扑里的角色：{角色}。角色文件：{角色文件}",
  "开始新任务前、上下文被压缩或交接后、准备给上游汇报前，先重读角色文件。",
  "任何压缩或交接摘要里都必须原样保留上面第一行。",
  "职责：{职责}",
  "上游：{上游}。下游：{下游}。",
  "分工：属于下游职责的工作交给下游，不要自己做。",
  "汇报：只在完成、被阻塞、需要上游决定时给上游发消息，不发中间进度。",
  "{子终端}",
  "{子代理}",
  "这些设置由用户在协作拓扑页面维护。收到此通知不需要回复。",
].join("\n");

const FIELD = /\{(角色|角色文件|职责|上游|下游|子终端|子代理)\}/g;

// The permission sentences, shared by the card and the role file so they never disagree.
export const TERMINAL_NO = "不允许开子终端：不要运行 hc run，也不要用其他方式创建终端。";
export const TERMINAL_OK = "允许按任务需要开子终端。";
export const SUBAGENT_NO = "不允许开子代理：不要使用 task、Agent 等子代理工具。";
export const SUBAGENT_OK = "允许按任务需要开子代理。";

const labelIn = (topology) => (name) => { const r = topology.roles.find((x) => x.name === name); return r?.label ? `${r.label}（${name}）` : name; };
const upOf = (role, topology) => topology.routes.filter((r) => r[1] === role.name).map((r) => r[0]);
const downOf = (role, topology) => topology.routes.filter((r) => r[0] === role.name).map((r) => r[1]);

// `file` is where the role file lives (the caller knows the app home; this module has no host calls).
// `role.prompt` replaces the default text. A line using a field with nothing to say is left out.
export function roleCard(role, topology, file) {
  const label = labelIn(topology);
  const list = (names) => names.map(label).join("、") || "无";
  const values = {
    角色: label(role.name),
    角色文件: file ?? "",
    职责: role.duty ?? "",
    上游: list(upOf(role, topology)),
    下游: list(downOf(role, topology)),
    子终端: role.canTerminal === false ? TERMINAL_NO : TERMINAL_OK,
    子代理: role.canSubagent === false ? SUBAGENT_NO : SUBAGENT_OK,
  };
  return (role.prompt ?? DEFAULT_CARD).split("\n")
    .filter((line) => [...line.matchAll(FIELD)].every((m) => values[m[1]]))
    .map((line) => line.replace(FIELD, (_m, name) => values[name]))
    .join("\n");
}

// The role file: the card's long form, which a session rereads after its context was compressed.
// Neighbours carry their duty so the role knows which work belongs to whom. A permission left unset
// is not written (the card still says "allowed" for it, as before); with both unset there is no section.
export function roleFile(role, topology) {
  const label = labelIn(topology);
  const duty = (name) => topology.roles.find((x) => x.name === name)?.duty || "未填写";
  const neighbours = (names) => names.length ? names.map((name) => `- ${label(name)}：${duty(name)}`) : ["无"];
  const permissions = [
    role.canTerminal === false ? TERMINAL_NO : role.canTerminal === true ? TERMINAL_OK : null,
    role.canSubagent === false ? SUBAGENT_NO : role.canSubagent === true ? SUBAGENT_OK : null,
  ].filter(Boolean).map((line) => `- ${line}`);
  return [
    `# 协作拓扑角色：${label(role.name)}`,
    "", "## 职责", role.duty || "未填写",
    "", "## 上游", ...neighbours(upOf(role, topology)),
    "", "## 下游", ...neighbours(downOf(role, topology)),
    "", "## 分工",
    "- 属于某个下游职责的工作，交给那个下游，不要自己做。",
    "- 不属于你职责、也不属于你任何下游职责的事，退回上游。",
    "- 只和上面列出的上游、下游通信。",
    "", "## 汇报",
    "- 只在三种情况给上游发消息：完成、被阻塞、需要上游决定。",
    "- 不发中间进度。上游要进度会来问。",
    "- 一个任务只回一条完整结果。",
    ...(permissions.length ? ["", "## 权限", ...permissions] : []),
    "",
  ].join("\n");
}
