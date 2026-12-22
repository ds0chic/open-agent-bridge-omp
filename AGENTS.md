# Open Agent Bridge — Herdr 三端使用约定

本机协作规则见 `C:/Users/Colby/AGENTS.md`；审计或审查前完整读取 `C:/Users/Colby/.agents/AUDIT-WORKFLOW.md` 和 `C:/Users/Colby/.agents/skills/SKILL-MATRIX.md`。主 Agent 分工只能用 `hc run --bg`；子终端不得再创建终端。完整操作说明见 [docs/cli-and-operations.md](docs/cli-and-operations.md)，投递协议见 [docs/channel-messaging-flow.md](docs/channel-messaging-flow.md)。

## 支持范围与入口

当前产品支持 Codex、Claude Code、OMP，主要在 Herdr 原生终端中使用。每个终端运行一个客户端；共享同一 registry 和 `identity`。Herdr terminal/pane ID 只用于窗口、进程和读屏管理，不能当消息地址。禁止按目录、PID、创建时间或显示名称猜会话。

另支持 Grok Build（`grok` ≥ 1.0.98）：`grok mcp add open-agent-bridge -- node <dist/cli/index.js> mcp start`，并在 `~/.grok/config.toml` 设 `[cli] use_leader = true` 后重启 grok。会话以 `GROK_SESSION_ID` 精确寻址；来信经 leader 以 `session/prompt` 进入该会话（忙时排在当前轮之后）。未开 leader 时投递明确失败。本机 Grok 用 opencode-go 的 deepseek-v4.1-flash，key 由 `~/.grok/opencode-go-key.ps1` 从 `~/.omp/agent/.env` 读取。

另支持 Antigravity 桌面版（无 `agy` CLI）：`oab antigravity install-plugin --desktop` 把插件装到 `~/.gemini/config/plugins/oab` 并启用，MCP 以 `node <dist/cli/index.js> mcp start` 启动；完全重启 Antigravity 后，每个对话由 agent 运行一次 `open-agent-bridge antigravity attach`，按 language server 进程记录 cascadeId，桥上即以该 ID 精确寻址，来信经 language server 开新一轮。换对话或重启 Antigravity 后须重新 attach；未 attach 的对话不可寻址。attach 向 language server 查询对话的工作区作为项目目录；“Outside of Project” 对话没有工作区，记为用户主目录。

本机 checkout 已编译；CLI 为 `node C:/Users/Colby/work/open-agent-bridge-omp/dist/cli/index.js`，命令别名为 `oab`。在目标项目目录中启动：

```powershell
oab up
# 三个独立 Herdr 终端：
oab claude --launcher ccr --ccr-script C:/Users/Colby/cli/claude-router/ccr.ps1
oab codex start
omp --model commandcode/deepseek/deepseek-v4.1-flash --thinking high
```

本机三端用户级 MCP 注册均为 `open-agent-bridge`，未固定项目目录或 identity，默认 namespace 为 `global`。OMP 用户级 `open-agent-bridge.ts` 扩展负责原生会话与来信；Claude 用户级 `SessionStart`/`SessionEnd` hooks 负责原生会话切换。修改配置后重启客户端；不要再安装重复的项目级扩展、MCP 或 upstream 插件。

其他机器或独立项目：先编译本 fork，执行 `oab init --yes --client codex,omp --identity <任务命名空间> --project <绝对路径>`，并按操作文档安装 Claude 生命周期 hooks。项目级设置必须使用相同的 namespace 和 registry；Codex 的 MCP namespace 需在项目 `.codex/config.toml` 声明，不能只向父进程设置环境变量。

Claude 必须通过 CCR 启动，模型路由由 CCR 自己配置。首次供应商信任提示必须由用户交互批准；不能自动绕过。既有验收使用了真实 DeepSeek 模型与隔离的 Messages→Chat 转换器；用户常规 Claude OAuth 过期曾阻塞模型调用，桥接安装不能修复账号登录。

## 会话发现与收发

1. 每端调用 `manage_session(action="update", name="<任务 ID>:<角色>", remarks="<职责>")`，记录原生 session id。任务书维护角色、Herdr 终端、完整原生 session id 和精确 clientId 的对应表；名字不是地址。
2. 调用 `find_sessions(view="pick")`，核对同一 identity 下的目标。`bridgeState` 须为 `online` 或 `surrogate_online` 才能收信。
3. 调用 `send(sessionId="<完整原生 ID>", message="...", expectsResponse=true)`，或用 `target` 传完整精确 agentId；名字、项目目录不能用来寻址。
4. 来信触发接收客户端的原生新一轮输入；忙碌的 OMP 会排在当前工作之后。用来信中的 `agentId`、`conversationId`、`replyTo` 调用 `reply`。`channel_inbox` 用于查看记录和待答，不是离线重放队列。
5. 保存发送结果的 `conversationId`、`messageId`。结果不明用 `message_status` 查询；`delivered_to_bridge` 不代表客户端已收到。只有 `resendable: true` 时调用 `resend_message`，沿用原 messageId；`unknown` 可能已经投递，禁止重发。

离线、解绑、旧 ID 会明确失败，不保留供上线重放，也不转发到同目录其他会话。`/new`、`/clear`、fork/切换后重新获取 ID；resume 同一原生会话恢复原地址与 name/remarks。禁止用 `hc send` 绕过精确会话及投递状态检查。

## 开发与验证

源码在 `src/`，编译入口在 `dist/cli/index.js`；本 fork 不自动构建可视化面板。Herdr 端的 mod、布局和 relay 在 `integrations/herdr/`（`install.ps1` 安装，见其 README）；本机改动后同步回该目录再提交。后续面板复用操作文档列出的 HTTP/WS 会话、消息状态和显式重发接口。

```powershell
npm run build
npm test
npm run lint
```

每批改动冻结后由一个指定执行者跑完整门禁，其他角色复用输出；还必须执行实际三端收发 smoke。现有完整验收和原始证据在 `reports/session-routing/`；固定最终报告为 `reports/session-routing/FINAL.md`，由指定汇总角色唯一维护。不要把旧证据写成当前运行结果，不删除历史消息、会话和验收证据。
