# Open Agent Bridge — Herdr 三端使用约定

本机协作规则见 `C:/Users/Colby/AGENTS.md`；审计或审查前完整读取 `C:/Users/Colby/.agents/AUDIT-WORKFLOW.md` 和 `C:/Users/Colby/.agents/skills/SKILL-MATRIX.md`。主 Agent 分工只能用 `hc run --bg`；子终端不得再创建终端。命令和日常操作见 [docs/cli.md](docs/cli.md)，投递过程和状态含义见 [docs/delivery.md](docs/delivery.md)，各客户端的接入方式见 [docs/harness-connectors.md](docs/harness-connectors.md)。`docs/archive/` 是旧版文档，不要照做。

## 支持范围与入口

当前产品支持 Codex、Claude Code、OMP，主要在 Herdr 原生终端中使用。每个终端运行一个客户端；共享同一 Hub 和 `identity`。Herdr terminal/pane ID 只用于窗口、进程和读屏管理，不能当消息地址。禁止按目录、PID、创建时间或显示名称猜会话。

另支持 Grok Build（`grok` ≥ 1.0.98）：`oab setup grok` 写入 MCP 注册并设 `[cli] use_leader = true`，然后重启 grok。会话以 `GROK_SESSION_ID` 精确寻址，来信经 leader 进入该会话。未开 leader 时投递明确失败。本机 Grok 用 opencode-go 的 deepseek-v4.1-flash，key 由 `~/.grok/opencode-go-key.ps1` 从 `~/.omp/agent/.env` 读取。

另支持 Antigravity 桌面版：`oab setup antigravity --desktop` 把插件装到 `~/.gemini/config/plugins/oab`，然后完全重启 Antigravity。每个 Antigravity 进程由 agent 按 hook 提示运行一次 `open-agent-bridge antigravity attach`；之后 hook 会登记同一进程里的其他对话，各以自己的 cascadeId 精确寻址。重启 Antigravity 后须重新 attach。同时开着多个对话时，调用工具要用 `fromAgentId` 传本对话自己的 ID。

OpenCode 和 DSH 也能接入，见接入方式文档。

本机 CLI 为 `oab`（别名 `open-agent-bridge`），由 `scripts/build-backend.ps1` 编译到 `dist/bin/`。在目标项目目录中启动：

```powershell
oab up
# 三个独立 Herdr 终端：
pwsh -NoProfile -File C:/Users/Colby/cli/claude-router/ccr.ps1 code
oab wrap codex
omp --model commandcode/deepseek/deepseek-v4.1-flash --thinking high
```

本机三端用户级 MCP 注册均为 `open-agent-bridge`，未固定项目目录或 identity，默认 namespace 为 `global`。OMP 用户级 `open-agent-bridge.ts` 扩展负责原生会话与来信；Claude 不需要 hooks，会话切换由 MCP 进程自动识别；Codex 只有经 `oab wrap codex` 启动才能收信。修改配置后重启客户端；不要再安装重复的项目级扩展、MCP 或 upstream 插件。

其他机器或独立项目：先编译本 fork，再对每个客户端执行 `oab setup <claude|codex|omp> --project <绝对路径> --identity <任务命名空间>`。项目级设置必须使用相同的 namespace 和 Hub；Codex 的 MCP namespace 需在项目 `.codex/config.toml` 声明（上面的命令会写入），不能只向父进程设置环境变量。

Claude 必须通过 CCR 启动，模型路由由 CCR 自己配置。首次供应商信任提示必须由用户交互批准；不能自动绕过。既有验收使用了真实 DeepSeek 模型与隔离的 Messages→Chat 转换器；用户常规 Claude OAuth 过期曾阻塞模型调用，桥接安装不能修复账号登录。

## 会话发现与收发

1. 每端调用 `manage_session(action="update", name="<任务 ID>:<角色>", remarks="<职责>")`，再用 `manage_session(action="inspect")` 记录原生 session id。任务书维护角色、Herdr 终端、完整原生 session id 和精确 agentId 的对应表；名字不是地址。
2. 调用 `find_sessions(view="pick")`，核对同一 identity 下的目标。`bridgeState` 须为 `online` 或 `surrogate_online` 才能收信。
3. 调用 `send(sessionId="<完整原生 ID>", message="...", expectsResponse=true)`，或用 `target` 传完整精确 agentId；名字、项目目录不能用来寻址。
4. 来信触发接收客户端的原生新一轮输入；忙碌的 OMP 会排在当前工作之后。用来信中的 `agentId`、`conversationId`、`replyTo` 调用 `reply`，不要用 `send` 作答。`channel_inbox` 用于查看记录和待答，不是离线重放队列。
5. 保存发送结果的 `conversationId`、`messageId`。结果不明用 `message_status` 查询；`delivered_to_bridge` 不代表客户端已收到。只有 `resendable: true` 时调用 `resend_message`，沿用原 messageId；`unknown` 可能已经投递，禁止重发。

离线、解绑、旧 ID 会明确失败，不保留供上线重放，也不转发到同目录其他会话。已连接但休眠的会话会被点对点来信自动激活。`/new`、`/clear`、fork/切换后重新获取 ID；resume 同一原生会话恢复原地址与 name/remarks。禁止用 `hc send` 绕过精确会话及投递状态检查。

## 开发与验证

Hub、CLI 和连接器在 `backend/`（Rust），面板在 `frontend/`，DSH 插件在 `dsh/`，随包分发的客户端插件在 `connectors/`。Herdr 端的 mod、布局和 relay 在 `integrations/herdr/`（`install.ps1` 安装，见其 README）；本机改动后同步回该目录再提交。目录说明见 [docs/architecture.md](docs/architecture.md)，完整检查命令见 [CONTRIBUTING.md](CONTRIBUTING.md)。

```powershell
cargo test --locked --workspace --manifest-path backend/Cargo.toml
cargo clippy --locked --workspace --all-targets --manifest-path backend/Cargo.toml
cargo test --locked --manifest-path frontend/Cargo.toml
python -I -S -B scripts/test_plugin_packages.py
```

每批改动冻结后由一个指定执行者跑完整门禁，其他角色复用输出；还必须执行实际三端收发 smoke。现有完整验收和原始证据在 `reports/session-routing/`；固定最终报告为 `reports/session-routing/FINAL.md`，由指定汇总角色唯一维护。不要把旧证据写成当前运行结果，不删除历史消息、会话和验收证据。
