# 会话状态与精确唤醒

OAB 只轮换已经注册、绑定了原生会话且传输仍可用的路由。不扫描历史对话来找新 Agent，不会因打开面板、读取列表、收到消息或到达某个时点而启动客户端。这里的休眠是**暂停 OAB 入站路由**，不暂停模型、终止任务、释放原生进程资源，也不承诺恢复已经关闭的对话。

## 日常用法

比如早上要把报表交给昨天的同一个 Agent：

1. 在面板切换到「休眠」或「深睡」，核对名称、项目和完整 Agent ID。也可以让另一个本机 MCP 客户端调用 `find_sessions(state="sleeping", view="pick", query="报表")`。`active`、`sleeping`、`deep_sleep` 分别查询可路由、休眠、深睡的已绑定在线会话。默认的完整查询仍支持既有断桥诊断。
2. 若只想唤醒而不发消息，在本机面板或用下方 CLI 唤醒选中的完整 `agentId`；MCP 不提供单独的唤醒工具。返回 `changed:true` 表示路由刚刚激活，`changed:false` 表示它已经活跃。两者都不会提交任务。名称、短 ID、原生 ID、项目、PID、群组、`peer::id` 都不是唤醒地址。
3. 也可以直接 `send(target="client-…", message="请整理这周的报表")`。提交成功只说明 Hub 已记录消息。用 `message_status` 核对本次原始消息和投递回执，另看 `reply` / `channel_inbox` 获取回答。此前被阻止的消息不会自动重放；不要把「唤醒成功」当成对方收到或完成了任务。

本机终端的同一操作：

```sh
oab discover --state sleeping --json
oab discover --state deep_sleep --json
oab wake <完整-agentId> --identity <同一命名空间>
oab discover --state active --json
```

跨机器只能看到对方可路由的会话，不能远程唤醒。无有效连接、心跳过期、没有原生绑定或只有历史记录时，没有可唤醒路由。手动打开需要的客户端或单独诊断现有桥。`heal_session` 用于已有连接故障，不替代逻辑唤醒。[本机明确启动全新 CLI](launch-cli.md) 是另一项功能，桌面界面、MCP 和 HTTP 没有启动接口。

## 时间和兼容性

- 首次已绑定注册建立时钟。之后更新时钟的有：显式激活；被接受路由的直接消息和回复（失败或结果未知的不算）；该会话自己的桥接活动，即它发出的 MCP 工具调用、投递回执和扩展上报的会话事件。已休眠的会话有自己的活动时也会恢复活跃。面板和 CLI 查看列表或状态、传输心跳、重复注册和已经活跃时再次 wake 均不会延长时钟。时钟衡量 **OAB 观察到的桥接活动**，不是客户端键盘活动或实际模型工作时长。
- 自最后一次有效活动满 180 分钟进入 `sleeping`，满 7 天进入 `deep_sleep`。两者都仍保留连接；精确的点对点发送或回复可激活仍可投递的目标，无需先单独唤醒。列表与路由按请求时钟判断，面板的状态变化通知沿用 30 秒刷新周期。
- SQLite 表 `oab_activity` 按 `(identity, client, native session id)` 保存活动时间和已观察到的最高休眠层级；即使客户端名称变化、时钟回拨、重新注册或 Hub 重启，也不会自动降级。显式唤醒或点对点投递的激活可以重置该下限。旧版数据库首次升级不从聊天记录、文件时间或启动时间猜历史活动；[迁移](../backend/crates/oab-store/MIGRATION.md)提交后，不能再用旧版 Hub 打开该数据库。独立时钟记录不会创建 Agent 或出现在发现列表。
- `bridgeState` 仍表示物理连接。可用时新增 `lifecycle: {state,lastActivityAt,wakeable}`，时间为 Unix 毫秒。掉线及无绑定不归入休眠。`/api/v1/status` 的 `online`、`surrogates` 只计可路由项，另有 `sleeping`、`deepSleep`。旧 Hub 省略字段时，面板不会假装它能唤醒。
- `POST /api/v1/sessions/wake` 接收 `{"target":"完整-agentId","identity":"global"}`。只接受直接回环连接，拒绝浏览器 Origin、转发头和额外参数；具名 MCP 调用者必须在同一命名空间有当前有效连接。沿用 OAB 本机信任模型，`identity` 是命名空间，不是认证令牌。勿将 Hub 管理口代理到网络。
- 所有广播均不刷新活动时钟。V2 广播默认跳过休眠路由；`includeIdle=true` 会先激活已连接的休眠会话再发送。直接发送或回复被桥接端接收时，每端各记录一次本机活动；跨机时各自只更新本机端，不把远端 ID 当成本机。V1 无目标广播无法区分同一条 WS 上的多个会话，含休眠成员时跳过整条共享连接；需要逐个发送时请用 V2 精确目标。重发与回复仍受原投递权限和尝试次数约束。
- [OpenCode 和 DSH 的打开信号](registration-open-only.md) 有宿主限制。OpenCode 部分版本需要发出第一次原生交互才可确认；OpenCode 和 Antigravity 的共享宿主可能不报告单个页签关闭。只对宿主实际提供的会话绑定做承诺，不推断某个窗口一定可见。

## 识别可用路由

- `oab list` 是注册诊断，可能包含已打开客户端的 `unbound (not routable)` 控制连接。它既不是另一个 Agent，也不会出现在 `discover --state active` 中。发任务前按完整 ID 和绑定状态选目标，不要按列表行数或顺序判断。CLI 的命名空间优先级依次是显式 `--identity`、`AGENT_BRIDGE_IDENTITY`、`global`。
- 多会话共享一个 stdio MCP 时，发送和回复须给出调用者自己的 `fromAgentId`。只有一个当前绑定时可省略。已关闭、未绑定或歧义的来源不会默认为另一个页签。
- 普通已绑定 MCP 按实时连接判断。OMP 只认扩展通过 WebSocket 直接登记的当前原生会话，不支持代挂。Hub 代挂的端点另需会话级证据：Claude 检查进程代际和会话记录，OpenCode 查插件报告的已打开 ID 集合，Codex 复核本机 app-server 的绑定和精确线程是否已加载（真正投递仍需确认空闲）。Antigravity 的共享语言服务器不能证明某个页签仍打开，旧式代挂不会报告已修复；应在已打开的会话里重新连接 MCP。关闭或切换后不能只凭相同 PID 继续投递。证据不足时不作为活跃路由，休眠记录即使可见也是 `wakeable:false`；请重新连接原客户端。不能证明仍打开的旧式代挂不等同于真实 MCP 连接。
- 单次注册列表的代挂探测最多同时进行 8 个，整体预算为 1800 毫秒，超时不给予可路由状态。启动器第一次记录现有 ID，后续用 `/agents?transport=ws` 跳过代挂探测。Codex 的[新建限制和原生就绪判定](launch-codex.md)另述。
- 时钟需要可写的 SQLite。显式唤醒写入失败会报错；已观察的休眠状态在内存中仍受保护。如果日志提示休眠写入失败，先恢复数据库可写性，再检查状态；不要把存储故障期间的跨重启持久化视为已确认。

## 隔离验证

```sh
cargo test --locked --manifest-path backend/Cargo.toml --workspace
cargo test --locked --manifest-path frontend/Cargo.toml
cargo build --locked --manifest-path backend/Cargo.toml --bins
node scripts/smoke-lifecycle.mjs backend/target/debug
node --experimental-test-module-mocks --test connectors/opencode/agent-bridge.test.mjs
(cd dsh && npm test)
```

黑盒脚本需要 Node 24+。传入构建产物目录（自定义 `CARGO_TARGET_DIR` 时换成它的 debug 目录）。脚本仅打开临时目录、独立回环 Hub、真实 CLI 和模拟 WebSocket，用合成时钟验证 180 分钟/7 天、明确唤醒、唯一一次主动发送及断开后拒绝。Rust 另测临界时间、旧数据库升级、重复唤醒并发、共享 WS、多身份、DSH、心跳和断线接管。CLI 模拟器只验证启动命令和登记确认链，不代表已验证原生客户端。

**Windows 真机验收**：使用可丢弃的干净项目、独立测试身份、临时配置和单独端口，显式指定 `oab-server --host 127.0.0.1 --no-tailscale --port <test-port> --db <temporary-db> --isolated-root <temporary-root>`，所有测试组件指向同一测试 URL。禁止借用用户会话或修改用户的配置、登录与授权。测试开始时列表应为空；仅使用已打开、专为测试创建的客户端。桌面只检查已开放的注册，不代开桌面或载入历史。

每个客户端分别记录版本、确切 ID、当前连接、生命周期和新启动列：

| 客户端 | 打开状态轮换的前提 | 新开一个 CLI |
| --- | --- | --- |
| Claude Code | 原生 socket 和确切会话 | `oab launch claude` |
| Codex | 已绑定的原生 thread | `oab launch codex`，创建新 thread |
| OMP | 已安装插件和确切会话 | `oab launch omp` |
| OpenCode | 真实原生交互与当前插件路由 | 仅支持已确认兼容的 V2 `oab launch opencode --isolated`，独立数据和登录 |
| Grok Build | 已配置且活跃的原生 leader | 不自动启动，见启动说明 |
| Antigravity | 已打开且真实绑定的 cascade | 不提供桌面启动 |
| DSH V2 | hello 中当前加载的 ID | 不提供桌面启动 |
| 纯 HTTP MCP | 工具调用端，不会因查询注册为原生会话 | 无 |

先用隔离的黑盒测试时钟验证时间阈值，再对实际打开的**测试**客户端检查注册、重复 ID、心跳、显式单项激活和断开失效。若要加速真机时钟，先停止自建的隔离 Hub，仅在可丢弃的测试库内修改**该测试会话唯一一行**时钟，再启动同一隔离 Hub 等待客户端自行重连；绝不调整系统时钟或真实库。不具备隔离目录、真实连接、可观察关闭事件或所需授权时应记为未验证，而不是通过。只有已获允许时才试发一条无害消息并核对回执；不能自动发送提示。
