# Open Agent Bridge v2.3.0 & fastsh v1.5.7 交接文档（Handoff）

> **历史记录。** 写于 v2.3.0 开发期间；v2.3.0 和 v2.4.0 均已发布，不要当作待办执行。现状见 [架构](../architecture.md)。

本文档记录截至当前断点已完成并独立复审通过的基线、剩余未完成批次的精确实施清单，以及 `fastsh v1.5.7` 统一发版的剩余阻塞项，供下一会话直接接手推进。

---

## 1. 仓库、分支与已交付基线

- **OAB 仓库**：`ds0chic/open-agent-bridge-omp`
- **远端开发分支**：`dev/oab-v2.3.0`（说明：远端已存在 `refs/heads/dev/oab-v2.2.0-dev.1` 与 `refs/heads/dev/oab-v2-reliability-20261214`，按 Git ref 命名空间规则无法再创建裸 `dev` 分支，故统一推送至 `dev/oab-v2.3.0`）
- **本地隔离工作树**：`C:\Users\zhangsj\.open-agent-bridge\worktrees\v2.3.0`（本地分支 `release/v2.3.0`，基于 tag `v2.2.1` `a56fe0ed108747e2e29b306d231f0002f23988ad`）

### Batch 1 — 消息可靠性、跨机幂等、身份隔离、Windows 文件锁与 Schema v5（已提交 & 复审通过）
- **Commit**：`63c1df69d64c11eb1d1a85b7c1cb02ee804131dc`（26 files, +1860/-267）
- **核心改动**：
  - 显式 `ChannelDeliveryState::Unknown`（`backend/crates/oab-protocol/src/compat.rs`）；`backend/crates/oab-store/src/receipts.rs` 双向兼容旧版 `Failed(delivery_unknown:...)` 与 `Unknown` 的相同重报，避免误拒。
  - Schema `v4 -> v5`（`backend/crates/oab-store/src/schema_v5.sql`、`migration.rs`）：触发器覆盖 `'unknown'` 与 `_oabPeerReplyPending` 保护；新增 `oab_client_requests.created_at` 与 `idx_client_requests_created_at`、表 `oab_conversation_controls`、索引 `idx_messages_conv_created`；`online_backup` 校验已有 `.v4.bak` 有效时不覆盖，改写带时间戳 sibling 备份。
  - 跨机 `send_to_remote_peer` 与 `reply_to_remote_peer` 先落盘 outbox 再投递（`oab-server/src/state.rs`、`oab-store/src/requests.rs`、`state/message_status.rs`）；回包丢失记 `Unknown`，重放只查原键不换键补发；面板 `frontend/src/delivery.rs` 跨机同样携带 `X-OAB-Client-Message-Id`。
  - Tailscale Peer 固定节点身份与端点、`ActiveListener` 持有 `JoinHandle<()>` 优雅停止、本机 IP 消失立即停监听并清缓存（`tailscale.rs`、`routes_peer.rs`）。
  - 兼容接口 `resolve_compat_scope` 按已验证身份隔离，无身份旧客户端限权 `"global"`（`routes_compat.rs`）。
  - Windows 私有文件使用 `FILE_SHARE_READ | FILE_SHARE_DELETE`、原子替换重试及替换后重设所有者 DACL；`oab up` 校验二进制摘要，拒绝静默替换（`oab-sys`、`oab-connectors/src/config_edit.rs`、`oab-cli/src/hub.rs`）。
- **验证**：`cargo test --locked --workspace --manifest-path backend/Cargo.toml --no-fail-fast` PASS；`cargo test --locked --manifest-path frontend/Cargo.toml` 51/51 PASS；`mdkj-gpt-6.3-astra` 独立复审提出的 `receipts.rs` 对称性问题已修并复测通过。

### Batch 2 — 会话活动解耦、Antigravity 过滤、显式多轮与 MCP 工具收敛（已提交 & 复审通过）
- **Commit**：`deea0b0460258299486ede4b50d83773062e3e3b`（22 files, +1907/-261）
- **核心改动**：
  - 分离「有活动、可投递、已送达」（`state/lifecycle.rs`、`routes_mcp.rs`、`ws_hub.rs`、`routes_peer.rs`）：可信活动刷新空闲时间、失败/未知不刷活；仍在线的休眠会话点对点发信/回信自动唤醒（不拉起已关闭桌面进程）；广播默认跳过休眠（支持 `includeIdle`）；远端可展示有权限的休眠会话（`healable: false`）；WS `"hello"` 仅 `client == "omp"` 路由给 `omp`。
  - Antigravity 顶层会话过滤（`oab-cli/src/antigravity.rs`、`oab-connectors/src/antigravity.rs`）：支持 payload 字段及 `transcript.jsonl` 首行有界读取拒收 `SYSTEM_SDK`，不按 `egm-*` 猜测、不把 `Stop` 当关闭，每 PID 锁文件防并发写竞争。
  - `oab-connectors/src/prompt.rs` 在投递消息中标明接收方自己的 `fromAgentId`。
  - `oab-cli/src/mcp_stdio/{socket.rs,mcp_stdio.rs}` 绑定变更在原 WS 原地 `identify`/`identify_sessions` 不重连；移除幽灵工具名 `"ask"`。
  - 显式开启多轮对话（`oab-protocol`、`oab-store/src/controls.rs`、`oab-server`）：`multiTurn`/`maxTurns`、每 `(identity, conversation_id)` 滑动窗口限频、`maxTurns` 自动暂停（HTTP 409）、`POST /api/v1/conversations/{id}/pause` & `resume`；旧客户端保持一问一答。
  - MCP 工具表收敛为 10 个核心工具（`hub_status`、`list_peers`、`find_sessions`、`send`、`reply`、`channel_inbox`、`message_status`、`resend_message`、`manage_session`、`heal_session`）；保留旧别名兼容但禁用 MCP 侧 `manage_connectors(action="setup")`；找不到目标时仅返回当前身份可见的最多 10 个在线候选。
- **验证**：`cargo test --locked --workspace` 全绿；`python -I -S -B scripts/test_plugin_packages.py` PASS；`node --test connectors/omp/agent-bridge.test.mjs` PASS；`mdkj-gpt-6.3-astra` 独立复审结果 `PASS`。

> **断点注记**：Batch 3 原计划在 `deea0b0` 基础上推进，但两个实现子代理遭遇 429 配额上限中断；已回退当时未改完的 4 个文件（`dsh.rs`、`lib.rs`、`omp.rs`、`connectors/opencode/agent-bridge.ts`），保证推送至 `dev/oab-v2.3.0` 的基线完整可编译、全绿通过。

---

## 2. OAB `v2.3.0` 剩余实施清单

### Batch 3 — 超时、负载与适配器边界（#6、#9）
1. **3A（连接器 & CLI）**：
   - **Codex 统一总截止时间**：各段共用 `1500ms` 总截止时间（`mount_snapshot` 为 `1800ms`）。
   - **`mcp_stdio` Hub 切换重试边界**：仅重试确定未提交的请求；已发出但结果不明直接返回 `submission_unknown()`，不盲目重发。
   - **OpenCode 定向、防抖通知**：`connectors/opencode/agent-bridge.ts` 使用 120ms 防抖写入 `events/opencode-<pid>/notify`，并同步更新 `backend/crates/oab-cli/src/mcp_stdio/binding_events.rs` 做定向监听。
   - **抽出适配器边界（保留 Rust Hub / SQLite / DSH，不拆服务）**：在 `backend/crates/oab-connectors/src/lib.rs` 增加 `EndpointPresence`（`Verified | Gone | Unknown`）与 `HarnessConnector::{probe_endpoint, requires_exact_addressing, supports_surrogate}`（`DshConnector::requires_exact_addressing -> false`、`OmpConnector::supports_surrogate -> false`），并在 `oab-server/src/state.rs` 委托调用。
2. **3B（SQLite & 压测）**：
   - 利用 Batch 1 已建的 `oab_client_requests.created_at` 与 `idx_client_requests_created_at` 实现 `prune_expired_client_requests` 有保留期清理。
   - 补充 `session_identities_batch` 与 `submit_new_reply` 批量查询。
   - 用 `EXPLAIN QUERY PLAN` 验证 `idx_messages_conv_created` / `idx_client_requests_created_at` 命中，执行 500 并发/连续写压测决定是否需要队列调整。
3. **验收**：全量 Rust / Python / Node 测试 + 新代理（`mdkj-gpt-6.3-astra`）独立评审。

### Batch 4 — 移植 Rune 面板、CLI 收尾与升版 `2.3.0`（#10）
- **源码来源**：`C:\Users\zhangsj\.open-agent-bridge\repo\frontend`（本地分支 `feat/rune-panel` 未提交的新版 Rune 面板，**只读取复制，严禁修改 `repo/` 工作树**）。
  - 变更参考：修改 `Cargo.toml`、`Cargo.lock`、`src/{api_client,main,state,worker}.rs`、`src/ui/{connectors,conversations,mod,modals,sessions,theme}.rs`；删除 `src/ui/workspace.rs`；新增 `assets/`、`build.rs`、`src/ui/{app_state,chat,composer,inspector,overlays,palette,sidebar}.rs`。
- **移植与收尾要求**：
  1. **保留** Batch 1 的 `frontend/src/delivery.rs`（跨机 `X-OAB-Client-Message-Id`）。
  2. 移除 `ui/connectors.rs` 里的 `setup_desktop`，遵守 `v2.2.1` 只允许写明确项目路径的限制。
  3. 按 `hub.changed` 变更范围刷新；不在 UI 中将 Online / Sleeping / Unknown / Disconnected / Unbridged 混成单一状态。
  4. `ui/sessions.rs` 展示 `#short_id`，并接入 Batch 2 的会话暂停/恢复接口。
  5. **CLI 收尾**：`setup all` 区分未安装跳过与真实失败；`send` / `wake` 默认人类可读输出并保留 `--json`；`launch.rs` 启动锁由对应启动请求在有界验证窗口（`VERIFY_WINDOW`）后释放，不阻塞后续启动也不误杀交互进程。
  6. 升版到 `2.3.0` 并更新 `backend/Cargo.lock` 与 `frontend/Cargo.lock`。
- **验收**：前后端全量测试 + Rune `oab-panel.exe` release 构建 + 新代理（`mdkj-gpt-6.3-astra`）独立评审。

### Windows 验收演练、3 视角 EGM 终审与发版 `v2.3.0`
1. **备用端口合成演练**（使用 `14991`/`14992` 与临时目录，严禁碰 `4999`）：验证断线重启不重投、同键异义拒绝、跨身份不可见、旧客户端兼容、长对话自动/手动暂停、Hub 热切不串会话。
2. **DB `v4 -> v5` 迁移与恢复演练**：使用已校验的 `v2.2.1` 参考包 `C:\Users\zhangsj\.gemini\antigravity\brain\1e9c4c9b-f596-4898-b3ac-0ad361c0df36\scratch\v2.2.1-ref\`，验证旧版二进制拒绝直读 `v5` 库、`.v4.bak` 备份不被二次失败覆盖、从备份恢复成功。
3. **3 视角 EGM 终审**：完工后开 3 个未参与实现的新代理按 `egm-zoom-out`、`egm-codebase-details`、`egm-design` 终审 `v2.2.1..HEAD`，有阻塞项修后再复审。
4. **打包发版**：按 `v2.2.1` 目录结构打 full zip / backend zip / 旧 `egui` 回退包 `legacy-panel.zip` + `SHA256SUMS.txt`，推送 `release/v2.3.0`、打 tag `v2.3.0` 并发布 GitHub Release。

---

## 3. `fastsh v1.5.7` 统一发版交接（`ds0chic/fastsh`）

- **固定源码**：`SOURCE_SHA=4e54ad8446fcd043c740d18a0804cd5877c9c786`、`SOURCE_TREE=68bec9cf9034fbeec365759b05bd736adaff5bbb`、`SHIM_TREE=2a9b9f7816b18e24dccfef5f63411fcea5401006`（分支 `release-source/fastsh-v1.5.7`）。
- **目标**：发布统一正式 Release `v1.5.7`，含 6 端独立 CLI + Windows x64 Desktop + 5 端 CLI+Shim（Win x64/ARM64、Linux x64/ARM64、macOS ARM64；Intel Mac 保留直连 CLI）。
- **已就绪产物（10/12）**：
  - 独立 CLI（6/6）：
    - Run `50259434110`：`fastsh-windows-amd64`（job `155014134768`, attempt 1）、`fastsh-windows-arm64`（job `155014135172`, attempt 1）
    - Run `50259439285`：`fastsh-linux-x86_64`、`fastsh-linux-arm64`、`fastsh-macos-x86_64`、`fastsh-macos-arm64`（job `155037452238`, **attempt 3**）
  - Windows x64 Desktop（1/1）：Run `50262283984`（`qa/fastsh-v1.5.7-desktop-cli-exitfix-20261218`），产物 `v157-input-desktop`（10.43 MB）
  - CLI+Shim（3/5）：Run `50261914684`（`qa/fastsh-v1.5.7-shim-bundles-20261218`），产物 `v157-with-shim-windows-x86_64`、`v157-with-shim-linux-x86_64`、`v157-with-shim-linux-arm64`
- **剩余 2 端 Shim 与修复方法**：
  - 缺失：`v157-with-shim-windows-arm64`、`v157-with-shim-macos-arm64`。
  - 补跑分支 `qa/fastsh-v1.5.7-shim-missing-20261218`（run `50271690305`）已修 `select_cli.py`（支持 `CLI_RUN_ATTEMPT`）与 WinARM64 `powershell.exe -Command "1"` 预热，但 workflow 写错了 `actions/download-artifact` 的 commit SHA。
  - **精确修复**：将 `qa/fastsh-v1.5.7-shim-missing-20261218` 上 `.github/workflows/fastsh-with-shim-v157.yml` 中的 `actions/download-artifact@fa0a91b85d4f404e4445949e8be79b52701b5840` 改为 `actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333`（本地脚本 `C:\Users\zhangsj\.gemini\antigravity\brain\1e9c4c9b-f596-4898-b3ac-0ad361c0df36\scratch\trigger_fastsh_shim.ps1` 第 110 行同理）。
  - `macos-15` 在 run `50271690305` 因 GitHub 托管 runner 容量被取消；修好 SHA 重跑后若再次未拿到 `macos-15` 可单独重试该 job。
  - 全部 12 份产物齐备后：校验 SHA-256 及各 `with-shim` 包内 `engine/fastsh` 与对应独立 CLI 二进制逐字节一致，再统一发布 `v1.5.7` Release（tag 指向 `4e54ad8446fcd043c740d18a0804cd5877c9c786`）。

---

## 4. 环境护栏与已踩坑记录

- **严禁触碰**：端口 `4999`（日常 `oab-server.exe`）、`C:\Users\zhangsj\AppData\Local\open-agent-bridge\bin`、`C:\Users\zhangsj\.open-agent-bridge\profiles`、`C:\Users\zhangsj\.open-agent-bridge\repo`（`feat/rune-panel` 工作树）、`~/.gemini/config/config.json`。
- **SQLite 索引**：`CREATE INDEX` 不能包含 `rowid`，必须写 `(conversation_id, created_at)`。
- **跨机回信 pending 保护**：`insert_message_with_pending_peer_reply` 必须在 `INSERT` 时原子写入 `_oabPeerReplyPending`，否则 `oab_message_added` 触发器会提前清除 `channel_pending`。
- **Windows `cmd.exe` 环境变量**：设置 `CARGO_TARGET_DIR` 需写 `set "CARGO_TARGET_DIR=..."&&`，避免尾随空格混入路径。
- **模型选择**：`mdkj-gpt-6.2-sol` 在 Batch 1 出现过两次文件改坏，建议编码使用原生/可靠模型，独立只读复审继续使用 `mdkj-gpt-6.3-astra`。
