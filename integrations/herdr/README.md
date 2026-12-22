# Herdr 集成（Colby 层）

本机 Herdr 桌面版与 Open Agent Bridge（OAB）配合使用的界面和中继。安装脚本只写配置和复制文件，不启动客户端、Hub 或中继。

## 内容

| 路径 | 作用 |
| --- | --- |
| `mods/colby-tabs` | 标签栏。放不下的标签在两侧显示数量（`‹ 2`、`3 ›`），点开是列表。确认「全部关闭」后，`hc server stop` 先停放会话，脚本再结束残留 core、所有 `omp.exe`、本机 relay 及其传输子进程，最后关闭 Herdr。共享 Hub 不在关闭名单内。日志在 `%TEMP%\herdr-close-all.log`。 |
| `mods/colby-side` | Sheet 侧栏。Space 用官方标记和菜单；Agents 保留 Pinned、状态 → Space → Tab → 终端与 peek。侧栏底部监视 OAB，异常时显示 `N bridge`，并负责中继和角色协调。 |
| `mods/colby-pane`、`mods/colby-pane-name` | Sheet pane 标题、悬停操作、双击重命名。 |
| `mods/files-plus`、`mods/preview-plus` | 右侧栏共用一个 Files stack，保留文件树、Markdown/图片预览和已开预览复用。 |
| `layouts/colby.json` | 从 v0.1.21 的 `main` 派生；保留 sheet 布局选项和官方 Changes。 |
| `herdr-bridge/` | `relay.py` 随 herdr-core 运行 `bridge.py`（127.0.0.1:47000）及到 VPS 的 `ssh -R` 隧道。启动时只检查一次本机 Hub，不负责持续拉起或关闭它。 |

`colby` 不再显示底部状态行。跨 Tab 拖放 pane（悬停 Tab 切过去再放下；放到 Tab 栏空白处新建 Tab）靠原生补丁，见下面的“前提”。标签栏正常但不能跨 Tab 拖放时，查 `~/.config/herdr-app/gpui-kit.d.ts`（每次启动重写）里有没有 `PaneDropTab`：没有，就是当前运行的 Herdr 没打补丁。独立的 `colby-tabs` 保留自己的标签栏交互，不会被新版官方 `sheet-tabs` 替换。

## 前提

- **打过补丁的** Herdr 桌面版 v0.1.21：以 [官方 App v0.1.21](https://github.com/herdrdev/herdr-app/releases/tag/v0.1.21) 的提交 `4e6c8b3b3a146925aeae9069d4c06d328c2c44a1` 为基线，在独立的 Herdr App 源码检出中应用 `git am <本目录>/patches/*.patch` 后构建。补丁提供 `herdr-ui` 模块。官方二进制没有该模块，`colby-tabs` 会改用自带的空实现 `herdr-ui.js`：标签栏照常可用，只是不能跨 Tab 拖放 pane。未启用上游发布配置的常规源码构建，不会自动更新 App 或 Core。
- 兼容同代协议及所需方法的 herdr-core（`%LOCALAPPDATA%\Programs\herdr-core\hc.exe`）。Herdr App v0.1.21 声明的最低 Core 版本为 v0.1.11；应用补丁不会安装或升级 Core。
- PATH 中的 PowerShell 7（`pwsh.exe`，不回退到 Windows PowerShell 5.1），供「全部关闭」使用。
- 准备同一次 Windows OAB V4 构建的 `dist/bin/oab.exe` 和 `dist/bin/oab-server.exe`（可从匹配的 GitHub 构建产物解包）。安装脚本不会构建后端，也不需要 Panel。
- 使用 relay 时需要：Windows Python 3（带 `pythonw.exe`），以及能免密登录 VPS 的 SSH 私钥。

## 安装

在本目录运行。只装界面可省略 `-Vps`；已有 relay 不会随之改写。使用中继时，请将 `-Vps` 替换为自己的 SSH 目标。

```powershell
./install.ps1 -Vps user@example.invalid -OabProfile dev -OabPort 5002
```

- `-OabProfile` 和 `-OabPort` 应与目标 Hub 一致。已有配置会沿用原端口（包括旧键 `port`），无配置时才使用 `default` 和 `4999`。首次改用非默认 profile 必须明确指定端口。配置冲突会停止安装，请核对后显式传参。
- 安装脚本支持 Windows PowerShell 5.1，读取旧版带 BOM 的 JSON，用无 BOM 的 UTF-8 写回。保留自定义键、嵌套设置和启动器，补全缺失的 `terminalSocket`、启动器及旧版生成的 Codex 命令。Codex 使用 `oab wrap codex`，工作目录由终端设置，首条角色提示在 `--` 后传递。
- 可用 `-BinDir` 指定匹配的 OAB 二进制目录。可用 `-CcrScript` 指定 Claude 启动脚本；未配置时默认用 `ccr code`。
- 同名 mod 会被替换；删除由 `colby-side` 取代的 `colby-agents`、`colby-spaces`、`colby-workspace-status`，保留它们在 `data/` 里的数据。

装完后完全重启 Herdr，选择 `colby` 布局。

## 本机配置与维护

- `~/.config/herdr-app/bridge-alerts.json`：`profile`、`oabPort`、告警阈值、`terminalSocket`、`launchers`。
- `~/herdr-bridge/relay.json`：`profile`、`oabPort`、`vps`、`key`、`oab`（示例见 `herdr-bridge/relay.example.json`）。可用可选字段 `pythonw` 指定本地 `pythonw.exe` 的绝对路径；重装不会覆盖它。未指定时优先沿用原 3.13 用户安装；否则安装时查找 PATH 上的本地解释器，跳过 Microsoft Store 别名。
- 中继直连本机 Hub，绕过系统代理。仅在明确拒绝连接时，调用同目录的 `oab up --no-migrate` 一次，并核对返回的 profile 和端口。维护中、超时、端口被占用或无法保证 Hub 独立于窗口时，不强行接管。请检查 `relay.log`、`registry.log` 和对应 profile 的 Hub 日志。
- 旧版数据库首次迁移需另行安排停机，停止旧 Hub 后手动执行对应 profile 的 `oab up`。中继不会代为迁移。
- `accepted` 仅表示接收端已接手。`native_inserted` 才表示已进入原生会话，不代表已展示或已回复。结果未知时请先核对回执，不要重复发送。

## 验证

```powershell
Get-ChildItem mods -Directory | ForEach-Object { herdr-app check $_.FullName }
node --experimental-vm-modules --test (Get-ChildItem mods -Recurse -Filter '*.test.mjs').FullName
python -B -m unittest discover -s herdr-bridge -p test_relay.py
powershell.exe -NoProfile -NonInteractive -File .\test-install.ps1
```

Python 用合成配置，不读取现有 `relay.json`。`test-install.ps1` 只在临时目录用空文件替代 OAB 程序，检查安装、重复安装、无 BOM 输出、旧配置与关闭名单，最后清理临时目录。它不启动 Herdr 或 Hub，也不操作真实进程。

## 同步源码

本机实际运行的是 `~/.config/herdr-app/mods` 和 `~/herdr-bridge`。在本机改完后，把改动同步回本目录再提交；mod 的 `gpui-kit.d.ts`、`jsconfig.json` 由 Herdr 生成，不入库。
