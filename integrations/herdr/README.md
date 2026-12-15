# Herdr 集成（Colby 层）

本机 Herdr 桌面版上与 open-agent-bridge 配合使用的界面和后台。装到另一台 Windows 机器后可以直接用。

## 内容

| 路径 | 作用 |
| --- | --- |
| `mods/colby-tabs` | 标签栏。右上角「全部关闭」按钮（确认后运行 `close-all.ps1`，无可见窗口）：脚本先脱离窗口单独运行，先关闭 Herdr 窗口（窗口开着会立刻重启 core 并恢复全部 OMP），再 `hc server stop`（会话停放，下次启动恢复 OMP），然后结束残留 core、全部 `omp.exe`、relay 及 OAB registry(4999)，复查到清空为止。日志在 `%TEMP%\herdr-close-all.log`。 |
| `mods/colby-side` | Sheet 侧栏。Space 用官方标记和菜单；Agents 保留 Pinned、状态 → Space → Tab → 终端与 peek。侧栏底部监视 OAB registry，异常时显示 `N bridge`，并负责中继和角色协调。 |
| `mods/colby-pane`、`mods/colby-pane-name` | Sheet pane 标题、悬停操作、双击重命名。 |
| `mods/files-plus`、`mods/preview-plus` | 右侧栏共用一个 Files stack，保留文件树、Markdown/图片预览和已开预览复用。 |
| `layouts/colby.json` | 从 v0.1.20 的 `main` 派生；保留 sheet 布局选项和官方 Changes。 |
| `herdr-bridge/` | `relay.py`：随 herdr-core 运行 `bridge.py`（127.0.0.1:47000）、到 VPS 的 `ssh -R` 隧道，并保持 OAB registry(4999) 在线。 |

`colby` 不再显示底部状态行。跨 Tab 拖放 pane（悬停 Tab 切过去再放下；放到 Tab 栏空白处新建 Tab）靠原生补丁，见下面的“前提”。

## 前提

- **打过补丁的** Herdr 桌面版 v0.1.20：在官方 herdr-app 的 `v0.1.20`（提交 `4db83ff`）上应用 `patches/` 里的补丁后构建（提供 `herdr-ui` 模块）：`git am <本目录>/patches/*.patch`。官方二进制上 `colby-tabs` 会报找不到 `herdr-ui`，Tab 栏无法加载。源码构建的应用不会自动更新（app 和 herdr-core 都不会）。
- 兼容的 herdr-core（`%LOCALAPPDATA%\Programs\herdr-core\hc.exe`）。
- PowerShell 7（`pwsh.exe`），供「全部关闭」使用。
- 本仓库已编译：在仓库根目录运行 `pnpm install`、`pnpm build`。
- 使用 relay 时需要：Python 3.13 用户安装（`%LOCALAPPDATA%\Programs\Python\Python313\pythonw.exe`，见 `mods/colby-side/bridge/relay.js`），以及能免密登录 VPS 的 SSH 私钥。

## 安装

在本目录运行：

```powershell
./install.ps1 -Vps root@<vps-ip> -CcrScript C:/path/to/ccr.ps1
```

- 同名 mod 会被替换；被 `colby-side` 取代的 `colby-agents`、`colby-spaces`、`colby-workspace-status` 会删除（它们在 `data/` 里的数据保留）。
- `bridge-alerts.json` 只补充缺少的 `terminalSocket` 和 `launchers`，已有的键保持不变。
- 不传 `-Vps` 时不安装 relay；传了则写入 `~/herdr-bridge/relay.json`（格式见 `herdr-bridge/relay.example.json`）。
- 不传 `-CcrScript` 时默认用 `ccr code`，已有 `launchers` 配置不变。

装完后完全重启 Herdr，选择 `colby` 布局。

## 本机配置位置

- `~/.config/herdr-app/bridge-alerts.json`：告警阈值，以及本机的 `terminalSocket`、`launchers`（顶层键整体替换 mod 默认值）。
- `~/herdr-bridge/relay.json`：`vps`、`key`、`oab`。

## 验证

```powershell
Get-ChildItem mods -Directory | ForEach-Object { herdr-app check $_.FullName }
node --experimental-vm-modules --test (Get-ChildItem mods -Recurse -Filter '*.test.mjs').FullName
# relay 测试读取旁边的 relay.json，所以在带示例配置的副本里跑
$copy = Join-Path $env:TEMP "herdr-relay-test-$(New-Guid)"
Copy-Item -Recurse herdr-bridge $copy
Copy-Item (Join-Path $copy 'relay.example.json') (Join-Path $copy 'relay.json')
python -m unittest discover -s $copy
```

## 维护

本机实际运行的是 `~/.config/herdr-app/mods` 和 `~/herdr-bridge`。在本机改完后，把改动同步回本目录再提交；mod 的 `gpui-kit.d.ts`、`jsconfig.json` 由 Herdr 生成，不入库。
