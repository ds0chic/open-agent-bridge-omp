# Herdr 集成（Colby 层）

本机 Herdr 桌面版上与 open-agent-bridge 配合使用的界面和后台。装到另一台 Windows 机器后可以直接用。

## 内容

| 路径 | 作用 |
| --- | --- |
| `mods/colby-tabs` | 标签栏。右上角「全部关闭」按钮（确认后运行 `close-all.ps1`，无可见窗口）：`hc server stop`（会话停放，下次启动恢复 OMP），再结束残留 core、全部 `omp.exe`、relay 及 OAB registry(4999)，最后关闭 Herdr。日志在 `%TEMP%\herdr-close-all.log`。 |
| `mods/colby-workspace-status` | 状态栏。监视 OAB registry，有问题时显示 `N bridge` 并弹提示；启动 relay；按 `bridge-topology.json` 协调角色终端。 |
| `mods/colby-agents`、`colby-spaces`、`colby-pane`、`colby-pane-name` | 侧栏、Space、pane 头的定制版。 |
| `mods/files-plus`、`mods/preview-plus` | 文件树与 Markdown/图片预览。 |
| `layouts/colby.json` | 使用以上 mod 的布局。 |
| `herdr-bridge/` | `relay.py`：随 herdr-core 运行 `bridge.py`（127.0.0.1:47000）、到 VPS 的 `ssh -R` 隧道，并保持 OAB registry(4999) 在线。 |

Topology 页面已于 2026-12-02 移除。

## 前提

- Herdr 桌面版与 herdr-core（`%LOCALAPPDATA%\Programs\herdr-core\hc.exe`）。
- PowerShell 7（`pwsh.exe`），供「全部关闭」使用。
- 本仓库已编译：在仓库根目录运行 `pnpm install`、`pnpm build`。
- 使用 relay 时需要：Python 3.13 用户安装（`%LOCALAPPDATA%\Programs\Python\Python313\pythonw.exe`，路径写在 `colby-workspace-status/relay.js`），以及能免密登录 VPS 的 SSH 私钥。

## 安装

在本目录运行：

```powershell
./install.ps1 -Vps root@<vps-ip> -CcrScript C:/path/to/ccr.ps1
```

- 同名 mod 会被替换，`~/.config/herdr-app` 里的其他内容不动。
- `bridge-alerts.json` 只补充缺少的 `terminalSocket` 和 `launchers`，已有的键保持不变。
- 不传 `-Vps` 时不安装 relay；传了则写入 `~/herdr-bridge/relay.json`（格式见 `herdr-bridge/relay.example.json`）。
- 不传 `-CcrScript` 时 Claude 角色直接用 `node dist/cli/index.js claude` 启动。

装完后完全重启 Herdr，选择 `colby` 布局。

## 本机配置位置

- `~/.config/herdr-app/bridge-alerts.json`：告警阈值，以及本机的 `terminalSocket`、`launchers`（顶层键整体替换 mod 默认值）。
- `~/herdr-bridge/relay.json`：`vps`、`key`、`oab`。

## 验证

```powershell
herdr-app check mods/colby-tabs
cd mods/colby-tabs; node --experimental-vm-modules --test view.test.mjs
cd ../colby-workspace-status; node --experimental-vm-modules --test bridge.test.mjs claims.test.mjs classify.test.mjs
cd ../../herdr-bridge; python -m unittest test_relay
```

## 维护

本机实际运行的是 `~/.config/herdr-app/mods` 和 `~/herdr-bridge`。在本机改完后，把改动同步回本目录再提交；mod 的 `gpui-kit.d.ts`、`jsconfig.json` 由 Herdr 生成，不入库。
