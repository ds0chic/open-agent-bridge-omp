# OAB 面板

默认构建使用 Rune，保留 egui 后备界面。两者使用相同的 Hub API、自检、消息确认与重试逻辑，不需要升级数据库或重新配置连接器。

从仓库根目录构建：
```sh
cargo build --locked --release --manifest-path frontend/Cargo.toml
```

需要退回 egui 时，在另一输出目录构建，避免覆盖现有程序：
```sh
cargo build --locked --release --manifest-path frontend/Cargo.toml --no-default-features --features legacy-ui --target-dir target/panel-egui
```

两种构建保留原参数，包括 `--backend-url`、`--profile`、`--port`、`--identity`、`--theme`、`--view`、`--screenshot-out` 和 `--self-check`。自检不会打开窗口。接入中心只向明确指定的项目写配置，不提供用户级或桌面写入；维护期间不会自动重发。

Rune、rune-kit 和 OpenCode 主题固定使用 [anomalyco/rune 的同一提交](https://github.com/anomalyco/rune/tree/2b2a6ba3bdb2e97d8cb89748b3139467c7a58e9b)。分发二进制前须按实际目标与功能收齐 Rune 的 MIT 许可、第三方声明以及 Inter 和 IBM Plex Mono 的字体许可。
