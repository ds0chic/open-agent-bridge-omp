# OAB 面板

面板用 Rune 构建。

从仓库根目录构建：
```sh
cargo build --locked --release --manifest-path frontend/Cargo.toml
```

可用参数包括 `--backend-url`、`--profile`、`--port`、`--identity`、`--theme`、`--view`、`--screenshot-out` 和 `--self-check`。自检不会打开窗口。接入中心只向明确指定的项目写配置，不提供用户级或桌面写入；维护期间不会自动重发。

打开一个对话后，标题栏「归档」旁的「暂停」会停止该对话的消息收发，「取消暂停」恢复并重新计算自动往返轮数。对话列表和对话顶部会标明是人工暂停还是达到轮数上限；人工暂停期间面板不能在该对话中发送、回复或重发，达到上限时仍可发送。Hub 不提供暂停状态时，面板不显示这些操作。

Rune、rune-kit 和 OpenCode 主题固定使用 [anomalyco/rune 的同一提交](https://github.com/anomalyco/rune/tree/2b2a6ba3bdb2e97d8cb89748b3139467c7a58e9b)。分发二进制前须按实际目标与功能收齐 Rune 的 MIT 许可、第三方声明以及 Inter 和 IBM Plex Mono 的字体许可。
