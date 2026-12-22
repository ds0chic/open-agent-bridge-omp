# SQLite V4：首次迁移与离线恢复

**首次从 V2/V3 迁移必须安排停机。** 先停旧 Hub、暂停会自动拉起 Hub 的客户端，并确认没有其他写入者。核对 profile、实际数据库路径和端口。不要只凭文件名推断版本：原来的 `registry-v2.sqlite` 可以原地升级为 V4。默认位置和旧位置均存在库时，先确认应该保留哪一份，不能直接拼接两套数据。

## 首次打开

- `BridgeStore::open` 在打开 SQLite 之前取得规范化数据库路径对应的 OS 写锁，直到连接关闭后才释放。锁文件常驻，不要手工删除。
- 非空旧库先通过 SQLite Backup API 连同已提交的 WAL 页生成 `<db>.v<旧版本>.bak`。使用同目录临时文件，确认版本及 `quick_check`，再替换同版本旧备份。首次创建空库没有旧数据可备份。V4 后续排空备份是独立的 `<db>.v4.bak`。
- 一个 `BEGIN IMMEDIATE` 事务重建视图、触发器、会话头、待回复表及 ACK 去重索引，最后提交 `PRAGMA user_version=4`。原消息、ACK、元数据和已读标记不按新键删重。历史冲突保留，精确重试比对参与者、状态、尝试次数和凭证。带 `_oabExpiryV1` 的行只影响到期待办，不作为投递回执。
- 提交前出错，原 schema 仍有效；提交后即使还没有新消息，也不能启动只支持旧 schema 的二进制。遇到更高或不可读的版本，一律停止，不猜测、不自动降级。后续兼容 V4 热切换使用相同的现库，而非自动恢复备份。

## Schema 5 → 6（2.3.0 / 2.4.0 之后的版本）

`oab_conversation_controls` 新增 `pause_reason`：`person`（人暂停）、`limit`（轮次上限）或 `NULL`（未暂停，或旧版没有记录原因）。迁移只加这一列，并把旧库中 `paused=1`、`multi_turn=1` 且 `turn_count>=max_turns` 的行标为 `limit`，新任务可以解开（人恰好在用满轮次时手动暂停的会话无法区分，也会这样处理）；其他已暂停的行保持 `NULL`，按人的暂停处理，要由人恢复。

过程与首次迁移相同：持有写锁，先写出并核对 `<db>.v5.bak`（已有有效备份时另写 `<db>.v5.<时间戳>.bak`），再在一个事务内改表并提交 `user_version=6`。只有手动执行的 `oab up` 会迁移：`--no-migrate`、客户端自动启动，以及直接启动 `oab-server`（DSH 插件即如此）都会拒绝旧库、不作改动，并给出要执行的命令；`oab upgrade-hub` 也不能跨 schema 切换。更早的库会先补齐到 schema 5 并重建索引；schema 5 的库只做这一步。备份中途被强行终止时，原库不变，留下的临时文件 `.oab-backup-<db>.*` 由下一次迁移在持有写锁后清除。命令见 [Hub 升级说明](../../../docs/hub-upgrade.md#from-230-or-240-database-schema-5--6)。

## 明确要返回旧版时

恢复时间点以备份为准。**备份之后的消息、ACK 和会话修改不会出现在旧库里**；先确认可接受这个差异。下面使用 SQLite 命令行工具，路径替换成实际绝对路径。也可以使用 SQLite 的 Restore API 执行同一操作。

1. 停止对应 profile 的所有 Hub 和会自动启动它的客户端。确认端口、profile 及数据库写锁均已释放。不要在运行中的库上替换文件。
2. 只读打开选定的备份（如 `.v2.bak`、`.v3.bak` 或 `.v5.bak`），执行 `PRAGMA user_version;` 和 `PRAGMA quick_check;`，应分别得到旧二进制支持的版本及 `ok`。核对关键会话和消息。若该备份旁有活动的 WAL/SHM/journal，先关闭占用该备份的连接并检查完整性。
3. 用 `sqlite3 "全新临时路径.sqlite"` 打开同目录下**全新**的临时库，然后执行：

   ```text
   .bail on
   .restore '已核实的备份绝对路径'
   PRAGMA user_version;
   PRAGMA quick_check;
   PRAGMA journal_mode=WAL;
   PRAGMA wal_checkpoint(TRUNCATE);
   .quit
   ```

   确认没有任何错误，版本与备份相同、完整性为 `ok`，journal 模式为 `wal`，checkpoint 没有忙碌或剩余页。退出后临时库不应依赖尚未合并的 WAL。
4. 保持离线，将当前库及其同名 `-wal`、`-shm`、`-journal`（如有）**整组另存**，不要删除，也不要把这些侧文件混入恢复后的库。保留写锁文件。确认原位置已空，再将验证通过的临时库移到原数据库路径。若中途失败，先恢复完整的原文件组，不要启动 Hub。
5. 仅用匹配该 schema 的原版本及其配置启动，核对 profile、身份、会话及最后几条消息。旧 V3 的私有运行配置不属于 SQLite 备份；如原环境还需要它，必须另行保留。V4 不会为旧程序重建其私有部署记录。

测试入口：在仓库根目录运行 `cargo test --locked --offline --manifest-path backend/Cargo.toml -p oab-store --lib`。合成夹具验证在线备份、显式 Restore API、迁移故障回滚和回执一致性；不替代 Windows 真实进程切换验收。
