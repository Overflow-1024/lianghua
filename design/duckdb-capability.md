# DuckDB 生态在大规模数据上的能力边界（核查日期：2026-12-01）

核查对象：DuckDB 官方文档（docs 2.0 分支）、DuckLake 官方文档（stable = 1.1）、官方 release blog / release calendar。
版本基线：**DuckDB 2.0.0 LTS "Cinnamon Teal"（2026-10-21）**；DuckLake 1.0（2026-04-13）、**DuckLake 1.1（2026-10-21，需 DuckDB ≥ 2.0.0）**；Quack 首现于 1.5.3（2026-05），2.0.0 打磨版。

---

## 1. 原生表在什么规模会出问题

| 事实 | 官方原文 / 出处 |
|---|---|
| 单文件**无实际上限**，官方有 15 TB+ 的库在跑；代价是"连接要几秒、checkpoint 变慢" | Limits 页 "Size of Database Files"：<https://duckdb.org/docs/2.0/operations_manual/limits#size-of-database-files> |
| 大库的具体痛点：TPC-H SF1000 加几行后 checkpoint ≈ 5 秒；S3 单文件上限 5 TB；Linux 建议 XFS | Working with Huge Databases：<https://duckdb.org/docs/2.0/guides/performance/working_with_huge_databases> |
| **官方明确把"海量数据"导向 DuckLake**："For storing large amounts of data, consider using the DuckLake lakehouse format… it sidesteps the object-storage file-size limits and the slow whole-database checkpoints" | 同上页面 |
| 行组默认 122,880 行，可在 ATTACH 时用 `ROW_GROUP_SIZE` 改（默认 block 262144） | Storage 页 "Row Groups" + ATTACH 选项表：<https://duckdb.org/docs/2.0/internals/storage>、<https://duckdb.org/docs/2.0/sql/statements/attach> |
| 内存上限 = **物理内存 80%**（且仅约束 buffer manager）；临时目录默认 90% 可用磁盘 | Limits 页 |
| 官方**没有**给"单表最大多少行/多少 GB"的数字红线；只给"checkpoint 会慢"和"大数据请考虑 DuckLake" | 以上两页 |

**结论**：20 GB 级、1670 万行，对原生表是"小"的；官方没有任何 20GB 不可行的表述。真正的边界不是容量，而是 **checkpoint 成本 + 单写进程 + 删除垃圾**。

---

## 2. 删除/更新的代价、CHECKPOINT 语义、WAL 为何膨胀

- **UPDATE 在索引列/不可原地更新的列上被改写为 DELETE + INSERT**（宽表整行重写）：<https://duckdb.org/docs/2.0/sql/indexes#constraint-checking-in-update-statements>
- **删除只留"已删除行"标记，checkpoint 时"部分"回收**：需要**相邻行组里约 25% 的行被删**才会合并行组；`VACUUM` **不能**回收删除空间：<https://duckdb.org/docs/2.0/sql/statements/checkpoint#reclaiming-space>
- 单文件格式对回收空间有"固有局限"，彻底紧凑只能 `COPY FROM DATABASE` 重写到新库：<https://duckdb.org/docs/2.0/operations_manual/footprint_of_duckdb/reclaiming_space>
- **CHECKPOINT**：把 WAL 同步进数据文件；**存在任何运行中事务时默认 CHECKPOINT 会失败**；`FORCE CHECKPOINT` 自 **v1.4** 起改为"等锁"而非中止事务：<https://duckdb.org/docs/2.0/sql/statements/checkpoint>
- **自动 checkpoint 由 WAL 大小触发，默认 `checkpoint_threshold` = 16.0 MiB**；正常退出时 WAL 被删除，崩溃时靠 WAL 恢复：<https://duckdb.org/docs/2.0/configuration/overview>、<https://duckdb.org/docs/current/operations_manual/footprint_of_duckdb/files_created_by_duckdb>
- MVCC/WAL 原文：提交写 WAL → checkpoint 落盘 → 截断 WAL；**大事务会绕过 WAL 直接写新 block，回滚只把 block 标成 free（文件白长）**：<https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions>
- 2.0 新存储格式 v2.0.0：列元数据懒加载、行删除更紧凑、读取时更强的损坏校验：<https://duckdb.org/docs/2.0/internals/storage>

**4.7 GB WAL 的成因（按官方语义推断）**：阈值只有 16 MB，4.7 GB ≈ 阈值 300 倍，说明 checkpoint 长期没能完成——最可能是**有长事务/常驻读连接或另一个进程持锁**导致 CHECKPOINT 反复失败（"checkpoint 在有运行事务时会失败"），或进程被 kill 后 WAL 未被清理。这不是"数据量需要 4.7GB WAL"。

---

## 3. DuckLake 现状（1.1）

| 项 | 现状 | 出处 |
|---|---|---|
| 版本 | 1.0 = 2026-04-13；**1.1 = 2026-10-21**，需 DuckDB ≥ 2.0.0；1.0 向后兼容、迁移 opt-in（`AUTOMATIC_MIGRATION true`） | Release Calendar：<https://ducklake.select/release_calendar>；1.1 blog：<https://ducklake.select/2026/10/21/ducklake-11> |
| 约束 | **只支持 NOT NULL**；明确"不支持 PRIMARY KEY / FOREIGN KEY / UNIQUE / CHECK" | <https://ducklake.select/docs/stable/duckdb/advanced_features/constraints.html>、<https://ducklake.select/docs/stable/duckdb/introduction> |
| Upsert | 无 PK，靠 `MERGE INTO`；且**只允许一个 UPDATE/DELETE 动作** | <https://ducklake.select/docs/stable/duckdb/usage/upserting> |
| parquet 校验 | **文档中没有任何 CRC / 校验和 / verify 机制**（specification、maintenance、configuration 全无此功能） | specification 目录：<https://ducklake.select/docs/stable/specification/introduction> |
| 并发写 | 推荐：单客户端→DuckDB catalog（**但只允许一个进程 attach，除非全部 READ_ONLY**）；多本地客户端→SQLite（单写者 + 重试）；多用户→PostgreSQL（≥12）；DuckDB catalog 可经 Quack 共享（站点标 beta） | <https://ducklake.select/docs/stable/duckdb/usage/choosing_a_catalog_database> |
| 小文件 | `data_inlining_row_limit` **默认 10 行**（小批量写入直接进 catalog，不落 parquet）；`target_file_size` **默认 512 MiB**；`ducklake_merge_adjacent_files` 合并（含 tiered 策略、时间/大小过滤）；`CHECKPOINT` 内部会自动跑 merge + rewrite | <https://ducklake.select/docs/stable/duckdb/usage/configuration>、<https://ducklake.select/docs/stable/duckdb/maintenance/merge_adjacent_files> |
| 删除 | merge-on-read + delete file（或实验性 Puffin deletion vector），`rewrite_delete_threshold` 默认 0.95，用 `ducklake_rewrite_data_files` 重写 | <https://ducklake.select/docs/stable/duckdb/maintenance/rewrite_data_files> |
| 快照/时间旅行 | 每次提交=一个 snapshot；`AT (VERSION => n)` / `AT (TIMESTAMP => …)`；可整库按快照 attach；`expire_snapshots` 前数据不删 | <https://ducklake.select/docs/stable/duckdb/usage/time_travel>、<https://ducklake.select/docs/stable/duckdb/maintenance/recommended_maintenance> |

**DuckLake 是不是官方答案？是。** 官方两处直接表态：Huge Databases 页把大数据导向 DuckLake；DuckLake 文档把"数据放多文件而非单一大库"和"multiplayer DuckDB（多进程读写）"列为核心适用场景（<https://ducklake.select/docs/stable/>）。它的结构恰好就是"parquet 存数据 + SQL 库存元数据"——**即官方版的"自研 catalog"**。

---

## 4. DuckDB 2.0 / Quack

- **2.0.0 LTS 已发布（2026-10-21）**，支持到至少 2027-10；1.5 延长支持到 2027-03；1.4 支持到 2026-11-17：<https://duckdb.org/2026/10/21/announcing-duckdb-200.html>
- **Quack**：1.5.3（2026-05）预览，2.0.0 打磨；HTTP 协议、默认端口 9494、`CONNECT` 路由整个会话：<https://duckdb.org/docs/2.0/quack/overview>
- 并发文档：**原生格式的多进程写入只通过 Quack 支持**（转成 C/S）；否则多进程只能 READ_ONLY：<https://duckdb.org/docs/2.0/connect/concurrency>
- **但官方没把它说成已完工**：新闻稿原话 "The Quack protocol is still being refined as the team works toward full production readiness"：<https://ducklabs.com/press/duckdb-20>；DuckLake 首页把 "DuckDB + Quack" catalog 标为 **(beta)**。

**能否解决多进程写？** 能解决"锁冲突"，方式是**把所有写收敛到单一 server 进程**（不是多写者并行）。对本机场景足够，但别据此认为原生格式变成多写者数据库。

---

## 5. 官方对"原生表 vs parquet 分片"的立场

- **性能取舍（明确量化）**：TPC-H SF30 上 parquet 比原生表慢 1.1–4.1×（中位 2.8×）；**join 重、反复查同一数据集 → 先 load 进原生表**（原生有 HyperLogLog 统计，parquet 没有）；**磁盘吃紧 → 直接查 parquet**：<https://duckdb.org/docs/2.0/guides/performance/file_formats>
- **parquet 文件大小最佳区间：单文件 100 MB – 10 GB；行组 100K–1M 行**；行组 2048 行会让聚合慢 3.7×（这条直接对应"小文件/写放大"该往哪调）：同上页
- `read_parquet(glob)` / 目录递归 / `filename` 虚拟列 / hive 分区下推：<https://duckdb.org/docs/2.0/data/parquet/overview>
- `ATTACH ... (READ_ONLY)` 语义 + "关闭连接（Python `close()`）**不释放**文件锁"：<https://duckdb.org/docs/2.0/sql/statements/attach>
- **DuckLake 有 parquet CRC 吗？没有。** DuckDB 的 `COPY … (FORMAT parquet)` 参数表里不存在任何 checksum/CRC/verify 选项（只有 `USE_TMP_FILE` 这种原子替换保护）：<https://duckdb.org/docs/2.0/sql/statements/copy>。反而是**原生表在 2.0 格式里加强了损坏校验**。

---

## 6. ART / PRIMARY KEY 的内存代价

- ART 用于 PK/UNIQUE 与点查、高选择性（<0.1%）查询；**"ART 索引在创建期间必须能放进内存，索引放不下就别建"**；ART 是"数据的第二份副本"，会拖慢导入与更新：<https://duckdb.org/docs/2.0/sql/indexes>
- ART 与 zonemap 都持久化到磁盘；2.0 格式"宽表 + 大索引"打开更快、内存更省（懒加载列元数据）：同上 + <https://duckdb.org/docs/2.0/internals/storage>
- 官方**没有**给"每行多少字节"的数字。按 ART 常见实现量级粗估（非官方）：int64 键约 **30–80 B/行** → 1670 万行约 **0.5–1.5 GB**，上亿行约 **3–8 GB**；在 `memory_limit`=12.8 GB 的 16 GB 机器上，上亿行建 PK 已经接近危险区，而且建索引过程本身要额外内存。

---

## 7. 能力对照表

| 需求 | 原生表 | parquet 分片 + 自研清单 | DuckLake 1.1 | Quack（含 PG） |
|---|---|---|---|---|
| 1670 万行 / 20 GB 存得下 | ✅ 官方 15 TB 级 | ✅ | ✅ | ✅ |
| 上亿行 / 几十 GB | ⚠️ 可行但 checkpoint 变慢，官方导向 DuckLake | ✅ | ✅ | ⚠️ 单 server 吞吐 |
| 频繁 UPDATE/DELETE | ⚠️ 留删除标记，仅"相邻行组 25% 删除"才回收；UPDATE=DELETE+INSERT | ❌ 只能整分区重写 | ⚠️ merge-on-read + delete file，需 `rewrite_data_files` | ⚠️ 同原生 |
| PRIMARY KEY / UNIQUE | ✅ ART（须装进内存；写入变慢） | ❌ | ❌ 仅 NOT NULL | ✅（承载原生表时） |
| 多进程并发写 | ❌ 单写进程，其余只能 READ_ONLY | ⚠️ 自研锁/清单，正确性自负 | ✅ PG catalog；⚠️ DuckDB catalog 只允许单写进程 | ✅ 收敛到单 server，协议仍 beta |
| parquet 文件 CRC/校验 | n/a（原生格式 2.0 有更强损坏校验 ✅） | ❌ 无内建 | ❌ 无 | n/a |
| 小文件控制 | n/a | ⚠️ 需自研 compaction（官方建议单文件 100 MB–10 GB） | ✅ inlining(10 行) + 512 MiB target + merge_adjacent_files + CHECKPOINT | n/a |
| 快照 / 时间旅行 | ❌ | ⚠️ 只能靠目录/文件版本 | ✅ `AT (VERSION/TIMESTAMP)` | n/a |
| 全局统计/join 质量 | ✅ 含 HyperLogLog | ⚠️ 仅 zonemap/page index，join 重时慢 1.1–4.1× | ⚠️ catalog + 文件级统计（无索引） | ✅ |
| 16 GB 内存下 OOM 风险 | ⚠️ buffer manager 80% RAM + ART 常驻 | ✅ 流式扫描 | ✅ | ⚠️ server 侧同原生 |

---

## 8. 明确回答

### Q1：1670 万行 ~ 上亿行，原生表够用吗？

- **1670 万行：够用，而且当前 21 GB 是异常的。** 1670 万行 A 股日线（即使 60–80 列）正常应在 **2–6 GB**。21 GB + 4.7 GB WAL = 大量**删除垃圾 + 回滚留下的 free block + 未 checkpoint 的 WAL**。先做体检：`PRAGMA database_size;`、`SELECT * FROM duckdb_memory();`、社区扩展 `table_inspector` 的 `inspect_block_usage()/inspect_database()`（<https://duckdb.org/community_extensions/extensions/table_inspector>）。若 `free_blocks` 占比高 → `COPY FROM DATABASE` 重建一次就能瘦身到合理体积。
- **上亿行：物理上仍可跑**（官方 15 TB 级文件；TPC-H SF1000 只是 checkpoint ~5 秒），但你要接受：单写进程、checkpoint 抖动、删除不回收。**官方在"大数据"页面已明确把这种场景导向 DuckLake**——这不是"不支持"，而是"别用单文件扛"。

### Q2：当初弃用 DuckLake 的三条理由，今天还成立吗？

| 理由 | 1.1 现状 | 判定 |
|---|---|---|
| 拒绝 PRIMARY KEY / UNIQUE | 仍只支持 NOT NULL；PK/UNIQUE/FK/CHECK 全无（stable 文档原文） | **仍成立**（无缓解） |
| 没有 parquet CRC | 仍无任何校验和/verify 机制；DuckDB 的 parquet writer 也无 checksum 选项 | **仍成立**（只能靠 `RETURN_STATS` 记 row count + `parquet_metadata` 读 footer 做弱校验） |
| 每写一次生成新文件 | `data_inlining_row_limit` 默认 10 行（≤10 行写进 catalog 不落文件）；`target_file_size` 默认 512 MiB；`merge_adjacent_files` / `rewrite_data_files`；**`CHECKPOINT` 会自动做 merge + rewrite** | **大幅缓解，但没消失**：>10 行的小批量插入仍会落新文件，必须显式 `CALL ducklake_merge_adjacent_files(...)` 或 `CALL ducklake_checkpoint(...)` 定期维护 |

补充：第 3 条在 v0.x 时代（你弃用时的版本）确实成立；1.0/1.1 之后属于"**默认值 + 维护函数**"问题，不再是设计缺陷。

### Q3：parquet 该保留吗？保留到什么程度

**保留，但把"自研 catalog + 自维护 _files 清单 + read_parquet 拼视图"这一层去掉**——这正是 DuckLake 替你做的事，而且它有 snapshot、统计、并发协调、compaction。三层分工建议：

1. **留在 parquet（经 DuckLake 管理）**：`bars`（日线/分钟线的历史全量）、逐笔/快照、任何 append-only 且行数 >1000 万的事实表。理由：官方 parquet 单文件 100 MB–10 GB 最佳、行组 100K–1M；DuckLake `target_file_size` 512 MiB 正好落在这个区间。**绝不要**在 parquet 上做行级 UPDATE/DELETE —— 用"按 trade_date / symbol 分区 + 整分区替换"（drop partition）代替。
2. **回到原生表**：维度表与"小且要事务"的表——`symbols`、`trade_calendar`、复权因子、行业/概念成分、财报快照（每季几十万行）、策略参数、回测结果、任务状态。这些表天生需要 PK/UNIQUE，且总量 <1000 万行，ART 索引完全放得下（<0.5 GB）。
3. **热数据窗口回原生表**：最近 6–12 个月 bars（几百万行、<1 GB）放原生表，供 UI/选股低延迟点查；历史冷数据留在 DuckLake。

引擎与并发配置：
- **单机 16 GB、多进程（调度器 + API + notebook）**：catalog 用 **SQLite**（官方定位"多本地客户端"，单写者 + 自动重试）或 **PostgreSQL**；**不要再用 DuckDB 文件当 catalog**——官方明说 DuckDB catalog "只允许一个进程 attach，除非所有进程都 READ_ONLY"，这正是你现在**锁冲突的根因**。
- 若短期不想动架构：所有非写入进程一律 `ATTACH ... (READ_ONLY)`；写完立刻 `FORCE CHECKPOINT`（v1.4 起是等锁而非杀事务）；`SET checkpoint_threshold='1GB'` 别设太小；`SET preserve_insertion_order=false` 降低大导入 OOM；`memory_limit` 留出余量（80% 是上限不是目标）。
- **不要给 bars 建 PK**：ART 是第二份副本，且会让 UPDATE 变成 DELETE+INSERT（官方文档明写），对事实表是纯损失。

---

## 9. 参考链接汇总

- Limits：<https://duckdb.org/docs/2.0/operations_manual/limits>
- Working with Huge Databases：<https://duckdb.org/docs/2.0/guides/performance/working_with_huge_databases>
- CHECKPOINT：<https://duckdb.org/docs/2.0/sql/statements/checkpoint>
- Reclaiming Space：<https://duckdb.org/docs/2.0/operations_manual/footprint_of_duckdb/reclaiming_space>
- Storage / Row Groups / v2.0 格式：<https://duckdb.org/docs/2.0/internals/storage>
- Configuration（checkpoint_threshold=16 MiB）：<https://duckdb.org/docs/2.0/configuration/overview>
- Files Created（.wal）：<https://duckdb.org/docs/current/operations_manual/footprint_of_duckdb/files_created_by_duckdb>
- Indexes / ART 内存警告：<https://duckdb.org/docs/2.0/sql/indexes>
- File Formats（parquet vs 原生表量化）：<https://duckdb.org/docs/2.0/guides/performance/file_formats>
- Parquet 读写与 COPY 选项：<https://duckdb.org/docs/2.0/data/parquet/overview>、<https://duckdb.org/docs/2.0/sql/statements/copy>
- ATTACH（READ_ONLY / 锁）：<https://duckdb.org/docs/2.0/sql/statements/attach>
- Concurrency：<https://duckdb.org/docs/2.0/connect/concurrency>
- MVCC/WAL 长文：<https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions>
- DuckDB 2.0.0 LTS 公告：<https://duckdb.org/2026/10/21/announcing-duckdb-200.html>
- Quack：<https://duckdb.org/docs/2.0/quack/overview>、<https://ducklabs.com/press/duckdb-20>
- DuckLake 1.1：<https://ducklake.select/2026/10/21/ducklake-11>、Release Calendar：<https://ducklake.select/release_calendar>
- DuckLake Constraints：<https://ducklake.select/docs/stable/duckdb/advanced_features/constraints.html>
- DuckLake Catalog 选型：<https://ducklake.select/docs/stable/duckdb/usage/choosing_a_catalog_database>
- DuckLake Merge/ Rewrite/ Maintenance：<https://ducklake.select/docs/stable/duckdb/maintenance/merge_adjacent_files>、<https://ducklake.select/docs/stable/duckdb/maintenance/rewrite_data_files>、<https://ducklake.select/docs/stable/duckdb/maintenance/recommended_maintenance>
- DuckLake 时间旅行：<https://ducklake.select/docs/stable/duckdb/usage/time_travel>
