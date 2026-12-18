# MyScale × Benchmark_768_1m 混合读写压测方案

> 文档用途：实验执行与后期审查（可复现实验方案）
> 适用对象：MyScale（原生协议 9100）/ 表 `Benchmark_768_1m`（1M × Float32(768)，MSTG/HNSW 向量索引）
> 相关文件：
> - 写负载脚本：`benchmark/bash-test/myscale-churn.py`
> - 查询基准脚本：`benchmark/bash-test/myscale-benchmark.sh`
> - 编排脚本：`benchmark/bash-test/run-benchmark-loop.sh`
> - 参考方案：`test.md`（原始实验框架）
> - 数据集清单：`benchmark/datasets/datasets.json`
>
> 目标：在 MyScale 上对 `Benchmark_768_1m` 施加**可控、可复现的删除/插入混合负载**，并与 ANN 查询负载叠加，测量写吞吐、查询 QPS/尾延迟、系统稳定性（part/mutation/索引），以及缓存档位对混合负载的影响。

---

## 0. 与 test.md 的关键差异（先对齐口径，否则数据不可比）

| 维度 | test.md 原方案 | 本方案 | 原因 |
|---|---|---|---|
| 写模型 | 独立 `insert_pool` / `delete_ids`，插入全新 id | churn `pending` 数组：删掉的 id 只能由自己插回，结束时 `pending=0` | 保持 1M 行数据规模可控，避免表无限膨胀 |
| 删除方式 | `ALTER TABLE ... DELETE`（异步 mutation + 轮询 `is_done`） | 默认 `DELETE FROM`（轻量删除，同步返回），`--delete-style alter` 可切回 | mutation 堆积会污染延迟测量 |
| 批量大小 | 固定 20000 | 每轮固定 2000（`--del-count/--ins-count`），单语句最多 5000 | MyScale 建议批量，但 2w 行单语句在混合负载下过重；固定值便于核对行数 |
| 每轮顺序 | 随机抽插入或删除 | **先删除、后插入**，插入只取刚删除进 `pending` 的 id | 插入时该 id 必已不存在，不会产生重复行 |
| 并发 | 单调度线程 + 8 查询线程 | `--concurrency N`，id 连续区间分区，每 worker 独立连接/pending/RNG | 写负载可线性加压，且**跨 worker 不重复删/插同一 id** |
| 插入向量 | `insert_pool.npy` 随机新向量 | 本地 HDF5 按 id 取原始向量（`laion-1m-test-ip.hdf5`） | id ↔ 向量语义一致，收尾插回后表内容与快照等价 |
| 距离度量 | `L2Distance` | `distance('ef_s=100')(vector, q)` + `ASC`（cosine） | 表 4 数据集是 `laion-768-1m-ip`（datasets.json: `distance=cosine`）；用 L2 走不到 ANN 索引 |
| 恢复 | `RESTORE ... 'vec_table_backup_before_update'` | `--restore` → `RESTORE ... 'Benchmark_768_1m_backup'` | 与脚本内置命令一致，避免备份名对不上 |

---

## 1. 测试对象与固定基线

```
表名            Benchmark_768_1m
向量维度/类型   768 / Float32
基准行数        1,000,000（id 稠密 0..999999）
数据集          laion-768-1m-ip
                benchmark/datasets/downloads/laion-1m-test-ip.hdf5（key=train）
距离度量        cosine（索引 metric 必须与此一致）
检索参数        topk=10, ef_s=100
索引类型        MSTG / HNSW（按上传时 upload_params 固定，压测期间不重建）
恢复快照        Disk('backup_disk', 'Benchmark_768_1m_backup')
```

---

## 2. 前置检查（不通过就不要开始）

```bash
# 1) 客户端依赖
python3 -c "import clickhouse_driver, h5py, numpy; print('deps ok')"

# 2) 数据集文件存在
ls -lh vector-benchmark/benchmark/datasets/downloads/laion-1m-test-ip.hdf5

# 3) 行数与快照（同时确认没有重复 id、没有超出 [0,1M) 的多余 id）
clickhouse client --port 9100 -q \
  "SELECT count() AS rows, uniqExact(id) AS uniq_ids, min(id), max(id) FROM Benchmark_768_1m"
clickhouse client --port 9100 -q "SHOW TABLES FROM default LIKE 'Benchmark_768_1m_backup'"

# 4) 向量索引已 Built
clickhouse client --port 9100 -q \
  "SELECT name, status FROM system.vector_indices WHERE table='Benchmark_768_1m'"

# 5) merge 状态可控
clickhouse client --port 9100 -q \
  "SELECT count() FROM system.merges WHERE table='Benchmark_768_1m'"
```

---

## 3. 固定参数（所有实验组不变）

| 参数 | 取值 | 说明 |
|---|---|---|
| `--port / --protocol` | 9100 / tcp | 原生协议 |
| `--dataset-key` | train | HDF5 key |
| `--del-count` | 2000 | 每轮每 worker 固定删除量（分区可用量不足时截断） |
| `--ins-count` | 2000 | 每轮每 worker 固定插回量（不超过 pending） |
| `--del-batch/--ins-batch` | 5000 / 5000 | 单条 DELETE / INSERT 行数上限 |
| `--delete-sync` | 2 | 删除同步级别（light→`lightweight_deletes_sync`，alter→`mutations_sync`） |
| `--verify-delete` | 开 | 每次 DELETE 后查询确认这批 id 已不可见，未生效则轮询 |
| `--verify-timeout` | 30 | 删除可见性等待超时（秒） |
| `--verify-insert` | 关 | 每次 INSERT 后确认这些 id 恰好各一行（定位重复行用） |
| `--insert-prob` | 按实验组（见 §5） | 100 = 每轮删多少插多少（pending 每轮回 0）；70 = pending 单向增长 |
| `--seed` | 42 | 固定复现 |
| `--steps` | 按实验组（见 §5） | 每 worker 的轮数 |
| `--max-id` | 不传 | 自动取数据集长度 1,000,000 |

**不要用 `--no-dataset` 做正式实验**：那会用 seed 生成随机向量，收尾插回后表内容与快照不再等价，查询侧结果不可比。`--no-dataset` 只用于冒烟。

---

## 4. 写负载的数学约束（决定 steps / insert-prob 怎么选）

每轮每 worker 的顺序固定为：**先删除 `--del-count` 个，再按概率插回 `--ins-count` 个**（插回只来自 `pending`）。

- 每轮 pending 净增：`del_count - (insert_prob/100) × ins_count`。
- `del_count == ins_count` 且 `insert_prob=100`：每轮删多少插多少，`pending` 每轮回 0，**表行数在每一轮结束都严格等于基线**（行数敏感场景推荐）。
- `insert_prob<100`：`pending` 每轮净增 `del_count × (1 - insert_prob/100)`，运行中行数短暂低于基线，收尾 flush 后精确恢复；**最终行数恒等于基线行数**（若快照本身有多余行，则等于"基线 + 多余行"）。
- 分区耗尽：每 worker 可跑轮数 ≈ `partition_size / (del_count - 期望插回量)`。

默认 `del_count = ins_count = 2000`：

| concurrency | 每分区 id 数 | prob=100 | prob=70（每轮净增 600） |
|---|---|---|---|
| 1 | 1,000,000 | 每轮回 0，不限轮数 | ~1666 轮 |
| 2 | 500,000 | 同上 | ~833 轮 |
| 4 | 250,000 | 同上 | ~416 轮 |
| 8 | 125,000 | 同上 | ~208 轮 |

> 结论：`--insert-prob 70` 时 `--steps` 不要超过上表上限，否则尾部会出现"只有日志没有写"的空转（`k` 被截断为 0）。

并发分区由 `split_range(1_000_000, N)` 连续切分，每个 worker 只在自己的 `[start, end)` 内采样，`pending` 也各自独立，因此**不会出现两个 worker 删除或插入同一个 id**；同一 worker 内某个 id 被删后只能经自己的 `pending` 插回。

---

## 5. 实验矩阵

| 组 | 目的 | concurrency | steps | insert-prob | 查询负载 | 重复 |
|---|---|---|---|---|---|---|
| W0 | 冒烟（1 分钟级，验证链路） | 2 | 5 | 100 | 无 | 1 |
| W1 | 写扩展性（无查询干扰） | 1 / 2 / 4 / 8 | 50 | 100 | 无 | 3 |
| W2 | 每轮数量影响（500 / 2000 / 5000） | 8 | 50 | 100 | 无 | 3 |
| W3 | pending 增长 / 写放大 | 4 | 100 | 50 / 70 | 无 | 3 |
| M1 | 混合读写（写 8 并发 + 查 8 并发） | 8 | 50 | 100 | 300s 查询 | 3 |
| C1 | 缓存档位 A/B（在 M1 上叠加） | 8 | 50 | 100 | 300s 查询 | 3 |
| R1 | 纯查询基线（不跑 churn） | – | – | – | 300s 查询 | 3 |

W2 的三档每轮固定数量（并发 8、steps 50）：
- 500：`--del-count 500 --ins-count 500`
- 2000：`--del-count 2000 --ins-count 2000`
- 5000：`--del-count 5000 --ins-count 5000`

---

## 6. 单组实验标准流水线（严格顺序）

**Step 1 重置快照**

```sql
TRUNCATE TABLE Benchmark_768_1m;
RESTORE TABLE Benchmark_768_1m FROM Disk('backup_disk', 'Benchmark_768_1m_backup');
```

**Step 2 就绪检查（全部通过再继续）**

```sql
-- 行数回到 1,000,000
SELECT count() FROM Benchmark_768_1m;
-- 索引可用
SELECT name, status FROM system.vector_indices WHERE table='Benchmark_768_1m';
-- 后台 merge / mutation 收敛 (必须允许 merge 正常运行, 不要 STOP MERGES;
-- 压测脚本在采 part 数前也会等这两项清空)
SELECT count() FROM system.merges WHERE table='Benchmark_768_1m';
SELECT count() FROM system.mutations WHERE table='Benchmark_768_1m' AND is_done=0;
```

**Step 3 清缓存**

```sql
SYSTEM DROP MARK CACHE;
SYSTEM DROP UNCOMPRESSED CACHE;
-- 计划缓存/结果缓存：由 users.xml 档位决定，跨组切换需改配置 + 重启 MyScale
```

**Step 4 稳态休眠 30s（不发起任何请求）**

**Step 5 启动指标采样（后台，5s 一次，见 §8）**

**Step 6 启动负载**

- 仅写负载组：直接前台跑 churn。
- 混合组：先起查询 benchmark（300s），再立刻起 churn（`--steps` 控制在查询窗口内跑完）。

**Step 7 merge 阶段（脚本默认执行）**

- 更新结束后先停 churn，等后台 merge 完全收敛（merges/mutations 空 + parts 稳定 2s）记录 `parts_after_update`；
- 若仍有多个 part：后台循环"轮询 active parts + 每 5s 重发 `OPTIMIZE TABLE Benchmark_768_1m FINAL`"，直到真正只剩 1 个 part（单发一次会立刻返回且留下多个 part），同时用 benchmark 压查询，窗口默认跟随整个 merge（`--merge-bench-duration 0`），merge 一结束立即 SIGINT 收尾，这段 QPS 即 `merge_qps`；
- 若已收敛为 1 个 part：标记 `merge_status=already-1part`，跳过合并窗口；
- 记录 `merge_s`（实际合并到 1 个 part 的耗时，超 `--merge-timeout` 1800s 记 timeout 并跳过后续窗口）；
- **索引合并段**：parts=1 后向量索引仍在这个新 part 上重建，继续压查询直到 `system.vector_indices.status` 全部 `Built`（`--index-ready-timeout` 600s 上限、`--index-merge-bench-duration 0` 跟随全程），这段 QPS 即 `index_merge_qps`，重建耗时 `index_merge_s`，用来量化索引合并本身的代价；
- 索引就绪后跑 10s 单 part 基准窗口（`--post-merge-bench-duration`），得到 `single_part_qps`；再跑 10s 热窗口 `single_part_warm_qps`，并与更新前的 `baseline_qps`（`--baseline-bench-duration` 10s）对比恢复率；
- 冒烟可用 `--smoke`：基线/更新段/merge段/单 part 冷热窗口各 10s，**索引合并段始终跟随整个索引重建**（不设上限，实测约 150s）。

**Step 8 收尾**

- 确认 churn 输出 `pending=0` 且 `deletes == inserts`；
- 导出写侧日志 + 采样 CSV + 查询侧 CSV；
- 进入下一组，回到 Step 1。

---

## 7. 可直接执行的命令

### 7.1 W0 冒烟

```bash
cd /fog/xxb/workspace/vector-benchmark/benchmark/bash-test
./myscale-churn.py -t 4 --concurrency 2 --steps 5 \
  --del-count 500 --ins-count 500 --insert-prob 100 --seed 42
```

### 7.2 W1 写扩展性（逐个并发级别跑，每次前先重置）

```bash
for c in 1 2 4 8; do
  ./myscale-churn.py -t 4 --concurrency $c --steps 50 --insert-prob 100 \
    --seed 42 --restore 2>&1 | tee results/churn-w1-c${c}.log
done
```

> `--restore` 已内置 `TRUNCATE + RESTORE`，等价于手工 Step 1；但**每轮开始前仍需做 Step 2 就绪检查**。

### 7.3 W3 pending 增长梯度

```bash
./myscale-churn.py -t 4 --concurrency 4 --steps 100 --insert-prob 70 \
  --seed 42 2>&1 | tee results/churn-w3-p70.log
```

### 7.4 M1 混合读写（两个终端，先查后写）

```bash
# 终端 A：先确认查询 SQL 已生成（raw 形态，n=1000，复用固定文件）
SQL_REGEN=0 ./myscale-benchmark.sh -t 4 -n 1000

# 终端 A：用固定文件以 8 并发跑 300s
/home/clickhouse/build/programs/clickhouse benchmark \
  --host 127.0.0.1 --port 9100 \
  --query-file sql-bench/myscale-query-forms/Benchmark_768_1m_normal_1000.sql \
  --concurrency 8 --timelimit 300 --use-millisecond-time

# 终端 B：终端 A 启动后立即执行
./myscale-churn.py -t 4 --concurrency 8 --steps 50 --insert-prob 100 --seed 42
```

> `SQL_REGEN=0` 很关键：默认 `1` 会在开始时重新采样生成 SQL，与 churn 并发会额外制造读压力并污染测量。

### 7.5 C1 缓存 A/B（档位由 users.xml + 重启切换）

```bash
# 档位定义: "名称|use_query_cache|enable_query_plan_cache|enable_cast_vector|
#            query_plan_cache_only_vector|only_cache_query_plan"
CACHE_LEVELS_OVERRIDE="off|0|0|0|0|0 plan_cache|0|1|0|0|0" \
  ./run-benchmark-loop.sh -t myscale --tables 4 -n 1000
```

> 该编排脚本只跑查询基准；缓存档位切换需要重启 MyScale。**混合负载的 A/B 需在每个档位下先跑一次 R1（纯查询），再跑一次 M1（churn + 查询）**，churn 部分用相同 `--seed 42 --concurrency 8 --steps 50` 保证 id 序列一致（每 worker 的分区与 RNG 都由 seed 与并发数唯一确定）。

**7.5.1 用 `myscale-cache-hit-bench.py` 扫「6 档位 × 写并发」（推荐）**

该脚本把 C1 组的"切档位 + 混合读写 + 命中率 + 端到端 QPS"合并为一次运行：档位以会话级 `SET` 下发到每条查询连接（不需要改 users.xml / 重启），查询并发固定 8，写并发取 1/2/4/8/16。**每个阶段开始前先执行 `TRUNCATE + RESTORE` 把表恢复到初始快照**（TRUNCATE 后会等表真正为空再 RESTORE，避免 `Code: 608 already contains some data`），抹平上一阶段写负载留下的删改与重复行；随后清空计划缓存、跑 1 条预热 SQL（`--warmup`，默认 1 条，不设预热时间窗），再用 `clickhouse benchmark` 跑**一个**测量窗口（`--measure bench`，默认），QPS/P95/P99 与命中率都取自这一窗口——命中率来自 `system.query_log` 的 `ProfileEvents`（按窗口起止时间 + 表名过滤），不需要测两遍。

```bash
cd /fog/xxb/workspace/vector-benchmark/benchmark/bash-test
./myscale-cache-hit-bench.py -t 4 \
  --cache-levels off off_rewrite off_query_plan off_query_tree \
                 off_rewrite_query_plan off_rewrite_query_tree \
  --sql-modes raw --sql-types normal cast cast_array --query-vectors 100 \
  --query-concurrency 8 --churn-concurrency 0 1 2 4 8 16 \
  --measure bench --bench-duration 60
```

- 共 6 档 × 3 种写法 × 6 个写并发 = 108 个阶段（含 `c0` 纯查询基线），每阶段一行 CSV：`results/csv/myscale-cache-hit-under-load.csv`；
- `--sql-types` 与 `myscale-benchmark.sh` 的 `SQL_TYPES` 对齐：`normal`（`[v...]`）、`cast`（`cast('[v...]','Array(Float32)')`）、`cast_array`（`CAST([v...] AS Array(Float32))`）；另有 `mixed`（每向量三种写法各一条）和 `normal_random`（`id,` 后逐条加空格），二者只支持 `raw`；
- **每阶段开始前会 `TRUNCATE + RESTORE Disk('backup_disk', 'Benchmark_768_1m_backup')`**，TRUNCATE 后轮询到表真正为空才 RESTORE（最长 120s，仍非空则报错提示"另有进程在写这张表"）；快照名用 `--backup-disk/--backup-name` 改，跳过恢复用 `--no-restore`；
- 关键列：`cache_level`、`cache_settings`、`measure`、`sql_type`、`churn_concurrency`、`window_s`，**QPS 按五段分别给出**（都由 clickhouse benchmark 报告值换算：窗口内完成查询数 / 窗口秒数；raw 用 1 进程 C 并发，prepare 用 C 个单并发进程、每进程 SET/SELECT 各半，所以 QPS 先 ×0.5 再相加）：
  - `baseline_*`：基线段（恢复快照后、churn 启动前的原始稳定状态），含 `baseline_qps/mean_ms/p95_ms/p99_ms` 与 `baseline_hits/baseline_misses/baseline_hit_rate`、`baseline_all_hits/baseline_all_misses/baseline_all_hit_rate`，即"最初 QPS"，由 `--baseline-bench-duration`（默认 10s，0=不跑）控制；
  - `update_*`：更新段（churn 写入 + 查询并行），含 `update_qps/mean_ms/p95_ms/p99_ms/status`、`update_hit_rate`、`update_plan_cache_events`、`update_churn_steps`、`update_rows_before/after`；
  - `merge_*`：merge 段（`OPTIMIZE FINAL` 合并成 1 个 part 期间），含 `merge_qps/mean_ms/p95_ms/p99_ms`、`merge_s`（合并耗时）、`merge_status`、`merge_window_s`、`merge_parts`，以及该窗口的命中率 `merge_hits/merge_misses/merge_hit_rate`（计划级）与 `merge_all_hits/merge_all_misses/merge_all_hit_rate`（全缓存）；
  - `index_merge_*`：**索引合并段**（part 已合成 1 个、向量索引仍在该 part 上重建），在索引重建期间持续压查询，直到 `system.vector_indices.status` 全部 `Built`（或 `--index-ready-timeout` 到点、`--index-merge-bench-duration` 上限到点）立即 SIGINT 收尾，输出 `index_merge_qps/mean_ms/p95_ms/p99_ms`、`index_merge_s`（重建耗时）、`index_merge_status`（`ok`/`timeout`/`already-built`/`unsupported`）、`index_merge_window_s`、`index_merge_bytes_start/end`（重建前后 `secondary_indices_compressed_bytes`）与 `index_merge_hits/hit_rate/all_*`；这段就是"索引合并对 QPS 的影响"（之前单 part 段 QPS 只有 ~640、等索引建完才回到 3491，原因就在这里），`--no-index-merge-bench` 可关闭；
  - `single_part_*`：单 part 段（part 与索引都合并完成、表只有 1 个 part），含 `single_part_qps/mean_ms/p95_ms/p99_ms`，以及 `single_part_hits/single_part_misses/single_part_hit_rate`、`single_part_all_hits/single_part_all_misses/single_part_all_hit_rate`；另有紧接其后的热窗口 `single_part_warm_*`（同列结构），各段命中率的时间窗与各自 QPS 窗口完全一致；把 `single_part_qps`（或热窗口）与 `baseline_qps` 相比即"是否恢复到最初 QPS"（终端会直接打印恢复率）；
  - **向量索引状态**：合并出来的 part 是全新的，向量索引要在它上面重建，期间查询会退化或与建索引抢资源。索引合并段结束后（索引已 `Built`）不再重复等待；若关闭了索引合并段，则由 `--wait-index-ready`（默认开）在单 part 窗口前轮询 `system.vector_indices.status`；等待时长记为 `index_ready_s`，状态记为 `index_status`；两个窗口前后各采一次 `secondary_indices_compressed_bytes`，记为 `index_bytes_cold` / `index_bytes_warm`，若两者不等说明索引在窗口内仍在重写，该窗口 QPS 不可比（会打告警）。超时用 `--index-ready-timeout`（默认 600s）控制；
  - 命中率列 `hits/misses/hit_rate`（**单独计划级**，`hit_basis` 标明取自 `plan` 还是 `tree`）、`all_hits/all_misses/all_hit_rate`（**全缓存**：计划命中-回填失败 + 树命中，除以计划查询总数）、`tree_*`（树级细分）、`effective_hit_rate`（扣掉 ReplaceFailures 后的计划级复用率）属于**更新段**；`rows_after`、`parts_before`、`parts_after_update`（更新结束、后台 merge 收敛后的 part 数）、`parts_after`（全流程结束、merge 后应为 1）为收尾状态；
- 命中/未命中**不解析文本日志**，而是按"测量窗口起止时间 + 表名"过滤 `system.query_log` 里已结束的 SELECT，对其 `ProfileEvents` 求和：计划级 `QueryPlanCacheHits/Misses`（或 `VectorQueryPlanCacheHits/Misses`），查询树级 `VectorQueryTreeCacheHits/Misses`；读取前先 `SYSTEM FLUSH LOGS`，因此不受落盘延迟影响，也不干扰 QPS 测量；
- 另采集 14 个事件写入 `plan_cache_events`（只列非零项）：`QueryPlanCache{CloneFailures,CollectFailures,ReplaceFailures,TreeFallbacks}` + `VectorQueryTreeCache{Writes,B1Writes,B2FallbacksToB1,BindFailures,RestoreFailures,RefreshFailures}`，用于解释"命中率为什么低"（写入被挤掉、克隆/回填失败、退化到树级）；
- **每阶段统计完成后 `TRUNCATE TABLE system.query_log`**（`--clear-query-log` 默认开），避免历史行累积占用空间并让下一阶段的窗口统计只含自己的查询；排查需要保留时加 `--no-clear-query-log`；
- `only cache query tree` 档位（`off_query_tree` / `off_rewrite_query_tree`）按设计跳过计划层，计划级计数恒为 0，因此这两档的 `hits`/`misses`/`hit_rate` **自动改用 `VectorQueryTreeCacheHits/Misses`**，CSV 的 `hit_basis` 记为 `tree`；其余档位 `hit_basis=plan`，树级命中率另见 `tree_hit_rate`；
- bench 阶段**不恢复表、churn 仍在运行**，因此 `update_qps` 与命中率窗口是同一负载状态；`update_churn_steps=0` 会告警（说明写负载没生效）；
- **可复现性**：`--churn-seed` 只固定每个 worker 分区内的 id 序列（删除/插入选哪些 id、取哪条向量），**不固定轮数**——轮数原先由墙钟窗口决定，各档位写多写少不同，part 数自然不同。另外 overlap + 固定轮数还有个坑：低并发会提前写完（窗口后段只剩查询），高并发可能到窗口结束还没写完（剩余轮次在窗口结束后才补完），**窗口内的实际写入量随并发漂移**。两种可复现写法：
  - **写满窗口（推荐做 QPS 对比）**：`--churn-interval S`（默认 **6s**）。每 worker 每轮固定间隔 `S` 秒，与并发无关；每 worker 轮数 `= 窗口/S`，窗口内总轮数 `= 轮数 × 并发`，所以并发越高更新越多、低并发越少。间隔只是下限，单轮 delete+insert 实际耗时超过 `S` 时按实际耗时走；同一 churn 并发下各缓存档位的窗口内写入量、节奏、part 数完全一致；
  - **核对"间隔在 N 并发下是否跑得完一轮"**：看 `churn_rounds_total`（实际总轮数）、`churn_rounds_expected`（预期 = 每 worker 轮数 × 并发）、`churn_round_max_s` / `churn_round_avg_s`（单轮 delete+insert 耗时，不含间隔等待，来自 churn 日志的 `dt=`）。实测 16 并发单轮 avg≈3.7s、max≈5.8s，1s/5s 间隔都可能跑不完，所以默认改为 6s；
  - **静态表（推荐做命中率对比）**：`--churn-steps N --churn-mode prewrite`，先把 N 轮写完、等 churn 退出再开始测量，各档位面对的表状态完全一致；
  - **merge 全程运行（不 `STOP MERGES`，模拟真实写场景）**：更新结束后先等 `system.merges`、`system.mutations` 清空且 **active parts 连续 2s 不变**（`--merge-settle-timeout`，默认 300s），再记录 `parts_after_update`。直接采窗口结束瞬间的值会随合并进度漂移（这就是两次跑出 5 / 15 的原因）；等收敛后同一写入量下各档位一致，通常收敛到 1 个 part；
  - 若更新后已收敛为 1 个 part，merge 段标记 `merge_status=already-1part` 并跳过 part 合并窗口，直接进索引合并段 / 单 part 基准窗口（此时没有 part 合并可测，索引可能仍在重建）；
  - 例：`--churn-concurrency 1 2 4 8 16 --measure bench --bench-duration 60`（默认间隔 6s；16 并发 = 10×16 = 160 轮 / 320k 行），或 `--churn-steps 10 --churn-mode prewrite`；
- **merge 阶段**（`--merge-bench` 默认开，`--no-merge-bench` 关闭；写并发 > 0 时执行）：更新结束后先停 churn，后台循环"轮询 active parts + 每 5s 重发一次 `OPTIMIZE TABLE ... FINAL`"，**直到真的只剩 1 个 part** 才算完成——实测单次 `OPTIMIZE FINAL` 会在 0.0x s 返回，但 part 数并不会立刻变成 1，只发一次会留下十几个 part。同时用 benchmark 压查询：默认窗口跟随整个 merge（`--merge-bench-duration 0`），merge 一结束立即发 SIGINT 收尾，所以 `merge_qps` 完全落在 merge 期间；超过 `--merge-timeout`（1800s）仍未合成 1 个 part 记 timeout 并跳过后续窗口。merge 完成后进入**索引合并段**（`--index-merge-bench` 默认开）：parts=1 但索引还在新 part 上重建，继续压查询直到 `Built`，得到 `index_merge_*`；索引就绪后再跑 `--post-merge-bench-duration`（默认 10s）单 part 基准窗口，得到 `single_part_qps`；
- **基线**：`--baseline-bench-duration`（默认 10s）在每阶段 `RESTORE` 完成、churn 启动**之前**跑一个窗口，得到 `baseline_qps`；全部合并完成后的 `single_part_qps` / `single_part_warm_qps` 与它相比，就能判断"写 + 两次合并"之后 QPS 是否恢复（终端打印 `恢复对比: 基线 x -> 全部合并完 y QPS (+z%)`）；
- **冒烟**：`--smoke` 把基线/更新段/merge段/单 part 冷热窗口都压到 10s，但**索引合并段不压**（`--index-merge-bench-duration` 恒为 0），因为它必须一直压到索引真正 `Built`（实测约 150s）——只测前十秒看到的只是重建期开头，无法衡量索引合并对 QPS 的完整影响。先用低并发 + 16 并发各跑一遍，确认固定间隔是否合适（`churn_rounds_total` 是否达到预期、`churn_round_max_s` 是否 ≤ 间隔）以及 merge / 索引重建实际各要多久（`merge_s` / `index_merge_s`）；
- 结束打印汇总表（行=档位，列=写并发，单元格=QPS/命中率），按 `sql_mode/sql_type` 分表；
- `off / off_rewrite` 两档不开启计划缓存，命中率记为 `NA`，其 QPS 作为对照组；
- 档位开关若在当前构建不可会话级设置，脚本会直接报错并提示改用 users.xml + 重启（再用 `--cache-levels keep` 复测）。

### 7.6 异常中断后的恢复（必须执行）

```bash
clickhouse client --port 9100 -q "
TRUNCATE TABLE Benchmark_768_1m;
RESTORE TABLE Benchmark_768_1m FROM Disk('backup_disk', 'Benchmark_768_1m_backup');"
```

> churn 中途被 `kill -9` 时，pending 里的 id 不会插回，表会缺行。**只能靠 RESTORE 恢复**，不能靠再跑一次 churn 自愈。

---

## 8. 指标采集

### 8.1 写侧（日志解析）

脚本每轮输出 `[wK] step i/N: delete X, pending=Y`，结束时输出 `DONE: deletes/inserts/elapsed`。加时间戳便于算吞吐：

```bash
./myscale-churn.py -t 4 --concurrency 8 --steps 50 --insert-prob 100 --seed 42 2>&1 \
  | awk '{ print strftime("[%F %T]"), $0; fflush() }' | tee results/churn-m1.log
```

由此派生：

- 删除 QPS = 累计 delete / 有效时长；插入 QPS 同理；
- 每轮语句耗时 ≈ 相邻 `step` 行时间戳差（含 DELETE + INSERT 两条语句）；
- `pending` 曲线（每个 worker 一行）→ 判断是否进入稳态。

### 8.2 服务端采样（5s 一次，后台）

```sql
SELECT now(),
  (SELECT count() FROM system.parts  WHERE table='Benchmark_768_1m' AND active)          AS parts,
  (SELECT count() FROM system.merges WHERE table='Benchmark_768_1m')                     AS merges,
  (SELECT count() FROM system.mutations WHERE table='Benchmark_768_1m' AND is_done=0)    AS muts,
  (SELECT count() FROM system.processes WHERE query LIKE '%Benchmark_768_1m%')            AS running;
```

建议落成 CSV：`ts, parts, merges, muts, running, rss_mb`（rss 用 `system.asynchronous_metrics` 或 `ps` 采）。

### 8.3 查询侧

`clickhouse benchmark` 报告里的 QPS、P50/P95/P99（`--use-millisecond-time` 已给毫秒分辨率）。

### 8.4 采集清单

| 类别 | 指标 | 用途 |
|---|---|---|
| 写吞吐 | delete/s、insert/s、单语句平均耗时 | W1/W2 扩展性曲线 |
| 写稳定性 | pending 峰值、分区是否耗尽、是否出现空转轮 | 判断 steps/prob 选型是否合理 |
| 系统 | active parts 数、merge 数、mutation 堆积、内存 | 说明写放大与后台压力 |
| 查询 | QPS、P50/P95/P99、错误率 | M1/C1 主指标 |
| 缓存 | 命中率（hit/miss/reject）、QPS 相对 R1 的比值 | C1 收益 |

### 8.5 重复行排查（id 日志 + 删除可见性）

复现时打开 id 记录与运行前后行数核对：

```bash
python myscale-churn.py -t 4 --steps 50 --concurrency 4 --seed 42 \
  --id-log /tmp/churn-4c --check-dup
```

- `/tmp/churn-4c/Benchmark_768_1m_w<K>.ids`：每个 worker 一个文件，内容为 `<ts> <step> <del|ins> <id>`（`step=0` 表示收尾插回，`ts` 为该语句返回时的 Unix 时间戳），文件头记录该 worker 的 `ids=[start,end)`；
- 运行前打印 `BEFORE rows/uniq_ids/max_id`，结束后打印 `CHECK rows/uniq_ids/extra`；`extra > 0` 时打印重复 id 样例。

日志侧三条硬约束（任一违反即脚本问题）：

1. 每行 id 必须落在本文件头声明的 `[start,end)` 内；
2. `del` 的 id 必须当前存在（不能重复删除同一个 id）；
3. `ins` 的 id 必须已 `del` 且尚未插回。

跨 worker 重叠检查（无输出 = 没有 id 被两个 worker 删除过）：

```bash
awk '$3=="del"{print $4, FILENAME}' /tmp/churn-4c/*.ids | sort -u | awk '{print $1}' | uniq -d

# 每个 id 的插入次数是否 ≤ 删除次数（无输出 = 正常）
awk '$3=="del"{d[$4]++} $3=="ins"{i[$4]++}
     END{for(k in i) if(i[k]>d[k]) print "id",k,"ins",i[k],"del",d[k]}' /tmp/churn-4c/*.ids
```

脚本默认开启 `--verify-delete`：每次 DELETE 后执行
`SELECT count() FROM <表> WHERE id IN (<本批 id>)`，若仍可见则轮询到 0（超过
`--verify-timeout` 直接报错），并打印 `WARN: delete 可见性滞后 x.xxs`。因此
“删了再插”在插入前一定有“行已不可见”的确认。若要进一步确认插入侧没有多写，
可加 `--verify-insert`（每次插入后校验这些 id 恰好各一行）。

服务端侧：

```sql
SELECT name, value FROM system.settings
WHERE name IN ('lightweight_deletes_sync','lightweight_delete_mode','enable_lightweight_delete');
-- 运行中: 大于 0 表示删除仍在排队, 此时插回同一个 id 会产生重复行
SELECT count() FROM system.mutations WHERE table='Benchmark_768_1m' AND is_done=0;
-- 是否有其他进程也在写这张表 (多开 churn 会让分区互相覆盖)
SELECT query_id, elapsed, query FROM system.processes WHERE query LIKE '%Benchmark_768_1m%';
```

脚本默认以 `--delete-sync 2` 下发同步级别（`DELETE FROM` 对应 `lightweight_deletes_sync`，`ALTER ... DELETE` 对应 `mutations_sync`）。若仍重复，用 `--delete-style alter --delete-sync 2 --wait-mutations` 再跑一次确认是否删除可见性问题；若依旧重复，检查是否存在另一个进程在写同一张表。

---

## 9. 通过标准 / 失败判据

**通过**

- churn 正常结束：`pending=0`、`deletes == inserts`、所有 worker 无异常；
- RESTORE 后 `count()==1,000,000`，索引 `Built`；
- 混合组查询无失败请求，P99 可用（未超时/未被 OOM kill）。

**失败（该组作废，重置后重跑）**

- 任一 worker 抛异常，或结束时 `pending != 0`；
- 出现 `Too many parts`、`Memory limit exceeded`、索引状态非 `Built`；
- 查询侧错误率 > 0，或 QPS 相比 R1 基线塌陷且不可解释；
- 表行数在 RESTORE 后不等于 1,000,000。

### 9.1 行数核对（`count()` 没有回到 1M 的排查）

churn 结束时**删除数与插入数必然相等**：每次删除的 id 进入 `pending`，`pending` 只由插入清空，收尾把剩余全部插回。因此脚本本身不会让行数净增。若收尾后行数仍高于基线，多出来的行本来就存在于表或快照中：

```sql
-- 表内是否有重复 id / 超范围 id
SELECT count() AS rows, uniqExact(id) AS uniq_ids, min(id), max(id) FROM Benchmark_768_1m;
-- rows > uniq_ids      => 存在重复 id（数据本身有问题，需要重建）
-- uniq_ids > 1000000   => 有超出 [0,1M) 的多余行；churn 只处理 [0, max_id)，
--                         这些 id 永远不会被删除
-- max(id) >= 1000000   => 同上
```

若使用了 `--restore`，最终行数完全由备份决定。把备份恢复成临时表核对：

```sql
RESTORE TABLE Benchmark_768_1m AS Benchmark_768_1m_check
  FROM Disk('backup_disk', 'Benchmark_768_1m_backup');
SELECT count(), uniqExact(id), max(id) FROM Benchmark_768_1m_check;
DROP TABLE Benchmark_768_1m_check;
```

处理步骤：先清理多余行（`ALTER TABLE Benchmark_768_1m DELETE WHERE id >= 1000000`，或重新上传），确认 `count() = uniqExact(id) = 1,000,000`，再重新 `BACKUP TABLE` 覆盖旧快照；否则每次 `--restore` 都会把 1,001,059 原样恢复回来。

---

## 10. 可复现控制变量清单

1. `--seed 42` + 固定 `--concurrency`：分区边界与每 worker 的随机序列完全确定，同一配置重跑得到同一批 id 序列；
2. 只固定种子不够：墙钟窗口决定轮数，写入量与 part 数仍会漂移。缓存 A/B 时用 `--churn-interval 6`（默认）把写入按固定 6s/轮铺满窗口（同一并发下各档位窗口内写入量一致），或 `--churn-steps N --churn-mode prewrite` 先写完再测（表状态一致）；merge 全程运行，更新结束后等后台 merge 完全收敛（merges/mutations 空 + parts 稳定 2s）再记 `parts_after_update`，保证各轮次一致；
3. 每组从同一个 `Benchmark_768_1m_backup` 快照恢复，初始 part 一致；
4. 每轮数量（`--del-count/--ins-count`）、`ef_s`、`topk`、SQL 文件（`SQL_REGEN=0`）全部固定；
5. 混合组的启动顺序固定为"先查询、后 churn"，且 churn 时长落在查询统计窗口内；
6. A/B 对比只允许一个变量不同（缓存档位），churn 参数、查询文件、并发数完全一致；
7. 记录 MyScale 版本、表 DDL、索引参数、机器配置与 `--steps`/并发/概率，写入每组结果旁注。

---

## 11. 风险与注意事项

- **备份名不一致**：脚本内置 `'Benchmark_768_1m_backup'`，`test.md` 写的是 `'vec_table_backup_before_update'`。先 `SHOW TABLES` 确认实际存在的备份名，不一致时改脚本常量或在外部手工 RESTORE。
- **轻量删除 vs mutation**：`DELETE FROM`（默认）不产生 mutation，但读路径要合并删除掩码，查询延迟会略升；`--delete-style alter` 会产生 mutation 并触发 merge，必须轮询 `system.mutations.is_done=0`，且会显著干扰延迟测量。混合负载优先用默认轻量删除。
- **统计口径**：`deletes == inserts` 是"操作次数相等"，同一个 id 在同一 worker 内可能被反复删/插多次；去重后的行集合仍恒为 1M。
- **行数没有回到基线**：脚本的删除数与插入数必然相等，不会净增行；多出来的行来自表或备份本身（重复 id / 超范围 id / 快照被污染），排查与修复见 §9.1。
- **分区耗尽**：`insert-prob < 100` 时按 §4 的上限控制 `--steps`，否则尾部空转，写 QPS 会被低估。
- **8 并发写 + 8 并发查会打满磁盘**：这是混合负载的真实表现，必须同时报告 R1 纯查询基线，否则无法归因尾延迟劣化来自写还是写+读竞争。
- **压测期间禁止**：`optimize final`、重建向量索引、`SYSTEM STOP MERGES` 后忘记恢复。
- **并发连接**：每个 worker 独立连接（8 并发 = 8 条写连接），注意 `max_concurrent_queries` 与内存上限，不要在查询基准之外再叠加额外负载。

---

## 12. 建议的执行顺序

1. W0 冒烟，确认数据集路径、备份、恢复、pending 收尾全部正常；
2. R1 纯查询基线（对应缓存档位 off）；
3. W1 → W2 → W3，得到写侧扩展性与写放大曲线；
4. M1（档位 off）；
5. 切 `plan_cache` 档位（改 users.xml + 重启），重跑 R1、M1；
6. 汇总：X 轴 = 并发/每轮数量，Y 轴 = 写 QPS、查询 QPS、P95/P99、parts/mutation 峰值。

---

## 附录 A：myscale-churn.py 关键实现对照

| 行为 | 实现位置 | 说明 |
|---|---|---|
| 表 ↔ 数据集映射 | `TABLE_BY_NO` | 4 → `Benchmark_768_1m` / 768 / `laion-768-1m-ip` |
| id 连续区间切分 | `split_range(total, parts)` | 保证不同 worker 的 id 集合互不相交 |
| 单 worker 执行循环 | `run_table(...)` | 独立 `pending`、独立 HDF5 句柄、独立 RNG |
| 并发调度 | `run_concurrent(...)` | 每分区一个线程 + 独立连接，异常统一汇总后抛出 |
| 每轮固定数量 | `run_table(...)` 主循环 | 先删 `--del-count` 个，再按概率插回 `--ins-count` 个 |
| 收尾清空 | `run_table` 末尾 `while pending` | 保证结束时 `pending=0` |
| id 记录 | `run_table` 的 `log_ids()` | `--id-log` 每 worker 一个文件，`<step> <op> <id>` |
| 重复检查 | `main()` 的 `--check-dup` | 运行前后 `rows/uniq_ids`，超量时打印重复 id |
| 恢复 | `main()` 中 `--restore` 分支 | `TRUNCATE + RESTORE` |

## 附录 B：结果归档建议

每次实验至少保留：

```
results/
  churn-w1-c1.log / churn-w1-c2.log / ...       写侧日志（带时间戳）
  server-sample-w1-c1.csv                        服务端采样（parts/merges/muts/running/rss）
  myscale-benchmark-results.csv                  查询侧 CSV（含 cache_level 列）
  server-sample-m1-off.csv / server-sample-m1-plan.csv
```

并在同目录写一份 `run-notes.md` 记录：执行日期、MyScale 版本、快照名、索引参数、每组参数与异常情况。
