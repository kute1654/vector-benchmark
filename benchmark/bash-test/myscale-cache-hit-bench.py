#!/usr/bin/env python3
"""MyScale 向量查询计划缓存压测 (缓存档位 × 写负载 下的命中率与 QPS)。

做什么:
  1. 逐个缓存档位测量, 档位定义与 run-benchmark-loop.sh 的 CACHE_LEVELS 一致:
       off / off_rewrite / off_query_plan / off_query_tree /
       off_rewrite_query_plan / off_rewrite_query_tree
     档位以会话级 SET 下发到每条查询连接; plan_cache / only_tree 两位会自动
     选用服务端实际注册的 setting 名 (enable_query_plan_cache 或
     vector_query_plan_cache; only_cache_query_tree 或 vector_only_cache_query_plan);
  1.5 单飞刷新对比 (--single-flight-refresh 0 1, 默认 [1]):
     query_plan_cache_single_flight_refresh 控制"数据版本陈旧后谁来刷新数据快照":
       1 = 同一缓存 key 同一时刻只让一个查询刷新, 其余并发查询等它刷新完直接命中;
       0 = 每个发现条目陈旧的查询都各自刷新 (并发下重复做同样的数据快照刷新);
     该维度在阶段网格里再乘一层 (档位 × 形态 × 向量池 × 写并发 × sf), 两次运行
     的表快照、churn 批次与间隔完全相同, 所以更新段 update_qps 的差异就是该优化
     的收益; CSV 每行带 single_flight_refresh 列 (-1 = 该档位没开计划缓存, 不适用,
     只跑一次)。全部阶段结束后额外打印 0/1 对比表: QPS、提升百分比
     (--single-flight-min-gain 默认 3% 以上判 PASS), 以及
     data_refresh / version_invalidations (单飞应接近 1, 非单飞随查询并发放大)。
     注意: 走 run.py 的 --recall-only 任务无法下发该 setting, 该维只对
     bench/python 窗口生效。两次运行按给定顺序执行 (先 0 后 1), 想排除"后跑者
     吃到更热的页缓存/索引"的顺序偏差, 可再加跑一次 --single-flight-refresh 1 0
     做交叉验证。
  2. 查询并发固定 (--query-concurrency, 默认 8), 在 --churn-concurrency 的每个写并发
     档位下重复测量 (0 = 纯查询基线, 1/2/4/8/16 = 递增写压力);
  3. 每阶段开始前先把表恢复到初始快照 (TRUNCATE + RESTORE, --restore 默认开),
     抹平上一阶段写负载留下的删改/重复行, 保证各阶段起点数据一致;
     要在"同一 churn 并发"下横向比较各档位的缓存收益, 写入量也必须一致:
       --churn-steps N  每个 worker 固定跑 N 个批次 (默认 0 = 一直跑到窗口结束);
                        --churn-seed 只固定 id 序列, 轮数由墙钟决定, 所以
                        只固定种子并不能复现写入量, 必须配 --churn-steps;
       --churn-split-ops  默认开: 一个批次只做一种操作 (删/插交替), 例如
                        批次 1 删 2000 行、批次 2 插回 2000 行, 这样一个批次只
                        推进一次数据版本, 查询不会一次跳过两次版本更新
                        (--no-churn-split-ops 退回每轮先删后插, 一轮推进两次版本);
       --churn-mode     overlap (默认, 写与查询并行) / prewrite (先写完 N 轮
                        并等 churn 退出, 再开始测量, 各档位表状态完全一致);
       --churn-interval S  每 worker 每批次固定间隔 S 秒 (0=不限速):
                        固定轮数 + split_ops 时就是批次间隔 (如 0.5s / 1s,
                        不指定时默认 0.5s); 其余情况不指定时默认 6s,
                        每 worker 轮数 = 窗口/S, 窗口内总轮数 = 轮数 × 并发,
                        所以并发越高更新越多; 间隔只是下限, 单批次实际耗时超过
                        S 时按实际耗时走; CSV 的 churn_rounds_total /
                        churn_rounds_expected / churn_round_max_s 用来核对
                        "间隔内是否跑得完一批" (如 16 并发是否 6s 内能更新完);
     后台 merge 默认全程正常运行 (不 STOP MERGES, 与真实写场景一致); 只有开启
     --version-check (默认开) 且该阶段有写并发时, 才在更新窗口内临时 STOP MERGES,
     让"数据版本推进"只来自本次更新, 便于和 churn 轮次对账, 窗口结束立即 START
     MERGES 再等收敛。更新结束后
     先等 merges / mutations 清空且 parts 连续 2s 不变 (--merge-settle-timeout,
     默认 300s), 再记录 parts_after_update。直接采窗口结束瞬间的值会随合并
     进度漂移 (两次跑出 5 / 15); 等收敛后同一写入量下各档位一致 (通常合并到
     1 个 part)。采 parts_before 前同样先等一次收敛;
     组合 --churn-interval S (写满窗口) 或 --churn-steps N --churn-mode prewrite
     (静态表) 就能得到"同并发、同写入量、同 part 数"的可复现实验;
  4. 固定查询形态, 在一个阶段内反复执行同一条 SELECT:
       raw     = 向量字面量内联进 SQL (不同向量 -> 不同查询文本 -> 不同缓存条目);
       prepare = 向量整体参数化 (SELECT 文本恒定, 靠 SET param_vec 绑定不同向量);
     向量字面量写法由 --sql-types 决定 (对应 myscale-benchmark.sh 的 SQL_TYPES):
       normal    [v...]
       cast      cast('[v...]','Array(Float32)')
       cast_array CAST([v...] AS Array(Float32))
       mixed     每向量依次写 normal/cast/cast_array 三条 (仅 raw)
       normal_random 在 "id," 后逐条增加空格, 检验空白是否影响缓存 key (仅 raw)
     --query-vectors 控制查询向量池大小, 即缓存条目的工作集;
  5. 清空计划缓存后只跑 1 条预热 SQL (--warmup, 默认 1; 0=不预热), 随即开始正式测量,
     不设预热时间窗; 命中率取自 system.query_log 的 ProfileEvents,
     按"测量窗口的起止时间 + 表名"过滤已结束的 SELECT 后求和 (不解析文本日志,
     也不影响 QPS 测量):
       * 计划级: hits/misses -> hit_rate (QueryPlanCache* / VectorQueryPlanCache*)
       * 查询树级: tree_hits/tree_misses -> tree_hit_rate (VectorQueryTreeCache*)
       * 全缓存: all_hits/all_misses -> all_hit_rate
         = (计划命中 - ReplaceFailures + 树命中) / (计划命中 + 计划未命中),
         即"只要最终由计划缓存或查询树缓存服务的都算命中";
         计划命中里常量回填失败的部分会回退到树或重新执行, 先扣掉避免重复计数;
       * only_tree 档位 (off_query_tree / off_rewrite_query_tree) 跳过计划层,
         此时 hits/misses/hit_rate 自动改用查询树计数 (CSV 的 hit_basis=tree)
       * 其余事件 (Writes / B1Writes / B2FallbacksToB1 / CloneFailures /
         CollectFailures / ReplaceFailures / TreeFallbacks / BindFailures /
         RestoreFailures / RefreshFailures / DataRefresh / DataRefreshFailures)
         全量写进 plan_cache_events 列, 只保留非零项; 其中数据版本刷新
         (DataRefresh / DataRefreshFailures) 另有独立列 data_refresh /
         data_refresh_failures, 便于判断"陈旧后刷新数据复用旧计划"是否生效
     每阶段统计完成后清空 system.query_log (--clear-query-log 默认开),
     避免历史行累积占空间、干扰后续窗口;
     清空语句与事件名按构建自动识别:
       * 新构建: VectorQueryPlanCacheHits/Misses + SYSTEM DROP VECTOR QUERY PLAN CACHE
       * MyScale 老构建: QueryPlanCacheHits/Misses + SYSTEM DROP QUERY PLAN CACHE
  6. 默认只测一次 (--measure bench): 用 clickhouse benchmark 跑一个窗口,
     QPS/P95/P99 与命中率都取自这一窗口 (命中率来自 query_log 的 ProfileEvents),
     不做二次测量; 需要时可用 --measure python (只跑内置客户端) 或 both (两窗口)。
       * QPS 是 clickhouse benchmark 报告里的值: 窗口内完成的查询数 / 窗口秒数
         (raw 用 1 个进程 --concurrency C; prepare 用 C 个单并发进程, 每进程
         的 SET/SELECT 各占一半, 所以 QPS 先 ×0.5, 再把各进程 QPS 相加)
       * 结果按五段分别给出 (列名见下), 每段都有 QPS/延迟 与两个命中率
         (计划级 hit_rate + 全缓存 all_hit_rate, 时间窗与 QPS 窗口一致):
           基线     baseline_*      更新前 (刚恢复快照) 的初始 QPS, 恢复对照
           更新段   update_* / hits..all_hit_rate   churn 写入与查询并行的窗口
           merge段  merge_*                         OPTIMIZE FINAL 合成 1 个期间
           索引合并段 index_merge_*                 parts=1 但索引仍在新 part 上重建
           单part段 single_part_*                   索引也 Built 后 (只有 1 个 part)
       * hits/misses/hit_rate = 更新段的命中计数
  6.2 查询任务顺序 (有写并发且固定轮数时): 先起查询 -> 再起更新负载 ->
     churn 全部轮次跑完 -> 停查询, 保证所有更新轮次都落在同一测量窗口内;
  6.3 --recall-only: 更新窗口的查询任务改成 run.py --recall-only, 先起 run.py,
     等日志确认开始查询后再起写负载, 窗口至少 --recall-min-window (默认 20s)
     且要等 churn 全部轮次跑完, 不够就再跑一轮 (每轮同一批固定条数查询):
       * 每轮召回率取自 run.py 写出的 *-recall-only-*.json 的 mean_precisions,
         CSV 的 update_recall 记各轮均值, recall_rounds/recall_queries 记轮数;
       * 预热前会用一条同形态查询估单查询延迟, 按 "--recall-queries × 延迟 +
         --recall-startup" 预估每轮时长并打印所需轮数 (预估窗口 >= 20s);
       * 该模式下 QPS/延迟记 NA (recall-only 不报吞吐), 命中率/版本对账仍然
         取自同一窗口的 query_log; 基线/merge 窗口仍按 --measure 用 benchmark;
  6.5 merge 阶段 (--merge-bench, 默认开; 写并发 > 0 时执行):
     更新结束后先停 churn, 后台循环 "轮询 active parts + 重发 OPTIMIZE TABLE ...
     FINAL", 直到真的只剩 1 个 part 才算完成 (实测单次 OPTIMIZE FINAL 会立刻
     返回, 合并由后台继续推进; 只发一次会留下多个 part):
       * 更新开始前先跑基线窗口 --baseline-bench-duration (默认 10s, 0=不跑),
         记录"最初 QPS" (baseline_qps), 供最后判断是否恢复;
       * 默认查询窗口跟随整个 merge (--merge-bench-duration 0); merge 一结束
         立即给 benchmark 发 SIGINT 收尾, 这段 QPS 完全落在 merge 期间;
       * 记录 merge 实际耗时 merge_s; 超过 --merge-timeout (默认 1800s) 仍未
         合成 1 个 part 则记 timeout 并跳过后续窗口;
       * 合并成 1 个 part 后索引仍要在这个新 part 上重建, 此时继续压查询直到
         system.vector_indices.status 全部 Built 或 --index-ready-timeout
         (默认 600s) 到点 (--index-merge-bench, 窗口上限
         --index-merge-bench-duration 0=跟随全程), 这段单列 index_merge_*,
         用来量化"索引合并"本身对 QPS 的影响 (之前单 part 段偏低就是它造成的);
       * 索引也 Built 之后 (= 全部合并完) 才跑单 part 窗口, 否则 QPS 会被后台
         建索引拖低; 等待时长写进 index_ready_s, 状态写进 index_status;
       * 单 part 状态连跑两个窗口: --post-merge-bench-duration (冷) +
         --post-merge-warm-duration (热, 默认 10s), 用 single_part_warm_* 与
         single_part_* 对比, 并与 baseline_qps 对比出"恢复率"; 窗口前后各采一次
         secondary_indices_compressed_bytes (index_bytes_cold / index_bytes_warm),
         字节数在窗口内变化说明索引仍在重写, 该窗口 QPS 不可比;
       * --smoke 把基线/更新段/merge段/单 part 冷热窗口都压到 10s; 索引合并段
         例外, 始终跟随整个索引重建 (实测约 150s), 否则只测到重建期开头;
  7. 全部阶段结束后打印 "档位 × 写并发" 的 QPS/命中率 汇总表。
  8. --version-check (默认开, 就在更新负载实验的窗口内完成, 不单独做实验):
     更新窗口开始前 SYSTEM STOP MERGES, 让"数据版本推进"只来自本次 churn 更新,
     窗口内统计 QueryPlanCacheVersionInvalidations(版本推进次数)、
     QueryPlanCacheDataRefresh / DataRefreshFailures(旧计划刷新成功/失败)与 miss,
     并与 churn 更新轮次对账:
       版本推进 ∈ [插批次数 - 2, 删批次数 + 插批次数 + 2]
                  (批次数从 churn 日志里的 "delete N"/"insert N" 行统计;
                   每个写批次最多推进一次版本。下界用插批次数是因为 STOP MERGES
                   期间轻量删除的 mutation 未必已经落地, 这类批次可能不推进版本,
                   实测出现过 80 删 + 80 插只推进 80 次的情况;
                   非 split 时一轮同时含删与插, 上下界自然变成 2×轮次附近)
       miss ∈ [刷新失败次数, 刷新失败次数 + 1(+TTL)]
     其中 QueryPlanCacheDataRefresh 是"每次查询发现过期后刷新"的次数, 并发下
     远大于版本推进次数, 只展示不参与判定。
     结果写 CSV 的 version_invalidations / data_refresh / data_refresh_failures /
     version_check 列。--version-only 只是手动排查用的单跑开关。
     先等后台收尾, 再 SYSTEM STOP MERGES —— 把"数据版本变化"的来源限制为本次
     更新(否则后台 merge 也会推进版本, 未命中次数被放大, 无法与更新次数对账);
     清空计划缓存后预热两次(首次必 miss, 复测应 hit), 然后逐次批量更新
     (每轮追加写入 N 行新 id, 每次生成新 part = 一个新数据版本; 向量来自数据集,
      可复现。之所以不用 DELETE+INSERT: STOP MERGES 期间轻量删除的 mutation
      不会落地, 行仍可见且同步删除会卡到超时),
     每次更新后立刻跑同一条查询。当前引擎逻辑是: 数据版本陈旧后用旧计划
     刷新数据(QueryPlanCacheDataRefresh), 成功则直接复用旧计划(不计 miss);
     失败(QueryPlanCacheDataRefreshFailures)才回退到"逻辑计划重新生成物理计划"
     (该次查询 1 次 miss)。对账口径:
       refresh + refresh_failures == 更新次数
       miss == 1(首次) + refresh_failures (+ 耗时超 60s 时的 TTL 额外 1 次)
     若构建没有刷新事件(旧逻辑: 每次更新直接失效), 退回校验 miss == 更新次数+1。
     逐步明细写 results/csv/myscale-cache-version-check.csv。

阶段 = --cache-levels × --sql-modes × --query-vectors × --churn-concurrency 的
笛卡尔积, 每阶段一行 CSV。

前置条件:
  * 服务端必须是带计划缓存的构建; 档位开关需要在会话级可设置
    (不可设置时会直接报错, 此时请改用 users.xml 档位 + 重启, 再以 keep 方式跑);
  * 需要开启 system.query_log (log_queries=1 且 query_log 未被关闭),
    命中计数从该表的 ProfileEvents 读取; 每阶段读完会 TRUNCATE 该表
    (--no-query-log / --no-clear-query-log 可分别关闭统计与清理);
  * 每阶段会执行 TRUNCATE + RESTORE, 需要存在快照
    Disk('backup_disk', '<表名>_backup'); TRUNCATE 后会等表真正为空 (最多 120s)
    再 RESTORE, 避免 Code: 608 "already contains some data"; 若一直非空,
    说明另有进程在写这张表。用 --backup-disk/--backup-name 改快照,
    不想恢复时加 --no-restore (此时各阶段起点受上一阶段写负载影响);
  * 被压测表必须是 myscale-churn.py 里 TABLE_BY_NO 的表 (序号 1-5 / 表名),
    否则后台写负载无法启动;
  * 查询向量取自数据集的 test/train key (--dataset 可覆盖), 不占用服务端读带宽。

用法:
  # 6 档位 × 写并发 1/2/4/8/16, 查询固定 8 并发 (raw 形态, 向量池 100)
  ./myscale-cache-hit-bench.py -t 4 --sql-modes raw --query-vectors 100 \
      --query-concurrency 8 --churn-concurrency 1 2 4 8 16

  # 三种字面量写法各跑一遍 (raw), 比较哪种写法命中率更高
  ./myscale-cache-hit-bench.py -t 4 --sql-modes raw \
      --sql-types normal cast cast_array --query-vectors 100 --churn-concurrency 0 8

  # 只跑开计划缓存的两档, raw 与 prepare 各一遍, 附纯查询基线
  ./myscale-cache-hit-bench.py -t 4 --cache-levels off_query_plan off_query_tree \
      --sql-types normal cast --query-vectors 100 --churn-concurrency 0 8

  # 沿用 users.xml 当前档位 (不下发 SET)
  ./myscale-cache-hit-bench.py -t 4 --cache-levels keep --churn-concurrency 0 8

  # 可复现实验 (写负载铺满整个 60s 窗口): 每 worker 每轮间隔 6s,
  # 60s = 10 轮/worker, 总轮数 = 10×并发, 并发越高更新越多
  ./myscale-cache-hit-bench.py -t 4 --sql-modes raw --query-vectors 100 \
      --query-concurrency 8 --churn-concurrency 1 2 4 8 16 \
      --merge-bench --measure bench --bench-duration 60

  # 复现 2026-12 旧实验 (更新窗口内 STOP MERGES 让 part 随轮数累积):
  # 6 档位 × 3 种写法 × 写并发 0/1/2/4/8/16，每 worker 每 6s 一轮铺满 60s，
  # 更新窗口按秒采样 update_parts_avg/max 以核对 part 累积与 QPS 衰减
  ./myscale-cache-hit-bench.py -t 4 \
      --cache-levels off off_rewrite off_query_plan off_query_tree \
                     off_rewrite_query_plan off_rewrite_query_tree \
      --sql-modes raw --sql-types normal cast cast_array \
      --query-vectors 1000 --query-concurrency 8 \
      --churn-concurrency 0 1 2 4 8 16 \
      --churn-steps 0 --churn-interval 6 \
      --measure bench --bench-duration 60 --baseline-bench-duration 0 \
      --stop-merges-during-update --no-merge-bench \
      --pressure-sample-interval 1

  # 可复现实验 (静态表): 先写完固定轮数再测查询, 窗口内无写负载
  ./myscale-cache-hit-bench.py -t 4 --sql-modes raw --query-vectors 100 \
      --query-concurrency 8 --churn-concurrency 1 2 4 \
      --churn-steps 10 --churn-mode prewrite \
      --measure bench --bench-duration 60

  # 删/插分批次 + 固定批次间隔 0.5s: 40 批次里 20 次删 20 次插,
  # 每批次只推进一次版本 (版本推进 ≈ 40), 查询窗口先起、写负载后起
  ./myscale-cache-hit-bench.py -t 4 --sql-modes raw --query-vectors 100 \
      --query-concurrency 8 --churn-concurrency 1 \
      --churn-steps 40 --churn-interval 0.5

  # 更新窗口的查询任务改成 recall-only (先起查询再起写负载, 窗口 >= 20s)
  ./myscale-cache-hit-bench.py -t 4 --cache-levels off off_query_plan \
      --churn-concurrency 1 --churn-steps 40 --churn-interval 0.5 \
      --recall-only --recall-queries 200 --recall-min-window 20

  # 单飞刷新对比: 同档位、同写负载下各跑一次 sf=0 与 sf=1, 对比更新段 QPS
  ./myscale-cache-hit-bench.py -t 4 --cache-levels off_query_plan \
      --sql-modes raw --sql-types cast --query-vectors 100 \
      --query-concurrency 8 --churn-concurrency 8 \
      --churn-steps 20 --churn-interval 1 --single-flight-refresh 0 1

  # 冒烟: bench / merge / post-merge 三个窗口都 10s, 先确认间隔与 merge 时长
  ./myscale-cache-hit-bench.py -t 4 --sql-modes raw --query-vectors 100 \
      --query-concurrency 8 --churn-concurrency 1 2 4 --smoke
"""

import argparse
import csv
import importlib.util
import json
import math
import os
import random
import re
import signal
import subprocess
import sys
import threading
import time

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
BENCH_DIR = os.path.dirname(SCRIPT_DIR)
WORKSPACE_DIR = os.environ.get(
    "BENCHMARK_WORKSPACE_DIR", os.path.dirname(os.path.dirname(BENCH_DIR)))
RESULTS_DIR = os.environ.get(
    "BENCHMARK_RESULTS_DIR", os.path.join(WORKSPACE_DIR, "results", "vector-benchmark"))
DATASETS_DIR = os.environ.get("BENCHMARK_DATASETS_DIR", os.path.join(WORKSPACE_DIR, "datasets"))
CHURN_SCRIPT = os.path.join(SCRIPT_DIR, "myscale-churn.py")
RUN_PY = os.path.join(BENCH_DIR, "run.py")
CONFIG_DIR = os.path.join(BENCH_DIR, "configurations")
JSON_DIR = os.path.join(RESULTS_DIR, "json")
# --recall-only 查询任务用的临时配置: 文件名排在 config.json 之后 (同名条目覆盖)
RECALL_TEMP_CONFIG = "zz-cache-hit-task.json"
DEFAULT_OUT = os.path.join(
    RESULTS_DIR, "csv", "myscale-cache-hit-under-load.csv")

# 数据版本陈旧时的刷新方式: 1=单飞刷新 (同一缓存 key 同时只让一个查询刷新数据快照,
# 其余并发查询等它刷新完直接命中), 0=每个发现陈旧的查询各自刷新。单独作为一个实验
# 维度 (--single-flight-refresh 0 1), 用来对比更新负载下的 QPS。
SINGLE_FLIGHT_SETTING = "query_plan_cache_single_flight_refresh"
# 数据版本校验/快照刷新开关的候选命名（MyScale 与 ClickHouse 方言）
DATA_VERSION_CHECK_ALIASES = (
    "query_plan_cache_data_version_check",
    "vector_query_plan_cache_data_version_check",
    "query_plan_cache_data_version_check",
)

# 需要记录到结果里的缓存相关设置 (存在即记录, 不存在则跳过)
CACHE_SETTINGS = (
    "vector_query_plan_cache",
    "vector_query_plan_cache_only_vector",
    "vector_only_cache_query_plan",
    "vector_query_plan_cache_ttl",
    "vector_query_plan_cache_max_entries",
    "vector_query_plan_cache_data_version_check",
    # 数据版本陈旧时"是否单飞刷新": 1=每个缓存 key 同一时刻只让一个查询刷新数据
    # 快照, 其余并发查询等它刷新完直接命中; 0=每个发现陈旧的查询各自刷新
    SINGLE_FLIGHT_SETTING,
    # 旧命名的三个开关: 与 CACHE_LEVELS 里的逻辑位对应, 有则一并透传给 benchmark
    "enable_query_plan_cache",
    "only_cache_query_tree",
    "use_query_cache",
    "enable_vector_rewrite",
)

# 6 个缓存档位, 与 run-benchmark-loop.sh 的 CACHE_LEVELS 一一对应。
# 逻辑位: use_query_cache / enable_vector_rewrite / plan_cache / only_tree
CACHE_LEVELS = {
    "off": {"use_query_cache": 0, "enable_vector_rewrite": 0,
            "plan_cache": 0, "only_tree": 0},
    "off_rewrite": {"use_query_cache": 0, "enable_vector_rewrite": 1,
                    "plan_cache": 0, "only_tree": 0},
    "off_query_plan": {"use_query_cache": 0, "enable_vector_rewrite": 0,
                       "plan_cache": 1, "only_tree": 0},
    "off_query_tree": {"use_query_cache": 0, "enable_vector_rewrite": 0,
                       "plan_cache": 1, "only_tree": 1},
    "off_rewrite_query_plan": {"use_query_cache": 0, "enable_vector_rewrite": 1,
                               "plan_cache": 1, "only_tree": 0},
    "off_rewrite_query_tree": {"use_query_cache": 0, "enable_vector_rewrite": 1,
                               "plan_cache": 1, "only_tree": 1},
}
KEEP_LEVEL = "keep"
CACHE_LEVEL_CHOICES = list(CACHE_LEVELS) + [KEEP_LEVEL]

# 查询语句形态, 与 myscale-benchmark.sh 的 SQL_TYPES 对齐:
#   normal / cast / cast_array 为默认三档, mixed / normal_random 仅 raw 支持
SQL_TYPES = ("normal", "cast", "cast_array", "mixed", "normal_random")
RAW_ONLY_SQL_TYPES = ("mixed", "normal_random")

# 逻辑位 -> 候选 setting 名 (按优先级): 服务端注册哪个就用哪个。
# 两代命名共存于不同构建, 因此每次运行先探测再下发; 新命名优先。
CACHE_SETTING_ALIASES = {
    "use_query_cache": ("use_query_cache",),
    "enable_vector_rewrite": ("enable_vector_rewrite",),
    "plan_cache": ("vector_query_plan_cache", "enable_query_plan_cache"),
    "only_tree": ("vector_only_cache_query_plan", "only_cache_query_tree"),
}

# 命中/未命中计数器: 只订阅与 PlanCache 相关的 profile events,
# 这样即使某些构建多出 QueryPlanCacheDataVersion* 事件也能一并记录。
PLAN_CACHE_EVENT_SQL = (
    "SELECT event, value FROM system.events "
    "WHERE event LIKE '%PlanCache%' OR event LIKE '%QueryPlanCache%'")

# 需要采集的 ProfileEvents (按源码 Common/ProfileEvents.cpp 精简):
#   查询树级 8 项 + 计划级 6 项; 每阶段从 system.query_log 一次读齐,
#   构建里不存在的事件该列自动为 0。
PLAN_CACHE_EVENTS = (
    # 查询树级
    "VectorQueryTreeCacheHits",
    "VectorQueryTreeCacheMisses",
    "VectorQueryTreeCacheWrites",
    "VectorQueryTreeCacheB1Writes",
    "VectorQueryTreeCacheB2FallbacksToB1",
    "VectorQueryTreeCacheBindFailures",
    "VectorQueryTreeCacheRestoreFailures",
    "VectorQueryTreeCacheRefreshFailures",
    # 计划级
    "QueryPlanCacheHits",
    "QueryPlanCacheMisses",
    "QueryPlanCacheCloneFailures",
    "QueryPlanCacheCollectFailures",
    "QueryPlanCacheReplaceFailures",
    "QueryPlanCacheTreeFallbacks",
    # 数据版本陈旧时的"用旧计划刷新数据": 成功则直接复用旧计划(不算 miss),
    # 失败才回退到用逻辑计划重新生成物理计划(会产生一次 miss)
    "QueryPlanCacheDataRefresh",
    "QueryPlanCacheDataRefreshFailures",
    # 数据版本变化导致缓存条目陈旧的次数 (用于和 churn 更新轮次对账)
    "QueryPlanCacheVersionInvalidations",
)

# 数据版本刷新事件 (版本陈旧 -> 用旧计划刷新数据)
DATA_REFRESH_EVENT = "QueryPlanCacheDataRefresh"
DATA_REFRESH_FAIL_EVENT = "QueryPlanCacheDataRefreshFailures"
# 数据版本推进/缓存条目陈旧次数 (每次更新应推进一次)
VERSION_INVALIDATION_EVENT = "QueryPlanCacheVersionInvalidations"
# 数据版本单调计数器的分来源全局统计 (system.events 全局 delta; 用于核对刷新次数)
VERSION_ADVANCE_TOTAL_EVENT = "QueryPlanCacheDataVersionAdvanceTotal"
VERSION_ADVANCE_EVENTS = (
    "QueryPlanCacheDataVersionAdvanceTotal",
    "QueryPlanCacheDataVersionAdvanceInsert",
    "QueryPlanCacheDataVersionAdvanceMutation",
    "QueryPlanCacheDataVersionAdvanceMerge",
    "QueryPlanCacheDataVersionAdvanceDDL",
    "QueryPlanCacheDataVersionAdvanceBackground",
)

FIELDS = [
    # --- 阶段标识与配置 ---
    "phase", "cache_level", "cache_settings", "measure", "query_task",
    # 数据版本陈旧的刷新方式: 1=单飞刷新(一个 key 同时只一个查询刷新), 0=并发各自刷新,
    # -1=档位未开计划缓存, 该维不适用
    "single_flight_refresh",
    # 数据版本校验/快照刷新: 1=命中时校验数据版本并刷新快照, 0=关闭校验(靠DML直接清缓存),
    # -1=档位未开计划缓存或服务端未注册该 setting
    "data_version_check",
    "sql_mode", "sql_type", "query_vectors", "churn_concurrency",
    "warmup_queries", "window_s",
    # === 第 0 段: 基线 (更新前的原始状态, 供"全部合并完是否恢复"对照) ===
    "baseline_qps", "baseline_mean_ms", "baseline_p95_ms", "baseline_p99_ms",
    "baseline_hits", "baseline_misses", "baseline_hit_rate",
    "baseline_all_hits", "baseline_all_misses", "baseline_all_hit_rate",
    # === 第 1 段: 更新段 (churn 写入 + 查询并行) ===
    # QPS = benchmark 报告值 (完成查询数 / 测量秒数); mean/p95/p99 同源
    "update_queries", "update_qps",
    "update_mean_ms", "update_p95_ms", "update_p99_ms", "update_status",
    # --recall-only 查询任务: 更新窗口内的召回率 (每轮 mean_precisions 的均值)
    "update_recall", "recall_rounds", "recall_queries",
    # 更新段命中率: hit_rate 为计划级查找命中, effective_hit_rate 扣掉
    # 常量回填失败(ReplaceFailures)后的真实复用率
    "hits", "misses", "hit_rate", "hit_basis", "effective_hit_rate",
    "tree_hits", "tree_misses", "tree_hit_rate",
    # 全缓存命中率: 计划命中 + 回退到查询树后命中的都算命中
    # (只统计真正被缓存服务、且不需要重新执行的查询)
    "all_hits", "all_misses", "all_hit_rate",
    # 更新段内全部计划缓存事件 (名=值;...) : 计划级 + 查询树级 + 写/回退/失败
    "plan_cache_events", "cache_hits_total", "cache_misses_total",
    "update_hit_rate", "update_plan_cache_events",
    # 数据版本陈旧时的"旧计划刷新数据"次数与失败次数 (成功=复用旧计划, 不算 miss)
    "data_refresh", "data_refresh_failures",
    # 更新窗口内的数据版本推进次数, 以及与 churn 更新轮次的对账结果
    "version_invalidations", "version_check",
    # 数据版本推进的分来源全局统计 + 刷新次数匹配判定
    "version_advance_total", "version_advance_insert", "version_advance_mutation",
    "version_advance_merge", "version_advance_ddl", "version_advance_background",
    "version_refresh_check",
    # 更新窗口内是否 SYSTEM STOP MERGES (参数: --stop-merges-during-update)
    "stop_merges_during_update",
    # 更新段的写负载证据: churn 完成的轮数 + 前后行数
    "update_churn_steps", "update_rows_before", "update_rows_after",
    # 更新窗口内每秒采样的表压力: active parts 均值/峰值、merges/mutations 峰值
    "update_parts_avg", "update_parts_max",
    "update_merges_max", "update_mutations_max",
    # 写批次形态: 1 = 每批次只做一种操作 (删/插交替, 一个批次推进一次版本)
    "churn_split_ops",
    # 整阶段 churn 统计: 实际总轮数 / 预期总轮数 / 单轮最长与平均耗时 (不含限速等待)
    "churn_rounds_total", "churn_rounds_expected",
    "churn_round_max_s", "churn_round_avg_s",
    # === 第 2 段: merge 段 (OPTIMIZE FINAL 合并成 1 个 part 期间, 查询并行) ===
    "merge_s", "merge_status", "merge_window_s", "merge_parts",
    "merge_qps", "merge_mean_ms", "merge_p95_ms", "merge_p99_ms",
    "merge_hits", "merge_misses", "merge_hit_rate",
    "merge_all_hits", "merge_all_misses", "merge_all_hit_rate",
    # === 第 2.5 段: 索引合并段 (parts 已为 1, 向量索引仍在新 part 上重建) ===
    # 在索引重建期间持续压查询直到 status 全部 Built, 用来量化"索引合并本身"
    # 对 QPS 的影响 (之前单 part 段偏低就是这个原因)。
    "index_merge_s", "index_merge_status", "index_merge_window_s",
    "index_merge_qps", "index_merge_mean_ms",
    "index_merge_p95_ms", "index_merge_p99_ms",
    "index_merge_hits", "index_merge_misses", "index_merge_hit_rate",
    "index_merge_all_hits", "index_merge_all_misses",
    "index_merge_all_hit_rate",
    "index_merge_bytes_start", "index_merge_bytes_end",
    # === 第 3 段: 单 part 段 (part 与索引都合并完成, 表只有 1 个 part) ===
    # 连跑两个窗口: single_part_* 是第一个 (冷缓存), single_part_warm_* 是紧接
    # 着的第二个 (热缓存)。两者对比可区分"冷启动代价"与"单 part 固有开销"。
    "single_part_qps", "single_part_mean_ms",
    "single_part_p95_ms", "single_part_p99_ms",
    "single_part_hits", "single_part_misses", "single_part_hit_rate",
    "single_part_all_hits", "single_part_all_misses", "single_part_all_hit_rate",
    "single_part_warm_qps", "single_part_warm_mean_ms",
    "single_part_warm_p95_ms", "single_part_warm_p99_ms",
    "single_part_warm_hits", "single_part_warm_misses",
    "single_part_warm_hit_rate",
    "single_part_warm_all_hits", "single_part_warm_all_misses",
    "single_part_warm_all_hit_rate",
    # 向量索引状态: 合并成 1 个 part 后索引要重建, 等它就绪才开始测量
    "index_ready_s", "index_status", "index_bytes_cold", "index_bytes_warm",
    # --- 收尾状态 ---
    "rows_after", "parts_before", "parts_after_update", "parts_after", "settings",
]

# benchmark 测量时显式下传的设置: 分析器开关与浮点解析方式会影响查询计划,
# 缓存相关项决定 benchmark 的查询是否真的走计划缓存。不下传的话
# clickhouse-benchmark 会用编译期默认值覆盖 users.xml 里的 profile 配置,
# 导致 bench 的缓存状态与命中率阶段不一致。
BENCH_SETTING_NAMES = ("allow_experimental_analyzer",) + CACHE_SETTINGS


def load_churn():
    """按文件路径加载 myscale-churn.py, 复用它的 Conn / 表映射 / 数据集解析。"""
    spec = importlib.util.spec_from_file_location("myscale_churn", CHURN_SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def resolve_table(churn, spec, dim=0):
    """把 4 / Benchmark_768_1m / 任意表名 解析成表条目。

    ``dim > 0`` 时允许 TABLE_BY_NO 之外的任意表名(如 run.py 建出的
    ``Benchmark_768_1m_hnswflat_ef_c200_m8``), 与 myscale-churn.py 保持一致。
    """
    entries = churn.resolve_tables([spec], dim)
    if not entries:
        raise SystemExit("错误: 无法解析表 %r" % spec)
    return entries[0]


def format_vector(vec):
    """向量 -> MyScale distance() 可接受的字面量文本。"""
    return "[" + ",".join("%.6f" % v for v in vec) + "]"


def raw_literal(vec, sql_type):
    """按 SQL 形态生成向量字面量 (对应 myscale-benchmark.sh 的 SQL_TYPES)。"""
    lit = format_vector(vec)
    if sql_type == "normal":
        return lit
    if sql_type == "cast":
        return "cast('%s','Array(Float32)')" % lit
    if sql_type == "cast_array":
        return "CAST(%s AS Array(Float32))" % lit
    raise ValueError("未知 SQL 形态: %s" % sql_type)


def build_raw_sql(table, vec_col, ef, topk, literal, pad=0):
    """pad: 在 "id," 之后额外补的空格数 (normal_random 形态用, pad=0 即标准 1 个空格)。"""
    return ("SELECT id,%sdistance('ef_s=%s')(%s, %s) AS dis FROM %s "
            "ORDER BY dis ASC LIMIT %d"
            % (" " * (pad + 1), ef, vec_col, literal, table, topk))


def build_prepare_sql(table, vec_col, ef, topk, expr):
    """expr 是参数占位表达式 (数组参数或字符串参数), 由 prepare_param() 给出。"""
    return ("SELECT id, distance('ef_s=%s')(%s, %s) AS dis FROM %s "
            "ORDER BY dis ASC LIMIT %d"
            % (ef, vec_col, expr, table, topk))


def prepare_param(args, sql_type):
    """prepare 形态的 (参数名, 占位表达式): cast 用字符串参数, 其余用数组参数。"""
    if sql_type == "cast":
        name = args.prep_param_text
        return name, "cast({%s:String}, 'Array(Float32)')" % name
    if sql_type == "cast_array":
        return (args.prep_param,
                "CAST({%s:Array(Float32)} AS Array(Float32))" % args.prep_param)
    return args.prep_param, "{%s:Array(Float32)}" % args.prep_param


def expand_raw_sqls(args, table, vecs, sql_type):
    """按形态展开本阶段的全部 SELECT 文本。

    normal / cast / cast_array: 每个向量一条;
    mixed:                      每个向量连续 3 条 (normal / cast / cast_array);
    normal_random:              2N 条, 第 j 条在 "id," 后补 j 个空格 (空白扰动)。
    """
    if sql_type == "mixed":
        out = []
        for v in vecs:
            for sub in ("normal", "cast", "cast_array"):
                out.append(build_raw_sql(table, args.vec_col, args.ef, args.topk,
                                         raw_literal(v, sub)))
        return out
    if sql_type == "normal_random":
        out = []
        for j in range(len(vecs) * 2):
            out.append(build_raw_sql(table, args.vec_col, args.ef, args.topk,
                                     raw_literal(vecs[j % len(vecs)], "normal"),
                                     pad=j + 1))
        return out
    return [build_raw_sql(table, args.vec_col, args.ef, args.topk,
                          raw_literal(v, sql_type)) for v in vecs]


def load_query_vectors(churn, args, info, count):
    """从数据集 test/train 里取 count 条查询向量; 无数据集时按 seed 生成。"""
    dim = args.dim or info["dim"]
    if args.no_dataset:
        rng = random.Random(args.seed)
        return [[rng.random() for _ in range(dim)] for _ in range(count)]

    path = churn.resolve_dataset_path(args, info)
    if not path:
        # 自动关联的数据集文件缺失: 与 churn 一致, 退回按 seed 生成随机向量
        rng = random.Random(args.seed)
        return [[rng.random() for _ in range(dim)] for _ in range(count)]
    import h5py
    with h5py.File(path, "r") as f:
        key = args.dataset_key if args.dataset_key in f else (
            "test" if "test" in f else "train")
        dset = f[key]
        rng = random.Random(args.seed)
        idx = rng.sample(range(dset.shape[0]), min(count, dset.shape[0]))
        vecs = [dset[i].astype("float32").tolist() for i in idx]
    if len(vecs) < count:
        raise SystemExit("数据集 %s[%s] 只有 %d 行, 不足 %d 条查询向量"
                         % (path, key, len(vecs), count))
    print("查询向量: %s[%s], 取 %d 条 (dim=%d)" % (path, key, count, len(vecs[0])),
          flush=True)
    return vecs


def percentile(sorted_vals, p):
    if not sorted_vals:
        return 0.0
    idx = int(round((len(sorted_vals) - 1) * p))
    return sorted_vals[idx]


def plan_cache_counters(conn):
    """读取 system.events 中所有 PlanCache 相关计数 (累计值)。"""
    try:
        rows = conn.query(PLAN_CACHE_EVENT_SQL)
    except Exception as exc:  # noqa: BLE001 - 读不到就退回"不可用"
        print("  (warn) 读取 system.events 失败: %s" % exc, file=sys.stderr, flush=True)
        return {}
    return {str(r[0]): int(r[1]) for r in rows}


def version_advance_snapshot(conn):
    """读取 QueryPlanCacheDataVersionAdvance* 全局计数器的当前累计值。"""
    try:
        rows = conn.query(
            "SELECT event, value FROM system.events WHERE event IN (%s) "
            "SETTINGS system_events_show_zero_values=1"
            % ",".join("'%s'" % n for n in VERSION_ADVANCE_EVENTS))
    except Exception as exc:  # noqa: BLE001
        print("  (warn) 读取数据版本推进统计失败: %s" % exc, file=sys.stderr, flush=True)
        return {}
    return {str(r[0]): int(r[1] or 0) for r in rows}


def version_advance_delta(before, after):
    """计算窗口内数据版本推进分来源增量; 旧构建没有这些事件时返回空 dict。"""
    if not before or not after:
        return {}
    return {k: after.get(k, 0) - before.get(k, 0)
            for k in VERSION_ADVANCE_EVENTS}


# 两代构建的计划缓存方言: (名称, 清空语句, 命中事件, 未命中事件)
# ck = 新构建 (vector_query_plan_cache 系), ms = MyScale 老构建 (enable_query_plan_cache 系)
PLAN_CACHE_DIALECTS = (
    ("ck", "SYSTEM DROP VECTOR QUERY PLAN CACHE",
     "VectorQueryPlanCacheHits", "VectorQueryPlanCacheMisses"),
    ("ms", "SYSTEM DROP QUERY PLAN CACHE",
     "QueryPlanCacheHits", "QueryPlanCacheMisses"),
)


def detect_dialect(conn):
    """按 system.events / system.settings 判断构建方言。

    返回 dict(name, clear_sql, hit, miss); 两者都判不出来时返回 None。

    注意: 实测该构建的 ``system.events`` **只列出已触发过(值非 0)的事件**,
    服务刚启动、还没跑过带缓存的查询时, 计划缓存事件根本不在列表里。
    因此事件探测失败时退回 ``system.settings``: 注册了新命名
    (``vector_query_plan_cache`` 系) 就是 ck 方言, 注册了旧命名
    (``enable_query_plan_cache`` 系) 就是 ms 方言。
    """
    counters = plan_cache_counters(conn)
    for name, clear_sql, hit, miss in PLAN_CACHE_DIALECTS:
        if hit in counters and miss in counters:
            return {"name": name, "clear_sql": clear_sql, "hit": hit, "miss": miss}
    known = list_settings(conn)
    if "vector_query_plan_cache" in known or "vector_only_cache_query_plan" in known:
        name, clear_sql, hit, miss = PLAN_CACHE_DIALECTS[0]
        return {"name": name, "clear_sql": clear_sql, "hit": hit, "miss": miss}
    if "enable_query_plan_cache" in known or "only_cache_query_tree" in known:
        name, clear_sql, hit, miss = PLAN_CACHE_DIALECTS[1]
        return {"name": name, "clear_sql": clear_sql, "hit": hit, "miss": miss}
    return None


def check_backup_exists(conn, disk, backup):
    """确认 Disk 上是否已有该快照 (True/False); 无法判断时返回 None。

    ``restore_table`` 是"先 TRUNCATE 再 RESTORE", 快照不存在时数据会先被清空
    (自定义表通常没有快照, 如 run.py 生成的 ``Benchmark_*_ef_c100_m8``)。
    这里先看 ``system.disks.path`` 下有没有同名目录; 读不到磁盘信息返回 None,
    保持原行为交给 RESTORE 报错。
    """
    try:
        rows = conn.query("SELECT path FROM system.disks WHERE name = '%s'" % disk)
        if not rows:
            return None
        path = str(rows[0][0] or "")
        if not path:
            return None
        return os.path.isdir(os.path.join(path, backup))
    except Exception:  # noqa: BLE001 - 判断不了就不拦截
        return None


def restore_table(conn, table, backup, disk, timeout=120.0):
    """TRUNCATE + RESTORE 把表恢复到备份快照, 返回耗时秒数。

    TRUNCATE 之后必须先确认表真的空了再 RESTORE: 否则服务端会报
    Code: 608 "it already contains some data" (TRUNCATE 与残留写入/后台
    merge 存在竞态, 也可能是另一个实例仍在写同一张表)。
    """
    if check_backup_exists(conn, disk, backup) is False:
        raise RuntimeError(
            "备份 Disk('%s', '%s') 不存在 (磁盘目录下没有该快照), 已中止且未清空表; "
            "请改用 --no-restore, 或先对 %s 创建快照" % (disk, backup, table))
    t0 = time.time()
    last_exc = None
    for attempt in range(1, 4):
        conn.command("TRUNCATE TABLE %s" % table)
        deadline = time.time() + timeout
        while True:
            rows = count_rows(conn, table)
            if rows == 0:
                break
            if rows < 0:
                raise RuntimeError("无法确认表 %s 是否已清空 (count 查询失败)" % table)
            if time.time() > deadline:
                raise RuntimeError(
                    "TRUNCATE 后表仍非空 (rows=%d, 等待 %.0fs): 可能有其它进程在写这张表"
                    % (rows, timeout))
            time.sleep(0.2)
        try:
            conn.command("RESTORE TABLE %s FROM Disk('%s', '%s')"
                         % (table, disk, backup))
            last_exc = None
            break
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if attempt >= 3 or "already contains some data" not in str(exc):
                raise
            time.sleep(1.0)
    if last_exc is not None:
        raise last_exc
    rows = count_rows(conn, table)
    if rows <= 0:
        raise RuntimeError("RESTORE 后表为空, 请检查备份 %s/%s" % (disk, backup))
    return time.time() - t0



def cache_settings(conn):
    sql = ("SELECT name, value FROM system.settings WHERE name IN (%s)"
           % ",".join("'%s'" % n for n in CACHE_SETTINGS))
    try:
        rows = conn.query(sql)
    except Exception:  # noqa: BLE001
        return {}
    return {str(r[0]): str(r[1]) for r in rows}


def list_settings(conn):
    """服务端已注册的 setting 名集合 (失败时返回空集, 后续退回 SET 探针)。"""
    try:
        return {str(r[0]) for r in conn.query("SELECT name FROM system.settings")}
    except Exception:  # noqa: BLE001
        return set()


def try_set(conn, name, value):
    """SET 探针: 区分"未注册"和"注册了但不出现在 system.settings 列表"。"""
    try:
        conn.command("SET %s = %d" % (name, value))
        return True
    except Exception:  # noqa: BLE001
        return False


def resolve_cache_level(conn, level, known=None):
    """把档位名解析成 {服务端实际 setting 名: 0/1}。

    逻辑位按 CACHE_SETTING_ALIASES 的优先级挑一个服务端认识的名字:
    先查 system.settings, 查不到再做 SET 探针; 两者都不行则报错,
    说明该构建不支持这一档 (需要改 users.xml + 重启)。
    """
    if level == KEEP_LEVEL:
        return {}
    flags = CACHE_LEVELS[level]
    known = list_settings(conn) if known is None else known
    out, missing = {}, []
    for logical, value in flags.items():
        picked = None
        for name in CACHE_SETTING_ALIASES[logical]:
            if name in known or try_set(conn, name, value):
                picked = name
                break
        if picked is None:
            missing.append("%s(%s)" % (logical, "/".join(CACHE_SETTING_ALIASES[logical])))
        else:
            out[picked] = value
    if missing:
        raise SystemExit(
            "错误: 档位 %s 的开关在当前服务端不可设置: %s\n"
            "      请确认服务端构建包含计划缓存; 只支持 users.xml 的场景请先用"
            "run-benchmark-loop.sh 切档并重启, 再用 --cache-levels keep 复测"
            % (level, ", ".join(missing)))
    return out


def apply_settings(conn, settings):
    """把档位设置下发到一条查询连接 (SET 不拼进 SELECT 文本)。"""
    for name, value in settings.items():
        conn.command("SET %s = %d" % (name, value))


def active_parts(conn, table):
    try:
        return int(conn.query(
            "SELECT count() FROM system.parts WHERE table='%s' AND active" % table)[0][0])
    except Exception:  # noqa: BLE001
        return -1


def parts_total(conn, table):
    """全部 part 数 (含 inactive), 用于识别"索引搬迁把所有 part 变 inactive"的瞬时态。"""
    try:
        return int(conn.query(
            "SELECT count() FROM system.parts WHERE table='%s'" % table)[0][0])
    except Exception:  # noqa: BLE001
        return -1


def wait_table_settled(conn, table, timeout=300.0, when="", stable_s=2.0):
    """等后台 merge/mutation 结束且 active parts 连续 stable_s 秒不变。

    只看 system.merges 会漏掉"合并任务刚排上队但还没出现在 merges 里"的空档,
    导致两次实验在采样时分别拿到 5 / 15 之类的不同 part 数。这里额外要求
    part 数连续一段时间不变, 采到的才是真正的稳定态。超时后照常返回。
    """
    t0 = time.time()
    deadline = t0 + timeout
    last_parts = -2
    stable_since = None
    while True:
        try:
            n = int(conn.query(
                "SELECT count() FROM system.merges WHERE table='%s'" % table)[0][0])
            m = int(conn.query(
                "SELECT count() FROM system.mutations "
                "WHERE table='%s' AND is_done=0" % table)[0][0])
            parts = active_parts(conn, table)
        except Exception:  # noqa: BLE001
            return
        now = time.time()
        # active parts 为 0 但确实还有 part: 向量索引正在 part 之间搬迁, 这是
        # 瞬时状态 (此时 SELECT count() 也会返回 0), 不能当成"已收尾"
        if parts == 0 and parts_total(conn, table) > 0:
            last_parts = -2
            stable_since = None
        elif n == 0 and m == 0:
            if parts == last_parts:
                if stable_since is not None and now - stable_since >= stable_s:
                    cost = now - t0
                    if cost > 1.0:
                        print("    %s等待后台收尾: %.1fs (parts=%d)"
                              % (when, cost, parts), flush=True)
                    return
            else:
                last_parts = parts
                stable_since = now
        else:
            last_parts = parts
            stable_since = None
        if now >= deadline:
            print("    (warn) %s等待 merge/mutation 收尾超时 (%.0fs, merges=%d, "
                  "mutations=%d, parts=%d), 直接采样"
                  % (when, timeout, n, m, parts), file=sys.stderr, flush=True)
            return
        time.sleep(0.5)


def vector_index_state(conn, table, database="default"):
    """采向量索引状态, 返回 dict(status, built, index_bytes)。

    status: system.vector_indices 的 "name=status;..." (MyScale: Built 表示构建完成);
            查询不可用时为空串。
    built:  全部索引都是 Built 时为 True, 已知未完成时 False, 查不到时为 None。
    index_bytes: active part 的 secondary_indices_compressed_bytes 之和; 索引在
            合并/重建期间会持续变化, 用它判断"索引是否还在被重写"。
    """
    state = {"status": "", "built": None, "index_bytes": -1}
    try:
        rows = conn.query(
            "SELECT name, status FROM system.vector_indices "
            "WHERE database='%s' AND table='%s'" % (database, table))
        state["status"] = ";".join("%s=%s" % (r[0], r[1]) for r in rows)
        state["built"] = bool(rows) and all(str(r[1]) == "Built" for r in rows)
    except Exception:  # noqa: BLE001
        pass
    try:
        value = conn.query(
            "SELECT sum(secondary_indices_compressed_bytes) FROM system.parts "
            "WHERE table='%s' AND active" % table)[0][0]
        state["index_bytes"] = int(value or 0)
    except Exception:  # noqa: BLE001
        pass
    return state


def wait_vector_index_ready(conn, table, timeout, when, database="default"):
    """等向量索引在新 part 上重建完成 (system.vector_indices.status 全部 Built)。

    merge 出来的 part 是全新的, 向量索引要在它上面重建; 期间查询要么退化、
    要么和建索引抢 CPU/IO, 单 part 窗口直接开测会拿到偏低的 QPS。这里等到
    status=Built 再开始测量, 并把等待时长返回给调用方写进 CSV。
    返回 (是否就绪, 等待秒数, 最后采到的 state); 查不到索引时视为就绪。
    """
    t0 = time.time()
    last = None
    while True:
        state = vector_index_state(conn, table, database)
        last = state
        if state["built"] is None:
            # 该构建没有 system.vector_indices (或无记录), 无法判断, 直接放行
            return True, time.time() - t0, state
        if state["built"]:
            cost = time.time() - t0
            if cost > 1.0:
                print("    %s等待向量索引就绪: %.1fs -> %s"
                      % (when, cost, state["status"]), flush=True)
            return True, cost, state
        if time.time() - t0 >= timeout:
            print("    (warn) %s等待向量索引就绪超时 (%.0fs, 当前 %s); "
                  "窗口内 QPS 可能被建索引拖低"
                  % (when, timeout, state["status"]), file=sys.stderr, flush=True)
            return False, time.time() - t0, last
        time.sleep(1.0)


def count_rows(conn, table):
    try:
        return int(conn.query("SELECT count() FROM %s" % table)[0][0])
    except Exception:  # noqa: BLE001
        return -1


def sample_update_pressure(conn, table):
    """采样更新窗口内的表压力，返回 ``(active_parts, merges, pending_mutations)``。"""
    sql = (
        "SELECT "
        "(SELECT count() FROM system.parts WHERE table='%s' AND active), "
        "(SELECT count() FROM system.merges WHERE table='%s'), "
        "(SELECT count() FROM system.mutations WHERE table='%s' AND is_done=0)"
        % (table, table, table)
    )
    row = conn.query(sql)[0]
    return tuple(int(v or 0) for v in row)


def start_pressure_monitor(conn, table, interval=1.0):
    """后台采样更新窗口内的 parts/merges/mutations，返回 ``(stop_event, thread, samples)``。"""
    stop_event = threading.Event()
    samples = []

    def _run():
        while True:
            try:
                samples.append(sample_update_pressure(conn, table))
            except Exception:  # noqa: BLE001
                pass
            if stop_event.wait(interval):
                break

    thread = threading.Thread(target=_run, name="pressure-monitor", daemon=True)
    thread.start()
    return stop_event, thread, samples


def churn_steps(log_path):
    """数 churn 日志里已完成的轮数 (每轮输出一行 "] step i/N")。

    用于证明 benchmark 窗口内写负载确实在推进, 而不是"表被冻结后测静态 QPS"。
    """
    if not log_path:
        return 0
    try:
        with open(log_path) as fh:
            return fh.read().count("] step ")
    except OSError:
        return 0


CHURN_ROUND_DT_RE = re.compile(r"\] step \d+/\d+:.*?dt=([0-9.]+)s")
CHURN_OP_RE = re.compile(r"(delete|insert) (\d+)")


def churn_op_batches(log_path):
    """统计 churn 日志里实际执行的删/插批次数 (只数行数 > 0 的批次)。

    每行形如
      split_ops: "[w1] step 1/20: delete 2000 pending=2000 dt=0.31s"
      非 split : "[w1] step 1/10: delete 2000 insert 2000 pending=0 dt=0.41s"
    一批删除/插入就是一次可能推进数据版本的写操作, 所以这两个计数比"轮数"更贴近
    版本推进的期望次数 (split 下一轮只做一件事, 非 split 下一轮做两件)。
    """
    if not log_path:
        return 0, 0
    try:
        with open(log_path) as fh:
            text = fh.read()
    except OSError:
        return 0, 0
    deletes = inserts = 0
    for line in text.splitlines():
        if "] step " not in line:
            continue
        for op, n in CHURN_OP_RE.findall(line):
            if int(n) <= 0:
                continue
            if op == "delete":
                deletes += 1
            else:
                inserts += 1
    return deletes, inserts


def churn_round_stats(log_path):
    """从 churn 日志统计整阶段的轮数与单轮耗时 (不含限速等待)。

    每行形如 "[w1] step 3/60: delete 2000 insert 2000 pending=2000 dt=0.412s",
    dt 是这一轮 delete+insert 的实际耗时。返回 (轮数, 最长 dt, 平均 dt);
    日志缺失或无 dt 字段时返回 (0, -1.0, -1.0)。
    """
    if not log_path:
        return 0, -1.0, -1.0
    try:
        with open(log_path) as fh:
            vals = [float(x) for x in CHURN_ROUND_DT_RE.findall(fh.read())]
    except OSError:
        return 0, -1.0, -1.0
    if not vals:
        return 0, -1.0, -1.0
    return len(vals), max(vals), sum(vals) / len(vals)


def query_log_events(conn, table, start_ts, end_ts, extra=()):
    """从 system.query_log 汇总时间窗内计划缓存相关 ProfileEvents。

    extra 用于补充"本构建方言"的命中/未命中事件名 (如新构建的
    VectorQueryPlanCacheHits/Misses), 与 PLAN_CACHE_EVENTS 去重合并。
    数据源是服务端写入的 ProfileEvents 映射 (每条结束的 SELECT 一行),
    不依赖文本日志, 不受日志级别 / 阶段行是否被注释影响, 也不干扰 QPS 测量。
    返回 ({事件名: 计数}, SELECT 条数); 读取失败返回 ({}, -1)。
    """
    names = list(PLAN_CACHE_EVENTS)
    for n in extra:
        if n and n not in names:
            names.append(n)
    try:
        conn.command("SYSTEM FLUSH LOGS")
    except Exception as exc:  # noqa: BLE001
        print("  (warn) SYSTEM FLUSH LOGS 失败: %s" % exc, file=sys.stderr, flush=True)
    cols = ", ".join("sum(ProfileEvents['%s']) AS `%s`" % (n, n) for n in names)
    sql = (
        "SELECT %s, count() AS _n FROM system.query_log "
        "WHERE type = 'QueryFinish' "
        "AND event_time_microseconds >= toDateTime64(%.6f, 6) "
        "AND event_time_microseconds <= toDateTime64(%.6f, 6) "
        "AND query LIKE 'SELECT%%' AND query LIKE '%%%s%%'"
        % (cols, start_ts, end_ts, table))
    try:
        rows = conn.query(sql)
    except Exception as exc:  # noqa: BLE001
        print("  (warn) 读取 system.query_log 失败: %s" % exc, file=sys.stderr, flush=True)
        return {}, -1
    if not rows:
        return {}, 0
    vals = rows[0]
    events = {name: int(val or 0) for name, val in zip(names, vals[:-1])}
    return events, int(vals[-1] or 0)


def clear_query_log(conn):
    """清空 system.query_log: 避免历史行干扰统计并控制磁盘占用。

    每阶段读完本窗口后调用一次; 失败只告警 (不影响压测)。
    """
    try:
        conn.command("SYSTEM FLUSH LOGS")
    except Exception:  # noqa: BLE001 - 尽力而为
        pass
    for sql in ("TRUNCATE TABLE system.query_log",
                "ALTER TABLE system.query_log DELETE WHERE 1"):
        try:
            conn.command(sql)
            return True
        except Exception as exc:  # noqa: BLE001
            last = exc
    print("  (warn) 清空 system.query_log 失败: %s" % last, file=sys.stderr, flush=True)
    return False


def rate_of(hits, misses):
    """命中率; 任一侧为负或总数为 0 时返回 None。"""
    if hits is None or misses is None or hits < 0 or misses < 0:
        return None
    total = hits + misses
    return (hits / total) if total > 0 else None


def cache_rates(events, hit_event, miss_event, basis):
    """从一段窗口的 ProfileEvents 算出计划级与全缓存两个口径的命中率。

    basis=plan: hits/misses 取计划级, all = 计划命中 - ReplaceFailures + 树命中;
    basis=tree (only_cache_query_tree 档位): 计划层被跳过, hits/misses 取树级,
    all 与计划级相同。
    """
    tree_hits = events.get("VectorQueryTreeCacheHits", 0)
    tree_misses = events.get("VectorQueryTreeCacheMisses", 0)
    if basis == "tree":
        hits, misses = tree_hits, tree_misses
    else:
        hits = events.get(hit_event, 0)
        misses = events.get(miss_event, 0)
    total = max(hits + misses, 0)
    if basis == "plan":
        replace_fail = (events.get("QueryPlanCacheReplaceFailures", 0)
                        or events.get("VectorQueryPlanCacheReplaceFailures", 0))
        all_hits = max(hits - replace_fail, 0) + max(tree_hits, 0)
    else:
        all_hits = max(tree_hits, 0)
    all_hits = min(all_hits, total)
    return {
        "hits": hits, "misses": misses,
        "hit_rate": rate_of(hits, misses),
        "all_hits": all_hits, "all_misses": max(total - all_hits, 0),
        "all_hit_rate": (float(all_hits) / total) if total > 0 else None,
    }


def effective_hit_rate(events, hits, misses, failure_event):
    """真实复用率: 扣掉"命中后又失败"的次数。

    计划级命中在查找时即计数 (VectorQueryPlanCache::Reader::hasCacheEntryForKey),
    随后 replaceConstantsInQueryPlan 失败会再记一次 ReplaceFailures, 该查询
    实际并未复用计划; 查询树级则对应 RestoreFailures。hit_rate 会高估收益,
    这一列给出扣除后的值。
    """
    if hits is None or misses is None or hits < 0 or misses < 0:
        return None
    total = hits + misses
    if total <= 0:
        return None
    fails = events.get(failure_event, 0)
    return max(hits - fails, 0) / total


def events_str(events):
    """把事件计数序列化成 "名=值;..." (只保留非零项, 便于 CSV 阅读)。"""
    return ";".join("%s=%d" % (k, v) for k, v in sorted(events.items()) if v)


def bench_val(report, key, fmt="%.1f"):
    """从 benchmark 报告 dict 取一项并格式化; 缺省返回 NA。"""
    value = (report or {}).get(key)
    return (fmt % value) if value is not None else "NA"


def read_settings(conn, names):
    """读取服务端实际生效的 setting 值, 供 benchmark 显式下传。"""
    sql = ("SELECT name, value FROM system.settings WHERE name IN (%s)"
           % ",".join("'%s'" % n for n in names))
    try:
        rows = conn.query(sql)
    except Exception:  # noqa: BLE001
        return {}
    return {str(r[0]): str(r[1]) for r in rows}


def write_bench_sql_file(path, sql_mode, sqls, params, param):
    """写 clickhouse benchmark 用的 SQL 文件 (每条语句一行, 以分号结尾)。

    raw:     K 条完整 SELECT;
    prepare: 每个向量一组 "SET param_<名>='...';" + "SELECT ...;" (1:1),
             用多个 --concurrency 1 进程保证 SET/SELECT 落在同一连接。
    """
    with open(path, "w") as f:
        if sql_mode == "raw":
            for sql in sqls:
                f.write(sql + ";\n")
        else:
            for p in params:
                f.write("SET param_%s = '%s';\n" % (param, p))
                f.write(sqls[0] + ";\n")


def _parse_latency_values(tokens):
    """把 ["0.010", "sec.", "0.020", "ms."] 转成毫秒列表。"""
    vals = []
    for i in range(0, len(tokens) - 1, 2):
        try:
            v = float(tokens[i])
        except ValueError:
            continue
        if not tokens[i + 1].startswith("ms"):
            v *= 1000.0
        vals.append(v)
    return vals


def parse_bench_report(text, concurrency):
    """解析 clickhouse benchmark 的结束报告 -> (qps, mean_ms, p95_ms, p99_ms)。

    报告写 stderr, 形如:
        QPS: 1234.567
        Avg Latency    0.800 sec.
        95.000%        1.100 ms.
    多连接时同一行可能有多列 (取平均)。
    """
    qps = sum(float(m.group(1)) for m in re.finditer(r"QPS:\s*([0-9.]+)", text))
    percentile = {}
    mean_vals = []
    for line in text.splitlines():
        # 报告里 "标签<TAB>数值 单位", 按任意空白切分后, 数值与单位成对出现
        parts = line.split()
        if not parts:
            continue
        if len(parts) >= 3 and parts[0] == "Avg" and parts[1] == "Latency":
            mean_vals.extend(_parse_latency_values(parts[2:]))
        elif parts[0].endswith("%"):
            try:
                p = float(parts[0][:-1])
            except ValueError:
                continue
            vals = _parse_latency_values(parts[1:])
            if vals:
                percentile[p] = sum(vals) / len(vals)
    if mean_vals:
        mean = sum(mean_vals) / len(mean_vals)
    else:
        mean = concurrency * 1000.0 / qps if qps > 0 else 0.0
    p95 = percentile.get(95.0, 0.0)
    p99 = percentile.get(99.0, 0.0)
    return qps, mean, p95, p99


def run_benchmark(args, sql_file, bench_settings, sql_mode,
                  duration=None, stop_event=None):
    """用 clickhouse benchmark 测端到端 QPS/延迟 (与 myscale-benchmark.sh 同口径)。

    raw:     单进程 --concurrency C;
    prepare: C 个 --concurrency 1 进程 (SET 与 SELECT 必须同连接),
             QPS 只统计 SELECT (1:1 文件即 ×0.5), mean ×2, p95/p99 取平均。
    duration 为空时用 --bench-duration; stop_event 被置位时给 benchmark 发
    SIGINT, 让它打印已经跑出的报告后退出 (用于"merge 结束时立即收尾窗口")。
    返回 dict(qps, mean_ms, p95_ms, p99_ms); 失败抛 RuntimeError。
    """
    dur = args.bench_duration if duration is None else duration
    common = [
        args.bench_bin, "benchmark",
        "--host", args.host,
        "--port", str(args.port),
        "--timelimit", "%.1f" % dur,
        "--delay", "0",
        "--iterations", "0",
        "--use-millisecond-time",
    ]
    for name, value in sorted(bench_settings.items()):
        common.append("--%s=%s" % (name, value))
    print("    bench 设置: %s | concurrency=%d"
          % (" ".join("--%s=%s" % kv for kv in sorted(bench_settings.items())) or "(无)",
             args.query_concurrency), flush=True)

    procs = []
    files = []
    try:
        if sql_mode == "raw":
            fh = open(sql_file, "r")
            files.append(fh)
            procs.append(subprocess.Popen(
                common + ["--concurrency", str(args.query_concurrency)],
                stdin=fh, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                text=True))
        else:
            for _ in range(args.query_concurrency):
                fh = open(sql_file, "r")
                files.append(fh)
                procs.append(subprocess.Popen(
                    common + ["--concurrency", "1"],
                    stdin=fh, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                    text=True))
        texts = []
        deadline = time.time() + dur * 3 + 120
        interrupted = set()
        # 等待窗口结束; merge 阶段用 stop_event 提前收尾 (SIGINT 会打印报告)
        while True:
            alive = [p for p in procs if p.poll() is None]
            if not alive:
                break
            if stop_event is not None and stop_event.is_set():
                for p in alive:
                    try:
                        p.send_signal(signal.SIGINT)
                    except OSError:
                        pass
                    interrupted.add(id(p))
                break
            if time.time() > deadline:
                for p in alive:
                    p.kill()
                break
            time.sleep(0.1)
        for proc in procs:
            out, err = proc.communicate()
            if proc.returncode != 0 and id(proc) not in interrupted:
                raise RuntimeError("benchmark 退出码 %s: %s"
                                   % (proc.returncode, (err or "")[-300:]))
            texts.append(err or "")
    finally:
        for fh in files:
            fh.close()
        for proc in procs:
            if proc.poll() is None:
                proc.kill()

    qps_sum = 0.0
    mean_sum = p95_sum = p99_sum = 0.0
    for text in texts:
        q, m, p95, p99 = parse_bench_report(text, 1 if sql_mode == "prepare"
                                            else args.query_concurrency)
        qps_sum += q
        mean_sum += m
        p95_sum += p95
        p99_sum += p99
    n = max(len(texts), 1)
    if sql_mode == "prepare":
        # 1:1 文件: SET 与 SELECT 各占一半, QPS 只算 SELECT, mean 还原一次逻辑查询
        qps_sum *= 0.5
        mean_sum *= 2.0
    return {"qps": qps_sum, "mean_ms": mean_sum / n,
            "p95_ms": p95_sum / n, "p99_ms": p99_sum / n}


def run_merge_window(args, conn, churn, table, sql_file, bench_settings, sql_mode,
                     hit_event, miss_event, hit_basis):
    """更新结束后把表合并成 1 个 part, 测 merge 期间查询受影响程度。

    为什么不能只发一次 OPTIMIZE FINAL: 实测该命令会很快返回 (0.0x s) 但
    active part 数并没有立刻变成 1 —— 合并由后台继续推进, 所以必须"边轮询
    part 数边重发 OPTIMIZE", 直到真的只剩 1 个 part 才算 merge 完成。

    流程:
      1. 后台连接循环: 轮询 active parts, >1 且距上次触发 >=5s 就再发一次
         OPTIMIZE TABLE ... FINAL; parts<=1 视为完成, 超过 --merge-timeout 记为超时;
      2. 同时用 benchmark 压查询, merge 一结束就发 SIGINT 收尾; 窗口上限
         --merge-bench-duration (0 = 跟随整个 merge, 不设上限);
      3. parts 降到 1 之后, 向量索引还要在这个新 part 上重建: 在索引合并期间
         继续压查询, 直到 status 全部 Built 或 --index-ready-timeout 到点
         (--index-merge-bench, 窗口上限 --index-merge-bench-duration, 0=跟随全程),
         这段 QPS 记在 index_merge_* 列 —— 这就是"索引合并对查询的影响";
      4. 索引也 Built 之后 (= 全部合并完成), 在单 part 状态连跑两个窗口:
         --post-merge-bench-duration (冷, 索引/页缓存刚被合并产物作废)
         + --post-merge-warm-duration (热, 紧接其后同样状态再跑一次),
         与更新前的 baseline_qps 对比即可判断是否恢复到最初 QPS。
    返回 dict: merge_s / merge_status / merge_window_s / during / post / warm /
    parts, index_merge / index_merge_s / index_merge_status / index_merge_window_s,
    以及各段的 ProfileEvents。
    """
    result = {"merge_s": -1.0, "merge_status": "skip", "merge_window_s": 0.0,
              "during": {}, "post": {}, "warm": {}, "parts": -1,
              "during_events": {}, "post_events": {}, "warm_events": {},
              "index_merge": {}, "index_merge_events": {},
              "index_merge_s": -1.0, "index_merge_status": "",
              "index_merge_window_s": 0.0,
              "index_merge_bytes_start": -1, "index_merge_bytes_end": -1,
              "index_ready_s": -1.0, "index_status": "",
              "index_bytes_cold": -1, "index_bytes_warm": -1}
    if not args.merge_bench:
        return result

    def run_index_merge_window():
        """parts 已合并成 1 个, 但向量索引仍要在这个新 part 上重建。

        旧做法是"先等索引 Built 再测", 只能看到恢复后的 QPS, 看不到重建期的
        代价 (用户实测单 part 段 QPS 从 ~640 恢复到 3491 就是索引没合并完)。
        这里改为在索引重建期间持续压查询, 索引一就绪立即给 benchmark 发 SIGINT
        收尾, 把这段 QPS 单独记在 index_merge_* 列, 直接量化索引合并的影响。
        返回 True 表示本段已经负责过"等索引", 调用方不必再等一轮超时
        (返回 False 只有 --no-index-merge-bench 一种情况)。
        """
        if not args.index_merge_bench:
            return False
        start_state = vector_index_state(conn, table, args.database)
        result["index_merge_bytes_start"] = start_state["index_bytes"]
        if start_state["built"] is None:
            # 该构建没有 system.vector_indices, 无法判断索引是否在建
            result["index_merge_s"] = 0.0
            result["index_merge_status"] = "unsupported"
            print("    (warn) 读不到 system.vector_indices, 跳过索引合并段",
                  file=sys.stderr, flush=True)
            return True
        if start_state["built"]:
            result["index_merge_s"] = 0.0
            result["index_merge_status"] = "already-built"
            result["index_ready_s"] = 0.0
            result["index_status"] = start_state["status"]
            print("    索引合并段: 合并成 1 个 part 后索引已是 Built, 无需重建, 跳过",
                  flush=True)
            return True

        ready = threading.Event()
        info = {}

        def watch():
            # 连接不可跨线程复用, 这里像 do_merge 一样自建一条
            t0 = time.time()
            status = "ok"
            last = start_state
            try:
                c2 = churn.Conn(args)
                try:
                    while True:
                        st = vector_index_state(c2, table, args.database)
                        last = st
                        if st["built"] is not False:
                            break
                        if time.time() - t0 >= args.index_ready_timeout:
                            status = "timeout"
                            break
                        time.sleep(0.5)
                finally:
                    c2.close()
            except Exception as exc:  # noqa: BLE001
                status, info["error"] = "fail", str(exc)
            finally:
                info["state"] = last
                info["status"] = status
                info["seconds"] = time.time() - t0
                ready.set()

        print("    索引合并段: parts=1 但索引未就绪 (%s), 期间持续压查询直到 Built"
              % (start_state["status"] or "NA"), flush=True)
        t0 = time.time()
        th = threading.Thread(target=watch, daemon=True)
        th.start()
        # 0 = 跟随整个索引合并; >0 时到点强制收尾 (与 --index-ready-timeout 取小)
        cap = args.index_merge_bench_duration
        dur = cap if cap > 0 else max(args.index_ready_timeout, 1.0)
        try:
            result["index_merge"] = run_benchmark(
                args, sql_file, bench_settings, sql_mode,
                duration=dur, stop_event=ready)
        except Exception as exc:  # noqa: BLE001
            print("  (warn) 索引合并段 benchmark 失败: %s" % exc,
                  file=sys.stderr, flush=True)
        result["index_merge_window_s"] = time.time() - t0
        if args.query_log:
            result["index_merge_events"], _ = query_log_events(
                conn, table, t0, time.time(), (hit_event, miss_event))
        th.join(timeout=max(args.index_ready_timeout, 1.0) + 60.0)
        state = info.get("state") or vector_index_state(conn, table, args.database)
        result["index_merge_s"] = info.get("seconds", time.time() - t0)
        result["index_merge_status"] = info.get("status", "fail")
        result["index_ready_s"] = result["index_merge_s"]
        result["index_status"] = state["status"]
        result["index_merge_bytes_end"] = state["index_bytes"]
        # 索引几乎立刻 Built (<1s) 时窗口样本太少, QPS 会虚高, 记 NA
        if result["index_merge_window_s"] < 1.0 and result["index_merge"]:
            print("    (warn) 索引合并窗口仅 %.2fs, benchmark 样本不足, QPS 记 NA"
                  % result["index_merge_window_s"], file=sys.stderr, flush=True)
            result["index_merge"] = {}
        print("    索引合并结束: %.2fs (%s), 期间查询窗口 %.2fs, status=%s"
              % (result["index_merge_s"], result["index_merge_status"],
                 result["index_merge_window_s"], result["index_status"] or "NA"),
              flush=True)
        if result["index_merge_status"] == "timeout":
            print("  (warn) 索引在 %.1fs 内未就绪, 索引合并段只覆盖了部分重建期, "
                  "单 part 窗口照常开测; 索引字节 %s -> %s"
                  % (args.index_ready_timeout, result["index_merge_bytes_start"],
                     result["index_merge_bytes_end"]),
                  file=sys.stderr, flush=True)
        elif (args.index_merge_bench_duration > 0
              and result["index_merge_s"] > result["index_merge_window_s"] + 0.5):
            print("    (warn) 索引合并窗口 %.2fs 短于实际重建耗时 %.2fs, "
                  "QPS 只覆盖重建期的前半段 (去掉 --index-merge-bench-duration 上限 "
                  "可看全程)" % (result["index_merge_window_s"],
                                result["index_merge_s"]),
                  file=sys.stderr, flush=True)
        return True

    def run_single_part_windows(skip_wait=False):
        """先等向量索引重建完成, 再在单 part 状态连跑两个窗口 (冷/热)。

        合并产物是全新 part, 向量索引要在这个新 part 上重新构建: 期间查询要么
        退化 (索引不可用), 要么和建索引抢 CPU/IO, 直接开测会拿到偏低的 QPS。
        所以先等 system.vector_indices.status 变成 Built 再测; 冷窗口之后立刻
        再跑一个同样状态的热窗口, 两者对比即可区分"索引重建代价"与"单 part
        固有开销"。
        skip_wait=True: 索引合并段已经等待过 (成功或超时), 不再重复等一轮超时;
        若那边是 timeout, 单 part 窗口仍会开测, 但索引状态会记进 index_status,
        且冷/热窗口前后的索引字节变化会暴露"索引仍在重写"。
        """
        if args.wait_index_ready and not skip_wait:
            ok, cost, state = wait_vector_index_ready(
                conn, table, args.index_ready_timeout,
                "单part窗口开始前", args.database)
            result["index_ready_s"] = cost
            result["index_status"] = state["status"]
            if ok and cost <= 1.0:
                print("    向量索引已就绪: %s" % (state["status"] or "(无记录)"),
                      flush=True)
        cold = vector_index_state(conn, table, args.database)
        result["index_status"] = result["index_status"] or cold["status"]
        result["index_bytes_cold"] = cold["index_bytes"]

        p_start = time.time()
        try:
            result["post"] = run_benchmark(
                args, sql_file, bench_settings, sql_mode,
                duration=args.post_merge_bench_duration)
        except Exception as exc:  # noqa: BLE001
            print("  (warn) 单 part 窗口 benchmark 失败: %s" % exc,
                  file=sys.stderr, flush=True)
        if args.query_log:
            result["post_events"], _ = query_log_events(
                conn, table, p_start, time.time(), (hit_event, miss_event))

        warm = vector_index_state(conn, table, args.database)
        result["index_bytes_warm"] = warm["index_bytes"]
        if cold["index_bytes"] >= 0 and warm["index_bytes"] >= 0:
            delta = warm["index_bytes"] - cold["index_bytes"]
            note = "索引字节 %d -> %d (%+d)" % (
                cold["index_bytes"], warm["index_bytes"], delta)
            if delta:
                print("    (warn) 冷窗口期间向量索引仍在变化: %s, 该窗口 QPS 不可比"
                      % note, file=sys.stderr, flush=True)
            else:
                print("    %s (稳定, 索引未在窗口内重建)" % note, flush=True)

        if args.post_merge_warm_duration <= 0:
            return
        w_start = time.time()
        try:
            result["warm"] = run_benchmark(
                args, sql_file, bench_settings, sql_mode,
                duration=args.post_merge_warm_duration)
        except Exception as exc:  # noqa: BLE001
            print("  (warn) 单 part 热窗口 benchmark 失败: %s" % exc,
                  file=sys.stderr, flush=True)
        if args.query_log:
            result["warm_events"], _ = query_log_events(
                conn, table, w_start, time.time(), (hit_event, miss_event))

    parts_before = active_parts(conn, table)
    if parts_before == 1:
        # merge 全程运行, 更新结束后通常已收敛成 1 个 part, 没有合并可测:
        # 跳过 merge 期间窗口, 直接跑单 part 基准窗口。
        result["merge_s"] = 0.0
        result["merge_status"] = "already-1part"
        result["parts"] = 1
        print("    merge: 更新后已收敛为 1 个 part, 无 part 合并可测, "
              "直接进索引合并段 / 单 part 窗口", flush=True)
        idx_ready = run_index_merge_window()
        run_single_part_windows(skip_wait=idx_ready)
        return result

    done = threading.Event()
    info = {}

    def do_merge():
        t0 = time.time()
        status, error = "ok", ""
        last_trigger = 0.0
        try:
            c2 = churn.Conn(args)
            try:
                while True:
                    n = active_parts(c2, table)
                    info["parts"] = n
                    if n <= 1:
                        break
                    if time.time() - t0 > args.merge_timeout:
                        status = "timeout"
                        break
                    # 实测 OPTIMIZE FINAL 会立刻返回, 需要周期性重发直到真的合并完
                    if time.time() - last_trigger >= 5.0:
                        try:
                            c2.command("OPTIMIZE TABLE %s FINAL" % table)
                        except Exception as exc:  # noqa: BLE001
                            info["last_error"] = exc
                        last_trigger = time.time()
                    time.sleep(0.5)
            finally:
                c2.close()
        except Exception as exc:  # noqa: BLE001
            status, error = "fail", str(exc)
        finally:
            info["status"] = status
            info["error"] = error
            info["seconds"] = time.time() - t0
            done.set()

    th = threading.Thread(target=do_merge, daemon=True)
    print("    merge: parts=%d -> 后台 OPTIMIZE FINAL (每 5s 重发直到合并成 1 个), "
          "期间并发压查询" % parts_before, flush=True)
    t0 = time.time()
    th.start()
    # 0 = 跟随整个 merge, 不设窗口上限; >0 时到点强制收尾
    cap = args.merge_bench_duration
    dur = cap if cap > 0 else args.merge_timeout
    try:
        result["during"] = run_benchmark(
            args, sql_file, bench_settings, sql_mode,
            duration=dur, stop_event=done)
    except Exception as exc:  # noqa: BLE001
        print("  (warn) merge 期间 benchmark 失败: %s" % exc,
              file=sys.stderr, flush=True)
        result["merge_status"] = "bench-fail"
    result["merge_window_s"] = time.time() - t0
    if args.query_log:
        # merge 段命中率: 时间窗与 benchmark 窗口一致
        result["during_events"], _ = query_log_events(
            conn, table, t0, time.time(), (hit_event, miss_event))
    # merge 太快 (<1s) 时窗口内样本太少, benchmark 的 QPS 会虚高/抖动
    # (和单 part 段不可比), 直接记为 NA 而不是给出一个误导性的数。
    if result["merge_window_s"] < 1.0 and result["during"]:
        print("    (warn) merge 窗口仅 %.2fs, benchmark 样本不足, merge 段 QPS 记 NA"
              % result["merge_window_s"], file=sys.stderr, flush=True)
        result["during"] = {}

    # 线程自己受 --merge-timeout 约束, 再给一点余量等它收尾
    th.join(timeout=args.merge_timeout + 60.0)
    if th.is_alive():
        result["merge_status"] = "timeout"
        result["merge_s"] = time.time() - t0
        print("  (warn) merge 超过 %.0fs 仍未完成, 跳过 merge 后基准窗口"
              % args.merge_timeout, file=sys.stderr, flush=True)
        return result

    result["merge_s"] = info.get("seconds", time.time() - t0)
    result["merge_status"] = info.get("status", "fail")
    result["parts"] = info.get("parts", active_parts(conn, table))
    print("    merge 完成: %.2fs (%s), 期间查询窗口 %.2fs, 合并后 parts=%d"
          % (result["merge_s"], result["merge_status"],
             result["merge_window_s"], result["parts"]), flush=True)
    if result["merge_status"] == "ok" and result["merge_s"] > result["merge_window_s"] + 0.5:
        print("    (warn) merge 期间窗口 %.2fs 短于 merge 实际耗时 %.2fs: "
              "merge 段 QPS 只覆盖前半段, 要看全程请去掉窗口上限 "
              "(--merge-bench-duration 0, 非 --smoke 时默认即为 0)"
              % (result["merge_window_s"], result["merge_s"]),
              file=sys.stderr, flush=True)
    if result["merge_status"] != "ok":
        print("  (warn) merge 未在 %.0fs 内把 parts 合并到 1 (当前 %d); "
              "跳过 merge 后基准窗口" % (args.merge_timeout, result["parts"]),
              file=sys.stderr, flush=True)
        return result

    idx_ready = run_index_merge_window()
    run_single_part_windows(skip_wait=idx_ready)
    return result


def query_worker(args, churn, index, sql_mode, sqls, params, param_name, settings,
                 end_ts, out, stop_event=None):
    """一个查询线程: 独立连接, 先下发档位 setting, 再按顺序轮转向量。

    ``stop_event`` 被置位时提前结束 (用于"更新负载跑完就停查询")。
    """
    lat = []
    n = 0
    try:
        conn = churn.Conn(args)
        try:
            apply_settings(conn, settings)
            i = index
            while time.time() < end_ts and not (stop_event and stop_event.is_set()):
                if sql_mode == "raw":
                    sql = sqls[i % len(sqls)]
                    i += 1
                else:
                    # prepare: SELECT 文本恒定, 每个向量只改会话参数
                    conn.command("SET param_%s = '%s'" % (param_name, params[i % len(params)]))
                    i += 1
                    sql = sqls[0]
                t0 = time.perf_counter()
                conn.query(sql)
                lat.append((time.perf_counter() - t0) * 1000.0)
                n += 1
        finally:
            conn.close()
    except BaseException as exc:  # noqa: BLE001 - 汇总后统一处理
        out[index] = exc
        return
    out[index] = (n, lat)


def warmup_once(conn, sql_mode, sqls, params, param_name, count):
    """预热: 只用主连接跑 count 条 SQL (默认 1 条), 随后立即开始正式测量。

    目的是让向量索引/数据页进入可服务状态, 不做长时间预热;
    count <= 0 时直接跳过。返回耗时秒数。
    """
    if count <= 0:
        return 0.0
    t0 = time.time()
    for i in range(count):
        if sql_mode == "prepare" and params:
            conn.command("SET param_%s = '%s'" % (param_name, params[i % len(params)]))
            conn.query(sqls[0])
        else:
            conn.query(sqls[i % len(sqls)])
    return time.time() - t0


def run_queries(args, churn, sql_mode, sqls, params, param_name, settings, duration,
                stop_event=None):
    """启动 query_concurrency 个线程跑 duration 秒, 返回 (queries, latencies, elapsed)。

    ``stop_event`` 被置位时提前结束 (先用它跑"更新负载窗口": 查询先起, 更新跑完
    再停查询, 这样 churn 的所有轮次都落在同一个查询窗口里)。
    """
    n_workers = args.query_concurrency
    results = [None] * n_workers
    end_ts = time.time() + duration
    threads = []
    for idx in range(n_workers):
        t = threading.Thread(target=query_worker,
                             args=(args, churn, idx, sql_mode, sqls, params,
                                   param_name, settings, end_ts, results, stop_event),
                             name="query-%d" % (idx + 1))
        t.start()
        threads.append(t)
    start = time.time()
    for t in threads:
        t.join()
    elapsed = max(time.time() - start, 1e-9)

    errors = [r for r in results if isinstance(r, BaseException)]
    if errors:
        raise SystemExit("查询线程失败: %s" % errors[0])
    queries = sum(r[0] for r in results)
    lat = []
    for r in results:
        lat.extend(r[1])
    return queries, lat, elapsed


def phase_steps_pace(args, concurrency):
    """算出本阶段每 worker 的轮数与每轮最短间隔。

    --churn-interval S: 每 worker 每批次固定间隔 S 秒, 与并发无关;
      轮数 = 窗口 / S, 窗口内总轮数 = 轮数 × 并发, 所以并发越高更新越多。
      S 只是"下限间隔": 单批次实际耗时超过 S 时按实际耗时走, 是否跟得上由
      CSV 的 churn_round_max_s 与预期轮数核对。
    --churn-steps N: 固定轮数; split_ops 时仍按 --churn-interval 给批次间隔,
      非 split 时不限速 (pace=0), 供 prewrite 使用。
    """
    interval = getattr(args, "churn_interval", 0.0)
    # 用命令行原始值判断模式: run_phase 会把本阶段算出的轮数写回 args.churn_steps,
    # 若直接读它, 第二个阶段会被误判成"固定轮数模式"。
    fixed = getattr(args, "churn_steps_fixed", args.churn_steps)
    if interval > 0 and fixed <= 0 and concurrency > 0:
        window = getattr(args, "churn_window", 0.0)
        return max(1, int(round(window / interval))), interval
    # 固定批次 + split_ops: 仍按 --churn-interval 给每个批次留固定间隔,
    # 这样一个批次只推进一次版本, 且两次版本更新之间有稳定间隔。
    if fixed > 0 and concurrency > 0 and getattr(args, "churn_split_ops", False) \
            and interval > 0:
        return fixed, interval
    return fixed, 0.0


def start_churn(args, info, phase, phase_id, log_dir, merges_stopped=False):
    """启动后台 churn 子进程; 返回 (proc, log_file, log_path)。

    ``merges_stopped``: 更新窗口内已 STOP MERGES 时, 同步 delete 会一直等
    mutation 落地 (实测 60s 都进不了第一轮), 必须改成异步 delete 且不校验
    删除; 插入仍然照常推进一个数据版本, 窗口内"版本推进次数≈轮次"依旧成立,
    被删的行要等窗口结束 START MERGES 后才真正消失。
    """
    cmd = [
        sys.executable, CHURN_SCRIPT,
        "-t", info["table"],
        "--concurrency", str(phase["churn_concurrency"]),
        "--steps", str(args.churn_steps if args.churn_steps > 0 else 1000000000),
        "--del-count", str(args.churn_del_count),
        "--ins-count", str(args.churn_ins_count),
        "--insert-prob", str(args.churn_insert_prob),
        "--delete-sync", str(0 if merges_stopped else args.churn_delete_sync),
        "--seed", str(args.churn_seed),
        # 自定义表名 (不在 TABLE_BY_NO 里) 必须带 --dim, 否则 churn 直接报错;
        # 标准表带上同值也无副作用
        "--dim", str(args.dim or info["dim"]),
    ]
    if merges_stopped or not args.churn_verify_delete:
        cmd.append("--no-verify-delete")
    # 一个批次只做删或插 (交替): 每批次只推进一次数据版本, 查询不会一次跳过
    # 两次版本更新; 配合 --churn-interval 给批次之间留固定间隔。
    if getattr(args, "churn_split_ops", False):
        cmd.append("--split-ops")
    if getattr(args, "churn_pace", 0.0) > 0:
        cmd += ["--pace", "%.6f" % args.churn_pace]
    if args.no_dataset:
        cmd.append("--no-dataset")
    if args.dataset:
        cmd += ["--dataset", args.dataset]
    if args.dataset_key:
        cmd += ["--dataset-key", args.dataset_key]
    if args.datasets_dir:
        cmd += ["--datasets-dir", args.datasets_dir]

    log_path = os.path.join(log_dir, "%s.log" % phase_id)
    log_file = open(log_path, "w")
    proc = subprocess.Popen(cmd, stdout=log_file, stderr=subprocess.STDOUT)
    return proc, log_file, log_path


def wait_churn_done(proc, args, timeout=None):
    """等 churn 把固定轮数全部跑完 (进程退出), 返回是否正常结束。

    用于"先开查询, 再起更新负载, 更新跑完后再停查询"的顺序: 等 churn 自己退出
    才知道全部轮次都已完成。``--churn-steps 0`` (不限轮数) 时不要用它。
    """
    limit = timeout if timeout is not None else max(600.0, args.churn_steps * 30.0 + 120.0)
    t0 = time.time()
    while proc.poll() is None and time.time() - t0 < limit:
        time.sleep(0.05)
    return proc.poll() is not None


CHURN_READY_RE = re.compile(r"\] step \d+/")


def wait_churn_ready(proc, log_path, timeout=60.0):
    """等 churn 完成第一轮 (日志出现 "] step i/N"), 保证测量窗口里确实有写负载。

    返回 True 表示已就绪; 进程提前退出或超时返回 False。
    固定轮数很少 (如 --churn-steps 1) 时 churn 可能在轮询到之前就跑完退出,
    所以进程退出后仍再读一次日志: 只要写过步进行就算就绪。
    """
    def ready():
        try:
            with open(log_path) as fh:
                return bool(CHURN_READY_RE.search(fh.read()))
        except OSError:
            return False

    deadline = time.time() + timeout
    while time.time() < deadline:
        if ready():
            return True
        if proc.poll() is not None:
            return ready()
        time.sleep(0.2)
    return ready()


def stop_churn(proc, log_file, log_path, expected=False):
    """SIGTERM 让 churn 结束当前轮并把 pending 插回, 超时则强杀。

    expected=True 表示该子进程本来就该在此时结束 (prewrite / 固定轮数跑完),
    此时进程已退出不算异常, 不再打印告警。
    """
    if proc.poll() is not None:
        log_file.close()
        if not expected:
            print("  (warn) churn 提前退出 (code=%s), 见 %s"
                  % (proc.returncode, log_path), file=sys.stderr, flush=True)
        return
    proc.terminate()
    try:
        proc.wait(timeout=120)
    except subprocess.TimeoutExpired:
        print("  (warn) churn 120s 未退出, 强制 kill", file=sys.stderr, flush=True)
        proc.kill()
        proc.wait()
    log_file.close()


def read_base_config(engine_name):
    """取 configurations/*.json 里同名实验的副本 (复用其数据集/索引参数)。

    临时配置 (RECALL_TEMP_CONFIG) 会被跳过, 避免把一个"只含当前档位"的
    配置当成基础配置继承。
    """
    try:
        names = sorted(os.listdir(CONFIG_DIR))
    except OSError:
        return {}
    for filename in names:
        if not filename.endswith(".json") or filename == RECALL_TEMP_CONFIG:
            continue
        try:
            with open(os.path.join(CONFIG_DIR, filename)) as fh:
                data = json.load(fh)
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(data, list):
            continue
        for entry in data:
            if isinstance(entry, dict) and entry.get("name") == engine_name:
                return dict(entry)
    return {}


def build_recall_config(args, level, sql_type, table, base, queries):
    """为 --recall-only 查询任务生成 run.py 的实验配置。

    run.py 的缓存维度只能来自配置文件, 所以每轮写一份只含当前档位的临时配置;
    档位编码与 CACHE_LEVELS 一致: 0=关闭, 1=计划缓存, 2=计划缓存且仅缓存 QueryTree。
    """
    info = CACHE_LEVELS[level]
    enc = 0 if info["plan_cache"] == 0 else (2 if info["only_tree"] else 1)
    cfg = json.loads(json.dumps(base)) if base else {}
    cfg["name"] = args.recall_engine_name
    cfg["engine"] = "myscale"
    cfg["dataset"] = cfg.get("dataset") or ""
    cfg["connection_params"] = {
        "host": args.host,
        "port": args.port,
        "protocol": args.protocol,
        "user": args.user,
        "password": args.password,
        "table": table,
    }
    upload = dict(cfg.get("upload_params") or {})
    upload.setdefault("index_type", "HNSWFLAT")
    upload.setdefault("index_params", {"ef_c": 200, "m": 32})
    # 本脚本只扫缓存维度, 其余维度固定 (与 myscale-cache-recall-bench.py 一致)
    upload["enable_query_plan_cache"] = enc
    upload["enable_vector_rewrite"] = info["enable_vector_rewrite"]
    upload["use_query_cache"] = 0
    upload["sql_type"] = [sql_type]
    upload["search_number"] = 1
    cfg["upload_params"] = upload
    cfg["search_params"] = {
        "parallel": args.recall_parallel,
        "top": args.topk,
        "test_duration": 0,
        "recall_queries": max(queries, 0),
        "params": {"ef_s": args.ef},
    }
    return cfg


def write_recall_config(cfg):
    with open(os.path.join(CONFIG_DIR, RECALL_TEMP_CONFIG), "w") as fh:
        json.dump([cfg], fh, indent=2, ensure_ascii=False)


def remove_recall_config():
    try:
        os.remove(os.path.join(CONFIG_DIR, RECALL_TEMP_CONFIG))
    except OSError:
        pass


def start_recall_round(args, log_path):
    """后台起一轮 run.py --recall-only; 返回 (proc, log_file, 开始时间)。"""
    cmd = [sys.executable, RUN_PY,
           "--engine-type", "myscale",
           "--engines", args.recall_engine_name,
           "--skip-upload", "--recall-only",
           "--host", args.host, "--port", str(args.port)]
    log = open(log_path, "w")
    env = dict(os.environ)
    env["PYTHONUNBUFFERED"] = "1"
    proc = subprocess.Popen(cmd, cwd=BENCH_DIR, stdout=log,
                            stderr=subprocess.STDOUT, env=env)
    return proc, log, time.time()


def wait_recall_round(proc, log, timeout):
    """等一轮 run.py 结束 (超时强杀), 关闭日志; 返回 returncode。"""
    rc = -1
    try:
        rc = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        print("  (warn) run.py 超过 %.0fs 未结束, 强制终止" % timeout,
              file=sys.stderr, flush=True)
        proc.kill()
        proc.wait()
    finally:
        log.close()
    return rc


RECALL_STARTED_RE = re.compile(r"search: mode=count|search progress")


def wait_recall_started(proc, log_path, timeout=120.0):
    """等 run.py 真正开始跑查询 (日志出现查询进度), 之后才起写负载。

    返回 True 表示已开始; 进程提前退出或超时返回 False。
    """
    def started():
        try:
            with open(log_path) as fh:
                return bool(RECALL_STARTED_RE.search(fh.read()))
        except OSError:
            return False

    deadline = time.time() + timeout
    while time.time() < deadline:
        if started():
            return True
        if proc.poll() is not None:
            return started()
        time.sleep(0.2)
    return started()


def list_json_files():
    try:
        return {n for n in os.listdir(JSON_DIR) if n.endswith(".json")}
    except OSError:
        return set()


def read_new_recall(engine_name, before, sql_type):
    """在本次新增的结果 JSON 里取召回率; 拿不到返回 None。"""
    prefix = engine_name + "-"
    new = [n for n in list_json_files() - before if n.startswith(prefix)]
    recall_only = [n for n in new if "-recall-only-" in n]
    picked = recall_only or new
    if not picked:
        return None
    path = os.path.join(
        JSON_DIR, max(picked, key=lambda n: os.path.getmtime(os.path.join(JSON_DIR, n))))
    try:
        with open(path) as fh:
            payload = json.load(fh)
    except (OSError, json.JSONDecodeError):
        return None
    entries = payload if isinstance(payload, list) else [payload]
    hits = [e for e in entries if isinstance(e, dict) and e.get("sql_type") == sql_type]
    entry = hits[0] if hits else (entries[0] if entries else {})
    if not isinstance(entry, dict):
        return None
    if "mean_precisions" in entry:
        return float(entry["mean_precisions"])
    if "mrr" in entry:
        return float(entry["mrr"])
    return None


def estimate_query_latency(conn, args, table, vec, count=5):
    """用一条同形态的向量查询估单查询延迟 (秒), 用于预估 recall 窗口时长。"""
    sql = build_raw_sql(table, args.vec_col, args.ef, args.topk,
                        raw_literal(vec, "cast"))
    vals = []
    for _ in range(max(count, 1)):
        t0 = time.time()
        try:
            conn.query(sql)
        except Exception as exc:  # noqa: BLE001
            print("  (warn) 预估查询延迟失败: %s" % exc, file=sys.stderr, flush=True)
            return 0.0
        vals.append(time.time() - t0)
    vals.sort()
    return vals[len(vals) // 2]


def run_phase(args, churn, info, vecs, phase, conn, writer, dialect):
    table = info["table"]
    level = phase["cache_level"]
    # 复制一份, 避免把 log_queries 这类运行期开关写回共享的档位字典
    settings = dict(phase["settings"])
    # 查询必须落进 query_log, 否则命中率无法统计: 服务端注册了 log_queries 就强制打开
    if "log_queries" in getattr(args, "_known_settings", ()):
        settings["log_queries"] = 1
    # 本阶段的 churn 轮数/间隔按本阶段的写并发算出; churn_steps_fixed 保存
    # 命令行原始轮数, 避免第一阶段写回 args.churn_steps 后影响后续阶段判断。
    if not hasattr(args, "churn_steps_fixed"):
        args.churn_steps_fixed = args.churn_steps
    args.churn_steps, args.churn_pace = phase_steps_pace(
        args, phase["churn_concurrency"])
    sql_type = phase["sql_type"]
    phase_id = "%s_%s_%s_k%d_c%d" % (level, phase["sql_mode"], sql_type,
                                     phase["query_vectors"], phase["churn_concurrency"])
    # 单飞刷新维度: 同一档位下 0/1 两次的日志/SQL 文件名必须区分, 否则互相覆盖
    if phase.get("single_flight_refresh", -1) >= 0:
        phase_id += "_sf%d" % phase["single_flight_refresh"]
    if phase.get("data_version_check", -1) >= 0:
        phase_id += "_dv%d" % phase["data_version_check"]
    use_vecs = vecs[:phase["query_vectors"]]
    param_name = ""
    if phase["sql_mode"] == "raw":
        sqls = expand_raw_sqls(args, table, use_vecs, sql_type)
        params = []
    else:
        param_name, expr = prepare_param(args, sql_type)
        sqls = [build_prepare_sql(table, args.vec_col, args.ef, args.topk, expr)]
        params = [format_vector(v) for v in use_vecs]

    do_python = args.measure in ("python", "both")
    do_bench = args.measure in ("bench", "both")
    # --recall-only: 更新窗口的查询任务改用 run.py --recall-only (在写负载期间
    # 反复测召回率); 基线/merge 窗口仍按 --measure 用 benchmark SQL 段
    do_recall = args.recall_only
    if do_recall:
        do_python = False
    if do_recall:
        win_desc = "recall-only 每轮 %d 条, 窗口 >= %.0fs" % (
            args.recall_queries, args.recall_min_window)
    elif do_python and do_bench:
        win_desc = "python %.1fs + bench %.1fs" % (args.duration, args.bench_duration)
    elif do_bench:
        win_desc = "bench %.1fs" % args.bench_duration
    else:
        win_desc = "python %.1fs" % args.duration
    print("\n>>> phase %s: window=%s warmup=%d 条 concurrency=%d single_flight=%s "
          "data_version_check=%s settings=%s"
          % (phase_id, win_desc, args.warmup, args.query_concurrency,
             phase.get("single_flight_refresh", -1)
             if phase.get("single_flight_refresh", -1) >= 0 else "NA",
             phase.get("data_version_check", -1)
             if phase.get("data_version_check", -1) >= 0 else "NA",
             ", ".join("%s=%d" % kv for kv in sorted(settings.items())) or "keep"),
          flush=True)

    # 每阶段开始前先把表恢复到初始快照: 上一阶段 (尤其写负载) 的残留、重复行、
    # 未插回的 pending 都在这里抹平, 保证各阶段起点数据完全一致。
    if args.restore:
        backup = args.backup_name or (table + "_backup")
        try:
            cost = restore_table(conn, table, backup, args.backup_disk)
        except Exception as exc:  # noqa: BLE001
            raise SystemExit("恢复快照失败 (Disk('%s', '%s')): %s"
                             % (args.backup_disk, backup, exc))
        rows, uniq = conn.query(
            "SELECT count(), uniqExact(%s) FROM %s" % (args.id_col, table))[0]
        print("    恢复快照 %s/%s: %.2fs rows=%d uniq_ids=%d"
              % (args.backup_disk, backup, cost, rows, uniq), flush=True)
        if rows != uniq:
            print("    (warn) 快照本身含重复 id: rows=%d uniq=%d" % (rows, uniq),
                  file=sys.stderr, flush=True)

    # 阶段开始时 merge 是开着的 (只有更新窗口内才临时 STOP MERGES 做版本对账):
    # 这里只等恢复快照触发的 merge/mutation 收尾, 让各档位从同一个稳定基线开始。
    wait_table_settled(conn, table, args.merge_settle_timeout, "阶段开始前")

    if args.clear_cache:
        try:
            conn.command(dialect["clear_sql"] if dialect else
                         "SYSTEM DROP QUERY PLAN CACHE")
        except Exception as exc:  # noqa: BLE001
            print("  (warn) 清空计划缓存失败: %s" % exc, file=sys.stderr, flush=True)

    if args.warmup > 0:
        cost = warmup_once(conn, phase["sql_mode"], sqls, params,
                           param_name, args.warmup)
        print("    预热 %d 条 SQL: %.3fs" % (args.warmup, cost), flush=True)

    settings_all = cache_settings(conn)
    # 单飞刷新只下发给查询连接 / benchmark, 服务端会话默认值可能与本阶段不同,
    # 记录时以本阶段实际生效的值为准 (CSV 另有 single_flight_refresh 列)
    if phase.get("single_flight_refresh", -1) >= 0:
        settings_all[SINGLE_FLIGHT_SETTING] = phase["single_flight_refresh"]
    if phase.get("data_version_check", -1) >= 0:
        dv_setting = getattr(args, "_data_version_check_setting", None)
        if dv_setting:
            settings_all[dv_setting] = phase["data_version_check"]
    parts_before = active_parts(conn, table)

    # 端到端 QPS: 用 clickhouse benchmark 测窗口内的吞吐与延迟。
    # 显式下传分析器/缓存设置, 否则 benchmark 会用编译期默认值覆盖 users.xml。
    bench_settings = {}
    bench = {}
    bench_status = "skip"
    bench_churn_steps = 0
    bench_rows_before = bench_rows_after = -1
    sql_file = ""
    if do_bench:
        bench_settings = read_settings(conn, BENCH_SETTING_NAMES)
        # 档位自己的开关以本阶段解析出的名字为准, 避免新旧两代名字同时下发互相覆盖
        managed = {n for names in CACHE_SETTING_ALIASES.values() for n in names}
        bench_settings = {k: v for k, v in bench_settings.items() if k not in managed}
        bench_settings.update({k: str(v) for k, v in settings.items()})
        sql_file = os.path.join(args.bench_sql_dir, phase_id + ".sql")
        write_bench_sql_file(sql_file, phase["sql_mode"], sqls, params, param_name)

    churn_proc = churn_log = None
    churn_log_path = ""
    churn_prewrite_done = False
    churn_done_expected = False

    hit_event = dialect["hit"] if dialect else "QueryPlanCacheHits"
    miss_event = dialect["miss"] if dialect else "QueryPlanCacheMisses"
    # 命中口径: 普通档位看计划级; only_tree 档位跳过计划层, 命中全在树级
    hit_basis = "tree" if CACHE_LEVELS.get(level, {}).get("only_tree") else "plan"

    # 初始基线 (第 0 段): 更新开始之前, 表刚从快照恢复、part 与向量索引都是
    # 原始稳定状态, 这里测一个窗口作为"最初 QPS", 供后续"全部合并完是否恢复"
    # 做对照。必须放在 churn 启动之前, 否则写负载已经改变了表状态。
    baseline = {}
    baseline_events = {}
    if do_bench and args.baseline_bench_duration > 0:
        b_start = time.time()
        try:
            baseline = run_benchmark(
                args, sql_file, bench_settings, phase["sql_mode"],
                duration=args.baseline_bench_duration)
        except Exception as exc:  # noqa: BLE001
            print("  (warn) 基线窗口 benchmark 失败: %s" % exc,
                  file=sys.stderr, flush=True)
        if args.query_log and baseline:
            baseline_events, _ = query_log_events(
                conn, table, b_start, time.time(), (hit_event, miss_event))
        if baseline:
            print("    基线窗口(更新前): qps=%.1f mean=%.3fms p95=%.3fms p99=%.3fms"
                  % (baseline["qps"], baseline["mean_ms"],
                     baseline["p95_ms"], baseline["p99_ms"]), flush=True)

    version_merges_stopped = False
    update_merges_stopped = False
    churn_proc = churn_log = churn_log_path = None
    churn_done_expected = False
    churn_prewrite_done = False
    # 固定轮数 (churn_steps>0) 且非 prewrite 时, 更新窗口改成"先开查询 -> 再起
    # churn -> churn 跑完 -> 停查询", 让所有更新轮次都落在同一查询窗口内。
    # recall 查询任务同理: 先起 run.py, 等它真的开始查询, 再起写负载。
    defer_churn = (phase["churn_concurrency"] > 0
                   and args.churn_mode != "prewrite"
                   and (args.churn_steps > 0 or do_recall))

    def launch_churn():
        proc, log, path = start_churn(args, info, phase, phase_id, args.churn_log_dir,
                                      merges_stopped=version_merges_stopped)
        if not wait_churn_ready(proc, path):
            log.close()
            if proc.poll() is not None:
                raise SystemExit("churn 启动失败, 见 %s" % path)
            print("  (warn) churn 60s 内未进入第一轮, 写负载可能偏弱, 见 %s"
                  % path, file=sys.stderr, flush=True)
        return proc, log, path

    if phase["churn_concurrency"] > 0:
        # 更新窗口内是否暂停后台 merge 由 --stop-merges-during-update 控制；
        # 默认跟随 --version-check（开启则 STOP，关闭则不停）。
        stop_merges_for_churn = (
            args.version_check
            if getattr(args, "stop_merges_during_update", None) is None
            else args.stop_merges_during_update)
        if stop_merges_for_churn:
            wait_table_settled(conn, table, args.merge_settle_timeout, "版本对账前")
            try:
                conn.command("SYSTEM STOP MERGES %s" % table)
                version_merges_stopped = True
                update_merges_stopped = True
                print("    版本对账: 更新窗口内已 SYSTEM STOP MERGES", flush=True)
            except Exception as exc:  # noqa: BLE001
                print("  (warn) STOP MERGES 失败, 版本对账改为宽松口径: %s" % exc,
                      file=sys.stderr, flush=True)
        else:
            print("    更新负载: 不停止 MERGES (后台 merge/复制推进也会计入版本统计)",
                  flush=True)
        if not defer_churn:
            churn_proc, churn_log, churn_log_path = launch_churn()
        # prewrite: 先把固定轮数写完并等 churn 退出, 再开始查询测量。
        # 这样每个档位面对的表状态 (行数/part 数) 逐字节一致。
        if args.churn_mode == "prewrite" and args.churn_steps > 0:
            t0 = time.time()
            try:
                churn_proc.wait(timeout=max(600.0, args.churn_steps * 30.0))
                churn_prewrite_done = True
                churn_done_expected = True
                print("    预写入完成: %d 轮/worker, 耗时 %.1fs"
                      % (args.churn_steps, time.time() - t0), flush=True)
            except subprocess.TimeoutExpired:
                print("  (warn) 预写入超时, 改为并行测量 (churn 仍在跑)",
                      file=sys.stderr, flush=True)

    after = {}
    bench_hits = bench_misses = -1
    hits = misses = -1
    window_events = {}
    bench_events = {}
    window_advance_events = {}
    bench_advance_events = {}
    win_adv_before = win_adv_after = None
    bench_adv_before = bench_adv_after = None
    queries = 0
    lat = []
    elapsed = 0.0
    bench_queries = -1
    merge = {}
    parts_after_update = -1
    update_parts_avg = -1.0
    update_parts_max = -1
    update_merges_max = -1
    update_mutations_max = -1
    # --recall-only 查询任务: 各轮召回率 (CSV 记录均值) 与窗口起止
    recalls = []
    update_recall = None
    bench_start = bench_end = 0.0

    def finish_update():
        """更新结束后等后台 merge 完全收敛, 再记录 part 数 (幂等)。

        merge 全程不暂停: 更新窗口内后台一直在合并, 窗口结束瞬间的 part 数
        取决于合并进度, 直接采样会得到 5 / 15 这类漂移值。这里等 merges /
        mutations 清空且 parts 连续 2s 不变后再采, 拿到的是"合并收敛后的稳定
        part 数", 同一写入量下各轮次一致 (通常是 1 个 part)。
        """
        nonlocal parts_after_update, version_merges_stopped
        # 版本对账前暂停过 merge: 先恢复, 否则下面的"等 merge 收敛"会一直等
        if version_merges_stopped:
            try:
                conn.command("SYSTEM START MERGES %s" % table)
                print("    版本对账结束: 已 SYSTEM START MERGES", flush=True)
            except Exception as exc:  # noqa: BLE001
                print("  (warn) START MERGES 失败: %s" % exc,
                      file=sys.stderr, flush=True)
            version_merges_stopped = False
        if parts_after_update >= 0 or phase["churn_concurrency"] <= 0:
            return
        wait_table_settled(conn, table, args.merge_settle_timeout, "更新结束")
        parts_after_update = active_parts(conn, table)
    try:
        # 默认单窗口 (bench): QPS 与命中率来自同一批查询, 不做二次测量。
        if do_python:
            win_adv_before = version_advance_snapshot(conn)
            win_start = time.time()
            if defer_churn:
                # 先开查询, 再起更新负载, churn 跑完后停查询
                stop_evt = threading.Event()
                holder = {}

                def _py_thread():
                    holder["r"] = run_queries(
                        args, churn, phase["sql_mode"], sqls, params, param_name,
                        settings, args.update_window_max, stop_event=stop_evt)

                th = threading.Thread(target=_py_thread, name="python-update")
                th.start()
                time.sleep(0.5)
                churn_proc, churn_log, churn_log_path = launch_churn()
                if not wait_churn_done(churn_proc, args):
                    print("  (warn) churn 在 %.0fs 上限内未跑完, 强制收尾查询窗口"
                          % args.update_window_max, file=sys.stderr, flush=True)
                stop_evt.set()
                th.join()
                queries, lat, elapsed = holder["r"]
            else:
                queries, lat, elapsed = run_queries(
                    args, churn, phase["sql_mode"], sqls, params, param_name,
                    settings, args.duration)
            win_end = time.time()
            win_adv_after = version_advance_snapshot(conn)
            window_advance_events = version_advance_delta(win_adv_before, win_adv_after)
            after = plan_cache_counters(conn)
            # 全部命中/写/回退/失败计数从 system.query_log 的 ProfileEvents 汇总:
            # 时间窗过滤保证只统计本窗口的 SELECT, 不依赖文本日志里的阶段行。
            if args.query_log:
                window_events, n_log = query_log_events(
                    conn, table, win_start, win_end, (hit_event, miss_event))
                if n_log == 0:
                    print("    (warn) query_log 在该窗口没有记录到 SELECT, "
                          "请确认 log_queries=1 且查询已落盘", file=sys.stderr, flush=True)
        # --recall-only 查询任务: 更新窗口内反复跑 run.py --recall-only (固定条数,
        # 同一批查询 -> 各轮召回率可直接比较), 写负载在查询真正开始后才启动,
        # 窗口至少 --recall-min-window 秒且要等 churn 全部轮次跑完。
        if do_recall:
            base_cfg = read_base_config(args.recall_engine_name)
            if not base_cfg:
                print("  (warn) configurations/ 里找不到实验 %s, 用最小配置启动 run.py"
                      % args.recall_engine_name, file=sys.stderr, flush=True)
            if phase.get("single_flight_refresh", -1) >= 0 \
                    and not getattr(args, "_sf_recall_warned", False):
                args._sf_recall_warned = True
                print("  (warn) --recall-only 走 run.py, 其 SET 列表不含 "
                      "query_plan_cache_single_flight_refresh, 该维度只对 bench/python "
                      "窗口生效", file=sys.stderr, flush=True)
            q_lat = estimate_query_latency(conn, args, table, use_vecs[-1])
            per_query_n = args.recall_queries if args.recall_queries > 0 else 1000
            per_round = args.recall_startup + per_query_n * q_lat
            rounds_plan = max(1, int(math.ceil(
                args.recall_min_window / max(per_round, 1e-6))))
            print("    查询任务: run.py --recall-only 每轮 %s 条 (%s), 单查询 %.2fms, "
                  "预估每轮 %.1fs -> 约 %d 轮, 预估合计 %.1fs (目标窗口 >= %.0fs)"
                  % (args.recall_queries if args.recall_queries > 0 else "全部",
                     "sql_type=%s parallel=%d" % (args.recall_sql_type,
                                                  args.recall_parallel),
                     q_lat * 1000.0, per_round, rounds_plan,
                     per_round * rounds_plan, args.recall_min_window), flush=True)
            bench_rows_before = count_rows(conn, table)
            steps_before = 0
            bench_adv_before = version_advance_snapshot(conn)
            bench_start = time.time()
            rounds = 0
            while True:
                rounds += 1
                write_recall_config(build_recall_config(
                    args, level, args.recall_sql_type, table, base_cfg,
                    args.recall_queries))
                before_json = list_json_files()
                log_path = os.path.join(args.churn_log_dir,
                                        "%s.recall%d.log" % (phase_id, rounds))
                rproc, rlog, r_t0 = start_recall_round(args, log_path)
                if rounds == 1:
                    if not wait_recall_started(rproc, log_path):
                        print("  (warn) run.py 未确认开始查询 (见 %s), 仍起写负载"
                              % log_path, file=sys.stderr, flush=True)
                    if phase["churn_concurrency"] > 0:
                        churn_proc, churn_log, churn_log_path = launch_churn()
                rc = wait_recall_round(rproc, rlog, args.run_timeout)
                r_elapsed = time.time() - r_t0
                recall = read_new_recall(args.recall_engine_name, before_json,
                                         args.recall_sql_type)
                if recall is None:
                    print("    (warn) 第 %d 轮没有拿到召回率 (rc=%s), 见 %s"
                          % (rounds, rc, log_path), file=sys.stderr, flush=True)
                else:
                    recalls.append(recall)
                print("    recall 第 %d 轮: %s (耗时 %.1fs)"
                      % (rounds, "NA" if recall is None else "%.4f" % recall,
                         r_elapsed), flush=True)
                elapsed = time.time() - bench_start
                churn_done = churn_proc is None or churn_proc.poll() is not None
                if rounds >= args.recall_max_rounds:
                    print("    (warn) 已到 --recall-max-rounds=%d, 结束查询窗口"
                          % args.recall_max_rounds, file=sys.stderr, flush=True)
                    break
                if args.churn_steps <= 0:
                    # 不限轮数: 窗口够了就停写负载
                    if elapsed >= args.recall_min_window:
                        if churn_proc is not None and churn_proc.poll() is None:
                            stop_churn(churn_proc, churn_log, churn_log_path)
                            churn_proc = churn_log = None
                            churn_done_expected = True
                        break
                elif elapsed >= args.recall_min_window and churn_done:
                    break
                elif elapsed >= args.update_window_max:
                    print("    (warn) 查询窗口到达 --update-window-max=%.0fs, 结束"
                          % args.update_window_max, file=sys.stderr, flush=True)
                    break
            bench_end = time.time()
            bench_adv_after = version_advance_snapshot(conn)
            bench_advance_events = version_advance_delta(bench_adv_before, bench_adv_after)
            remove_recall_config()
            bench_churn_steps = churn_steps(churn_log_path) - steps_before
            bench_rows_after = count_rows(conn, table)
            if args.query_log:
                bench_events, n_bench = query_log_events(
                    conn, table, bench_start, bench_end, (hit_event, miss_event))
                bench_hits = bench_events.get(hit_event, 0)
                bench_misses = bench_events.get(miss_event, 0)
                bench_queries = n_bench if n_bench >= 0 else -1
                if n_bench == 0:
                    print("    (warn) recall 窗口在 query_log 里没有 SELECT 记录",
                          file=sys.stderr, flush=True)
            bench_status = "recall"
            update_recall = sum(recalls) / len(recalls) if recalls else None
            print("    更新窗口内: churn 完成 %d 轮, recall %s (%d 轮), rows %d->%d"
                  % (bench_churn_steps,
                     "NA" if update_recall is None else "%.4f" % update_recall,
                     len(recalls), bench_rows_before, bench_rows_after), flush=True)
            # 窗口结束后收尾: 固定轮数还没跑完就等它跑完 (窗口外的轮次不参与对账);
            # 不限轮数则直接停掉写负载。
            if churn_proc is not None:
                if churn_proc.poll() is None:
                    if args.churn_steps > 0:
                        if not wait_churn_done(churn_proc, args):
                            print("  (warn) churn 在窗口结束后仍未跑完, 强制收尾",
                                  file=sys.stderr, flush=True)
                        churn_done_expected = True
                    else:
                        stop_churn(churn_proc, churn_log, churn_log_path)
                        churn_proc = churn_log = None
                        churn_done_expected = True
                elif churn_proc.returncode == 0:
                    # 窗口内已正常跑完全部批次, 不再告警
                    churn_done_expected = True
        # bench 阶段不恢复表, churn 也仍在运行 —— 与命中率窗口是同一负载状态,
        # 所以 update_qps 是"写负载 + 缓存状态都相同"下的端到端吞吐。
        if do_bench and not do_recall:
            bench_rows_before = count_rows(conn, table)
            bench_adv_before = version_advance_snapshot(conn)
            bench_start = time.time()
            pressure_stop = pressure_thread = pressure_samples = None
            if phase["churn_concurrency"] > 0 and args.pressure_sample_interval > 0:
                pressure_stop, pressure_thread, pressure_samples = start_pressure_monitor(
                    conn, table, args.pressure_sample_interval)
            if defer_churn:
                # 先开查询 (benchmark 后台跑, 上限 --update-window-max), 再起 churn,
                # churn 全部轮次跑完后给 benchmark 发 SIGINT 收尾 —— 它会打印累计
                # 报告 (QPS/延迟), 因此窗口内包含全部更新轮次。
                stop_evt = threading.Event()
                holder = {}

                def _bench_thread():
                    try:
                        holder["b"] = run_benchmark(
                            args, sql_file, bench_settings, phase["sql_mode"],
                            duration=args.update_window_max, stop_event=stop_evt)
                    except Exception as exc:  # noqa: BLE001
                        holder["e"] = exc

                th = threading.Thread(target=_bench_thread, name="bench-update")
                th.start()
                time.sleep(0.8)                    # 让查询先真正开始
                steps_before = 0
                churn_proc, churn_log, churn_log_path = launch_churn()
                if not wait_churn_done(churn_proc, args):
                    print("  (warn) churn 在 %.0fs 上限内未跑完, 强制收尾查询窗口; "
                          "剩余轮次在窗口外完成" % args.update_window_max,
                          file=sys.stderr, flush=True)
                stop_evt.set()
                th.join()
                bench = holder.get("b")
                bench_status = "ok" if bench else "fail"
                if holder.get("e") is not None:
                    print("  (warn) benchmark 失败: %s" % holder["e"],
                          file=sys.stderr, flush=True)
            else:
                steps_before = churn_steps(churn_log_path)
                try:
                    bench = run_benchmark(args, sql_file, bench_settings, phase["sql_mode"])
                    bench_status = "ok"
                except Exception as exc:  # noqa: BLE001
                    bench_status = "fail"
                    print("  (warn) benchmark 失败: %s" % exc, file=sys.stderr, flush=True)
            bench_end = time.time()
            if pressure_stop is not None:
                pressure_stop.set()
                pressure_thread.join(timeout=5.0)
                parts_values = [s[0] for s in pressure_samples if s[0] >= 0]
                if parts_values:
                    update_parts_avg = sum(parts_values) / len(parts_values)
                    update_parts_max = max(parts_values)
                merge_values = [s[1] for s in pressure_samples if s[1] >= 0]
                mutation_values = [s[2] for s in pressure_samples if s[2] >= 0]
                update_merges_max = max(merge_values) if merge_values else -1
                update_mutations_max = max(mutation_values) if mutation_values else -1
                print("    更新窗口压力(%d 次采样): parts avg=%.1f max=%d, "
                      "merges max=%d, mutations max=%d"
                      % (len(pressure_samples), update_parts_avg, update_parts_max,
                         update_merges_max, update_mutations_max), flush=True)
            bench_adv_after = version_advance_snapshot(conn)
            bench_advance_events = version_advance_delta(bench_adv_before, bench_adv_after)
            if args.query_log:
                bench_events, n_bench = query_log_events(
                    conn, table, bench_start, bench_end, (hit_event, miss_event))
                bench_hits = bench_events.get(hit_event, 0)
                bench_misses = bench_events.get(miss_event, 0)
                bench_queries = n_bench if n_bench >= 0 else -1
                if n_bench == 0:
                    print("    (warn) bench 窗口在 query_log 里没有 SELECT 记录",
                          file=sys.stderr, flush=True)
            bench_churn_steps = churn_steps(churn_log_path) - steps_before
            # 限速写: 每 worker 应在窗口内完成约 (轮数-1) 轮 (第 1 轮在窗口前
            # 由 wait_churn_ready 触发)。明显偏少说明存储跟不上固定间隔, 窗口内
            # 实际写入量偏低, 需要加大 --churn-interval。
            if args.churn_pace > 0 and phase["churn_concurrency"] > 0 and not defer_churn:
                frac = args.bench_duration / max(
                    getattr(args, "churn_window", args.bench_duration), 1e-9)
                expect = int(max(0, args.churn_steps - 1)
                             * phase["churn_concurrency"] * min(frac, 1.0))
                if expect > 0 and bench_churn_steps < 0.8 * expect:
                    print("    (warn) 窗口内只完成 %d 轮, 按 --churn-interval 预期约 %d 轮; "
                          "存储跟不上固定节奏, 窗口内写入量偏低"
                          % (bench_churn_steps, expect), file=sys.stderr, flush=True)
            # 非 defer 模式: 固定轮数下让 churn 把剩余轮次跑完 (defer 模式已在窗口
            # 内等它全部跑完, 这里不会再有时剩余轮次)。
            if (args.churn_steps > 0 and not churn_prewrite_done
                    and churn_proc is not None):
                if churn_proc.poll() is not None:
                    churn_done_expected = True
                    if args.churn_pace <= 0 and not defer_churn:
                        print("    (warn) churn 在 bench 窗口结束前已退出 (共 %d 轮/worker), "
                              "窗口后段无写负载; 可增大 --churn-steps 或缩短 --bench-duration"
                              % args.churn_steps, file=sys.stderr, flush=True)
                else:
                    try:
                        churn_proc.wait(timeout=max(600.0, args.churn_steps * 30.0))
                        churn_done_expected = True
                    except subprocess.TimeoutExpired:
                        print("    (warn) 等待 churn 收尾超时, 将强制结束",
                              file=sys.stderr, flush=True)
            bench_rows_after = count_rows(conn, table)
            # 窗口内轮数 = 全阶段轮数 - 窗口开始前已完成的轮数 (wait_churn_ready
            # 等到第一条 step 日志就开窗, 所以第一个 worker 的首轮通常算在窗口外)
            print("    更新窗口内: churn 完成 %d 轮 (全阶段 %d 轮), rows %d->%d"
                  % (bench_churn_steps, steps_before + bench_churn_steps,
                     bench_rows_before, bench_rows_after), flush=True)
            if (phase["churn_concurrency"] > 0 and bench_churn_steps == 0
                    and not churn_prewrite_done):
                print("    (warn) bench 期间 churn 没有完成任何一轮, 写负载可能未生效",
                      file=sys.stderr, flush=True)

        # 更新结束后: 先停 churn, 记录"更新后 part 数"并恢复后台 merge,
        # 再触发 OPTIMIZE FINAL, 测 merge 期间查询受影响程度与合并后的基准 QPS。
        if do_bench and getattr(args, "merge_bench", False) \
                and phase["churn_concurrency"] > 0:
            if churn_proc is not None:
                stop_churn(churn_proc, churn_log, churn_log_path,
                           churn_done_expected)
                churn_proc = churn_log = None
            finish_update()
            merge = run_merge_window(args, conn, churn, table, sql_file,
                                     bench_settings, phase["sql_mode"],
                                     hit_event, miss_event, hit_basis)
    finally:
        if churn_proc is not None:
            stop_churn(churn_proc, churn_log, churn_log_path, churn_done_expected)
        if do_recall:
            remove_recall_config()
        finish_update()
        # 后台 merge 已恢复: 等 merge/mutation 收尾且 part 数稳定后再采 parts_after。
        if phase["churn_concurrency"] > 0:
            wait_table_settled(conn, table, args.merge_settle_timeout,
                               "churn 结束后")

    parts_after = active_parts(conn, table)
    rows_after = count_rows(conn, table)

    # 整阶段 churn 统计: 实际总轮数、预期总轮数、单轮 delete+insert 耗时。
    # 预期 = 每 worker 轮数 × 并发; 实际明显少于预期说明间隔内跑不完一轮。
    churn_rounds_total, churn_round_max_s, churn_round_avg_s = \
        churn_round_stats(churn_log_path)
    churn_rounds_expected = (args.churn_steps * phase["churn_concurrency"]
                             if (args.churn_steps > 0
                                 and phase["churn_concurrency"] > 0) else 0)
    if churn_rounds_total > 0:
        print("    churn 总计 %d 轮 (预期 %d), 单轮耗时 max %.3fs / avg %.3fs"
              % (churn_rounds_total, churn_rounds_expected,
                 churn_round_max_s, churn_round_avg_s), flush=True)
        if args.churn_pace > 0 and churn_round_max_s > args.churn_pace:
            print("    (warn) 单轮最长 %.3fs 超过固定间隔 %.3fs: %d 并发下 1 轮在间隔内"
                  "跑不完, 实际节奏由存储决定 (实际 %d 轮 / 预期 %d 轮)"
                  % (churn_round_max_s, args.churn_pace,
                     phase["churn_concurrency"], churn_rounds_total,
                     churn_rounds_expected), file=sys.stderr, flush=True)
    # 更新结束后的 part 数: merge 全程运行, 这里记录的是"后台 merge 收敛后"的
    # 稳定值 (不是窗口结束瞬间的中间态), 同一写入量下各轮次应一致。
    if parts_after_update >= 0 and churn_rounds_total > 0:
        print("    更新后 parts=%d (基线 %d, %d 轮写入已由后台 merge 收敛)"
              % (parts_after_update, parts_before, churn_rounds_total),
              flush=True)

    # 本阶段统计已完成: 清空 query_log, 避免历史行累积占用空间, 也让下一阶段的
    # 窗口统计不受干扰 (--no-clear-query-log 可关闭, 便于事后排查)
    if args.query_log and args.clear_query_log:
        clear_query_log(conn)

    # 主窗口: 只跑 bench 时用 benchmark 窗口, 否则用 Python 窗口
    primary_events = window_events if do_python else bench_events
    advance_events = window_advance_events if do_python else bench_advance_events
    if args.query_log:
        # 计划级 / 树级 / 全缓存 三个口径统一由 cache_rates 计算
        rates = cache_rates(primary_events, hit_event, miss_event, hit_basis)
        hits, misses = rates["hits"], rates["misses"]
        hit_rate = rates["hit_rate"]
        all_hits, all_misses = rates["all_hits"], rates["all_misses"]
        all_hit_rate = rates["all_hit_rate"]
        tree_hits = primary_events.get("VectorQueryTreeCacheHits", 0)
        tree_misses = primary_events.get("VectorQueryTreeCacheMisses", 0)
        tree_hit_rate = rate_of(tree_hits, tree_misses)
    else:
        hits = misses = tree_hits = tree_misses = -1
        all_hits = all_misses = -1
        hit_rate = tree_hit_rate = all_hit_rate = None

    # merge 段 / 索引合并段 / 单 part 段的命中率: 与各自 QPS 窗口使用同一段
    # query_log 时间窗
    merge_rates = (cache_rates(merge["during_events"], hit_event, miss_event,
                               hit_basis)
                   if args.query_log and merge.get("during_events") else {})
    index_merge_rates = (cache_rates(merge.get("index_merge_events", {}),
                                     hit_event, miss_event, hit_basis)
                         if args.query_log
                         and merge.get("index_merge_events") else {})
    post_rates = (cache_rates(merge["post_events"], hit_event, miss_event,
                              hit_basis)
                  if args.query_log and merge.get("post_events") else {})
    warm_rates = (cache_rates(merge["warm_events"], hit_event, miss_event,
                              hit_basis)
                  if args.query_log and merge.get("warm_events") else {})
    baseline_rates = (cache_rates(baseline_events, hit_event, miss_event,
                                  hit_basis)
                      if args.query_log and baseline_events else {})

    lat.sort()
    mean_ms = sum(lat) / len(lat) if lat else 0.0
    qps = queries / elapsed if elapsed > 0 else 0.0
    eff_rate = effective_hit_rate(primary_events, hits, misses,
                                  "VectorQueryTreeCacheRestoreFailures"
                                  if hit_basis == "tree"
                                  else "QueryPlanCacheReplaceFailures")

    # ---- 更新窗口内的数据更新/版本刷新统计, 与 churn 更新轮次对账 ----
    # 引擎逻辑: 数据版本陈旧 -> 用旧计划刷新数据, 成功复用旧计划(不计 miss),
    # 失败才回退逻辑计划重建(1 次 miss)。因此窗口内应有
    #   版本推进次数 ≈ churn 轮次 (每轮一次更新)
    #   miss ∈ [刷新失败次数, 刷新失败次数 + 1(+TTL)]
    inv = primary_events.get(VERSION_INVALIDATION_EVENT, -1) if primary_events else -1
    refresh_cnt = primary_events.get(DATA_REFRESH_EVENT, 0) if primary_events else -1
    refresh_fail_cnt = (primary_events.get(DATA_REFRESH_FAIL_EVENT, 0)
                        if primary_events else -1)
    advance_total = advance_events.get(VERSION_ADVANCE_TOTAL_EVENT, -1) if advance_events else -1
    adv_insert = advance_events.get("QueryPlanCacheDataVersionAdvanceInsert", -1) if advance_events else -1
    adv_mutation = advance_events.get("QueryPlanCacheDataVersionAdvanceMutation", -1) if advance_events else -1
    adv_merge = advance_events.get("QueryPlanCacheDataVersionAdvanceMerge", -1) if advance_events else -1
    adv_ddl = advance_events.get("QueryPlanCacheDataVersionAdvanceDDL", -1) if advance_events else -1
    adv_background = advance_events.get("QueryPlanCacheDataVersionAdvanceBackground", -1) if advance_events else -1
    window_seconds = elapsed if do_python else max(bench_end - bench_start, 1e-9)
    version_check = "NA"
    version_refresh_check = "NA"
    basis = "-"
    if phase["churn_concurrency"] > 0 and args.version_check:
        # 窗口内轮次: bench 模式精确到窗口 (bench_churn_steps); python 模式退回总轮次
        window_rounds = bench_churn_steps if bench_churn_steps > 0 else churn_rounds_total
        if CACHE_LEVELS[level]["plan_cache"] == 0:
            version_check = "NA"            # 没开计划缓存: 只展示数据更新统计
        elif CACHE_LEVELS[level]["only_tree"]:
            # 仅 QueryTree 缓存档位跳过计划层, 不走数据版本刷新
            version_check = "SKIP"
        elif phase.get("data_version_check", -1) == 0:
            # 关闭数据版本校验: DML 直接清缓存, 不走快照刷新, 版本对账不适用
            version_check = "SKIP"
        elif inv < 0:
            version_check = "SKIP"          # 构建没有版本事件 / 窗口内未触发
        elif window_rounds == 0 and advance_total <= 0:
            version_check = "SKIP"          # 窗口内没有更新或版本没推进
        elif inv == 0 and advance_total <= 0:
            version_check = "SKIP"
        else:
            fails = max(refresh_fail_cnt, 0)
            ttl_extra = 1 if window_seconds > 60 else 0
            split_ops = getattr(args, "churn_split_ops", False)
            factor = 1 if split_ops else 2
            del_b, ins_b = churn_op_batches(churn_log_path)
            stop_merges = bool(update_merges_stopped)
            if advance_total >= 0:
                # 新版引擎: 按全局版本推进分来源统计核对。
                # 期望推进:
                #   * INSERT 批次必然在 part 提交时推进；
                #   * 停 MERGES 时 DELETE mutation 未落地不推进；不停 MERGES 时
                #     删除落地和后台 merge 会额外推进（另有 Merge/Mutation 统计）。
                if del_b or ins_b:
                    exp_lo = max(0, ins_b - 2)
                    exp_hi = (ins_b + 2) if stop_merges else None
                else:
                    exp_lo = max(1, factor * window_rounds - 2)
                    exp_hi = (factor * window_rounds + 2) if stop_merges else None
                if do_recall:
                    exp_lo = 1
                    exp_hi = None
                adv_expected_ok = (advance_total >= exp_lo
                                   and (exp_hi is None or advance_total <= exp_hi))
                # 刷新次数匹配:
                #   VersionInvalidations 是条目换新时累计的版本增量, 不应超过全局推进
                #   (尾部未观测/后台 merge 允许小幅差值);
                #   DataRefresh 为 leader 刷新次数, 跨版本合并时 <= VersionInvalidations。
                if inv >= 0:
                    # churn 在窗口开始前已启动；窗口起点前各 worker 可能已经完成
                    # 首轮更新，首次刷新会计入这些窗口外推进，容差按写并发放宽。
                    pre_window_slack = (max(0, phase["churn_concurrency"])
                                        if not defer_churn else 0)
                    tol = 2 + ttl_extra + pre_window_slack
                    slack = tol
                    if not stop_merges:
                        slack += max(0, adv_merge) + max(0, adv_mutation)                             + max(0, adv_background)
                    if do_recall:
                        slack += max(0, del_b + ins_b)
                    inv_match_ok = (inv <= advance_total + tol
                                    and advance_total - inv <= slack)
                    refresh_ledger_ok = (refresh_cnt <= max(inv, 0))
                    version_refresh_check = ("PASS"
                                             if (inv_match_ok and refresh_ledger_ok)
                                             else "FAIL")
                else:
                    inv_match_ok = True
                    version_refresh_check = "NA"
                # 冷启动首个计划最多由 query_concurrency 个并发查询各自 miss
                # 一次, 之后应全部命中; 刷新失败才会额外回退重建。
                cold_allow = max(1, args.query_concurrency) * 2
                miss_ok = fails <= misses <= fails + cold_allow + ttl_extra
                inv_ok = adv_expected_ok and (version_refresh_check != "FAIL")
                basis = ("全局推进期望 %d~%s; 刷新匹配: VersionInvalidations≈全局推进"
                         % (exp_lo, "∞" if exp_hi is None else exp_hi))
            else:
                # 旧构建没有全局版本推进事件: 退回原 churn 批次口径
                if do_recall:
                    hi = max(window_rounds, del_b + ins_b) + 2
                    inv_ok = 1 <= inv <= hi
                    miss_ok = fails <= misses <= inv + 1 + ttl_extra
                    basis = "稀疏查询口径: 1 <= 推进 <= %d" % hi
                else:
                    if del_b or ins_b:
                        lo = max(0, ins_b - 2)
                        hi = del_b + ins_b + 2
                    else:
                        lo = factor * window_rounds - 2
                        hi = factor * window_rounds + 2
                    inv_ok = lo <= inv <= hi
                    # 冷启动首个计划最多由 query_concurrency 个并发查询各自 miss
                    # 一次, 之后应全部命中; 刷新失败才会额外回退重建。
                    cold_allow = max(1, args.query_concurrency) * 2
                    miss_ok = fails <= misses <= fails + cold_allow + ttl_extra
                    basis = "写批次 %d 删 + %d 插 -> 期望 %d~%d" % (del_b, ins_b, lo, hi)
            # 注: DataRefresh 是 leader 刷新次数, 并发下 single-flight 只计一个 leader;
            # 跨多个版本的一轮刷新会使 DataRefresh <= VersionInvalidations。
            version_check = "PASS" if (inv_ok and miss_ok) else "FAIL"
        print("    数据更新对账: 窗口内 churn %d 轮, 版本推进(全局)=%s[insert=%s mutation=%s "
              "merge=%s ddl=%s background=%s], 条目版本推进(VersionInvalidations)=%d, "
              "刷新=%d/失败=%d, miss=%d, 刷新匹配=%s (%s, 批次形态=%s) -> %s"
              % (window_rounds, advance_total, adv_insert, adv_mutation, adv_merge,
                 adv_ddl, adv_background, inv, refresh_cnt, refresh_fail_cnt, misses,
                 version_refresh_check, basis,
                 "删/插分批次" if getattr(args, "churn_split_ops", False) else "删+插同轮",
                 version_check), flush=True)

    # 主窗口指标: bench 模式用 benchmark 报告值, 否则用 Python 客户端值
    if (do_bench and not do_python) or do_recall:
        # recall 查询任务没有 benchmark 报告: QPS/延迟记 NA, 只保留窗口秒数与召回率
        main_queries = bench_queries
        main_qps = ("%.1f" % bench["qps"]) if bench else "NA"
        main_mean = ("%.3f" % bench["mean_ms"]) if bench else "NA"
        main_p95 = ("%.3f" % bench["p95_ms"]) if bench else "NA"
        main_p99 = ("%.3f" % bench["p99_ms"]) if bench else "NA"
        window_s = "%.1f" % max(bench_end - bench_start, 1e-9)
    else:
        main_queries = queries
        main_qps = "%.1f" % qps
        main_mean = "%.3f" % mean_ms
        main_p95 = "%.3f" % percentile(lat, 0.95)
        main_p99 = "%.3f" % percentile(lat, 0.99)
        window_s = "%.1f" % elapsed

    row = {
        "phase": phase_id,
        "cache_level": level,
        "cache_settings": ";".join("%s=%s" % kv for kv in sorted(settings.items())) or "keep",
        "measure": args.measure,
        "query_task": "recall" if do_recall else "sql",
        "single_flight_refresh": phase.get("single_flight_refresh", -1),
        "data_version_check": phase.get("data_version_check", -1),
        "sql_mode": phase["sql_mode"],
        "sql_type": sql_type,
        "query_vectors": phase["query_vectors"],
        "churn_concurrency": phase["churn_concurrency"],
        "warmup_queries": args.warmup,
        "window_s": window_s,
        # --- 第 0 段: 基线 (更新前的原始状态) ---
        "baseline_qps": bench_val(baseline, "qps"),
        "baseline_mean_ms": bench_val(baseline, "mean_ms", "%.3f"),
        "baseline_p95_ms": bench_val(baseline, "p95_ms", "%.3f"),
        "baseline_p99_ms": bench_val(baseline, "p99_ms", "%.3f"),
        "baseline_hits": baseline_rates.get("hits", -1),
        "baseline_misses": baseline_rates.get("misses", -1),
        "baseline_hit_rate": ("%.4f" % baseline_rates["hit_rate"])
                             if baseline_rates.get("hit_rate") is not None else "NA",
        "baseline_all_hits": baseline_rates.get("all_hits", -1),
        "baseline_all_misses": baseline_rates.get("all_misses", -1),
        "baseline_all_hit_rate": ("%.4f" % baseline_rates["all_hit_rate"])
                                 if baseline_rates.get("all_hit_rate") is not None
                                 else "NA",
        # --- 第 1 段: 更新段 ---
        "update_queries": main_queries,
        "update_qps": main_qps,
        "update_mean_ms": main_mean,
        "update_p95_ms": main_p95,
        "update_p99_ms": main_p99,
        "update_status": bench_status,
        "update_recall": ("%.4f" % update_recall) if update_recall is not None else "NA",
        "recall_rounds": len(recalls) if do_recall else 0,
        "recall_queries": args.recall_queries if do_recall else 0,
        "hits": hits,
        "misses": misses,
        "hit_rate": ("%.4f" % hit_rate) if hit_rate is not None else "NA",
        "hit_basis": hit_basis,
        "effective_hit_rate": ("%.4f" % eff_rate) if eff_rate is not None else "NA",
        "tree_hits": tree_hits,
        "tree_misses": tree_misses,
        "tree_hit_rate": ("%.4f" % tree_hit_rate) if tree_hit_rate is not None else "NA",
        "all_hits": all_hits,
        "all_misses": all_misses,
        "all_hit_rate": ("%.4f" % all_hit_rate) if all_hit_rate is not None else "NA",
        "plan_cache_events": events_str(primary_events),
        "cache_hits_total": after.get(hit_event, -1),
        "cache_misses_total": after.get(miss_event, -1),
        "update_hit_rate": ("%.4f" % rate_of(bench_hits, bench_misses))
                           if rate_of(bench_hits, bench_misses) is not None else "NA",
        "update_plan_cache_events": events_str(bench_events),
        # 数据版本刷新统计 (更新段窗口): 成功=复用旧计划, 失败=回退重建
        "data_refresh": refresh_cnt,
        "data_refresh_failures": refresh_fail_cnt,
        # 数据版本推进次数 + 与 churn 更新轮次的对账结果
        "version_invalidations": inv,
        "version_check": version_check,
        "version_advance_total": advance_total,
        "version_advance_insert": adv_insert,
        "version_advance_mutation": adv_mutation,
        "version_advance_merge": adv_merge,
        "version_advance_ddl": adv_ddl,
        "version_advance_background": adv_background,
        "version_refresh_check": version_refresh_check,
        "stop_merges_during_update": 1 if update_merges_stopped else 0,
        "update_churn_steps": bench_churn_steps,
        "update_rows_before": bench_rows_before,
        "update_rows_after": bench_rows_after,
        "update_parts_avg": ("%.2f" % update_parts_avg)
                            if update_parts_avg >= 0 else "NA",
        "update_parts_max": update_parts_max,
        "update_merges_max": update_merges_max,
        "update_mutations_max": update_mutations_max,
        "churn_split_ops": 1 if getattr(args, "churn_split_ops", False) else 0,
        "churn_rounds_total": churn_rounds_total,
        "churn_rounds_expected": churn_rounds_expected,
        "churn_round_max_s": ("%.3f" % churn_round_max_s)
                             if churn_round_max_s >= 0 else "NA",
        "churn_round_avg_s": ("%.3f" % churn_round_avg_s)
                             if churn_round_avg_s >= 0 else "NA",
        # --- 第 2 段: merge 段 ---
        "merge_s": ("%.3f" % merge["merge_s"])
                   if merge.get("merge_s", -1) >= 0 else "NA",
        "merge_status": merge.get("merge_status", "skip"),
        "merge_window_s": "%.2f" % merge.get("merge_window_s", 0.0),
        "merge_parts": merge.get("parts", -1),
        "merge_qps": bench_val(merge.get("during"), "qps"),
        "merge_mean_ms": bench_val(merge.get("during"), "mean_ms", "%.3f"),
        "merge_p95_ms": bench_val(merge.get("during"), "p95_ms", "%.3f"),
        "merge_p99_ms": bench_val(merge.get("during"), "p99_ms", "%.3f"),
        "merge_hits": merge_rates.get("hits", -1),
        "merge_misses": merge_rates.get("misses", -1),
        "merge_hit_rate": ("%.4f" % merge_rates["hit_rate"])
                          if merge_rates.get("hit_rate") is not None else "NA",
        "merge_all_hits": merge_rates.get("all_hits", -1),
        "merge_all_misses": merge_rates.get("all_misses", -1),
        "merge_all_hit_rate": ("%.4f" % merge_rates["all_hit_rate"])
                              if merge_rates.get("all_hit_rate") is not None else "NA",
        # --- 第 2.5 段: 索引合并段 (parts=1, 向量索引仍在新 part 上重建) ---
        "index_merge_s": ("%.3f" % merge["index_merge_s"])
                         if merge.get("index_merge_s", -1) >= 0 else "NA",
        "index_merge_status": merge.get("index_merge_status", ""),
        "index_merge_window_s": "%.2f" % merge.get("index_merge_window_s", 0.0),
        "index_merge_qps": bench_val(merge.get("index_merge"), "qps"),
        "index_merge_mean_ms": bench_val(merge.get("index_merge"), "mean_ms", "%.3f"),
        "index_merge_p95_ms": bench_val(merge.get("index_merge"), "p95_ms", "%.3f"),
        "index_merge_p99_ms": bench_val(merge.get("index_merge"), "p99_ms", "%.3f"),
        "index_merge_hits": index_merge_rates.get("hits", -1),
        "index_merge_misses": index_merge_rates.get("misses", -1),
        "index_merge_hit_rate": ("%.4f" % index_merge_rates["hit_rate"])
                                if index_merge_rates.get("hit_rate") is not None
                                else "NA",
        "index_merge_all_hits": index_merge_rates.get("all_hits", -1),
        "index_merge_all_misses": index_merge_rates.get("all_misses", -1),
        "index_merge_all_hit_rate": ("%.4f" % index_merge_rates["all_hit_rate"])
                                    if index_merge_rates.get("all_hit_rate") is not None
                                    else "NA",
        "index_merge_bytes_start": merge.get("index_merge_bytes_start", -1),
        "index_merge_bytes_end": merge.get("index_merge_bytes_end", -1),
        # --- 第 3 段: 单 part 段 ---
        "single_part_qps": bench_val(merge.get("post"), "qps"),
        "single_part_mean_ms": bench_val(merge.get("post"), "mean_ms", "%.3f"),
        "single_part_p95_ms": bench_val(merge.get("post"), "p95_ms", "%.3f"),
        "single_part_p99_ms": bench_val(merge.get("post"), "p99_ms", "%.3f"),
        "single_part_hits": post_rates.get("hits", -1),
        "single_part_misses": post_rates.get("misses", -1),
        "single_part_hit_rate": ("%.4f" % post_rates["hit_rate"])
                                if post_rates.get("hit_rate") is not None else "NA",
        "single_part_all_hits": post_rates.get("all_hits", -1),
        "single_part_all_misses": post_rates.get("all_misses", -1),
        "single_part_all_hit_rate": ("%.4f" % post_rates["all_hit_rate"])
                                    if post_rates.get("all_hit_rate") is not None else "NA",
        # 紧接其后的热窗口: 与上面同状态, 只是缓存已被第一个窗口预热
        "single_part_warm_qps": bench_val(merge.get("warm"), "qps"),
        "single_part_warm_mean_ms": bench_val(merge.get("warm"), "mean_ms", "%.3f"),
        "single_part_warm_p95_ms": bench_val(merge.get("warm"), "p95_ms", "%.3f"),
        "single_part_warm_p99_ms": bench_val(merge.get("warm"), "p99_ms", "%.3f"),
        "single_part_warm_hits": warm_rates.get("hits", -1),
        "single_part_warm_misses": warm_rates.get("misses", -1),
        "single_part_warm_hit_rate": ("%.4f" % warm_rates["hit_rate"])
                                     if warm_rates.get("hit_rate") is not None else "NA",
        "single_part_warm_all_hits": warm_rates.get("all_hits", -1),
        "single_part_warm_all_misses": warm_rates.get("all_misses", -1),
        "single_part_warm_all_hit_rate": ("%.4f" % warm_rates["all_hit_rate"])
                                         if warm_rates.get("all_hit_rate") is not None else "NA",
        # 向量索引状态: 用来判断"单 part 段是否撞上索引重建"
        "index_ready_s": ("%.2f" % merge["index_ready_s"])
                         if merge.get("index_ready_s", -1) >= 0 else "NA",
        "index_status": merge.get("index_status", ""),
        "index_bytes_cold": merge.get("index_bytes_cold", -1),
        "index_bytes_warm": merge.get("index_bytes_warm", -1),
        "rows_after": rows_after,
        "parts_before": parts_before,
        "parts_after_update": parts_after_update,
        "parts_after": parts_after,
        "settings": ";".join("%s=%s" % (k, settings_all[k]) for k in sorted(settings_all)),
    }
    writer.writerow(row)
    if do_python:
        print("    python 窗口: queries=%d qps=%.1f mean=%.3fms p95=%.3fms p99=%.3fms"
              % (queries, qps, mean_ms, percentile(lat, 0.95), percentile(lat, 0.99)),
              flush=True)
    if bench:
        print("    更新段: qps=%.1f mean=%.3fms p95=%.3fms p99=%.3fms"
              % (bench["qps"], bench["mean_ms"], bench["p95_ms"], bench["p99_ms"]),
              flush=True)
    if do_recall:
        print("    更新段召回率: %s (%d 轮 × %s 条, 窗口 %s s, 命中率见下)"
              % (row["update_recall"], len(recalls),
                 args.recall_queries if args.recall_queries > 0 else "全部",
                 row["window_s"]), flush=True)
    if merge.get("during") or merge.get("post") or merge.get("index_merge"):
        print("    merge段 QPS %s / 索引合并段 QPS %s / 单part段 QPS %s / "
              "单part热窗口 QPS %s | merge %.2fs, 索引 %.2fs, parts=%s"
              % (bench_val(merge.get("during"), "qps"),
                 bench_val(merge.get("index_merge"), "qps"),
                 bench_val(merge.get("post"), "qps"),
                 bench_val(merge.get("warm"), "qps"),
                 merge.get("merge_s", -1.0),
                 merge.get("index_merge_s", -1.0), merge.get("parts", -1)),
              flush=True)
    if merge.get("post") and merge.get("warm"):
        # 冷/热对比: 第二个窗口明显回升说明单 part 段偏低主要是冷缓存造成
        cold = merge["post"].get("qps") or 0.0
        warm = merge["warm"].get("qps") or 0.0
        if cold > 0:
            print("    单 part 冷/热对比: %s -> %s QPS (%+.1f%%)"
                  % (cold, warm, (warm / cold - 1.0) * 100.0), flush=True)
    if merge.get("index_status") or merge.get("index_ready_s", -1) >= 0:
        print("    向量索引: 等待 %s 就绪, status=%s, 索引字节 索引合并 %s -> %s, "
              "单part 冷 %s -> 热 %s"
              % (("%.2fs" % merge["index_ready_s"])
                 if merge.get("index_ready_s", -1) >= 0 else "NA",
                 merge.get("index_status") or "NA",
                 merge.get("index_merge_bytes_start", -1),
                 merge.get("index_merge_bytes_end", -1),
                 merge.get("index_bytes_cold", -1),
                 merge.get("index_bytes_warm", -1)),
              flush=True)
    if baseline and (merge.get("post") or merge.get("warm")):
        # 恢复率: 全部合并完 (索引也 Built) 后能否回到更新前的初始 QPS
        base = baseline.get("qps") or 0.0
        final = ((merge.get("warm") or merge.get("post")) or {}).get("qps") or 0.0
        if base > 0 and final > 0:
            print("    恢复对比: 基线 %.1f -> 全部合并完 %.1f QPS (%+.1f%%)"
                  % (base, final, (final / base - 1.0) * 100.0), flush=True)
    print("    hits=%d misses=%d hit_rate=%s(%s) all_hit_rate=%s effective=%s "
          "rows=%d parts=%d->%d"
          % (hits, misses, row["hit_rate"], hit_basis, row["all_hit_rate"],
             row["effective_hit_rate"], rows_after, parts_before, parts_after),
          flush=True)
    print("    分段 QPS/命中率: 基线 %s/%s(全 %s) | 更新段 %s/%s(全 %s) | "
          "merge段 %s/%s(全 %s) | 索引合并段 %s/%s(全 %s) | "
          "单part段 %s/%s(全 %s) | 单part热 %s/%s(全 %s)"
          % (row["baseline_qps"], row["baseline_hit_rate"],
             row["baseline_all_hit_rate"],
             row["update_qps"], row["hit_rate"], row["all_hit_rate"],
             row["merge_qps"], row["merge_hit_rate"], row["merge_all_hit_rate"],
             row["index_merge_qps"], row["index_merge_hit_rate"],
             row["index_merge_all_hit_rate"],
             row["single_part_qps"], row["single_part_hit_rate"],
             row["single_part_all_hit_rate"],
             row["single_part_warm_qps"], row["single_part_warm_hit_rate"],
             row["single_part_warm_all_hit_rate"]),
          flush=True)
    if primary_events:
        print("    plan_cache_events: %s" % events_str(primary_events), flush=True)
    if advance_events:
        print("    data_version_advance_events: %s" % events_str(advance_events), flush=True)
    return row


def print_summary(rows):
    """打印 "档位 × 写并发" 的端到端 QPS 与命中率汇总 (行=档位, 列=churn 并发)。

    按 (sql_mode, sql_type) 分表: raw/normal、raw/cast、prepare/cast 各一张。
    """
    if not rows:
        return
    groups, concs = [], []
    for r in rows:
        key = (r["sql_mode"], r["sql_type"])
        if key not in groups:
            groups.append(key)
        c = int(r["churn_concurrency"])
        if c not in concs:
            concs.append(c)
    concs.sort()
    for mode, sql_type in groups:
        index, levels = {}, []
        for r in rows:
            if (r["sql_mode"], r["sql_type"]) != (mode, sql_type):
                continue
            index[(r["cache_level"], int(r["churn_concurrency"]))] = r
            if r["cache_level"] not in levels:
                levels.append(r["cache_level"])
        print("\n===== 汇总 %s/%s: 端到端 QPS/命中率 (行=缓存档位, 列=churn 写并发) ====="
              % (mode, sql_type), flush=True)
        print("%-26s" % "cache_level" + "".join("%20s" % ("c%d" % c) for c in concs),
              flush=True)
        for level in levels:
            cells = []
            for c in concs:
                r = index.get((level, c))
                if r is None:
                    cells.append("-")
                    continue
                qps = r["update_qps"]
                cells.append("%s/%s" % (qps, r["hit_rate"]))
            print("%-26s" % level + "".join("%20s" % c for c in cells), flush=True)
        print("  (单元格 = 更新段 QPS/命中率; QPS 来自 clickhouse benchmark 报告值)",
              flush=True)


# ---------------------------------------------------------------------------
# 单飞刷新对比 (query_plan_cache_single_flight_refresh = 0 vs 1)
# ---------------------------------------------------------------------------


def print_single_flight_summary(rows, args):
    """对比 query_plan_cache_single_flight_refresh=0/1 在更新窗口内的 QPS。

    同一 (档位, SQL 形态, 查询向量池, 写并发) 下两次实验的表恢复快照、churn 批次
    数与批次间隔完全一致, 唯一差别是"数据版本陈旧后是否单飞刷新", 因此
    update_qps 的差异就是该优化在更新负载下的收益。

    机理证据: data_refresh / version_invalidations (每次版本推进触发了多少次数据
    快照刷新)
      * sf=1: 同一 key 同时只让一个查询刷新, 比值应接近 1;
      * sf=0: 每个发现陈旧的并发查询都自己刷新, 比值随查询并发放大。
    判定: 更新段 QPS 提升 >= --single-flight-min-gain (默认 3%) 记为 PASS。
    """
    def num(val):
        try:
            return float(val)
        except (TypeError, ValueError):
            return None

    groups = {}
    for r in rows:
        sf = r.get("single_flight_refresh", -1)
        if sf is None or sf < 0:
            continue
        key = (r["cache_level"], r["sql_mode"], r["sql_type"],
               int(r["query_vectors"]), int(r["churn_concurrency"]))
        groups.setdefault(key, {})[sf] = r
    pairs = [(k, g) for k, g in groups.items() if 0 in g and 1 in g]
    if not pairs:
        return

    min_gain = getattr(args, "single_flight_min_gain", 3.0)
    print("\n===== 单飞刷新对比: query_plan_cache_single_flight_refresh 0 vs 1 "
          "(更新段, 同一写负载) =====", flush=True)
    print("%-34s %9s %9s %8s %13s %13s %8s %8s %s"
          % ("档位/形态/类型/池/并发", "qps(0)", "qps(1)", "gain",
             "刷新/版本(0)", "刷新/版本(1)", "hit(0)", "hit(1)", "判定"), flush=True)
    gains, ratios0, ratios1 = [], [], []
    for key, g in sorted(pairs):
        r0, r1 = g[0], g[1]
        q0, q1 = num(r0["update_qps"]), num(r1["update_qps"])
        inv0, inv1 = num(r0["version_invalidations"]), num(r1["version_invalidations"])
        ref0, ref1 = num(r0["data_refresh"]), num(r1["data_refresh"])
        ratio0 = (ref0 / inv0) if (ref0 is not None and inv0) else None
        ratio1 = (ref1 / inv1) if (ref1 is not None and inv1) else None
        gain = (q1 / q0 - 1.0) * 100.0 if (q0 and q1) else None
        if gain is not None:
            gains.append(gain)
        if ratio0 is not None:
            ratios0.append(ratio0)
        if ratio1 is not None:
            ratios1.append(ratio1)
        if gain is None:
            verdict = "NA"
        else:
            verdict = "PASS" if gain >= min_gain else "FAIL"
        print("%-34s %9s %9s %8s %13s %13s %8s %8s %s"
              % ("%s/%s/%s/%d/c%d" % (key[0], key[1], key[2], key[3], key[4]),
                 r0["update_qps"], r1["update_qps"],
                 "NA" if gain is None else "%+.1f%%" % gain,
                 "NA" if ratio0 is None else "%.2f" % ratio0,
                 "NA" if ratio1 is None else "%.2f" % ratio1,
                 r0["hit_rate"], r1["hit_rate"], verdict), flush=True)
    print("  (qps = CSV 的 update_qps; 刷新/版本 = data_refresh / "
          "version_invalidations, 单飞应接近 1; hit = hit_rate)", flush=True)
    if ratios0 and ratios1:
        print("  机理: 平均 刷新/版本 = %.2f (sf=0) -> %.2f (sf=1)"
              % (sum(ratios0) / len(ratios0), sum(ratios1) / len(ratios1)),
              flush=True)
    if not gains:
        print("  结论: 没有可用的更新段 QPS (update_qps=NA), 无法判定", flush=True)
        return
    avg = sum(gains) / len(gains)
    passed = sum(1 for g in gains if g >= min_gain)
    if avg >= min_gain and all(g > 0 for g in gains):
        verdict = "有效"
    elif avg > 0:
        verdict = "收益不显著 (低于阈值)"
    else:
        verdict = "未观察到收益"
    print("  结论: %d/%d 组提升 >= %.1f%%, 平均 %+.1f%% -> "
          "query_plan_cache_single_flight_refresh=1 %s"
          % (passed, len(gains), min_gain, avg, verdict), flush=True)


# ---------------------------------------------------------------------------
# 数据版本校验/快照刷新对比 (query_plan_cache_data_version_check = 0 vs 1)
# ---------------------------------------------------------------------------

def print_data_version_check_summary(rows, args):
    """对比三组：Baseline(off) / plan(dv=0) / plan+数据刷新(dv=1)。

    是否走数据刷新通过 update_hit_rate（计划命中率）与 data_refresh 次数区分：
    - dv=0：DML 直接清缓存（hit 率明显下降，data_refresh=0）；
    - dv=1：命中时校验数据版本并刷新快照（hit 率维持高位，data_refresh>0）。
    """
    def num(val):
        try:
            return float(val)
        except (TypeError, ValueError):
            return None

    plan_rows = [r for r in rows
                 if num(r.get("data_version_check")) is not None
                 and num(r.get("data_version_check")) >= 0]
    if not plan_rows:
        return

    groups = {}
    for r in plan_rows:
        dv = int(float(r["data_version_check"]))
        if dv not in (0, 1):
            continue
        key = (r["cache_level"], r["sql_mode"], r["sql_type"],
               int(r["query_vectors"]), int(r["churn_concurrency"]))
        groups.setdefault(key, {})[dv] = r

    baseline_levels = [lv for lv, info in CACHE_LEVELS.items()
                       if info.get("plan_cache", 0) == 0]
    if "off" in baseline_levels:
        baseline_levels.remove("off")
        baseline_levels.insert(0, "off")

    def find_baseline(row):
        for lv in baseline_levels:
            for r in rows:
                if (r["cache_level"] == lv
                        and r["sql_mode"] == row["sql_mode"]
                        and r["sql_type"] == row["sql_type"]
                        and int(r["query_vectors"]) == int(row["query_vectors"])
                        and int(r["churn_concurrency"]) == int(row["churn_concurrency"])
                        and int(float(r.get("single_flight_refresh", -1) or -1)) == -1):
                    return r
        return None

    print("\n===== 数据版本校验/快照刷新对比: dv=0 (plan) vs dv=1 (plan+刷新), "
          "Baseline=off =====", flush=True)
    print("%-30s %9s %9s %9s %8s %8s %8s %8s %7s %7s %13s"
          % ("档位/形态/类型/池/并发", "base_qps", "qps(0)", "qps(1)",
             "g0/base", "g1/base", "g1/g0", "hit(0)", "hit(1)",
             "刷新(0/1)", "版本(0/1)"), flush=True)
    gains_vs_base0, gains_vs_base1, gains_dv = [], [], []
    hits0, hits1 = [], []
    for key, g in sorted(groups.items()):
        if 0 not in g or 1 not in g:
            continue
        r0, r1 = g[0], g[1]
        q0, q1 = num(r0["update_qps"]), num(r1["update_qps"])
        base = find_baseline(r1)
        qb = num(base["update_qps"]) if base is not None else None
        h0, h1 = num(r0["update_hit_rate"]), num(r1["update_hit_rate"])
        g0 = (q0 / qb - 1.0) * 100.0 if (qb and q0) else None
        g1 = (q1 / qb - 1.0) * 100.0 if (qb and q1) else None
        gd = (q1 / q0 - 1.0) * 100.0 if (q0 and q1) else None
        for v, arr in ((g0, gains_vs_base0), (g1, gains_vs_base1), (gd, gains_dv)):
            if v is not None:
                arr.append(v)
        if h0 is not None:
            hits0.append(h0)
        if h1 is not None:
            hits1.append(h1)
        print("%-30s %9s %9s %9s %8s %8s %8s %7.4f %7.4f %7s/%-7s %7s/%-7s"
              % ("%s/%s/%s/%d/c%d" % (key[0], key[1], key[2], key[3], key[4]),
                 "NA" if qb is None else "%.1f" % qb,
                 r0["update_qps"], r1["update_qps"],
                 "NA" if g0 is None else "%+.1f%%" % g0,
                 "NA" if g1 is None else "%+.1f%%" % g1,
                 "NA" if gd is None else "%+.1f%%" % gd,
                 h0 if h0 is not None else 0.0,
                 h1 if h1 is not None else 0.0,
                 r0["data_refresh"], r1["data_refresh"],
                 r0["version_invalidations"], r1["version_invalidations"]),
              flush=True)
    print("  (Baseline=off 档；plan=dv0 不做版本校验/刷新，DML 会直接清缓存；"
          "plan+刷新=dv1；hit 为更新段计划命中率)", flush=True)
    if gains_dv:
        print("  平均: plan 相对 Baseline %+.1f%%, plan+刷新相对 Baseline %+.1f%%, "
              "刷新相对不刷新 %+.1f%%"
              % (sum(gains_vs_base0) / max(len(gains_vs_base0), 1),
                 sum(gains_vs_base1) / max(len(gains_vs_base1), 1),
                 sum(gains_dv) / len(gains_dv)), flush=True)
    if hits0 and hits1:
        print("  计划命中率均值: dv0=%.4f, dv1=%.4f" % (
            sum(hits0) / len(hits0), sum(hits1) / len(hits1)), flush=True)



# ---------------------------------------------------------------------------
# 数据版本失效校验 (STOP MERGES + 逐次批量更新)
# ---------------------------------------------------------------------------

VERSION_CHECK_FIELDS = [
    "timestamp", "table", "cache_level", "updates", "step", "action",
    "hits", "misses", "data_refresh", "data_refresh_failures",
    "cumulative_misses", "expected_misses",
    "elapsed_s", "parts", "status", "note",
]


def version_update_vectors(args, churn, info, count):
    """取 count 条向量, 作为每轮"追加写入"更新的数据。

    优先从数据集的 train/test 按顺序取 (取模防越界), 没有数据集时按
    ``--seed`` 生成, 保证多轮完全可复现。
    """
    dim = args.dim or info["dim"]
    vectors = None
    if not args.no_dataset:
        path = churn.resolve_dataset_path(args, info)
        if path:
            try:
                import h5py
                with h5py.File(path, "r") as f:
                    key = "train" if "train" in f else ("test" if "test" in f else None)
                    if key is not None:
                        dset = f[key]
                        total = dset.shape[0]
                        vectors = [dset[i % total].astype("float32").tolist()
                                   for i in range(count)]
            except Exception as exc:  # noqa: BLE001 - 读不到就退回随机向量
                print("  (warn) 读取数据集向量失败, 改用 --seed 随机向量: %s" % exc,
                      file=sys.stderr, flush=True)
    if vectors is None:
        rng = random.Random(args.seed)
        vectors = [[rng.random() for _ in range(dim)] for _ in range(count)]
    return vectors


def apply_update_batch(conn, table, id_col, vec_col, ids, vectors, batch=1000):
    """执行一次"批量更新"：追加写入一批新 id 的行。

    为什么不用 DELETE + INSERT：``SYSTEM STOP MERGES`` 期间轻量删除产生的
    mutation 不会落地（``system.mutations.is_done`` 一直为 0，行在查询里仍可见，
    必须 START MERGES 后才生效，实测同步删除会卡到驱动超时）。而 INSERT 会
    立刻生成新 part（= 新的数据版本），不依赖 merge，正好用来逐次推进版本。
    """
    for start in range(0, len(ids), batch):
        rows = [[ids[j], vectors[j]] for j in range(start, min(start + batch, len(ids)))]
        conn.insert(table, [id_col, vec_col], rows)


def write_version_csv(path, rows):
    """把版本校验的每一步追加到独立 CSV (列结构变化时旧文件改名留档)。"""
    directory = os.path.dirname(os.path.abspath(path))
    if directory:
        os.makedirs(directory, exist_ok=True)
    new_file = not os.path.exists(path) or os.path.getsize(path) == 0
    if not new_file:
        with open(path) as fh:
            old_header = fh.readline().rstrip("\r\n")
        if old_header != ",".join(VERSION_CHECK_FIELDS):
            bak = "%s.%s.bak" % (path, time.strftime("%Y%m%d-%H%M%S"))
            os.replace(path, bak)
            print("注意: 版本校验结果列结构已变化, 旧文件改名为 %s" % bak,
                  file=sys.stderr, flush=True)
            new_file = True
    with open(path, "a", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=VERSION_CHECK_FIELDS)
        if new_file:
            writer.writeheader()
        for row in rows:
            writer.writerow({k: row.get(k, "") for k in VERSION_CHECK_FIELDS})


def run_version_check(args, churn, info, conn, dialect, settings, vecs, out_path,
                      level=None):
    """在命中实验内核对"数据版本刷新": 每次更新 vs refresh/miss 次数。

    流程:
      1. 先等后台收尾再 ``SYSTEM STOP MERGES``: 把"数据版本变化"的唯一来源
         限制为本次更新。否则后台 merge 也会推进版本, 计数会被放大, 没法对账;
      2. 清空计划缓存, 用同一条查询预热两次: 第一次必 miss (首次未命中),
         第二次应 hit (证明缓存确实生效);
      3. 循环 N 次: 一次批量更新 (追加写入一批新 id 的行, 每次生成新 part)
         后立刻跑同一条查询;
      4. ``SYSTEM START MERGES`` 恢复后台合并, 并清理本次追加的行;
      5. 对账 (按当前引擎逻辑: 数据版本陈旧后用旧计划刷新数据):
           * 刷新成功 -> 直接复用旧计划, 不计 miss, 只 +1 次
             QueryPlanCacheDataRefresh;
           * 刷新失败 -> QueryPlanCacheDataRefreshFailures +1, 回退到
             "逻辑计划重新生成物理计划", 该次查询计 1 次 miss;
         因此: refresh + refresh_failures == N, 且
         miss == 1(首次) + refresh_failures (+ TTL 额外次数)。
         若构建不产生刷新事件 (旧逻辑: 每次更新直接失效), 退回校验
         miss == N + 1。整体耗时每超过 60s 允许额外 1 次 miss (TTL 到期)。

    返回写入 CSV 的行列表; 同时打印逐步明细与 PASS/FAIL。
    """
    table = info["table"]
    level = level or args.version_cache_level
    updates = args.version_updates
    stamp = time.strftime("%Y-%m-%d %H:%M:%S")
    rows = []
    if dialect is None:
        print("  (warn) 无法识别计划缓存事件名, 跳过数据版本失效校验",
              file=sys.stderr, flush=True)
        return rows
    if not vecs:
        print("  (warn) 没有查询向量, 跳过数据版本失效校验",
              file=sys.stderr, flush=True)
        return rows

    def counters():
        table_events = plan_cache_counters(conn)
        return (table_events.get(dialect["hit"], 0),
                table_events.get(dialect["miss"], 0),
                table_events.get(DATA_REFRESH_EVENT, 0),
                table_events.get(DATA_REFRESH_FAIL_EVENT, 0))

    def record(step, action, hits, misses, refresh, refresh_fail,
               expected, elapsed, status, note=""):
        rows.append({
            "timestamp": stamp, "table": table, "cache_level": level,
            "updates": updates, "step": step, "action": action,
            "hits": hits, "misses": misses,
            "data_refresh": refresh, "data_refresh_failures": refresh_fail,
            "cumulative_misses": cumulative_misses,
            "expected_misses": expected,
            "elapsed_s": "%.3f" % elapsed,
            "parts": active_parts(conn, table),
            "status": status, "note": note,
        })

    cumulative_misses = 0
    print("\n>>> 数据版本失效校验: table=%s level=%s updates=%d rows/update=%d"
          % (table, level, updates, args.version_update_rows), flush=True)
    apply_settings(conn, settings)
    wait_table_settled(conn, table, args.merge_settle_timeout, "版本校验前")
    vc_stop_merges = (args.version_check
                      if getattr(args, "stop_merges_during_update", None) is None
                      else args.stop_merges_during_update)
    if vc_stop_merges:
        conn.command("SYSTEM STOP MERGES %s" % table)
        print("    已 SYSTEM STOP MERGES %s (只让本次更新推进数据版本)" % table,
              flush=True)
    else:
        print("    未停止 MERGES %s (merge 推进也计入版本统计)" % table, flush=True)
    t_start = time.time()
    appended_ids = []
    start_id = 0
    per_step = []
    per_step_refresh = []
    refresh_total = 0
    refresh_fail_total = 0
    try:
        conn.command(dialect["clear_sql"])
        sql = build_raw_sql(table, args.vec_col, args.ef, args.topk,
                            raw_literal(vecs[0], "normal"))

        # ---- 预热: 第一次必 miss, 第二次应 hit ----
        for step, action, expect in ((1, "warm-cold", "miss>=1"),
                                     (2, "warm-repeat", "miss=0")):
            before = counters()
            t0 = time.time()
            conn.query(sql)
            elapsed = time.time() - t0
            after = counters()
            hits, misses = after[0] - before[0], after[1] - before[1]
            refresh, refresh_fail = after[2] - before[2], after[3] - before[3]
            cumulative_misses += misses
            ok = (misses >= 1) if expect == "miss>=1" else (misses == 0 and hits >= 1)
            record(step, action, hits, misses, refresh, refresh_fail,
                   "-", elapsed, "PASS" if ok else "FAIL",
                   "" if ok else "预热行为异常 (期望 %s)" % expect)
            print("    预热 %-12s hits=%d misses=%d refresh=%d refresh_fail=%d (%.3fs)"
                  % (action, hits, misses, refresh, refresh_fail, elapsed), flush=True)

        # ---- 逐次更新 (追加写入新行) + 同一条查询 ----
        vectors = version_update_vectors(args, churn, info, args.version_update_rows)
        max_row = conn.query("SELECT max(%s) FROM %s" % (args.id_col, table))
        start_id = (int(max_row[0][0] or 0) + 1) if max_row else 1
        print("    更新方式: 每轮追加 %d 行 (id >= %d), 每次新 part = 一个新数据版本"
              % (len(vectors), start_id), flush=True)
        for i in range(1, updates + 1):
            ids = [start_id + (i - 1) * len(vectors) + k for k in range(len(vectors))]
            appended_ids.extend(ids)
            before = counters()
            t0 = time.time()
            apply_update_batch(conn, table, args.id_col, args.vec_col, ids, vectors)
            conn.query(sql)
            elapsed = time.time() - t0
            after = counters()
            hits, misses = after[0] - before[0], after[1] - before[1]
            refresh, refresh_fail = after[2] - before[2], after[3] - before[3]
            cumulative_misses += misses
            refresh_total += refresh
            refresh_fail_total += refresh_fail
            per_step.append(misses)
            per_step_refresh.append((refresh, refresh_fail))
            if refresh and not misses:
                verdict = "刷新成功, 直接复用旧计划 (无 miss)"
                ok = True
            elif refresh_fail:
                verdict = "刷新失败, 回退逻辑计划重建 (应有 1 次 miss)"
                ok = misses >= 1
            else:
                verdict = "未使用数据刷新, 计划直接失效重建"
                ok = misses == 1
            record(2 + i, "update-%d" % i, hits, misses, refresh, refresh_fail,
                   i + 1, elapsed, "PASS" if ok else "FAIL",
                   "" if ok else "本次更新行为异常: miss=%d refresh=%d refresh_fail=%d"
                                 % (misses, refresh, refresh_fail))
            print("    更新 %d/%d: hits=%d misses=%d refresh=%d refresh_fail=%d"
                  " (累计 miss %d, 刷新 %d/%d) %.2fs"
                  % (i, updates, hits, misses, refresh, refresh_fail,
                     cumulative_misses, refresh_total, refresh_fail_total, elapsed),
                  flush=True)
            if args.version_interval > 0 and i < updates:
                time.sleep(args.version_interval)
        elapsed_total = time.time() - t_start
    finally:
        if vc_stop_merges:
            try:
                conn.command("SYSTEM START MERGES %s" % table)
                print("    已 SYSTEM START MERGES %s" % table, flush=True)
            except Exception as exc:  # noqa: BLE001 - 恢复失败只告警
                print("  (warn) SYSTEM START MERGES %s 失败: %s" % (table, exc),
                      file=sys.stderr, flush=True)
        # 清理本次追加的行: 恢复 merge 后删除会立即落地 (STOP MERGES 期间删不动)
        if appended_ids:
            try:
                conn.command("DELETE FROM %s WHERE %s >= %d"
                             % (table, args.id_col, start_id),
                             settings={"lightweight_deletes_sync": 2})
                print("    已清理本次追加的 %d 行 (id >= %d)"
                      % (len(appended_ids), start_id), flush=True)
                wait_table_settled(conn, table,
                                   min(args.merge_settle_timeout, 120.0), "版本校验后清理")
            except Exception as exc:  # noqa: BLE001 - 清理失败只告警
                print("  (warn) 清理追加行失败 (id >= %d, %d 行): %s"
                      % (start_id, len(appended_ids), exc),
                      file=sys.stderr, flush=True)
        # 异常中断时也把已完成的步骤落盘, 便于排查
        if sys.exc_info()[0] is not None:
            write_version_csv(out_path, rows)
            print("  (warn) 版本校验中断, 已完成步骤已保存到 %s" % out_path,
                  file=sys.stderr, flush=True)

    # ---- 对账 (按"旧计划刷新数据"的新逻辑) ----
    ttl_extra = 1 if elapsed_total > 60 else 0
    has_refresh_events = bool(refresh_total or refresh_fail_total)
    if has_refresh_events:
        # 每次更新: 刷新成功 -> 复用旧计划(0 miss); 刷新失败 -> 回退重建(1 miss)
        model = "数据刷新复用 (refresh/refresh_failures)"
        expected_updates = updates
        actual_updates = refresh_total + refresh_fail_total
        expected = 1 + refresh_fail_total + ttl_extra
        ok = (actual_updates == expected_updates) and (cumulative_misses == expected)
    else:
        # 构建没有刷新事件: 退回"每次更新直接失效重建"的口径
        model = "更新即失效重建 (未观测到数据刷新事件)"
        expected_updates = updates
        actual_updates = updates
        expected = 1 + updates + ttl_extra
        ok = cumulative_misses == expected
    status = "PASS" if ok else "FAIL"
    note = ""
    if not ok:
        note = ("命中机制=%s; 更新 %d 次, refresh=%d, refresh_failures=%d, "
                "miss=%d, 期望 miss=%d%s; 逐步 miss=%s, 逐步 refresh=%s"
                % (model, updates, refresh_total, refresh_fail_total,
                   cumulative_misses, expected,
                   " (耗时 %.0fs > 60s, 允许 +1)" % elapsed_total if ttl_extra else "",
                   per_step, per_step_refresh))
    rows.append({
        "timestamp": stamp, "table": table, "cache_level": level,
        "updates": updates, "step": "summary", "action": "summary",
        "hits": "", "misses": cumulative_misses,
        "data_refresh": refresh_total,
        "data_refresh_failures": refresh_fail_total,
        "cumulative_misses": cumulative_misses,
        "expected_misses": expected if not ttl_extra else "%d(+%d)" % (expected, ttl_extra),
        "elapsed_s": "%.3f" % elapsed_total,
        "parts": active_parts(conn, table), "status": status, "note": note,
    })
    print("\n===== 数据版本失效/刷新对账 =====", flush=True)
    print("    更新次数        : %d (每轮追加 %d 行, 结束后自动清理)"
          % (updates, args.version_update_rows), flush=True)
    print("    命中机制        : %s" % model, flush=True)
    print("    data_refresh    : %d" % refresh_total, flush=True)
    print("    data_refresh_failures : %d" % refresh_fail_total, flush=True)
    print("    plan 未命中次数 : %d" % cumulative_misses, flush=True)
    if has_refresh_events:
        expected_text = "miss %d (首次 1 + 刷新失败 %d)" % (expected, refresh_fail_total)
    else:
        expected_text = "miss %d (首次 1 + 更新 %d)" % (expected, updates)
    print("    期望            : 更新覆盖 %d 次(refresh+refresh_failures), %s%s"
          % (expected_updates, expected_text,
             "; 耗时 %.1fs > 60s, 允许 +1" % elapsed_total if ttl_extra else ""),
          flush=True)
    print("    逐步 miss       : %s" % per_step, flush=True)
    print("    逐步 refresh    : %s" % per_step_refresh, flush=True)
    print("    判定            : %s%s" % (status, (" - " + note) if note else ""),
          flush=True)
    write_version_csv(out_path, rows)
    print("    明细 CSV        : %s" % out_path, flush=True)
    return rows


def build_parser():
    p = argparse.ArgumentParser(
        description="MyScale 查询计划缓存命中率压测 (不同查询/写负载)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("-t", "--table", default="4",
                   help="目标表: 序号(1-5) 或表名, 须在 myscale-churn.py 的表列表中")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9100)
    p.add_argument("--protocol", choices=["tcp", "http"], default="tcp")
    p.add_argument("--user", default="default")
    p.add_argument("--password", default="")
    p.add_argument("--database", default="default")
    p.add_argument("--id-col", default="id")
    p.add_argument("--vec-col", default="vector")

    # 查询形态 / 负载维度
    p.add_argument("--sql-modes", nargs="+", choices=["raw", "prepare"],
                   default=["raw", "prepare"],
                   help="SQL 层形态: raw=向量内联, prepare=向量参数化")
    p.add_argument("--sql-types", nargs="+", choices=list(SQL_TYPES),
                   default=["normal", "cast", "cast_array"],
                   help="向量字面量写法 (与 myscale-benchmark.sh 的 SQL_TYPES 对齐); "
                        "mixed/normal_random 仅 raw 支持")
    p.add_argument("--query-vectors", nargs="+", type=int, default=[1],
                   help="每个阶段的查询向量池大小 (即工作集)")
    p.add_argument("--churn-concurrency", nargs="+", type=int, default=[0],
                   help="每个阶段叠加的 churn 写并发; 0=纯查询")
    p.add_argument("--query-concurrency", type=int, default=8)
    p.add_argument("--update-window-max", type=float, default=300.0,
                   help="固定轮数模式下更新窗口的上限秒数: 查询先起, churn 跑完即停; "
                        "超过该上限仍未跑完则强制收尾 (churn 继续跑完, 但不再计入 QPS 窗口)")
    p.add_argument("--duration", type=float, default=30.0,
                   help="每阶段正式测量时长 (秒)")
    p.add_argument("--warmup", type=int, default=1,
                   help="预热执行的 SQL 条数 (默认 1 条, 0=不预热)")
    p.add_argument("--ef", type=int, default=100, help="distance() 的 ef_s")
    p.add_argument("--topk", type=int, default=10)
    p.add_argument("--prep-param", default="vec",
                   help="prepare 模式的数组参数名 (SET param_<name>)")
    p.add_argument("--prep-param-text", default="vec_text",
                   help="prepare + cast 形态的字符串参数名")
    p.add_argument("--cache-levels", nargs="+", default=list(CACHE_LEVELS),
                   choices=CACHE_LEVEL_CHOICES,
                   help="缓存档位序列 (与 run-benchmark-loop.sh 的 CACHE_LEVELS 一致); "
                        "keep=沿用 users.xml 当前值, 不下发 SET")
    p.add_argument("--single-flight-refresh", nargs="+", type=int, default=[1],
                   help="query_plan_cache_single_flight_refresh 的取值序列: 1=数据版本"
                        "陈旧时单飞刷新 (同一缓存 key 同时只让一个查询刷新数据快照, "
                        "其余并发查询等它刷新完直接命中), 0=每个发现陈旧的查询各自刷新; "
                        "给 `0 1` 即在同一写负载下对比 QPS。档位没开计划缓存时该维不"
                        "适用 (CSV 记 -1)")
    p.add_argument("--single-flight-min-gain", type=float, default=3.0,
                   help="判定 single_flight=1 有效的更新段 QPS 提升阈值 (百分比)")
    p.add_argument("--query-plan-cache-data-version-check", "--data-version-check",
                   dest="data_version_check", nargs="+", type=int, default=[1],
                   help="query_plan_cache_data_version_check 的取值序列: 1=命中时校验"
                        "数据版本并在陈旧时刷新快照, 0=关闭校验(不刷新, 由 DML 直接清缓存); "
                        "给 `0 1` 即对比 plan(不刷新) 与 plan+数据刷新; 档位未开计划缓存时"
                        "该维不适用 (CSV 记 -1)")
    p.add_argument("--clear-cache", action=argparse.BooleanOptionalAction, default=True,
                   help="每阶段预热前清空计划缓存 (语句按构建方言自动选择)")
    p.add_argument("--restore", action=argparse.BooleanOptionalAction, default=True,
                   help="每阶段开始前 TRUNCATE + RESTORE 把表恢复到初始快照")
    p.add_argument("--backup-disk", default="backup_disk",
                   help="备份所在的 Disk 名 (RESTORE ... FROM Disk(...))")
    p.add_argument("--backup-name", default="",
                   help="备份名; 留空时用 <表名>_backup")
    p.add_argument("--measure", choices=["bench", "python", "both"], default="bench",
                   help="测量窗口: bench=只跑 clickhouse benchmark (默认, QPS 与命中率同源); "
                        "python=只跑内置 Python 客户端; both=两个窗口各测一次")
    # --recall-only 查询任务 (更新窗口内用 run.py 测召回率, 替代 benchmark/Python 窗口)
    p.add_argument("--recall-only", action=argparse.BooleanOptionalAction, default=False,
                   help="更新窗口的查询任务改成 run.py --recall-only: 先起查询, 再起"
                        "写负载, 窗口内反复测固定条数查询的召回率 (--measure 只影响"
                        "基线/merge 窗口)")
    p.add_argument("--recall-queries", type=int, default=200,
                   help="每轮 recall-only 的查询条数 (按 h5 test 行序取前 N 条, 0=全部); "
                        "轮数与窗口由 --recall-min-window 决定")
    p.add_argument("--recall-min-window", type=float, default=20.0,
                   help="recall 查询任务的最短窗口秒数: 不够就再跑一轮, 保证写负载的"
                        "全部轮次都落在同一查询窗口内")
    p.add_argument("--recall-max-rounds", type=int, default=20,
                   help="recall 查询任务的轮数上限 (防止窗口无限拉长)")
    p.add_argument("--recall-engine-name", default="myscale-hnsw-laion-768-1m-ip",
                   help="run.py 的实验名 (--engines): 取其配置里的数据集/索引参数, "
                        "并覆盖成本阶段的缓存档位")
    p.add_argument("--recall-sql-type", default="cast",
                   choices=["normal", "cast", "cast_array"],
                   help="recall 查询的向量字面量写法")
    p.add_argument("--recall-parallel", type=int, default=1,
                   help="run.py 的查询并发 (recall-only 一般用 1, 保证召回率可复现)")
    p.add_argument("--recall-startup", type=float, default=5.0,
                   help="预估用: run.py 启动(加载依赖/数据集)大约耗时秒数")
    p.add_argument("--run-timeout", type=float, default=1800.0,
                   help="单轮 run.py 的超时秒数, 超时强杀并记录失败")
    p.add_argument("--bench-bin", default=os.environ.get(
        "CLICKHOUSE", "/home/clickhouse/build/programs/clickhouse"),
        help="clickhouse 可执行文件 (benchmark 子命令)")
    p.add_argument("--bench-duration", type=float, default=60.0,
                   help="每阶段 benchmark 测量时长 (秒)")
    p.add_argument("--pressure-sample-interval", type=float, default=1.0,
                   help="更新窗口内采样 active parts / merges / mutations 的间隔秒数 "
                        "(0=关闭采样); 结果写入 update_parts_avg/max 等列")
    p.add_argument("--baseline-bench-duration", type=float, default=10.0,
                   help="更新段开始前, 在恢复好的原始表状态上跑的基线窗口 (秒), "
                        "作为\"最初 QPS\"供全部合并完成后对照; 0=不跑")
    p.add_argument("--smoke", action="store_true",
                   help="冒烟模式: 基线/更新段/merge段/单part冷热窗各 10s "
                        "(索引合并段例外, 始终压到索引 Built), 用于快速判断固定间隔与 "
                        "merge 时长是否合适")
    p.add_argument("--merge-bench", action=argparse.BooleanOptionalAction,
                   default=True,
                   help="更新结束后执行 OPTIMIZE TABLE ... FINAL, 边 merge 边压查询, "
                        "merge 完再跑一个基准窗口 (--no-merge-bench 关闭)")
    p.add_argument("--merge-bench-duration", type=float, default=0.0,
                   help="merge 期间查询窗口的上限 (秒); 0=跟随整个 merge 不设上限 "
                        "(默认), >0 时到点强制收尾")
    p.add_argument("--post-merge-bench-duration", type=float, default=10.0,
                   help="merge 完成、合并成 1 个 part 后的基准窗口 (秒)")
    p.add_argument("--post-merge-warm-duration", type=float, default=10.0,
                   help="紧接单 part 窗口再跑一个热窗口 (秒), 用于区分冷缓存代价; "
                        "0=不跑。single_part_warm_* 与 single_part_* 对比即可")
    p.add_argument("--wait-index-ready", action=argparse.BooleanOptionalAction,
                   default=True,
                   help="单 part 窗口前等向量索引重建完成 (system.vector_indices "
                        ".status 全部 Built), 避免窗口被建索引拖低")
    p.add_argument("--index-merge-bench", action=argparse.BooleanOptionalAction,
                   default=True,
                   help="parts 合并成 1 个之后, 在向量索引重建期间持续压查询直到 "
                        "status 全部 Built, 量化索引合并对 QPS 的影响 "
                        "(--no-index-merge-bench 关闭)")
    p.add_argument("--index-merge-bench-duration", type=float, default=0.0,
                   help="索引合并期间查询窗口的上限 (秒); 0=跟随整个索引合并不设上限 "
                        "(默认, 与 merge 段一致, 实测索引重建约 150s), >0 时到点强制收尾")
    p.add_argument("--index-ready-timeout", type=float, default=600.0,
                   help="等向量索引就绪的最长秒数; 超时告警后照常开测")
    p.add_argument("--merge-timeout", type=float, default=1800.0,
                   help="等 OPTIMIZE FINAL 完成的最长秒数; 超时跳过 merge 后窗口")
    p.add_argument("--bench-sql-dir", default="",
                   help="benchmark 用 SQL 文件目录 (默认 <out 目录>/cache-hit-sql)")
    p.add_argument("--query-log", action=argparse.BooleanOptionalAction, default=True,
                   help="从 system.query_log 的 ProfileEvents 统计命中/未命中 "
                        "(按测量窗口过滤, 不解析文本日志)")
    p.add_argument("--clear-query-log", action=argparse.BooleanOptionalAction, default=True,
                   help="每阶段统计完成后清空 system.query_log (控制空间占用)")

    # 后台写负载参数 (透传给 myscale-churn.py)
    p.add_argument("--churn-steps", type=int, default=0,
                   help="churn 每个 worker 固定轮数 (0=跑到窗口结束); >0 时写入量与 "
                        "SQL 集合可复现")
    p.add_argument("--churn-split-ops", action=argparse.BooleanOptionalAction,
                   default=True,
                   help="每个批次只做一种操作 (删/插交替): 一个批次只推进一次数据"
                        "版本, 配合 --churn-interval 让查询不会一次跳过两次版本更新 "
                        "(--no-churn-split-ops 退回每轮先删后插)")
    p.add_argument("--churn-interval", type=float, default=None,
                   help="每 worker 每批次固定间隔秒数 (0=不限速)。固定轮数 + "
                        "--churn-split-ops 时它就是批次间隔, 不指定时默认 0.5s "
                        "(如 0.5/1s); 其余情况不指定时默认 6s, 按窗口/间隔自动算"
                        "轮数, 总轮数 = 轮数 × 并发。单批次实际耗时超过间隔时以"
                        "实际为准")
    p.add_argument("--churn-mode", choices=["overlap", "prewrite"], default="overlap",
                   help="overlap=写与查询并行(默认); prewrite=先跑完 --churn-steps 轮"
                        "再测查询, 各档位表状态完全一致 (--recall-only 不支持)")
    p.add_argument("--merge-settle-timeout", type=float, default=300.0,
                   help="采样 parts 前等 merge/mutation 收尾的最长秒数 (merge 始终"
                        "正常运行, 不冻结; 超时后照常采样)")
    p.add_argument("--churn-del-count", type=int, default=2000)
    p.add_argument("--churn-ins-count", type=int, default=2000)
    p.add_argument("--churn-insert-prob", type=int, default=100,
                   help="churn 每轮插入概率; 100 时 pending 不累积, 随时可安全停止")
    p.add_argument("--churn-delete-sync", type=int, choices=[0, 1, 2], default=2)
    p.add_argument("--churn-seed", type=int, default=42)
    p.add_argument("--churn-verify-delete", action="store_true",
                   help="churn 每次删除后额外做可见性校验 (会引入额外读查询)")
    p.add_argument("--churn-log-dir", default="",
                   help="churn 子进程日志目录 (默认 <out 目录>/churn-logs)")

    # 数据集 / 输出
    p.add_argument("--dataset", default="", help="覆盖自动关联的 HDF5 数据集路径")
    p.add_argument("--dataset-key", default="train")
    p.add_argument("--datasets-dir", default=DATASETS_DIR)
    p.add_argument("--no-dataset", action="store_true",
                   help="不使用数据集, 按 seed 生成随机查询向量")
    p.add_argument("--dim", type=int, default=0, help="0=按表名推断")
    p.add_argument("--seed", type=int, default=42,
                   help="查询向量采样种子; churn 用 --churn-seed")
    p.add_argument("--out", default=DEFAULT_OUT, help="结果 CSV 路径 (追加写)")

    # 数据版本失效校验 (STOP MERGES + 逐次批量更新)
    p.add_argument("--version-check", action=argparse.BooleanOptionalAction, default=True,
                   help="更新负载实验内置的数据更新对账 (默认开): 更新窗口内 STOP MERGES, "
                        "统计版本推进 QueryPlanCacheVersionInvalidations / 数据刷新 "
                        "QueryPlanCacheDataRefresh(Failures) / miss, 并与 churn 更新轮次比对 "
                        "(版本推进≈轮次; miss∈[刷新失败, 刷新失败+1])")
    p.add_argument("--stop-merges-during-update", action=argparse.BooleanOptionalAction,
                   default=None,
                   help="更新负载窗口内是否执行 SYSTEM STOP MERGES；默认跟随 --version-check "
                        "(开启 version-check 则停 MERGES，关闭则不停)。传 "
                        "--no-stop-merges-during-update 可保留后台 merge，merge 推进的版本"
                        "也会计入全局版本推进统计并参与对账")
    p.add_argument("--version-only", action=argparse.BooleanOptionalAction, default=False,
                   help="仅用于手动排查: 跳过 QPS/命中率阶段, 单独跑一次逐次更新对账 "
                        "(常规实验不需要, 对账已内嵌在更新窗口)")
    p.add_argument("--version-updates", type=int, default=5,
                   help="版本校验的批量更新次数")
    p.add_argument("--version-update-rows", type=int, default=1000,
                   help="版本校验每次更新追加写入的行数")
    p.add_argument("--version-cache-level", default="off_query_plan",
                   choices=CACHE_LEVEL_CHOICES,
                   help="版本校验使用的缓存档位 (必须开启计划缓存)")
    p.add_argument("--version-interval", type=float, default=0.0,
                   help="版本校验每次更新之间的间隔秒数")
    p.add_argument("--version-out", default=os.path.join(
        os.path.dirname(SCRIPT_DIR), "results", "csv",
        "myscale-cache-version-check.csv"),
        help="版本校验明细 CSV (追加写)")
    return p


def main():
    args = build_parser().parse_args()
    if args.smoke:
        # 冒烟: 各窗口都压到 10s, 先确认固定间隔/merge 时长是否合适
        args.bench_duration = 10.0
        args.merge_bench_duration = 10.0
        args.post_merge_bench_duration = 10.0
        args.post_merge_warm_duration = 10.0
        args.baseline_bench_duration = 10.0
        # 索引合并段不压到 10s: 它必须一直压到索引真正 Built (实测约 150s),
        # 否则测到只是重建期的前十秒, 看不出索引合并对 QPS 的完整影响
        args.index_merge_bench_duration = 0.0
        print("冒烟模式: 基线/更新段/merge段/单part冷热窗 各 10s, "
              "索引合并段跟随整个索引重建 (不设上限)", flush=True)
    if args.query_concurrency < 1:
        raise SystemExit("错误: --query-concurrency 必须 >= 1")
    if args.duration <= 0 or args.warmup < 0:
        raise SystemExit("错误: --duration 必须为正, --warmup 不能为负")
    if any(k <= 0 for k in args.query_vectors):
        raise SystemExit("错误: --query-vectors 必须为正整数")
    if any(c < 0 for c in args.churn_concurrency):
        raise SystemExit("错误: --churn-concurrency 不能为负")
    if any(c > 0 for c in args.churn_concurrency) and not os.path.exists(CHURN_SCRIPT):
        raise SystemExit("错误: 找不到后台写负载脚本 %s" % CHURN_SCRIPT)
    raw_only = [t for t in args.sql_types if t in RAW_ONLY_SQL_TYPES]
    if raw_only and "prepare" in args.sql_modes:
        raise SystemExit("错误: %s 只支持 raw 形态, 请把 --sql-modes 限定为 raw"
                         % "/".join(raw_only))
    if args.churn_steps < 0:
        raise SystemExit("错误: --churn-steps 不能为负")
    if args.recall_only:
        if KEEP_LEVEL in args.cache_levels:
            raise SystemExit("错误: --recall-only 需要明确缓存档位 (run.py 只能从"
                             "配置里读档位), 不支持 --cache-levels keep")
        if args.churn_mode == "prewrite":
            raise SystemExit("错误: --recall-only 要求先起查询再起写负载, "
                             "不支持 --churn-mode prewrite")
        if not os.path.exists(RUN_PY):
            raise SystemExit("错误: 找不到 %s (--recall-only 需要用它跑召回率)" % RUN_PY)
        if args.recall_queries < 0:
            raise SystemExit("错误: --recall-queries 不能为负 (0=全部)")
        if args.recall_min_window <= 0 or args.recall_max_rounds < 1:
            raise SystemExit("错误: --recall-min-window 必须为正, --recall-max-rounds >= 1")
        if args.recall_parallel < 1:
            raise SystemExit("错误: --recall-parallel 必须 >= 1")
        print("查询任务: run.py --recall-only (每轮 %s 条, 窗口 >= %.0fs, 最多 %d 轮)"
              % (args.recall_queries if args.recall_queries > 0 else "全部",
                 args.recall_min_window, args.recall_max_rounds), flush=True)
    if (args.bench_duration <= 0 or args.merge_bench_duration < 0
            or args.post_merge_bench_duration <= 0
            or args.post_merge_warm_duration < 0
            or args.baseline_bench_duration < 0
            or args.index_merge_bench_duration < 0
            or args.index_ready_timeout < 0 or args.merge_timeout <= 0):
        raise SystemExit("错误: bench/post-merge 窗口必须为正, "
                         "--merge-bench-duration 不能为负 (0=跟随整个 merge), "
                         "--post-merge-warm-duration 不能为负 (0=不跑热窗口), "
                         "--baseline-bench-duration 不能为负 (0=不跑基线), "
                         "--index-merge-bench-duration 不能为负 (0=跟随整个索引合并), "
                         "--index-ready-timeout 不能为负, --merge-timeout 必须为正")
    args.churn_steps_fixed = args.churn_steps
    # 限速写: 每 worker 每批次固定间隔 --churn-interval 秒, 与并发无关。
    # 窗口内总批次 = (窗口/间隔) × 并发, 所以并发越高更新越多; 间隔只是下限,
    # 单批次实际耗时超过间隔时按实际耗时走 (CSV 的 churn_round_max_s 可核对)。
    if args.churn_interval is None:
        # 固定轮数 + 删/插分批次时它表示"批次间隔", 默认 0.5s;
        # 其余情况是"把写入铺满窗口的节奏", 默认 6s。
        args.churn_interval = (0.5 if (args.churn_split_ops and args.churn_steps > 0)
                               else 6.0)
    args.churn_pace = 0.0
    if args.churn_interval < 0:
        raise SystemExit("错误: --churn-interval 不能为负")
    if (args.churn_interval > 0 and args.churn_steps > 0
            and not (args.churn_split_ops and any(c > 0 for c in args.churn_concurrency))):
        print("提示: 已指定 --churn-steps, 固定轮数模式不再限速 (忽略 --churn-interval)",
              file=sys.stderr, flush=True)
    if args.churn_split_ops and args.churn_steps > 0 and args.churn_interval > 0:
        # 删/插分批次: 一个批次只推进一次数据版本, 批次之间留固定间隔
        per_worker_s = args.churn_steps * args.churn_interval
        for c in sorted(set(args.churn_concurrency)):
            if c <= 0:
                continue
            print("批次写: 每批次间隔 %.3fs, 每 worker %d 批次 -> 约 %.1fs/worker, "
                  "总批次 %d (c=%d), 每批次 %d 行"
                  % (args.churn_interval, args.churn_steps, per_worker_s,
                     args.churn_steps * c, c,
                     args.churn_del_count), flush=True)
    if args.churn_mode == "prewrite" and args.churn_steps <= 0:
        raise SystemExit("错误: --churn-mode prewrite 需要同时指定 --churn-steps N")
    if args.version_check:
        if CACHE_LEVELS[args.version_cache_level]["plan_cache"] != 1:
            raise SystemExit("错误: --version-cache-level=%s 没有开启计划缓存, "
                             "版本校验无效, 请换一个 *_query_plan / *_query_tree 档位"
                             % args.version_cache_level)
        if args.version_updates <= 0 or args.version_update_rows <= 0:
            raise SystemExit("错误: --version-updates / --version-update-rows 必须为正")
        if args.version_interval < 0:
            raise SystemExit("错误: --version-interval 不能为负")
    if args.version_only and not args.version_check:
        raise SystemExit("错误: --version-only 需要同时指定 --version-check")
    if args.churn_interval > 0 and args.churn_steps <= 0:
        if args.measure == "both":
            window = args.duration + args.bench_duration
        elif args.measure == "bench":
            window = args.bench_duration
        else:
            window = args.duration
        args.churn_window = window
        per_worker = max(1, int(round(window / args.churn_interval)))
        print("限速写: 每轮间隔 %.3fs (每 worker), 窗口 %.1fs -> %d 轮/worker"
              % (args.churn_interval, window, per_worker), flush=True)
        for c in sorted(set(args.churn_concurrency)):
            if c <= 0:
                continue
            total = per_worker * c
            print("    c=%-2d -> 共 %d 轮 / %s 行写入"
                  % (c, total, format(total * args.churn_ins_count, ",")),
                  flush=True)

    churn = load_churn()
    info = resolve_table(churn, args.table, args.dim)
    args.dim = args.dim or info["dim"]

    if not args.churn_log_dir:
        args.churn_log_dir = os.path.join(os.path.dirname(os.path.abspath(args.out)),
                                          "churn-logs")
    os.makedirs(args.churn_log_dir, exist_ok=True)
    out_dir = os.path.dirname(os.path.abspath(args.out))
    os.makedirs(out_dir, exist_ok=True)
    if not args.bench_sql_dir:
        args.bench_sql_dir = os.path.join(out_dir, "cache-hit-sql")
    os.makedirs(args.bench_sql_dir, exist_ok=True)
    if (args.measure in ("bench", "both") and not args.version_only
            and not os.path.exists(args.bench_bin)):
        raise SystemExit("错误: 找不到 clickhouse benchmark 可执行文件 %s "
                         "(用 --bench-bin 或 CLICKHOUSE 指定)" % args.bench_bin)

    vecs = load_query_vectors(churn, args, info, max(args.query_vectors))

    conn = churn.Conn(args)
    try:
        known = list_settings(conn)
        args._known_settings = known
        # 单飞刷新维度: 服务端没注册该 setting 时无法对比, 统一记 -1 (不适用)
        sf_values = list(dict.fromkeys(args.single_flight_refresh))
        if any(v not in (0, 1) for v in sf_values):
            raise SystemExit("错误: --single-flight-refresh 只能取 0 或 1")
        if SINGLE_FLIGHT_SETTING not in known:
            if sf_values != [1]:
                print("警告: 服务端未注册 %s (当前构建不支持), 跳过单飞刷新对比, "
                      "CSV 的 single_flight_refresh 记 -1" % SINGLE_FLIGHT_SETTING,
                      file=sys.stderr, flush=True)
            sf_values = [-1]
        elif len(sf_values) > 1:
            print("单飞刷新对比: query_plan_cache_single_flight_refresh = %s "
                  "(同一档位/同一写负载下比较更新段 QPS; 判定阈值 +%.1f%%)"
                  % (" / ".join(str(v) for v in sf_values), args.single_flight_min_gain),
                  flush=True)
        dv_values = list(dict.fromkeys(args.data_version_check))
        if any(v not in (0, 1) for v in dv_values):
            raise SystemExit("错误: --query-plan-cache-data-version-check 只能取 0 或 1")
        dv_setting = next((n for n in DATA_VERSION_CHECK_ALIASES if n in known), None)
        args._data_version_check_setting = dv_setting
        if dv_setting is None:
            if dv_values != [1]:
                print("警告: 服务端未注册 %s/%s (当前构建不支持), 跳过数据版本校验对比, "
                      "CSV 的 data_version_check 记 -1"
                      % DATA_VERSION_CHECK_ALIASES, file=sys.stderr, flush=True)
            dv_values = [-1]
        elif len(dv_values) > 1:
            print("数据版本校验/快照刷新对比: %s = %s "
                  "(0=计划缓存不校验不刷新, 1=校验并刷新数据快照; 同一写负载下比较)"
                  % (dv_setting, " / ".join(str(v) for v in dv_values)), flush=True)
        resolved = {}
        for level in args.cache_levels:
            resolved[level] = resolve_cache_level(conn, level, known)
            print("档位 %-24s -> %s"
                  % (level, ", ".join("%s=%d" % kv for kv in sorted(resolved[level].items()))
                     or "keep (不下发 SET)"), flush=True)

        dialect = detect_dialect(conn)
        if dialect is None:
            print("警告: 既没有计划缓存事件也没有对应 setting "
                  "(vector_query_plan_cache / enable_query_plan_cache), "
                  "命中率会全部记为 NA; 请确认服务端是带计划缓存的构建",
                  file=sys.stderr, flush=True)
        else:
            counters = plan_cache_counters(conn)
            seen = dialect["hit"] in counters and dialect["miss"] in counters
            print("计划缓存方言: %s (清空语句 %s, 事件 %s/%s%s)"
                  % (dialect["name"], dialect["clear_sql"],
                     dialect["hit"], dialect["miss"],
                     "" if seen else "; 事件尚未触发, 按 setting 推断"), flush=True)

        if args.query_log:
            try:
                conn.query("SELECT count() FROM system.query_log LIMIT 1")
                forced = "log_queries" in known
                print("命中率来源: system.query_log 的 ProfileEvents (按测量窗口过滤)"
                      "%s" % ("; 每阶段强制 SET log_queries=1" if forced else ""),
                      flush=True)
                if not forced:
                    print("警告: 服务端未注册 log_queries 设置, 请确认服务端日志配置"
                          "已开启查询日志, 否则命中率会是 NA",
                          file=sys.stderr, flush=True)
            except Exception as exc:  # noqa: BLE001
                print("警告: system.query_log 不可用 (%s), 命中率会记为 NA; "
                      "请确认 log_queries=1 且 query_log 表未被关闭" % exc,
                      file=sys.stderr, flush=True)

        # 列结构变化时把旧结果文件改名留档, 避免追加写出错位行
        if os.path.exists(args.out) and os.path.getsize(args.out) > 0:
            with open(args.out) as fh:
                old_header = fh.readline().rstrip("\r\n")
            if old_header != ",".join(FIELDS):
                bak = "%s.%s.bak" % (args.out, time.strftime("%Y%m%d-%H%M%S"))
                os.replace(args.out, bak)
                print("注意: 结果文件列结构已变化, 旧文件改名为 %s" % bak,
                      file=sys.stderr, flush=True)
        new_file = not os.path.exists(args.out) or os.path.getsize(args.out) == 0
        rows = []
        if args.version_only:
            print("\n--version-only: 跳过 QPS/命中率阶段, 只跑数据版本失效校验",
                  flush=True)
        else:
            with open(args.out, "a", newline="") as fh:
                writer = csv.DictWriter(fh, fieldnames=FIELDS)
                if new_file:
                    writer.writeheader()
                for level in args.cache_levels:
                    # 没开计划缓存的档位 (off / off_rewrite): 刷新策略无从生效, 只跑
                    # 一次 (CSV 记 -1), 避免把运行时间白白翻倍
                    level_sf = sf_values
                    level_dv = dv_values
                    if level != KEEP_LEVEL and CACHE_LEVELS[level]["plan_cache"] == 0:
                        if len(sf_values) > 1:
                            print("档位 %s 未开启计划缓存: --single-flight-refresh 不适用, "
                                  "该档位只跑一次 (CSV 记 -1)" % level, flush=True)
                        if len(dv_values) > 1:
                            print("档位 %s 未开启计划缓存: data_version_check 不适用, "
                                  "该档位只跑一次 (CSV 记 -1)" % level, flush=True)
                        level_sf = [-1]
                        level_dv = [-1]
                    for sql_mode in args.sql_modes:
                        for sql_type in args.sql_types:
                            for qv in args.query_vectors:
                                for conc in args.churn_concurrency:
                                    for sf in level_sf:
                                        for dv in level_dv:
                                            phase_settings = dict(resolved[level])
                                            if sf >= 0:
                                                phase_settings[SINGLE_FLIGHT_SETTING] = sf
                                            if dv >= 0 and dv_setting:
                                                phase_settings[dv_setting] = dv
                                            rows.append(run_phase(
                                                args, churn, info, vecs,
                                                {"cache_level": level,
                                                 "settings": phase_settings,
                                                 "single_flight_refresh": sf,
                                                 "data_version_check": dv,
                                                 "sql_mode": sql_mode, "sql_type": sql_type,
                                                 "query_vectors": qv,
                                                 "churn_concurrency": conc},
                                                conn, writer, dialect))
                                            fh.flush()
            print("\n结果已写入: %s" % args.out, flush=True)
            print_summary(rows)
            print_single_flight_summary(rows, args)
            print_data_version_check_summary(rows, args)
        # 版本刷新对账默认已在更新段内完成 (--version-check);
        # --version-only 仅用于手动排查 (单独跑一次逐次更新对账)
        if args.version_check and args.version_only:
            v_level = args.version_cache_level
            v_settings = resolved.get(v_level)
            if v_settings is None:
                v_settings = resolve_cache_level(conn, v_level, known)
            run_version_check(args, churn, info, conn, dialect, v_settings, vecs,
                              args.version_out, level=v_level)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
