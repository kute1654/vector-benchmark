#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""查询计划缓存正确性验证（静态索引）：关缓存的结果作基准，开缓存逐条比对。

为什么不能在 run.py 上直接跑两遍对比结果：

* ``run.py`` 的固定时长模式（``search_params.test_duration > 0``）在
  ``engine/base_client/search.py::_run_worker_duration`` 里用
  ``random.randint(0, num_queries - 1)`` 从未设种子的全局 RNG 抽查询，
  两次运行面对的向量集合不同；而且 ``search_all`` 只把精度/延迟聚合成
  ``mean_precisions`` / ``rps``，**不保留每条查询的原始 Top-K**，事后无法逐条比对。
* ``--recall-only`` 模式虽然是按顺序确定性遍历查询，但输出同样只有聚合指标。

因此本脚本复用 ``run.py`` 的整条链路（配置解析 → ClientFactory → 表名/连接参数
→ Dataset + reader），但自己按顺序取查询、自己保存并逐条比对结果：

1. 用 ``read_engine_configs()`` / ``read_dataset_config()`` 选实验，用
   ``ClientFactory.build_client()`` 得到与 run.py 完全一致的表名、连接参数与
   检索参数（``sql_type`` / ``ef_s`` / ``top``）；
2. 用 ``Dataset.get_reader(execution_params["normalize"])`` + ``read_queries``
   按 h5 ``test`` 的顺序取前 ``--queries`` 条查询——**确定性、无随机抽取**，
   两阶段用的是同一份内存列表，基准文件里还会记录向量集合的 sha1 以便校验；
3. 阶段 A（基准，``vector_query_plan_cache=0`` + ``enable_vector_rewrite=0``）：
   逐条查询，把 ``[(id, distance), ...]`` 落盘为基准 JSON；默认再跑一遍与第一遍
   对比，先证明"静态索引下无缓存结果本身可复现"；
4. 阶段 B（6 种状态）：``vector_query_plan_cache`` 取 0/1/2、``enable_vector_rewrite``
   取 0/1，共 ``2 × 3 = 6`` 种组合（0=缓存关，1=计划缓存开，2=只缓存 QueryPlan），
   每种状态重复 ``--rounds`` 轮，每轮逐条与基准比较；任一行 id 或距离不同即报错
   （距离可用 ``--float-tol`` 放宽）。基准状态本身不重复跑；
5. 阶段 C（缓存键探测）：``--tops`` / ``--ef-s-list`` 可给多组 Top-K 与 ef_s。
   每组 (top, ef_s) 都有**自己的基准**（top 决定 LIMIT，跨参数比结果没有意义），
   正确性比对只在同参数组内做。另外做一次**单变量对照实验**（一次只改一个参数）：
   先让基准参数进缓存，再只改 top、再只改 ef_s，每步跑同一批查询——未命中 0 次
   说明与基准共用同一条目，出现 1 次未命中说明该参数进缓存键、各自独立条目；
   每步结果还要与该参数自己的基准比对（跨参数复用同一条目时结果必须正确）；
6. 每轮从 ``system.query_log.ProfileEvents`` 统计计划缓存命中/未命中
   （CK 是 ``VectorQueryPlanCache*``，MS 是 ``QueryPlanCache*``，查询树两者同名），
   确认"结果一致"不是因为缓存根本没生效（``vqpc=0`` 的两个状态不做该要求）；
7. 每次测量（基准 / 某状态某轮 / 缓存键探测某组参数）都追加一行到 ``--output``
   指定的 CSV（默认 ``results/csv/plan-cache-correctness.csv``），列含
   ``qps`` / ``mean_ms`` / ``p95_ms`` / ``p99_ms`` / ``recall``（recall@top，
   用 h5 的 neighbors 作 ground truth，与 benchmark 的 mean_precisions 同口径）
   以及计划缓存、查询树缓存的命中次数与命中率、不一致条数和结论。

脚本只读：不建表、不写入、不 drop 任何数据对象，因此满足"静态索引"前提。

用法::

    # 容器内（python 环境在 /root/anaconda3）
    docker exec -it xxb-ubuntu22-ck bash
    cd /home/vector-benchmark/benchmark
    # ClickHouse：6 种状态（vqpc 0/1/2 × rewrite 0/1）× 3 轮，全量 1000 条查询
    /root/anaconda3/bin/python plan_cache_static_correctness.py \
        --engines clickhouse-hnsw-laion-768-1m-ip --queries 0 --rounds 3 --require-hits

    # 快速冒烟：20 条查询 × 每种状态 1 轮
    /root/anaconda3/bin/python plan_cache_static_correctness.py \
        --engines clickhouse-hnsw-laion-768-1m-ip --queries 20 --rounds 1

    # 复用已有基准（会校验查询向量 sha1 / 表名 / top / sql_type）
    /root/anaconda3/bin/python plan_cache_static_correctness.py \
        --engines clickhouse-hnsw-laion-768-1m-ip --reuse-baseline

    # 换表/端口，或指定 SQL 字面量写法
    ... --host 127.0.0.1 --port 9000 --sql-type cast --top 10

    # MyScale 全部 5 个数据集：6 种缓存状态 × 3 种 SQL 写法 × 多轮
    /root/anaconda3/bin/python plan_cache_static_correctness.py \
        --engine-type myscale --engines 'myscale-*' --queries 10000 \
        --sql-types cast normal cast_array --rounds 1 --require-hits

退出码：0 = 全部一致；1 = 存在不一致或执行失败；2 = 配置/连接等前置错误。
"""

from __future__ import annotations

import argparse
import csv
import fnmatch
import hashlib
import json
import math
import os
import sys
import time
from datetime import datetime
from pathlib import Path

# ---- 导入路径准备：与 run.py 一致，benchmark/ 与项目根都要可导入 ----
_BENCHMARK_DIR = Path(__file__).resolve().parent

_WORKSPACE_DIR = Path(os.environ.get("BENCHMARK_WORKSPACE_DIR", str(_BENCHMARK_DIR.parent.parent)))
_RESULTS_DIR = Path(os.environ.get("BENCHMARK_RESULTS_DIR", str(_WORKSPACE_DIR / "results" / "vector-benchmark")))
_PROJECT_DIR = _BENCHMARK_DIR.parent
for _path in (str(_PROJECT_DIR), str(_BENCHMARK_DIR)):
    if _path not in sys.path:
        sys.path.insert(0, _path)

from benchmark.cli_output import header, stage, step, warn  # noqa: E402
from benchmark.config_read import read_dataset_config, read_engine_configs  # noqa: E402
from benchmark.dataset import Dataset  # noqa: E402
from engine.base_client.utils import intersect_precision  # noqa: E402
from engine.clients.client_factory import ClientFactory, generate_table_name  # noqa: E402


# 结果 CSV 的列；每行 = 一次测量（基准/某状态某轮/缓存键探测某组参数）
CSV_FIELDS = [
    "timestamp", "engine", "experiment", "dataset", "table",
    "top", "ef_s", "sql_type",
    "phase", "cache_state", "vector_query_plan_cache", "enable_vector_rewrite",
    "round", "queries", "qps", "mean_ms", "p95_ms", "p99_ms", "recall",
    "plan_hits", "plan_misses", "plan_hit_rate",
    "tree_hits", "tree_misses", "tree_hit_rate",
    "mismatches", "status", "note",
]


def append_csv_row(path: str, row: dict) -> None:
    """把一行结果追加到 CSV；文件不存在时先写表头。"""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    exists = os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS)
        if not exists:
            writer.writeheader()
        writer.writerow({name: row.get(name, "") for name in CSV_FIELDS})


def percentile(values: list, pct: float) -> float:
    """线性插值分位数（与 numpy.percentile 默认算法一致）。"""
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    position = (len(ordered) - 1) * pct / 100.0
    low = int(math.floor(position))
    high = int(math.ceil(position))
    if low == high:
        return float(ordered[low])
    return float(ordered[low] + (ordered[high] - ordered[low]) * (position - low))


def mean_recall(results: list, queries: list, top: int) -> float:
    """按 ground truth 计算 recall@top（与 benchmark 的 mean_precisions 同口径）。

    没有标准答案的查询跳过；一个可评估查询都没有时返回 -1（CSV 里表示不适用）。
    """
    precisions = []
    for rows, query in zip(results, queries):
        expected = getattr(query, "expected_result", None)
        if not expected:
            continue
        precisions.append(intersect_precision([row[0] for row in rows], expected, top))
    if not precisions:
        return -1.0
    return sum(precisions) / len(precisions)


def timing_metrics(latencies: list, wall_seconds: float) -> dict:
    """由单条查询耗时（秒）算 QPS / 均值 / p95 / p99（毫秒）。"""
    count = len(latencies)
    qps = (count / wall_seconds) if (count and wall_seconds > 0) else 0.0
    return {
        "queries": count,
        "qps": round(qps, 2),
        "mean_ms": round((sum(latencies) / count) * 1000, 3) if count else 0.0,
        "p95_ms": round(percentile(latencies, 95) * 1000, 3),
        "p99_ms": round(percentile(latencies, 99) * 1000, 3),
    }


def _metrics_line(metrics: dict, recall: float) -> str:
    """把 QPS/延迟/召回压成一行控制台输出。"""
    recall_text = "n/a" if recall is None or recall < 0 else "%.4f" % recall
    return ("qps=%.1f mean=%.2fms p95=%.2fms p99=%.2fms recall=%s"
            % (metrics["qps"], metrics["mean_ms"], metrics["p95_ms"],
               metrics["p99_ms"], recall_text))


def csv_row(engine_name: str, engine: str, dataset_name: str, table: str, combo,
            sql_type: str, phase: str, state_label: str, state_settings: dict,
            round_index, metrics: dict, recall: float, events: dict,
            mismatches: int, status: str, note: str = "") -> dict:
    """组装一行结果 CSV（一次测量）。"""
    plan_hits = _sum_events(events, PLAN_HIT_EVENTS)
    plan_misses = _sum_events(events, PLAN_MISS_EVENTS)
    tree_hits = _sum_events(events, TREE_HIT_EVENTS)
    tree_misses = _sum_events(events, TREE_MISS_EVENTS)
    plan_total = plan_hits + plan_misses
    tree_total = tree_hits + tree_misses
    return {
        "timestamp": datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
        "engine": engine,
        "experiment": engine_name,
        "dataset": dataset_name,
        "table": table,
        "top": combo[0],
        "ef_s": "" if combo[1] is None else combo[1],
        "sql_type": sql_type,
        "phase": phase,
        "cache_state": state_label,
        "vector_query_plan_cache": int(state_settings.get(CACHE_KEY_BY_ENGINE[engine], 0)),
        "enable_vector_rewrite": int(state_settings.get("enable_vector_rewrite", 0)),
        "round": "" if round_index is None else round_index,
        "queries": metrics["queries"],
        "qps": metrics["qps"],
        "mean_ms": metrics["mean_ms"],
        "p95_ms": metrics["p95_ms"],
        "p99_ms": metrics["p99_ms"],
        "recall": round(recall, 4) if recall is not None and recall >= 0 else "",
        "plan_hits": plan_hits,
        "plan_misses": plan_misses,
        "plan_hit_rate": round(plan_hits / plan_total, 4) if plan_total else "",
        "tree_hits": tree_hits,
        "tree_misses": tree_misses,
        "tree_hit_rate": round(tree_hits / tree_total, 4) if tree_total else "",
        "mismatches": mismatches,
        "status": status,
        "note": note,
    }


# 缓存状态：vector_query_plan_cache(0/1/2) × enable_vector_rewrite(0/1) = 6 种。
# 三个取值的语义（见 engine/clients/*/search.py::apply_query_plan_cache_settings）：
#   0 = 计划缓存关；1 = 计划缓存开（计划 + 查询树都缓存）；
#   2 = 计划缓存开且仅缓存 QueryPlan（vector_only_cache_query_plan / only_cache_query_tree=1）。
# 结果缓存（use_query_cache）恒为 0：要测的是计划缓存，结果缓存命中会直接返回旧结果、
# 绕过执行路径，掩盖计划复用本身的问题。
CACHE_KEY_BY_ENGINE = {
    "clickhouse": "vector_query_plan_cache",
    "myscale": "enable_query_plan_cache",
}
# "只缓存向量查询"的开关名：两个引擎不同，统一置 0（关闭）
ONLY_VECTOR_KEY_BY_ENGINE = {
    "clickhouse": "vector_query_plan_cache_only_vector",
    "myscale": "query_plan_cache_only_vector",
}


def build_states(engine: str) -> list:
    """返回 ``[(标签, settings_dict), ...]``，第一项为基准状态（缓存关 + rewrite 关）。

    顺序固定为 ``vqpc{0,1,2} × rewrite{0,1}``，便于对照输出：
    基准 ``vqpc0_rewrite0`` → ``vqpc0_rewrite1`` → ``vqpc1_rewrite0`` → ...
    """
    cache_key = CACHE_KEY_BY_ENGINE[engine]
    only_vector_key = ONLY_VECTOR_KEY_BY_ENGINE[engine]
    states = []
    for cache_value in (0, 1, 2):
        for rewrite in (0, 1):
            states.append(("vqpc%d_rewrite%d" % (cache_value, rewrite), {
                cache_key: cache_value,
                "enable_vector_rewrite": rewrite,
                only_vector_key: 0,
                "use_query_cache": 0,
            }))
    return states


def cache_enabled(engine: str, settings: dict) -> bool:
    """该状态是否真的开着计划缓存（vqpc>=1）。"""
    return int(settings.get(CACHE_KEY_BY_ENGINE[engine], 0)) >= 1

# 计划缓存相关 ProfileEvents：两个引擎的顶层计划缓存事件名不同
#   ClickHouse: VectorQueryPlanCacheHits/Misses（见 system.events）
#   MyScale   : QueryPlanCacheHits/Misses
# 查询树缓存两者同名。缺失的事件在 ProfileEvents Map 里读出 0，因此统一求和即可。
PLAN_HIT_EVENTS = ("VectorQueryPlanCacheHits", "QueryPlanCacheHits")
PLAN_MISS_EVENTS = ("VectorQueryPlanCacheMisses", "QueryPlanCacheMisses")
TREE_HIT_EVENTS = ("VectorQueryTreeCacheHits",)
TREE_MISS_EVENTS = ("VectorQueryTreeCacheMisses",)
PLAN_EVENTS = PLAN_HIT_EVENTS + PLAN_MISS_EVENTS + TREE_HIT_EVENTS + TREE_MISS_EVENTS

# run.py 里的默认端口约定，保持一致
DEFAULT_PORTS = {"polardb": 5433, "pgvector": 5432, "myscale": 9100}


# ---------------------------------------------------------------------------
# 连接与会话
# ---------------------------------------------------------------------------

def resolve_connection(engine_config: dict, args) -> dict:
    """按 run.py 的优先级合并连接参数：命令行 > 配置文件 > 内置默认。"""
    engine = str(engine_config.get("engine", "") or "").lower()
    conn = dict(engine_config.get("connection_params", {}) or {})
    if args.host is not None:
        conn["host"] = args.host
    elif not conn.get("host"):
        conn["host"] = "127.0.0.1"
    if args.port is not None:
        conn["port"] = args.port
    elif not conn.get("port"):
        conn["port"] = DEFAULT_PORTS.get(engine, 9000)
    return conn


def close_thread_client(searcher_cls) -> None:
    """关闭 searcher 挂在 thread_local 上的连接（tcp 用 disconnect，http 用 close）。"""
    try:
        client = searcher_cls.get_client()
    except Exception:  # noqa: BLE001 - 连接可能从未建立
        return
    if client is None:
        return
    for method in ("disconnect", "close"):
        func = getattr(client, method, None)
        if callable(func):
            try:
                func()
            except Exception:  # noqa: BLE001 - 关闭失败不影响结果
                pass
            return


def open_admin(conn: dict):
    """建立一条独立的管理连接（只用于 FLUSH LOGS / 读 query_log），失败返回 None。"""
    protocol = str(conn.get("protocol", "tcp")).lower()
    try:
        if protocol == "tcp":
            from clickhouse_driver import Client as DriverClient
            return DriverClient(
                host=conn.get("host", "127.0.0.1"),
                port=int(conn.get("port", 9000)),
                user=conn.get("user", "default"),
                password=conn.get("password", ""),
                database="default",
            )
        import clickhouse_connect
        return clickhouse_connect.get_client(
            host=conn.get("host", "127.0.0.1"),
            port=int(conn.get("port", 8123)),
            username=conn.get("user", "default"),
            password=conn.get("password", ""),
            database="default",
        )
    except Exception as exc:  # noqa: BLE001 - 没有管理连接只是少了命中率统计
        warn(f"无法建立管理连接, 本轮不统计缓存命中: {exc}")
        return None


def admin_query(admin, sql: str):
    """统一 tcp/http 两种管理连接的查询调用。"""
    if hasattr(admin, "query") and not hasattr(admin, "execute"):
        return admin.query(sql).result_rows
    return admin.execute(sql)


def resolve_table_name(admin, engine: str, generated: str, dataset_config: dict) -> str:
    """优先用 ClientFactory 生成的表名；不存在时回退到旧版无索引后缀的表名。

    统一索引入表名后，新表名形如 ``Benchmark_768_1m_hnswflat_ef_c200_m32``，
    但历史数据集表仍叫 ``Benchmark_768_1m``。静态正确性验证只读，不能因为
    表名迁移而要求先重建数据；因此探测 system.tables，优先精确匹配，其次
    回退到不带索引后缀的基础表名。
    """
    if admin is None:
        return generated
    try:
        rows = admin_query(
            admin,
            "SELECT name FROM system.tables WHERE database = 'default'")
        existing = {str(row[0]) for row in rows}
    except Exception as exc:  # noqa: BLE001 - 探测失败时仍按生成表名执行
        warn(f"查询 system.tables 失败，沿用生成表名 {generated}: {exc}")
        return generated
    if generated in existing:
        return generated
    legacy = generate_table_name(dataset_config, None, engine)
    if legacy in existing:
        step(f"表名回退: {generated} 不存在，使用已有表 {legacy}")
        return legacy
    suffix = generated[len(legacy):] if generated.startswith(legacy) else ""
    if suffix:
        candidates = sorted(name for name in existing
                            if name.startswith(legacy) and name != legacy)
        if len(candidates) == 1:
            step(f"表名回退: 使用唯一匹配表 {candidates[0]}")
            return candidates[0]
    return generated


def detect_time_column(admin):
    """选择 query_log 的时间列：优先微秒列，避免多轮间隔小于 1 秒时窗口重叠。"""
    if admin is None:
        return None
    try:
        rows = admin_query(
            admin,
            "SELECT name FROM system.columns WHERE database='system' "
            "AND table='query_log' AND name='event_time_microseconds'")
        if rows:
            return "event_time_microseconds"
    except Exception:  # noqa: BLE001 - 老版本没有 system.columns 时退回秒级
        pass
    return "event_time"


def window_events(admin, table: str, start_ts: float, end_ts: float, time_column=None) -> dict:
    """求本时间窗内针对该表的计划缓存事件计数。

    用 ``event_time_microseconds`` 精确到微秒：每种状态每轮只有几十毫秒，
    秒级 + 前后各 1 秒的窗口会把相邻轮次的查询算进来，导致事件数翻倍。
    """
    if admin is None:
        return {e: 0 for e in PLAN_EVENTS}
    try:
        admin_query(admin, "SYSTEM FLUSH LOGS")
    except Exception:  # noqa: BLE001 - 无权限时读到的可能是旧日志
        pass
    exprs = ",".join("sum(ProfileEvents['%s'])" % e for e in PLAN_EVENTS)
    if time_column == "event_time_microseconds":
        window = ("event_time_microseconds >= toDateTime64(%.6f, 6) "
                  "AND event_time_microseconds <= toDateTime64(%.6f, 6)"
                  % (start_ts, end_ts))
    else:
        # 秒级列只能靠 ±1 秒兜底，慢速轮次（每轮数秒）不会重叠
        window = ("event_time >= toDateTime(%d) AND event_time <= toDateTime(%d)"
                  % (int(start_ts) - 1, int(end_ts) + 1))
    sql = (
        "SELECT %s FROM system.query_log "
        "WHERE %s AND type = 'QueryFinish' AND query_kind = 'Select' "
        "AND positionCaseInsensitive(query, '%s') > 0"
        % (exprs, window, table)
    )
    try:
        row = admin_query(admin, sql)[0]
    except Exception as exc:  # noqa: BLE001 - 统计失败不影响正确性判定
        warn(f"读 system.query_log 失败: {exc}")
        return {e: 0 for e in PLAN_EVENTS}
    return dict(zip(PLAN_EVENTS, [int(v or 0) for v in row]))


def _sum_events(events: dict, names) -> int:
    """把一组事件名求和（不存在的键按 0）。"""
    return sum(int(events.get(name, 0) or 0) for name in names)


def format_stats(events: dict) -> str:
    """把事件计数压成一行可读的命中率描述。"""
    plan_hits = _sum_events(events, PLAN_HIT_EVENTS)
    plan_misses = _sum_events(events, PLAN_MISS_EVENTS)
    tree_hits = _sum_events(events, TREE_HIT_EVENTS)
    tree_misses = _sum_events(events, TREE_MISS_EVENTS)
    plan_total = plan_hits + plan_misses
    text = "plan hits=%d misses=%d rate=%.2f%%" % (
        plan_hits, plan_misses, (plan_hits / plan_total if plan_total else 0.0) * 100)
    tree_total = tree_hits + tree_misses
    if tree_total:
        text += ", tree hits=%d misses=%d rate=%.2f%%" % (
            tree_hits, tree_misses, (tree_hits / tree_total) * 100)
    return text


def cache_used(events: dict) -> bool:
    """本窗口内是否真的命中过计划缓存（顶层计划或查询树任一命中即算）。"""
    return (_sum_events(events, PLAN_HIT_EVENTS) + _sum_events(events, TREE_HIT_EVENTS)) > 0


# ---------------------------------------------------------------------------
# 查询执行
# ---------------------------------------------------------------------------

def run_phase(searcher_cls, host: str, distance: str, connection_params: dict,
              search_params: dict, queries: list, top: int, schema):
    """按顺序执行一批查询，返回 ``(结果列表, 单条耗时列表, 实际墙钟秒数)``。

    调用 ``init_client`` 会新建连接、下发缓存开关并 ``SYSTEM DROP ... CACHE``，
    因此每个阶段都从空缓存开始。单条耗时用 ``perf_counter`` 包住 search_one，
    与 benchmark 的 latency 口径一致（不含建连/下发设置）。
    """
    searcher_cls.init_client(host, distance, connection_params, search_params)
    try:
        results = []
        latencies = []
        wall_start = time.perf_counter()
        for query in queries:
            # search_one 是各引擎 searcher 的统一入口；schema/query 在 CK 侧不用，
            # MyScale 侧用于判断是否走文本/混合检索路径。
            started = time.perf_counter()
            results.append(searcher_cls.search_one(
                query.vector, query.meta_conditions, top, schema, query))
            latencies.append(time.perf_counter() - started)
        return results, latencies, time.perf_counter() - wall_start
    finally:
        close_thread_client(searcher_cls)


def probe_cache_key(engine: str, searcher_cls, host: str, distance: str,
                    connection_params: dict, base_params: dict, state_settings: dict,
                    combos: list, queries: list, admin, table: str, time_column,
                    probe_queries: int) -> list:
    """单变量对照实验：分别只改 top、只改 ef_s，判断参数是否进缓存键。

    判定依据（关键）：同一批查询在**已缓存**的参数组上跑，未命中数应为 0；
    一旦某个参数参与缓存键，换参数后第一次查询会新建条目，恰好产生 1 次未命中
    （其余查询命中新条目）。因此 ``misses == 0`` = 共用同一条目，
    ``misses >= 1`` = 各参数各自独立条目。

    步骤（同一条连接，只有第一步前清缓存）：
      1. 基准参数首查（冷启动，必 miss）+ 复测（命中，证明缓存生效）；
      2. 只改 top → 看是否 miss；再重复一次（独立条目自身也应命中）；
      3. 回到基准参数（原条目是否还在）；
      4. 对照：SET 相同的 ef_s 值再看是否 miss（排除"SET 本身导致失效"）；
      5. 只改 ef_s → 看是否 miss；再重复一次。

    返回 ``[{step, kind, combo, events, results, latencies, wall, verdict, ok}, ...]``。
    """
    setting = EF_S_SETTING_BY_ENGINE.get(engine)
    base_top, base_ef_s = combos[0]
    # 只改一个维度的目标组合；没有就跳过该维度
    top_combo = next((c for c in combos if c[0] != base_top and c[1] == base_ef_s), None)
    efs_combo = next((c for c in combos if c[1] != base_ef_s and c[0] == base_top), None)

    params = dict(base_params)
    params["top"] = base_top
    if base_ef_s is not None:
        params["ef_s"] = base_ef_s
    params.update(state_settings)
    searcher_cls.init_client(host, distance, connection_params, params)

    batch = queries[:max(1, probe_queries)]
    rows = []

    def hits_misses(events):
        hits = _sum_events(events, PLAN_HIT_EVENTS) + _sum_events(events, TREE_HIT_EVENTS)
        misses = _sum_events(events, PLAN_MISS_EVENTS) + _sum_events(events, TREE_MISS_EVENTS)
        return hits, misses

    def run_step(label, kind, combo, set_value=None):
        """执行一个探测步骤并记录事件/结果/耗时。"""
        if set_value is not None and setting:
            try:
                searcher_cls.get_client().execute("SET %s = %d" % (setting, set_value))
            except Exception as exc:  # noqa: BLE001 - 切不动 ef_s 就只探测 top 维度
                warn(f"SET {setting}={set_value} 失败: {exc}")
        started = time.time()
        results = []
        latencies = []
        for query in batch:
            tick = time.perf_counter()
            produced = searcher_cls.search_one(
                query.vector, query.meta_conditions, combo[0], None, query)
            latencies.append(time.perf_counter() - tick)
            results.append([norm_row(row) for row in produced])
        finished = time.time()
        events = window_events(admin, table, started, finished, time_column)
        hits, misses = hits_misses(events)
        rows.append({
            "step": label, "kind": kind, "combo": combo, "events": events,
            "results": results, "latencies": latencies, "wall": finished - started,
            "hits": hits, "misses": misses, "verdict": "", "ok": True,
        })

    try:
        # 1. 冷启动 + 相同参数复测
        run_step("control: 基准参数首查", "cold", (base_top, base_ef_s),
                 set_value=base_ef_s)
        run_step("control: 基准参数复测", "same", (base_top, base_ef_s))

        # 2. 只改 top
        if top_combo is not None:
            run_step("top: %d -> %d" % (base_top, top_combo[0]), "top_change", top_combo)
            run_step("top: 新参数复测", "repeat", top_combo)

        # 3. 回到基准参数，确认原条目还在
        run_step("control: 回到基准参数", "back", (base_top, base_ef_s))

        # 4/5. ef_s：先做"SET 相同值"对照，再只改 ef_s
        if efs_combo is not None and setting:
            run_step("control: SET 相同 ef_s", "set_same", (base_top, base_ef_s),
                     set_value=base_ef_s)
            run_step("ef_s: %s -> %s" % (base_ef_s, efs_combo[1]), "efs_change",
                     efs_combo, set_value=efs_combo[1])
            run_step("ef_s: 新参数复测", "repeat", efs_combo)
    finally:
        close_thread_client(searcher_cls)

    # ---- 生成每一步的结论 ----
    for row in rows:
        kind, misses = row["kind"], row["misses"]
        if kind == "cold":
            row["verdict"] = "冷启动（init_client 已清空缓存，应为 1 次未命中）"
            row["ok"] = misses >= 1
        elif kind == "same":
            row["verdict"] = ("相同参数命中，缓存生效" if misses == 0
                              else "异常：相同参数仍未命中（缓存可能没生效）")
            row["ok"] = misses == 0
        elif kind == "top_change":
            row["verdict"] = ("命中同一缓存条目 → top 不进缓存键"
                              if misses == 0 else
                              "未命中，形成独立条目 → top 进缓存键")
        elif kind == "efs_change":
            row["verdict"] = ("命中同一缓存条目 → ef_s 不进缓存键"
                              if misses == 0 else
                              "未命中，形成独立条目 → ef_s 进缓存键")
        elif kind == "repeat":
            row["verdict"] = ("该参数条目的复测命中" if misses == 0
                              else "异常：同一参数连续两次仍未命中")
            row["ok"] = misses == 0
        elif kind == "back":
            row["verdict"] = ("基准条目仍在（多条目并存）" if misses == 0
                              else "基准条目已失效/被挤出")
        elif kind == "set_same":
            row["verdict"] = ("SET 相同值不失效（ef_s 结论可用）" if misses == 0
                              else "SET 本身导致失效，ef_s 结论不可用")
            row["ok"] = misses == 0
    return rows


def norm_row(row):
    """把一行结果规整成 ``[int, float]``，便于落盘与比较。"""
    try:
        value = float(row[1])
    except (TypeError, ValueError):
        value = float("nan")
    return [int(row[0]), value]


def query_digest(queries: list) -> str:
    """查询向量集合的 sha1：用于校验复用的基准文件对应同一批向量。

    用 ``float.hex()`` 做精确表示（避免格式化丢精度），拼接后取 sha1。
    """
    digest = hashlib.sha1()
    for query in queries:
        digest.update(("%d:" % len(query.vector)).encode())
        digest.update("".join(float(v).hex() for v in query.vector).encode())
        digest.update(b";")
    return digest.hexdigest()


def compare(reference: list, actual: list, float_tol: float, max_report: int):
    """逐条比较两批结果，返回 ``(差异列表, 差异条数)``。

    差异项格式 ``(query_index, 描述)``；``max_report`` 限制打印条数，
    但计数是全量的，避免"只报前几条"掩盖问题规模。
    """
    diffs = []
    total = 0

    def add(index, text):
        nonlocal total
        total += 1
        if len(diffs) < max_report:
            diffs.append((index, text))

    if len(reference) != len(actual):
        add(-1, "查询条数不同: 基准 %d vs 本次 %d" % (len(reference), len(actual)))

    for index, (ref_rows, got_rows) in enumerate(zip(reference, actual)):
        if len(ref_rows) != len(got_rows):
            add(index, "返回行数不同: 基准 %d vs 本次 %d" % (len(ref_rows), len(got_rows)))
            continue
        for pos, (ref, got) in enumerate(zip(ref_rows, got_rows)):
            ref_id, got_id = int(ref[0]), int(got[0])
            if ref_id != got_id:
                add(index, "第 %d 行 id 不同: 基准 %d vs 本次 %d" % (pos, ref_id, got_id))
                break
            ref_d, got_d = float(ref[1]), float(got[1])
            if float_tol <= 0:
                if ref_d != got_d:
                    add(index, "第 %d 行距离不同: 基准 %.9g vs 本次 %.9g" % (pos, ref_d, got_d))
                    break
            elif abs(ref_d - got_d) > float_tol:
                add(index, "第 %d 行距离超差: 基准 %.9g vs 本次 %.9g (tol=%g)"
                    % (pos, ref_d, got_d, float_tol))
                break
    return diffs, total


# ---------------------------------------------------------------------------
# 基准文件
# ---------------------------------------------------------------------------

# ef_s 在会话级下发时的 setting 名（ClickHouse 在 init_client 里 SET，
# 探测阶段切换 ef_s 时要自己 SET；MyScale 侧没有对应名字，跳过该维度）
EF_S_SETTING_BY_ENGINE = {
    "clickhouse": "hnsw_candidate_list_size_for_search",
    "myscale": None,
}


def combo_label(top: int, ef_s) -> str:
    """检索参数组合的标签，如 ``top10-efs50`` / ``top10-efsnone``。"""
    return "top%d-efs%s" % (top, "none" if ef_s is None else ef_s)


def baseline_path(args, engine_name: str, sql_type: str = None) -> str:
    """基准 JSON 的默认路径（按实验名区分，避免不同表互相覆盖）。

    同时扫描多个 SQL 类型时把 sql_type 也写进文件名，避免后一种写法覆盖前一种。
    """
    safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in engine_name)
    stem = "plan-cache-baseline-%s" % safe
    if sql_type and getattr(args, "sql_types", None):
        safe_type = "".join(c if c.isalnum() or c in "-_." else "_" for c in sql_type)
        stem += "-sql-%s" % safe_type
    return os.path.join(args.baseline_dir, stem + ".json")


def baseline_file_for(args, engine_name: str, combo, multi: bool,
                      sql_type: str = None) -> str:
    """单个 (top, ef_s) 组合的基准文件路径。

    多个组合时必须各存一份：``top`` 直接决定 LIMIT，换 top 结果本来就不同，
    只有同参数下的缓存开/关才能逐行比较。
    """
    base = args.baseline or baseline_path(args, engine_name, sql_type)
    if not multi:
        return base
    root, ext = os.path.splitext(base)
    return "%s-%s%s" % (root, combo_label(*combo), ext)


def save_baseline(path: str, meta: dict, results: list) -> None:
    """把基准结果写成 JSON（含元信息与每条查询的 Top-K）。"""
    payload = dict(meta)
    payload["created_at"] = datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
    payload["query_count"] = len(results)
    payload["results"] = results
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False)
    step(f"基准已保存: {path} ({len(results)} 条查询)")


def load_baseline(path: str):
    """读取基准 JSON，返回 ``(meta, results)``。"""
    with open(path, encoding="utf-8") as handle:
        payload = json.load(handle)
    return payload, payload.get("results", [])


# ---------------------------------------------------------------------------
# 单个实验的执行
# ---------------------------------------------------------------------------

def run_target(engine_name: str, engine_config: dict, dataset_name: str,
               dataset_config: dict, args, sql_type: str = None) -> int:
    """对一个实验配置执行"基准 + N 轮缓存比对"，返回该实验的失败数。"""
    engine = str(engine_config.get("engine", "") or "").lower()
    if engine not in CACHE_KEY_BY_ENGINE:
        warn(f"不支持的引擎类型 {engine!r}，跳过 {engine_name}")
        return 0

    header(f"EXPERIMENT: {engine_name}" + (" | sql_type=%s" % sql_type if sql_type else ""))
    conn = resolve_connection(engine_config, args)

    # ---- 用 run.py 同一条链路得到表名/检索参数/数据集读取器 ----
    experiment = dict(engine_config)
    experiment.pop("_source_file", None)
    experiment["connection_params"] = dict(conn)
    upload_params = dict(experiment.get("upload_params", {}) or {})
    result_group = str(dataset_config.get("result_group", "") or "")
    if result_group:
        upload_params["_result_group"] = result_group
    experiment["upload_params"] = upload_params

    client = ClientFactory(conn["host"]).build_client(experiment, dataset_name, dataset_config)
    if not client.searchers:
        warn(f"{engine_name} 没有可用的 searcher，跳过")
        return 0

    searcher = client.searchers[0]
    searcher_cls = searcher.__class__
    connection_params = dict(searcher.connection_params)
    table = str(connection_params.get("table", ""))
    admin = open_admin(connection_params)
    time_column = detect_time_column(admin)
    if args.table:
        connection_params["table"] = args.table
        table = args.table
    else:
        resolved = resolve_table_name(admin, engine, table, dataset_config)
        if resolved != table:
            connection_params["table"] = resolved
            table = resolved

    dataset = Dataset(dataset_config)
    dataset.download()
    execution_params = client.configurator.execution_params(
        distance=dataset.config.distance, vector_size=dataset.config.vector_size)
    reader = dataset.get_reader(execution_params.get("normalize", False))

    # 查询条数：显式 --queries 优先，否则用数据集的查询池大小
    count = int(args.queries or dataset.config.queries_pool_size or 0)
    if count <= 0:
        warn("查询条数为 0（--queries 与 datasets.json queries_pool_size 都为空），跳过")
        return 0
    queries = list(reader.read_queries(times=count))
    if not queries:
        warn("数据集没有读到任何查询，跳过")
        return 0

    # ---- 检索参数组合 top × ef_s ----
    # 多个 top/ef_s 各自单独成组：top 直接决定 LIMIT，换 top 结果本来就不同，
    # 只有同参数下"缓存开 vs 缓存关"才能逐行比较；不同参数之间比的是
    # "是否命中同一条缓存"（见探测阶段）。
    base_search_params = dict(searcher.search_params or {})
    config_top = int(base_search_params.get("top") or 10)
    config_ef_s = base_search_params.get("ef_s")
    if config_ef_s is None:
        config_ef_s = (base_search_params.get("params") or {}).get("ef_s")
    tops = args.tops or [args.top if args.top is not None else config_top]
    ef_s_list = args.ef_s_list or [args.ef_s if args.ef_s is not None else config_ef_s]
    combos = []
    for top_value in tops:
        for ef_s_value in ef_s_list:
            combo = (int(top_value), None if ef_s_value is None else int(ef_s_value))
            if combo not in combos:
                combos.append(combo)

    sql_type = sql_type or args.sql_type or str(
        (upload_params.get("sql_type") or ["cast_array"])[0])
    # 两个引擎的 searcher 都从 search_params["sql_type"] 读取字面量写法；
    # MyScale 侧 config 里的 sql_type 在 upload_params 中，需要同样注入。
    base_search_params["sql_type"] = sql_type

    # 6 种缓存状态（vector_query_plan_cache 0/1/2 × enable_vector_rewrite 0/1），
    # 第一项 vqpc0_rewrite0 是基准状态（缓存关），其余都要与它逐条比对。
    states = build_states(engine)
    baseline_label, baseline_settings = states[0]

    def search_params_with(settings: dict, combo) -> dict:
        """在配置自带的 search_params 上替换缓存开关与 top/ef_s，其余保持不变。"""
        params = dict(base_search_params)
        params["top"] = combo[0]
        if combo[1] is not None:
            params["ef_s"] = combo[1]
        params.update(settings)
        return params

    digest = query_digest(queries)
    step(f"table={table} host={conn['host']}:{conn['port']} distance={dataset.config.distance} "
         f"sql_type={sql_type}")
    step(f"查询 {len(queries)} 条 (确定性顺序取 h5 test 前 N 条, sha1={digest[:16]}…)")
    step("缓存状态(%d 种): %s" % (len(states), ", ".join(label for label, _ in states)))
    step("检索参数组合(%d 组): %s"
         % (len(combos), ", ".join(combo_label(*c) for c in combos)))
    multi_combo = len(combos) > 1

    # 预热：MyScale 的向量索引段在 Built 后仍需加载进内存；先用基准参数跑
    # 少量查询，避免第一遍基准把"索引加载/页缓存冷启动"误判为结果差异。
    if args.warmup > 0:
        warmup_count = min(args.warmup, len(queries))
        warmup_params = search_params_with(baseline_settings, combos[0])
        started = time.perf_counter()
        try:
            searcher_cls.init_client(
                conn["host"], dataset.config.distance, connection_params, warmup_params)
            for query in queries[:warmup_count]:
                searcher_cls.search_one(
                    query.vector, query.meta_conditions, combos[0][0],
                    dataset.config.schema, query)
        finally:
            close_thread_client(searcher_cls)
        step("索引预热 %d 条查询: %.3fs" % (warmup_count, time.perf_counter() - started))

    # ---- 阶段 A：关闭计划缓存，为每组 (top, ef_s) 各产出一份基准 ----
    stage("BASELINE (plan cache OFF)")
    references = {}
    baseline_summary = {}
    for combo in combos:
        top, ef_s = combo
        baseline_metrics = None
        baseline_recall = -1.0
        path = baseline_file_for(args, engine_name, combo, multi_combo, sql_type)
        meta = {
            "engine": engine,
            "experiment": engine_name,
            "dataset": dataset_name,
            "table": table,
            "host": conn["host"],
            "port": int(conn["port"]),
            "distance": str(dataset.config.distance),
            "top": int(top),
            "ef_s": ef_s,
            "sql_type": sql_type,
            "queries_sha1": digest,
            "cache_states": [label for label, _ in states],
        }
        step("基准参数组: %s" % combo_label(top, ef_s))
        reference = None
        if args.reuse_baseline and os.path.exists(path):
            old_meta, old_results = load_baseline(path)
            # 复用的前提：同一批查询向量、同一个表、同一组检索参数，否则基准不可比
            mismatch = []
            if old_meta.get("queries_sha1") != digest:
                mismatch.append("查询向量 sha1")
            if len(old_results) != len(queries):
                mismatch.append("查询条数")
            if old_meta.get("table") != table:
                mismatch.append("表名")
            if int(old_meta.get("top") or 0) != int(top):
                mismatch.append("top")
            if old_meta.get("ef_s") != ef_s:
                mismatch.append("ef_s")
            if old_meta.get("sql_type") != sql_type:
                mismatch.append("sql_type")
            if mismatch:
                warn("已有基准与本次参数不一致（%s），重新生成基准" % "、".join(mismatch))
            else:
                reference = old_results
                step(f"复用基准: {path} ({len(reference)} 条查询)")

        if reference is None:
            for round_index in range(1, args.baseline_rounds + 1):
                started = time.time()
                raw_results, latencies, wall = run_phase(
                    searcher_cls, conn["host"], dataset.config.distance, connection_params,
                    search_params_with(baseline_settings, combo),
                    queries, top, dataset.config.schema)
                results = [[norm_row(row) for row in rows] for rows in raw_results]
                elapsed = time.time() - started
                metrics = timing_metrics(latencies, wall)
                recall = mean_recall(results, queries, top)
                baseline_metrics, baseline_recall = metrics, recall
                step("基准第 %d/%d 遍: %.2fs, %s"
                     % (round_index, args.baseline_rounds, elapsed,
                        _metrics_line(metrics, recall)))
                mismatches = 0
                if reference is None:
                    reference = results
                    save_baseline(path, meta, reference)
                else:
                    diffs, total = compare(reference, results, args.float_tol, args.max_report)
                    mismatches = total
                    if total:
                        print("[ERROR] 静态索引下无缓存的结果本身不可复现（%d 处不一致）：" % total,
                              file=sys.stderr)
                        for index, text in diffs:
                            print("        查询 %s: %s" % (index, text), file=sys.stderr)
                        print("        基准与实际表状态可能已变化（后台 merge / 写入），"
                              "正确性结论不可用。", file=sys.stderr)
                        return total
                    step("基准两遍完全一致（证明查询向量与结果都是确定的）")
                append_csv_row(args.output, csv_row(
                    engine_name, engine, dataset_name, table, combo, sql_type,
                    "baseline", baseline_label, baseline_settings, round_index,
                    metrics, recall, {}, mismatches, "FAIL" if mismatches else "PASS"))
        references[combo] = reference
        baseline_summary[combo] = (baseline_metrics, baseline_recall)

    # ---- 阶段 B：其余 5 种状态，各自重复多轮，逐条与基准比对 ----
    failures = 0
    zero_hit_states = []  # [(参数组, 状态, 命中为 0 的轮数), ...]
    # [(参数组, 状态, 失败轮数, 缓存事件合计, 结论, 平均QPS, 平均延迟ms, recall), ...]
    summary = []
    cache_key = CACHE_KEY_BY_ENGINE[engine]

    for combo in combos:
        top, ef_s = combo
        reference = references[combo]
        for label, state_settings in states:
            if label == baseline_label:
                # 基准状态已在阶段 A 跑过（且两遍互校），不重复
                base_metrics, base_recall = baseline_summary.get(combo, (None, -1.0))
                summary.append((
                    combo, label, 0, "缓存关 / 基准结果", "BASE",
                    base_metrics["qps"] if base_metrics else 0.0,
                    base_metrics["mean_ms"] if base_metrics else 0.0,
                    base_recall))
                continue
            cache_value = int(state_settings.get(cache_key, 0))
            rewrite = int(state_settings.get("enable_vector_rewrite", 0))
            state_failures = 0
            state_zero_hits = 0
            # 该状态全部轮次的事件合计（比单轮更能说明"到底有没有走缓存"）
            state_events = {name: 0 for name in PLAN_EVENTS}
            state_qps = []
            state_mean_ms = []
            state_recalls = []

            for round_index in range(1, args.rounds + 1):
                stage("%s | %s ROUND %d/%d (%s=%d, enable_vector_rewrite=%d)"
                      % (combo_label(top, ef_s), label, round_index, args.rounds,
                         cache_key, cache_value, rewrite))
                started = time.time()
                try:
                    raw_results, latencies, wall = run_phase(
                        searcher_cls, conn["host"], dataset.config.distance,
                        connection_params, search_params_with(state_settings, combo),
                        queries, top, dataset.config.schema)
                except Exception as exc:  # noqa: BLE001 - 单轮失败不中断其余状态
                    print("[ERROR] %s %s 第 %d 轮查询失败: %s"
                          % (combo_label(top, ef_s), label, round_index, exc), file=sys.stderr)
                    state_failures += 1
                    continue
                finished = time.time()
                results = [[norm_row(row) for row in rows] for rows in raw_results]

                events = window_events(admin, table, started, finished, time_column)
                for name in PLAN_EVENTS:
                    state_events[name] += int(events.get(name, 0) or 0)
                metrics = timing_metrics(latencies, wall)
                recall = mean_recall(results, queries, top)
                state_qps.append(metrics["qps"])
                state_mean_ms.append(metrics["mean_ms"])
                if recall is not None and recall >= 0:
                    state_recalls.append(recall)
                step("本轮 %.2fs, %s; %s"
                     % (finished - started, format_stats(events),
                        _metrics_line(metrics, recall)))
                # 只有真正开着缓存的状态才要求有命中；没有管理连接时统计不到，不计入
                if (admin is not None and cache_enabled(engine, state_settings)
                        and not cache_used(events)):
                    state_zero_hits += 1

                diffs, total = compare(reference, results, args.float_tol, args.max_report)
                if total:
                    state_failures += 1
                    print("[ERROR] %s %s 第 %d 轮与基准不一致: %d 处"
                          % (combo_label(top, ef_s), label, round_index, total), file=sys.stderr)
                    for index, text in diffs:
                        print("        查询 %s: %s" % (index, text), file=sys.stderr)
                else:
                    step("%s %s 第 %d 轮 %d 条查询结果与基准完全一致"
                         % (combo_label(top, ef_s), label, round_index, len(results)))
                append_csv_row(args.output, csv_row(
                    engine_name, engine, dataset_name, table, combo, sql_type,
                    "cache_state", label, state_settings, round_index,
                    metrics, recall, events, total,
                    "FAIL" if total else "PASS"))

            failures += state_failures
            if state_zero_hits:
                zero_hit_states.append((combo_label(top, ef_s), label, state_zero_hits))
            summary.append((combo, label, state_failures, format_stats(state_events),
                            "FAIL" if state_failures else "PASS",
                            (sum(state_qps) / len(state_qps)) if state_qps else 0.0,
                            (sum(state_mean_ms) / len(state_mean_ms)) if state_mean_ms else 0.0,
                            (sum(state_recalls) / len(state_recalls))
                            if state_recalls else -1.0))

    # ---- 阶段 C：缓存键探测（分别只改 top / 只改 ef_s，判断是否命中同一条缓存）----
    probe_rows = []
    probe_failures = 0
    if args.probe_cache_key and multi_combo:
        for label, state_settings in states:
            # 缓存关的状态没有"是否命中"可言，跳过
            if label == baseline_label or not cache_enabled(engine, state_settings):
                continue
            header("CACHE KEY PROBE | %s（单变量对照：一次只改一个参数）" % label)
            try:
                rows = probe_cache_key(engine, searcher_cls, conn["host"],
                                       dataset.config.distance, connection_params,
                                       base_search_params, state_settings, combos, queries,
                                       admin, table, time_column, args.probe_queries)
            except Exception as exc:  # noqa: BLE001 - 探测失败不影响正确性结论
                warn(f"缓存键探测失败（{label}）: {exc}")
                continue
            print("%-28s %-18s %-7s %-7s %s"
                  % ("步骤", "参数", "命中", "未命中", "结论"))
            print("-" * 132)
            for row in rows:
                top, ef_s = row["combo"]
                got = row["results"]
                # 跨参数命中同一条目时，结果仍必须是该参数自己的 Top-K
                reference_slice = references[(top, ef_s)][:len(got)]
                diffs, total = compare(reference_slice, got, args.float_tol, args.max_report)
                verdict = row["verdict"]
                if total:
                    verdict += "，但结果与基准不一致"
                    probe_failures += 1
                    print("[ERROR] %s %s 探测结果错误: %d 处"
                          % (label, row["step"], total), file=sys.stderr)
                    for index, text in diffs:
                        print("        查询 %s: %s" % (index, text), file=sys.stderr)
                if not row["ok"]:
                    warn(f"{label} 探测步骤异常: {row['step']} - {verdict}")
                print("%-28s %-18s %-7d %-7d %s"
                      % (row["step"], combo_label(top, ef_s), row["hits"],
                         row["misses"], verdict))
                probe_rows.append((label, row["step"], combo_label(top, ef_s),
                                   row["hits"], row["misses"], verdict))
                metrics = timing_metrics(row["latencies"], row["wall"])
                probe_recall = mean_recall(got, queries[:len(got)], top)
                append_csv_row(args.output, csv_row(
                    engine_name, engine, dataset_name, table, (top, ef_s), sql_type,
                    "probe", label, state_settings, None, metrics, probe_recall,
                    row["events"], total, "FAIL" if total else "PASS",
                    note="%s | %s" % (row["step"], verdict)))
        failures += probe_failures

    if admin is not None:
        try:
            if hasattr(admin, "disconnect"):
                admin.disconnect()
            elif hasattr(admin, "close"):
                admin.close()
        except Exception:  # noqa: BLE001 - 关闭失败不影响结论
            pass

    # ---- 汇总表：每个参数组一张，每种状态一行 ----
    for combo in combos:
        top, ef_s = combo
        header("SUMMARY sql_type=%s %s（%d 种状态 × %d 轮）"
               % (sql_type, combo_label(top, ef_s), len(states), args.rounds))
        print("%-18s %-6s %-8s %-9s %-9s %-8s %s"
              % ("cache_state", "结果", "失败轮数", "qps", "mean_ms", "recall", "缓存事件合计"))
        print("-" * 150)
        for row_combo, label, state_failures, stats, verdict, qps, mean_ms, recall in summary:
            if row_combo != combo:
                continue
            recall_text = "-" if recall is None or recall < 0 else "%.4f" % recall
            print("%-18s %-6s %-8d %-9.1f %-9.2f %-8s %s"
                  % (label, verdict, state_failures, qps, mean_ms, recall_text, stats))
        print("=" * 150)

    if probe_rows:
        header("CACHE KEY PROBE SUMMARY")
        print("%-18s %-28s %-16s %-7s %-7s %s"
              % ("cache_state", "步骤", "参数", "命中", "未命中", "结论"))
        print("-" * 155)
        for label, step_label, params_label, hits, misses, verdict in probe_rows:
            print("%-18s %-28s %-16s %-7d %-7d %s"
                  % (label, step_label, params_label, hits, misses, verdict))
        print("=" * 155)

    # ---- 结论 ----
    if failures:
        print("[ERROR] %s: 共 %d 处不一致（含缓存键探测），计划缓存/向量重写返回了不同结果"
              % (engine_name, failures), file=sys.stderr)
        return failures
    if zero_hit_states and args.require_hits:
        detail = ", ".join("%s/%s(%d 轮)" % item for item in zero_hit_states)
        print("[ERROR] %s: 以下参数组/状态计划缓存命中数为 0: %s；"
              "结果一致不能证明缓存路径正确（--require-hits 要求每轮至少命中一次）"
              % (engine_name, detail), file=sys.stderr)
        return 1
    if zero_hit_states:
        detail = ", ".join("%s/%s(%d 轮)" % item for item in zero_hit_states)
        warn(f"{engine_name}: 以下参数组/状态计划缓存未命中任何一次: {detail}；"
             f"结果一致只能说明这些状态没走缓存（如需强制校验请加 --require-hits）")
    step(f"{engine_name} [sql_type={sql_type}]: {len(combos)} 组参数 × "
         f"{len(states) - 1} 个缓存状态 × {args.rounds} 轮全部与基准一致，"
         f"静态索引下计划缓存结果正确")
    step(f"结果 CSV: {args.output}")
    return 0


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="查询计划缓存正确性验证（静态索引，复用 run.py 的配置/数据集链路）",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    parser.add_argument("--engines", default="*",
                        help="配置 name 的 glob（与 run.py --engines 同义）")
    parser.add_argument("--engine-type", default="clickhouse",
                        help="按配置 engine 字段过滤；空字符串=不过滤")
    parser.add_argument("--host", default=None, help="覆盖配置中的 host")
    parser.add_argument("--port", type=int, default=None, help="覆盖配置中的 port")
    parser.add_argument("--table", default=None,
                        help="覆盖由配置推导出的表名（默认与 run.py 生成的一致）")
    parser.add_argument("--queries", type=int, default=100,
                        help="使用的查询条数；0=用 datasets.json 的 queries_pool_size")
    parser.add_argument("--top", type=int, default=None,
                        help="Top-K 单值（默认取配置 search_params.top；多值用 --tops）")
    parser.add_argument("--tops", nargs="+", type=int, default=None,
                        help="Top-K 列表，多值用于验证 LIMIT 是否进缓存键，如 --tops 10 20")
    parser.add_argument("--ef-s", type=int, default=None,
                        help="hnsw_candidate_list_size_for_search 单值（多值用 --ef-s-list）")
    parser.add_argument("--ef-s-list", dest="ef_s_list", nargs="+", type=int, default=None,
                        help="ef_s 列表，多值用于验证 ef_s 是否进缓存键，如 --ef-s-list 50 100")
    parser.add_argument("--probe-queries", type=int, default=1,
                        help="缓存键探测每个步骤的查询条数（1 最清晰：0 次未命中=共用条目，"
                             "1 次未命中=新建独立条目）")
    parser.add_argument("--no-probe", dest="probe_cache_key", action="store_false",
                        help="关闭 top/ef_s 的缓存键探测（多组参数时默认开启）")
    parser.add_argument("--sql-type", default=None,
                        help="单个 SQL 向量字面量写法；默认取 upload_params.sql_type[0]")
    parser.add_argument("--sql-types", nargs="+", default=None,
                        help="多个 SQL 向量字面量写法，如 --sql-types cast normal cast_array；"
                             "每种写法各自跑一遍全部缓存状态并与各自基准比对")
    parser.add_argument("--rounds", type=int, default=5,
                        help="每种缓存状态重复比对的轮数（共 6 种状态：vqpc 0/1/2 × rewrite 0/1）")
    parser.add_argument("--warmup", type=int, default=1,
                        help="基准阶段前用基准参数预热的查询条数（加载向量索引/页缓存，0=关闭）")
    parser.add_argument("--baseline-rounds", type=int, default=2,
                        help="关缓存基准跑几遍（>=2 时先验证无缓存结果可复现）")
    parser.add_argument("--float-tol", type=float, default=0.0,
                        help="距离比较容差；0=要求完全相等")
    parser.add_argument("--baseline", default=None, help="基准 JSON 路径（默认 results/json/ 下按实验名）")
    parser.add_argument("--baseline-dir", default=str(_RESULTS_DIR / "json"))
    parser.add_argument("--output",
                        default=str(_RESULTS_DIR / "csv"
                                    / "plan-cache-correctness.csv"),
                        help="结果 CSV（追加写；每行一次测量，含 QPS/延迟/召回/命中率）")
    parser.add_argument("--reuse-baseline", action="store_true",
                        help="复用已存在的基准文件（会校验查询向量 sha1）")
    parser.add_argument("--require-hits", action="store_true",
                        help="要求每轮至少命中一次计划缓存，否则判失败")
    parser.add_argument("--max-report", type=int, default=20, help="每轮最多打印多少条差异")
    return parser.parse_args(argv)


def select_targets(args) -> list:
    """按 --engines / --engine-type 过滤实验配置，返回 ``(name, config, dataset_name, dataset_config)``。"""
    try:
        all_engines = read_engine_configs()
        all_datasets = read_dataset_config()
    except FileNotFoundError as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        raise SystemExit(2)

    engine_filter = (args.engine_type or "").strip().lower()
    targets = []
    for name, config in all_engines.items():
        if not fnmatch.fnmatch(name, args.engines):
            continue
        if engine_filter and str(config.get("engine", "") or "").lower() != engine_filter:
            continue
        dataset_name = str(config.get("dataset", "") or "").strip()
        if not dataset_name:
            warn(f"{name} 未配置 dataset 字段，跳过")
            continue
        if dataset_name not in all_datasets:
            warn(f"{name} 引用的数据集 {dataset_name} 不在 datasets.json 中，跳过")
            continue
        targets.append((name, config, dataset_name, all_datasets[dataset_name]))
    return targets


def resolve_sql_types(args, engine_config: dict) -> list:
    """确定本次要扫描的 SQL 向量字面量写法列表。"""
    if args.sql_types:
        return list(args.sql_types)
    if args.sql_type:
        return [args.sql_type]
    upload_params = engine_config.get("upload_params") or {}
    values = upload_params.get("sql_type") or ["cast_array"]
    return [str(values[0])]


def main(argv=None) -> int:
    args = parse_args(argv)
    targets = select_targets(args)
    if not targets:
        print("[ERROR] 没有匹配的实验配置（检查 --engines / --engine-type / dataset 字段）",
              file=sys.stderr)
        return 2

    step("待验证实验: %s" % ", ".join(name for name, *_ in targets))
    failures = 0
    for name, config, dataset_name, dataset_config in targets:
        for sql_type in resolve_sql_types(args, config):
            try:
                failures += run_target(name, config, dataset_name, dataset_config,
                                       args, sql_type=sql_type)
            except SystemExit:
                raise
            except Exception as exc:  # noqa: BLE001 - 一个实验失败不影响其它实验
                print("[ERROR] %s [sql_type=%s] 执行失败: %s: %s"
                      % (name, sql_type, type(exc).__name__, exc), file=sys.stderr)
                failures += 1

    if failures:
        print("\n[ERROR] 查询计划缓存正确性验证失败（%d 处不一致/失败）" % failures, file=sys.stderr)
        print("结果 CSV: %s" % args.output, file=sys.stderr)
        return 1
    print("\n[OK] 查询计划缓存正确性验证通过：开/关缓存的结果完全一致")
    print("结果 CSV: %s" % args.output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
