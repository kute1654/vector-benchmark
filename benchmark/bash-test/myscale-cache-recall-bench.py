#!/usr/bin/env python3
"""在向量更新 (churn) 期间, 用 VectorDBBench 的 run.py 测 6 种缓存档位的召回率。

做什么:
  1. 对 6 个缓存档位逐个执行一次用户给定的命令:
        python run.py --engine-type 'myscale' --engines myscale-hnsw-laion-768-1m-ip --skip-upload
     档位与 myscale-cache-hit-bench.py / run-benchmark-loop.sh 的 CACHE_LEVELS 一致,
     由 upload_params 两个维度编码 (见 CACHE_LEVELS):
        off / off_rewrite / off_query_plan / off_query_tree /
        off_rewrite_query_plan / off_rewrite_query_tree
     (enable_query_plan_cache 三值 0/1/2 = 关闭 / 计划缓存 / 计划缓存且仅缓存 QueryTree)
     run.py 的缓存维度只能来自 configurations/*.json, 所以每次运行前把当前档位写成
     configurations/zz-cache-recall.json (配置名与 --engines 相同, 文件名排序在
     config.json 之后, 因此覆盖原条目), 运行结束 (含异常/Ctrl-C) 自动删除;
  2. 每个档位测量期间, 后台用 myscale-churn.py 对同一张表做"删除 + 插回同一批 id"
     的向量更新, 这样召回率是在真实写负载下测得的, 而不是静止表;
  3. 召回率取自 run.py 自己写出的结果 JSON (--recall-only 时是
     <name>-recall-only-*.json, 否则是 <name>-search-*.json 里的 mean_precisions)。
     --recall-only 时只跑**可复现的固定条数** --recall-queries (默认 100 条, 0=全部):
     按 h5 test 行序取前 N 条, 每个档位用的都是同一批查询, 召回率可直接横向
     比较, 重复运行也完全可复现;
  4. 正确性判定: 以 off 档位 (不用计划缓存) 的召回率为基准, 其余档位与它的
     绝对差 ≤ --recall-tolerance (默认 0.01) 视为"结果一致"; 若给了
     --min-recall, 还要求每个档位都 ≥ 该阈值;
  5. 每个档位还从 system.events 的累计计数器差算出计划缓存/查询树缓存的
     命中情况, 用来证明"这一档确实用上了缓存"——否则召回率一致并不能说明
     缓存返回的结果正确;
  5.1 在同一测量窗口内顺带完成"数据版本刷新"对账 (不单独跑实验):
     更新负载期间 SYSTEM STOP MERGES —— 否则 merge 也会推进数据版本, 版本推进
     次数就无法和 churn 更新轮次对上。引擎在数据版本陈旧时用旧计划刷新数据,
     成功则复用旧计划(不计 miss), 失败才回退逻辑计划重建(1 次 miss)。判定:
        版本推进次数 >= 1 且 刷新次数(成功+失败) <= 版本推进次数
        plan/tree miss ∈ [刷新失败次数, 刷新失败次数+1(+TTL 1)]
     版本推进与 churn 轮次并排输出; 该计数器按查询侧"发现版本陈旧"累加,
     并发下会大于轮次, 故只做下界校验。
  6. 每个档位开始前可选 TRUNCATE + RESTORE 恢复快照, 保证各档位从同一份
     数据出发; 等 merge/mutation 收敛并确认向量索引 Built 后才开始测量,
     否则索引重建会同时拖低召回率与 QPS。

前置条件:
  * 表已建好且有向量索引 (脚本用 --skip-upload 调 run.py, 不会重建表);
  * 存在快照 Disk('backup_disk', '<表名>_backup') (--no-restore 可跳过);
  * 数据集文件已下载 (benchmark/datasets/downloads/laion-1m-test-ip.hdf5),
    churn 要用它按 id 取回原始向量, run.py 要用它读查询与 ground truth;
  * 服务端是带查询计划缓存的构建 (否则计划档位会 SET 失败, 只留告警)。

用法:
  # 6 档位 × 1 并发 churn, 更新期间测召回率 (默认 --recall-only)
  ./myscale-cache-recall-bench.py -t 4

  # 多档写压力: 0/1/2/4/8/16 并发各跑一遍 6 个档位
  # (基准 off 按 "sql_type + 写并发" 分组, 每个并发都有自己的对照)
  ./myscale-cache-recall-bench.py -t 4 --churn-concurrency 0 1 2 4 8 16

  # 加大写压力 (4 并发) 并放宽召回率允许差
  ./myscale-cache-recall-bench.py -t 4 --churn-concurrency 4 --recall-tolerance 0.02

  # 静止表对照: 不跑 churn, 只验证 6 个档位的召回率是否一致
  ./myscale-cache-recall-bench.py -t 4 --churn-concurrency 0

  # 不恢复快照 (表上已有写负载留下的数据/part), 且不删临时配置便于排查
  ./myscale-cache-recall-bench.py -t 4 --no-restore --keep-config

输出:
  * 终端: 每档位的召回率、与 off 的差值、计划缓存命中率、版本刷新对账, PASS/FAIL 汇总;
  * CSV:  results/csv/myscale-cache-recall-under-load.csv (每档位一行);
  * 日志: results/csv/cache-recall-logs/<档位>.run.log (run.py 输出)
          results/csv/cache-recall-logs/<档位>.churn.log (写负载输出)

退出码: 0 = 全部档位拿到召回率且判定通过; 1 = 有档位失败/超差。
"""

import argparse
import csv
import importlib.util
import json
import os
import subprocess
import sys
import time

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
BENCH_DIR = os.path.dirname(SCRIPT_DIR)
PROJECT_DIR = os.path.dirname(BENCH_DIR)
WORKSPACE_DIR = os.environ.get(
    "BENCHMARK_WORKSPACE_DIR", os.path.dirname(os.path.dirname(BENCH_DIR)))
RESULTS_DIR = os.environ.get(
    "BENCHMARK_RESULTS_DIR", os.path.join(WORKSPACE_DIR, "results", "vector-benchmark"))
DATASETS_DIR = os.environ.get("BENCHMARK_DATASETS_DIR", os.path.join(WORKSPACE_DIR, "datasets"))
CHURN_SCRIPT = os.path.join(SCRIPT_DIR, "myscale-churn.py")
RUN_PY = os.path.join(BENCH_DIR, "run.py")
CONFIG_DIR = os.path.join(BENCH_DIR, "configurations")
JSON_DIR = os.path.join(RESULTS_DIR, "json")
DEFAULT_OUT = os.path.join(
    RESULTS_DIR, "csv", "myscale-cache-recall-under-load.csv")
DEFAULT_LOG_DIR = os.path.join(
    RESULTS_DIR, "csv", "cache-recall-logs")

# 临时配置文件名: 必须排在 config.json 之后 (read_engine_configs 按文件名排序,
# 同名配置后读到的覆盖先读到的), 这样 --engines 用的还是用户熟悉的实验名。
TEMP_CONFIG_NAME = "zz-cache-recall.json"

# 6 个缓存档位: name -> (enable_query_plan_cache 编码, enable_vector_rewrite)。
# 编码 0=关闭, 1=启用计划缓存, 2=启用且仅缓存 QueryTree (only_cache_query_tree=1);
# 结果缓存 use_query_cache 恒为 0, 与 myscale-cache-hit-bench.py 口径一致。
CACHE_LEVELS = {
    "off": (0, 0),
    "off_rewrite": (0, 1),
    "off_query_plan": (1, 0),
    "off_query_tree": (2, 0),
    "off_rewrite_query_plan": (1, 1),
    "off_rewrite_query_tree": (2, 1),
}
REFERENCE_LEVEL = "off"

# 计划级命中/未命中的候选事件名 (新旧两代构建), 用实际非零的那一对。
CACHE_EVENT_PAIRS = (
    ("QueryPlanCacheHits", "QueryPlanCacheMisses"),
    ("VectorQueryPlanCacheHits", "VectorQueryPlanCacheMisses"),
)
TREE_HIT_EVENT = "VectorQueryTreeCacheHits"
TREE_MISS_EVENT = "VectorQueryTreeCacheMisses"
# 数据版本陈旧时的"用旧计划刷新数据": 成功则直接复用旧计划(不计 miss),
# 失败才回退到用逻辑计划重新生成物理计划(该次查询产生 miss)。
DATA_REFRESH_EVENT = "QueryPlanCacheDataRefresh"
DATA_REFRESH_FAIL_EVENT = "QueryPlanCacheDataRefreshFailures"
# 数据版本推进次数 (每次更新一次; merge 也会推进)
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
    "timestamp", "table", "engine_name", "dataset", "cache_level",
    "plan_cache_enc", "enable_vector_rewrite", "use_query_cache",
    "sql_type", "top", "ef_s", "parallel", "recall_only", "test_duration",
    "recall_queries",
    "churn_concurrency", "churn_interval",
    "recall", "recall_ref", "recall_delta", "recall_pass",
    "plan_hits", "plan_misses", "plan_hit_rate",
    "tree_hits", "tree_misses", "tree_hit_rate",
    "data_refresh", "data_refresh_failures",
    # 与本次召回同一窗口内的"数据版本推进/刷新"对账 (不单独跑实验)
    "version_invalidations", "version_check", "version_expected_misses",
    # 数据版本推进分来源全局统计 + 刷新次数匹配
    "version_advance_total", "version_advance_insert",
    "version_advance_mutation", "version_advance_merge",
    "version_advance_ddl", "version_advance_background",
    "version_refresh_check", "stop_merges_during_update",
    "rps",
    "restore_s", "index_ready_s", "index_status",
    "parts_before", "parts_after", "rows_before", "rows_after",
    "churn_rounds", "churn_window_s",
    "run_status", "result_json", "run_log", "note",
]


def load_churn():
    """按文件路径加载 myscale-churn.py, 复用 Conn / 表映射 / 数据集解析。"""
    spec = importlib.util.spec_from_file_location("myscale_churn", CHURN_SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def resolve_table(churn, spec, dim=0):
    """把 4 / Benchmark_768_1m / 任意表名 解析成表条目。

    ``dim > 0`` 时允许 TABLE_BY_NO 之外的任意表名 (如 run.py 建出的
    ``Benchmark_768_1m_hnswflat_ef_c200_m8``), 与 myscale-churn.py 一致。
    """
    entries = churn.resolve_tables([spec], dim)
    if not entries:
        raise SystemExit("错误: 无法解析表 %r" % spec)
    return entries[0]


def count_rows(conn, table):
    try:
        return int(conn.query("SELECT count() FROM %s" % table)[0][0])
    except Exception:  # noqa: BLE001
        return -1


def active_parts(conn, table):
    try:
        return int(conn.query(
            "SELECT count() FROM system.parts WHERE table='%s' AND active" % table)[0][0])
    except Exception:  # noqa: BLE001
        return -1


def vector_index_state(conn, table, database="default"):
    """采向量索引状态: status 文本 / 是否全部 Built / 索引压缩字节数。"""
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
    """等 system.vector_indices.status 全部 Built; 查不到时视为就绪。"""
    t0 = time.time()
    last = None
    while True:
        state = vector_index_state(conn, table, database)
        last = state
        if state["built"] is None or state["built"]:
            cost = time.time() - t0
            if cost > 1.0:
                print("    %s等待向量索引就绪: %.1fs -> %s"
                      % (when, cost, state["status"] or "(无记录)"), flush=True)
            return True, cost, state
        if time.time() - t0 >= timeout:
            print("    (warn) %s等待向量索引就绪超时 (%.0fs, 当前 %s); "
                  "召回率可能偏低" % (when, timeout, state["status"]),
                  file=sys.stderr, flush=True)
            return False, time.time() - t0, last
        time.sleep(1.0)


def wait_table_settled(conn, table, timeout=300.0, when="", stable_s=2.0):
    """等后台 merge/mutation 清空, 且 active parts 连续 stable_s 秒不变。"""
    t0 = time.time()
    deadline = t0 + timeout
    last_parts, stable_since = -1, None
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
        if n == 0 and m == 0:
            if parts == last_parts:
                if stable_since is not None and now - stable_since >= stable_s:
                    if now - t0 > 1.0:
                        print("    %s等待后台收尾: %.1fs (parts=%d)"
                              % (when, now - t0, parts), flush=True)
                    return
            else:
                last_parts, stable_since = parts, now
        else:
            last_parts, stable_since = parts, None
        if now >= deadline:
            print("    (warn) %s等待 merge/mutation 收尾超时 (%.0fs, merges=%d, "
                  "mutations=%d, parts=%d), 直接继续"
                  % (when, timeout, n, m, parts), file=sys.stderr, flush=True)
            return
        time.sleep(0.5)


def table_writers(conn, table):
    """列出当前仍在这张表上干活的会话 (INSERT/DELETE/查询), 用于诊断 Code: 608。

    RESTORE 撞到 "already contains some data" 基本只有一个原因: 我们 TRUNCATE
    之后又有别的会话写进来了。常见是上一次运行被 Ctrl-C / kill -9 后遗留的
    churn 子进程还在删/插。这里把当时的写入者原样打出来, 免得靠猜。
    """
    try:
        return conn.query(
            "SELECT query_id, user, round(elapsed, 2), substring(query, 1, 80) "
            "FROM system.processes WHERE query LIKE '%%%s%%' "
            "AND query NOT LIKE '%%system.%%'" % table)
    except Exception:  # noqa: BLE001
        return []


def check_backup_exists(conn, disk, backup):
    """确认 Disk 上是否已有该快照 (True/False); 无法判断时返回 None。

    为什么需要: ``restore_table`` 是"先 TRUNCATE 再 RESTORE", 若快照根本不存在,
    数据会在 RESTORE 报错(Code: 599)前就被清空 —— 自定义表(如 run.py 生成的
    ``Benchmark_*_ef_c100_m8``)通常没有快照。这里先看 ``system.disks.path``
    下有没有同名目录; 读不到磁盘信息时返回 None, 保持原行为交给 RESTORE 报错。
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


def restore_table(conn, table, backup, disk, timeout=120.0, attempts=5):
    """TRUNCATE + RESTORE 恢复快照; 先等表真的空了再 RESTORE。

    Code: 608 ("already contains some data") 是 TRUNCATE 与并发写入之间的
    竞态: count() 看到 0, 但在 RESTORE 真正检查元数据前又冒出了 part。上一轮
    运行被强杀后遗留的 churn 进程是最常见的来源, 因此这里:
      * RESTORE 前同时要求 count()==0 且 active parts==0;
      * 撞到 608 时打一针诊断 (system.processes 里谁还在写), 重新 TRUNCATE 再试;
      * 连续 attempts 次仍失败才报错, 并直接给出排查命令。
    """
    t0 = time.time()
    # 必须先确认备份存在再 TRUNCATE: 否则"先清空、恢复时才发现没快照"会直接丢数据
    # (自定义表通常没有快照, 例如 run.py 生成的 Benchmark_*_ef_c100_m8)。
    backup_path = check_backup_exists(conn, disk, backup)
    if backup_path is False:
        raise RuntimeError(
            "备份 Disk('%s', '%s') 不存在 (磁盘目录下没有该快照), 已中止且未清空表; "
            "请改用 --no-restore, 或先对 %s 创建快照" % (disk, backup, table))
    last_error = None
    for attempt in range(1, attempts + 1):
        writers = table_writers(conn, table)
        if writers:
            print("    (warn) TRUNCATE 前仍有会话在访问 %s (前 3 条): %s"
                  % (table, writers[:3]), file=sys.stderr, flush=True)
        conn.command("TRUNCATE TABLE %s" % table)
        deadline = time.time() + timeout
        while True:
            rows = count_rows(conn, table)
            parts = active_parts(conn, table)
            if rows == 0 and parts == 0:
                break
            if rows < 0:
                raise RuntimeError("无法确认表 %s 是否已清空 (count 查询失败)" % table)
            if time.time() > deadline:
                raise RuntimeError(
                    "TRUNCATE 后表仍非空 (rows=%d, parts=%d, 等待 %.0fs): "
                    "可能有其它进程在写这张表"
                    % (rows, parts, timeout))
            time.sleep(0.2)
        try:
            conn.command("RESTORE TABLE %s FROM Disk('%s', '%s')"
                         % (table, disk, backup))
        except Exception as exc:  # noqa: BLE001
            msg = str(exc)
            if "Code: 608" in msg or "already contains some data" in msg:
                last_error = exc
                writers = table_writers(conn, table)
                print("    (warn) RESTORE 撞到非空表 (第 %d/%d 次), 重新 TRUNCATE 后重试; "
                      "当前写入者: %s"
                      % (attempt, attempts, writers[:3] or "(system.processes 未列出)"),
                      file=sys.stderr, flush=True)
                if attempt < attempts:
                    time.sleep(2.0)
                continue
            raise
        rows = count_rows(conn, table)
        if rows <= 0:
            raise RuntimeError("RESTORE 后表为空, 请检查备份 %s/%s" % (disk, backup))
        return time.time() - t0
    raise RuntimeError(
        "RESTORE 连续 %d 次撞到非空表 (Code: 608): 有其它进程在写 %s。"
        "请先清理遗留写负载 (ps -ef | grep myscale-churn, 必要时 pkill -f "
        "myscale-churn.py), 确认 SELECT count() 稳定后再重跑。最后一次错误: %s"
        % (attempts, table, last_error))


def events_snapshot(conn):
    """读全部缓存相关计数器的当前累计值, 返回 {event: value}。"""
    names = sorted({n for pair in CACHE_EVENT_PAIRS for n in pair}
                   | {TREE_HIT_EVENT, TREE_MISS_EVENT,
                      DATA_REFRESH_EVENT, DATA_REFRESH_FAIL_EVENT,
                      VERSION_INVALIDATION_EVENT}
                   | set(VERSION_ADVANCE_EVENTS))
    try:
        rows = conn.query(
            "SELECT event, value FROM system.events WHERE event IN (%s) "
            "SETTINGS system_events_show_zero_values=1"
            % ",".join("'%s'" % n for n in names))
    except Exception as exc:  # noqa: BLE001
        print("  (warn) 读取 system.events 失败, 命中率记 NA: %s" % exc,
              file=sys.stderr, flush=True)
        return {}
    return {str(r[0]): int(r[1] or 0) for r in rows}


def events_delta(before, after):
    """按档位口径算计划级/树级命中以及数据版本推进/刷新统计。"""
    out = {"plan_hits": -1, "plan_misses": -1, "plan_hit_rate": None,
           "tree_hits": -1, "tree_misses": -1, "tree_hit_rate": None,
           "data_refresh": -1, "data_refresh_failures": -1}
    if not before or not after:
        return out
    delta = {k: after.get(k, 0) - before.get(k, 0) for k in after}
    for hit, miss in CACHE_EVENT_PAIRS:
        if hit in delta and miss in delta and (delta[hit] or delta[miss]):
            out["plan_hits"], out["plan_misses"] = delta[hit], delta[miss]
            total = delta[hit] + delta[miss]
            out["plan_hit_rate"] = (delta[hit] / total) if total > 0 else None
            break
    tree_hits = delta.get(TREE_HIT_EVENT, 0)
    tree_misses = delta.get(TREE_MISS_EVENT, 0)
    if tree_hits or tree_misses:
        out["tree_hits"], out["tree_misses"] = tree_hits, tree_misses
        total = tree_hits + tree_misses
        out["tree_hit_rate"] = (tree_hits / total) if total > 0 else None
    out["data_refresh"] = delta.get(DATA_REFRESH_EVENT, -1)
    out["data_refresh_failures"] = delta.get(DATA_REFRESH_FAIL_EVENT, -1)
    out["version_invalidations"] = delta.get(VERSION_INVALIDATION_EVENT, -1)
    # 全局数据版本推进分来源增量 (旧构建没有这些事件时为 -1)
    out["version_advance_total"] = delta.get(VERSION_ADVANCE_TOTAL_EVENT, -1)
    out["version_advance_insert"] = delta.get("QueryPlanCacheDataVersionAdvanceInsert", -1)
    out["version_advance_mutation"] = delta.get("QueryPlanCacheDataVersionAdvanceMutation", -1)
    out["version_advance_merge"] = delta.get("QueryPlanCacheDataVersionAdvanceMerge", -1)
    out["version_advance_ddl"] = delta.get("QueryPlanCacheDataVersionAdvanceDDL", -1)
    out["version_advance_background"] = delta.get("QueryPlanCacheDataVersionAdvanceBackground", -1)
    return out


def churn_rounds(log_path):
    """数 churn 日志里的完成轮数 (每轮一行 "] step i/N")。"""
    try:
        with open(log_path) as fh:
            return fh.read().count("] step ")
    except OSError:
        return 0


def print_log_tail(path, lines=40):
    """返回日志最后 N 行 (用于 run.py 失败时直接看到 traceback, 不必手动 cat)。"""
    try:
        with open(path, "r", errors="replace") as fh:
            content = fh.readlines()
    except OSError as exc:
        return "(读取日志失败: %s)" % exc
    tail = content[-lines:]
    return "".join(tail).rstrip() or "(日志为空)"


def read_base_config(engine_name):
    """取 configurations/*.json 里同名配置的副本 (保持索引参数/数据集与原配置一致)。

    跳过本脚本自己的临时文件: 它每跑一个档位就被重写, 若把它当作"基础配置",
    后面的档位会继承上一个档位的缓存维度 (虽然随后都会被覆盖, 但不该依赖
    这种巧合)。
    """
    for filename in sorted(os.listdir(CONFIG_DIR)):
        if not filename.endswith(".json") or filename == TEMP_CONFIG_NAME:
            continue
        path = os.path.join(CONFIG_DIR, filename)
        try:
            with open(path) as fh:
                data = json.load(fh)
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(data, list):
            continue
        for entry in data:
            if isinstance(entry, dict) and entry.get("name") == engine_name:
                return dict(entry)
    return {}


def build_level_config(args, level, sql_type, table, base):
    """为单个 (缓存档位, SQL 形态) 生成 run.py 的完整实验配置。

    run.py 的缓存维度只能来自配置文件, 所以每次运行前写一份只含当前档位的
    配置; --skip-upload 决定了索引参数只用于结果记录, 但仍必须提供
    index_type (ClientFactory 会校验)。
    """
    enc, rewrite = CACHE_LEVELS[level]
    cfg = json.loads(json.dumps(base)) if base else {}
    cfg["name"] = args.engine_name
    cfg["engine"] = args.engine_type
    cfg["dataset"] = args.dataset_name or cfg.get("dataset") or ""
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
    # 本脚本只扫缓存维度, 其余维度固定: 结果缓存关闭, 单一 SQL 形态, 单轮
    upload["enable_query_plan_cache"] = enc
    upload["enable_vector_rewrite"] = rewrite
    upload["use_query_cache"] = 0
    upload["sql_type"] = [sql_type]
    upload["search_number"] = 1
    cfg["upload_params"] = upload
    cfg["search_params"] = {
        "parallel": args.parallel,
        "top": args.top,
        "test_duration": 0 if args.recall_only else args.test_duration,
        # 固定条数召回: recall-only 时只跑前 N 条查询(确定性), 0 = 全部
        "recall_queries": args.recall_queries if args.recall_only else 0,
        "params": {"ef_s": args.ef_s},
    }
    return cfg


def write_temp_config(cfg):
    path = os.path.join(CONFIG_DIR, TEMP_CONFIG_NAME)
    with open(path, "w") as fh:
        json.dump([cfg], fh, indent=2, ensure_ascii=False)
    return path


def remove_temp_config():
    path = os.path.join(CONFIG_DIR, TEMP_CONFIG_NAME)
    try:
        os.remove(path)
    except OSError:
        pass


def run_run_py(args, log_path):
    """执行一次 run.py; 返回 (returncode, 开始时间, 结束时间)。"""
    cmd = [args.python, RUN_PY,
           "--engine-type", args.engine_type,
           "--engines", args.engine_name,
           "--skip-upload"]
    if args.recall_only:
        cmd.append("--recall-only")
    if args.host:
        cmd += ["--host", args.host]
    if args.port:
        cmd += ["--port", str(args.port)]
    print("    运行: %s" % " ".join(cmd), flush=True)
    env = dict(os.environ)
    env["PYTHONUNBUFFERED"] = "1"
    t0 = time.time()
    with open(log_path, "w") as log:
        proc = subprocess.Popen(cmd, cwd=BENCH_DIR, stdout=log,
                                stderr=subprocess.STDOUT, env=env)
        try:
            rc = proc.wait(timeout=args.run_timeout)
        except subprocess.TimeoutExpired:
            print("  (warn) run.py 超过 %.0fs 未结束, 强制终止"
                  % args.run_timeout, file=sys.stderr, flush=True)
            proc.kill()
            proc.wait()
            rc = -1
        except BaseException:
            # Ctrl-C / 异常: 不能把 run.py 留在后台继续压库
            proc.kill()
            proc.wait()
            raise
    return rc, t0, time.time()


def list_result_files():
    try:
        return {name for name in os.listdir(JSON_DIR) if name.endswith(".json")}
    except OSError:
        return set()


def find_result_file(args, before):
    """在本次 run.py 新写出的结果 JSON 里挑与本档位对应的那份。"""
    new_files = list_result_files() - before
    prefix = args.engine_name + "-"
    candidates = []
    for name in new_files:
        if not name.startswith(prefix):
            continue
        if args.recall_only and "-recall-only-" not in name:
            continue
        if not args.recall_only and "-search-" not in name:
            continue
        candidates.append(os.path.join(JSON_DIR, name))
    if not candidates:
        # 兼容历史文件名 (维度命名变化), 退化为"前缀匹配的全部新文件"
        candidates = [os.path.join(JSON_DIR, n) for n in new_files
                      if n.startswith(prefix)]
    if not candidates:
        return ""
    return max(candidates, key=os.path.getmtime)


def parse_result(path, recall_only, sql_type):
    """从 run.py 的结果 JSON 里取出召回率与辅助指标。"""
    out = {"recall": None, "rps": -1.0, "query_count": -1,
           "cache_mode": None, "note": ""}
    with open(path) as fh:
        payload = json.load(fh)
    if recall_only:
        entries = payload if isinstance(payload, list) else [payload]
        picked = [e for e in entries
                  if isinstance(e, dict) and e.get("sql_type") == sql_type]
        entry = picked[0] if picked else (entries[0] if entries else {})
        if not isinstance(entry, dict):
            return out
        if "mean_precisions" in entry:
            out["recall"] = float(entry["mean_precisions"])
        elif "mrr" in entry:
            out["recall"] = float(entry["mrr"])
            out["note"] = "metric=mrr"
    else:
        sr = payload.get("search_results") or {}
        if "mean_precisions" in sr:
            out["recall"] = float(sr["mean_precisions"])
        elif "mrr" in sr:
            out["recall"] = float(sr["mrr"])
            out["note"] = "metric=mrr"
        out["rps"] = float(sr.get("rps", -1.0) or -1.0)
        for key in ("cache_mode", "enable_query_plan_cache"):
            if key in sr:
                out["cache_mode"] = sr[key]
                break
    if isinstance(payload, dict):
        # recall-only 的历史落盘格式也可能带 search_results
        sr = payload.get("search_results") or {}
        if out["rps"] < 0:
            out["rps"] = float(sr.get("rps", -1.0) or -1.0)
    return out


def start_churn(args, info, churn_conc, tag, log_dir, merges_stopped=False):
    """后台起 churn (删除+插回同一批 id); 返回 (proc, log_file, log_path)。

    ``merges_stopped`` 时同步 delete 会等 mutation 落地而卡死, 改异步 delete
    且不校验删除; 插入仍推进一个数据版本, 被删的行等 START MERGES 后才消失。
    """
    cmd = [
        args.python, CHURN_SCRIPT,
        "-t", info["table"],
        "--concurrency", str(churn_conc),
        "--steps", str(args.churn_steps if args.churn_steps > 0 else 1000000000),
        "--del-count", str(args.churn_del_count),
        "--ins-count", str(args.churn_ins_count),
        "--insert-prob", str(args.churn_insert_prob),
        "--delete-sync", str(0 if merges_stopped else args.churn_delete_sync),
        "--seed", str(args.churn_seed),
        "--host", args.host,
        "--port", str(args.port),
        "--protocol", args.protocol,
        "--user", args.user,
        "--password", args.password,
        "--database", args.database,
        "--id-col", args.id_col,
        "--vec-col", args.vec_col,
        # 自定义表名 (不在 TABLE_BY_NO 里) 必须带 --dim, 否则 churn 直接报错;
        # 标准表带上同值也无副作用
        "--dim", str(args.dim or info["dim"]),
    ]
    if args.churn_interval > 0:
        cmd += ["--pace", "%.6f" % args.churn_interval]
    if merges_stopped or not args.churn_verify_delete:
        cmd.append("--no-verify-delete")
    if args.no_dataset:
        cmd.append("--no-dataset")
    if args.dataset:
        cmd += ["--dataset", args.dataset]
    if args.dataset_key:
        cmd += ["--dataset-key", args.dataset_key]
    if args.datasets_dir:
        cmd += ["--datasets-dir", args.datasets_dir]
    log_path = os.path.join(log_dir, "%s.churn.log" % tag)
    log_file = open(log_path, "w")
    proc = subprocess.Popen(cmd, stdout=log_file, stderr=subprocess.STDOUT)
    return proc, log_file, log_path


def wait_churn_ready(proc, log_path, timeout=60.0):
    """等 churn 完成第一轮, 确保测量窗口里确实有写负载。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if churn_rounds(log_path) > 0:
            return True
        if proc.poll() is not None:
            return churn_rounds(log_path) > 0
        time.sleep(0.2)
    return churn_rounds(log_path) > 0


def stop_churn(proc, log_file, log_path, expected=False):
    """SIGTERM 让 churn 结束当前轮并把 pending 插回, 超时强杀。"""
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


def reconcile_version_refresh(row, level):
    """在本次召回窗口内核对"数据版本刷新"机制, 不单独跑实验。

    引擎逻辑: 数据版本陈旧后用旧计划刷新数据, 成功则直接复用旧计划(不计 miss),
    失败才回退"逻辑计划重新生成物理计划"(该次查询 1 次 miss)。因此窗口内
        plan+tree miss == 1(首次) + refresh_failures (+ TTL 额外 1 次)
    并在有 QueryPlanCacheDataVersionAdvance* 全局统计时核对:
        VersionInvalidations(条目换新累计版本增量) ≈ GlobalAdvanceTotal
        DataRefresh(leader 刷新次数) <= VersionInvalidations
    """
    if not CACHE_LEVELS[level][0]:
        row["version_check"] = "NA"
        row["version_refresh_check"] = "NA"
        return
    refresh = row.get("data_refresh", -1)
    refresh_fail = row.get("data_refresh_failures", -1)
    if refresh < 0 and refresh_fail < 0:
        row["version_check"] = "NA"
        row["version_refresh_check"] = "NA"
        return
    refresh = max(int(refresh), 0)
    refresh_fail = max(int(refresh_fail), 0)
    if refresh + refresh_fail == 0:
        row["version_check"] = "SKIP"
        row["version_refresh_check"] = "NA"
        row["note"] = ((row["note"] + "; ") if row["note"] else "") + \
            "测量窗口内无数据版本变化, 数据刷新机制未被覆盖"
        return
    enc = CACHE_LEVELS[level][0]
    miss_key = "tree_misses" if enc == 2 else "plan_misses"
    misses = row.get(miss_key, -1)
    if not isinstance(misses, int) or misses < 0:
        row["version_check"] = "NA"
        row["version_refresh_check"] = "NA"
        return
    ttl_extra = 0
    try:
        if float(row.get("churn_window_s")) > 60:
            ttl_extra = 1
    except (TypeError, ValueError):
        pass
    low, high = refresh_fail, refresh_fail + 1 + ttl_extra
    row["version_expected_misses"] = ("%d~%d" % (low, high)) if low != high else low
    ok = low <= misses <= high
    inv = row.get("version_invalidations", -1)
    rounds = int(row.get("churn_rounds") or 0)
    detail = "%s=%d, 期望 %d~%d (刷新失败 %d + 首次/TTL)" % (
        miss_key, misses, low, high, refresh_fail)
    adv_total = row.get("version_advance_total", -1)
    refresh_match = "NA"
    if isinstance(adv_total, int) and adv_total >= 0 and isinstance(inv, int) and inv >= 0:
        adv_ins = row.get("version_advance_insert", -1)
        adv_mut = row.get("version_advance_mutation", -1)
        adv_merge = row.get("version_advance_merge", -1)
        adv_ddl = row.get("version_advance_ddl", -1)
        adv_bg = row.get("version_advance_background", -1)
        stop_merges = bool(row.get("stop_merges_during_update", 0))
        tol = 2 + ttl_extra
        slack = tol
        if not stop_merges:
            slack += max(0, int(adv_merge or 0)) + max(0, int(adv_mut or 0)) + max(0, int(adv_bg or 0))
        # recall 窗口尾部可能留有若干未观测推进 (稀疏查询), 按每轮 1 次放宽
        slack += max(0, rounds)
        adv_positive = (adv_total >= 1) if (inv >= 1 or refresh > 0) else True
        inv_match_ok = (adv_positive
                        and inv <= adv_total + tol
                        and adv_total - inv <= slack)
        refresh_ledger_ok = refresh <= max(inv, 0)
        refresh_match = "PASS" if (inv_match_ok and refresh_ledger_ok) else "FAIL"
        detail += ("; 全局推进=%d[insert=%s mutation=%s merge=%s ddl=%s background=%s], "
                   "条目推进=%d, 刷新=%d, 刷新匹配=%s"
                   % (adv_total, adv_ins, adv_mut, adv_merge, adv_ddl, adv_bg,
                      inv, refresh, refresh_match))
        if refresh_match == "FAIL":
            ok = False
    row["version_refresh_check"] = refresh_match
    if isinstance(inv, int) and inv >= 0 and rounds > 0:
        inv_ok = inv >= 1
        ok = ok and inv_ok
        detail += "; 版本推进 %d 次 vs churn %d 轮 (约 2×轮次)%s" % (
            inv, rounds, "" if inv_ok else " (有更新应至少推进 1 次版本)")
    row["version_check"] = "PASS" if ok else "FAIL"
    if not ok:
        row["note"] = ((row["note"] + "; ") if row["note"] else "") + \
            "版本刷新对账失败: " + detail


def run_level(args, churn, info, conn, level, sql_type, churn_conc, log_dir):
    """跑一个 (缓存档位, SQL 形态, 写并发): 恢复/等索引 -> 起 churn -> run.py -> 停 churn -> 采状态。"""
    table = info["table"]
    enc, rewrite = CACHE_LEVELS[level]
    tag = "%s_%s_c%d" % (level, sql_type, churn_conc)
    row = {
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "table": table,
        "engine_name": args.engine_name,
        "dataset": args.dataset_name,
        "cache_level": level,
        "plan_cache_enc": enc,
        "enable_vector_rewrite": rewrite,
        "use_query_cache": 0,
        "sql_type": sql_type,
        "top": args.top,
        "ef_s": args.ef_s,
        "parallel": args.parallel,
        "recall_only": int(bool(args.recall_only)),
        "test_duration": 0 if args.recall_only else args.test_duration,
        "recall_queries": args.recall_queries if args.recall_only else 0,
        "churn_concurrency": churn_conc,
        "churn_interval": args.churn_interval,
        "recall": "NA", "recall_ref": "NA", "recall_delta": "NA",
        "recall_pass": "NA",
        "plan_hits": -1, "plan_misses": -1, "plan_hit_rate": "NA",
        "tree_hits": -1, "tree_misses": -1, "tree_hit_rate": "NA",
        "data_refresh": -1, "data_refresh_failures": -1,
        "version_invalidations": -1,
        "version_check": "NA", "version_expected_misses": "NA",
        "version_advance_total": -1, "version_advance_insert": -1,
        "version_advance_mutation": -1, "version_advance_merge": -1,
        "version_advance_ddl": -1, "version_advance_background": -1,
        "version_refresh_check": "NA",
        "stop_merges_during_update": 1 if getattr(args, "stop_merges_during_update", True) else 0,
        "rps": "NA",
        "restore_s": "NA", "index_ready_s": "NA", "index_status": "",
        "parts_before": -1, "parts_after": -1,
        "rows_before": -1, "rows_after": -1,
        "churn_rounds": 0, "churn_window_s": "NA",
        "run_status": "skip", "result_json": "", "run_log": "", "note": "",
    }
    print("\n>>> 档位 %s (sql_type=%s): plan_cache=%d rewrite=%d"
          % (level, sql_type, enc, rewrite), flush=True)

    # 1) 恢复到同一份快照, 等后台收尾与索引就绪
    if args.restore:
        backup = args.backup_name or (table + "_backup")
        try:
            cost = restore_table(conn, table, backup, args.backup_disk)
            row["restore_s"] = "%.2f" % cost
            print("    恢复快照 %s/%s: %.2fs" % (args.backup_disk, backup, cost),
                  flush=True)
        except Exception as exc:  # noqa: BLE001
            raise SystemExit("恢复快照失败 (Disk('%s', '%s')): %s"
                             % (args.backup_disk, backup, exc))
    wait_table_settled(conn, table, args.merge_settle_timeout, "档位开始前")
    if args.wait_index_ready:
        _ok, cost, state = wait_vector_index_ready(
            conn, table, args.index_ready_timeout, "测量开始前", args.database)
        row["index_ready_s"] = "%.2f" % cost
        row["index_status"] = state["status"]
    row["parts_before"] = active_parts(conn, table)
    row["rows_before"] = count_rows(conn, table)
    print("    起点: rows=%d parts=%d 索引=%s"
          % (row["rows_before"], row["parts_before"],
             row["index_status"] or "NA"), flush=True)

    # 2) 写 run.py 的临时配置, 记下当前结果 JSON 快照
    write_temp_config(build_level_config(args, level, sql_type, table,
                                         read_base_config(args.engine_name)))
    before_files = list_result_files()
    run_log = os.path.join(log_dir, "%s.run.log" % tag)
    row["run_log"] = run_log

    churn_proc = churn_log = churn_log_path = None
    t_churn = 0.0
    merges_stopped = False
    try:
        # 3) 起后台写负载, 等它真的写出第一轮再开始测召回
        if churn_conc > 0:
            # 更新负载期间是否暂停 merge 由 --stop-merges-during-update 控制；
            # 停 MERGES 时版本推进主要来自本次写批次；不停时后台 merge 也会推进
            # 并在全局统计中单列 Merge 原因，供对账时区分。
            if getattr(args, "stop_merges_during_update", True):
                try:
                    conn.command("SYSTEM STOP MERGES %s" % table)
                    merges_stopped = True
                    print("    更新负载期间已 SYSTEM STOP MERGES (版本对账需要)", flush=True)
                except Exception as exc:  # noqa: BLE001
                    print("  (warn) STOP MERGES 失败: %s" % exc, file=sys.stderr, flush=True)
            else:
                print("    更新负载期间不停止 MERGES (merge 推进也计入版本统计)", flush=True)
            churn_proc, churn_log, churn_log_path = start_churn(
                args, info, churn_conc, tag, log_dir, merges_stopped=merges_stopped)
            t_churn = time.time()
            if not wait_churn_ready(churn_proc, churn_log_path):
                if churn_proc.poll() is not None:
                    raise SystemExit("churn 启动失败, 见 %s" % churn_log_path)
                print("  (warn) churn 60s 内未完成第一轮, 写负载可能偏弱, 见 %s"
                      % churn_log_path, file=sys.stderr, flush=True)

        # 4) 正式调用 run.py (用户给定的命令)
        snapshot_before = events_snapshot(conn)
        rc, t0, t1 = run_run_py(args, run_log)
        snapshot_after = events_snapshot(conn)
        delta = events_delta(snapshot_before, snapshot_after)
        row.update(delta)
        for key in ("plan_hit_rate", "tree_hit_rate"):
            if row[key] is None:
                row[key] = "NA"
            else:
                row[key] = "%.4f" % row[key]
        row["run_status"] = "ok" if rc == 0 else "exit-%d" % rc
        if rc != 0:
            row["note"] = "run.py 退出码 %d" % rc
            print("  (warn) run.py 退出码 %d, 日志尾部 (%s):" % (rc, run_log),
                  file=sys.stderr, flush=True)
            print(print_log_tail(run_log, 40), file=sys.stderr, flush=True)
            if args.recall_only:
                print("  (提示) 若日志是 --recall-only 相关报错, 可先用 "
                      "--no-recall-only 走固定条数/时长路径复测",
                      file=sys.stderr, flush=True)

        # 5) 从新写出的结果 JSON 里取召回率
        result_json = find_result_file(args, before_files)
        row["result_json"] = result_json
        if not result_json:
            row["note"] = (row["note"] + "; 未找到本次结果 JSON").strip("; ")
            print("  (warn) results/json 下没有本次运行的新结果文件; "
                  "日志尾部:\n%s" % print_log_tail(run_log, 20),
                  file=sys.stderr, flush=True)
        else:
            try:
                parsed = parse_result(result_json, args.recall_only, sql_type)
            except Exception as exc:  # noqa: BLE001
                parsed = {"recall": None, "rps": -1.0, "note": "解析失败: %s" % exc}
                print("  (warn) 解析结果 JSON 失败: %s" % exc,
                      file=sys.stderr, flush=True)
            if parsed.get("recall") is not None:
                row["recall"] = "%.6f" % parsed["recall"]
            if parsed.get("rps", -1) >= 0:
                row["rps"] = "%.2f" % parsed["rps"]
            if parsed.get("note"):
                row["note"] = (row["note"] + "; " + parsed["note"]).strip("; ")
            cm = parsed.get("cache_mode")
            if cm is not None and int(cm) != enc:
                print("  (warn) 结果 JSON 的 cache_mode=%s 与档位编码 %d 不一致"
                      % (cm, enc), file=sys.stderr, flush=True)
    finally:
        if churn_proc is not None:
            expected = args.churn_steps > 0 and churn_proc.poll() is not None
            stop_churn(churn_proc, churn_log, churn_log_path, expected)
        if churn_log_path:
            row["churn_rounds"] = churn_rounds(churn_log_path)
            if t_churn:
                row["churn_window_s"] = "%.1f" % (time.time() - t_churn)
        row["stop_merges_during_update"] = 1 if merges_stopped else 0
        # 先恢复 merge, 否则下面的"等 merge 收敛"会一直等不到
        if merges_stopped:
            try:
                conn.command("SYSTEM START MERGES %s" % table)
                print("    已 SYSTEM START MERGES", flush=True)
            except Exception as exc:  # noqa: BLE001
                print("  (warn) START MERGES 失败: %s" % exc,
                      file=sys.stderr, flush=True)
            merges_stopped = False
        # run.py 结束后写负载已停: 等后台 merge 收敛再采结束状态
        wait_table_settled(conn, table, args.merge_settle_timeout, "档位结束")
        row["parts_after"] = active_parts(conn, table)
        row["rows_after"] = count_rows(conn, table)

    # 版本刷新对账: 与本次召回同一窗口完成, 不单独跑实验
    reconcile_version_refresh(row, level)
    print("    结束: recall=%s 计划命中率=%s 树命中率=%s | 数据更新: 全局推进=%s"
          "[insert=%s mutation=%s merge=%s ddl=%s background=%s] 条目推进=%s "
          "刷新=%s/失败%s 刷新匹配=%s | 版本校验=%s | churn %d 轮, rows %s->%s, parts %s->%s"
          % (row["recall"], row["plan_hit_rate"], row["tree_hit_rate"],
             row["version_advance_total"], row["version_advance_insert"],
             row["version_advance_mutation"], row["version_advance_merge"],
             row["version_advance_ddl"], row["version_advance_background"],
             row["version_invalidations"],
             row["data_refresh"], row["data_refresh_failures"],
             row["version_refresh_check"], row["version_check"],
             row["churn_rounds"], row["rows_before"], row["rows_after"],
             row["parts_before"], row["parts_after"]), flush=True)
    return row


def judge(rows, args):
    """用 off 档位做基准判定召回率一致性, 写回 recall_ref/delta/pass。

    基准按 (sql_type, churn 写并发) 分组: 同一写压力下, 不用计划缓存的 off
    召回率才是其余档位的正确参照。没有 off 档位时退化为组内第一个拿到
    召回率的档位。
    """
    groups = {}
    for row in rows:
        groups.setdefault((row["sql_type"], row["churn_concurrency"]), []).append(row)
    for items in groups.values():
        ref = None
        for row in items:
            if row["cache_level"] == REFERENCE_LEVEL and row["recall"] != "NA":
                ref = float(row["recall"])
                break
        if ref is None:
            for row in items:
                if row["recall"] != "NA":
                    ref = float(row["recall"])
                    if row["cache_level"] != REFERENCE_LEVEL:
                        row["note"] = ((row["note"] + "; ") if row["note"] else "") \
                            + "未跑 off 档位, 以 %s 为基准" % row["cache_level"]
                    break
        for row in items:
            if ref is None or row["recall"] == "NA":
                row["recall_ref"] = "NA" if ref is None else "%.6f" % ref
                continue
            value = float(row["recall"])
            row["recall_ref"] = "%.6f" % ref
            delta = value - ref
            row["recall_delta"] = "%+.6f" % delta
            # 加 1e-9 吸收二进制浮点误差: 0.95 - 0.96 = -0.010000000000000009,
            # 恰好落在容差边界时不应被判 FAIL
            ok = abs(delta) <= args.recall_tolerance + 1e-9
            if args.min_recall is not None and value < args.min_recall:
                ok = False
            row["recall_pass"] = "PASS" if ok else "FAIL"


def print_summary(rows, args):
    if not rows:
        return
    groups = {}
    for row in rows:
        groups.setdefault((row["sql_type"], row["churn_concurrency"]), []).append(row)
    for (sql_type, churn_conc), items in groups.items():
        print("\n===== 召回率对比: table=%s engine=%s sql_type=%s churn_c=%d "
              "top=%d ef_s=%d recall_only=%s ====="
              % (items[0]["table"], items[0]["engine_name"], sql_type,
                 churn_conc, args.top, args.ef_s, args.recall_only), flush=True)
        print("%-24s %10s %12s %14s %8s %9s %13s %6s %8s %8s" %
              ("cache_level", "recall", "Δ vs off", "plan_hit_rate",
               "版本推进", "refresh", "refresh_fail", "版本", "churn轮", "判定"),
              flush=True)
        for row in items:
            print("%-24s %10s %12s %14s %8s %9s %13s %6s %8s %8s"
                  % (row["cache_level"], row["recall"], row["recall_delta"],
                     row["plan_hit_rate"], row["version_invalidations"],
                     row["data_refresh"], row["data_refresh_failures"],
                     row["version_check"], row["churn_rounds"], row["recall_pass"]),
                  flush=True)
        print("  (recall 来自 run.py 结果 JSON 的 mean_precisions; 允许绝对差 ±%.4f; "
              "plan_hit_rate 来自 system.events 的窗口差值; refresh/refresh_fail = "
              "数据版本陈旧后用旧计划刷新数据的次数 / 刷新失败回退重建的次数)"
              % args.recall_tolerance, flush=True)
        if churn_conc > 0:
            print("  (测量期间 churn 并发 %d, 每轮删/插 %d/%d 行: 被删 id 在插回前"
                  "不可见, 会带来小幅召回率抖动)"
                  % (churn_conc, args.churn_del_count,
                     args.churn_ins_count), flush=True)


def write_csv(path, rows):
    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    new_file = not os.path.exists(path) or os.path.getsize(path) == 0
    if not new_file:
        with open(path) as fh:
            old_header = fh.readline().rstrip("\r\n")
        if old_header != ",".join(FIELDS):
            bak = "%s.%s.bak" % (path, time.strftime("%Y%m%d-%H%M%S"))
            os.replace(path, bak)
            print("注意: 结果文件列结构已变化, 旧文件改名为 %s" % bak,
                  file=sys.stderr, flush=True)
            new_file = True
    with open(path, "a", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS)
        if new_file:
            writer.writeheader()
        for row in rows:
            writer.writerow(row)


def build_parser():
    p = argparse.ArgumentParser(
        description="向量更新期间用 run.py 验证 6 种缓存档位的召回率一致性",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    p.add_argument("-t", "--table", default="4",
                   help="目标表: 序号(1-5) 或表名, 须在 myscale-churn.py 的表列表中")
    p.add_argument("--engine-name", default="myscale-hnsw-laion-768-1m-ip",
                   help="run.py --engines 的实验名 (= 配置 name 字段)")
    p.add_argument("--engine-type", default="myscale", help="run.py --engine-type")
    p.add_argument("--dataset-name", default="",
                   help="绑定到配置 dataset 字段的数据集名; 留空则沿用原配置")
    p.add_argument("--python", default=sys.executable, help="python 解释器")
    p.add_argument("--run-timeout", type=float, default=1800.0,
                   help="单次 run.py 超时 (秒)")
    p.add_argument("--continue-on-error", action=argparse.BooleanOptionalAction,
                   default=False,
                   help="run.py 失败后继续跑后面的档位 (默认在第一个失败处中止)")

    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9100)
    p.add_argument("--protocol", choices=["tcp", "http"], default="tcp")
    p.add_argument("--user", default="default")
    p.add_argument("--password", default="")
    p.add_argument("--database", default="default")
    p.add_argument("--id-col", default="id")
    p.add_argument("--vec-col", default="vector")

    p.add_argument("--cache-levels", nargs="+", default=list(CACHE_LEVELS),
                   choices=list(CACHE_LEVELS),
                   help="要对比的缓存档位 (默认全部 6 个)")
    p.add_argument("--sql-types", nargs="+", default=["cast", "cast_array"],
                   choices=["normal", "cast", "cast_array", "raw_bytes", "raw_bytes_x"],
                   help="查询向量字面量形态; 每种形态各跑一轮全部档位")
    p.add_argument("--top", type=int, default=10)
    p.add_argument("--ef-s", type=int, default=100, help="distance() 的 ef_s")
    p.add_argument("--parallel", type=int, default=1, help="run.py 的查询并发")
    p.add_argument("--test-duration", type=float, default=0.0,
                   help="非 recall-only 模式下的压测时长 (秒); 0=固定条数模式")
    p.add_argument("--recall-only", action=argparse.BooleanOptionalAction,
                   default=False,
                   help="给 run.py 加 --recall-only: 遍历带 ground truth 的查询, "
                        "只算召回率 (推荐, 各档位用同一批查询)")
    p.add_argument("--recall-queries", type=int, default=100,
                   help="recall-only 时使用的固定查询条数 (取查询文件前 N 条, 确定性, "
                        "各档位完全一致; 0=全部). 非 recall-only 模式忽略该参数")

    p.add_argument("--restore", action=argparse.BooleanOptionalAction, default=True,
                   help="每档位开始前 TRUNCATE + RESTORE 恢复快照")
    p.add_argument("--backup-disk", default="backup_disk")
    p.add_argument("--backup-name", default="", help="留空时用 <表名>_backup")
    p.add_argument("--wait-index-ready", action=argparse.BooleanOptionalAction,
                   default=True, help="测量前等向量索引 Built")
    p.add_argument("--index-ready-timeout", type=float, default=600.0)
    p.add_argument("--merge-settle-timeout", type=float, default=300.0)

    p.add_argument("--churn-concurrency", nargs="+", type=int, default=[1],
                   help="更新并发, 可给多档 (如 0 1 2 4 8 16); 0=不跑写负载 (静止表对照). "
                        "每档会各跑一遍全部缓存档位, 召回率基准按 (sql_type, 并发) 分组")
    p.add_argument("--churn-steps", type=int, default=0,
                   help="每 worker 轮数; 0=一直跑到 run.py 结束 (收到 SIGTERM)")
    p.add_argument("--churn-interval", type=float, default=0.0,
                   help="每 worker 每轮最短间隔 (秒); 0=不限速")
    p.add_argument("--churn-del-count", type=int, default=2000)
    p.add_argument("--churn-ins-count", type=int, default=2000)
    p.add_argument("--churn-insert-prob", type=int, default=100,
                   help="插回概率; 100=每轮删多少插回多少 (行数始终等于基线)")
    p.add_argument("--churn-delete-sync", type=int, choices=[0, 1, 2], default=2)
    p.add_argument("--churn-seed", type=int, default=42)
    p.add_argument("--churn-verify-delete", action=argparse.BooleanOptionalAction,
                   default=True, help="每次删除后确认 id 不可见 (防止插回变成重复行)")
    p.add_argument("--stop-merges-during-update", action=argparse.BooleanOptionalAction,
                   default=True,
                   help="更新负载期间是否 SYSTEM STOP MERGES (默认开, 版本推进只来自写批次); "
                        "传 --no-stop-merges-during-update 可保留后台 merge, "
                        "merge 推进会记入 QueryPlanCacheDataVersionAdvanceMerge 并参与核对")
    p.add_argument("--dataset", default="", help="覆盖 churn 用的 HDF5 路径")
    p.add_argument("--dataset-key", default="train")
    p.add_argument("--datasets-dir", default=DATASETS_DIR)
    p.add_argument("--no-dataset", action="store_true",
                   help="churn 用随机向量 (仅冒烟, 插回后表内容与快照不再等价)")
    p.add_argument("--dim", type=int, default=0, help="0=按表名推断")

    p.add_argument("--recall-tolerance", type=float, default=0.01,
                   help="与 off 档位召回率的允许绝对差 (超过判 FAIL)")
    p.add_argument("--min-recall", type=float, default=None,
                   help="可选的召回率下限; 低于它判 FAIL")
    p.add_argument("--out", default=DEFAULT_OUT, help="结果 CSV (追加写)")
    p.add_argument("--log-dir", default=DEFAULT_LOG_DIR,
                   help="run.py / churn 的日志目录")
    p.add_argument("--keep-config", action="store_true",
                   help="结束后保留 configurations/zz-cache-recall.json (排查用)")
    return p


def main():
    args = build_parser().parse_args()
    if not args.cache_levels:
        raise SystemExit("错误: --cache-levels 不能为空")
    if any(c < 0 for c in args.churn_concurrency):
        raise SystemExit("错误: --churn-concurrency 不能为负")
    if args.churn_steps < 0 or args.churn_interval < 0:
        raise SystemExit("错误: --churn-steps/--churn-interval 不能为负")
    if args.parallel < 1 or args.top < 1:
        raise SystemExit("错误: --parallel/--top 必须 >= 1")
    if args.recall_tolerance < 0:
        raise SystemExit("错误: --recall-tolerance 不能为负")
    if args.recall_queries < 0:
        raise SystemExit("错误: --recall-queries 不能为负 (0=全部查询)")
    if not os.path.exists(RUN_PY):
        raise SystemExit("错误: 找不到 %s" % RUN_PY)
    if any(c > 0 for c in args.churn_concurrency) and not os.path.exists(CHURN_SCRIPT):
        raise SystemExit("错误: 找不到写负载脚本 %s" % CHURN_SCRIPT)
    if args.log_dir:
        os.makedirs(args.log_dir, exist_ok=True)

    churn = load_churn()
    info = resolve_table(churn, args.table, args.dim)
    table = info["table"]
    if not args.dataset_name:
        args.dataset_name = info["dataset"]
    if args.dataset_name not in (None, info["dataset"]):
        print("提示: 配置数据集 %s 与表 %s 关联的数据集 %s 不一致, 请确认"
              % (args.dataset_name, table, info["dataset"]), flush=True)

    conn = churn.Conn(args)
    # 启动时先看看表上是否已经有人在写 (上一次运行遗留的 churn 是最常见的
    # Code: 608 来源), 有问题先提示, 别等到 RESTORE 时才炸。
    lingering = table_writers(conn, table)
    if lingering:
        print("警告: 启动时 %s 上仍有会话在跑 (前 3 条): %s\n"
              "      若是遗留的 churn, 请先 pkill -f myscale-churn.py 再重跑"
              % (table, lingering[:3]), file=sys.stderr, flush=True)
    rows = []
    written = False
    try:
        # 上一轮异常退出可能留下临时配置: 先清掉, 避免它覆盖同名实验
        remove_temp_config()
        print(">>> 召回率一致性测试: table=%s engine=%s levels=%s churn_c=%s"
              % (table, args.engine_name, ",".join(args.cache_levels),
                 ",".join(str(c) for c in args.churn_concurrency)), flush=True)
        print("    每档位: %s --skip-upload%s | 写负载: %s"
              % ("run.py --engine-type %s --engines %s"
                 % (args.engine_type, args.engine_name),
                 " --recall-only" if args.recall_only else "",
                 ("churn 并发 %s, 每轮删/插 %d/%d"
                  % ("/".join(str(c) for c in args.churn_concurrency),
                     args.churn_del_count, args.churn_ins_count))
                 if any(c > 0 for c in args.churn_concurrency)
                 else "无 (静止表)"), flush=True)
        stopped = False
        for sql_type in args.sql_types:
            for churn_conc in args.churn_concurrency:
                for level in args.cache_levels:
                    row = run_level(args, churn, info, conn, level,
                                    sql_type, churn_conc, args.log_dir)
                    rows.append(row)
                    if row["run_status"] != "ok" and not args.continue_on_error:
                        print("\n(中止) 档位 %s (c=%d) 的 run.py 失败 (%s), "
                              "不再继续后面的组合; 排查后重跑, 或用 "
                              "--continue-on-error 逐个试"
                              % (level, churn_conc, row["run_status"]),
                              file=sys.stderr, flush=True)
                        stopped = True
                        break
                if stopped:
                    break
            if stopped:
                break
        judge(rows, args)
        print_summary(rows, args)
        write_csv(args.out, rows)
        written = True
        print("\n结果 CSV: %s" % args.out, flush=True)
    finally:
        conn.close()
        if not args.keep_config:
            remove_temp_config()
        if rows and not written:
            # 中断/异常: 已跑完的档位仍然有价值, 落盘后再把异常抛出去
            judge(rows, args)
            write_csv(args.out, rows)
            print("\n(中断) 已把已完成的 %d 个档位写入 %s"
                  % (len(rows), args.out), file=sys.stderr, flush=True)

    bad = ["%s@c%d" % (r["cache_level"], r["churn_concurrency"])
           for r in rows if r["recall_pass"] != "PASS"
           or r["version_check"] == "FAIL"]
    if bad:
        print("\n判定失败 (召回或版本刷新对账): %s" % ", ".join(bad),
              file=sys.stderr, flush=True)
        return 1
    print("\n全部档位召回率一致, 计划缓存未改变查询结果", flush=True)
    skipped = [r["cache_level"] for r in rows if r["version_check"] == "SKIP"]
    if skipped:
        print("注意: 以下档位测量窗口内没有版本变化, 数据刷新未覆盖: %s "
              "(可加 --churn-steps 0 让 churn 全程写)" % ", ".join(skipped),
              flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
