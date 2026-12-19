#!/usr/bin/env python3
"""ClickHouse 向量查询在模拟更新负载下的 QPS / 缓存命中率 / 召回率。

与 myscale-cache-hit-bench.py（QPS/命中率）和 myscale-cache-recall-bench.py
（召回率）同口径，但针对 ClickHouse：

  * 缓存档位用 ClickHouse 的三值 plan cache 编码（与 engine/clients/clickhouse/
    search.py 一致）：
        off                        : vector_query_plan_cache=0, rewrite=0
        off_rewrite                : 0 + enable_vector_rewrite=1
        off_query_plan             : 1（计划缓存开, 计划+查询树都缓存）
        off_query_plan_only        : 1 + vector_only_cache_query_plan=1（只缓存计划）
        off_rewrite_query_plan     : 1 + rewrite=1
        off_rewrite_query_plan_only: 1 + only_query_plan=1 + rewrite=1
      vector_query_plan_cache_only_vector 与 use_query_cache 固定为 0；
      每个档位开始前执行 SYSTEM DROP VECTOR QUERY PLAN CACHE。
  * 每个 (档位 × 写并发) 组合的流程：
      1. 起 myscale-churn.py（可对任意表，需 --dim/--dataset）做删除+插回；
      2. clickhouse benchmark 跑 --update-duration 秒 → QPS；
      3. 从 system.query_log 的 ProfileEvents 求和命中/未命中：
           QueryPlanCacheHits/Misses       计划级
           VectorQueryTreeCacheHits/Misses 查询树级
         命中率 = hits/(hits+misses)；
         全缓存 = (计划命中 - ReplaceFailures + 树命中) / (计划命中+计划未命中)
      4. 更新负载仍在跑时执行 run.py --skip-upload --recall-only → 召回率
         （取结果 JSON 的 mean_precisions；与 MS 召回脚本完全同源）；
      5. 停 churn、等 merge 收敛、再跑一个 --settled-duration 秒的静止窗口
         （可选，用于看"更新结束后"的恢复情况）。
  * 结果写 CSV（每个 档位×写并发 一行），终端打印对比表。

用法:
  cd benchmark/bash-test
  # 默认表/数据集: 768 维 laion, 写并发 0(纯查询基线) 1 8
  python3 clickhouse-cache-bench.py \
      --table Benchmark_768_1m_hnswflat_ef_c200_m8 \
      --engines clickhouse-hnsw-laion-768-1m-ip \
      --churn-concurrency 0 1 8 --update-duration 30

  # 只测 QPS+命中率，不跑召回（快很多）
  python3 clickhouse-cache-bench.py --measure qps --churn-concurrency 0 8

  # 自定义数据集/维度（默认取 benchmark/datasets/downloads/laion-1m-test-ip.hdf5）
  python3 clickhouse-cache-bench.py --table T --dim 768 \
      --dataset-path /path/to/xxx.hdf5 --dataset-key test --distance cosine

注意:
  * ClickHouse 原生端口默认 9000（run.py 的 CK 客户端默认值）；
  * 召回率依赖 run.py 的 --recall-only 路径，需要 h5 里有 test/neighbors；
  * --measure both 时每个组合会多花一次 run.py 的召回时间（约 1-2 分钟）。
"""

import argparse
import copy
import csv
import glob
import json
import os
import re
import signal
import subprocess
import sys
import time

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
BENCHMARK_DIR = os.path.dirname(SCRIPT_DIR)
WORKSPACE_DIR = os.environ.get(
    "BENCHMARK_WORKSPACE_DIR", os.path.dirname(os.path.dirname(BENCHMARK_DIR)))
RESULTS_DIR = os.environ.get(
    "BENCHMARK_RESULTS_DIR", os.path.join(WORKSPACE_DIR, "results", "vector-benchmark"))
DATASETS_DIR = os.environ.get("BENCHMARK_DATASETS_DIR", os.path.join(WORKSPACE_DIR, "datasets"))
CHURN_SCRIPT = os.path.join(SCRIPT_DIR, "myscale-churn.py")
DEFAULT_CLICKHOUSE_BIN = "/home/clickhouse/build/programs/clickhouse"
DEFAULT_DATASET = os.path.join(DATASETS_DIR, "downloads",
                               "laion-1m-test-ip.hdf5")
TEMP_CONFIG_NAME = "zz-ck-cache-bench.json"

# 6 个档位: 键即 ClickHouse 会话 setting, 值会同时下发给 benchmark 和 run.py。
CACHE_LEVELS = {
    "off": {"vector_query_plan_cache": 0, "enable_vector_rewrite": 0,
            "vector_only_cache_query_plan": 0},
    "off_rewrite": {"vector_query_plan_cache": 0, "enable_vector_rewrite": 1,
                    "vector_only_cache_query_plan": 0},
    "off_query_plan": {"vector_query_plan_cache": 1, "enable_vector_rewrite": 0,
                       "vector_only_cache_query_plan": 0},
    "off_query_plan_only": {"vector_query_plan_cache": 1, "enable_vector_rewrite": 0,
                            "vector_only_cache_query_plan": 1},
    "off_rewrite_query_plan": {"vector_query_plan_cache": 1, "enable_vector_rewrite": 1,
                               "vector_only_cache_query_plan": 0},
    "off_rewrite_query_plan_only": {"vector_query_plan_cache": 1, "enable_vector_rewrite": 1,
                                    "vector_only_cache_query_plan": 1},
}
FIXED_SETTINGS = {"vector_query_plan_cache_only_vector": 0, "use_query_cache": 0}

DIST_FUNCS = {"cosine": "cosineDistance", "l2": "L2Distance", "dot": "dotProduct"}
PLAN_EVENTS = ("QueryPlanCacheHits", "QueryPlanCacheMisses",
               "QueryPlanCacheReplaceFailures",
               "VectorQueryTreeCacheHits", "VectorQueryTreeCacheMisses")


class Conn:
    """clickhouse_driver 客户端（只需要 query/command）。"""

    def __init__(self, args):
        from clickhouse_driver import Client
        self.c = Client(host=args.host, port=args.port, user=args.user,
                        password=args.password, database=args.database)

    def query(self, sql):
        return self.c.execute(sql)

    def command(self, sql):
        self.c.execute(sql)

    def close(self):
        self.c.disconnect()


def load_configs(config_dir):
    configs = {}
    for path in sorted(glob.glob(os.path.join(config_dir, "*.json"))):
        try:
            with open(path) as f:
                entries = json.load(f)
        except (OSError, ValueError):
            continue
        if not isinstance(entries, list):
            continue
        for entry in entries:
            if isinstance(entry, dict) and entry.get("name"):
                configs[entry["name"]] = entry
    return configs


def load_query_vectors(path, key, count):
    import h5py
    with h5py.File(path, "r") as f:
        if key not in f:
            raise SystemExit("数据集缺少 key %r，可用: %s" % (key, list(f.keys())))
        dset = f[key]
        n = min(count, dset.shape[0])
        return [dset[i].astype("float32").tolist() for i in range(n)]


def write_sql_file(path, sqls):
    with open(path, "w") as f:
        for sql in sqls:
            f.write(sql.rstrip().rstrip(";") + ";\n")


def build_sqls(table, vecs, distance, top, ef_s):
    func = DIST_FUNCS[distance]
    order = "DESC" if distance == "dot" else "ASC"
    sqls = []
    for vec in vecs:
        literal = "[" + ",".join("%.7g" % v for v in vec) + "]"
        sqls.append(
            "SELECT id, %s(vector, %s) AS __d FROM %s "
            "ORDER BY __d %s LIMIT %d" % (func, literal, table, order, top))
    return sqls


def run_benchmark(args, sql_file, level_settings, duration):
    # 服务端不存在的 setting 会导致 clickhouse benchmark 直接报错退出，
    # 这里提前按 system.settings 的探测结果剔除（见 supported_settings）。
    skip = getattr(args, "skip_settings", set())
    settings = {k: v for k, v in dict(level_settings).items() if k not in skip}
    if "hnsw_candidate_list_size_for_search" not in skip:
        settings["hnsw_candidate_list_size_for_search"] = args.ef_s
    cmd = [args.clickhouse, "benchmark",
           "--concurrency", str(args.query_concurrency),
           "--timelimit", str(duration)]
    cmd += ["--%s=%s" % (k, v) for k, v in settings.items()]
    with open(sql_file) as stdin:
        proc = subprocess.run(cmd, stdin=stdin, capture_output=True, text=True,
                              timeout=duration + 120)
    text = (proc.stdout or "") + (proc.stderr or "")
    return parse_qps(text), text


def supported_settings(conn, names):
    """返回 (存在的 setting, 不存在的 setting)，用于剔除会报错的参数。"""
    try:
        rows = conn.query("SELECT name FROM system.settings")
    except Exception as exc:  # noqa: BLE001
        print("  (warn) 读 system.settings 失败, 不校验 setting: %s" % exc,
              file=sys.stderr)
        return set(names), set()
    have = {str(row[0]) for row in rows}
    return have & set(names), set(names) - have


def parse_qps(text):
    # 报告写在 stderr；单进程一行 QPS（多进程时逐行相加，与 MS 脚本同口径）
    vals = [float(m) for m in re.findall(r"QPS:\s*([0-9]+(?:\.[0-9]+)?)", text)]
    return sum(vals) if vals else -1.0


def drop_plan_cache(conn):
    try:
        conn.command("SYSTEM DROP VECTOR QUERY PLAN CACHE")
    except Exception as exc:  # noqa: BLE001
        print("  (warn) DROP VECTOR QUERY PLAN CACHE 失败: %s" % exc, file=sys.stderr)


def window_events(conn, table, start_ts, end_ts):
    """从 system.query_log 求和本窗口内针对该表的 ProfileEvents。"""
    try:
        conn.command("SYSTEM FLUSH LOGS")
    except Exception:
        pass
    exprs = ",".join("sum(ProfileEvents['%s'])" % e for e in PLAN_EVENTS)
    sql = ("SELECT %s FROM system.query_log "
           "WHERE event_time >= toDateTime(%d) AND event_time <= toDateTime(%d) "
           "AND type = 'QueryFinish' AND query_kind = 'Select' "
           "AND positionCaseInsensitive(query, '%s') > 0"
           % (exprs, int(start_ts) - 1, int(end_ts) + 1, table))
    try:
        row = conn.query(sql)[0]
    except Exception as exc:  # noqa: BLE001
        print("  (warn) 读 query_log 失败: %s" % exc, file=sys.stderr)
        return {e: 0 for e in PLAN_EVENTS}
    return dict(zip(PLAN_EVENTS, [int(v or 0) for v in row]))


def rates(events):
    hits = events.get("QueryPlanCacheHits", 0)
    misses = events.get("QueryPlanCacheMisses", 0)
    replace = events.get("QueryPlanCacheReplaceFailures", 0)
    tree_hits = events.get("VectorQueryTreeCacheHits", 0)
    tree_misses = events.get("VectorQueryTreeCacheMisses", 0)
    total = hits + misses
    hit_rate = hits / total if total else 0.0
    all_hits = max(0, hits - replace) + tree_hits
    all_total = total + tree_hits + tree_misses
    all_hit_rate = all_hits / all_total if all_total else 0.0
    tree_total = tree_hits + tree_misses
    return {
        "hits": hits, "misses": misses, "hit_rate": hit_rate,
        "tree_hits": tree_hits, "tree_misses": tree_misses,
        "tree_hit_rate": tree_hits / tree_total if tree_total else 0.0,
        "all_hits": all_hits, "all_misses": max(0, all_total - all_hits),
        "all_hit_rate": all_hit_rate,
    }


def start_churn(args, concurrency, log_path):
    cmd = [sys.executable, CHURN_SCRIPT,
           "--table", args.table,
           "--dim", str(args.dim),
           "--host", args.host, "--port", str(args.port),
           "--user", args.user, "--password", args.password,
           "--database", args.database,
           "--concurrency", str(concurrency),
           "--steps", str(args.churn_steps if args.churn_steps > 0 else 1000000),
           "--pace", str(args.churn_interval),
           "--del-count", str(args.churn_del_count),
           "--ins-count", str(args.churn_ins_count),
           "--insert-prob", "100",
           "--delete-sync", "2",
           "--seed", str(args.churn_seed)]
    if args.dataset_path:
        cmd += ["--dataset", args.dataset_path,
                "--dataset-key", args.churn_dataset_key]
    log = open(log_path, "w")
    print("    churn: %s" % " ".join(cmd[:8]), flush=True)
    proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT,
                            stdin=subprocess.DEVNULL)
    return proc, log


def wait_churn_ready(proc, log_path, timeout=120.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("churn 提前退出（见 %s）" % log_path)
        try:
            with open(log_path, errors="replace") as f:
                if " step " in f.read():
                    return True
        except OSError:
            pass
        time.sleep(0.5)
    raise RuntimeError("等待 churn 第一轮超时（见 %s）" % log_path)


def churn_rounds(log_path):
    try:
        with open(log_path, errors="replace") as f:
            return sum(1 for line in f if " step " in line and "dt=" in line)
    except OSError:
        return 0


def stop_churn(proc, log):
    if proc is None:
        return
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=180)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    try:
        log.close()
    except OSError:
        pass


def active_parts(conn, table):
    try:
        return int(conn.query(
            "SELECT count() FROM system.parts WHERE database='default' "
            "AND table='%s' AND active" % table)[0][0])
    except Exception:
        return -1


def wait_settled(conn, table, timeout, stable_s=2.0):
    deadline = time.time() + timeout
    last = None
    stable_since = time.time()
    while time.time() < deadline:
        parts = active_parts(conn, table)
        try:
            merges = int(conn.query(
                "SELECT count() FROM system.merges WHERE database='default' "
                "AND table='%s'" % table)[0][0])
        except Exception:
            merges = 0
        if parts != last:
            last, stable_since = parts, time.time()
        if merges == 0 and time.time() - stable_since >= stable_s:
            return parts
        time.sleep(1.0)
    return last if last is not None else -1


def index_size(conn, table):
    try:
        rows = conn.query(
            "SELECT sum(data_compressed_bytes) FROM system.data_skipping_indices "
            "WHERE database='default' AND table='%s' AND name='vector_index'" % table)
        return int(rows[0][0] or 0) if rows else -1
    except Exception:
        return -1


def run_recall(args, level_settings):
    """用 run.py --skip-upload --recall-only 测召回率，返回 (recall, note)。"""
    if not args.engines:
        return -1.0, "未指定 --engines, 跳过召回"
    configs = load_configs(os.path.join(BENCHMARK_DIR, "configurations"))
    base = configs.get(args.engines)
    if base is None:
        return -1.0, "配置里找不到 %s" % args.engines

    entry = copy.deepcopy(base)
    entry["connection_params"] = {
        "host": args.host, "port": args.port, "user": args.user,
        "password": args.password, "database": args.database,
        "table": args.table,
    }
    upload = entry.setdefault("upload_params", {})
    upload["vector_query_plan_cache"] = [level_settings["vector_query_plan_cache"]]
    upload["vector_query_plan_cache_only_vector"] = [0]
    upload["vector_only_cache_query_plan"] = [level_settings["vector_only_cache_query_plan"]]
    upload["enable_vector_rewrite"] = [level_settings["enable_vector_rewrite"]]
    upload["use_query_cache"] = [0]
    search = entry.setdefault("search_params", {})
    search["parallel"] = [args.recall_parallel]
    search["test_duration"] = 0
    # ef_s 与 QPS 窗口保持一致，否则召回和吞吐测的不是同一组检索参数
    search.setdefault("params", {})["ef_s"] = [args.ef_s]

    temp_path = os.path.join(BENCHMARK_DIR, "configurations", TEMP_CONFIG_NAME)
    with open(temp_path, "w") as f:
        json.dump([entry], f, ensure_ascii=False, indent=2)

    cmd = [args.python, "run.py", "--engine-type", "clickhouse",
           "--engines", args.engines, "--skip-upload", "--recall-only"]
    started = time.time()
    print("    recall: %s" % " ".join(cmd), flush=True)
    try:
        proc = subprocess.run(cmd, cwd=BENCHMARK_DIR, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True,
                              stdin=subprocess.DEVNULL, timeout=args.recall_timeout)
        output = proc.stdout or ""
        if proc.returncode != 0:
            return -1.0, "run.py 退出码 %d" % proc.returncode
    except subprocess.TimeoutExpired:
        return -1.0, "run.py 召回超时"

    results_dir = os.path.join(RESULTS_DIR, "json")
    pattern = os.path.join(results_dir, args.engines + "-recall-only-*.json")
    candidates = [p for p in glob.glob(pattern) if os.path.getmtime(p) >= started]
    if not candidates:
        return -1.0, "没有找到新的 recall-only 结果 JSON"
    path = max(candidates, key=os.path.getmtime)
    with open(path) as f:
        payload = json.load(f)
    recall = payload.get("mean_precisions")
    if recall is None:
        recall = (payload.get("search_results") or {}).get("mean_precisions")
    if recall is None:
        return -1.0, "结果 JSON 缺 mean_precisions"
    return float(recall), os.path.basename(path)


def write_csv(path, rows, fieldnames):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row.get(k, "") for k in fieldnames})


def new_row(args, level, churn, sql_file):
    return {
        "engine": "clickhouse", "table": args.table, "cache_level": level,
        "cache_settings": json.dumps(CACHE_LEVELS[level], sort_keys=True,
                                     separators=(",", ":")),
        "churn_concurrency": churn, "churn_rounds": 0,
        "query_vectors": args.query_vectors, "query_concurrency": args.query_concurrency,
        "ef_s": args.ef_s, "top": args.top,
        "update_window_s": 0.0, "update_qps": -1.0,
        "update_hits": 0, "update_misses": 0, "update_hit_rate": 0.0,
        "update_tree_hits": 0, "update_tree_misses": 0, "update_tree_hit_rate": 0.0,
        "update_all_hit_rate": 0.0, "update_recall": -1.0,
        "settled_qps": -1.0, "settled_hit_rate": 0.0, "settled_all_hit_rate": 0.0,
        "parts_after": -1, "index_size_bytes": -1, "notes": "",
        "sql_file": os.path.relpath(sql_file, BENCHMARK_DIR),
    }


def run_combo(args, conn, level, churn):
    settings = dict(CACHE_LEVELS[level])
    settings.update(FIXED_SETTINGS)
    # SQL 文件由 main 统一写（每条查询一行，benchmark 从 stdin 循环读）
    sql_file = os.path.join(args.log_dir, "sql", "%s_c%d.sql" % (level, churn))
    row = new_row(args, level, churn, sql_file)
    skipped = [k for k in settings if k in getattr(args, "skip_settings", set())]
    if skipped:
        row["notes"] += "服务端无这些 setting 已跳过: %s;" % ",".join(sorted(skipped))

    drop_plan_cache(conn)
    churn_proc = churn_log = None
    churn_log_path = os.path.join(args.log_dir, "%s_c%d.churn.log" % (level, churn))
    try:
        if churn > 0:
            churn_proc, churn_log = start_churn(args, churn, churn_log_path)
            wait_churn_ready(churn_proc, churn_log_path)

        # ---- 更新段: QPS + 命中率 ----
        start = time.time()
        qps, text = run_benchmark(args, sql_file, settings, args.update_duration)
        end = time.time()
        events = window_events(conn, args.table, start, end)
        r = rates(events)
        row.update({
            "update_hits": r["hits"], "update_misses": r["misses"],
            "update_hit_rate": r["hit_rate"],
            "update_tree_hits": r["tree_hits"],
            "update_tree_misses": r["tree_misses"],
            "update_tree_hit_rate": r["tree_hit_rate"],
            "update_all_hit_rate": r["all_hit_rate"],
        })
        row["update_window_s"] = round(end - start, 2)
        row["update_qps"] = qps
        if qps < 0:
            row["notes"] += "benchmark 未解析到 QPS;"
            # 首次跑时最能定位问题（setting 名不对 / SQL 语法错 / 连不上）
            print("    (benchmark 输出末尾) %s" % text.strip()[-600:], file=sys.stderr)
        print("    更新段: qps=%.1f hit=%.4f all=%.4f window=%.1fs"
              % (qps, r["hit_rate"], r["all_hit_rate"], end - start), flush=True)

        # ---- 更新负载下的召回率 ----
        if args.measure in ("recall", "both"):
            recall, note = run_recall(args, settings)
            row["update_recall"] = recall
            print("    更新段召回: %.4f (%s)" % (recall, note), flush=True)
            if recall < 0:
                row["notes"] += "召回失败: %s;" % note
    finally:
        stop_churn(churn_proc, churn_log)
        row["churn_rounds"] = churn_rounds(churn_log_path)

    # ---- 静止段: 等 merge 收敛后再测一次 QPS/命中率 ----
    if args.settled_duration > 0:
        parts = wait_settled(conn, args.table, args.settle_timeout)
        drop_plan_cache(conn)
        start = time.time()
        qps, _ = run_benchmark(args, sql_file, settings, args.settled_duration)
        end = time.time()
        events = window_events(conn, args.table, start, end)
        r = rates(events)
        row["settled_qps"] = qps
        row["settled_hit_rate"] = r["hit_rate"]
        row["settled_all_hit_rate"] = r["all_hit_rate"]
        row["parts_after"] = parts
        print("    静止段: qps=%.1f hit=%.4f all=%.4f parts=%s"
              % (qps, r["hit_rate"], r["all_hit_rate"], parts), flush=True)

    row["index_size_bytes"] = index_size(conn, args.table)
    return row


def print_summary(rows):
    fmt = "%-28s %-4s %-9s %-9s %-9s %-9s" % (
        "cache_level", "c", "qps", "plan_hit", "all_hit", "recall")
    print("\n" + fmt)
    print("-" * len(fmt))
    for row in rows:
        print("%-28s %-4s %-9.1f %-9.4f %-9.4f %-9.4f"
              % (row["cache_level"], row["churn_concurrency"], row["update_qps"],
                 row["update_hit_rate"], row["update_all_hit_rate"],
                 row["update_recall"]))


def parse_args():
    p = argparse.ArgumentParser(
        description="ClickHouse 向量查询在模拟更新负载下的 QPS/命中率/召回率",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    p.add_argument("--table", default="Benchmark_768_1m_hnswflat_ef_c200_m8",
                   help="被压测的 ClickHouse 表名")
    p.add_argument("--dim", type=int, default=768)
    p.add_argument("--dataset-path", default=DEFAULT_DATASET,
                   help="查询/插入向量来源 hdf5（churn 也用同一份）")
    p.add_argument("--dataset-key", default="test",
                   help="读查询向量的 h5 key")
    p.add_argument("--churn-dataset-key", default="train",
                   help="churn 插回向量用的 h5 key（与 myscale-churn.py 一致）")
    p.add_argument("--distance", choices=sorted(DIST_FUNCS), default="cosine")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9000)
    p.add_argument("--user", default="default")
    p.add_argument("--password", default="")
    p.add_argument("--database", default="default")
    p.add_argument("--clickhouse", default=DEFAULT_CLICKHOUSE_BIN,
                   help="clickhouse 可执行文件路径")
    p.add_argument("--python", default=sys.executable)
    p.add_argument("--query-concurrency", type=int, default=8)
    p.add_argument("--query-vectors", type=int, default=100)
    p.add_argument("--top", type=int, default=10)
    p.add_argument("--ef-s", type=int, default=100)
    p.add_argument("--cache-levels", nargs="+", default=list(CACHE_LEVELS),
                   choices=list(CACHE_LEVELS))
    p.add_argument("--churn-concurrency", nargs="+", type=int, default=[0, 1, 8])
    p.add_argument("--churn-interval", type=float, default=6.0,
                   help="每 worker 每轮最短间隔（秒）")
    p.add_argument("--churn-steps", type=int, default=0,
                   help="每 worker 轮数，0=跑到窗口结束")
    p.add_argument("--churn-del-count", type=int, default=2000)
    p.add_argument("--churn-ins-count", type=int, default=2000)
    p.add_argument("--churn-seed", type=int, default=42)
    p.add_argument("--update-duration", type=float, default=30.0,
                   help="更新段 QPS 窗口（秒）")
    p.add_argument("--settled-duration", type=float, default=10.0,
                   help="更新结束后的静止窗口（秒），0=跳过")
    p.add_argument("--settle-timeout", type=float, default=600.0)
    p.add_argument("--measure", choices=["qps", "recall", "both"], default="both")
    p.add_argument("--engines", default="clickhouse-hnsw-laion-768-1m-ip",
                   help="run.py 的 --engines 名（召回用），空字符串=跳过召回")
    p.add_argument("--recall-parallel", type=int, default=16)
    p.add_argument("--recall-timeout", type=float, default=900.0)
    p.add_argument("--output", default=None)
    p.add_argument("--log-dir", default=None)
    return p.parse_args()


def main():
    args = parse_args()
    results_csv = os.path.join(RESULTS_DIR, "csv")
    args.output = args.output or os.path.join(results_csv, "clickhouse-cache-bench.csv")
    args.log_dir = args.log_dir or os.path.join(results_csv, "ck-cache-bench-logs")
    os.makedirs(args.log_dir, exist_ok=True)

    if not os.path.exists(args.dataset_path):
        print("数据集不存在: %s" % args.dataset_path, file=sys.stderr)
        return 2
    if not os.path.exists(args.clickhouse):
        print("clickhouse 可执行文件不存在: %s" % args.clickhouse, file=sys.stderr)
        return 2

    vecs = load_query_vectors(args.dataset_path, args.dataset_key, args.query_vectors)
    print("查询向量: %d 条 (key=%s), 表=%s, 档位=%d, 写并发=%s"
          % (len(vecs), args.dataset_key, args.table, len(args.cache_levels),
             args.churn_concurrency), flush=True)

    conn = None
    rows = []
    fields = ["engine", "table", "cache_level", "cache_settings", "churn_concurrency",
              "churn_rounds", "query_vectors", "query_concurrency", "ef_s", "top",
              "update_window_s", "update_qps", "update_hits", "update_misses",
              "update_hit_rate", "update_tree_hits", "update_tree_misses",
              "update_tree_hit_rate", "update_all_hit_rate", "update_recall",
              "settled_qps", "settled_hit_rate", "settled_all_hit_rate",
              "parts_after", "index_size_bytes", "notes", "sql_file"]
    try:
        conn = Conn(args)
        # 先探测服务端支持的 setting：不存在的不能下发给 clickhouse benchmark
        wanted = set(FIXED_SETTINGS) | {"hnsw_candidate_list_size_for_search"}
        for lv in CACHE_LEVELS.values():
            wanted.update(lv)
        _, missing = supported_settings(conn, wanted)
        args.skip_settings = missing
        if missing:
            print("  (warn) 服务端不支持这些 setting, 本轮不下发: %s"
                  % ", ".join(sorted(missing)), file=sys.stderr, flush=True)
        for churn in args.churn_concurrency:
            for level in args.cache_levels:
                print("\n=== %s | churn=%d ===" % (level, churn), flush=True)
                sql_file = os.path.join(args.log_dir, "sql",
                                        "%s_c%d.sql" % (level, churn))
                os.makedirs(os.path.dirname(sql_file), exist_ok=True)
                write_sql_file(sql_file, build_sqls(args.table, vecs, args.distance,
                                                    args.top, args.ef_s))
                row = run_combo(args, conn, level, churn)
                rows.append(row)
                write_csv(args.output, rows, fields)
    finally:
        if conn is not None:
            conn.close()
        temp_path = os.path.join(BENCHMARK_DIR, "configurations", TEMP_CONFIG_NAME)
        if os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except OSError:
                pass

    print_summary(rows)
    print("\n结果 CSV: %s" % args.output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
