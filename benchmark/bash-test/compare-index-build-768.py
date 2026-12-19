#!/usr/bin/env python3
"""对比 MyScale / ClickHouse 在 768 维数据集上构建向量索引的指标。

做什么:
  * 对 m ∈ {8,16,32,64,128}（--m-values 可改），每个值重复 N 次（--repeats，默认 10）：
      1. 写临时配置 ``configurations/zz-index-build-compare.json``，只覆盖目标
         条目：``upload_params.index_params = {ef_c:200, m:<当前值>}``；
         文件名排在 config.json 之后，read_engine_configs 会用它覆盖同名条目，
         因此**不会改动你的 config.json**，脚本结束（含异常/Ctrl-C）自动删除；
      2. 执行
           python run.py --engine-type <engine> --engines <name>
         run.py 的 CONFIGURE 阶段固定 DROP+CREATE，所以每次都会从零重建索引，
         10 次重复得到的是 10 次独立的构建测量（不是复用已有索引）；
      3. 从本次新生成的 results/json/<name>-*.json 读取：
           upload_results.vector_index_build_time     索引构建耗时（秒）
           upload_results.vector_index_size_bytes      索引大小（字节）
           upload_results.vector_index_size_source     大小来源（CK: data_skipping_indices；
                                                       MS: vector_index_segments.memory_usage_bytes）
           upload_results.upload_time                  数据上传耗时（秒）
           search_results.rps / mean_precisions        查询 QPS 与召回率
  * 每个 (engine, m) 汇总 N 次的均值/标准差，写两份 CSV 并打印对比表：
       <output>       每个 engine×m 一行（均值/标准差）
       <output>-runs  每次运行一行（原始值，便于排查抖动）

用法:
  cd benchmark/bash-test
  # 默认: 两个引擎 × m=[8,16,32,64,128] × 每个 10 次
  ./compare-index-build-768.py

  # 先冒烟 1 次、只看两个 m
  ./compare-index-build-768.py --m-values 8 32 --repeats 1

  # 只跑 MyScale
  ./compare-index-build-768.py --engines myscale-hnsw-laion-768-1m-ip

  # 只打印将要执行的命令, 不改配置
  ./compare-index-build-768.py --dry-run

注意:
  * 单次 run.py 约 2.5–3.5 分钟（上传 1M×768 + OPTIMIZE + 建索引 + 查询窗口），
    默认 2×5×10 = 100 次，整体需要数小时；调试请先用 --m-values/--repeats 缩小；
  * 依赖 configurations/ 目录可写（脚本要在里面放临时配置）；
  * 结果 CSV 复用 ``benchmark_results.csv`` / ``clickhouse_benchmark_results.csv``
    的字段口径（index_type/ef_c/m/quantization/构建时间/索引大小/QPS/召回）。
"""

import argparse
import copy
import csv
import glob
import json
import os
import statistics
import subprocess
import sys
import time

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_BENCHMARK_DIR = os.path.dirname(SCRIPT_DIR)
DEFAULT_ENGINES = (
    "myscale-hnsw-laion-768-1m-ip",
    "clickhouse-hnsw-laion-768-1m-ip",
)
DEFAULT_M_VALUES = (8, 16, 32, 64, 128)
# 必须排在 config.json 之后（read_engine_configs 按文件名排序，后者覆盖前者）。
TEMP_CONFIG_NAME = "zz-index-build-compare.json"


def load_configs(config_dir):
    """按 read_engine_configs 的语义合并所有 *.json（同名后者覆盖）。"""
    configs = {}
    for path in sorted(glob.glob(os.path.join(config_dir, "*.json"))):
        try:
            with open(path) as f:
                entries = json.load(f)
        except (OSError, ValueError) as exc:
            print("(warn) 跳过无法解析的配置 %s: %s" % (path, exc), file=sys.stderr)
            continue
        if not isinstance(entries, list):
            print("(warn) %s 不是 JSON 数组，跳过" % path, file=sys.stderr)
            continue
        for entry in entries:
            if isinstance(entry, dict) and entry.get("name"):
                configs[entry["name"]] = entry
    return configs


def write_temp_config(path, entries):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(entries, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def find_new_result(results_dir, engine_name, started_at):
    """返回本次运行新产生的 JSON（按 mtime 取最新），没有则 None。"""
    pattern = os.path.join(results_dir, engine_name + "-*.json")
    candidates = [p for p in glob.glob(pattern) if os.path.getmtime(p) >= started_at]
    return max(candidates, key=os.path.getmtime) if candidates else None


def read_result(path):
    with open(path) as f:
        payload = json.load(f)
    upload = payload.get("upload_results") or {}
    search = payload.get("search_results") or {}
    return {
        "build_s": float(upload.get("vector_index_build_time", -1) or -1),
        "upload_s": float(upload.get("upload_time", -1) or -1),
        "size_bytes": int(upload.get("vector_index_size_bytes", -1) or -1),
        "size_source": upload.get("vector_index_size_source", "") or "",
        "rps": float(search.get("rps", 0) or 0),
        "recall": float(search.get("mean_precisions", 0) or 0),
    }


def run_once(args, entry, m, repeat):
    """跑一次 run.py，返回 (row_dict, ok)。"""
    benchmark_dir = args.benchmark_dir
    results_dir = args.results_dir
    engine = entry["engine"]
    name = entry["name"]

    entry = copy.deepcopy(entry)
    upload = entry.setdefault("upload_params", {})
    index_params = dict(upload.get("index_params") or {})
    index_params["m"] = int(m)
    index_params["ef_c"] = int(args.ef_c)
    upload["index_params"] = index_params

    config_path = os.path.join(benchmark_dir, "configurations", TEMP_CONFIG_NAME)
    write_temp_config(config_path, [entry])

    os.makedirs(args.log_dir, exist_ok=True)
    log_path = os.path.join(args.log_dir, "%s_m%s_r%02d.log" % (engine, m, repeat))
    cmd = [args.python, "run.py", "--engine-type", engine, "--engines", name]
    started_at = time.time()
    print("    [%s m=%s #%d] %s" % (engine, m, repeat, " ".join(cmd)), flush=True)

    ok = True
    failure = ""
    try:
        with open(log_path, "w") as log:
            proc = subprocess.run(cmd, cwd=benchmark_dir, stdout=log,
                                  stderr=subprocess.STDOUT,
                                  stdin=subprocess.DEVNULL,
                                  timeout=args.run_timeout)
        if proc.returncode != 0:
            ok, failure = False, "run.py 退出码 %d" % proc.returncode
    except subprocess.TimeoutExpired:
        ok, failure = False, "超过 --run-timeout %ss" % args.run_timeout

    row = {
        "engine": engine,
        "name": name,
        "m": int(m),
        "ef_c": int(args.ef_c),
        "repeat": repeat,
        "ok": int(ok),
        "build_s": -1,
        "upload_s": -1,
        "size_bytes": -1,
        "size_source": "",
        "rps": 0.0,
        "recall": 0.0,
        "json": "",
        "log": os.path.relpath(log_path, benchmark_dir),
        "error": failure,
    }
    if ok:
        result_path = find_new_result(results_dir, name, started_at)
        if not result_path:
            ok = False
            row["error"] = "没有找到本次运行新生成的结果 JSON"
        else:
            row.update(read_result(result_path))
            row["json"] = os.path.relpath(result_path, benchmark_dir)
            if row["build_s"] < 0:
                ok, row["error"] = False, "结果里没有 vector_index_build_time"

    row["ok"] = int(ok)
    if ok:
        print("      -> build=%.1fs size=%.1fMB rps=%.1f recall=%.4f"
              % (row["build_s"], row["size_bytes"] / 1024.0 / 1024.0,
                 row["rps"], row["recall"]), flush=True)
    else:
        print("      -> 失败: %s (日志 %s)" % (row["error"], row["log"]), flush=True)
        tail_log(log_path)
    return row, ok


def tail_log(path, lines=20):
    try:
        with open(path, errors="replace") as f:
            content = f.readlines()
        for line in content[-lines:]:
            print("      | " + line.rstrip(), file=sys.stderr)
    except OSError:
        pass


def mean_std(values):
    values = [v for v in values if v is not None and v >= 0]
    if not values:
        return -1.0, 0.0
    mean = statistics.mean(values)
    std = statistics.stdev(values) if len(values) > 1 else 0.0
    return mean, std


def summarize(rows):
    groups = {}
    for row in rows:
        if not row["ok"]:
            continue
        groups.setdefault((row["engine"], row["m"]), []).append(row)
    summary = []
    for (engine, m), items in sorted(groups.items()):
        build_mean, build_std = mean_std([r["build_s"] for r in items])
        size_mean, size_std = mean_std([r["size_bytes"] for r in items])
        upload_mean, upload_std = mean_std([r["upload_s"] for r in items])
        rps_mean, rps_std = mean_std([r["rps"] for r in items])
        recall_mean, recall_std = mean_std([r["recall"] for r in items])
        summary.append({
            "engine": engine,
            "m": m,
            "ef_c": items[0]["ef_c"],
            "runs_ok": len(items),
            "build_s_mean": build_mean,
            "build_s_std": build_std,
            "upload_s_mean": upload_mean,
            "upload_s_std": upload_std,
            "size_bytes_mean": size_mean,
            "size_bytes_std": size_std,
            "size_mb_mean": size_mean / 1024.0 / 1024.0 if size_mean >= 0 else -1,
            "size_source": items[0]["size_source"],
            "rps_mean": rps_mean,
            "rps_std": rps_std,
            "recall_mean": recall_mean,
            "recall_std": recall_std,
        })
    return summary


def write_csv(path, rows, fieldnames):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row.get(k, "") for k in fieldnames})


def print_summary(summary):
    if not summary:
        print("没有成功样本，无法汇总", file=sys.stderr)
        return
    fmt = "%-10s %-4s %-4s %-16s %-14s %-18s %-18s" % (
        "engine", "m", "n", "build_s(mean±std)", "size(MB)", "rps(mean±std)", "recall(mean±std)")
    print("\n" + fmt)
    print("-" * len(fmt))
    for row in summary:
        print("%-10s %-4s %-4s %8.1f ± %-6.1f %8.1f ± %-5.1f %8.1f ± %-8.1f %7.4f ± %-6.4f"
              % (row["engine"], row["m"], row["runs_ok"],
                 row["build_s_mean"], row["build_s_std"],
                 row["size_mb_mean"], row["size_bytes_std"] / 1024.0 / 1024.0,
                 row["rps_mean"], row["rps_std"],
                 row["recall_mean"], row["recall_std"]))


def parse_args():
    parser = argparse.ArgumentParser(
        description="对比 MyScale/ClickHouse 在 768 维数据集上构建向量索引的指标",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    parser.add_argument("--benchmark-dir", default=DEFAULT_BENCHMARK_DIR,
                        help="run.py 所在目录")
    parser.add_argument("--engines", nargs="+", default=list(DEFAULT_ENGINES),
                        help="要测试的配置名（须存在于 configurations/*.json）")
    parser.add_argument("--m-values", nargs="+", type=int, default=list(DEFAULT_M_VALUES),
                        help="HNSW 的 m 取值列表")
    parser.add_argument("--ef-c", type=int, default=200,
                        help="固定的 ef_c（只扫 m）")
    parser.add_argument("--repeats", type=int, default=10,
                        help="每个 (engine, m) 重复次数")
    parser.add_argument("--python", default=sys.executable,
                        help="运行 run.py 的解释器")
    parser.add_argument("--run-timeout", type=float, default=7200,
                        help="单次 run.py 的超时（秒）")
    parser.add_argument("--output", default=None,
                        help="汇总 CSV（默认 results/csv/index-build-compare-768.csv）")
    parser.add_argument("--log-dir", default=None,
                        help="每次运行的日志目录（默认 results/csv/index-build-logs）")
    parser.add_argument("--continue-on-error", action="store_true",
                        help="单次失败后继续，而不是立即中止")
    parser.add_argument("--dry-run", action="store_true",
                        help="只打印计划与命令，不运行、不改配置")
    return parser.parse_args()


def main():
    args = parse_args()
    args.benchmark_dir = os.path.abspath(args.benchmark_dir)
    workspace_dir = os.path.dirname(os.path.dirname(args.benchmark_dir))
    args.results_dir = os.environ.get(
        "BENCHMARK_RESULTS_DIR", os.path.join(workspace_dir, "results", "vector-benchmark")
    )
    results_csv_dir = os.path.join(args.results_dir, "csv")
    args.output = args.output or os.path.join(results_csv_dir, "index-build-compare-768.csv")
    args.log_dir = args.log_dir or os.path.join(results_csv_dir, "index-build-logs")

    config_dir = os.path.join(args.benchmark_dir, "configurations")
    configs = load_configs(config_dir)
    missing = [name for name in args.engines if name not in configs]
    if missing:
        print("配置里找不到: %s" % ", ".join(missing), file=sys.stderr)
        print("可用配置: %s" % ", ".join(sorted(configs)), file=sys.stderr)
        return 2

    # 临时配置必须能写（read_engine_configs 只读这个目录）
    temp_path = os.path.join(config_dir, TEMP_CONFIG_NAME)
    if not args.dry_run and not os.access(config_dir, os.W_OK):
        print("configurations/ 不可写，无法放置临时配置: %s" % config_dir,
              file=sys.stderr)
        return 2

    plan = [(name, m) for name in args.engines for m in args.m_values]
    total = len(plan) * args.repeats
    print("计划: %d 个配置 × %d 个 m 值 × %d 次 = %d 次 run.py"
          % (len(args.engines), len(args.m_values), args.repeats, total), flush=True)
    for name in args.engines:
        entry = configs[name]
        print("  %s (engine=%s, dataset=%s)"
              % (name, entry.get("engine"), entry.get("dataset")), flush=True)

    if args.dry_run:
        for name in args.engines:
            for m in args.m_values:
                print("  [dry-run] %s %s m=%s ef_c=%s"
                      % (args.python, "run.py", m, args.ef_c))
        return 0

    run_fields = ["engine", "name", "m", "ef_c", "repeat", "ok", "build_s",
                  "upload_s", "size_bytes", "size_source", "rps", "recall",
                  "json", "log", "error"]
    summary_fields = ["engine", "m", "ef_c", "runs_ok", "build_s_mean",
                      "build_s_std", "upload_s_mean", "upload_s_std",
                      "size_bytes_mean", "size_bytes_std", "size_mb_mean",
                      "size_source", "rps_mean", "rps_std",
                      "recall_mean", "recall_std"]
    runs_path = args.output[:-4] + "-runs.csv" if args.output.endswith(".csv") else args.output + "-runs.csv"

    rows = []
    completed = 0
    try:
        for name in args.engines:
            entry = configs[name]
            print("\n=== %s (engine=%s) ===" % (name, entry.get("engine")), flush=True)
            for m in args.m_values:
                print("  m=%s" % m, flush=True)
                for repeat in range(1, args.repeats + 1):
                    completed += 1
                    print("  [%d/%d]" % (completed, total), end="", flush=True)
                    row, ok = run_once(args, entry, m, repeat)
                    rows.append(row)
                    # 每跑完一次就落盘，脚本中断也能保留已完成的样本
                    write_csv(runs_path, rows, run_fields)
                    if not ok and not args.continue_on_error:
                        print("单次运行失败，已中止（加 --continue-on-error 可继续）。",
                              file=sys.stderr)
                        raise SystemExit(1)
    finally:
        try:
            if os.path.exists(temp_path):
                os.remove(temp_path)
                print("\n已删除临时配置 %s" % temp_path, flush=True)
        except OSError as exc:
            print("(warn) 删除临时配置失败: %s" % exc, file=sys.stderr)

    summary = summarize(rows)
    write_csv(args.output, summary, summary_fields)
    print_summary(summary)
    print("\n汇总 CSV: %s" % args.output)
    print("原始 CSV: %s" % runs_path)
    failed = [r for r in rows if not r["ok"]]
    if failed:
        print("失败 %d 次（详见原始 CSV 的 error/log 列）" % len(failed), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
