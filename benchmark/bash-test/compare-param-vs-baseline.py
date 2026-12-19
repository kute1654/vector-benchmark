#!/usr/bin/env python3
"""对比 参数化物理计划缓存(myscale-boss-param 分支, plan_mode=prepare) 与
vector-query-plan-cache 分支 (plan_mode=raw) 在 768 维表上的缓存收益。

收益口径: 同一 plan_mode / sql_type / 并发下, 开缓存相对"全关"档位的 QPS 提升。
"""
import csv
import collections
import os
import statistics
import sys

CSV_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "results", "csv"))
BASELINE = f"{CSV_DIR}/myscale-benchmark-results-cache.csv"
NEW = f"{CSV_DIR}/myscale-benchmark-results.csv"

TABLE = "Benchmark_768_1m"
SQL_TYPES = ("normal", "cast_array")
CONCURRENCIES = (1, 8)

BASE_LEVELS = {
    "off": "off",
    "off_query_plan": "off_query_plan",
    "off_rewrite_query_plan": "off_rewrite_query_plan",
}


def load(path, plan_mode, levels):
    out = collections.defaultdict(list)
    try:
        rows = list(csv.DictReader(open(path)))
    except FileNotFoundError:
        return out
    for r in rows:
        if r["table_name"] != TABLE or r["plan_mode"] != plan_mode:
            continue
        if r["sql_type"] not in SQL_TYPES or r["concurrency"] not in ("1", "8"):
            continue
        if r["cache_level"] not in levels:
            continue
        out[(levels[r["cache_level"]], r["sql_type"], int(r["concurrency"]))].append(float(r["qps_avg"]))
    return {k: statistics.mean(v) for k, v in out.items()}


def main():
    base = load(BASELINE, "raw", BASE_LEVELS)
    new = load(NEW, "prepare", {"off": "off", "plan": "plan"})

    print(f"表: {TABLE}  (768 维, 1m 行, row_count=1000)")
    print("旧分支 = vector-query-plan-cache / plan_mode=raw (内联字面量)")
    print("新分支 = myscaledb-oss-param-plan-cache / plan_mode=prepare (SET param + {vec:Array(Float32)})\n")

    hdr = f"{'sql_type':<11}{'并发':<5}{'旧 off':>9}{'旧 +plan':>10}{'旧 +rewrite+plan':>17}{'新 off':>9}{'新 +plan':>10}"
    print(hdr)
    print("-" * len(hdr))

    summary = []
    for st in SQL_TYPES:
        for c in CONCURRENCIES:
            b0 = base.get(("off", st, c))
            b1 = base.get(("off_query_plan", st, c))
            b2 = base.get(("off_rewrite_query_plan", st, c))
            n0 = new.get(("off", st, c))
            n1 = new.get(("plan", st, c))

            def f(x):
                return f"{x:9.0f}" if x else f"{'--':>9}"

            print(f"{st:<11}{c:<5}{f(b0)}{f(b1)}{f(b2)}{f(n0)}{f(n1)}", end="")
            gains = []
            if b0 and b1:
                gains.append(f"旧 plan +{(b1 / b0 - 1) * 100:.0f}%")
            if b0 and b2:
                gains.append(f"旧 rewrite+plan +{(b2 / b0 - 1) * 100:.0f}%")
            if n0 and n1:
                gains.append(f"新 plan +{(n1 / n0 - 1) * 100:.0f}%")
            print("   " + " | ".join(gains))
            if n0 and n1 and b0:
                summary.append(((n1 / n0), (b1 / b0), (b2 / b0) if b2 else None, st, c))

    print("\n绝对 QPS 对比 (新分支开缓存 vs 旧分支最好档位):")
    for st in SQL_TYPES:
        for c in CONCURRENCIES:
            n1 = new.get(("plan", st, c))
            best_base = max(
                [v for k, v in base.items() if k[1] == st and k[2] == c and k[0] != "off"] or [0]
            )
            b0 = base.get(("off", st, c), 0)
            if n1 and best_base:
                print(
                    f"  {st:<11} c{c:<2} 新 {n1:.0f} vs 旧最好 {best_base:.0f} "
                    f"({(n1 / best_base - 1) * 100:+.0f}%), vs 旧 off {b0:.0f} ({(n1 / b0 - 1) * 100:+.0f}%)"
                )


if __name__ == "__main__":
    main()
