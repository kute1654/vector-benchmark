#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
分析 MyScale 服务器时序日志（/var/log/myscale-server/myscale-server.err.log）。

说明：
  服务器 executeQuery 时序日志不记录 SQL 文本与 SET/DROP 语句，因此无法直接从
  日志判断批次 / profile / sql_type。

  预热方式（现状）：**每张表只预热一次**，而不是每次查询/每个批次前预热一次。
  预热是整表网格最前方的一段长突发（client 以 _table_warmup_done 控制，
  对应 analyze_pgvector_log.py 的 prewarm 剥离；sh 则是 Step 5 逐表预热）。
  因此"每个批次头部都有一次写缓存冷查询"的旧前提已不成立：冷写锚点的数量与
  位置不再可预测（服务端计划缓存跨运行存续时，甚至整批都命中旧缓存）。

  批次边界按两种依据切分（run_db 自动选择）：
    1) 首选【SET 簇切分】(新预热方式, client.py/run.py 驱动的运行)：
       每个 searcher 格子开始前，客户端会先连发一组会话级 SET 语句，日志里
       表现为一簇连续"管理记录"（无 Interpreter、无 reuse*，仅 build ast /
       check query_plan / prepare query plan 前段）。以"SET 簇 + 直到下一簇
       的 SELECT 主体"为一个格子。格子与结果 CSV 行**按 profile 的缓存标记签名
       做滑动窗口匹配**（off=(0,0,0)、query_off=(0,0,1)、plan_cache=(1,0,0)、
       only_plan_*=(0,1,0)、query_plan_*=(1,0,1)、query_only_plan_*=(0,1,1)），
       可自动跳过前导预热/杂散格与尾部被中断的残缺格，不再依赖"取末尾 N 格"；
       profile/sql_type 仍按 CSV 行序翻译（CSV 无 settings_profile 列时按缓存
       参数列推导）。每个格子若含 k 个 searcher（同格多次压测），按 len//N 归并。
       日志被轮转截断（格子数不足）时自动补读最近的 .gz 轮转日志，并与 CSV
       末尾行对齐（--rotated 控制补读个数，默认 3）。
    2) 兜底【冷锚模板】(sh 每轮迭代都重放 SET 行, SET 簇不再是格边界)：
       * plan_cache 每组在最前, 其"写计划缓存冷查询"(setAst+setPlan) 锁定测试起点,
         可忽略开始前的作废干扰日志; 每组 sql_type 的 4 个写缓存冷写严格交替
         [setAst, normalizedAST, setAst, normalizedAST], 用滑窗模板对齐去掉干扰;
       * off(5 批): 起点 = 该组区间内第一条不含任何缓存阶段的普通 SELECT;
       * query_off(5 批): 起点 = 窗口内第一条 "reuse query result", 向前回溯纳入
         前导结果未命中/SET;
       * profile 顺序与 clickhouse-benchmark.sh 主循环一致:
         plan_cache, off, only_plan_cache, query_off, query_plan_cache,
         query_only_plan_cache (sql_type 外层、profile 内层)。

  各步骤耗时 -> 每个阶段收集该批全部查询的计时段(us)，去掉最大值与最小值
  后取平均(ms)；若该阶段只出现 1 个值则直接取其耗时。冷查询(写缓存)的
  极端大值会被 max 削除，因此无需单独区分冷/热时间。

新版日志（MyScale fork 现状）：
  每条 SQL 一行，阶段用 ';' 分隔，例如
    2026.12.01 14:32:23.936246 [ 1090894 ] {uuid} <Error> executeQuery:
        build ast:388us;before build query tree:42us;build query tree:649us;...;
  该格式由 parse_new_log 自动识别（旧格式无 ';' 分隔），不再需要按 CSV 行
  切批对齐，而是直接对整段日志统计：
    * 总次数 = 解析到的 executeQuery 条数；
    * 每个阶段：出现次数 n、耗时总和 sum_us；
    * 加权平均 = sum_us / 总次数（等价于 n/总次数 × 出现时的平均耗时）。
  输出两张 CSV：
    --out                        每段一行; 含 set_queries/select_queries, 阶段列为
                                 <阶段>_weighted_ms (= SET 加权平均 + SELECT 加权平均)
    <out 同名前缀>.stages.csv    每阶段一行, 分别给出 SET / SELECT 的加权平均与合计
  说明: 一条 prepare 查询 = 一条 SET + 一条 SELECT, 因此阶段合计按
        "SET 加权平均 + SELECT 加权平均" 计算, 不能把两类混在一起做平均。
        MS 新日志带 SQL=... 前缀时直接按文本分类; CK 等无 SQL 文本的日志在
        prepare 模式下按阶段特征区分 (SET 没有 build/reuse query plan)。
  一段通常对应一个日志切片（表 × sql_type × plan_mode × count）。
  另提供 --manifest 模式：读取 myscale-benchmark.sh 的切片清单, 把同一张表的
  多个切片合并分析, 每张表只写两个 CSV（单次汇总 + 详情汇总）:
    <out-dir>/myscale-<cache_level>-<表>-log-analysis.csv
    <out-dir>/myscale-<cache_level>-<表>-log-analysis.stages.csv
"""
import re, os, sys, csv, gzip, argparse, time
from bisect import bisect_left
from collections import OrderedDict

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
RESULTS_DIR = os.path.join(BASE_DIR, "../results", "csv")

# 各数据库(结果文件前缀, 默认日志路径)。命名与 engine/base_client/client.py 中的
# 输出文件一致: MyScale 写入 benchmark_results.csv, ClickHouse 写入
# clickhouse_benchmark_results.csv。
DB_RESULT_PREFIX = {
    "myscale": "benchmark_results.csv",
    "clickhouse": "clickhouse_benchmark_results.csv",
}
# 在执行之前需要把日志中前面的一段有干扰的日志（首条正确的日志的buildQueryPipeline的耗时一般2ms以上或1ms以上，且后续几个buildQueryPipeline的耗时基本一致）清除，否则会导致解析出问题
DB_LOG_PATH = {
    "myscale": "/var/log/myscale-server/myscale-server.err.log",
    "clickhouse": "/var/log/clickhouse-server/clickhouse-server.err.log",
}

SQL_TYPES = ["normal", "cast", "cast_array", "raw_bytes", "raw_bytes_x"]
# 10 种缓存状态, 顺序与 clickhouse-benchmark.sh 的 SETTINGS_GROUPS 主循环一致
# (sql_type 外层、profile 内层)。cast 变体在各自缓存档位下额外打开向量字面量改写。
PROFILE_ORDER = [
    "plan_cache", "off", "plan_cast",
    "only_plan_cache", "only_plan_cast",
    "query_plan_cache", "query_off", "query_plan_cast",
    "query_only_plan_cache", "query_only_plan_cast",
]

# 各数据库在各自 test 脚本 SETTINGS_GROUPS 中的实际 profile 名称
# (内部统一用 PROFILE_ORDER 的"规范名"驱动逻辑, 输出时翻译为数据库实际名称)。
PROFILE_NAME_MAP = {
    "myscale": {
        "off": "off", "plan_cache": "plan_cache", "only_plan_cache": "only_plan_cache",
        "plan_cast": "plan_cast", "only_plan_cast": "only_plan_cast",
        "query_off": "query_off", "query_plan_cache": "query_plan_cache",
        "query_only_plan_cache": "query_only_plan_cache",
        "query_plan_cast": "query_plan_cast", "query_only_plan_cast": "query_only_plan_cast",
    },
    "clickhouse": {
        "off": "ck_off", "plan_cache": "ck_plan_cache", "only_plan_cache": "ck_only_plan_cache",
        "plan_cast": "ck_plan_cast", "only_plan_cast": "ck_only_plan_cast",
        "query_off": "result_off", "query_plan_cache": "result_plan_cache",
        "query_only_plan_cache": "result_only_plan_cache",
        "query_plan_cast": "result_plan_cast", "query_only_plan_cast": "result_only_plan_cast",
    },
}

# 每个 sql_type 内会产生"写缓存冷查询"(setAst/normalizedAST) 的 profile 顺序,
# 与 clickhouse-benchmark.sh 的 SETTINGS_GROUPS 一致。True=setAst, False=normalizedAST。
# 序列用于兜底冷锚切分: 每 8 个冷锚归一个 sql_type。
DB_COLD_PROFILES = {
    "myscale": [
        ("plan_cache", True), ("plan_cast", True),
        ("only_plan_cache", False), ("only_plan_cast", False),
        ("query_plan_cache", True), ("query_plan_cast", True),
        ("query_only_plan_cache", False), ("query_only_plan_cast", False),
    ],
    "clickhouse": [
        ("plan_cache", True), ("only_plan_cache", False),
        ("plan_cast", True), ("only_plan_cast", False),
        ("query_plan_cache", True), ("query_only_plan_cache", False),
        ("query_plan_cast", True), ("query_only_plan_cast", False),
    ],
}

# 注意: 阶段耗时可能是**小数微秒**(如 "build query plan:0.09us", 亚微秒精度),
# 若只匹配 \d+us 这类行会整条失配、该阶段全部丢失, 故用 (\d+(?:\.\d+)?)。
RE_TIMING = re.compile(
    r"^(\d{4})\.(\d{2})\.(\d{2}) (\d{2}):(\d{2}):(\d{2})\.(\d+)\s+\[ *(\d+) \]\s+"
    r"\{([0-9a-fA-F-]+)\}\s+<\w+>\s+(\w+):\s*(.+?):(\d+(?:\.\d+)?)us\s*$"
)
STAGE_COLS = ["rewrite_sql", "build_ast", "check_qp", "prep_plan", "build_plan", "pipe",
              "after_pipe", "reuse_ast", "reuse_plan", "reuse_result",
              "set_ast", "set_plan", "normalized_ast"]
STAGE_MAP = {
    "rewrite sql": "rewrite_sql",
    "build ast": "build_ast", "check query_plan": "check_qp",
    "prepare query plan": "prep_plan", "build query plan": "build_plan",
    "reuse ast": "reuse_ast", "reuse query plan": "reuse_plan",
    "reuse query result": "reuse_result",
    "buildQueryPipeline": "pipe", "after buildQueryPipeline": "after_pipe",
    "setAst": "set_ast", "setPlan": "set_plan", "normalizedAST": "normalized_ast",
}

# ---------------------------------------------------------------------------
# 新版日志格式: 一条 SQL 一行 executeQuery, 各阶段用 ';' 分隔, 形如
#   2026.12.01 14:32:23.936246 [ 1090894 ] {uuid} <Error> executeQuery:
#       build ast:388us;before build query tree:42us;build query tree:649us;...;
# 旧格式每个阶段单独一行、按 query_id 归并 (见 parse_log/RE_TIMING)。
# 两种格式自动识别: 只要有一条 executeQuery 行里出现 >=2 个 ';' 分隔的阶段,
# 就按新版解析; 否则回落到旧版 (ClickHouse / 历史日志)。
# ---------------------------------------------------------------------------
NEW_EXEC_RE = re.compile(
    r"^(\d{4})\.(\d{2})\.(\d{2}) (\d{2}):(\d{2}):(\d{2})\.(\d+)\s+\[\s*(\d+)\s*\]\s+"
    r"\{([0-9a-fA-F-]+)\}\s+<\w+>\s+(\w+):\s*(.+)$"
)
# 阶段名允许含空格 (如 "before build query tree"); 值可能是小数微秒。
NEW_PAIR_RE = re.compile(r"([^:;]+?):(\d+(?:\.\d+)?)us")
# 日志行里可能直接以 SQL 片段开头 (没有 "SQL=" 前缀), 用这些前缀识别并剥掉。
SQL_KEYWORDS = ("SET ", "SELECT ", "WITH ", "INSERT ", "ALTER ", "CREATE ",
                "DROP ", "OPTIMIZE ", "SYSTEM ", "TRUNCATE ")
# 额外的日志点: MergeTreeDataSelectExecutor 单独打一行近似最近邻耗时,
# 与同 query_id 的 executeQuery 行配对后合并成该查询的一个阶段:
#   <logger>: calculateApproximateNearestNeighbors=660us
ANN_STAGE = "calculateApproximateNearestNeighbors"
ANN_RE = re.compile(r"calculateApproximateNearestNeighbors\s*=\s*(\d+(?:\.\d+)?)us")


def line_ts_us(g):
    """把日志行首 ``YYYY.MM.DD HH:MM:SS.uuuuuu`` 的分组转成整数微秒时间戳。

    只用于同一份日志内部的相对比较，不追求 Unix 纪元绝对值；因此把日期
    压成 ``YYYYMMDD`` 后乘上一天的微秒数，避免跨天时出现负数差。
    """
    y, mo, d, hh, mm, ss, sus = g[:7]
    # 一天的微秒数 = 86400 * 1e6；若写成 8.64e9 (少一个 0)，一天内最大 8.64e10us
    # 会溢出到"下一天"，跨天日志排序互相穿插。
    return (((int(y) * 10000 + int(mo) * 100 + int(d)) * 86400000000) +
            ((int(hh) * 3600 + int(mm) * 60 + int(ss)) * 1000000) + int(sus))


def _iter_log_lines(path):
    """逐行读取日志；自动识别 .gz（日志轮转后的历史文件）。"""
    if path.endswith(".gz"):
        with gzip.open(path, "rt", encoding="utf-8", errors="replace") as f:
            yield from f
    else:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            yield from f


_INTERNED = {}

def _intern(value):
    """复用重复出现的短字符串(阶段名/组件名)，百万级查询时可省下数百 MB。"""
    return _INTERNED.setdefault(value, value)


def parse_log(log_paths, keep_raw=False, into=None):
    """收集每条查询(query_id)的起始时间、组件前缀集合与各阶段计时段(us)。

    ``log_paths`` 可以是单个路径或路径列表（用于把轮转日志一起解析）。
    ``keep_raw`` 只在 ``--print-splits`` 需要人工核对切分点时打开；默认不保存
    原始行，避免百万级查询时把日志内容全驻留内存（5.5M 行的日志里 raws
    曾占到数 GB）。

    返回 {qid: rec}，其中 rec["comps"] 记录该 query 出现过的 executeQuery /
    InterpreterSelectWithUnionQuery / InterpreterSelectQueryAnalyzer 前缀，用于
    区分真正的 SELECT 与 SET/DROP 管理语句。
    """
    if isinstance(log_paths, str):
        log_paths = [log_paths]
    queries = into if into is not None else OrderedDict()
    for path in log_paths:
        if not os.path.exists(path):
            continue
        for line in _iter_log_lines(path):
            tm = RE_TIMING.match(line)
            if not tm:
                continue
            y, mo, d, hh, mm, ss, sus, thread, qid, comp, stage, us = tm.groups()
            ts = line_ts_us(tm.groups())
            rec = queries.get(qid)
            if rec is None:
                rec = queries[qid] = {"ts_us": ts,
                                      "comps": set(), "stages": {}}
            elif ts < rec["ts_us"]:
                rec["ts_us"] = ts
            rec["comps"].add(_intern(comp))
            rec["stages"][_intern(stage)] = float(us)
            if keep_raw:
                rec.setdefault("raws", []).append(line.rstrip("\n"))
                if len(rec["raws"]) > 200:
                    del rec["raws"][:-200]
    return queries


def print_split_points(batches, queries):
    """打印每个切分点的原始日志行（即该批首条查询的完整日志行），
    供人工对照 myscale-server.err.log 原样核对锚点是否正确。"""
    print("\n==== 切分点核对 (共 %d 批) ====" % len(batches), file=sys.stdout)
    for bi, (prof, sql, qids) in enumerate(batches):
        if not qids:
            continue
        r = queries[qids[0]]
        print(f"\n--- 批 #{bi+1}: profile={prof}  sql_type={sql}  (切分点=该批首条日志) ---",
              file=sys.stdout)
        for raw in r.get("raws", []):
            print("   " + raw, file=sys.stdout)


# 写计划缓存(仅含计划缓存 profile 的批次头冷查询)与"管理语句(SET/DROP)"的判定。
#  - 真 SELECT:  日志会出现 InterpreterSelectWithUnionQuery / InterpreterSelectQueryAnalyzer
#    前缀, 或 含 reuse* 阶段。
#  - 管理语句:   无 Interpreter、无 reuse，只有 executeQuery 的下述四个阶段之一。
SELECT_COMP_MARKERS = ("InterpreterSelectWithUnionQuery", "InterpreterSelectQueryAnalyzer")

def is_cold_write(rec):
    """判断记录是否为"首次建计划"的冷查询。

    ``setAst``/``setPlan``/``normalizedAST`` 都表示这条查询在写缓存，而
    不是复用缓存，因此可作为批次切分时的冷写锚点。
    """
    return any(s in rec["stages"] for s in ("setAst", "setPlan", "normalizedAST"))

def _reuse_plan_is_real_select(st):
    """only_plan_cache / query_only_plan_cache 中 "reuse query plan" 是否为真 SELECT。

    真正的 SELECT 在复用计划后必须重建执行流水线: "buildQueryPipeline" 出现在
    "reuse query plan" 之后且耗时 > 0us。仅出现 "reuse query plan"、无 buildQueryPipeline
    或 0us 的语句只是杂散日志(缓存命中的空壳), 不应计入 SELECT。
    """
    keys = list(st.keys())
    try:
        i_plan = keys.index("reuse query plan")
        i_pipe = keys.index("buildQueryPipeline")
    except ValueError:
        return False
    return i_pipe > i_plan and st.get("buildQueryPipeline", 0) > 0

def is_select(rec):
    """判断一条日志记录是否对应真正的 SELECT（而非 SET/DROP 等管理语句）。

    优先看 Interpreter 组件前缀；没有前缀时退化为看复用阶段，并用
    ``_reuse_plan_is_real_select`` 排除"只复用了计划但没建流水线"的空壳。
    """
    if rec["comps"] and any(m in rec["comps"] for m in SELECT_COMP_MARKERS):
        return True
    st = rec["stages"]
    if "reuse query plan" in st:
        # 无 Interpreter 前缀时靠 reuse* 判定: result_only_plan_cache 等场景下
        # "reuse query plan" 后必须跟着非 0us 的 buildQueryPipeline, 否则排除非 SELECT。
        return _reuse_plan_is_real_select(st)
    return any(s in st for s in ("reuse ast", "reuse query result"))


def sorted_entries(qlist, queries):
    """按时间排序的日志条目 [(ts_us, qid, rec), ...]，两种切分方式共用。"""
    entries = [(queries[qid]["ts_us"], qid, queries[qid]) for qid in qlist]
    entries.sort(key=lambda e: e[0])
    return entries


# ---- SET 簇切分（新"每表一次预热"方式的首选切分） ----
# client.py 每个 searcher 格子开始前都会连发一组会话级 SET（实测固定 10 条），
# 日志里表现为一簇连续管理记录；预热格子与旧表遗留格子都排在最前方，
# 取末尾与结果 CSV 行数等量的格子即可对齐。阈值取 3：单条杂散管理语句
# (如偶发 SET) 不应被当成格边界，真格边界至少有一整组 SET。
MIN_SET_CLUSTER = 3

def is_manage(rec):
    """管理语句(SET/DROP 等)：没有 Interpreter 前缀、也没有任何 reuse* 阶段。"""
    return not is_select(rec)

def cut_batches_cells(entries, min_cluster=MIN_SET_CLUSTER):
    """按"SET 簇"把日志切成格子：返回 [ [entry,...], ... ]（时间序）。

    一个格子 = 一簇连续管理记录(>= min_cluster 条) + 直到下一簇之前的全部查询。
    与冷锚模板不同，这里不要求每批开头出现写缓存冷查询，因此每张表只预热一次
    的新预热方式（格子头部计划缓存可能直接命中，无冷写）也能正确切分。
    纯管理记录、不含任何 SELECT 的格子（如会话关闭后的尾部 SET）直接丢弃。
    """
    n = len(entries)
    manage = [is_manage(e[2]) for e in entries]
    bounds = []                      # 每簇 SET 的起始下标
    i = 0
    while i < n:
        if manage[i]:
            j = i
            while j < n and manage[j]:
                j += 1
            if j - i >= min_cluster:
                bounds.append(i)
            i = j
        else:
            i += 1
    if not bounds:
        return []
    cells = []
    if bounds[0] > 0:
        cells.append(entries[:bounds[0]])        # 首簇之前的前导干扰
    for idx, b in enumerate(bounds):
        end = bounds[idx + 1] if idx + 1 < len(bounds) else n
        cells.append(entries[b:end])
    return [c for c in cells if any(not is_manage(e[2]) for e in c)]


# ---- 格子 -> 结果 CSV 行 的对齐 ----
# 只按"取末尾 N 格"对齐并不可靠：日志开头可能带预热/杂散格，结尾也可能多出
# 一个残缺格(测试被中断/提前退出)，格子数不整除行数时整段会错位。
# 这里用每个 profile 在日志里的**缓存标记签名**做滑动窗口匹配：
#   off                -> (setAst=0, normalizedAST=0, reuse_result=0)
#   query_off          -> (0, 0, 1)
#   plan_cache/cast    -> (1, 0, 0)
#   only_plan_cache/cast -> (0, 1, 0)
#   query_plan_cache/cast-> (1, 0, 1)
#   query_only_plan_*    -> (0, 1, 1)
# 同分时取更靠后的窗口（日志里若含多轮运行，CSV 行对应最新一轮）。
def _profile_expected_sig(prof):
    """由 profile 规范名推出该批在日志里应出现的缓存标记签名。"""
    q = prof.startswith("query_")
    base = prof[len("query_"):] if q else prof
    return (1 if base.startswith("plan_") else 0,
            1 if base.startswith("only_plan_") else 0,
            1 if q else 0)


def _cell_actual_sig(cell):
    """统计一个格子内 SELECT 实际出现的缓存标记签名。"""
    has_set = has_norm = has_result = 0
    for _ts, _qid, rec in cell:
        if not is_select(rec):
            continue
        st = rec["stages"]
        if "setAst" in st or "setPlan" in st:
            has_set = 1
        if "normalizedAST" in st:
            has_norm = 1
        if "reuse query result" in st:
            has_result = 1
    return (has_set, has_norm, has_result)


def _sig_match(a, b):
    """签名匹配度：3 个布尔项中相同项的数量。"""
    return sum(1 for x, y in zip(a, b) if x == y)


def _csv_ts_us(value):
    """把结果 CSV 的 ``YYYY-MM-DD HH:MM:SS`` 转成与 line_ts_us 同量纲的整数微秒。"""
    m = re.match(r"(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})",
                 (value or "").strip())
    if not m:
        return None
    y, mo, d, hh, mm, ss = (int(x) for x in m.groups())
    return (((y * 10000 + mo * 100 + d) * 86400000000) +
            ((hh * 3600 + mm * 60 + ss) * 1000000))


def find_rotated_logs(log_path, limit=3):
    """返回同目录下最近的若干轮转日志(新->旧)，用于活动日志不足以对齐时补读。"""
    import glob
    files = [p for p in glob.glob(log_path + ".*")
             if os.path.isfile(p) and p.endswith(".gz")]
    files.sort(key=os.path.getmtime, reverse=True)
    return files[:max(0, limit)]


def align_cells_to_labels(cells, labels):
    """把 SET 簇格子按"缓存标记签名 + CSV 时间戳"对齐到结果 CSV 行。

    返回 ``(pairs, score, start, max_score, time_err_s)``。
    主判据是签名匹配度；签名同分时用每行 CSV 时间戳与该格最后一查询时间的
    平均偏差(秒)决胜，避免日志里残留多轮运行时选到旧一轮的窗口。
    - 格子数 >= 行数：滑动窗口；
    - 格子数 < 行数：日志被截断/滚动，在标签里寻找对应的连续子序列。
    """
    if not cells or not labels:
        return [], 0, 0, 0, 0
    exp = [_profile_expected_sig(lab["profile"]) for lab in labels]
    # 每个格子的签名只算一次(格子里可能有十万级查询)，避免滑动窗口重复扫描。
    cell_sigs = [_cell_actual_sig(c) for c in cells]

    def _window_key(start, n):
        """(签名匹配度, -平均时间偏差秒)；越大越好。"""
        score = 0
        err_sum = 0
        err_n = 0
        for i in range(n):
            cell = cells[start + i]
            score += _sig_match(cell_sigs[start + i], exp[i])
            t = labels[i].get("ts_us")
            if t is not None and cell:
                diff = abs(cell[-1][0] - t) // 1000000
                err_sum += min(diff, 86400)
                err_n += 1
        return score, (err_sum / err_n if err_n else 0.0)

    if len(cells) >= len(labels):
        best_key, best_start = None, 0
        for s in range(len(cells) - len(labels) + 1):
            key = _window_key(s, len(labels))
            if best_key is None or key >= best_key:   # 同分取更靠后的窗口
                best_key, best_start = key, s
        score, time_err = best_key
        window = cells[best_start:best_start + len(labels)]
        pairs = [(lab, [qid for (_t, qid, _r) in c])
                 for lab, c in zip(labels, window)]
        return pairs, score, best_start, len(labels) * 3, time_err

    m = len(cells)
    best_key, best_start = None, 0
    for s in range(len(labels) - m + 1):
        # 截断场景下签名/时间都用标签窗口 s..s+m
        score = sum(_sig_match(cell_sigs[i], exp[s + i]) for i in range(m))
        err_sum, err_n = 0, 0
        for i in range(m):
            t = labels[s + i].get("ts_us")
            if t is not None and cells[i]:
                err_sum += min(abs(cells[i][-1][0] - t) // 1000000, 86400)
                err_n += 1
        key = (score, -(err_sum / err_n if err_n else 0.0))
        if best_key is None or key > best_key:
            best_key, best_start = key, s
    score, neg_err = best_key
    labs = labels[best_start:best_start + m]
    pairs = [(lab, [qid for (_t, qid, _r) in c])
             for lab, c in zip(labs, cells)]
    return pairs, score, best_start, m * 3, -neg_err


def cut_batches_b1(qlist, queries, sql_types, db="myscale"):
    """兜底切分（sh 每轮重放 SET、SET 簇不再是格边界时）：冷锚模板，
    用日志阶段锚点切出 len(sql_types)*6 个批次。

    批次严格按 sh 脚本主循环顺序产生：
        外层 sql_type(5 个) -> 内层 SETTINGS_GROUPS(6 个)，共 30 批。
    每个 sql_type 内都是相同的固定 6 组模板(与 clickhouse-benchmark.sh
    SETTINGS_GROUPS 顺序一致)：
        组1 plan_cache:       首次 = 写缓存冷查询(含 setAst)，其后全为 reuse ast 模板
        组2 off:              build query plan + buildQueryPipeline(无缓存)
        组3 only_plan_cache:  首次 = 写缓存冷查询(含 normalizedAST)，其后 reuse plan 模板
        组4 query_off:        同 off + 增加 reuse query result
        组5 query_plan_cache: setAst + reuse query result
        组6 query_only_plan_cache: normalizedAST + reuse query result
    因此每个 sql_type 恰好有 4 个"写计划缓存冷查询"锚点
    (2 个含 setAst + 2 个含 normalizedAST)，交替顺序为
    [setAst, normalizedAST, setAst, normalizedAST]，正好每 4 个冷锚归 1 个 sql_type。
    plan_cache 被安排在每组最前: 它的批首是写缓存冷查询(setAst)，是日志里最直观
    的强锚点, 即使测试开始前有一段作废/干扰日志, 也能用第一个冷锚精确锁定测试起点,
    不会像 off 那样(无任何缓存标记)难以和前面的普通查询区分。
    off / query_off(10 批)不写缓存，其批首取所在组"管理语句簇后紧跟 SELECT"的簇首。

    返回 [ (profile, sql_type, [query...]) ]，顺序与脚本/结果 CSV 完全一致
    (sql_type 外层、profile 内层)。
    """
    # 第一次遍历：按时间收集条目，标记写缓存冷查询 / 管理语句 / 真 SELECT。
    entries = sorted_entries(qlist, queries)          # (ts, qid, rec)

    cold_xs = []                      # 写缓存冷查询: (ts, has_setAst)
    for ts, qid, rec in entries:
        if is_cold_write(rec):
            cold_xs.append((ts, "setAst" in rec["stages"]))

    # 滑窗模板对齐: 每组 sql_type 的 4 个写缓存冷写严格交替
    #   [setAst, normalizedAST, setAst, normalizedAST]
    # (plan_cache/query_plan_cache 用 setAst, only/query_only 用 normalizedAST)。
    # 日志最开头可能存在测试前作废的干扰写缓存, 使 4 冷锚序列整体前移一个,
    # 导致各 profile 对号错位。这里滑动找出使"最多连续组严格匹配模板"的起点,
    # 丢弃 start 之前的干扰冷锚, 得到严格对齐的正式 colds。
    cold_profiles = DB_COLD_PROFILES.get(db, DB_COLD_PROFILES["myscale"])
    per_type = len(cold_profiles)                  # 每个 sql_type 的冷锚数 (8)
    template = tuple(p[1] for p in cold_profiles)  # setAst / normalizedAST 交替模式
    best = (0, 0)                                  # (最多匹配组数, 起点下标)
    for st_ in range(len(cold_xs)):
        rem = cold_xs[st_:]
        groups = len(rem) // per_type
        if groups < 1:
            break
        matched = 0
        for k in range(groups):
            if any(rem[k * per_type + j][1] != template[j] for j in range(per_type)):
                break
            matched = k + 1
        if matched > best[0]:
            best = (matched, st_)
    colds = cold_xs[best[1]: best[1] + best[0] * per_type]

    # ---- 基于查询特征的批首锚点 (不猜时间) ----
    # 只有 query_off / query_plan_cache / query_only_plan_cache 开了结果缓存,
    # 它们的查询才会含 "reuse query result"。
    # 只有 off 同时关闭计划/结果缓存, 它的查询是"无任何缓存标记"的普通 SELECT。
    # 只有 plan_cache/query_plan_cache 用 setAst; only/query_only 用 normalizedAST。
    starts = [e[0] for e in entries]
    n = len(entries)

    def _has_plan_reuse_or_cold(rec):
        """批次头判据：该记录要么在建计划缓存，要么复用了计划缓存。"""
        if is_cold_write(rec):
            return True           # setAst/normalizedAST/setPlan
        return "reuse query plan" in rec["stages"]

    def _plain_select(rec):
        """off 组普通 SELECT: 真 SELECT 且不含任何缓存阶段(reuse*/setAst/setPlan/
        normalizedAST)。off 是六组里唯一"无任何缓存标记"的组, 据此可唯一锁定其起点。"""
        if not is_select(rec):
            return False
        st = rec["stages"]
        return not any(s in st for s in ("setAst", "setPlan", "normalizedAST",
                                         "reuse ast", "reuse query plan",
                                         "reuse query result"))

    n_groups = len(colds) // per_type
    plan = []                         # (ts, profile, sql_type)
    for g in range(n_groups):
        g8 = colds[g * per_type:(g + 1) * per_type]
        if len(g8) < per_type:
            continue
        anchors = [x[0] for x in g8]
        sql = sql_types[g] if g < len(sql_types) else f"sql_{g}"

        # off 批首: 第一个冷锚(plan_cache)与第二个冷锚之间唯一的普通 SELECT 组。
        off_head = anchors[0]
        j = bisect_left(starts, anchors[0])
        while j < n and starts[j] < anchors[1]:
            if _plain_select(entries[j][2]):
                off_head = entries[j][0]
                break
            j += 1

        # query_off 批首 = 第 5 个冷锚(query_plan_cache)与第 6 个冷锚之间
        # 第一条 "reuse query result"; 再从该处回溯纳入前导结果未命中/SET。
        first_reuse = -1
        j = bisect_left(starts, anchors[4])
        while j < n and starts[j] < anchors[5]:
            if "reuse query result" in entries[j][2]["stages"]:
                first_reuse = j
                break
            j += 1
        if first_reuse < 0:
            qoff_head = (anchors[4] + anchors[5]) / 2.0   # 兜底: 取窗口中点
        else:
            k = first_reuse
            while k - 1 >= 0 and starts[k - 1] > anchors[4]:
                rprev = entries[k - 1][2]
                if _has_plan_reuse_or_cold(rprev):
                    break
                if "reuse query result" in rprev["stages"]:
                    break
                k -= 1
            qoff_head = entries[k][0]

        plan.append((off_head, "off", sql))
        plan.append((qoff_head, "query_off", sql))
        for idx, (prof, _is_set_ast) in enumerate(cold_profiles):
            plan.append((anchors[idx], prof, sql))

    # 按时间排序 = 脚本循环顺序(sql_type 外层、profile 内层)。
    plan.sort(key=lambda x: x[0])
    heads = [p for p, _, _ in plan]
    e_times = [e[0] for e in entries]
    batches = []
    for i in range(len(heads)):
        lo = heads[i]
        hi = heads[i + 1] if i + 1 < len(heads) else float("inf")
        a = bisect_left(e_times, lo)
        b = bisect_left(e_times, hi)
        batches.append(entries[a:b])
    # 装配 profile/sql_type：按已经排好序的 (ts, profile, sql_type) 直接对应。
    out = []
    for (_, prof, sql), seg in zip(plan, batches):
        out.append((prof, sql, [e[1] for e in seg]))
    return out


# client.py 写的结果 CSV 没有 settings_profile 列, 但缓存参数列等价地编码了
# profile: use_query_plan_cache / vector_query_plan_cache 取 0=off, 1=plan_cache,
# 2=only_plan_cache; use_query_cache=1 再加 "query_" 前缀(query_* 三组)。
CACHE_MODE_TO_PROFILE = {0: "off", 1: "plan_cache", 2: "only_plan_cache"}

def _canon_profile(db, row):
    """把一行结果 CSV 翻译成 PROFILE_ORDER 的规范 profile 名。

    有 settings_profile 列(sh 结果)时按 PROFILE_NAME_MAP 反查;
    否则(client.py 结果)按缓存参数列推导。推不出时返回 ""(该行跳过)。
    """
    prof = (row.get("settings_profile") or "").strip()
    if prof:
        inv = {v: k for k, v in (PROFILE_NAME_MAP.get(db) or {}).items()}
        return inv.get(prof, prof)
    mode = None
    for col in ("use_query_plan_cache", "vector_query_plan_cache"):
        v = (row.get(col) or "").strip()
        if v:
            try:
                mode = int(float(v))
            except ValueError:
                mode = None
            break
    if mode not in CACHE_MODE_TO_PROFILE:
        return ""
    prof = CACHE_MODE_TO_PROFILE[mode]
    try:
        qcache = int(float((row.get("use_query_cache") or "0").strip() or 0))
    except ValueError:
        qcache = 0
    return "query_" + prof if qcache else prof

def load_result_rows(db, csv_path):
    """按**行序**(= 执行顺序)返回结果 CSV 数据行的标签列表。

    每行 -> {"profile"(规范名), "sql_type", "rps", "concurrency", "row_count"}。
    client.py 按执行顺序逐行追加, 因此行序与日志里的格子(SET 簇)顺序一致,
    调用方用末尾 N 行与日志末尾 N 个格子对齐; 预热不产生结果行, 天然错位在前方。
    """
    out = []
    if not os.path.exists(csv_path):
        return out
    with open(csv_path, "r", encoding="utf-8", errors="replace") as f:
        rows = [r for r in csv.DictReader(f)]
    for row in rows:
        prof = _canon_profile(db, row)
        sql = (row.get("sql_type") or "").strip()
        if not prof or not sql:
            continue
        try:
            qps = float(row.get("rps", 0) or row.get("qps_avg", 0) or 0)
        except (TypeError, ValueError):
            qps = 0.0
        if qps <= 0:
            try:
                qps = float(row.get("run_1", 0) or 0)
            except (TypeError, ValueError):
                qps = 0.0
        out.append({"profile": prof, "sql_type": sql, "rps": qps,
                    "concurrency": row.get("concurrency", "") or row.get("parallel", ""),
                    "row_count": row.get("row_count", ""),
                    "ts_us": _csv_ts_us(row.get("timestamp"))})
    return out


def _ms(us):
    """微秒转毫秒；None 原样返回（保持表格里的"-"语义）。"""
    return None if us is None else us / 1000.0


def fmt(v, nd=3):
    """按小数位格式化数值；None 显示为 ``-``，便于对齐表格。

    阶段列以 ms 计, 但有些阶段(如 build query plan)只有亚微秒量级(0.1us =
    0.0001ms), 固定 4 位小数会显示成 0.0000 像丢了值; 这里对非零小值自动
    增加小数位(最多 8 位), 保证至少保留两位有效数字。
    """
    if v is None:
        return "-"
    if v != 0:
        av = abs(v)
        while nd < 8 and av < 10 ** (-nd) * 10:   # 首位有效数字后留一位
            nd += 1
    return f"{v:.{nd}f}"


def _trimmed_avg_us(vals):
    """阶段耗时(us)汇总：去掉最大值与最小值后取平均。
    仅 1 个值 -> 直接取该值；0 个值 -> None。
    仅 2 个值(去两端后为空) -> 回退为两者平均。
    """
    if not vals:
        return None
    vs = sorted(vals)
    if len(vs) == 1:
        return vs[0]
    if len(vs) == 2:
        return (vs[0] + vs[1]) / 2.0
    inner = vs[1:-1]
    return sum(inner) / float(len(inner))


def summarize(qslice):
    """统计一个批次。

    只统计真正的 SELECT 查询(排除 SET/DROP 管理语句)，各阶段耗时去掉最大值与
    最小值后取平均(ms)；
    并统计缓存命中/未命中次数：
      - 结果缓存命中   -> 含 "reuse query result" 的查询数；
      - 计划缓存未命中 -> 含 setAst/setPlan/normalizedAST(写计划缓存) 的查询数；
      - 结果缓存未命中 -> 其余真正执行的查询数(不含结果命中、不含写缓存)。
    """
    if not qslice:
        return None
    selects = [q for q in qslice if is_select(q)]

    prox = OrderedDict((c, []) for c in STAGE_COLS)
    for rec in selects:
        for raw, col in STAGE_MAP.items():
            if raw in rec["stages"]:
                prox[col].append(rec["stages"][raw])
    stage_ms = {c: _ms(_trimmed_avg_us(v)) for c, v in prox.items()}

    result_hit = sum(1 for q in selects if "reuse query result" in q["stages"])
    plan_miss = sum(1 for q in selects if is_cold_write(q))
    # 冷写缓存的那条语句(计划缓存 miss)同时就是结果缓存 miss, 二者是同一句。
    # 因此 result_miss 不应再减去 plan_miss, 直接 = select_n - result_hit。
    result_miss = len(selects) - result_hit
    return {
        "stage_ms": stage_ms,
        "select_n": len(selects),
        "result_hit": result_hit,
        "result_miss": result_miss,
        "plan_miss": plan_miss,
    }


def pick_latest_result(db):
    """在 RESULTS_DIR 下挑选该数据库"最新"的结果文件(按修改时间, 含 .bak 备份)。
    找不到则回退到基础结果文件名。
    """
    import glob
    base = DB_RESULT_PREFIX[db]
    pat = os.path.join(RESULTS_DIR, base + "*")
    files = [p for p in glob.glob(pat) if os.path.isfile(p)]
    if not files:
        fallback = os.path.join(RESULTS_DIR, base)
        return fallback if os.path.exists(fallback) else None
    files.sort(key=lambda p: os.path.getmtime(p), reverse=True)
    return files[0]


def read_result_meta(csv_path):
    """从结果 CSV 末行读取 (engine, table_name)。

    CSV 会累积多张表/多轮运行；日志没有时间列时对应的是**最新一次运行**，即
    CSV 的末行（最后 30 行）所在的那张表，而不是首行。读取失败时返回 (None, None)。
    """
    if not os.path.exists(csv_path):
        return (None, None)
    try:
        with open(csv_path, "r", encoding="utf-8", errors="replace") as f:
            rows = [r for r in csv.DictReader(f)]
        last = rows[-1]
        return ((last.get("engine") or "").strip() or None,
                (last.get("table_name") or "").strip() or None)
    except Exception:
        pass
    return (None, None)


def _render(rows, header):
    """把二维表渲染成等宽文本：先按列求最大宽度，再逐行左对齐拼接。

    纯文本输出便于直接贴进报告或 diff；不依赖第三方表格库。
    """
    width = [len(h) for h in header]
    for row in rows:
        for c in range(len(header)):
            width[c] = max(width[c], len(str(row[c])))

    def fmtline(vals):
        """按预计算列宽把一行单元格左对齐，用 `` | `` 分隔。"""
        return " | ".join(str(v).ljust(width[i]) for i, v in enumerate(vals))

    lines = [fmtline(header)]
    lines.append("-+-".join("-" * w for w in width))
    for r in rows:
        lines.append(fmtline(r))
    return "\n".join(lines)


def parse_new_log(log_paths):
    """解析新版"一行一条 SQL"的 executeQuery 耗时日志。

    新格式在阶段前带一段 SQL 文本：``executeQuery: SQL=SELECT DIS;build ast:...;``。
    这里先剥掉 ``SQL=...;`` 前缀并据此区分 SET / SELECT, 再解析各阶段耗时。

    返回 ``(records, has_multi)``：
      records   OrderedDict[qid] = {"ts_us", "sql", "kind"(set/select), "stages"}
      has_multi 是否存在分号分隔阶段的行（用于区分新旧格式）。
    旧日志没有 ``SQL=`` 前缀时按 SELECT 处理，保持兼容。
    """
    if isinstance(log_paths, str):
        log_paths = [log_paths]
    records = OrderedDict()
    has_multi = False
    pending_ann = {}   # qid -> us; 近似最近邻日志可能出现在 executeQuery 行之前
    for path in log_paths:
        if not os.path.exists(path):
            continue
        for line in _iter_log_lines(path):
            m = NEW_EXEC_RE.match(line)
            if not m:
                continue
            msg = m.group(11)
            if m.group(10) != "executeQuery":
                # 非 executeQuery 行: 目前只关心近似最近邻耗时日志点。
                ann = ANN_RE.search(msg)
                if ann:
                    qid = m.group(9)
                    us = float(ann.group(1))
                    rec = records.get(qid)
                    if rec is not None:
                        rec["stages"][_intern(ANN_STAGE)] = us
                    else:
                        pending_ann[qid] = us
                continue
            sql_text = ""
            if msg.startswith("SQL="):
                idx = msg.find(";")
                if idx >= 0:
                    sql_text = msg[4:idx].strip()
                    msg = msg[idx + 1:]
                else:
                    sql_text = msg[4:].strip()
                    msg = ""
            else:
                # 新版 CK 等构建不带 "SQL=" 前缀, 直接把截断的 SQL 片段写在最前面:
                #   executeQuery: SET param_;build ast:72us;...
                #   executeQuery: SELECT id,;build ast:162us;...
                # 第一段若不是 "阶段:xxus" 而是 SQL 关键字开头, 就当作 SQL 文本剥掉。
                idx = msg.find(";")
                if idx > 0:
                    head = msg[:idx].strip()
                    if head and not NEW_PAIR_RE.match(head) and \
                            head.upper().startswith(SQL_KEYWORDS):
                        sql_text = head
                        msg = msg[idx + 1:]
            sql_upper = sql_text.upper()
            if sql_upper.startswith("SET "):
                kind = "set"
            else:
                # SELECT 以及旧格式(无 SQL 前缀) 都归入 select
                kind = "select"
            pairs = NEW_PAIR_RE.findall(msg)
            if not pairs and not sql_text:
                continue
            # 旧格式一行只有一个 "阶段:值us"，不会出现分号分隔；新版一行内必然
            # 用 ';' 串联多个阶段 (即使某条只有 1 个阶段也以 ';' 结尾)。
            if ";" in msg:
                has_multi = True
            qid = m.group(9)
            rec = records.get(qid)
            if rec is None:
                rec = records[qid] = {"ts_us": line_ts_us(m.groups()[:7]),
                                      "sql": sql_text, "kind": kind, "stages": {}}
            for name, us in pairs:
                rec["stages"][_intern(name.strip())] = float(us)
    # executeQuery 行后到时补挂近似最近邻阶段 (ANN 行通常先于 executeQuery 出现)。
    for qid, us in pending_ann.items():
        rec = records.get(qid)
        if rec is not None:
            rec["stages"][_intern(ANN_STAGE)] = us
    return records, has_multi


# SELECT 的判定标记: 计划未命中 -> build query plan; 计划命中 -> reuse query plan;
# 结果缓存命中/查询树命中 -> reuse query result / reuse query tree。
# prepare 里的 SET param_* 只做 build ast/query tree + execute, 不会出现这些阶段。
PLAN_STAGES = ("before build query plan", "build query plan", "reuse query plan",
               "reuse query result", "reuse query tree")


def classify_without_sql(records, plan_mode):
    """日志没有 SQL 文本时, 用阶段特征把 SET 与 SELECT 分开。

    MS 新版本的日志会带 ``SQL=...`` 前缀, 可以直接按文本分类; CK 等构建只
    输出阶段, 无法从文本区分。prepare 模式下 SET 和 SELECT 严格 1:1 交替执行,
    且两者的阶段集合有明确差异: SET 没有计划阶段, SELECT 一定有
    build/reuse query plan 之一。因此对"无 SQL 文本"的记录按该特征归类,
    避免把 SET 和 SELECT 的耗时混在一起做平均。

    只在 plan_mode=prepare 时生效; raw 模式全是 SELECT, 不做改动。
    """
    if plan_mode != "prepare":
        return
    for rec in records.values():
        if rec.get("sql"):
            continue
        if not any(s in rec["stages"] for s in PLAN_STAGES):
            rec["kind"] = "set"


def summarize_new(records):
    """按 SET / SELECT 两类分别汇总。

    返回 ``(counts, stages)``：
      counts = {"set": n_set, "select": n_select}
      stages[name] = [set_n, set_sum_us, select_n, select_sum_us]

    某个阶段在一类命令里没出现时, 该类贡献按 0 计, 因此该类加权平均 =
    sum_us / 该类命令总数; 输出值 = SET 加权平均 + SELECT 加权平均。
    """
    counts = {"set": 0, "select": 0}
    stages = OrderedDict()
    for rec in records.values():
        kind = rec.get("kind", "select")
        counts[kind] = counts.get(kind, 0) + 1
        for name, us in rec["stages"].items():
            e = stages.get(name)
            if e is None:
                e = stages[name] = [0, 0.0, 0, 0.0]
            if kind == "set":
                e[0] += 1
                e[1] += us
            else:
                e[2] += 1
                e[3] += us
    return counts, stages


def _stage_total_ms(entry, set_n, select_n):
    """一个阶段的总耗时(ms) = SET 加权平均 + SELECT 加权平均。"""
    _, set_sum, _, select_sum = entry
    total_us = 0.0
    if set_n:
        total_us += set_sum / set_n
    if select_n:
        total_us += select_sum / select_n
    return total_us / 1000.0


def _stage_col(name):
    """阶段名转 CSV 列名: 空格/符号换成下划线，避免表头出现空白。"""
    key = re.sub(r"[^0-9A-Za-z_]+", "_", name.strip()).strip("_")
    return key or "stage"


def run_new_report(db, args, records, log_path):
    """新版一行式日志的输出: 写两张 CSV（每段一行 + 每阶段一行）。

    SET / SELECT 分开计数; 每个阶段的值 = SET 加权平均 + SELECT 加权平均(ms)。
    """
    classify_without_sql(records, args.plan_mode or "")
    counts, stages = summarize_new(records)
    set_n, select_n = counts["set"], counts["select"]
    total = set_n + select_n
    stage_items = list(stages.items())

    meta = [db, args.cache_level or "not_recorded", args.table or "",
            args.sql_type or "", args.plan_mode or "", set_n, select_n, total]
    meta_cols = ["engine", "cache_level", "table_name", "sql_type", "plan_mode",
                 "set_queries", "select_queries", "total_queries"]

    out_path = args.out or os.path.join(RESULTS_DIR, f"{db}-log-analysis.csv")
    out_dir = os.path.dirname(os.path.abspath(out_path))
    os.makedirs(out_dir, exist_ok=True)
    stem, ext = os.path.splitext(out_path)
    detail_path = f"{stem}.stages{ext or '.csv'}"

    # 主表: 每段一行, 每个阶段一列 (SET 加权平均 + SELECT 加权平均)
    header = list(meta_cols)
    for name, _ in stage_items:
        header.append(f"{_stage_col(name)}_weighted_ms")
    row = list(meta)
    for name, entry in stage_items:
        row.append(round(_stage_total_ms(entry, set_n, select_n), 6))

    with open(out_path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerow([str(x) for x in row])

    # 明细表: 每阶段一行, 给出 SET / SELECT 各自的加权平均与合计
    detail_header = ["engine", "cache_level", "table_name", "sql_type", "plan_mode",
                     "stage", "set_queries", "select_queries",
                     "set_weighted_us", "select_weighted_us", "weighted_avg_us"]
    detail_rows = []
    for name, (set_c, set_sum, sel_c, sel_sum) in stage_items:
        set_w = (set_sum / set_n) if set_n else 0.0
        sel_w = (sel_sum / select_n) if select_n else 0.0
        detail_rows.append([
            db, args.cache_level or "not_recorded", args.table or "",
            args.sql_type or "", args.plan_mode or "", name,
            set_n, select_n, round(set_w, 3), round(sel_w, 3),
            round(set_w + sel_w, 3),
        ])
    with open(detail_path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(detail_header)
        for r in detail_rows:
            w.writerow([str(x) for x in r])

    print(f"log: {log_path}", file=sys.stderr)
    print(f"  + 新版一行式日志: SET={set_n}, SELECT={select_n}, {len(stage_items)} 个阶段",
          file=sys.stderr)
    if abs(set_n - select_n) > 1:
        print("  + (warn) SET 与 SELECT 数量不一致, 请检查 prepare 文件或统计窗口",
              file=sys.stderr)
    print("\n" + _render([row], header), file=sys.stdout)
    print(f"\n[OK] 主表: {out_path}", file=sys.stderr)
    print(f"[OK] 明细: {detail_path}", file=sys.stderr)
    return 0


def _write_csv(path, header, rows):
    """写 CSV：字段统一转字符串；调用方保证建好目录。"""
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        for r in rows:
            w.writerow([str(x) for x in r])


def _read_manifest(path):
    """读取 myscale-benchmark.sh 写的 manifest.tsv。

    每行: 表名<TAB>sql_type<TAB>plan_mode<TAB>row_count<TAB>切片路径[<TAB>并发]。
    并发是后加的第 6 列, 旧 manifest 没有该列时按空串处理。
    同一组多轮会重复登记同一路径, 这里按 5 元组去重。
    """
    entries = []
    seen = set()
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) < 5:
                continue
            table, sql_type, plan_mode, count, slice_path = parts[:5]
            concurrency = parts[5] if len(parts) > 5 else ""
            if not slice_path:
                continue
            key = (table, sql_type, plan_mode, count, slice_path)
            if key in seen:
                continue
            seen.add(key)
            entries.append({"table": table, "sql_type": sql_type,
                            "plan_mode": plan_mode, "row_count": count,
                            "concurrency": concurrency, "path": slice_path})
    return entries


def run_manifest_report(db, args):
    """按 manifest 汇总: 每张表只写两个 CSV (单次汇总 + 详情汇总)。

    * 单次汇总 (<engine>-<cache_level>-<表>-log-analysis.csv):
        每个切片一行, 列为元数据 + 各阶段的出现次数/加权平均 ms;
    * 详情汇总 (...-log-analysis.stages.csv):
        每个切片 × 每个阶段一行, 含 count/weight/sum_us/avg_us/weighted_avg_us。
    切片由 myscale-benchmark.sh 按 (表, sql_type, plan_mode, row_count, concurrency)
    生成, 因此同一张表的多个形态/模式/条数/并发会合并到同一个文件里, 不再每个组合
    一对文件。
    """
    entries = _read_manifest(args.manifest)
    if not entries:
        print(f"未从 manifest 读到任何切片: {args.manifest}", file=sys.stderr)
        return 1

    out_dir = args.out_dir or RESULTS_DIR
    os.makedirs(out_dir, exist_ok=True)
    cache_level = args.cache_level or "not_recorded"

    segments = []
    for e in entries:
        if not os.path.exists(e["path"]):
            print(f"  (skip) 切片不存在: {e['path']}", file=sys.stderr)
            continue
        records, _ = parse_new_log(e["path"])
        if not records:
            print(f"  (skip) 切片里没有新版 executeQuery 记录: {e['path']}", file=sys.stderr)
            continue
        classify_without_sql(records, e.get("plan_mode", ""))
        counts, stages = summarize_new(records)
        segments.append({**e, "set": counts["set"], "select": counts["select"],
                         "stages": stages})
    if not segments:
        print("没有可分析的有效切片", file=sys.stderr)
        return 1

    # 按表分组; 表内按 sql_type/plan_mode/row_count 排序, 输出稳定
    by_table = OrderedDict()
    for s in segments:
        by_table.setdefault(s["table"], []).append(s)

    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    for table, segs in by_table.items():
        # 并发在最外层, 输出也按 并发 -> sql_type -> plan_mode -> 条数 排序
        segs.sort(key=lambda x: (int(x["concurrency"]) if str(x["concurrency"]).isdigit() else -1,
                                 x["sql_type"], x["plan_mode"],
                                 int(x["row_count"]) if str(x["row_count"]).isdigit() else 0,
                                 x["path"]))
        # 阶段列取并集 (首次出现顺序), 保证同一文件内所有行共用一套表头
        stage_names = []
        seen_stage = set()
        for s in segs:
            for name in s["stages"]:
                if name not in seen_stage:
                    seen_stage.add(name)
                    stage_names.append(name)

        main_header = ["engine", "cache_level", "table_name", "sql_type", "plan_mode",
                       "row_count", "concurrency", "set_queries", "select_queries",
                       "total_queries"]
        for name in stage_names:
            main_header.append(f"{_stage_col(name)}_weighted_ms")
        main_header.append("timestamp")

        detail_header = ["engine", "cache_level", "table_name", "sql_type", "plan_mode",
                         "row_count", "concurrency", "stage", "set_queries", "select_queries",
                         "set_weighted_us", "select_weighted_us", "weighted_avg_us"]

        main_rows, detail_rows = [], []
        for s in segs:
            set_n, select_n = s["set"], s["select"]
            total = set_n + select_n
            row = [db, cache_level, table, s["sql_type"], s["plan_mode"],
                   s["row_count"], s["concurrency"], set_n, select_n, total]
            for name in stage_names:
                entry = s["stages"].get(name, [0, 0.0, 0, 0.0])
                row.append(round(_stage_total_ms(entry, set_n, select_n), 6))
            row.append(ts)
            main_rows.append(row)
            for name, (set_c, set_sum, sel_c, sel_sum) in s["stages"].items():
                set_w = (set_sum / set_n) if set_n else 0.0
                sel_w = (sel_sum / select_n) if select_n else 0.0
                detail_rows.append([
                    db, cache_level, table, s["sql_type"], s["plan_mode"],
                    s["row_count"], s["concurrency"], name, set_n, select_n,
                    round(set_w, 3), round(sel_w, 3), round(set_w + sel_w, 3),
                ])
            if set_n and select_n and abs(set_n - select_n) > 1:
                print(f"  (warn) {table}/{s['sql_type']}/{s['plan_mode']}: "
                      f"SET={set_n} != SELECT={select_n}", file=sys.stderr)

        main_path = os.path.join(out_dir, f"{db}-{cache_level}-{table}-log-analysis.csv")
        detail_path = f"{os.path.splitext(main_path)[0]}.stages.csv"
        _write_csv(main_path, main_header, main_rows)
        _write_csv(detail_path, detail_header, detail_rows)
        print(f"[OK] {table}: {len(segs)} 段 -> {main_path} + {detail_path}", file=sys.stderr)

    return 0


def run_db(db, args):
    """对单个数据库跑完整流程：选日志/结果 CSV → 切批 → 交叉校验 → 写输出。

    ``args.csv`` 未给出时自动挑选该数据库最新的结果文件；日志与 CSV 的
    批次必须一一对应，因此切批数量默认取 CSV 行数。
    """
    # manifest 模式: 一次汇总该表全部切片, 每张表只输出"单次汇总 + 详情汇总"两个 CSV。
    if getattr(args, "manifest", None):
        return run_manifest_report(db, args)

    # 先探测新版"一行一条 SQL"格式; 命中则走简化路径 (不需要 CSV 切批对齐)。
    log_path = args.log or DB_LOG_PATH[db]
    new_records, has_multi = parse_new_log([log_path])
    if has_multi:
        return run_new_report(db, args, new_records, log_path)

    # 默认取该数据库"最新"结果文件(未显式指定 --csv 时)。
    if args.csv:
        csv_path = os.path.abspath(args.csv)
    else:
        csv_path = pick_latest_result(db)
        if csv_path is None:
            csv_path = os.path.join(RESULTS_DIR, DB_RESULT_PREFIX[db])
        print(f"+ 数据库[{db}] 采用最新结果文件: {csv_path}", file=sys.stderr)

    result_rows = load_result_rows(db, csv_path)
    exp = args.batch or (len(result_rows) if result_rows
                         else len(PROFILE_ORDER) * len(SQL_TYPES))

    engine, table_name = read_result_meta(csv_path)
    if not engine:
        engine = db
    if not table_name:
        table_name = "result"

    log_path = args.log or DB_LOG_PATH[db]
    out_path = args.out or os.path.join(
        RESULTS_DIR, f"{engine}-{table_name}-log-analysis.csv")

    print(f"log: {log_path}", file=sys.stderr)
    queries = parse_log(log_path, keep_raw=args.print_splits)
    print(f"  + 解析到 {len(queries)} 条查询执行", file=sys.stderr)
    qlist = sorted(queries.keys(), key=lambda q: queries[q]["ts_us"])

    # 首选 SET 簇切分: 结果 CSV 行序 = 执行顺序。格子与 CSV 行**按缓存标记签名
    # 做滑动窗口匹配**，而不是简单取"末尾 N 格"——日志开头可能有预热/杂散格，
    # 结尾也可能多出一个被中断的残缺格，直接取末尾会让整段错位。
    labels = result_rows[-exp:] if result_rows else []
    batches = []
    cells = cut_batches_cells(sorted_entries(qlist, queries))

    # 日志滚动/被截断导致格子数不足时，补读最近的轮转日志再对齐。
    # 补读后可能同时存在"上一轮完整运行"和"本轮部分运行"，由签名+时间戳共同判别。
    if labels and len(cells) < len(labels) and args.rotated > 0:
        extra = find_rotated_logs(log_path, args.rotated)
        if extra:
            print(f"  + 活动日志只有 {len(cells)} 格 (< {len(labels)} 批), "
                  f"补读 {len(extra)} 个轮转日志: "
                  f"{', '.join(os.path.basename(p) for p in extra)}", file=sys.stderr)
            parse_log(list(reversed(extra)), keep_raw=args.print_splits, into=queries)
            print(f"  + 补读后共 {len(queries)} 条查询执行", file=sys.stderr)
            qlist = sorted(queries.keys(), key=lambda q: queries[q]["ts_us"])
            cells = cut_batches_cells(sorted_entries(qlist, queries))

    if labels and cells:
        pairs, score, start, max_score, time_err = align_cells_to_labels(cells, labels)
        for lab, qids in pairs:
            batches.append((lab["profile"], lab["sql_type"], qids))
        skipped_head = start
        skipped_tail = len(cells) - (start + len(pairs))
        print(f"  + SET 簇切分: 共 {len(cells)} 格, 匹配窗口={start}.."
              f"{start + len(pairs) - 1} (签名 {score}/{max_score}, "
              f"与 CSV 时间戳平均偏差 {time_err:.0f}s), 跳过前导 "
              f"{skipped_head} 格/尾部 {skipped_tail} 格, 切出 {len(batches)} 个批次",
              file=sys.stderr)
        if score < max_score * 0.6:
            print(f"  + (warn) 批次签名匹配度偏低, 请用 --print-splits 核对切分点",
                  file=sys.stderr)
    if not batches:
        batches = cut_batches_b1(qlist, queries, SQL_TYPES, db)
        print(f"  + 冷锚模板切分出 {len(batches)} 个批次 (期望 {exp})", file=sys.stderr)
    if len(batches) != exp:
        print(f"  + 注意: 实际批次 {len(batches)} 与期望 {exp} 不一致", file=sys.stderr)

    if args.print_splits:
        print_split_points(batches, queries)

    header = ["#", "profile", "sql_type"] + \
             STAGE_COLS + ["select_n", "result_hit_n", "result_miss_n", "plan_miss_n"]
    has_plan_cache = {"plan_cache", "only_plan_cache", "plan_cast", "only_plan_cast",
                      "query_plan_cache", "query_only_plan_cache",
                      "query_plan_cast", "query_only_plan_cast"}
    rows = []
    for bi, (prof, sql, qids) in enumerate(batches):
        if bi >= exp:
            break
        b = [queries[q] for q in qids]
        s = summarize(b)
        if s is None:
            continue

        is_query = prof.startswith("query_")
        prof_name = (PROFILE_NAME_MAP.get(db) or {}).get(prof, prof)
        row = [bi + 1, prof_name, sql]
        row += [fmt(s["stage_ms"][c], 4) for c in STAGE_COLS]
        row += [s["select_n"]]
        row += [s["result_hit"] if is_query else "-"]
        row += [s["result_miss"] if is_query else "-"]
        row += [s["plan_miss"] if prof in has_plan_cache else "-"]
        rows.append(row)

    print("\n" + _render(rows, header), file=sys.stdout)
    print(f"\n[OK] 输出 {len(rows)} 行, 保存: {out_path}", file=sys.stderr)

    if out_path:
        with open(out_path, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(header)
            for r in rows:
                w.writerow([str(x) for x in r])
        print(f"[OK] 已保存({db}): {out_path}", file=sys.stderr)
    return 0


def main():
    """命令行入口：解析参数并对 myscale / clickhouse / both 依次执行分析。"""
    ap = argparse.ArgumentParser(
        description="按批次汇总时序日志, 结合结果 CSV 交叉验证。支持 myscale / clickhouse。")
    ap.add_argument("--db", choices=["myscale", "clickhouse", "both"],
                    default="both", help="要处理的数据\u5e93(both=两个都处理, 默认)")
    ap.add_argument("--log", default=None, help="时序日志路径(缺省=按数据库自动确定)")
    ap.add_argument("--csv", default=None, help="结果 CSV(缺省=该数据库最新结果文件)")
    ap.add_argument("--out", default=None, help="输出 CSV(缺省=结果目录下 含表名 的文件名)")
    ap.add_argument("--batch", type=int, default=None,
                    help="期望批次数(缺省=结果 CSV 行数; 由 run-benchmark-loop 传入本轮新增行数)")
    ap.add_argument("--rotated", type=int, default=3,
                    help="活动日志格子数不足时, 最多补读最近 N 个轮转日志(.gz); 默认 3, 0=不补读")
    ap.add_argument("--print-splits", action="store_true",
                    help="打印每个切分点批次头的完整原始日志行, 供人工核对锚点")
    # 新版"一行一条 SQL"格式: 输出主表/明细表时写入这些元数据列
    ap.add_argument("--cache-level", default="", help="当前缓存档位名 (写入输出 CSV)")
    ap.add_argument("--table", default="", help="表名 (写入输出 CSV)")
    ap.add_argument("--sql-type", default="", help="SQL 形态 (写入输出 CSV)")
    ap.add_argument("--plan-mode", default="", help="raw / prepare (写入输出 CSV)")
    ap.add_argument("--manifest", default=None,
                    help="切片清单 tsv (表/形态/模式/条数/路径); 指定后按表汇总, 每表只写两个 CSV")
    ap.add_argument("--out-dir", default=None,
                    help="manifest 模式的输出目录 (缺省=results/csv)")
    args = ap.parse_args()

    dbs = ["myscale", "clickhouse"] if args.db == "both" else [args.db]
    rc = 0
    for db in dbs:
        print("==== " + db + " ====", file=sys.stderr)
        try:
            rc = run_db(db, args) or rc
        except Exception as e:
            print(f"[ERROR] 处理 {db} 失败: {e}", file=sys.stderr)
            rc = rc or 1
    return rc


if __name__ == "__main__":
    sys.exit(main())