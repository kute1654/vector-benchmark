#!/usr/bin/env python3
"""ClickHouse 批量删除 / 插入 混合负载 (churn), 支持并发。

规则 (每轮每 worker 固定顺序):
  1. 先删除固定数量的 id, 进入待插入数组;
  2. 再按概率从数组里固定数量插回 (只插本轮/之前轮次删过的 id);
  3. 数组为空时不执行插入;
  4. 全部轮次结束后把数组清空 (剩余全部插回), 保证结束时数组为空。

特点:
  * 删除 / 插入都按批量执行 (ClickHouse 批量写入更划算): 每轮每 worker 删除 --del-count 个 id,
    插回 --ins-count 行 (固定值, 不做随机区间), 单条 DELETE / INSERT 最多
    --del-batch / --ins-batch 行;
  * 先删后插: 插入的 id 一定已在表中被删除, 不会产生重复行; 一轮内
    "删除 k 个 + 插回 m 个" 使表行数只在收尾前短暂减少 (k - m), 结束时恢复;
  * 不做任何 SELECT 抽样: 待插回的向量来自本地 HDF5 数据集 (--dataset),
    或者按 id 做种子在本地生成随机向量, 不给服务端增加查询负担;
  * 并发: --concurrency N 时把 id 空间按连续区间切成 N 份, 每个 worker 只操作
    自己的分区, 待插入数组也各自独立, 因此并发下不会删除/插入同一个向量;
  * id 假设稠密 (0..max_id-1), 与基准表上传时的 id 分配一致;
  * 删除可见性: 默认以 --delete-sync 2 下发同步级别 (light -> lightweight_deletes_sync,
    alter -> mutations_sync), 并在每次 DELETE 后用 --verify-delete 查询确认这批 id
    已不可见 (未生效会轮询, 超时 --verify-timeout 报错), 再插回同一 id 不会重复;
  * 排查辅助: --id-log DIR 为每个 worker 记录 "<ts> <step> <op> <id>" (op=del/ins,
    step=0 表示收尾插回); --check-dup 在运行前后统计 rows/uniq_ids 并打印重复 id;
    --wait-mutations 在每次 DELETE 后额外等 system.mutations 清空;
    --verify-insert 在每次 INSERT 后确认这些 id 恰好各一行;
  * --insert-only 只执行插入: 跳过删除与待插入数组, 从 max(id)+1 开始按 worker 分区
    连续分配新 id, 每轮每 worker 插入 --ins-count 行, 表只增不删; 此时 --max-id 表示
    插入起始 id, 其余 --del-* / --insert-prob / --verify-delete 等参数不生效;
  * --restore 时结束后执行 TRUNCATE + RESTORE 恢复备份。

ClickHouse 与 MyScale 的差异 (本脚本已按 CK 处理):
  * 原生协议默认端口 9000 (MyScale 为 9100);
  * DELETE FROM 在 CK 上是 lightweight delete (23.3+), 是否等待由
    lightweight_deletes_sync 决定; 更老的版本可用 --delete-style alter
    (ALTER TABLE ... DELETE, 由 mutations_sync 控制) 或先在服务端打开
    allow_experimental_lightweight_delete;
  * 备份/恢复使用可配置的磁盘名与备份名: 默认 Disk('backup_disk', '<表>_backup'),
    可用 --backup-disk / --backup-suffix 覆盖 (CK 与 MS 的备份命名可能不同)。

表名与 run-benchmark-loop.sh 的 CH_TABLE_NAMES 一致, 并关联到对应数据集:
  1=Benchmark_128_10m   sift-128-euclidean
  2=Benchmark_1536_1m   dbpedia-openai-1000k-angular
  3=Benchmark_256_290k  nytimes-256-angular
  4=Benchmark_768_1m    laion-768-1m-ip (downloads/laion-1m-test-ip.hdf5)
  5=Benchmark_960_1m    gist-960-euclidean-l2 (gist-960-euclidean.hdf5)

用法:
  ./clickhouse-churn.py -t 4 --steps 50
  ./clickhouse-churn.py -t 4 --concurrency 4 --steps 100
  ./clickhouse-churn.py -t 4 --insert-only --steps 100      # 只追加插入, 不删除
  ./clickhouse-churn.py -t 4 --insert-only --max-id 2000000 --steps 10
  ./clickhouse-churn.py -t 4 --dataset /home/vector-benchmark/downloads/xxx.hdf5 --dataset-key train
  ./clickhouse-churn.py -t all --restore
  ./clickhouse-churn.py -t 4 --delete-style alter --delete-sync 2   # 老版本 CK
"""

import argparse
import os
import random
import signal
import sys
import threading
import time

# SIGTERM 到达后不再开始新一轮, 把 pending 全部插回再退出 (供压测编排脚本使用)
STOP = threading.Event()


def _on_sigterm(signum, frame):
    STOP.set()

# 序号 -> 表名 / 维度 / 数据集(名称与 datasets.json 中的 path)
TABLE_BY_NO = {
    1: {"table": "Benchmark_128_10m", "dim": 128,
        "dataset": "sift-128-euclidean",
        "path": "downloads/sift-128-euclidean.hdf5"},
    2: {"table": "Benchmark_1536_1m", "dim": 1536,
        "dataset": "dbpedia-openai-1000k-angular",
        "path": "downloads/dbpedia-openai-1000k-angular.hdf5"},
    3: {"table": "Benchmark_256_290k", "dim": 256,
        "dataset": "nytimes-256-angular",
        "path": "downloads/nytimes-256-angular.hdf5"},
    4: {"table": "Benchmark_768_1m", "dim": 768,
        "dataset": "laion-768-1m-ip",
        "path": "downloads/laion-1m-test-ip.hdf5"},
    5: {"table": "Benchmark_960_1m", "dim": 960,
        "dataset": "gist-960-euclidean-l2",
        "path": "downloads/gist-960-euclidean.hdf5"},
}

# 默认数据集根目录: <workspace>/datasets（可通过 BENCHMARK_DATASETS_DIR 覆盖）
DEFAULT_DATASETS_DIR = os.environ.get(
    "BENCHMARK_DATASETS_DIR",
    os.path.join(
        os.path.dirname(
            os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        ),
        "datasets",
    ),
)


class Conn:
    """按 protocol 选择客户端, 只做 command / query / 批量 insert。

    并发时每个 worker 各自创建一个 Conn, 连接不跨线程共享。
    """

    def __init__(self, args):
        self.proto = args.protocol
        if self.proto == "tcp":
            from clickhouse_driver import Client
            self.c = Client(host=args.host, port=args.port, user=args.user,
                            password=args.password, database=args.database)
        else:
            import clickhouse_connect
            self.c = clickhouse_connect.get_client(
                host=args.host, port=args.port, username=args.user,
                password=args.password, database=args.database)

    def command(self, sql, settings=None):
        """执行 DDL/DML; settings 通过协议侧下发 (不拼进 SQL 文本)。"""
        if self.proto == "tcp":
            return self.c.execute(sql, settings=settings or {})
        return self.c.command(sql, settings=settings or {})

    def query(self, sql):
        if self.proto == "tcp":
            return self.c.execute(sql)
        return self.c.query(sql).result_rows

    def insert(self, table, cols, rows):
        if self.proto == "tcp":
            self.c.execute("INSERT INTO %s (%s) VALUES" % (table, ", ".join(cols)), rows)
        else:
            self.c.insert(table, rows, column_names=cols)

    def close(self):
        if self.proto == "tcp":
            self.c.disconnect()
        else:
            self.c.close()


def chunks(seq, n):
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


def resolve_tables(spec):
    """把 1 / 表名 / all 解析成 TABLE_BY_NO 中的条目列表。"""
    by_name = {v["table"]: v for v in TABLE_BY_NO.values()}
    out = []
    for tok in spec:
        if tok == "all":
            return [TABLE_BY_NO[k] for k in sorted(TABLE_BY_NO)]
        if tok.isdigit():
            key = int(tok)
            if key not in TABLE_BY_NO:
                raise SystemExit("错误: 表序号 %s 不存在 (1-5)" % tok)
            out.append(TABLE_BY_NO[key])
        elif tok in by_name:
            out.append(by_name[tok])
        else:
            raise SystemExit("错误: 表 %r 不在基准表列表中 (可用: %s / 1-5 / all)"
                             % (tok, ", ".join(by_name)))
    return out


def resolve_dataset_path(args, info):
    """确定该表使用的数据集路径; "" 表示不用数据集。

    优先 --dataset; 否则用 TABLE_BY_NO 关联的 datasets.json path。
    自动关联的文件不存在时退回本地随机向量; 显式 --dataset 缺失则直接报错。
    """
    if args.no_dataset:
        return ""
    explicit = bool(args.dataset)
    path = args.dataset or os.path.join(args.datasets_dir, info["path"])
    if not os.path.exists(path):
        if explicit:
            raise SystemExit("数据集不存在: %s" % path)
        print("  (warn) 数据集不存在, 改用本地随机向量: %s" % path,
              file=sys.stderr, flush=True)
        return ""
    return path


def dataset_shape(path, key):
    """打开 HDF5 只为读取 (行数, 维度), 随后关闭。"""
    import h5py
    with h5py.File(path, "r") as f:
        if key not in f:
            raise SystemExit("数据集缺少 key %r, 可用: %s" % (key, list(f.keys())))
        return f[key].shape[0], f[key].shape[1]


def split_range(total, parts):
    """把 [0, total) 切成 parts 个连续区间, 返回 [(start, end), ...]。

    连续切分保证不同 worker 的 id 集合互不相交。
    """
    base, rem = divmod(total, parts)
    out, start = [], 0
    for i in range(parts):
        size = base + (1 if i < rem else 0)
        out.append((start, start + size))
        start += size
    return out


def run_table(args, info, rng, id_start, id_end, ds_path, tag, conn, id_log_path=""):
    """在 [id_start, id_end) 分区内执行 churn, 返回 (删除数, 插入数)。

    ``id_log_path`` 非空时把本 worker 的每次删除/插入写成
    ``<step> <del|ins> <id>`` 一行, 用于排查重复行 (每个 worker 一个文件,
    线程间不共享, 不会交错)。
    """
    table, dim = info["table"], info["dim"]
    if args.dim:
        dim = args.dim

    h5f = dset = None
    ds_len = 0
    if ds_path:
        import h5py
        h5f = h5py.File(ds_path, "r")
        dset = h5f[args.dataset_key]
        ds_len = dset.shape[0]
        if dset.shape[1] != dim:
            raise SystemExit("数据集维度 %d 与表 %s 的维度 %d 不一致"
                             % (dset.shape[1], table, dim))

    def vector_of(i):
        # --insert-only 的 id 从 max(id)+1 开始, 可能超过数据集行数; 越界时退回按 id
        # 播种的本地随机向量, 保证每个 id 的向量稳定可复现。
        if dset is not None and 0 <= i < ds_len:
            return dset[i].astype("float32").tolist()
        vrng = random.Random((args.seed << 40) ^ i)
        return [vrng.random() for _ in range(dim)]

    pending = set()  # 本分区内已删除、等待插回的 id

    id_log = None
    if id_log_path:
        id_log = open(id_log_path, "w")
        id_log.write("# table=%s worker=%s ids=[%d,%d)\n"
                     % (table, tag, id_start, id_end))

    def log_ids(step, op, ids):
        if id_log is None:
            return
        ts = time.time()
        id_log.write("".join("%.6f %d %s %d\n" % (ts, step, op, i) for i in ids))
        id_log.flush()

    def wait_mutations():
        """等表上所有 mutation 完成 (ALTER DELETE / lightweight delete 都走 mutation)。"""
        while True:
            n = int(conn.query(
                "SELECT count() FROM system.mutations "
                "WHERE table='%s' AND is_done=0" % table)[0][0])
            if n == 0:
                return
            time.sleep(0.2)

    def verify_deleted(ids):
        """确认这批 id 在表里已不可见; 未生效则轮询到超时。

        删除在 CK 上是 lightweight delete (底层是 mutation), 即使
        同步级别为 2 也可能存在可见性滞后。插入前先确认行已消失,
        才能保证"删了再插回同一个 id"不会变成两行。
        """
        t_start = time.time()
        deadline = t_start + args.verify_timeout
        polls = 0
        clause = ",".join(str(x) for x in ids)
        while True:
            n = int(conn.query(
                "SELECT count() FROM %s WHERE %s IN (%s)"
                % (table, args.id_col, clause))[0][0])
            if n == 0:
                if polls:
                    print("%s WARN: delete 可见性滞后 %.2fs (%d 次轮询)"
                          % (tag, time.time() - t_start, polls), flush=True)
                return
            if time.time() >= deadline:
                raise SystemExit("错误: %s 有 %d 行删除在 %ds 内仍未生效"
                                 % (tag, n, args.verify_timeout))
            polls += 1
            time.sleep(0.05)

    def verify_inserted(ids):
        """确认刚插入的一批 id 在表里恰好是 len(ids) 行 (用于定位重复行)。"""
        n = int(conn.query(
            "SELECT count() FROM %s WHERE %s IN (%s)"
            % (table, args.id_col, ",".join(str(x) for x in ids)))[0][0])
        if n != len(ids):
            raise SystemExit("错误: %s 插入 %d 个 id 后查到 %d 行, 已出现重复行"
                             % (tag, len(ids), n))

    def do_delete(ids, step):
        # DELETE FROM 在 CK 上被实现为 lightweight delete, 是否等待由
        # lightweight_deletes_sync 决定; ALTER DELETE 由 mutations_sync 决定。
        # 显式下发同步级别, 避免"删除还没生效就插回同一个 id"造成重复行。
        for part in chunks(ids, args.del_batch):
            clause = args.id_col + " IN (" + ",".join(str(x) for x in part) + ")"
            if args.delete_style == "alter":
                conn.command("ALTER TABLE %s DELETE WHERE %s" % (table, clause),
                             settings={"mutations_sync": args.delete_sync})
            else:
                conn.command("DELETE FROM %s WHERE %s" % (table, clause),
                             settings={"lightweight_deletes_sync": args.delete_sync})
            if args.wait_mutations:
                wait_mutations()
            if args.verify_delete:
                verify_deleted(part)
            log_ids(step, "del", part)

    def do_insert(ids, step):
        for part in chunks(ids, args.ins_batch):
            rows = [[i, vector_of(i)] for i in part]
            conn.insert(table, [args.id_col, args.vec_col], rows)
            if args.verify_insert:
                verify_inserted(part)
            log_ids(step, "ins", part)

    def sample_live(k):
        out = set()
        while len(out) < k:
            i = rng.randrange(id_start, id_end)
            if i not in pending:
                out.add(i)
        return list(out)

    total_del = total_ins = 0
    t0 = time.time()
    try:
        if args.insert_only:
            # 只插入: 本 worker 的 [id_start, id_end) 是预分配的连续新 id 区间,
            # 每轮取 --ins-count 个依次插入, 不删除、不维护 pending。
            next_id = id_start
            for step in range(1, args.steps + 1):
                if STOP.is_set():
                    print("%s 收到停止信号, 结束插入" % tag, flush=True)
                    break
                m = min(args.ins_count, id_end - next_id)
                if m <= 0:
                    break
                ids = list(range(next_id, next_id + m))
                do_insert(ids, step)
                next_id += m
                total_ins += m
                print("%s step %d/%d: insert %d (next_id=%d)"
                      % (tag, step, args.steps, m, next_id), flush=True)
        else:
            for step in range(1, args.steps + 1):
                if STOP.is_set():
                    print("%s 收到停止信号, 结束本轮后清空数组" % tag, flush=True)
                    break
                # 先删除固定数量: 本分区可用 id = 分区大小 - 数组中待插回的 id
                k = min(args.del_count, id_end - id_start - len(pending))
                if k > 0:
                    ids = sample_live(k)
                    do_delete(ids, step)
                    pending.update(ids)
                    total_del += k

                # 再插入固定数量: 只插数组中 (已删除) 的 id, 保证与表中数据不重复
                m = 0
                if pending and rng.randrange(100) < args.insert_prob:
                    m = min(len(pending), args.ins_count)
                    picked = rng.sample(sorted(pending), m)
                    do_insert(picked, step)
                    pending.difference_update(picked)
                    total_ins += m

                print("%s step %d/%d: delete %d insert %d pending=%d"
                      % (tag, step, args.steps, k, m, len(pending)), flush=True)

            # 收尾: 数组必须清空 (step=0 标记为收尾插入)
            while pending:
                m = min(len(pending), args.ins_batch)
                picked = rng.sample(sorted(pending), m)
                do_insert(picked, 0)
                pending.difference_update(picked)
                total_ins += m
    finally:
        if h5f is not None:
            h5f.close()
        if id_log is not None:
            id_log.close()

    elapsed = time.time() - t0
    print("%s DONE: table=%s ids=[%d,%d) deletes=%d inserts=%d pending=%d elapsed=%.2fs"
          % (tag, table, id_start, id_end, total_del, total_ins, len(pending), elapsed),
          flush=True)
    if pending:
        raise SystemExit("错误: %s 结束时待插入数组非空" % tag)
    return total_del, total_ins


def run_concurrent(args, info, bounds, ds_path):
    """每个分区一个线程 + 独立连接; 返回 (删除总数, 插入总数)。"""
    results = [None] * len(bounds)

    def worker(idx, start, end):
        tag = "[w%d]" % (idx + 1)
        log_path = ""
        if args.id_log:
            log_path = os.path.join(args.id_log,
                                    "%s_w%d.ids" % (info["table"], idx + 1))
        try:
            conn = Conn(args)
            try:
                results[idx] = run_table(args, info, random.Random(args.seed + idx),
                                         start, end, ds_path, tag, conn, log_path)
            finally:
                conn.close()
        except BaseException as exc:  # noqa: BLE001 - 汇总后统一抛出
            results[idx] = exc

    threads = []
    for idx, (start, end) in enumerate(bounds):
        t = threading.Thread(target=worker, args=(idx, start, end),
                             name="churn-%d" % (idx + 1))
        t.start()
        threads.append(t)
    for t in threads:
        t.join()

    errors = [r for r in results if isinstance(r, BaseException)]
    if errors:
        raise SystemExit("并发 worker 失败: %s" % errors[0])
    return sum(r[0] for r in results), sum(r[1] for r in results)


def build_parser():
    p = argparse.ArgumentParser(
        description="ClickHouse 批量删除/插入 churn 负载 (支持并发分区)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("-t", "--table", nargs="+", required=True,
                   help="目标表: 序号(1-5) / 表名 / all, 可多个")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9000, help="原生协议端口 (CK 默认 9000)")
    p.add_argument("--protocol", choices=["tcp", "http"], default="tcp")
    p.add_argument("--user", default="default")
    p.add_argument("--password", default="")
    p.add_argument("--database", default="default")
    p.add_argument("--concurrency", type=int, default=1,
                   help="并发 worker 数; id 空间按连续区间分区")
    p.add_argument("--id-col", default="id")
    p.add_argument("--vec-col", default="vector")
    p.add_argument("--steps", type=int, default=20)
    p.add_argument("--del-count", type=int, default=2000,
                   help="每轮每 worker 固定删除的 id 数 (受分区可用量截断)")
    p.add_argument("--del-batch", type=int, default=5000,
                   help="单条 DELETE 的 id 数上限")
    p.add_argument("--ins-count", type=int, default=2000,
                   help="每轮每 worker 固定插回的 id 数 (不超过待插入数组)")
    p.add_argument("--ins-batch", type=int, default=5000,
                   help="单条 INSERT 的行数上限")
    p.add_argument("--insert-prob", type=int, default=70,
                   help="每轮执行插入的概率 (0-100); --insert-only 时不生效")
    p.add_argument("--insert-only", action="store_true",
                   help="只执行插入: 跳过删除, 从 max(id)+1 起按 worker 分区连续分配新 id; "
                        "此时 --max-id 表示插入起始 id, --del-* / --insert-prob 不生效")
    p.add_argument("--delete-style", choices=["light", "alter"], default="light",
                   help="light=DELETE FROM (lightweight delete, 23.3+); "
                        "alter=ALTER TABLE ... DELETE (mutation, 老版本可用)")
    p.add_argument("--delete-sync", type=int, choices=[0, 1, 2], default=2,
                   help="删除的同步级别: light 用 lightweight_deletes_sync, "
                        "alter 用 mutations_sync; 0=异步, 2=等全部副本")
    p.add_argument("--verify-delete", action=argparse.BooleanOptionalAction,
                   default=True,
                   help="每次 DELETE 后查询确认这批 id 已不可见 (未生效则轮询)")
    p.add_argument("--verify-timeout", type=int, default=30,
                   help="删除可见性等待超时 (秒)")
    p.add_argument("--verify-insert", action="store_true",
                   help="每次 INSERT 后确认这些 id 恰好各一行 (定位重复行, 开销更大)")
    p.add_argument("--dataset", default="",
                   help="覆盖自动关联的 HDF5 数据集路径")
    p.add_argument("--dataset-key", default="train")
    p.add_argument("--datasets-dir", default=DEFAULT_DATASETS_DIR,
                   help="datasets.json 中 path 的根目录")
    p.add_argument("--no-dataset", action="store_true",
                   help="不使用数据集, 直接本地生成随机向量")
    p.add_argument("--dim", type=int, default=0, help="0=按表名推断")
    p.add_argument("--max-id", type=int, default=0,
                   help="id 上界; 0=数据集长度或查询 max(id)+1")
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--id-log", default="",
                   help="目录; 每个 worker 写一份删除/插入 id 记录 (<ts> <step> <op> <id>)")
    p.add_argument("--wait-mutations", action="store_true",
                   help="每次 DELETE 后等 system.mutations 清空 (确认删除已生效)")
    p.add_argument("--check-dup", action="store_true",
                   help="结束后统计 count()/uniqExact(id), 重复时打印样例 id")
    p.add_argument("--restore", action="store_true",
                   help="结束后 TRUNCATE + RESTORE 恢复备份")
    p.add_argument("--backup-disk", default="backup_disk",
                   help="RESTORE 使用的 Disk 名 (备份磁盘配置名)")
    p.add_argument("--backup-suffix", default="_backup",
                   help="备份名后缀: 表 <表名><后缀> (如 Benchmark_768_1m_backup)")
    return p


def main():
    args = build_parser().parse_args()
    signal.signal(signal.SIGTERM, _on_sigterm)
    if args.del_count <= 0 and not args.insert_only:
        raise SystemExit("错误: --del-count 必须为正数 (--insert-only 时不需要)")
    if args.ins_count <= 0:
        raise SystemExit("错误: --ins-count 必须为正数")
    if args.concurrency < 1:
        raise SystemExit("错误: --concurrency 必须 >= 1")
    if not 0 <= args.insert_prob <= 100:
        raise SystemExit("错误: --insert-prob 必须在 0-100")

    tables = resolve_tables(args.table)
    if args.dataset and len(tables) > 1:
        raise SystemExit("错误: --dataset 只能配合单表使用 (不同表维度不同)")
    if args.id_log:
        os.makedirs(args.id_log, exist_ok=True)

    for info in tables:
        table = info["table"]
        ds_path = resolve_dataset_path(args, info)
        ds_len, ds_dim = dataset_shape(ds_path, args.dataset_key) if ds_path else (0, info["dim"])
        dim = args.dim or info["dim"]
        if ds_path and ds_dim != dim:
            raise SystemExit("数据集维度 %d 与表 %s 的维度 %d 不一致"
                             % (ds_dim, table, dim))

        conn = Conn(args)
        try:
            if args.insert_only:
                # 只插入: 起始 id 优先取 --max-id, 否则从表当前 max(id)+1 追加;
                # 每个 worker 分到 steps*ins-count 个连续 id, 各 worker 互不重叠。
                if args.max_id:
                    start_id = args.max_id
                else:
                    cur = conn.query("SELECT max(%s) FROM %s"
                                     % (args.id_col, table))[0][0]
                    start_id = (int(cur) + 1) if cur is not None else 0
                if start_id < 0:
                    raise SystemExit("起始 id 无效: %r" % start_id)
                n = args.concurrency
                capacity = max(n, args.steps * args.ins_count * n)
                bounds = [(start_id + a, start_id + b)
                          for a, b in split_range(capacity, n)]
                max_id = start_id + capacity
            else:
                max_id = args.max_id
                if not max_id:
                    max_id = ds_len or (int(conn.query(
                        "SELECT max(%s) FROM %s" % (args.id_col, table))[0][0]) + 1)
                if max_id <= 0:
                    raise SystemExit("max_id 无效: %r" % max_id)

                n = max(1, min(args.concurrency, max_id))
                bounds = split_range(max_id, n)
            if args.check_dup:
                rows0, uniq0, max0 = conn.query(
                    "SELECT count(), uniqExact(%s), max(%s) FROM %s"
                    % (args.id_col, args.id_col, table))[0]
                print(">>> BEFORE: table=%s rows=%d uniq_ids=%d max_id=%s"
                      % (table, rows0, uniq0, max0), flush=True)
            print(">>> %s: table=%s dim=%d steps=%d concurrency=%d "
                  "id_range=[%d,%d) partitions=%s dataset=%s"
                  % ("insert-only" if args.insert_only else "churn",
                     table, dim, args.steps, n,
                     bounds[0][0] if bounds else 0, max_id, bounds,
                     ds_path or "random"), flush=True)

            if n == 1:
                log_path = ""
                if args.id_log:
                    log_path = os.path.join(args.id_log, "%s_w1.ids" % table)
                deletes, inserts = run_table(args, info, random.Random(args.seed),
                                             bounds[0][0], bounds[0][1],
                                             ds_path, "[w1]", conn, log_path)
            else:
                deletes, inserts = run_concurrent(args, info, bounds, ds_path)

            print(">>> DONE: table=%s deletes=%d inserts=%d"
                  % (table, deletes, inserts), flush=True)

            if args.check_dup:
                rows, uniq = conn.query(
                    "SELECT count(), uniqExact(%s) FROM %s" % (args.id_col, table))[0]
                print(">>> CHECK: table=%s rows=%d uniq_ids=%d extra=%d"
                      % (table, rows, uniq, rows - uniq), flush=True)
                if rows > uniq:
                    dups = conn.query(
                        "SELECT %s, count() AS c FROM %s GROUP BY %s "
                        "HAVING c > 1 ORDER BY c DESC LIMIT 20"
                        % (args.id_col, table, args.id_col))
                    for row in dups:
                        print("    dup id=%s count=%s" % (row[0], row[1]), flush=True)

            if args.restore:
                backup_name = table + args.backup_suffix
                conn.command("TRUNCATE TABLE %s" % table)
                conn.command("RESTORE TABLE %s FROM Disk('%s', '%s')"
                             % (table, args.backup_disk, backup_name))
                print("RESTORE done: %s (Disk('%s', '%s'))"
                      % (table, args.backup_disk, backup_name), flush=True)
        finally:
            conn.close()


if __name__ == "__main__":
    main()
