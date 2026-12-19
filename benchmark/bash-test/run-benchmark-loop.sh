#!/bin/bash
# 统一基准循环编排脚本 (pgvector / clickhouse / myscale, 在 xxb-ubuntu22-ck 容器内运行)
#
# 把 run-pgvector-loop-benchmark.sh 与 run-clickhouse-loop-benchmark.sh 合并成一个脚本:
# 对每个数据库类型, 先确保服务端在运行, 再按"表 × 抽样条数"组合循环执行基准脚本
# (rounds 见 combo_rounds: n=1 跑 RUNS 轮不同单条向量, n>1 只跑 1 轮)。
# 日志分析默认关闭(也不清空服务日志), 避免覆盖已有分析数据;
# 需要时加 --with-analysis 开启。
#
# 各类型的执行内容 (含与原脚本的差异):
#   pgvector:
#     1) (仅 --with-analysis) 清空 PG 服务日志 (PGLOG)
#     2) 循环 rounds 次 (n=1 时 rounds=RUNS; n>1 时 rounds=1): bash pgvector-benchmark.sh -t <表序号> -n <抽样条数>
#        n=1 时第 i 轮传 SQL_SET=$i: 第 i 轮固定用第 i 组单条 SQL (缺则建、有则用),
#        共 RUNS 组不同向量, 免去每轮重新构建 SQL 的耗时; n>1 时该文件已含 n 条
#        不同查询, 重复多轮没有意义, 只跑 1 轮
#     3) (仅 --with-analysis) 全部轮次后执行一次(只出汇总 CSV, 不出图):
#          python analyze_pgvector_log.py --log <PGLOG> --batches all --aggregate \
#                 --engine <表名> --out results/csv/pgvector_log_analysis-<表名>-<条数>.csv
#   clickhouse / myscale (按引擎名分派各自的基准脚本):
#     1) (仅 --with-analysis) 记录结果 CSV 行数, 清空时序日志
#     2) 循环 rounds 次 (n=1 时 rounds=RUNS; n>1 时 rounds=1):
#          printf '<距离函数>\n<确认>\n' | bash <引擎>-benchmark.sh -t <序号> -n <条数>
#        clickhouse -> clickhouse-benchmark.sh; myscale -> myscale-benchmark.sh
#     3) (仅 --with-analysis) 全部轮次后执行一次:
#          python analyze_myscale_log.py --db <引擎> --log <日志> --csv <结果CSV> \
#                 --batch <本轮CSV新增行数> --out results/csv/<引擎>-<表名>-log-analysis-<条数>.csv
#     分析输出按 --out 覆盖写(会覆盖同名旧文件, 故默认关闭); 必须等全部轮次跑完
#     再执行才不漏数据; --batch 用"组合前后 CSV 行数差"精确定位本轮组合的行,
#     天然跳过旧组合数据。
#
# MyScale 预热与日志分析 (仅 myscale, 与 clickhouse 的旧流程不同):
#   myscale-benchmark.sh 每组 (并发 × 表 × sql_type × plan_mode × 条数) 开始前
#   只执行一条预热查询, 等它结束后才正式测量; --with-analysis 时本脚本传入
#   LOG_PATH + LOG_SLICE_DIR, 基准脚本会在预热后清空服务端日志, 把该组正式测量
#   的日志追加到独立切片文件, 并在 manifest.tsv 登记元数据。
#   每张表全部 表×条数 组合跑完后, 本脚本用 manifest 一次性汇总:
#     python analyze_myscale_log.py --db myscale --manifest <manifest.tsv> \
#            --out-dir <results/csv> --cache-level <档位>
#   对每张表只输出两个 CSV:
#     myscale-<档位>-<表>-log-analysis.csv         每次测量一行 (各阶段次数/加权均值)
#     myscale-<档位>-<表>-log-analysis.stages.csv  每次测量×每个阶段一行 (明细)
#
# MyScale 缓存档位 (CACHE_LEVELS, 仅 myscale):
#   myscale-benchmark.sh 不再下发任何 SETTINGS/会话 SET, 缓存开关由服务端
#   users.xml 的 default profile 决定。本脚本对每个档位执行:
#     1) 备份 users.xml (原文件, 全部档位跑完后由 EXIT trap 恢复);
#     2) 在 <profiles><default> 里写入带标记的开关块, 只写档位中"列出"的开关
#        (未列出/留空的开关不写入 users.xml, 因此不会被构建不支持的 setting 卡住);
#     3) 停止再启动 MyScale 使配置生效;
#     4) 以 CACHE_LEVEL=<档位名> 跑完该引擎的全部 表 × 抽样条数 组合。
#   档位格式 (位置固定, 从 use_query_cache 开始按顺序留空即可跳过):
#     "名称|use_query_cache|enable_query_plan_cache|enable_cast_vector|
#            query_plan_cache_only_vector|only_cache_query_plan"
#   例:
#     "off|0"         只配置 use_query_cache=0      (当前只支持该开关的构建用这种)
#     "on|1"          只配置 use_query_cache=1
#     "plan_on|0|1"   配置 use_query_cache=0 + enable_query_plan_cache=1
#     "old_style|0|0|0|0|0"  5 个开关全写 (需要构建全部支持)
#   默认档位见下方 CACHE_LEVELS; 可用 CACHE_LEVELS_OVERRIDE 覆盖。
#   每个档位应用前都会检查"该档位列出的开关"是否已在 system.settings 注册,
#   缺任意一个就跳过该档位 (不写 users.xml, 避免服务端起不来)。
#   users.xml 路径默认从 MS_CONF 的 <users_config> 解析, 也可用 MS_USERS_CONF 指定。
#   --no-server 时既不改配置也不重启, 只跑一轮并把 cache_level 记为 external。
#
# ClickHouse 缓存档位 (CACHE_LEVELS, 与 myscale 共用同一份档位列表):
#   clickhouse-benchmark.sh 同样不下发任何 SETTINGS, 缓存开关由服务端 users.xml
#   的 default profile 决定。CK 也按 CACHE_LEVELS 逐档位执行同样的四步:
#     1) 备份 users.xml (全部档位跑完后由 EXIT trap 恢复);
#     2) 在 <profiles><default> 写入带标记的开关块 (只写档位中"列出"的开关);
#     3) 停止再启动 ClickHouse 使配置生效;
#     4) 以 CACHE_LEVEL=<档位名> 跑完 clickhouse 的全部 表 × 抽样条数 组合。
#   档位格式与 myscale 一样是位置写法 "名称|f1|f2|f3|f4|f5", 但 CK 的 setting 名
#   不同, 位置映射默认是:
#     use_query_cache, vector_query_plan_cache, vector_use_cast,
#     vector_query_plan_cache_only_vector, vector_only_cache_query_plan
#   可用 CK_CACHE_SETTING_NAMES_OVERRIDE (空格分隔) 整体替换这 5 个名字, 便于
#   CK 改代码后与 myscale 同名 (例如写成 "use_query_cache enable_vector_rewrite
#   enable_query_plan_cache only_cache_query_tree" 之类)。
#   依赖规则与 myscale 一致 (按映射后的名字判断): query_plan_cache_only_vector /
#   only_cache_query_plan 为 1 时要求计划缓存总开关 (vector_query_plan_cache 或
#   enable_query_plan_cache) 也为 1。
#   注意: 上面的 CACHE_LEVELS 默认值是按 myscale 口径写的, 映射到 CK 后个别档位
#   可能违反依赖规则 (例如 *_query_tree 档位让 only-cache 开关=1 却没开计划缓存),
#   这类档位会被跳过并计入失败统计; 只跑 CK 时建议用 CACHE_LEVELS_OVERRIDE 给
#   CK 专用档位。
#   users.xml 路径默认从 CK_CONF 的 <users_config> 解析, 也可用 CK_USERS_CONF 指定。
#   --no-server 时同样不改配置/不重启, cache_level 记为 external。
#
# 缓存档位的生效方式 (CACHE_APPLY_MODE, 环境变量或 --cache-mode, 默认 config):
#   config  = 上面描述的"改写 users.xml + 重启服务端"逐档位生效 (默认, 行为不变):
#             备份 -> 写档位 -> 重启 -> 核对 -> 跑全部组合。
#   session = 会话级生效 (MS/CK 通用): 不改 users.xml、不重启服务端, 档位开关通过
#             命令行 `--name=value` 直接传给 clickhouse-benchmark / clickhouse client。
#             具体做法 (每个档位):
#               1) 把档位解析出的开关对按引擎映射成真实 setting 名
#                  (MS 用 CACHE_SETTING_NAMES, CK 用 CK_CACHE_SETTING_NAMES);
#               2) 用现有 SET 探针 (ms_cache_setting_supported / ck_cache_setting_supported)
#                  逐个检查这些开关能否在会话级设置, 有不支持的就跳过该档位并计失败
#                  (与 config 模式的预检口径一致);
#               3) 清一次服务端缓存: 逐条执行 SYSTEM DROP QUERY CACHE / MARK CACHE /
#                  UNCOMPRESSED CACHE / VECTOR QUERY PLAN CACHE, 不支持的错误忽略
#                  (MS 用 MS_CLIENT+MS_PORT, CK 用 CK_CLIENT+CK_PORT);
#               4) 把开关拼成空格分隔的 "name=value" 串, 经环境变量
#                  CACHE_SESSION_SETTINGS 传给对应的基准脚本 (脚本前缀 -- 后加到
#                  benchmark 调用与每组预热查询上); CSV 的 cache_level 仍记逻辑档位名。
#             session 模式不调用 apply_*_cache_level / restart_*_server /
#             verify_*_cache_level, 且 --no-server (外部服务端) 下同样可用。
#
# 服务端启停 (默认开启, 命令取自 /home/command.txt):
#   pgvector   -> su - postgres -c "pg_ctl -D /usr/local/pgsql/data start"   端口 5432
#   clickhouse -> /home/ClickHouse/build/programs/clickhouse-server \
#                   --config-file /etc/clickhouse-server/config.xml  端口 9000/8123
#   myscale    -> /home/clickhouse/build/programs/clickhouse-server \
#                   --config-file /etc/myscale-server/config.xml     端口 9100/8223
#   注意: ClickHouse 与 MyScale 使用彼此独立的端口(CK 9000/8123/9009/9181/9234,
#   MS 9100/8223/9209/9281/9334), 因此可以同时运行; 启动某一边时不再停掉另一边。
#   但两者内存占用都很大(各自的向量缓存按可用内存比例分配), 同时跑时注意 OOM。
#   ClickHouse 由 clickhouse-watchdog 拉起 server, 停止时按 config 路径整组终止
#   (先 TERM 后必要时 KILL), 避免 watchdog 把 server 重新拉起来。
#   用 --no-server 可跳过服务端管理(假定已由外部启动)。
#
# 交互注水 (仅 CK/MS): clickhouse-benchmark.sh 的两处 read 按顺序消费下面两行 stdin
#   第1行 -> Step 2 距离函数 (空=按表自动选择 datasets.json 的 distance 字段;
#            可用 CH_DIST=1/2/3 强制覆盖)
#   第2行 -> Step 2.5 索引未生效确认 (默认 y=继续; 可用 CH_CONFIRM 覆盖)
#
# 表序号默认值按类型不同(两套脚本各自维护, 合并不改动语义):
#   pgvector   : 1 2 3 4 7      (benchmark_1536_1m / _256_290k / _768_1m / _960_1m / _sift_128)
#   clickhouse : 1 2 3 4 5 6 7 8 9
#                (Benchmark_128_10m / _1536_1m / _256_290k / _768_1m /
#                 _hnswflat_ef_c200_m128 / _m16 / _m32 / _m64 / _m8)
#                其中 5-9 是同一份 768 数据、不同 HNSW m 的索引表, 用于横向对比
#                QPS/召回; 第 10 张 Benchmark_960_1m 未默认纳入, 需要时用 --tables 指定。
#   myscale    : 同 clickhouse
#   用 --tables 可统一覆盖所有类型的表序号。
#
# 用法:
#   ./run-benchmark-loop.sh                                  # 全量: 3 类型 × 默认表; 条数用各基准脚本自身的 ROW_COUNTS
#                                                            #   每组默认只跑 1 轮 (-r 可增加重复次数)
#   ./run-benchmark-loop.sh -t "pgvector" -r 2               # 只跑 pgvector, 每组 2 轮
#   ./run-benchmark-loop.sh -t "clickhouse myscale" -tables "1 3" -n "1 1000"
#   ENGINE 无关: CK/MS 由 -t 决定, CH_DIST/CH_CONFIRM 由环境变量控制
#   ./run-benchmark-loop.sh --no-server                      # 不管理服务端(外部已启动)
#
# 依赖: 容器内以 root 运行(清空日志、pg_ctl/su - postgres 与启停 CK/MS 需要权限)。
#
# 中断: 运行中按 Ctrl+C 会自动终止当前基准(含其子进程)并退出; 数据库服务端保持运行,
#       需要时按上面的服务端说明单独停止。不要用 Ctrl+Z(只是暂停, 更易留下残留进程)。
set -uo pipefail

# ---- 中断处理: 运行中按 Ctrl+C / 收到 TERM 时自动终止当前基准并退出 ----
# 背景: clickhouse-benchmark 自身会吞掉 SIGINT(只打印统计不退出), 而 bash 在前台子
# 进程结束前不会执行 trap, 于是 Ctrl+C 看起来"关不掉", 只能再补 Ctrl+Z, 留下 T 态残留。
# 解决: 基准子进程一律"后台启动 + wait", wait 期间信号可立即触发 trap, 由 trap 清理
# 子进程树后退出。数据库服务端(nohup 启动)不在此停止, 需按脚本头部说明单独停。
CHILD_PID=""
stop_children() {
    local p=$CHILD_PID i
    [ -n "$p" ] || return 0
    pkill -TERM -P "$p" 2>/dev/null || true      # 先 TERM 子进程树
    kill -TERM "$p" 2>/dev/null || true
    for i in 1 2 3 4 5 6 7 8 9 10; do            # 最多等 2s
        kill -0 "$p" 2>/dev/null || return 0
        sleep 0.2
    done
    pkill -KILL -P "$p" 2>/dev/null || true      # 仍不退则强杀
    kill -KILL "$p" 2>/dev/null || true
}
on_int() {
    trap - INT TERM
    echo "" >&2
    echo ">>> 收到中断信号, 正在停止当前基准任务..." >&2
    stop_children
    echo ">>> 基准已停止 (数据库服务端仍在运行, 需要时按头部说明单独停止)" >&2
    exit 130
}
trap on_int INT TERM

ENGINE_TYPES=(clickhouse myscale pgvector)   # 数据库类型
PG_TABLE_NUMS=(1 2 3 4 7)                   # pgvector 默认表序号(pgvector-benchmark.sh -l)
# CK/MS 默认表序号: 1-4 是原始数据集表, 5-9 是 768 数据上 m=128/16/32/64/8 的
# 索引对比表(见下方 CH_TABLE_NAMES), 10 是 Benchmark_960_1m(默认不跑)。
CH_TABLE_NUMS=(1 2 3 4 5 6 7 8 9 10)           # CK/MS 默认表序号(clickhouse-benchmark.sh -l)
# 随机抽样向量条数: 空=不传 -n, 完全使用基准脚本自身的 ROW_COUNTS;
# 显式 -n "1 1000" 时才按该列表逐档调用。这样改基准脚本里的 ROW_COUNTS 会直接生效。
ROW_COUNTS=()
USER_TABLES=()                              # --tables 覆盖; 空=按类型用上面的默认值
RUNS="${RUNS:-1}"                           # 每个组合循环的基准次数 (默认 1 次)
MANAGE_SERVER=1                             # 1=按类型启停服务端; --no-server 置 0
DO_ANALYSIS=0                               # 1=组合后做日志分析(不出图); --with-analysis 置 1
# 缓存档位生效方式: config=改写 users.xml + 重启服务端(默认, 行为不变);
#                   session=会话级 setting (--name=value), 不改配置/不重启
CACHE_APPLY_MODE="${CACHE_APPLY_MODE:-config}"
# session 模式下当前档位的 "name=value" 串 (空格分隔), 经环境变量透传给基准脚本
CACHE_SESSION_SETTINGS=""

# CK/MS 交互注水: 距离函数选择 / 索引未生效确认
CH_DIST="${CH_DIST:-}"                      # 空=按表自动匹配 datasets.json
CH_CONFIRM="${CH_CONFIRM:-y}"

PYTHON="${PYTHON:-$(command -v python || command -v python3)}"
RESULTS_DIR="${RESULTS_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../results/csv" && pwd)}"

# ---- pgvector 相关路径 ----
PG_BENCH="${PG_BENCH:-/home/vector-benchmark/benchmark/bash-test/pgvector-benchmark.sh}"
PG_ANALYZE="${PG_ANALYZE:-/home/vector-benchmark/benchmark/analysis/analyze_pgvector_log.py}"
PGLOG="${PGLOG:-/usr/local/pgsql/data/log/postgresql.log}"

# ---- ClickHouse / MyScale 相关路径 ----
# 两个引擎各自有独立的基准脚本: clickhouse 用 clickhouse-benchmark.sh,
# myscale 用 myscale-benchmark.sh (脚本内部已固定引擎, 这里不再传 ENGINE)。
CH_BENCH="${CH_BENCH:-/home/vector-benchmark/benchmark/bash-test/clickhouse-benchmark.sh}"
MS_BENCH="${MS_BENCH:-/home/vector-benchmark/benchmark/bash-test/myscale-benchmark.sh}"
CH_ANALYZE="${CH_ANALYZE:-/home/vector-benchmark/benchmark/analysis/analyze_myscale_log.py}"
# 查询时序日志实际写在 stderr 日志(.err.log)里; 用 clickhouse-server.log 常因日志
# 滚动只对齐到少量批次。CK 与 MS 的分析都读 .err.log。
CK_LOG="${CK_LOG:-/var/log/clickhouse-server/clickhouse-server.err.log}"
CK_RESULT_CSV="${CK_RESULT_CSV:-$RESULTS_DIR/clickhouse-benchmark-results.csv}"
MS_LOG="${MS_LOG:-/var/log/myscale-server/myscale-server.err.log}"
MS_RESULT_CSV="${MS_RESULT_CSV:-$RESULTS_DIR/myscale-benchmark-results.csv}"

# 表序号 -> 表名(用于报告/分析输出命名); 序号与各自基准脚本 -l 的列表对应
declare -A PG_TABLE_NAMES=(
    [1]=benchmark_1536_1m
    [2]=benchmark_256_290k
    [3]=benchmark_768_1m
    [4]=benchmark_960_1m
    [7]=benchmark_sift_128
)
declare -A CH_TABLE_NAMES=(
    [1]=Benchmark_128_10m
    [2]=Benchmark_1536_1m
    [3]=Benchmark_256_290k
    [4]=Benchmark_768_1m
    [5]=Benchmark_768_1m_hnswflat_ef_c200_m128
    [6]=Benchmark_768_1m_hnswflat_ef_c200_m16
    [7]=Benchmark_768_1m_hnswflat_ef_c200_m32
    [8]=Benchmark_768_1m_hnswflat_ef_c200_m64
    [9]=Benchmark_768_1m_hnswflat_ef_c200_m8
    [10]=Benchmark_960_1m
)

# ---- 服务端路径/端口 (取值见 /home/command.txt) ----
PG_CTL="${PG_CTL:-/usr/local/pgsql/bin/pg_ctl}"
PG_DATA="${PG_DATA:-/usr/local/pgsql/data}"
PG_PORT="${PG_PORT:-5432}"
CK_BIN="${CK_BIN:-/home/ClickHouse/build/programs/clickhouse-server}"
CK_CONF="${CK_CONF:-/etc/clickhouse-server/config.xml}"
MS_BIN="${MS_BIN:-/home/clickhouse/build/programs/clickhouse-server}"
MS_CONF="${MS_CONF:-/etc/myscale-server/config.xml}"
# 校验缓存开关是否真的生效时用的客户端二进制 (多调用 clickhouse 主程序)
MS_CLIENT="${MS_CLIENT:-/home/clickhouse/build/programs/clickhouse}"
# ClickHouse 侧的客户端二进制 (用于 system.settings 列表与 SET 探针)
CK_CLIENT="${CK_CLIENT:-/home/ClickHouse/build/programs/clickhouse}"
CK_PORT="${CK_PORT:-${CH_PORT:-9000}}"      # ClickHouse native 端口(兼容旧的 CH_PORT)
MS_PORT="${MS_PORT:-9100}"                  # MyScale native 端口(独立, 见 /etc/myscale-server/config.xml)
CK_STDOUT="${CK_STDOUT:-/var/log/clickhouse-server/stdout.log}"
MS_STDOUT="${MS_STDOUT:-/var/log/myscale-server/stdout.log}"
START_TIMEOUT="${START_TIMEOUT:-180}"       # 服务端启动后等待端口就绪的秒数
STOP_TIMEOUT="${STOP_TIMEOUT:-90}"          # 停止后等待端口释放的秒数

# ---- MyScale 缓存档位 (仅 myscale) ----
# 格式: "名称|开关1|开关2|..."，开关顺序由下面的 CACHE_SETTING_NAMES 决定
# (当前: use_query_cache|enable_vector_rewrite|enable_query_plan_cache|only_cache_query_tree)。
# 只有"写了值"的开关才会写进 users.xml; 省略或留空 = 不配置该开关。
# 每档应用前会检查这些开关是否被当前构建注册, 缺一个就跳过该档位。
CACHE_LEVELS=(
    "off|0|0|0|0|0"
    "off_rewrite|0|1|0|0|0"
    "off_query_plan|0|0|1|0|0"
    "off_query_plan_single_refresh|0|0|1|0|1"
    "off_query_tree|0|0|1|1|0"
    "off_rewrite_query_plan|0|1|1|0|0"
    "off_rewrite_query_plan_single_refresh|0|1|1|0|1"
    "off_rewrite_query_tree|0|1|1|1|0"
    
    # "result_rewrite|1|1|0|0"
    # "result_query_plan|1|0|1|0"
    # "result_query_tree|1|0|1|1"
    # "result_rewrite_query_plan|1|1|1|0"
    # "result_rewrite_query_tree|1|1|1|1"
    # "off|0"
    # "result_cache|1"
)

# 档位中 5 个开关的位置顺序 (与上面的格式一一对应)
CACHE_SETTING_NAMES=(
    use_query_cache
    enable_vector_rewrite
    enable_query_plan_cache
    only_cache_query_tree
    query_plan_cache_single_flight_refresh
)
if [ -n "${CACHE_LEVELS_OVERRIDE:-}" ]; then
    read -r -a CACHE_LEVELS <<< "$CACHE_LEVELS_OVERRIDE"
fi
# users.xml 路径: 空=从 MS_CONF 的 <users_config> 解析 (相对路径按 MS_CONF 所在目录拼接)
MS_USERS_CONF="${MS_USERS_CONF:-}"
CACHE_LEVEL="not_recorded"                  # 当前生效档位名, 透传给基准脚本写 CSV
LOG_SLICE_DIR=""                            # myscale 日志切片目录 (仅 --with-analysis)
MS_USERS_BACKUP=""                          # 首次改写前的 users.xml 备份
MS_USERS_PATCHED=0                          # 1=本次运行改写过 users.xml

# ---- ClickHouse 缓存档位 (与 myscale 共用上面的 CACHE_LEVELS) ----
# users.xml 路径: 空=从 CK_CONF 的 <users_config> 解析 (相对路径按 CK_CONF 所在目录拼接)
CK_USERS_CONF="${CK_USERS_CONF:-}"
CK_USERS_BACKUP=""                          # 首次改写前的 CK users.xml 备份
CK_USERS_PATCHED=0                          # 1=本次运行改写过 CK users.xml

usage() {
    local self; self=$(basename "$0")
    cat >&2 <<EOF
用法: $self [选项]

选项:
  -t <类型序列>     数据库类型, 空格/逗号分隔 (默认 "pgvector clickhouse myscale")
      --tables <序号> 表序号序列, 空格/逗号分隔 (默认按类型: pgvector "1 2 3 4 7",
                     clickhouse/myscale "1 2 3 4 5 6 7 8 9"; 5-9 是 768 数据上
                     m=128/16/32/64/8 的索引对比表)
  -n <条数序列>     随机抽样向量条数, 空格/逗号分隔 (默认不传, 使用基准脚本自身的 ROW_COUNTS)
  -r <次数>         每个组合循环的基准次数 (默认 1)
      --no-server   不管理服务端(假定已由外部启动); 默认按类型自动启停
      --cache-mode <config|session>
                    缓存档位的生效方式 (默认 config):
                      config  = 逐档位改写 users.xml 并重启服务端 (原有行为)
                      session = 不改配置/不重启, 档位开关以 --name=value 会话级
                                下发给 clickhouse-benchmark / clickhouse client
      --with-analysis 组合结束后执行日志分析(只出汇总 CSV, 不出图; 会清空服务日志, 默认关闭)
  -h                显示本帮助

环境变量: RUNS/PYTHON/CH_DIST/CH_CONFIRM/RESULTS_DIR 可覆盖默认值;
缓存档位生效方式: CACHE_APPLY_MODE=config|session (等价于 --cache-mode);
session 模式下每个档位会先清服务端缓存 (DROP QUERY/MARK/UNCOMPRESSED/VECTOR QUERY
PLAN CACHE, 不支持的错误忽略), 再用 SET 探针确认开关可在会话级设置, 然后通过
CACHE_SESSION_SETTINGS 环境变量把 "name=value" 串传给基准脚本; cache_level 列仍记
逻辑档位名。session 模式与 --no-server (外部服务端) 兼容。
基准脚本与分析脚本路径: PG_BENCH/PG_ANALYZE/PGLOG/CH_BENCH/MS_BENCH/CH_ANALYZE/
CK_LOG/CK_RESULT_CSV/MS_LOG/MS_RESULT_CSV;
服务端路径/端口/超时: PG_CTL/PG_DATA/PG_PORT/CK_BIN/CK_CONF/MS_BIN/MS_CONF/
CK_PORT/MS_PORT/CK_STDOUT/MS_STDOUT/START_TIMEOUT/STOP_TIMEOUT/MS_CLIENT 均可覆盖。
MyScale 缓存档位: CACHE_LEVELS_OVERRIDE 可整体替换档位列表 (空格分隔, 每项
"名称|use_query_cache|enable_query_plan_cache|enable_cast_vector|query_plan_cache_only_vector|only_cache_query_plan");
只有写了值的开关才会写进 users.xml, 省略/留空即不配置 (构建不支持某个开关时
就不要列出它, 例如当前只支持 use_query_cache 的版本: "off|0" 和 "on|1")。
MS_USERS_CONF 指定 users.xml (默认从 MS_CONF 的 <users_config> 解析)。
每个档位都会改写 users.xml 并重启 MyScale; 运行结束/中断时自动恢复原文件。
ClickHouse 缓存档位: 同样按 CACHE_LEVELS 逐档位改写 users.xml + 重启 ClickHouse
(默认档位被跳过时会计入失败); 位置映射默认 use_query_cache/vector_query_plan_cache/
vector_use_cast/vector_query_plan_cache_only_vector/vector_only_cache_query_plan,
可用 CK_CACHE_SETTING_NAMES_OVERRIDE (空格分隔) 整体替换;
CK_USERS_CONF 指定 CK 的 users.xml (默认从 CK_CONF 的 <users_config> 解析);
CK_CLIENT 指定核对开关用的客户端 (默认 /home/ClickHouse/build/programs/clickhouse)。
运行结束/中断时同样自动恢复 ClickHouse 的 users.xml。
其余变量(TIMELIMIT/REPEAT/MYS_SCALE_EF/SQL_REGEN/PLAN_MODES_OVERRIDE 等)
原样透传给基准脚本。SQL_REGEN=1(默认)每次运行重新生成 SQL; SQL_REGEN=0 复用已有文件。
EOF
    exit "${1:-0}"
}

# ---- 命令行参数解析 (覆盖默认类型/表序号/条数/循环次数) ----
while [ "$#" -gt 0 ]; do
    case "$1" in
        -t) [ -n "${2:-}" ] || { echo "错误: -t 缺少类型序列" >&2; usage 1; }
            IFS=', ' read -r -a ENGINE_TYPES <<< "$2"; shift 2 ;;
        --tables|-b) [ -n "${2:-}" ] || { echo "错误: --tables 缺少序号序列" >&2; usage 1; }
            IFS=', ' read -r -a USER_TABLES <<< "$2"; shift 2 ;;
        -n) [ -n "${2:-}" ] || { echo "错误: -n 缺少数值序列" >&2; usage 1; }
            IFS=', ' read -r -a ROW_COUNTS <<< "$2"; shift 2 ;;
        -r) [ -n "${2:-}" ] || { echo "错误: -r 缺少次数" >&2; usage 1; }
            RUNS="$2"; shift 2 ;;
        --no-server) MANAGE_SERVER=0; shift ;;
        --cache-mode) [ -n "${2:-}" ] || { echo "错误: --cache-mode 缺少取值" >&2; usage 1; }
            CACHE_APPLY_MODE="$2"; shift 2 ;;
        --with-analysis) DO_ANALYSIS=1; shift ;;
        -h|--help) usage 0 ;;
        *)  echo "未知选项: $1" >&2; usage 1 ;;
    esac
done

[ -f "$PG_BENCH" ] || { echo "错误: pgvector 基准脚本不存在: $PG_BENCH" >&2; exit 1; }
[ -f "$CH_BENCH" ] || { echo "错误: clickhouse 基准脚本不存在: $CH_BENCH" >&2; exit 1; }
[ -f "$MS_BENCH" ] || { echo "错误: myscale 基准脚本不存在: $MS_BENCH" >&2; exit 1; }
if [ "$DO_ANALYSIS" -eq 1 ]; then
    [ -f "$PG_ANALYZE" ] || { echo "错误: pgvector 日志分析脚本不存在: $PG_ANALYZE" >&2; exit 1; }
    [ -f "$CH_ANALYZE" ] || { echo "错误: CK/MS 分析脚本不存在: $CH_ANALYZE" >&2; exit 1; }
    [ -n "$PYTHON" ] || { echo "错误: 未找到 python 解释器" >&2; exit 1; }
fi
case "$RUNS" in
    ''|*[!0-9]*) echo "错误: -r 必须是正整数: $RUNS" >&2; exit 1 ;;
esac
[ "$RUNS" -ge 1 ] || { echo "错误: -r 必须 >= 1: $RUNS" >&2; exit 1; }
case "$CACHE_APPLY_MODE" in
    config|session) ;;
    *) echo "错误: --cache-mode 只能是 config 或 session: $CACHE_APPLY_MODE" >&2; exit 1 ;;
esac

# 缓存档位模式需要改写 users.xml, 依赖 python; 只测 myscale 且管理模式开启时校验
# (session 模式不改写 users.xml, 因此不需要 python)
if [ "$MANAGE_SERVER" -eq 1 ] && [ "$CACHE_APPLY_MODE" = "config" ]; then
    for _eng in "${ENGINE_TYPES[@]}"; do
        [ "$_eng" = "myscale" ] || continue
        [ -n "$PYTHON" ] || { echo "错误: 改写 users.xml 需要 python3, 当前未找到" >&2; exit 1; }
        [ "${#CACHE_LEVELS[@]}" -gt 0 ] || { echo "错误: CACHE_LEVELS 不能为空" >&2; exit 1; }
        break
    done
fi

# ClickHouse 侧同样要改写 users.xml, 因此也依赖 python 与至少一个档位 (新增校验,
# 不改变上面 myscale 分支的行为); session 模式不改写 users.xml, 不需要 python。
if [ "$MANAGE_SERVER" -eq 1 ] && [ "$CACHE_APPLY_MODE" = "config" ]; then
    for _eng in "${ENGINE_TYPES[@]}"; do
        [ "$_eng" = "clickhouse" ] || continue
        [ -n "$PYTHON" ] || { echo "错误: 改写 ClickHouse users.xml 需要 python3, 当前未找到" >&2; exit 1; }
        [ "${#CACHE_LEVELS[@]}" -gt 0 ] || { echo "错误: CACHE_LEVELS 不能为空" >&2; exit 1; }
        break
    done
fi


# --------------------------------------------------------------------------- #
# 服务端启停 (命令取自 /home/command.txt)
# --------------------------------------------------------------------------- #
# 端口探测用 bash 的 /dev/tcp: 连得上即视为该端口有服务在监听。
port_open() {
    (exec 3<>"/dev/tcp/127.0.0.1/$1") >/dev/null 2>&1
}

wait_port_open() {
    local port=$1 timeout=$2 i=0
    while [ "$i" -lt "$timeout" ]; do
        port_open "$port" && return 0
        sleep 1; i=$((i+1))
    done
    return 1
}

# 等服务端彻底停止: 进程全部消失 且 端口释放。
# 只等 native 端口不够: Keeper 的 9181/raft 9234(CK) 或 9281/9334(MS) 会比 tcp/http
# 端口晚释放, 若此时立刻重启同一实例会报 "Address already in use on port 9234/9334"。
wait_ch_stopped() {
    local conf=$1 port=$2 timeout=$3 i=0
    while [ "$i" -lt "$timeout" ]; do
        if [ -z "$(ch_pids "$conf")" ] && ! port_open "$port"; then
            return 0
        fi
        sleep 1; i=$((i+1))
    done
    return 1
}

# PostgreSQL: pg_ctl status 返回 0 即运行中
pg_running() { su - postgres -c "$PG_CTL -D $PG_DATA status" >/dev/null 2>&1; }

start_pg() {
    echo "  启动 PostgreSQL (数据目录 $PG_DATA)"
    if ! su - postgres -c "$PG_CTL -D $PG_DATA start -w" >/dev/null 2>&1; then
        echo "  (error) pg_ctl start 失败, 请查看 $PG_DATA/log 下的日志" >&2
        return 1
    fi
    wait_port_open "$PG_PORT" "$START_TIMEOUT" || {
        echo "  (error) PostgreSQL 端口 $PG_PORT 未就绪" >&2; return 1; }
    echo "  PostgreSQL 端口 $PG_PORT 已就绪"
}

# ClickHouse/MyScale: 进程按 "--config-file <conf>" 精确匹配, 避免误匹配到
# 命令行中恰好包含配置路径的其它进程(watchdog 与 server 的 argv 都含该参数)。
ch_pids() { pgrep -f -- "--config-file $1" 2>/dev/null || true; }

# 是否已在提供服务: 以端口监听为准(端口未开即视为未就绪, 交由调用方处理)
ch_running() { port_open "$1"; }

stop_ch_like() {
    local name=$1 conf=$2 port=$3 pids
    pids=$(ch_pids "$conf")
    if [ -z "$pids" ]; then
        echo "  $name 未运行, 无需停止"
        return 0
    fi
    echo "  停止 $name (PID: $(echo "$pids" | tr '\n' ' '))"
    # watchdog 与 server 的 argv 都含 --config-file <conf>, 一起 TERM;
    # watchdog 先退出后就不会再把 server 拉起来
    pkill -TERM -f -- "--config-file $conf" 2>/dev/null || true
    if ! wait_ch_stopped "$conf" "$port" "$STOP_TIMEOUT"; then
        echo "  (warn) $name 在 ${STOP_TIMEOUT}s 内未完全停止, 强制 KILL" >&2
        pkill -KILL -f -- "--config-file $conf" 2>/dev/null || true
        wait_ch_stopped "$conf" "$port" 20 \
            || echo "  (warn) $name 仍有残留进程或端口 $port 仍被占用" >&2
    fi
    echo "  $name 已停止"
}

start_ch_like() {
    local name=$1 bin=$2 conf=$3 port=$4 stdout_file=$5
    echo "  启动 $name: $bin --config-file $conf"
    # 后台启动并脱离终端; stdout/stderr 追加到服务端自己的 stdout 日志便于排错
    nohup "$bin" --config-file "$conf" >> "$stdout_file" 2>&1 &
    if ! wait_port_open "$port" "$START_TIMEOUT"; then
        echo "  (error) $name 在 ${START_TIMEOUT}s 内未就绪, 日志尾部($stdout_file):" >&2
        tail -n 20 "$stdout_file" >&2 2>/dev/null || true
        return 1
    fi
    echo "  $name 端口 $port 已就绪"
}

# 确保指定类型的服务端在运行; CK/MS 端口独立, 互不影响, 不会停掉对方
ensure_server() {
    case "$1" in
        pgvector)
            if pg_running; then
                echo "  PostgreSQL 已在运行 (端口 $PG_PORT)"
            else
                start_pg || return 1
            fi
            ;;
        clickhouse)
            if ch_running "$CK_PORT"; then
                echo "  ClickHouse 已在运行 (端口 $CK_PORT)"
            else
                # 端口未开但仍有残留进程(启动卡住/上次异常退出) -> 先清干净再启动
                if [ -n "$(ch_pids "$CK_CONF")" ]; then
                    echo "  (warn) 发现 ClickHouse 残留进程但端口未就绪, 先停止"
                    stop_ch_like clickhouse "$CK_CONF" "$CK_PORT"
                fi
                start_ch_like clickhouse "$CK_BIN" "$CK_CONF" "$CK_PORT" "$CK_STDOUT" || return 1
            fi
            ;;
        myscale)
            if ch_running "$MS_PORT"; then
                echo "  MyScale 已在运行 (端口 $MS_PORT)"
            else
                if [ -n "$(ch_pids "$MS_CONF")" ]; then
                    echo "  (warn) 发现 MyScale 残留进程但端口未就绪, 先停止"
                    stop_ch_like myscale "$MS_CONF" "$MS_PORT"
                fi
                start_ch_like myscale "$MS_BIN" "$MS_CONF" "$MS_PORT" "$MS_STDOUT" || return 1
            fi
            ;;
        *)
            echo "错误: 未知数据库类型 $1 (可选 pgvector/myscale/clickhouse)" >&2
            return 1
            ;;
    esac
}

# --------------------------------------------------------------------------- #
# MyScale 缓存档位: 改写 users.xml + 重启服务端
# --------------------------------------------------------------------------- #

# 解析 MyScale users.xml 路径。
# 优先 MS_USERS_CONF; 否则读 MS_CONF 里的 <users_config>; 相对路径按 MS_CONF
# 所在目录拼接; 都取不到时回落到 /etc/myscale-server/users.xml。
ms_users_conf_path() {
    if [ -n "$MS_USERS_CONF" ]; then
        echo "$MS_USERS_CONF"
        return
    fi
    local p
    p=$(grep -oP '(?<=<users_config>)[^<]+' "$MS_CONF" 2>/dev/null | head -1 || true)
    if [ -z "$p" ]; then
        echo "/etc/myscale-server/users.xml"
        return
    fi
    case "$p" in
        /*) echo "$p" ;;
        *)  echo "$(dirname "$MS_CONF")/$p" ;;
    esac
}

# 首次改写前备份 users.xml; 全部档位跑完 (或中断) 后由 EXIT trap 恢复原文件。
restore_ms_users() {
    if [ "$MS_USERS_PATCHED" -ne 1 ] || [ -z "$MS_USERS_BACKUP" ]; then
        return 0
    fi
    local users_conf
    users_conf=$(ms_users_conf_path)
    if cp "$MS_USERS_BACKUP" "$users_conf" 2>/dev/null; then
        echo "已恢复 users.xml: $users_conf"
    else
        echo "(warn) 恢复 users.xml 失败, 原文件备份在: $MS_USERS_BACKUP" >&2
    fi
    MS_USERS_PATCHED=0
}

# 解析档位描述, 结果写入全局 CACHE_LEVEL_NAME / CACHE_LEVEL_PAIRS。
# 参数: $1=档位描述 "名称|开关1|开关2|..."，开关顺序与 CACHE_SETTING_NAMES 一致
# 规则: 位置固定 (从 CACHE_SETTING_NAMES[0] 起), 省略或留空 = 不配置该开关 (不写 users.xml);
#       至少配置一个; 值只能是 0/1; f4/f5=1 时要求 enable_query_plan_cache=1。
# 返回: 0 成功; 1 非法 (错误信息写 stderr)。
CACHE_LEVEL_NAME=""
CACHE_LEVEL_PAIRS=()
parse_ms_cache_spec() {
    local spec="$1" i v plan_cache=0
    local -a fields=()
    CACHE_LEVEL_NAME=""
    CACHE_LEVEL_PAIRS=()

    IFS='|' read -r -a fields <<< "$spec"
    CACHE_LEVEL_NAME="${fields[0]:-}"

    case "$CACHE_LEVEL_NAME" in
        ''|*[!A-Za-z0-9_.-]*)
            echo "  错误: 非法缓存档位名 '$CACHE_LEVEL_NAME' (只允许字母/数字/_.-)" >&2
            return 1 ;;
    esac
    if [ "${#fields[@]}" -gt $(( ${#CACHE_SETTING_NAMES[@]} + 1 )) ]; then
        echo "  错误: 档位 $CACHE_LEVEL_NAME 字段过多: $spec" >&2
        return 1
    fi

    for i in "${!CACHE_SETTING_NAMES[@]}"; do
        v="${fields[$((i + 1))]:-}"
        [ -z "$v" ] && continue          # 未列出 => 不写该开关
        case "$v" in
            0|1) ;;
            *) echo "  错误: 档位 $CACHE_LEVEL_NAME 的 ${CACHE_SETTING_NAMES[$i]} 只能是 0/1 (当前 '$v')" >&2
               return 1 ;;
        esac
        CACHE_LEVEL_PAIRS+=("${CACHE_SETTING_NAMES[$i]}=$v")
        [ "${CACHE_SETTING_NAMES[$i]}" = "enable_query_plan_cache" ] && plan_cache="$v"
    done

    if [ "${#CACHE_LEVEL_PAIRS[@]}" -eq 0 ]; then
        echo "  错误: 档位 $CACHE_LEVEL_NAME 没有配置任何开关 (至少写一个 0/1)" >&2
        return 1
    fi
    # query_plan_cache_only_vector / only_cache_query_plan 依赖计划缓存总开关
    for v in "${CACHE_LEVEL_PAIRS[@]}"; do
        case "${v%%=*}" in
            query_plan_cache_only_vector|only_cache_query_plan)
                if [ "${v#*=}" = "1" ] && [ "$plan_cache" != "1" ]; then
                    echo "  错误: 档位 $CACHE_LEVEL_NAME 非法: ${v%%=*}=1 需要 enable_query_plan_cache=1" >&2
                    return 1
                fi ;;
        esac
    done
    return 0
}

# 把某一缓存档位写入 users.xml 的 <profiles><default>。
# 参数: $1=档位描述 (格式见 parse_ms_cache_spec)
# 做法: 用带注释标记的块承载"本档位列出的开关", 每次先删除旧标记块再插入新块,
#       因此不会累积重复配置, 也不会写入构建不支持的开关;
#       users.xml 其余内容 (含注释/格式) 原样保留。
# 返回: 0 成功; 1 参数/文件/写入失败。
apply_ms_cache_level() {
    local spec="$1" users_conf py
    parse_ms_cache_spec "$spec" || return 1
    local name="$CACHE_LEVEL_NAME"

    users_conf=$(ms_users_conf_path)
    if [ ! -f "$users_conf" ]; then
        echo "  错误: users.xml 不存在: $users_conf (可用 MS_USERS_CONF 指定)" >&2
        return 1
    fi
    py="${PYTHON:-python3}"

    if [ "$MS_USERS_PATCHED" -ne 1 ]; then
        MS_USERS_BACKUP="${users_conf}.benchmark.$(date '+%Y%m%d%H%M%S').bak"
        if ! cp "$users_conf" "$MS_USERS_BACKUP"; then
            echo "  错误: 备份 users.xml 失败: $users_conf" >&2
            MS_USERS_BACKUP=""
            return 1
        fi
        MS_USERS_PATCHED=1
        echo "  已备份 users.xml: $MS_USERS_BACKUP"
    fi

    if ! "$py" - "$users_conf" "${#CACHE_SETTING_NAMES[@]}" "${CACHE_SETTING_NAMES[@]}" "${CACHE_LEVEL_PAIRS[@]}" <<'PY'
import re
import sys

path = sys.argv[1]
name_count = int(sys.argv[2])
allowed = set(sys.argv[3:3 + name_count])
pairs = sys.argv[3 + name_count:]
rows = []
for pair in pairs:
    name, value = pair.split('=', 1)
    if name not in allowed:
        sys.exit('未知缓存开关: %s' % name)
    if value not in ('0', '1'):
        sys.exit('开关值只能是 0/1: %s' % pair)
    rows.append('            <%s>%s</%s>\n' % (name, value, name))

with open(path, encoding='utf-8') as fp:
    text = fp.read()

begin = '<!-- BEGIN myscale-benchmark cache settings -->'
end = '<!-- END myscale-benchmark cache settings -->'
# 先移除本脚本上次写入的块 (幂等), 再插入新块
text = re.sub(re.escape(begin) + r'.*?' + re.escape(end), '', text, flags=re.S)

block = begin + '\n' + ''.join(rows) + '            ' + end + '\n'
# 定位 <profiles> 后的第一个 <default> 开标签, 把块插到它后面
match = re.search(r'<profiles>.*?<default>', text, flags=re.S)
if not match:
    sys.exit('users.xml 中找不到 <profiles><default>')
pos = match.end()
text = text[:pos] + '\n' + block + text[pos:]
with open(path, 'w', encoding='utf-8') as fp:
    fp.write(text)
PY
    then
        echo "  错误: 写入 users.xml 失败: $users_conf" >&2
        return 1
    fi

    echo "  已写入缓存档位 $name: ${CACHE_LEVEL_PAIRS[*]} (未列出的开关不写入)"
}

# 重启 MyScale 使 users.xml 生效 (先按 config 路径整组停止, 再启动)。
restart_ms_server() {
    echo "  重启 MyScale 使缓存档位生效..."
    stop_ch_like myscale "$MS_CONF" "$MS_PORT"
    start_ch_like myscale "$MS_BIN" "$MS_CONF" "$MS_PORT" "$MS_STDOUT" || return 1
}

# 重启后核对"本档位列出的"开关是否真的生效。
# 某些构建不注册这些 setting, profile 里写了也会被忽略; 那样所有档位测出来会
# 完全一样。这里只告警不失败, 便于在日志里发现问题。
# 参数: $1=档位描述。返回: 0 (始终)。
verify_ms_cache_level() {
    local spec="$1" out k v pair expected names=""
    local -A got=()
    local missing="" mismatch="" unknown="" found=0
    parse_ms_cache_spec "$spec" || return 0

    if [ ! -x "$MS_CLIENT" ]; then
        echo "  (warn) 找不到 MS_CLIENT ($MS_CLIENT), 跳过缓存开关生效性核对" >&2
        return 0
    fi
    for pair in "${CACHE_LEVEL_PAIRS[@]}"; do
        names+="${names:+,}'${pair%%=*}'"
    done
    out=$("$MS_CLIENT" client --host 127.0.0.1 --port "$MS_PORT" \
        --query "SELECT name, value FROM system.settings WHERE name IN ($names) FORMAT TSVRaw" \
        2>/dev/null) || true
    while IFS=$'\t' read -r k v; do
        [ -z "$k" ] && continue
        got["$k"]="$v"
        found=$((found + 1))
    done <<< "$out"

    for pair in "${CACHE_LEVEL_PAIRS[@]}"; do
        k="${pair%%=*}"
        expected="${pair#*=}"
        if [ -z "${got[$k]+x}" ]; then
            # 列表里没有: 用 SET 探针区分"未注册"和"注册了但列表不展示"
            if ms_cache_setting_supported "$k"; then
                unknown="${unknown} ${k}"
            else
                missing="${missing} ${k}"
            fi
        elif [ "${got[$k]}" != "$expected" ]; then
            mismatch="${mismatch} ${k}(期望 ${expected}, 实际 ${got[$k]})"
        fi
    done

    if [ -z "$missing" ] && [ -z "$mismatch" ] && [ -z "$unknown" ]; then
        echo "  ✓ 缓存开关已生效: ${CACHE_LEVEL_PAIRS[*]}"
    else
        [ -n "$missing" ] && echo "  (warn) 服务端未注册这些 setting, 档位 $CACHE_LEVEL_NAME 可能不生效:${missing}" >&2
        [ -n "$mismatch" ] && echo "  (warn) 这些开关值与档位不符:${mismatch}" >&2
        [ -n "$unknown" ] && echo "  (warn) 这些开关已注册但 system.settings 未展示值, 无法核对:${unknown}" >&2
        [ "$found" -eq 0 ] && echo "  (warn) system.settings 查不到任何缓存开关, 请确认服务端是否为带计划缓存的 MyScale 构建" >&2
    fi
    return 0
}

# 读取服务端已注册的缓存开关 (每行一个 name), 供"按档位"预检使用。
# 读取失败时不再静默吞掉 stderr, 而是打印错误, 便于定位"列表为空"的原因。
ms_supported_cache_settings() {
    [ -x "$MS_CLIENT" ] || return 0
    local err_file out rc names="" n
    for n in "${CACHE_SETTING_NAMES[@]}"; do
        names+="${names:+,}'${n}'"
    done
    err_file=$(mktemp)
    out=$("$MS_CLIENT" client --host 127.0.0.1 --port "$MS_PORT" \
        --query "SELECT name FROM system.settings WHERE name IN ($names) FORMAT TSVRaw" \
        2>"$err_file")
    rc=$?
    if [ "$rc" -ne 0 ]; then
        echo "  (warn) 读取 system.settings 失败 (exit=$rc): $(tr '\n' ' ' < "$err_file" | cut -c1-300)" >&2
    fi
    rm -f "$err_file"
    printf '%s\n' "$out"
}

# 用 "SET <setting> = 0" 探测某个开关是否被当前构建注册。
# 为什么还要这个探针: 部分构建/权限下 system.settings 列表不展示会话级 setting,
# 但 profile 里写它是合法的; 只有 "列表查不到 + SET 报 UNKNOWN_SETTING" 才是
# 真正不支持 (写 users.xml 会让服务端起不来)。
# 返回: 0=支持 (或存在但只读); 1=确认不支持。
ms_cache_setting_supported() {
    local key="$1" err rc
    [ -x "$MS_CLIENT" ] || return 0
    err=$("$MS_CLIENT" client --host 127.0.0.1 --port "$MS_PORT" \
        --query "SET $key = 0" 2>&1 >/dev/null)
    rc=$?
    [ "$rc" -eq 0 ] && return 0
    case "$err" in
        *UNKNOWN_SETTING*|*"Unknown setting"*)
            echo "  (info) SET $key 探针: 未注册 ($(printf '%s' "$err" | tr '\n' ' ' | cut -c1-200))" >&2
            return 1 ;;
        *)
            # 只读等其它错误说明 setting 存在, 只是当前会话不能改
            echo "  (warn) SET $key 探针失败, 按已注册处理: $(printf '%s' "$err" | tr '\n' ' ' | cut -c1-200)" >&2
            return 0 ;;
    esac
}

# 脚本退出 (正常/中断) 时恢复 users.xml
trap restore_ms_users EXIT

# --------------------------------------------------------------------------- #
# ClickHouse 缓存档位: 改写 users.xml + 重启服务端
# --------------------------------------------------------------------------- #
# 与 myscale 同一套思路 (备份 -> 写标记块 -> 重启 -> 核对 -> 结束时恢复), 只是
# setting 名/配置路径/客户端/端口不同。CK 的 default profile 里对应开关默认叫
# use_query_cache / vector_query_plan_cache / vector_use_cast /
# vector_query_plan_cache_only_vector / vector_only_cache_query_plan。
# 档位仍是 "名称|f1|f2|..." 的位置写法, 位置 i+1 对应 CK_CACHE_SETTING_NAMES[i]。
CK_CACHE_SETTING_NAMES=(
    use_query_cache
    vector_query_plan_cache
    vector_use_cast
    vector_query_plan_cache_only_vector
    vector_only_cache_query_plan
)
# 空格分隔的整体替换 (便于 CK 改代码后与 myscale 同名, 直接复用同一份档位)
if [ -n "${CK_CACHE_SETTING_NAMES_OVERRIDE:-}" ]; then
    read -r -a CK_CACHE_SETTING_NAMES <<< "$CK_CACHE_SETTING_NAMES_OVERRIDE"
fi

# 计划缓存"总开关"在映射后的名字 (依赖关系检查用)。
# 默认映射是 vector_query_plan_cache; override 成 myscale 同名时是
# enable_query_plan_cache。找不到时返回空串 (此时依赖开关=1 会被判非法)。
ck_plan_cache_master_name() {
    local n
    for n in "${CK_CACHE_SETTING_NAMES[@]}"; do
        case "$n" in
            enable_query_plan_cache|vector_query_plan_cache) echo "$n"; return 0 ;;
        esac
    done
    echo ""
}

# 该名字是否是"依赖计划缓存总开关"的开关 (只有总开关=1 时它才为 1 有意义)。
ck_setting_is_dependent() {
    case "$1" in
        query_plan_cache_only_vector|only_cache_query_plan|vector_query_plan_cache_only_vector|vector_only_cache_query_plan)
            return 0 ;;
        *) return 1 ;;
    esac
}

# 解析 ClickHouse users.xml 路径。
# 优先 CK_USERS_CONF; 否则读 CK_CONF 里的 <users_config>; 相对路径按 CK_CONF
# 所在目录拼接; 都取不到时回落到 /etc/clickhouse-server/users.xml。
ck_users_conf_path() {
    # 用 ${CK_USERS_CONF:-} 而不是 $CK_USERS_CONF: set -u 下即使没定义也不会报错
    if [ -n "${CK_USERS_CONF:-}" ]; then
        echo "$CK_USERS_CONF"
        return
    fi
    local p
    p=$(grep -oP '(?<=<users_config>)[^<]+' "$CK_CONF" 2>/dev/null | head -1 || true)
    if [ -z "$p" ]; then
        echo "/etc/clickhouse-server/users.xml"
        return
    fi
    case "$p" in
        /*) echo "$p" ;;
        *)  echo "$(dirname "$CK_CONF")/$p" ;;
    esac
}

# 首次改写前备份 CK users.xml; 全部档位跑完 (或中断) 后由 EXIT trap 恢复原文件。
restore_ck_users() {
    if [ "$CK_USERS_PATCHED" -ne 1 ] || [ -z "$CK_USERS_BACKUP" ]; then
        return 0
    fi
    local users_conf
    users_conf=$(ck_users_conf_path)
    if cp "$CK_USERS_BACKUP" "$users_conf" 2>/dev/null; then
        echo "已恢复 ClickHouse users.xml: $users_conf"
    else
        echo "(warn) 恢复 ClickHouse users.xml 失败, 原文件备份在: $CK_USERS_BACKUP" >&2
    fi
    CK_USERS_PATCHED=0
}

# 解析 CK 档位描述, 结果写入全局 CK_LEVEL_NAME / CK_LEVEL_PAIRS。
# 参数: $1=档位描述 "名称|开关1|开关2|..."，开关顺序与 CK_CACHE_SETTING_NAMES 一致
# 规则与 myscale 完全一致: 位置固定, 省略或留空 = 不配置该开关 (不写 users.xml);
#       至少配置一个; 值只能是 0/1; 依赖开关=1 时要求计划缓存总开关=1。
# 返回: 0 成功; 1 非法 (错误信息写 stderr)。
CK_LEVEL_NAME=""
CK_LEVEL_PAIRS=()
parse_ck_cache_spec() {
    local spec="$1" i v plan_cache=0 master
    local -a fields=()
    CK_LEVEL_NAME=""
    CK_LEVEL_PAIRS=()

    IFS='|' read -r -a fields <<< "$spec"
    CK_LEVEL_NAME="${fields[0]:-}"

    case "$CK_LEVEL_NAME" in
        ''|*[!A-Za-z0-9_.-]*)
            echo "  错误: 非法缓存档位名 '$CK_LEVEL_NAME' (只允许字母/数字/_.-)" >&2
            return 1 ;;
    esac
    if [ "${#fields[@]}" -gt $(( ${#CK_CACHE_SETTING_NAMES[@]} + 1 )) ]; then
        echo "  错误: 档位 $CK_LEVEL_NAME 字段过多: $spec" >&2
        return 1
    fi

    master=$(ck_plan_cache_master_name)
    for i in "${!CK_CACHE_SETTING_NAMES[@]}"; do
        v="${fields[$((i + 1))]:-}"
        [ -z "$v" ] && continue          # 未列出 => 不写该开关
        case "$v" in
            0|1) ;;
            *) echo "  错误: 档位 $CK_LEVEL_NAME 的 ${CK_CACHE_SETTING_NAMES[$i]} 只能是 0/1 (当前 '$v')" >&2
               return 1 ;;
        esac
        CK_LEVEL_PAIRS+=("${CK_CACHE_SETTING_NAMES[$i]}=$v")
        [ "${CK_CACHE_SETTING_NAMES[$i]}" = "$master" ] && plan_cache="$v"
    done

    if [ "${#CK_LEVEL_PAIRS[@]}" -eq 0 ]; then
        echo "  错误: 档位 $CK_LEVEL_NAME 没有配置任何开关 (至少写一个 0/1)" >&2
        return 1
    fi
    # 依赖计划缓存总开关的开关, 按"映射后的名字"判断
    for v in "${CK_LEVEL_PAIRS[@]}"; do
        if ck_setting_is_dependent "${v%%=*}" \
            && [ "${v#*=}" = "1" ] && [ "$plan_cache" != "1" ]; then
            echo "  错误: 档位 $CK_LEVEL_NAME 非法: ${v%%=*}=1 需要计划缓存总开关 (${master:-计划缓存}) =1" >&2
            return 1
        fi
    done
    return 0
}

# 把某一缓存档位写入 CK users.xml 的 <profiles><default>。
# 参数: $1=档位描述 (格式见 parse_ck_cache_spec)
# 做法与 myscale 一致: 用带注释标记的块承载"本档位列出的开关", 每次先删旧块再
#       插入新块, 因此不会累积重复配置, 也不会写入构建不支持的开关;
#       users.xml 其余内容 (含注释/格式) 原样保留。
# 返回: 0 成功; 1 参数/文件/写入失败。
apply_ck_cache_level() {
    local spec="$1" users_conf py
    parse_ck_cache_spec "$spec" || return 1
    local name="$CK_LEVEL_NAME"

    users_conf=$(ck_users_conf_path)
    if [ ! -f "$users_conf" ]; then
        echo "  错误: ClickHouse users.xml 不存在: $users_conf (可用 CK_USERS_CONF 指定)" >&2
        return 1
    fi
    py="${PYTHON:-python3}"

    if [ "$CK_USERS_PATCHED" -ne 1 ]; then
        CK_USERS_BACKUP="${users_conf}.benchmark.$(date '+%Y%m%d%H%M%S').bak"
        if ! cp "$users_conf" "$CK_USERS_BACKUP"; then
            echo "  错误: 备份 ClickHouse users.xml 失败: $users_conf" >&2
            CK_USERS_BACKUP=""
            return 1
        fi
        CK_USERS_PATCHED=1
        echo "  已备份 ClickHouse users.xml: $CK_USERS_BACKUP"
    fi

    if ! "$py" - "$users_conf" "${#CK_CACHE_SETTING_NAMES[@]}" "${CK_CACHE_SETTING_NAMES[@]}" "${CK_LEVEL_PAIRS[@]}" <<'PY'
import re
import sys

path = sys.argv[1]
name_count = int(sys.argv[2])
allowed = set(sys.argv[3:3 + name_count])
pairs = sys.argv[3 + name_count:]
rows = []
for pair in pairs:
    name, value = pair.split('=', 1)
    if name not in allowed:
        sys.exit('未知缓存开关: %s' % name)
    if value not in ('0', '1'):
        sys.exit('开关值只能是 0/1: %s' % pair)
    rows.append('            <%s>%s</%s>\n' % (name, value, name))

with open(path, encoding='utf-8') as fp:
    text = fp.read()

begin = '<!-- BEGIN clickhouse-benchmark cache settings -->'
end = '<!-- END clickhouse-benchmark cache settings -->'
# 先移除本脚本上次写入的块 (幂等), 再插入新块
text = re.sub(re.escape(begin) + r'.*?' + re.escape(end), '', text, flags=re.S)

block = begin + '\n' + ''.join(rows) + '            ' + end + '\n'
# 定位 <profiles> 后的第一个 <default> 开标签, 把块插到它后面
match = re.search(r'<profiles>.*?<default>', text, flags=re.S)
if not match:
    sys.exit('users.xml 中找不到 <profiles><default>')
pos = match.end()
text = text[:pos] + '\n' + block + text[pos:]
with open(path, 'w', encoding='utf-8') as fp:
    fp.write(text)
PY
    then
        echo "  错误: 写入 ClickHouse users.xml 失败: $users_conf" >&2
        return 1
    fi

    echo "  已写入 ClickHouse 缓存档位 $name: ${CK_LEVEL_PAIRS[*]} (未列出的开关不写入)"
}

# 重启 ClickHouse 使 users.xml 生效 (先按 config 路径整组停止, 再启动)。
restart_ck_server() {
    echo "  重启 ClickHouse 使缓存档位生效..."
    stop_ch_like clickhouse "$CK_CONF" "$CK_PORT"
    start_ch_like clickhouse "$CK_BIN" "$CK_CONF" "$CK_PORT" "$CK_STDOUT" || return 1
}

# 重启后核对"本档位列出的"开关是否真的生效。
# 与 myscale 同一逻辑: 只告警不失败 (某些构建不注册这些 setting, profile 里写了
# 也会被忽略; 那样各档位测出来会完全一样)。
# 参数: $1=档位描述。返回: 0 (始终)。
verify_ck_cache_level() {
    local spec="$1" out k v pair expected names=""
    local -A got=()
    local missing="" mismatch="" unknown="" found=0
    parse_ck_cache_spec "$spec" || return 0

    if [ ! -x "$CK_CLIENT" ]; then
        echo "  (warn) 找不到 CK_CLIENT ($CK_CLIENT), 跳过缓存开关生效性核对" >&2
        return 0
    fi
    for pair in "${CK_LEVEL_PAIRS[@]}"; do
        names+="${names:+,}'${pair%%=*}'"
    done
    out=$("$CK_CLIENT" client --host 127.0.0.1 --port "$CK_PORT" \
        --query "SELECT name, value FROM system.settings WHERE name IN ($names) FORMAT TSVRaw" \
        2>/dev/null) || true
    while IFS=$'\t' read -r k v; do
        [ -z "$k" ] && continue
        got["$k"]="$v"
        found=$((found + 1))
    done <<< "$out"

    for pair in "${CK_LEVEL_PAIRS[@]}"; do
        k="${pair%%=*}"
        expected="${pair#*=}"
        if [ -z "${got[$k]+x}" ]; then
            # 列表里没有: 用 SET 探针区分"未注册"和"注册了但列表不展示"
            if ck_cache_setting_supported "$k"; then
                unknown="${unknown} ${k}"
            else
                missing="${missing} ${k}"
            fi
        elif [ "${got[$k]}" != "$expected" ]; then
            mismatch="${mismatch} ${k}(期望 ${expected}, 实际 ${got[$k]})"
        fi
    done

    if [ -z "$missing" ] && [ -z "$mismatch" ] && [ -z "$unknown" ]; then
        echo "  ✓ ClickHouse 缓存开关已生效: ${CK_LEVEL_PAIRS[*]}"
    else
        [ -n "$missing" ] && echo "  (warn) ClickHouse 未注册这些 setting, 档位 $CK_LEVEL_NAME 可能不生效:${missing}" >&2
        [ -n "$mismatch" ] && echo "  (warn) 这些开关值与档位不符:${mismatch}" >&2
        [ -n "$unknown" ] && echo "  (warn) 这些开关已注册但 system.settings 未展示值, 无法核对:${unknown}" >&2
        [ "$found" -eq 0 ] && echo "  (warn) system.settings 查不到任何缓存开关, 请确认 ClickHouse 是否为带向量计划缓存的构建" >&2
    fi
    return 0
}

# 读取 CK 服务端已注册的缓存开关 (每行一个 name), 供"按档位"预检使用。
# 读取失败时打印错误, 便于定位"列表为空"的原因。
ck_supported_cache_settings() {
    [ -x "$CK_CLIENT" ] || return 0
    local err_file out rc names="" n
    for n in "${CK_CACHE_SETTING_NAMES[@]}"; do
        names+="${names:+,}'${n}'"
    done
    err_file=$(mktemp)
    out=$("$CK_CLIENT" client --host 127.0.0.1 --port "$CK_PORT" \
        --query "SELECT name FROM system.settings WHERE name IN ($names) FORMAT TSVRaw" \
        2>"$err_file")
    rc=$?
    if [ "$rc" -ne 0 ]; then
        echo "  (warn) 读取 ClickHouse system.settings 失败 (exit=$rc): $(tr '\n' ' ' < "$err_file" | cut -c1-300)" >&2
    fi
    rm -f "$err_file"
    printf '%s\n' "$out"
}

# 用 "SET <setting> = 0" 探测某个开关是否被 CK 当前构建注册。
# 与 myscale 同一理由: 部分构建/权限下 system.settings 列表不展示会话级 setting,
# 但 profile 里写它是合法的; 只有"列表查不到 + SET 报 UNKNOWN_SETTING"才是真正
# 不支持 (写 users.xml 会让服务端起不来)。
# 返回: 0=支持 (或存在但只读); 1=确认不支持。
ck_cache_setting_supported() {
    local key="$1" err rc
    [ -x "$CK_CLIENT" ] || return 0
    err=$("$CK_CLIENT" client --host 127.0.0.1 --port "$CK_PORT" \
        --query "SET $key = 0" 2>&1 >/dev/null)
    rc=$?
    [ "$rc" -eq 0 ] && return 0
    case "$err" in
        *UNKNOWN_SETTING*|*"Unknown setting"*)
            echo "  (info) SET $key 探针: 未注册 ($(printf '%s' "$err" | tr '\n' ' ' | cut -c1-200))" >&2
            return 1 ;;
        *)
            # 只读等其它错误说明 setting 存在, 只是当前会话不能改
            echo "  (warn) SET $key 探针失败, 按已注册处理: $(printf '%s' "$err" | tr '\n' ' ' | cut -c1-200)" >&2
            return 0 ;;
    esac
}

# 退出时恢复两个引擎的 users.xml: bash 的 EXIT trap 是覆盖语义, 因此用一个组合
# 函数把 myscale 原有的恢复动作与新加的 CK 恢复动作串起来 (MS 行为不变)。
restore_all_users() {
    restore_ms_users
    restore_ck_users
}
trap restore_all_users EXIT

# --------------------------------------------------------------------------- #
# session 模式: 会话级 setting + 逐档位清缓存
# --------------------------------------------------------------------------- #

# 每个档位开始前清空服务端各类缓存 (session 模式专用)。
# 逐条执行, 单条失败 (该构建不支持某种缓存) 只忽略不中断, 避免因构建差异整体失败。
# 参数: $1=引擎 (myscale|clickhouse)。返回: 0 (始终)。
drop_caches_for_engine() {
    local eng=$1 client port stmt
    case "$eng" in
        myscale)    client="$MS_CLIENT"; port="$MS_PORT" ;;
        clickhouse) client="$CK_CLIENT"; port="$CK_PORT" ;;
        *) return 0 ;;
    esac
    if [ ! -x "$client" ]; then
        echo "  (warn) 找不到客户端 ($client), 跳过清缓存" >&2
        return 0
    fi
    for stmt in "SYSTEM DROP QUERY CACHE" "SYSTEM DROP MARK CACHE" \
                "SYSTEM DROP UNCOMPRESSED CACHE" "SYSTEM DROP VECTOR QUERY PLAN CACHE"; do
        echo "  清缓存: $stmt"
        "$client" client --host 127.0.0.1 --port "$port" --query "$stmt" >/dev/null 2>&1 || true
    done
    return 0
}

# --------------------------------------------------------------------------- #
# 组合执行
# --------------------------------------------------------------------------- #
FAILS=0
OKS=0

# 清空日志; 失败返回 1(由调用方计入 FAILS 并跳过该组合, 不中断整个编排)
clear_log() {
    local log=$1
    if [ ! -f "$log" ]; then
        echo "(日志尚不存在, 首轮运行时创建: $log)"
        return 0
    fi
    if ! truncate -s 0 "$log" 2>/dev/null && ! : > "$log" 2>/dev/null; then
        echo "错误: 无法清空日志 $log (需要 root)" >&2
        return 1
    fi
    echo "已清空日志: $log"
}

# 结果 CSV 当前行数(文件不存在视为 0)
csv_rows() {
    [ -f "$1" ] && wc -l < "$1" | tr -d ' ' || echo 0
}

# 每个组合实际执行的轮数。
# 参数: $1 = 抽样向量条数 n。
# n=1 时每轮只用 1 条向量, 需要 RUNS 轮才能覆盖 RUNS 个不同向量;
# n>1 时单个 SQL 文件已含 n 条不同查询(如 1000 条), 重复跑多轮没有意义,
# 反而把耗时放大 RUNS 倍, 因此固定只跑 1 轮。
combo_rounds() {
    if [ "$1" = "1" ]; then
        echo "$RUNS"
    else
        echo 1
    fi
}

# pgvector 组合: [清日志] -> rounds 轮 pgvector-benchmark.sh -> [一次性日志分析]
# (方括号步骤仅 --with-analysis 时执行; 只出汇总 CSV, 不出图)
run_pgvector_combo() {
    local num=$1 n=$2 tname=$3 i rounds out_csv rc
    local -a bench_args=(-t "$num")
    [ -n "$n" ] && bench_args+=(-n "$n")
    rounds=$(combo_rounds "$n")
    if [ "$DO_ANALYSIS" -eq 1 ]; then
        clear_log "$PGLOG" || { FAILS=$((FAILS+1)); return; }
    fi
    for i in $(seq 1 "$rounds"); do
        echo ""
        echo "----- 第 $i/$rounds 轮 | 表$num($tname) n=${n:-基准脚本默认} -----"
        # 单条抽样(n=1): 第 i 轮传 SQL_SET=$i 固定组号文件名, 共 RUNS 组不同向量;
        # 默认 SQL_REGEN=1 每轮重新抽样生成(不复用)
        # 后台 + wait: 便于 INT/TERM trap 立即生效(见脚本顶部中断处理)
        if [ "$n" = "1" ]; then
            SQL_SET="$i" bash "$PG_BENCH" "${bench_args[@]}" &
        else
            bash "$PG_BENCH" "${bench_args[@]}" &
        fi
        CHILD_PID=$!
        wait "$CHILD_PID"; rc=$?
        CHILD_PID=""
        if [ "$rc" -eq 0 ]; then
            echo "  基准运行完成"
            OKS=$((OKS+1))
        else
            echo "  (warn) 基准运行失败(退出码 $rc)" >&2
            FAILS=$((FAILS+1))
        fi
    done
    # 全部轮次结束后一次性解析累计多轮日志(按格子平均合并), 只写汇总 CSV; 默认关闭。
    if [ "$DO_ANALYSIS" -eq 1 ]; then
        echo ""
        out_csv="$RESULTS_DIR/pgvector_log_analysis-${tname}-${n:-all}.csv"
        if "$PYTHON" "$PG_ANALYZE" --log "$PGLOG" --batches all --aggregate \
             --engine "$tname" --out "$out_csv"; then
            echo "  日志分析完成: $out_csv"
        else
            echo "  (warn) 日志分析失败" >&2
            FAILS=$((FAILS+1))
        fi
    fi
}

# CK/MS 组合: [记 CSV 行数 -> 清日志] -> rounds 轮对应引擎的基准脚本 -> [一次性分析]
# (方括号步骤仅 --with-analysis 时执行)
# 引擎按名字分派脚本: clickhouse -> clickhouse-benchmark.sh, myscale -> myscale-benchmark.sh
run_ch_combo() {
    local eng=$1 num=$2 n=$3 tname=$4
    local log_path csv_path port rows_pre rows_post batch_n out_csv i rounds rc bench
    # 表名优先: 768 数据上不同 m 的索引对比表不在基准脚本的"数据集表"白名单里,
    # -t <序号> 会被跳过(实测 -t 5 落到 Benchmark_960_1m); 基准脚本支持位置参数
    # 直接指定表名, 因此映射表里有确切表名时优先传名字。
    local -a bench_args=()
    if [ -n "$tname" ] && [ "$tname" != "result" ] && [ "$tname" != "unknown" ]; then
        bench_args+=("$tname")
    else
        bench_args+=(-t "$num")
    fi
    [ -n "$n" ] && bench_args+=(-n "$n")
    case "$eng" in
        clickhouse) log_path=$CK_LOG;  csv_path=$CK_RESULT_CSV; port=$CK_PORT; bench=$CH_BENCH ;;
        myscale)    log_path=$MS_LOG;  csv_path=$MS_RESULT_CSV; port=$MS_PORT; bench=$MS_BENCH ;;
    esac

    rows_pre=0
    rounds=$(combo_rounds "$n")
    if [ "$DO_ANALYSIS" -eq 1 ]; then
        rows_pre=$(csv_rows "$csv_path")
        clear_log "$log_path" || { FAILS=$((FAILS+1)); return; }
    fi
    for i in $(seq 1 "$rounds"); do
        echo ""
        echo "----- 第 $i/$rounds 轮 | 表$num($tname) n=${n:-基准脚本默认} -----"
        # stdin 注水: 第1行=距离函数选择, 第2行=索引未生效确认
        # 引擎脚本已固定自己的引擎, 这里只透传端口以免与配置里的自定义端口不一致;
        # CACHE_LEVEL 传给 myscale-benchmark.sh, 仅用于写 CSV 的 cache_level 列;
        # CACHE_SESSION_SETTINGS 只在 session 模式非空 (会话级 --name=value)。
        # 后台 + wait: 便于 INT/TERM trap 立即生效(见脚本顶部中断处理)
        printf '%s\n%s\n' "$CH_DIST" "$CH_CONFIRM" | \
                CACHE_LEVEL="$CACHE_LEVEL" PORT="$port" \
                CACHE_SESSION_SETTINGS="$CACHE_SESSION_SETTINGS" \
                bash "$bench" "${bench_args[@]}" &
        CHILD_PID=$!
        wait "$CHILD_PID"; rc=$?
        CHILD_PID=""
        if [ "$rc" -eq 0 ]; then
            echo "  基准运行完成"
            OKS=$((OKS+1))
        else
            echo "  (warn) 基准运行失败(退出码 $rc)" >&2
            FAILS=$((FAILS+1))
        fi
    done

    # 全部轮次结束后一次性解析: --batch=本轮组合新增 CSV 行数, 精确对齐日志尾部;
    # 默认关闭, 避免覆盖已有分析输出
    if [ "$DO_ANALYSIS" -eq 1 ]; then
        rows_post=$(csv_rows "$csv_path")
        batch_n=$(( rows_post - rows_pre ))
        # 表头变化(如 REPEAT 变了)会让 clickhouse-benchmark.sh 的 ensure_csv 把旧 CSV
        # 改名备份并新建文件, 行数差因此变成负数; 此时新文件只含本轮数据, 按它的
        # 数据行数(去掉表头)分析, 不跳过。
        if [ "$batch_n" -le 0 ] && [ "$rows_post" -gt 1 ]; then
            batch_n=$(( rows_post - 1 ))
            echo "  (info) 结果 CSV 已重建($rows_pre -> $rows_post 行), 按新文件 $batch_n 行分析" >&2
        fi
        out_csv="$RESULTS_DIR/${eng}-${tname}-log-analysis-${n:-all}.csv"
        # MyScale 会按缓存档位反复跑同一张表, 输出名带上档位避免互相覆盖
        if [ "$eng" = "myscale" ]; then
            out_csv="$RESULTS_DIR/${eng}-${tname}-${CACHE_LEVEL}-log-analysis-${n:-all}.csv"
        fi
        echo ""
        if [ "$batch_n" -le 0 ]; then
            echo "  (warn) 结果 CSV 未新增行($rows_pre -> $rows_post), 跳过日志分析" >&2
            FAILS=$((FAILS+1))
        elif "$PYTHON" "$CH_ANALYZE" --db "$eng" --log "$log_path" --csv "$csv_path" \
                 --batch "$batch_n" --out "$out_csv" >/dev/null; then
            echo "  分析完成: 批次=$batch_n, 输出 $out_csv"
        else
            echo "  (warn) 日志分析失败" >&2
            FAILS=$((FAILS+1))
        fi
    fi
}

# 为当前 cache_level 准备一个新的 myscale 日志切片目录。
# 只在 --with-analysis 时启用; 每个档位一个目录, 避免不同缓存档位的日志混在一起。
# 返回: 0 (目录可用或未启用分析); 1 (需要分析但目录创建失败)。
prepare_ms_slice_dir() {
    if [ "$DO_ANALYSIS" -ne 1 ]; then
        LOG_SLICE_DIR=""
        return 0
    fi
    LOG_SLICE_DIR="${RESULTS_DIR}/log-slices/$(date +%Y%m%d%H%M%S)-${CACHE_LEVEL}"
    if ! mkdir -p "$LOG_SLICE_DIR"; then
        echo "  (warn) 无法创建日志切片目录: $LOG_SLICE_DIR" >&2
        LOG_SLICE_DIR=""
        return 1
    fi
    echo "  日志切片目录: $LOG_SLICE_DIR"
    return 0
}

# MyScale 组合: 预热/清空日志由 myscale-benchmark.sh 按组完成;
# 本函数负责多轮调用, 并在全部轮次后按 manifest.tsv 逐个切片做日志分析。
# 分析产物: <out>.csv (每段一行, 阶段列) + <out>.stages.csv (每阶段一行明细)。
run_ms_combo() {
    local num=$1 n=$2 tname=$3
    local rounds i rc
    # 同 run_ch_combo: 有确切表名时用位置参数, 避免 -t 序号落到白名单里的错表。
    local -a bench_args=()
    if [ -n "$tname" ] && [ "$tname" != "result" ] && [ "$tname" != "unknown" ]; then
        bench_args+=("$tname")
    else
        bench_args+=(-t "$num")
    fi
    [ -n "$n" ] && bench_args+=(-n "$n")
    rounds=$(combo_rounds "$n")

    for i in $(seq 1 "$rounds"); do
        echo ""
        echo "----- 第 $i/$rounds 轮 | 表$num($tname) n=${n:-基准脚本默认} cache_level=$CACHE_LEVEL -----"
        if [ "$DO_ANALYSIS" -eq 1 ]; then
            printf '%s\n%s\n' "$CH_DIST" "$CH_CONFIRM" | \
                CACHE_LEVEL="$CACHE_LEVEL" PORT="$MS_PORT" \
                CACHE_SESSION_SETTINGS="$CACHE_SESSION_SETTINGS" \
                LOG_PATH="$MS_LOG" LOG_SLICE_DIR="$LOG_SLICE_DIR" \
                bash "$MS_BENCH" "${bench_args[@]}" &
        else
            printf '%s\n%s\n' "$CH_DIST" "$CH_CONFIRM" | \
                CACHE_LEVEL="$CACHE_LEVEL" PORT="$MS_PORT" \
                CACHE_SESSION_SETTINGS="$CACHE_SESSION_SETTINGS" \
                bash "$MS_BENCH" "${bench_args[@]}" &
        fi
        CHILD_PID=$!
        wait "$CHILD_PID"; rc=$?
        CHILD_PID=""
        if [ "$rc" -eq 0 ]; then
            echo "  基准运行完成"
            OKS=$((OKS+1))
        else
            echo "  (warn) 基准运行失败(退出码 $rc)" >&2
            FAILS=$((FAILS+1))
        fi
    done
}

# 汇总某张表的全部切片: 每张表只写两个 CSV (单次汇总 + 详情汇总)。
# manifest 由基准脚本在每组预热/切片时登记, 这里按表一次性分析并清空。
# 参数: $1=表名 (用于日志提示; 实际表名以 manifest 为准)。
analyze_ms_table() {
    local tname=$1 manifest="$LOG_SLICE_DIR/manifest.tsv"
    if [ ! -s "$manifest" ]; then
        echo "  (warn) 没有生成日志切片, 跳过分析: $manifest" >&2
        FAILS=$((FAILS+1))
        return 1
    fi
    echo ""
    echo "  日志分析 (整表汇总):"
    if "$PYTHON" "$CH_ANALYZE" --db myscale --manifest "$manifest" \
         --out-dir "$RESULTS_DIR" --cache-level "$CACHE_LEVEL"; then
        echo "    ✓ 已输出每表两个 CSV: myscale-${CACHE_LEVEL}-<表>-log-analysis.csv / .stages.csv"
    else
        echo "    (warn) 日志分析失败" >&2
        FAILS=$((FAILS+1))
        return 1
    fi
    # 本表已消费, 清空 manifest, 避免下一张表重复分析
    : > "$manifest"
    return 0
}

START_ALL=$(date +%s)
ROW_COUNTS_LABEL="${ROW_COUNTS[*]:-基准脚本默认}"
if [ "$DO_ANALYSIS" -eq 1 ]; then
    echo ">>> 编排开始: 类型=[${ENGINE_TYPES[*]}] 抽样条数=[${ROW_COUNTS_LABEL}] 每组合跑 ${RUNS} 轮 | 日志分析: 开启"
else
    echo ">>> 编排开始: 类型=[${ENGINE_TYPES[*]}] 抽样条数=[${ROW_COUNTS_LABEL}] 每组合跑 ${RUNS} 轮 | 日志分析: 关闭 (加 --with-analysis 开启)"
fi

# 跑完某引擎的全部 表 × 抽样条数 组合 (服务端由调用方准备好)
run_tables_for_engine() {
    local eng=$1
    local -a tables=() counts=()
    local num n tname combo_start nlabel
    case "$eng" in
        pgvector)           tables=("${PG_TABLE_NUMS[@]}") ;;
        clickhouse|myscale) tables=("${CH_TABLE_NUMS[@]}") ;;
        *) echo "错误: 未知数据库类型 $eng (可选 pgvector/myscale/clickhouse)" >&2
           return 1 ;;
    esac
    # --tables 显式给出时统一覆盖所有类型的默认表序号
    [ "${#USER_TABLES[@]}" -gt 0 ] && tables=("${USER_TABLES[@]}")
    # 未显式 -n 时不传 -n, 让基准脚本使用它自己的 ROW_COUNTS
    if [ "${#ROW_COUNTS[@]}" -gt 0 ]; then
        counts=("${ROW_COUNTS[@]}")
    else
        counts=("")
    fi

    for num in "${tables[@]}"; do
        if [ "$eng" = "pgvector" ]; then
            tname="${PG_TABLE_NAMES[$num]:-}"
        else
            tname="${CH_TABLE_NAMES[$num]:-}"
        fi
        if [ -z "$tname" ]; then
            echo "  (warn) 表序号 $num 不在 $eng 的映射表中, 输出命名将用占位名; 可在脚本内补充"
            if [ "$eng" = "pgvector" ]; then tname="unknown"; else tname="result"; fi
        fi
        for n in "${counts[@]}"; do
            nlabel="${n:-基准脚本默认}"
            echo ""
            if [ "$eng" = "myscale" ]; then
                echo "===== 组合: $eng 表$num($tname) 抽样条数=$nlabel cache_level=$CACHE_LEVEL ====="
            else
                echo "===== 组合: $eng 表$num($tname) 抽样条数=$nlabel ====="
            fi
            combo_start=$(date +%s)
            if [ "$eng" = "pgvector" ]; then
                run_pgvector_combo "$num" "$n" "$tname"
            elif [ "$eng" = "myscale" ]; then
                run_ms_combo "$num" "$n" "$tname"
            else
                run_ch_combo "$eng" "$num" "$n" "$tname"
            fi
            echo "===== 组合完成: $tname n=$nlabel, 耗时 $(( $(date +%s) - combo_start ))s ====="
        done
        # 该表全部 抽样条数 跑完后一次性汇总: 每表只输出两个 CSV
        if [ "$eng" = "myscale" ] && [ "$DO_ANALYSIS" -eq 1 ]; then
            analyze_ms_table "$tname" || true
        fi
    done
}

# 预校验: CACHE_LEVELS 的格式必须在动服务端之前就合法 (非法档位直接退出)
if [ "$MANAGE_SERVER" -eq 1 ]; then
    for _eng in "${ENGINE_TYPES[@]}"; do
        [ "$_eng" = "myscale" ] || continue
        for _spec in "${CACHE_LEVELS[@]}"; do
            parse_ms_cache_spec "$_spec" \
                || { echo "错误: 非法缓存档位: $_spec" >&2; exit 1; }
        done
        break
    done
fi

# 预校验: CK 的档位格式同样在动服务端之前先过一遍。
# 与 myscale 不同的是这里不直接退出: 默认 CACHE_LEVELS 是按 myscale 口径写的,
# 映射到 CK 的名字后可能有档位违反依赖规则; 那种档位在正式流程里会被跳过并计入
# 失败, 这里只提前打印提示, 避免因为一份共用列表把整个编排打断。
if [ "$MANAGE_SERVER" -eq 1 ]; then
    for _eng in "${ENGINE_TYPES[@]}"; do
        [ "$_eng" = "clickhouse" ] || continue
        for _spec in "${CACHE_LEVELS[@]}"; do
            parse_ck_cache_spec "$_spec" \
                || echo "  (warn) CK 缓存档位按当前名字映射非法, 运行时将跳过: $_spec" >&2
        done
        break
    done
fi

for eng in "${ENGINE_TYPES[@]}"; do
    case "$eng" in
        pgvector|clickhouse|myscale) ;;
        *) echo "错误: 未知数据库类型 $eng (可选 pgvector/myscale/clickhouse)" >&2
           FAILS=$((FAILS+1)); continue ;;
    esac

    if [ "$eng" = "myscale" ]; then
        # session 模式: 不写 users.xml、不重启服务端, 档位开关以会话级 setting
        # (--name=value) 下发给 myscale-benchmark.sh; 每个档位前清一次缓存。
        if [ "$CACHE_APPLY_MODE" = "session" ]; then
            echo ""
            echo "===== 服务端准备: myscale (session 模式: 会话级 setting, 不改配置/不重启) ====="
            if [ "$MANAGE_SERVER" -eq 1 ]; then
                if ! ensure_server myscale; then
                    echo "错误: MyScale 服务端准备失败, 跳过 myscale 全部档位" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
            fi
            if [ ! -x "$MS_CLIENT" ]; then
                echo "错误: 找不到 MS_CLIENT ($MS_CLIENT), 无法做 SET 探针, 跳过 myscale" >&2
                FAILS=$((FAILS+1))
                continue
            fi
            for cache_spec in "${CACHE_LEVELS[@]}"; do
                if ! parse_ms_cache_spec "$cache_spec"; then
                    echo "错误: 缓存档位格式非法, 跳过: $cache_spec" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
                CACHE_LEVEL="$CACHE_LEVEL_NAME"
                # 会话级可用性检查: 只用 SET 探针 (不看 system.settings 列表展示)
                missing=""
                for _pair in "${CACHE_LEVEL_PAIRS[@]}"; do
                    ms_cache_setting_supported "${_pair%%=*}" \
                        || missing="${missing} ${_pair%%=*}"
                done
                if [ -n "$missing" ]; then
                    echo ""
                    echo "错误: 缓存档位 $CACHE_LEVEL 的 setting 无法在会话级设置:${missing}" >&2
                    echo "      该档位会跳过 (session 模式下不改 users.xml)。" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
                # 开关对 -> 空格分隔的 name=value 串 (基准脚本转成 --name=value)
                CACHE_SESSION_SETTINGS=""
                for _pair in "${CACHE_LEVEL_PAIRS[@]}"; do
                    CACHE_SESSION_SETTINGS+="${CACHE_SESSION_SETTINGS:+ }$_pair"
                done
                echo ""
                echo "===== MyScale 缓存档位 (session): $CACHE_LEVEL ($CACHE_SESSION_SETTINGS) ====="
                drop_caches_for_engine myscale
                prepare_ms_slice_dir || true
                run_tables_for_engine myscale
            done
            continue
        fi
        # config 模式: 每个缓存档位改 users.xml -> 重启服务端 -> 跑全部组合
        if [ "$MANAGE_SERVER" -eq 1 ]; then
            # 先确保服务端以"当前配置"跑起来, 才能预检缓存开关是否存在。
            # 若直接写 profile 而构建里没有这些 setting, users.xml 会让服务端起不来。
            echo ""
            echo "===== 服务端准备: myscale (预检缓存开关) ====="
            if ! ensure_server myscale; then
                echo "错误: MyScale 服务端准备失败, 跳过 myscale 全部档位" >&2
                FAILS=$((FAILS+1))
                continue
            fi
            # 只读取一次已注册开关, 逐档位按"该档位列出的开关"判定是否可应用。
            if [ ! -x "$MS_CLIENT" ]; then
                echo "错误: 找不到 MS_CLIENT ($MS_CLIENT), 无法预检缓存开关, 跳过 myscale" >&2
                FAILS=$((FAILS+1))
                continue
            fi
            supported_settings=$(ms_supported_cache_settings)
            if [ -n "$supported_settings" ]; then
                echo "  服务端已注册的缓存开关: $(printf '%s' "$supported_settings" | tr '\n' ' ')"
            else
                echo "  (warn) system.settings 未返回缓存开关列表, 改用 SET 探针逐个判定" >&2
            fi
            for cache_spec in "${CACHE_LEVELS[@]}"; do
                if ! parse_ms_cache_spec "$cache_spec"; then
                    echo "错误: 缓存档位格式非法, 跳过: $cache_spec" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
                CACHE_LEVEL="$CACHE_LEVEL_NAME"
                missing=""
                for _pair in "${CACHE_LEVEL_PAIRS[@]}"; do
                    _key="${_pair%%=*}"
                    # 列表里查到就直接通过; 查不到再用 SET 探针做最终判定
                    printf '%s\n' "$supported_settings" | grep -qx -- "$_key" && continue
                    ms_cache_setting_supported "$_key" || missing="${missing} ${_key}"
                done
                if [ -n "$missing" ]; then
                    echo ""
                    echo "错误: 缓存档位 $CACHE_LEVEL 需要未注册的 setting:${missing}" >&2
                    echo "      该档位会跳过 (不写 users.xml, 避免服务端无法启动)。" >&2
                    echo "      请从 CACHE_LEVELS 中删掉这些开关: 未列出的开关不会被写入。" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
                echo ""
                echo "===== MyScale 缓存档位: $CACHE_LEVEL ($cache_spec) ====="
                if ! apply_ms_cache_level "$cache_spec"; then
                    echo "错误: 应用缓存档位 $CACHE_LEVEL 失败, 跳过该档位" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
                if ! restart_ms_server; then
                    echo "错误: 重启 MyScale 失败, 跳过档位 $CACHE_LEVEL" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
                verify_ms_cache_level "$cache_spec"
                prepare_ms_slice_dir || true
                run_tables_for_engine myscale
            done
        else
            # --no-server: 假定外部已按目标档位配置好服务端, 不改配置/不重启
            CACHE_LEVEL="external"
            echo ""
            echo "===== MyScale (--no-server): 不修改 users.xml, cache_level=external ====="
            prepare_ms_slice_dir || true
            run_tables_for_engine myscale
        fi
        continue
    fi

    # clickhouse: 与 myscale 并列, 每个缓存档位改 users.xml -> 重启服务端 -> 跑全部组合
    if [ "$eng" = "clickhouse" ]; then
        # session 模式: 与 myscale 同一套会话级做法 (不改配置/不重启)
        if [ "$CACHE_APPLY_MODE" = "session" ]; then
            echo ""
            echo "===== 服务端准备: clickhouse (session 模式: 会话级 setting, 不改配置/不重启) ====="
            if [ "$MANAGE_SERVER" -eq 1 ]; then
                if ! ensure_server clickhouse; then
                    echo "错误: ClickHouse 服务端准备失败, 跳过 clickhouse 全部档位" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
            fi
            if [ ! -x "$CK_CLIENT" ]; then
                echo "错误: 找不到 CK_CLIENT ($CK_CLIENT), 无法做 SET 探针, 跳过 clickhouse" >&2
                FAILS=$((FAILS+1))
                continue
            fi
            for cache_spec in "${CACHE_LEVELS[@]}"; do
                if ! parse_ck_cache_spec "$cache_spec"; then
                    echo "错误: 缓存档位格式非法, 跳过: $cache_spec" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
                CACHE_LEVEL="$CK_LEVEL_NAME"
                # 会话级可用性检查: 只用 SET 探针
                missing=""
                for _pair in "${CK_LEVEL_PAIRS[@]}"; do
                    ck_cache_setting_supported "${_pair%%=*}" \
                        || missing="${missing} ${_pair%%=*}"
                done
                if [ -n "$missing" ]; then
                    echo ""
                    echo "错误: 缓存档位 $CACHE_LEVEL 的 setting 无法在会话级设置:${missing}" >&2
                    echo "      该档位会跳过 (session 模式下不改 users.xml)。" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
                CACHE_SESSION_SETTINGS=""
                for _pair in "${CK_LEVEL_PAIRS[@]}"; do
                    CACHE_SESSION_SETTINGS+="${CACHE_SESSION_SETTINGS:+ }$_pair"
                done
                echo ""
                echo "===== ClickHouse 缓存档位 (session): $CACHE_LEVEL ($CACHE_SESSION_SETTINGS) ====="
                drop_caches_for_engine clickhouse
                prepare_ck_slice_dir || true
                run_tables_for_engine clickhouse
            done
            continue
        fi
        if [ "$MANAGE_SERVER" -eq 1 ]; then
            # 先确保服务端以"当前配置"跑起来, 才能预检缓存开关是否存在。
            # 若直接写 profile 而构建里没有这些 setting, users.xml 会让服务端起不来。
            echo ""
            echo "===== 服务端准备: clickhouse (预检缓存开关) ====="
            if ! ensure_server clickhouse; then
                echo "错误: ClickHouse 服务端准备失败, 跳过 clickhouse 全部档位" >&2
                FAILS=$((FAILS+1))
                continue
            fi
            if [ ! -x "$CK_CLIENT" ]; then
                echo "错误: 找不到 CK_CLIENT ($CK_CLIENT), 无法预检缓存开关, 跳过 clickhouse" >&2
                FAILS=$((FAILS+1))
                continue
            fi
            # 只读取一次已注册开关, 逐档位按"该档位列出的开关"判定是否可应用。
            ck_supported_settings=$(ck_supported_cache_settings)
            if [ -n "$ck_supported_settings" ]; then
                echo "  服务端已注册的缓存开关: $(printf '%s' "$ck_supported_settings" | tr '\n' ' ')"
            else
                echo "  (warn) system.settings 未返回缓存开关列表, 改用 SET 探针逐个判定" >&2
            fi
            for cache_spec in "${CACHE_LEVELS[@]}"; do
                if ! parse_ck_cache_spec "$cache_spec"; then
                    echo "错误: 缓存档位格式非法, 跳过: $cache_spec" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
                CACHE_LEVEL="$CK_LEVEL_NAME"
                missing=""
                for _pair in "${CK_LEVEL_PAIRS[@]}"; do
                    _key="${_pair%%=*}"
                    # 列表里查到就直接通过; 查不到再用 SET 探针做最终判定
                    printf '%s\n' "$ck_supported_settings" | grep -qx -- "$_key" && continue
                    ck_cache_setting_supported "$_key" || missing="${missing} ${_key}"
                done
                if [ -n "$missing" ]; then
                    echo ""
                    echo "错误: 缓存档位 $CACHE_LEVEL 需要未注册的 setting:${missing}" >&2
                    echo "      该档位会跳过 (不写 users.xml, 避免服务端无法启动)。" >&2
                    echo "      请从 CACHE_LEVELS 中删掉这些开关: 未列出的开关不会被写入。" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
                echo ""
                echo "===== ClickHouse 缓存档位: $CACHE_LEVEL ($cache_spec) ====="
                if ! apply_ck_cache_level "$cache_spec"; then
                    echo "错误: 应用缓存档位 $CACHE_LEVEL 失败, 跳过该档位" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
                if ! restart_ck_server; then
                    echo "错误: 重启 ClickHouse 失败, 跳过档位 $CACHE_LEVEL" >&2
                    FAILS=$((FAILS+1))
                    continue
                fi
                verify_ck_cache_level "$cache_spec"
                prepare_ck_slice_dir || true
                run_tables_for_engine clickhouse
            done
        else
            # --no-server: 假定外部已按目标档位配置好服务端, 不改配置/不重启
            CACHE_LEVEL="external"
            echo ""
            echo "===== ClickHouse (--no-server): 不修改 users.xml, cache_level=external ====="
            prepare_ck_slice_dir || true
            run_tables_for_engine clickhouse
        fi
        continue
    fi

    # pgvector
    if [ "$MANAGE_SERVER" -eq 1 ]; then
        echo ""
        echo "===== 服务端准备: $eng ====="
        if ! ensure_server "$eng"; then
            echo "错误: $eng 服务端准备失败, 跳过该类型全部组合" >&2
            FAILS=$((FAILS+1))
            continue
        fi
    fi
    CACHE_LEVEL="not_recorded"
    run_tables_for_engine "$eng"
done

echo ""
echo ">>> 编排结束: 总耗时 $(( $(date +%s) - START_ALL ))s, 成功 $OKS 次, 失败 $FAILS 次"
[ "$FAILS" -eq 0 ] || exit 1
exit 0
