#!/bin/bash
#
# MyScale 向量查询性能基准测试脚本 (bash 版)
# 支持录入表名，根据表名自动生成SQL，测试结果写入CSV
#
# 用法:
#   ./myscale-benchmark.sh [选项] [表名1] [表名2] ...
#
# 选项:
#   -t, --tables <序号序列>     数据表序号, 空格/逗号分隔 (如 "1 3 5" 或 "1,3,5"),
#                               序号对应 `-l` 列出的表; 也可直接用位置参数传表名
#   -n, --row-counts <数值序列> 随机抽样向量条数 (即每个 SQL 文件的查询条数),
#                               空格/逗号分隔, 覆盖 ROW_COUNTS/ROW_COUNTS_OVERRIDE
#   -l, --list                 列出库中含向量列的表及序号后退出
#   -h, --help                 显示本帮助
#   位置参数                    表名 (与 -t 二选一, 可混用)
#
# 示例:
#   ./myscale-benchmark.sh -l
#   ./myscale-benchmark.sh -t "1 2" -n "100 1000"
#   ./myscale-benchmark.sh -n "100 1000" benchmark_1536_1m benchmark_768_1m
#
# MyScale 专属配置 (环境变量):
#   MYS_SCALE_EF       distance() 检索参数 ef_s (默认 100)
#   MYS_SEARCH_PARAMS  额外检索参数, 逗号分隔, 如 MYS_SEARCH_PARAMS="k=20,alpha=16"
#
# ---- 缓存开关的处理方式 (与旧版不同) ----
#   本脚本不再包含 SETTINGS_GROUPS, 也不再生成/下发任何 `SETTINGS ...` 子句:
#   逐条查询的内联 SETTINGS 会带来额外的解析开销, 且与"服务端配置决定缓存行为"
#   的实验口径冲突。计划缓存/结果缓存/CAST 等开关统一由 run-benchmark-loop.sh
#   修改 MyScale 的 users.xml (default profile) 后重启服务端来生效; 本脚本只通过
#   环境变量 CACHE_LEVEL 记录当前档位名, 写入 CSV 的 cache_level 列, 不改变行为。
#   因此直接单独运行本脚本时, 缓存状态完全取决于服务端当前配置, cache_level 记
#   not_recorded。
#
# ---- 缓存模式 / 向量参数化 (PLAN_MODES) ----
#   唯一的 SQL 层对比维度 (可用 PLAN_MODES_OVERRIDE 覆盖):
#     raw     = MyScale 支持的原始写法: 向量字面量 [...] 直接内联进 SQL;
#     prepare = 自带参数化写法: 整段向量换成 ClickHouse 查询参数, 由同会话的
#               `SET param_<名> = '<向量文本>';` 绑定后执行, 查询文本本身不含向量。
#   两种模式都由 clickhouse-benchmark 实测 QPS 与延迟, 口径一致:
#     - raw: 单进程 --concurrency <C>, 与旧版相同;
#     - prepare: clickhouse-benchmark 既不接受 --param_* 参数, 连接之间又共享查询
#       队列(无法保证 SET 与 SELECT 落在同一连接), 因此改为启动 <C> 个
#       `--concurrency 1` 进程, 每个进程各自按文件顺序先 SET 再 SELECT;
#       QPS = 各进程 QPS 之和 × SELECT 行占比 (1:1 文件即 /2), 只统计 SELECT;
#       mean = 各进程 mean 的平均 × 2 (一次 SET+SELECT 的总耗时), p95/p99 取原值。
#       prepare 文件里每条 raw SQL 对应一条 SET 绑定 + 一条 SELECT (1:1),
#       因此行数恒为 raw 的 2 倍 (mixed 3N->6N, normal_random 2N->4N)。
#
#   参数约定 (按 sql_type 保留原形态的解析路径, 只把"向量"这一段整体参数化):
#     数组族 normal / normal_random / cast_array / type_hint / mixed 的数组行:
#       占位符 {vec:Array(Float32)}, 绑定值 '[f1,f2,...]';
#     文本族 cast / raw_bytes / raw_bytes_x:
#       占位符 {vec_text:String}, 绑定值 '[f1,f2,...]' 或 IEEE754 hex 串;
#     mixed 每个向量生成 3 组 SET + SELECT, 依次对应 normal(数组参数) /
#       cast(字符串参数) / cast_array(数组参数), 与 raw mixed 的 3 条语句一一对应;
#     raw_bytes_x 的 x'...' 是字面量语法无法参数化, 统一退回 unhex(...) 形态。
#   参数名固定为 vec / vec_text (不按向量编号区分), 因此每个向量的查询文本
#   完全相同, 计划缓存/查询树缓存只保留一份 —— 这正是"prepare/execute"语义。
#   若按向量编号命名 (vec_1..vec_N), 文本各不相同, 缓存会累积 N 份条目,
#   长时间运行时 build query tree 会越来越慢。
#
# 测试维度 (从外到内): engine × concurrency × sql_type × plan_mode × table
#   × row_count × repeat
#   mixed 形态: 每条样本向量按 normal、cast、cast_array 三种写法连续生成 3 条语句,
#   因此 mixed_<count>.sql 共 3 x count 条语句, 三种写法逐条交错出现, 用于在一个
#   文件内混合评估三种字面量写法。
#   normal_random 形态: normal 写法, 在 `id,` 之后依次追加 1、2、...、N 个空格
#   (第 i 条语句 i 个空格), 每个文件生成 2 × ROW_COUNTS 条语句。
#   prepare 文件的行数恒为对应 raw 文件的 2 倍: 每条 raw SQL 都有一条 SET 绑定
#   紧随一条 SELECT (mixed: 3N -> 6N, normal_random: 2N -> 4N, 其余: N -> 2N)。
#
# 延迟指标 (CSV 末尾三列, 单位毫秒):
#   p95_time_ms / p99_time_ms  直接解析 `clickhouse benchmark` 结束报告里的百分位行
#                              (上游写 "95%"/"99%", MyScale fork 写 "95.000%"/"99.000%",
#                              两种写法都按数值匹配; 单位 sec./ms. 由报告自己标注,
#                              脚本按单位换算成毫秒)。
#   mean_time_ms               优先解析 MyScale 报告里的 "Avg Latency" 行;
#                              缺失时按 concurrency / QPS 推导 (并发>1 时是近似平均
#                              服务时间, 不是精确测量值)。
#   prepare 模式为多进程测量: 延迟取各进程报告的均值 (SET 行按占比计入, 占比很小)。
#   每次 repeat 各解析一份, 写入 CSV 的是各次运行去掉最大/最小值后的均值
#   (与 qps_avg 同口径); 某次运行失败时不参与延迟统计, 全部失败则记 0.000。
#   注意: MyScale fork 支持 --use-millisecond-time, 脚本固定加上,
#   报告按毫秒输出 (3 位小数, 分辨率 0.001 ms), 因此延迟列带小数。
#
# ---- 用途与整体流程 ----
#   1) Step 1    读取表名 (-t 序号 / 位置参数 / -h 帮助)
#   2) Step 2    按所选表的索引类型/度量自动选择距离函数与排序方向
#   3) Step 2.5  检测向量索引是否真正生效 (未生效时询问是否继续)
#   4) Step 3    按 表 × sql_type × row_count 采样生成 raw / prepare 两类 SQL 文件
#   5) Step 4    逐 表 × sql_type × plan_mode × ... 运行 clickhouse-benchmark:
#                每开始一个新测试组 (换表/换形态/换 plan_mode/换条数/换并发)
#                先执行一条预热查询, 等它结束后再正式测量
#                (启用日志切片时, 预热后立刻清空服务端日志)
#
# ---- 参数 ----
#   $1..$n   表名 (可多个); 或用 -t <序号序列> 按编号选择。表须位于 default 库。
#
# ---- 环境变量 ----
#   CLICKHOUSE                     clickhouse 可执行文件路径 (MyScale fork)
#   HOST / PORT                    native 地址/端口 (默认 127.0.0.1:9100)
#   MYS_SCALE_EF                   MyScale distance() 的 ef_s (默认 100)
#   MYS_SEARCH_PARAMS              MyScale 额外检索参数, 逗号分隔
#   TIMELIMIT                      单次 benchmark 时长 (秒, 默认 10)
#   REPEAT                         每个组合重复次数 (默认 1)
#   LOG_PATH                       服务端 err 日志路径 (仅日志切片/分析时使用)
#   LOG_SLICE_DIR                  非空则启用日志切片: 每组预热→清空日志→测量,
#                                  组结束后把该组日志追加到独立切片文件, 并在
#                                  manifest.tsv 登记元数据, 供分析脚本读取
#   OUTPUT_CSV                     结果 CSV 路径 (默认 results/csv/<engine>-benchmark-results.csv)
#   SQL_DIR                        生成 SQL 的目录 (默认 bash-test/sql-bench/myscale-query-forms)
#   SQL_REGEN                      SQL 文件重建策略 (默认 1):
#                                  1=每次运行都重新抽样生成 (默认; 保证查询向量随机,
#                                    且与当前索引/度量一致);
#                                  auto = n=1 每次重新采样生成; n>1 复用已有文件
#                                         (大样本均值稳定, 免重复采样; 文件缺失/为空/
#                                         距离函数与本次选择不一致时仍会重建);
#                                  0=全部复用 (校验同上)
#   TOP_K                          ORDER BY ... LIMIT 的 k (默认 10)
#   CACHE_LEVEL                    当前服务端缓存档位名 (仅写入 CSV, 默认 not_recorded)
#   CACHE_SESSION_SETTINGS         会话级缓存开关 (空格分隔的 name=value, 默认空):
#                                  非空时逐个转成 --name=value 加到 benchmark 调用与
#                                  每组预热查询上 (run-benchmark-loop.sh 的 session 模式)
#   SQL_TYPES_OVERRIDE             空格分隔, 整体替换 SQL_TYPES 数组
#   ROW_COUNTS_OVERRIDE            空格分隔, 整体替换 ROW_COUNTS 数组
#   CONCURRENCIES_OVERRIDE         空格分隔, 整体替换 CONCURRENCIES 数组
#   PLAN_MODES_OVERRIDE            空格分隔, 整体替换 PLAN_MODES (raw / prepare)
#
# ---- 依赖命令 ----
#   clickhouse (client / benchmark 子命令), awk, sed, grep, sort, wc, mktemp;
#   python3 仅 MyScale 的 raw_bytes 形态需要把 float 转 IEEE754 hex 时调用;
#   column 仅用于末尾预览, 缺失时回退为 tail。
#
# ---- 输出文件 ----
#   $OUTPUT_CSV                                     每个组合一行的结果
#   $SQL_DIR/<table>_<sql_type>_<count>.sql          采样生成的原始查询 (raw, 内联字面量)
#   $SQL_DIR/<table>_<sql_type>_prepare_<count>.sql  向量整体参数化的查询 (prepare):
#                                                    先 SET param_* 绑定块, 再重复 SELECT 块
#   $LOG_SLICE_DIR/<table>_<type>_<mode>_<count>_c<concurrency>.log
#                                                    (启用日志切片时) 每组正式测量的日志
#   $LOG_SLICE_DIR/manifest.tsv                      切片元数据: 表/形态/模式/条数/路径
#   运行日志写在 mktemp 临时目录, 退出时由 trap 递归删除
#
# ---- CSV 列含义 (按表头顺序) ----
#   engine, table_name, distance_func, index_status (兼容保留列, 恒写 index_active),
#   cache_level (服务端缓存档位名, 由 CACHE_LEVEL 传入),
#   sql_type, plan_mode (raw/prepare), row_count, concurrency,
#   run_1..run_<REPEAT> (每次运行的 QPS; 失败或无法解析记 0),
#   qps_avg (个数>2 时去掉最大/最小后的均值), qps_min, qps_max,
#   mean_time_ms, p95_time_ms, p99_time_ms —— 这三列单位均为毫秒,
#   timestamp (该组合写入结果的时间 YYYY-MM-DD HH:MM:SS)。
#
# ---- 退出码 ----
#   0  正常完成; 或在「索引未生效, 是否继续」提示中回答非 y (主动取消)
#   1  参数/配置错误、clickhouse 不可执行、表或向量列不存在、SQL 生成失败等;
#      set -e 下任何未显式放行的命令失败同样以非 0 退出
#   clickhouse benchmark 单次运行失败不会中止脚本 (该次 QPS 记 0 后继续)。
#
# ---- 失败重试 ----
#   每个组合固定跑 REPEAT 次; 单次失败只记录 QPS=0 并继续下一次, 不重跑已成功次数。
#   每组开始前的一次预热查询失败也照常继续 (只打印提示, 不写 CSV)。

# -e: 任一命令返回非 0 立即退出 (可预期的失败点用 `|| true` 或 `set +e` 显式放行)
# -u: 引用未定义变量即报错 (因此可选环境变量统一用 "${VAR:-默认值}" 提供默认值)
# -o pipefail: 管道中任一环节失败即整体判失败, 避免只看最后一个命令的退出码
set -euo pipefail

# ============ 配置 ============
# 本脚本只测 MyScale; ClickHouse 的测试见同目录 clickhouse-benchmark.sh
ENGINE="myscale"
CLICKHOUSE="${CLICKHOUSE:-/home/clickhouse/build/programs/clickhouse}"
# MyScale fork 的 benchmark 支持 --use-millisecond-time: 报告里的百分位与
# "Avg Latency" 都改按毫秒输出 (3 位小数, 分辨率 0.001 ms), 不再受秒的 3 位
# 小数(即 1 ms 整数)限制。
BENCH_TIME_OPTS=(--use-millisecond-time)
# 服务端 native 协议地址, 可被环境变量覆盖
HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-9100}"
MYS_SCALE_EF="${MYS_SCALE_EF:-100}"
MYS_SEARCH_PARAMS="${MYS_SEARCH_PARAMS:-}"
# 单次测量时长 (秒) 与重复次数
TIMELIMIT="${TIMELIMIT:-10}"
REPEAT="${REPEAT:-10}"
# 服务端缓存档位名: 由 run-benchmark-loop.sh 按当前 users.xml 配置传入, 本脚本
# 只把它写进 CSV 的 cache_level 列, 不做任何缓存开关的 SET。
CACHE_LEVEL="${CACHE_LEVEL:-not_recorded}"
# 会话级缓存开关: run-benchmark-loop.sh --cache-mode session 时传入, 形如
#   CACHE_SESSION_SETTINGS="use_query_cache=0 enable_query_plan_cache=1"
# 这里拆成 clickhouse client / benchmark 的 --name=value 参数数组; 为空 (默认) 时
# 数组为空, 命令行不会多出任何参数, 行为与旧版完全一致。
# 只作用于"正式测量"和"每组预热"这两类调用; 内部元数据/采样/EXPLAIN 查询仍走
# QC_SETTING_CLAUSE (SETTINGS use_query_cache=0), 生成的 SQL 文件里不含任何 SETTINGS。
CACHE_SESSION_SETTINGS="${CACHE_SESSION_SETTINGS:-}"
SESSION_CACHE_OPTS=()
for kv in $CACHE_SESSION_SETTINGS; do
    SESSION_CACHE_OPTS+=("--$kv")
done
# 服务端时序日志路径与切片目录 (仅 --with-analysis 时由 loop 传入):
#   LOG_PATH        服务端 err 日志 (预热/测量都写这里)
#   LOG_SLICE_DIR   目录非空时启用"日志切片": 每组(表×形态×模式×条数)预热后清空
#                   日志, 该组测量结束后把日志追加到 <table>_<type>_<mode>_<count>.log,
#                   并往 manifest.tsv 写一行元数据, 供 analyze_myscale_log.py 分析。
LOG_PATH="${LOG_PATH:-}"
LOG_SLICE_DIR="${LOG_SLICE_DIR:-}"
# 脚本所在目录的绝对路径: 先 cd 到脚本目录再 pwd, 因此不依赖调用者的当前工作目录;
# BASH_SOURCE[0] 是脚本自身路径, dirname 取目录部分。
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUTPUT_CSV="${OUTPUT_CSV:-${SCRIPT_DIR}/../results/csv/myscale-benchmark-results.csv}"
# SQL 目录与 ClickHouse 完全隔离: 两者覆盖同一批表名/SQL 形态, 共用目录会互相
# 覆盖文件并反复触发重建, 也容易读到对端引擎的查询文本。
SQL_DIR="${SQL_DIR:-${SCRIPT_DIR}/sql-bench/myscale-query-forms}"
# SQL 文件生成策略: 1(默认)=每次运行都重新抽样生成; auto=n=1 每次重新采样/n>1 复用
# (校验非空且距离函数一致); 0=全部复用。详见文件头 SQL_REGEN 说明。
SQL_REGEN="${SQL_REGEN:-1}"
TOP_K="${TOP_K:-10}"

# 测试维度 (可被 *_OVERRIDE 环境变量整体替换):
#   SQL_TYPES   向量字面量的写法; 每个元素对应一份 <...>_<type>_<count>.sql
#   ROW_COUNTS  每个 SQL 文件包含的查询条数 (从表中随机采样多少条向量)
#   CONCURRENCIES  clickhouse-benchmark --concurrency 的取值列表
# 注意: bash 数组用括号定义, 元素以空白分隔, 展开时须写成 "${ARR[@]}" 才保留元素边界。
SQL_TYPES=(
    normal
    cast
    cast_array
    raw_bytes
    raw_bytes_x
    # 混合形态: 同一批样本向量分别以 normal / cast / cast_array 三种写法各写一遍,
    # 一个文件里共 3 x count 条语句 (默认 count=1000, 即 1000 + 1000 + 1000 = 3000 条)。
    # mixed
    # 空白扰动形态: normal 写法, 但在 `id,` 之后按语句序号依次增加空格数
    # (第 1 条 1 个空格 ... 第 2N 条 2N 个空格, N = ROW_COUNTS),
    # 生成 2 × ROW_COUNTS 条语句; 样本向量不足时循环复用。
    # normal_random
)
ROW_COUNTS=(1000)
CONCURRENCIES=(1 2 4 8 16 32)

# SQL 层对比维度: raw=原始内联写法; prepare=向量参数化写法。两者都实测。
PLAN_MODES=(raw)
# prepare 的查询参数名: 所有向量共用同一个名字, 保证每条 SELECT 文本完全一致
# (逐向量用不同参数名会让查询文本各不相同, 长时间运行时解析/计划结构不断累积)。
PREP_PARAM_ARRAY="${PREP_PARAM_ARRAY:-vec}"
PREP_PARAM_TEXT="${PREP_PARAM_TEXT:-vec_text}"
# prepare 的 mean/p95/p99 直接取 clickhouse-benchmark 的原始统计; QPS 只统计
# SELECT (按 SELECT 行占比换算, 1:1 文件即除以 2)。

# ============ 工具函数 ============

# 用环境变量提供的「空格分隔列表」整体替换同名 bash 数组。
# 参数: $1=目标数组变量名 (字符串), $2=覆盖值所在的环境变量名。
# 副作用: 直接改写调用者作用域中的数组 (依赖 bash 4.3+ 的 nameref)。
# 返回: 0 (覆盖值为空时不做任何事)。
# 实现要点:
#   ${!override_name:-} 是间接展开: 先取出变量名, 再取其值; 未设置时为空串。
#   `local -n target_array="$var_name"` 建立 nameref, 之后对 target_array 赋值
#   等价于给调用者传入的数组赋值 (注意它没有被声明为 local 数组, 指向外部)。
#   here-string `<<< "$override_value"` 把字符串 + 换行喂给 read;
#   read -r -a 按 IFS 空白切分成数组, -r 禁止反斜杠转义。
apply_list_override() {
    local var_name="$1"
    local override_name="$2"
    local override_value="${!override_name:-}"

    if [ -n "$override_value" ]; then
        local -n target_array="$var_name"
        read -r -a target_array <<< "$override_value"
    fi
}

# 依次应用各维度的覆盖; 未设置对应 *_OVERRIDE 时数组保持上面的默认值
apply_list_override SQL_TYPES SQL_TYPES_OVERRIDE
apply_list_override ROW_COUNTS ROW_COUNTS_OVERRIDE
apply_list_override CONCURRENCIES CONCURRENCIES_OVERRIDE
apply_list_override PLAN_MODES PLAN_MODES_OVERRIDE

# 校验 PLAN_MODES 取值只能是 raw / prepare, 且至少一项。
# 参数: 无 (读取全局 PLAN_MODES)。非法时打印错误并 exit 1。
validate_plan_modes() {
    local mode
    if [ "${#PLAN_MODES[@]}" -eq 0 ]; then
        echo "错误: PLAN_MODES 不能为空 (支持 raw / prepare)" >&2
        exit 1
    fi
    for mode in "${PLAN_MODES[@]}"; do
        case "$mode" in
            raw|prepare) ;;
            *) echo "错误: 未知 plan mode '$mode' (仅支持 raw / prepare)" >&2; exit 1 ;;
        esac
    done
}

# 判断某个 plan mode 是否启用 (供生成/执行阶段分流)。
# 参数: $1=raw|prepare。返回: 0=启用, 1=未启用。
plan_mode_enabled() {
    local needle="$1" mode
    for mode in "${PLAN_MODES[@]}"; do
        [ "$mode" = "$needle" ] && return 0
    done
    return 1
}

validate_plan_modes

# ---- 引擎相关工具函数 ----

# 组装 MyScale 的距离表达式: distance('ef_s=100', ...)(vector, q) 形式。
# 参数: $1=向量列名, $2=查询向量字面量/表达式 (调用方已拼好)。
# 返回: 通过 stdout 输出表达式字符串 (供 $(...) 捕获); 不改全局状态。
# 说明: 检索参数写在 distance(...) 的括号里, 多个参数以逗号拼接,
#       每个参数各自带单引号, 形如 distance('ef_s=100', 'k=20')(vec, q)。
build_dist_expr() {
    local val_col="$1"
    local literal="$2"

    local params=""
    if [ -n "$MYS_SCALE_EF" ]; then
        params="'ef_s=${MYS_SCALE_EF}'"
    fi
    if [ -n "$MYS_SEARCH_PARAMS" ]; then
        local pair
        local -a pairs=()
        # 逗号分隔的额外参数 -> 数组; 逐个去掉所有空格 (tr -d ' '), 空项跳过
        IFS=',' read -r -a pairs <<< "$MYS_SEARCH_PARAMS"
        for pair in "${pairs[@]}"; do
            pair="$(echo "$pair" | tr -d ' ')"
            [ -z "$pair" ] && continue
            if [ -n "$params" ]; then
                params="${params}, '${pair}'"
            else
                params="'${pair}'"
            fi
        done
    fi
    if [ -n "$params" ]; then
        echo "distance(${params})(${val_col}, ${literal})"
    else
        echo "distance(${val_col}, ${literal})"
    fi
}

# 在 default 库中找出表的第一列 Array(Float*) 向量列名。
# 参数: $1=表名。返回: 通过 stdout 输出列名; 找不到 (或查询失败) 输出空串。
detect_vector_column() {
    local table="$1"
    local col
    col=$("$CLICKHOUSE" client \
        --host "$HOST" \
        --port "$PORT" \
        --query "SELECT name FROM system.columns WHERE database='default' AND table='$table' AND type LIKE 'Array(Float%)' LIMIT 1${QC_SETTING_CLAUSE}" 2>/dev/null) || true
    echo "${col}"
}

# 取向量列维度: 读第一行的 length(vec_col)。
# 参数: $1=表名, $2=向量列名。返回: stdout 输出维度数字; 失败或空表时输出 0。
detect_vector_dimension() {
    local table="$1"
    local vec_col="$2"
    local dim
    dim=$("$CLICKHOUSE" client \
        --host "$HOST" \
        --port "$PORT" \
        --query "SELECT length($vec_col) FROM $table LIMIT 1${QC_SETTING_CLAUSE}" 2>/dev/null) || true
    echo "${dim:-0}"
}

# 探测数据表的向量索引类型及其绑定的度量, 输出 "索引类型|度量选项|度量原文"。
# 参数: $1=表名。返回: 始终 0; 探测不到时输出 "||"(三段均为空)。
# 说明: 索引定义记录在 system.tables.create_table_query 里, 因此按表 DDL 解析:
#   MyScale: VECTOR INDEX <名> vector TYPE MSTG('metric_type=Cosine', ...) /
#   HNSWFLAT 等, 度量写在 metric_type 参数里 (可能为 Cosine / L2 / IP)。
#   度量选项与 Step 2 的 1/2/3 对齐 (cosine=1, l2=2, ip/dot=3), 供自动选择使用。
detect_table_index() {
    local table="$1" ddl idx_type metric choice
    ddl=$("$CLICKHOUSE" client \
        --host "$HOST" \
        --port "$PORT" \
        --query "SELECT create_table_query FROM system.tables WHERE database='default' AND name='$table'${QC_SETTING_CLAUSE} FORMAT TSVRaw" 2>/dev/null) || true
    if [ -z "$ddl" ]; then
        echo "||"
        return 0
    fi

    # 索引类型: "VECTOR INDEX <名> vector TYPE <类型>"; 大小写两种写法都覆盖。
    idx_type=$(printf '%s' "$ddl" | sed -nE \
        's/.*[Ii][Nn][Dd][Ee][Xx][[:space:]]+[^[:space:]]+[[:space:]]+vector[[:space:]]+[Tt][Yy][Pp][Ee][[:space:]]+([A-Za-z0-9_]+).*/\1/p' \
        | head -1)

    # 度量: 取 metric_type 参数; 取不到时留空, 调用方回落到 datasets.json。
    metric=$(printf '%s' "$ddl" | sed -nE 's/.*metric_type=([A-Za-z0-9_]+).*/\1/p' | head -1)

    case "$(printf '%s' "$metric" | tr '[:upper:]' '[:lower:]')" in
        cosinedistance|cosine|angular) choice=1 ;;
        l2distance|l2)                 choice=2 ;;
        dotproduct|dot|ip)             choice=3 ;;
        *)                             choice="" ;;
    esac
    echo "${idx_type}|${choice}|${metric}"
}

# MyScale 的 distance() + 原生 benchmark loader 会把纯整数文本 "[3,2,8]" 解析为
# UInt 数组并报 UNEXPECTED_DATA_TYPE; 只有 float 字面量能进 ANN 路径。该函数给
# 整数 token 补 ".0", 使字面量解析为 Array(Float64) (与 query_forms.py 里
# json.dumps 的输出一致)。
# 参数: $1=逗号分隔的向量字符串。返回: stdout 输出改写后的字符串, 不修改入参。
# awk 说明: -F',' 按逗号切字段, NF=字段数; $i ~ /^-?[0-9]+$/ 判断整段是否为整数
#   (可选负号); 命中则给字段追加 ".0"; 最后 print $0 会按 OFS=',' 重新拼接整行。
floatify_vec_str() {
    # 仅对"整个 token 都是整数"的值补 .0; "1e-05"、"-0.5" 等原样保留
    echo "$1" | awk -F',' '{ for (i=1; i<=NF; ++i) if ($i ~ /^-?[0-9]+$/) $i = $i ".0"; print $0 }' OFS=','
}

# 将逗号分隔的 float 值转换为 IEEE 754 little-endian hex 字符串 (大写)。
# 用于 MyScale 下生成 reinterpret(unhex('...')) 所需的 hex。
# 例: "1.0,2.0" -> "0000803F00000040"
# 参数: $1=逗号分隔的 float 字符串。返回: stdout 输出大写 hex; python3 失败时非 0。
# 说明: python3 -c 的脚本里 '<' 表示小端、'f'*n 表示 n 个 float32;
#   字符串由 bash 双引号包裹, $ 在 python 代码中没有出现, 不会被 bash 展开;
#   "$1" 作为 sys.argv[1] 传入, 避免把数据拼进代码本身。
float_vec_to_hex() {
    python3 -c "
import struct, sys
vals = sys.argv[1].split(',')
sys.stdout.write(struct.pack('<' + 'f' * len(vals), *(float(v) for v in vals)).hex().upper())
" "$1"
}

# 判断某个 SQL 形态是否在本次 SQL_TYPES 列表中 (生成 SQL 文件只处理列出的形态)。
# 参数: $1=形态名 (normal/cast/cast_array/type_hint/raw_bytes/raw_bytes_x/mixed/normal_random)
# 返回: 0 = 需要生成; 1 = 本次不生成
sql_type_enabled() {
    local needle="$1" t
    for t in "${SQL_TYPES[@]}"; do
        [ "$t" = "$needle" ] && return 0
    done
    return 1
}

# ---- prepare(向量参数化) SQL ----
# 与 raw 形态一一对应, 只把"向量"这一段整体换成 ClickHouse 查询参数:
#   {vec:Array(Float32)} (数组族) 或 {vec_text:String} (文本族, 单独形态时),
#   每个向量用一条 `SET param_<名> = '<值>';` 绑定后紧跟一条/多条 SELECT。

# 判断某形态是否有参数化版本。目前 SQL_TYPES 全部支持; 未知形态返回 1,
# 便于以后新增形态时显式跳过而不是静默生成错误 SQL。
sql_type_prepare_supported() {
    case "$1" in
        normal|cast|cast_array|type_hint|raw_bytes|raw_bytes_x|mixed|normal_random) return 0 ;;
        *) return 1 ;;
    esac
}

# 参数化后"向量字面量"这一段应替换成的占位表达式。
# 参数: $1=形态 $2=mixed 子形态 $3=数组参数名 $4=文本参数名。
# 返回: stdout 输出表达式 (不含 distance(...) 外壳)。
prepare_literal_expr() {
    case "$1" in
        cast)
            echo "cast({${4}:String}, 'Array(Float32)')" ;;
        cast_array|type_hint)
            echo "CAST({${3}:Array(Float32)} AS Array(Float32))" ;;
        raw_bytes|raw_bytes_x)
            echo "reinterpret(unhex({${4}:String}), 'Array(Float32)')" ;;
        mixed)
            # mixed 的三种子写法各生成一组; cast 使用字符串参数, 其余用数组参数,
            # 因此同一个 mixed 文件里能同时对比字符串参数与数组参数。
            case "$2" in
                cast)       echo "cast({${4}:String}, 'Array(Float32)')" ;;
                cast_array) echo "CAST({${3}:Array(Float32)} AS Array(Float32))" ;;
                *)          echo "{${3}:Array(Float32)}" ;;
            esac ;;
        # normal / normal_random / 未列出的形态: 纯数组参数
        *) echo "{${3}:Array(Float32)}" ;;
    esac
}

# 生成一条参数化 SELECT (不含末尾换行)。
# 参数: $1=向量占位表达式 $2=SELECT 后前缀空格 $3=表 $4=向量列 $5=排序方向
prepare_select_line() {
    printf 'SELECT %sid, %s as dis FROM %s ORDER BY dis %s LIMIT %s;' \
        "$2" "$(build_dist_expr "$4" "$1")" "$3" "$5" "$TOP_K"
}

# 生成某个 (表, sql_type, count) 的参数化 SQL 文件:
#   每条 raw 语句对应"一条 SET 绑定 + 一条 SELECT", 因此行数恒为 raw 的 2 倍
#   (normal/cast/... : N -> 2N; normal_random: 2N -> 4N; mixed: 3N -> 6N)。
# 参数: $1=表名 $2=向量列名 $3=排序方向 $4=采样条数 $5=采样文件(每行 id<TAB>向量<TAB>hex)
# 副作用: 写 $SQL_DIR/<table>_<sql_type>_prepare_<count>.sql。
generate_prepare_sql() {
    local table="$1"
    local vec_col="$2"
    local sort_dir="$3"
    local count="$4"
    local sample_file="$5"

    local -a vecs=() arr_lits=() text_lits=() hexes=()
    local _id vec_str _hex
    while IFS=$'\t' read -r _id vec_str _hex; do
        [ -z "$vec_str" ] && continue
        vecs+=("$vec_str")
        # 数组族沿用 raw normal 的取整处理: 纯整数 token 补 .0, 避免被解析成 UInt 数组;
        # 采样查询输出的是 "f1,f2,..." (无外层方括号), 绑定值必须补回 [...]。
        arr_lits+=("[$(floatify_vec_str "$vec_str")]")
        # cast 形态在 raw 里是 cast('[f1,f2,...]', ...), 参数值同样要带方括号
        text_lits+=("[${vec_str}]")
        hexes+=("${_hex}")
    done < "$sample_file"

    local st out i a_name t_name hex sel spaces j vi
    for st in "${SQL_TYPES[@]}"; do
        sql_type_prepare_supported "$st" || continue
        out="$SQL_DIR/${table}_${st}_prepare_${count}.sql"
        : > "$out"
        for i in "${!vecs[@]}"; do
            # 固定参数名: 所有向量的查询文本完全一致, 计划/查询树缓存只保留一份.
            # 若每个向量用独立参数名(vec_1..vec_N), 查询文本各不相同, 缓存会累积
            # N 份条目, 跑久了 build query tree 会明显变慢 (只影响 prepare).
            a_name="$PREP_PARAM_ARRAY"
            t_name="$PREP_PARAM_TEXT"
            case "$st" in
                normal|cast_array|type_hint)
                    printf "SET param_%s = '%s';\n" "$a_name" "${arr_lits[$i]}" >> "$out"
                    sel=$(prepare_select_line \
                        "$(prepare_literal_expr "$st" "" "$a_name" "")" \
                        "" "$table" "$vec_col" "$sort_dir")
                    printf '%s\n' "$sel" >> "$out" ;;
                cast)
                    printf "SET param_%s = '%s';\n" "$t_name" "${text_lits[$i]}" >> "$out"
                    sel=$(prepare_select_line \
                        "$(prepare_literal_expr cast "" "" "$t_name")" \
                        "" "$table" "$vec_col" "$sort_dir")
                    printf '%s\n' "$sel" >> "$out" ;;
                raw_bytes|raw_bytes_x)
                    # x'...' 无法参数化, 两种二进制形态统一用 unhex(String 参数)
                    hex="${hexes[$i]}"
                    [ -n "$hex" ] || hex=$(float_vec_to_hex "${vecs[$i]}")
                    printf "SET param_%s = '%s';\n" "$t_name" "$hex" >> "$out"
                    sel=$(prepare_select_line \
                        "$(prepare_literal_expr "$st" "" "" "$t_name")" \
                        "" "$table" "$vec_col" "$sort_dir")
                    printf '%s\n' "$sel" >> "$out" ;;
                normal_random)
                    # 与 raw normal_random 一一对应: raw 生成 2N 条 (第 j 条在 id 前带
                    # j 个空格, j=1..2N), 这里第 j 条生成"SET + SELECT"一对, 共 4N 行;
                    # 向量与 raw 一样按样本顺序循环复用, 所以只在 i=0 时整体生成一次。
                    if [ "$i" -eq 0 ]; then
                        for ((j = 1; j <= count * 2; j++)); do
                            vi=$(( (j - 1) % ${#vecs[@]} ))
                            printf "SET param_%s = '%s';\n" "$a_name" "${arr_lits[$vi]}" >> "$out"
                            spaces=$(printf '%*s' "$j" '')
                            sel=$(prepare_select_line \
                                "$(prepare_literal_expr normal_random "" "$a_name" "")" \
                                "$spaces" "$table" "$vec_col" "$sort_dir")
                            printf '%s\n' "$sel" >> "$out"
                        done
                    fi ;;
                mixed)
                    # 与 raw mixed 一一对应: 同一向量依次 normal / cast / cast_array,
                    # 每种写法一组 SET + SELECT (2 行), 共 6N 行 (raw 为 3N 行)。
                    printf "SET param_%s = '%s';\n" "$a_name" "${arr_lits[$i]}" >> "$out"
                    sel=$(prepare_select_line \
                        "$(prepare_literal_expr mixed normal "$a_name" "")" \
                        "" "$table" "$vec_col" "$sort_dir")
                    printf '%s\n' "$sel" >> "$out"

                    printf "SET param_%s = '%s';\n" "$t_name" "${text_lits[$i]}" >> "$out"
                    sel=$(prepare_select_line \
                        "$(prepare_literal_expr mixed cast "" "$t_name")" \
                        "" "$table" "$vec_col" "$sort_dir")
                    printf '%s\n' "$sel" >> "$out"

                    printf "SET param_%s = '%s';\n" "$a_name" "${arr_lits[$i]}" >> "$out"
                    sel=$(prepare_select_line \
                        "$(prepare_literal_expr mixed cast_array "$a_name" "")" \
                        "" "$table" "$vec_col" "$sort_dir")
                    printf '%s\n' "$sel" >> "$out" ;;
            esac
        done
    done
}

# 校验某 (表, count) 在 PLAN_MODES 选中的每种 flavor 下, 所有 sql_type 文件都存在、
# 非空, 且内容与当前形态匹配 (raw 需含当前距离函数, prepare 需含 {vec_ 占位符),
# 防止复用到半截文件或换度量前的过期文件。
# 参数: $1=表名 $2=采样条数。返回: 0=全部就绪; 1=需重新生成。
sql_files_ready_for_count() {
    local table="$1" count="$2"
    local mode st f
    for mode in "${PLAN_MODES[@]}"; do
        for st in "${SQL_TYPES[@]}"; do
            case "$mode" in
                prepare)
                    # 没有参数化版本的形态本来就不会生成 prepare 文件, 不参与校验
                    sql_type_prepare_supported "$st" || continue
                    f="$SQL_DIR/${table}_${st}_prepare_${count}.sql"
                    # 含 {vec 占位符; 且不能是旧的"逐向量参数名"格式 ({vec_1:, {text_2:}),
                    # 否则 SQL_REGEN=0 会把旧文件当成可复用, 重新引入文本不唯一的问题。
                    { [ -s "$f" ] && grep -qF '{vec' "$f" && ! grep -qE '\{(vec|text)_[0-9]+:' "$f"; } || return 1 ;;
                *)
                    f="$SQL_DIR/${table}_${st}_${count}.sql"
                    { [ -s "$f" ] && grep -qF "${DISTANCE_FUNC}(" "$f"; } || return 1 ;;
            esac
        done
    done
    return 0
}

# 为一 (表) 组合生成 SQL_TYPES 中列出的各形态查询文件 (raw 与/或 prepare)。
# 参数: $1=表名  $2=向量列名  $3=排序方向 ASC/DESC
# 副作用: 在 $SQL_DIR 下为 ROW_COUNTS 中每个 count 生成对应文件:
#   raw:     <table>_<sql_type>_<count>.sql
#   prepare: <table>_<sql_type>_prepare_<count>.sql
# 返回: 0 成功; 1 采样查询失败 (调用方在 set -e 下会因此终止脚本)。
generate_sql_for_table() {
    local table="$1"
    local vec_col="$2"
    local sort_dir="$3"

    echo "  生成SQL文件 (表=$table, 引擎=$ENGINE, 列=$vec_col, 距离=distance(ef_s=${MYS_SCALE_EF}), 排序=$sort_dir, plan modes=${PLAN_MODES[*]})..."

    local want_raw=0 want_prepare=0
    plan_mode_enabled raw && want_raw=1
    plan_mode_enabled prepare && want_prepare=1

    for count in "${ROW_COUNTS[@]}"; do
        # auto 模式: n>1 且该表下所有 sql_type 文件 (raw + prepare) 都存在、
        # 非空且内容匹配时直接复用, 跳过抽样 (n=1 每次重新采样; SQL_REGEN=1 全部重生成)。
        if [ "$SQL_REGEN" != "1" ] && { [ "$SQL_REGEN" = "0" ] || [ "$count" -gt 1 ]; }; then
            if sql_files_ready_for_count "$table" "$count"; then
                echo "  表 $table n=$count: 复用已有 SQL 文件 (跳过抽样)"
                continue
            fi
        fi
        local tmp_vectors
        local tmp_error
        # mktemp 生成唯一临时文件; 错误输出单独存一份, 便于失败时只展示尾部
        tmp_vectors=$(mktemp)
        tmp_error=$(mktemp)

        # MyScale 不支持 reinterpretAsString(Array(Float32)), 不取 hex 列;
        # raw_bytes/raw_bytes_x 所需的 hex 由 float_vec_to_hex() 从 float 值在 bash 侧计算。
        sample_query="SELECT id, arrayStringConcat($vec_col, ',') FROM $table ORDER BY rand() LIMIT $count${QC_SETTING_CLAUSE}"

        # 用 `if ! command; then` 包住: 命令失败时进入分支自行清理并 return 1,
        # 而不是让 set -e 在临时文件删除前直接退出。client 默认输出 TabSeparated,
        # 每行两列: id \t 逗号分隔向量。
        if ! "$CLICKHOUSE" client \
            --host "$HOST" \
            --port "$PORT" \
            --query "$sample_query" \
            > "$tmp_vectors" 2>"$tmp_error"; then
            echo "  错误: 表 $table 抽取 ${count} 条样本向量失败，无法生成 SQL"
            echo "  $ENGINE 错误输出:"
            # tail 取最后 20 行, sed 给每行加 4 空格缩进 (| 管道前有 pipefail)
            tail -20 "$tmp_error" 2>/dev/null | sed 's/^/    /'
            rm -f "$tmp_vectors" "$tmp_error"
            return 1
        fi

        local actual_count
        # wc -l 加 < 重定向读取行数 (不输出文件名); 样本不足时只告警继续
        actual_count=$(wc -l < "$tmp_vectors")
        if [ "$actual_count" -ne "$count" ]; then
            echo "  警告: 表 $table 预期 ${count} 条，实际获取 ${actual_count} 条"
        fi

        # `> file` 无命令时为截断/创建文件 (清空旧内容), 之后统一用 >> 追加。
        # IFS=$'\t' 只为本次 read 指定制表符分隔; -r 禁止反斜杠转义。
        # `[ -z "$vec_str" ] && continue` 跳过空行 (表为空时仍会留下空文件)。
        if [ "$want_raw" = 1 ] && sql_type_enabled normal; then
            local normal_file="$SQL_DIR/${table}_normal_${count}.sql"
            > "$normal_file"
            while IFS=$'\t' read -r _id vec_str _vec_hex; do
                [ -z "$vec_str" ] && continue
                local lit_vec
                lit_vec=$(floatify_vec_str "$vec_str")
                echo "SELECT id, $(build_dist_expr "$vec_col" "[${lit_vec}]") as dis FROM ${table} ORDER BY dis ${sort_dir} LIMIT ${TOP_K};" >> "$normal_file"
            done < "$tmp_vectors"
            echo "    已生成: $normal_file ($(wc -l < "$normal_file") 条查询)"
        fi

        if [ "$want_raw" = 1 ] && sql_type_enabled cast; then
            local cast_file="$SQL_DIR/${table}_cast_${count}.sql"
            > "$cast_file"
            while IFS=$'\t' read -r _id vec_str _vec_hex; do
                [ -z "$vec_str" ] && continue
                echo "SELECT id, $(build_dist_expr "$vec_col" "cast('[${vec_str}]','Array(Float32)')") as dis FROM ${table} ORDER BY dis ${sort_dir} LIMIT ${TOP_K};" >> "$cast_file"
            done < "$tmp_vectors"
            echo "    已生成: $cast_file ($(wc -l < "$cast_file") 条查询)"
        fi

        if [ "$want_raw" = 1 ] && sql_type_enabled cast_array; then
            local cast_array_file="$SQL_DIR/${table}_cast_array_${count}.sql"
            > "$cast_array_file"
            while IFS=$'\t' read -r _id vec_str _vec_hex; do
                [ -z "$vec_str" ] && continue
                echo "SELECT id, $(build_dist_expr "$vec_col" "CAST([${vec_str}] AS Array(Float32))") as dis FROM ${table} ORDER BY dis ${sort_dir} LIMIT ${TOP_K};" >> "$cast_array_file"
            done < "$tmp_vectors"
            echo "    已生成: $cast_array_file ($(wc -l < "$cast_array_file") 条查询)"
        fi

        # 混合形态: 同一批样本向量按 normal / cast / cast_array 三种写法交错生成,
        # 每个向量连续写 3 条 (normal、cast、cast_array), 共 3 x count 条语句。
        if [ "$want_raw" = 1 ] && sql_type_enabled mixed; then
            local mixed_file="$SQL_DIR/${table}_mixed_${count}.sql"
            > "$mixed_file"
            local mixed_phase lit_vec mixed_expr
            while IFS=$'\t' read -r _id vec_str _vec_hex; do
                [ -z "$vec_str" ] && continue
                # MyScale 的 distance() 只接受 float 字面量, 整型 token 需要补 .0
                lit_vec=$(floatify_vec_str "$vec_str")
                for mixed_phase in normal cast cast_array; do
                    case "$mixed_phase" in
                        normal)
                            mixed_expr="[${lit_vec}]"
                            ;;
                        cast)
                            mixed_expr="cast('[${vec_str}]','Array(Float32)')"
                            ;;
                        cast_array)
                            mixed_expr="CAST([${vec_str}] AS Array(Float32))"
                            ;;
                    esac
                    echo "SELECT id, $(build_dist_expr "$vec_col" "$mixed_expr") as dis FROM ${table} ORDER BY dis ${sort_dir} LIMIT ${TOP_K};" >> "$mixed_file"
                done
            done < "$tmp_vectors"
            echo "    已生成: $mixed_file ($(wc -l < "$mixed_file") 条查询: normal/cast/cast_array 交错, 每种 ${count} 条)"
        fi

        # 空白扰动形态: normal 写法, 但在 `id,` 之后按语句序号依次增加空格数
        # (第 1 条 1 个空格, 第 2 条 2 个空格, ...), 共 2 × ROW_COUNTS 条。
        # 样本向量少于目标条数时按文件顺序循环复用。
        if [ "$want_raw" = 1 ] && sql_type_enabled normal_random && [ "${actual_count:-0}" -gt 0 ]; then
            local normal_random_file="$SQL_DIR/${table}_normal_random_${count}.sql"
            > "$normal_random_file"
            local nr_target=$((count * 2))
            local nr_index=0 nr_spaces nr_vec nr_line
            while [ "$nr_index" -lt "$nr_target" ]; do
                while IFS=$'\t' read -r _id vec_str _vec_hex; do
                    [ -z "$vec_str" ] && continue
                    nr_index=$((nr_index + 1))
                    nr_vec=$(floatify_vec_str "$vec_str")
                    # printf '%*s' 输出 nr_index 个空格
                    nr_spaces=$(printf '%*s' "$nr_index" '')
                    nr_line="SELECT ${nr_spaces}id,$(build_dist_expr "$vec_col" "[${nr_vec}]") as dis FROM ${table} ORDER BY dis ${sort_dir} LIMIT ${TOP_K};"
                    echo "$nr_line" >> "$normal_random_file"
                    # 达到目标条数后结束两层读取
                    if [ "$nr_index" -ge "$nr_target" ]; then
                        break
                    fi
                done < "$tmp_vectors"
            done
            echo "    已生成: $normal_random_file ($(wc -l < "$normal_random_file") 条查询: 第 i 条在 id, 后带 i 个空格)"
        fi

        if [ "$want_raw" = 1 ] && sql_type_enabled type_hint; then
            local type_hint_file="$SQL_DIR/${table}_type_hint_${count}.sql"
            > "$type_hint_file"
            while IFS=$'\t' read -r _id vec_str _vec_hex; do
                [ -z "$vec_str" ] && continue
                echo "SELECT id, $(build_dist_expr "$vec_col" "[${vec_str}]::Array(Float32)") as dis FROM ${table} ORDER BY dis ${sort_dir} LIMIT ${TOP_K};" >> "$type_hint_file"
            done < "$tmp_vectors"
            echo "    已生成: $type_hint_file ($(wc -l < "$type_hint_file") 条查询)"
        fi

        # raw_bytes 形态的 hex 由 float_vec_to_hex 在 bash 侧计算 (采样只取两列)。
        if [ "$want_raw" = 1 ] && sql_type_enabled raw_bytes; then
            local raw_bytes_file="$SQL_DIR/${table}_raw_bytes_${count}.sql"
            > "$raw_bytes_file"
            while IFS=$'\t' read -r _id vec_str _vec_hex; do
                [ -z "$vec_str" ] && continue
                local vec_hex
                vec_hex=$(float_vec_to_hex "$vec_str")
                echo "SELECT id, $(build_dist_expr "$vec_col" "reinterpret(unhex('${vec_hex}'), 'Array(Float32)')") as dis FROM ${table} ORDER BY dis ${sort_dir} LIMIT ${TOP_K};" >> "$raw_bytes_file"
            done < "$tmp_vectors"
            echo "    已生成: $raw_bytes_file ($(wc -l < "$raw_bytes_file") 条查询)"
        fi

        if [ "$want_raw" = 1 ] && sql_type_enabled raw_bytes_x; then
            local raw_bytes_x_file="$SQL_DIR/${table}_raw_bytes_x_${count}.sql"
            > "$raw_bytes_x_file"
            while IFS=$'\t' read -r _id vec_str _vec_hex; do
                [ -z "$vec_str" ] && continue
                local vec_hex_x
                vec_hex_x=$(float_vec_to_hex "$vec_str")
                echo "SELECT id, $(build_dist_expr "$vec_col" "reinterpret(x'${vec_hex_x}', 'Array(Float32)')") as dis FROM ${table} ORDER BY dis ${sort_dir} LIMIT ${TOP_K};" >> "$raw_bytes_x_file"
            done < "$tmp_vectors"
            echo "    已生成: $raw_bytes_x_file ($(wc -l < "$raw_bytes_x_file") 条查询)"
        fi

        # prepare(参数化) 形态: 与 raw 用同一批采样向量, 只把向量替换为查询参数。
        if [ "$want_prepare" = 1 ]; then
            generate_prepare_sql "$table" "$vec_col" "$sort_dir" "$count" "$tmp_vectors"
            local st_p f_p
            for st_p in "${SQL_TYPES[@]}"; do
                sql_type_prepare_supported "$st_p" || continue
                f_p="$SQL_DIR/${table}_${st_p}_prepare_${count}.sql"
                echo "    已生成(prepare): $f_p ($(wc -l < "$f_p") 行 = raw 的 2 倍, 每条 raw 一条 SET + 一条 SELECT)"
            done
        fi

        # 每个 count 用完即删临时文件; -f 忽略文件不存在
        rm -f "$tmp_vectors" "$tmp_error"
    done
}

# ============ 指标解析 ============

# 从 benchmark 的 stderr 报告里提取总 QPS。
# 参数: $1=benchmark 的 stderr 文本。返回: stdout 输出 3 位小数的 QPS;
#   没有匹配 (报告为空/格式变化) 时输出 0.000。
# 说明: grep -oP 用 PCRE 的 \K (丢弃左侧已匹配内容), 只输出 "QPS:" 后面的数字;
#   多连接时报告里会有多行 "QPS:", awk 全部累加得到总 QPS。
parse_total_qps() {
    local stderr_output="$1"
    echo "$stderr_output" | grep -oP 'QPS:\s*\K[0-9.]+' | awk '{sum += $1} END {printf "%.3f", sum}'
}

# 解析 `clickhouse benchmark` 结束报告里指定分位的延迟, 统一换算成毫秒。
# 单连接的输出形如 (制表符分隔, 上游 ClickHouse 与 MyScale fork 的写法不同):
#   上游 ClickHouse:  95%		0.010 sec.
#   MyScale fork:     95.000%		0.010 sec.
# 两种写法都接受: 先剥掉首列的 "%", 再按数值与目标分位比较(容差 0.0005)。
# 多个 --host/--port 时同一行会有多列 (每连接一个值), 这里取各列平均;
# 单位按值后面的 "sec."/"ms." 判断 (MyScale fork 支持 --use-millisecond-time)。
# 解析失败时输出空串。
# 参数: $1=stderr 文本, $2=分位数数字 (如 95)。
parse_percentile_ms() {
    local stderr_output="$1"
    local percentile="$2"
    printf '%s\n' "$stderr_output" | awk -v p="${percentile}" '
        $1 ~ /%$/ {
            q = $1;
            sub(/%$/, "", q);
            d = (q + 0) - (p + 0);
            if (d < 0) d = -d;
            if (d < 0.0005) {
                for (i = 2; i + 1 <= NF; i += 2) {
                    v = $i;
                    if ($(i + 1) !~ /^ms/) v *= 1000;
                    sum += v; n++;
                }
            }
        }
        END { if (n > 0) printf "%.3f", sum / n }
    '
}

# 解析平均延迟 (毫秒)。MyScale fork 的 benchmark 会额外输出一行
#   Avg Latency	0.010 sec.
# 上游 ClickHouse 没有这一行, 此时按 concurrency / QPS 推导 (平均服务时间,
# 并发>1 时含排队, 是近似值; 并发=1 时即 1/QPS)。
# 参数: $1=stderr 文本, $2=并发数, $3=本次 QPS。
parse_mean_time_ms() {
    local stderr_output="$1"
    local concurrency="$2"
    local qps="$3"
    local parsed
    parsed=$(printf '%s\n' "$stderr_output" | awk '
        $1 == "Avg" && $2 == "Latency" {
            for (i = 3; i + 1 <= NF; i += 2) {
                v = $i;
                if ($(i + 1) !~ /^ms/) v *= 1000;
                sum += v; n++;
            }
        }
        END { if (n > 0) printf "%.3f", sum / n }
    ')
    if [ -n "$parsed" ]; then
        echo "$parsed"
        return
    fi
    awk -v c="$concurrency" -v q="$qps" 'BEGIN { if (q > 0) printf "%.3f", c * 1000 / q; else printf "0.000" }'
}

# 对一组数值取均值 (保留 3 位小数): 个数 >2 时去掉最大/最小值, 与 qps_avg 同口径。
# 空数组 (例如每次都失败, 没有可用延迟) 返回 0.000。
# 参数: $1..$n=数值 (可缺省)。返回: stdout 输出 3 位小数的均值。
aggregate_mean() {
    local -a values=()
    if [ "$#" -gt 0 ]; then
        values=("$@")
    fi
    if [ "${#values[@]}" -eq 0 ]; then
        echo "0.000"
        return
    fi
    if [ "${#values[@]}" -le 2 ]; then
        printf '%s\n' "${values[@]}" | awk '{s += $1; n++} END {printf "%.3f", s / n}'
    else
        # sed 的 1d 删第 1 行, $d 删最后一行; 两者用分号写在同一脚本里
        printf '%s\n' "${values[@]}" | sort -n | sed '1d;$d' | awk '{s += $1; n++} END {printf "%.3f", s / n}'
    fi
}

# MyScale 版本索引检查: system.vector_indices 看状态, EXPLAIN 命中断言 ReadWithHybridSearch
# 参数: $1=表名, $2=向量列名。
# 返回: 0=索引就绪且 EXPLAIN 命中混合检索; 1=无索引/未构建/未命中; 查不到样本时也返回 1。
# 副作用: 只读查询 + 打印诊断信息, 不修改服务端状态。
check_vector_index() {
    local table="$1"
    local vec_col="$2"

    local index_status
    index_status=$("$CLICKHOUSE" client \
        --host "$HOST" \
        --port "$PORT" \
        --query "SELECT name, type, status FROM system.vector_indices WHERE database='default' AND table='$table'${QC_SETTING_CLAUSE}" 2>/dev/null) || true

    if [ -z "$index_status" ]; then
        echo "  ⚠ 表 $table: system.vector_indices 无记录 (MyScale 未建立向量索引)"
        echo "    查询将使用全表扫描 (ReadFromMergeTree)"
        return 1
    fi

    # system.vector_indices 查询结果按 TabSeparated 输出, 默认分列;
    # 这里按空白取前三个字段 (name/type/status), 只取第一行记录。
    local index_name index_type status
    index_name=$(echo "$index_status" | awk '{print $1}')
    index_type=$(echo "$index_status" | awk '{print $2}')
    status=$(echo "$index_status" | awk '{print $3}')

    if [ "$status" != "Built" ]; then
        echo "  ⚠ 表 $table: 向量索引未构建完成 (name=$index_name, type=$index_type, status=$status)"
        echo "    请等待索引构建完成后再测试"
        return 1
    fi

    local sample_vec
    sample_vec=$("$CLICKHOUSE" client \
        --host "$HOST" \
        --port "$PORT" \
        --query "SELECT arrayStringConcat($vec_col, ',') FROM $table LIMIT 1${QC_SETTING_CLAUSE}" 2>/dev/null) || true

    if [ -z "$sample_vec" ]; then
        echo "  ⚠ 表 $table: 无法获取样本向量进行 EXPLAIN 检测"
        echo "    索引信息: name=$index_name type=$index_type status=$status"
        return 1
    fi

    local dist_expr
    dist_expr=$(build_dist_expr "$vec_col" "cast('[${sample_vec}]','Array(Float32)')")
    local explain_output
    explain_output=$("$CLICKHOUSE" client \
        --host "$HOST" \
        --port "$PORT" \
        --query "EXPLAIN SELECT id, ${dist_expr} as dis FROM ${table} ORDER BY dis ASC LIMIT 10${QC_SETTING_CLAUSE}" 2>/dev/null) || true

    if echo "$explain_output" | grep -q "ReadWithHybridSearch"; then
        echo "  ✓ 表 $table: 向量索引生效 (EXPLAIN 命中 ReadWithHybridSearch)"
        echo "    索引信息: name=$index_name type=$index_type status=$status"
        return 0
    fi

    echo "  ⚠ 表 $table: 向量索引存在但该查询未走混合检索 (ReadWithHybridSearch)"
    echo "    索引信息: name=$index_name type=$index_type status=$status"
    echo "    可能原因: 距离函数/维度与索引不匹配, 或查询语句形式不正确"
    echo "    EXPLAIN 输出:"
    echo "$explain_output" | head -15 | sed 's/^/      /'
    return 1
}

# ============ 基准执行 ============

# prepare 文件里 SELECT 行占全部非空行的比例: 用于把 benchmark 上报的
# "所有语句 QPS" 换算成 "SELECT QPS" (SET 绑定行不计入 QPS)。
# prepare 文件恒为 1:1 (每条 raw 一条 SET + 一条 SELECT), 结果即 0.5。
prepare_select_ratio() {
    local file="$1" total sel
    total=$(grep -c . "$file" || true)
    sel=$(grep -c '^SELECT ' "$file" || true)
    if [ "${total:-0}" -le 0 ]; then
        echo 1
        return
    fi
    awk -v s="${sel:-0}" -v t="$total" 'BEGIN { printf "%.6f", s / t }'
}

# prepare 模式测量: 每个并发起一个 --concurrency 1 的 benchmark 进程。
# 为什么不用单个 --concurrency C: benchmark 的所有连接共享同一个查询队列,
# 无法保证 SET 绑定行先于同一连接上的 SELECT 执行(会出现 "Substitution ... is
# not set"); 拆成单连接进程后, 每个进程严格按文件顺序先 SET 再 SELECT。
# 参数: $1=prepare 文件 $2=并发数 $3=日志前缀 $4=本次测量时长(秒, 缺省 TIMELIMIT)
# 返回: 0 成功, stdout "qps<TAB>mean<TAB>p95<TAB>p99"(未做 SELECT 占比校正);
#       任一进程非 0 退出则返回 1 (fail closed)。
run_prepare_benchmark() {
    local file="$1" concurrency="$2" log_prefix="$3"
    local duration="${4:-$TIMELIMIT}"
    local -a pids=() logs=()
    local i log rc=0 out q m p95 p99
    local qps_sum=0 mean_sum=0 p95_sum=0 p99_sum=0 n=0

    for ((i = 0; i < concurrency; i++)); do
        log="${log_prefix}_p${i}.log"
        logs+=("$log")
        "$CLICKHOUSE" benchmark \
            --host "$HOST" \
            --port "$PORT" \
            --concurrency 1 \
            --timelimit "$duration" \
            --delay 0 \
            "${BENCH_TIME_OPTS[@]}" \
            "${BENCH_EXTRA_OPTS[@]}" \
            "${SESSION_CACHE_OPTS[@]}" \
            --iterations 0 \
            -- \
            < "$file" \
            > /dev/null 2>"$log" &
        pids+=($!)
    done
    for i in "${!pids[@]}"; do
        wait "${pids[$i]}" || rc=1
    done
    if [ "$rc" -ne 0 ]; then
        return 1
    fi

    # 汇总: QPS 直接相加; 延迟取各进程报告值的平均 (每个进程只有一条连接,
    # 其百分位就是该连接上的分布, 多进程平均是对整体分布的近似)。
    for log in "${logs[@]}"; do
        out=$(cat "$log")
        q=$(parse_total_qps "$out")
        [ -z "$q" ] && q=0
        m=$(parse_mean_time_ms "$out" 1 "$q")
        p95=$(parse_percentile_ms "$out" 95); p95=${p95:-0}
        p99=$(parse_percentile_ms "$out" 99); p99=${p99:-0}
        qps_sum=$(awk -v a="$qps_sum" -v b="$q" 'BEGIN { printf "%.6f", a + b }')
        mean_sum=$(awk -v a="$mean_sum" -v b="$m" 'BEGIN { printf "%.6f", a + b }')
        p95_sum=$(awk -v a="$p95_sum" -v b="$p95" 'BEGIN { printf "%.6f", a + b }')
        p99_sum=$(awk -v a="$p99_sum" -v b="$p99" 'BEGIN { printf "%.6f", a + b }')
        n=$((n + 1))
    done
    [ "$n" -gt 0 ] || return 1
    awk -v q="$qps_sum" -v m="$mean_sum" -v a="$p95_sum" -v b="$p99_sum" -v n="$n" \
        'BEGIN { printf "%.3f\t%.3f\t%.3f\t%.3f\n", q, m / n, a / n, b / n }'
}

# 运行一次测量, stdout 输出 "qps<TAB>mean<TAB>p95<TAB>p99"。
# 参数: $1=SQL 文件 $2=plan_mode $3=并发 $4=日志前缀
# 返回: 0 成功; 1 失败 (调用方记 QPS=0)。
measure_once() {
    local file="$1" plan_mode="$2" concurrency="$3" log_prefix="$4"
    local out qps mean p95 p99

    if [ "$plan_mode" = "prepare" ]; then
        # 直接对 1:1 prepare 文件测量: benchmark 上报的 QPS 与
        # mean/p95/p99 原样使用 (benchmark 直接给出, 不拆分)。
        if ! out=$(run_prepare_benchmark "$file" "$concurrency" "$log_prefix" "$TIMELIMIT"); then
            return 1
        fi
        IFS=$'\t' read -r qps mean p95 p99 <<< "$out"
        # QPS 只统计 SELECT: 1:1 文件里 SET 与 SELECT 各占一半, 等价于 QPS/2;
        # 其它形态 (normal_random 1:2、mixed 2:3 等) 按 SELECT 行占比换算。
        qps=$(awk -v q="$qps" -v r="$(prepare_select_ratio "$file")" \
            'BEGIN { printf "%.3f", q * r }')
        # benchmark 的 mean 是 SET/SELECT 混合后的平均; 一次逻辑查询 = SET+SELECT,
        # 两类数量相等时 mean_total = (mean_set + mean_select)/2, 因此 ×2 得到
        # "一次 SET+SELECT" 的平均耗时。p95/p99 保持 benchmark 原值。
        mean=$(awk -v m="$mean" 'BEGIN { printf "%.3f", m * 2 }')
    else
        if ! "$CLICKHOUSE" benchmark \
            --host "$HOST" \
            --port "$PORT" \
            --concurrency "$concurrency" \
            --timelimit "$TIMELIMIT" \
            --delay 0 \
            "${BENCH_TIME_OPTS[@]}" \
            "${BENCH_EXTRA_OPTS[@]}" \
            "${SESSION_CACHE_OPTS[@]}" \
            --iterations 0 \
            -- \
            < "$file" \
            > /dev/null 2>"${log_prefix}.log"; then
            return 1
        fi
        out=$(cat "${log_prefix}.log")
        qps=$(parse_total_qps "$out")
        mean=$(parse_mean_time_ms "$out" "$concurrency" "$qps")
        p95=$(parse_percentile_ms "$out" 95); p95=${p95:-0}
        p99=$(parse_percentile_ms "$out" 99); p99=${p99:-0}
    fi

    [ -z "$qps" ] && qps=0
    printf '%s\t%s\t%s\t%s\n' "$qps" "$mean" "$p95" "$p99"
}

# ============ 每组预热与日志切片 ============
# 预热口径 (与旧版"每表固定 60s"不同): 每次开始一个新测试组 (换表 / 换 plan_mode /
# 换 sql_type / 换抽样条数) 时, 只执行一条查询并等它返回, 然后再正式测量。
# 若启用日志切片 (LOG_SLICE_DIR 非空), 预热后立刻清空服务端日志, 使该组正式测量
# 的日志只包含被测查询; 该组日志在下一组开始前追加到独立切片文件, 供分析脚本使用。

# 运行一次预热查询。参数: $1=SQL 文件 $2=plan_mode $3=日志前缀
# 失败只告警不影响正式测量 (预热只是尽量把索引/计划带热)。
# session 模式下预热同样带上 SESSION_CACHE_OPTS, 保证预热与正式测量是同一套会话 setting。
run_group_warmup() {
    local sql_file="$1" plan_mode="$2" log_prefix="$3"
    [ -s "$sql_file" ] || return 0
    if [ "$plan_mode" = "prepare" ]; then
        # SET 绑定行 + 第一条 SELECT 放在同一会话按序执行 (multiquery)
        sed -n '1,/^SELECT /p' "$sql_file" > "${log_prefix}.warmup.sql"
        "$CLICKHOUSE" client --host "$HOST" --port "$PORT" "${SESSION_CACHE_OPTS[@]}" --multiquery \
            < "${log_prefix}.warmup.sql" >/dev/null 2>"${log_prefix}.warmup.err" || true
        rm -f "${log_prefix}.warmup.sql"
    else
        local line
        line=$(grep -m1 '^SELECT ' "$sql_file" || true)
        [ -z "$line" ] && return 0
        "$CLICKHOUSE" client --host "$HOST" --port "$PORT" "${SESSION_CACHE_OPTS[@]}" \
            --query "$line" >/dev/null 2>"${log_prefix}.warmup.err" || true
    fi
}

# 日志切片状态: PENDING 为当前组切片文件, OFFSET 为已追加到的字节位置。
LOG_SLICE_PENDING=""
LOG_SLICE_OFFSET=0
LOG_CAPTURE_ENABLED=0
if [ -n "$LOG_SLICE_DIR" ]; then
    if [ -n "$LOG_PATH" ] && [ -w "$LOG_PATH" ]; then
        mkdir -p "$LOG_SLICE_DIR" 2>/dev/null || true
        LOG_CAPTURE_ENABLED=1
    else
        echo "提示: LOG_PATH 为空或不可写 ($LOG_PATH), 关闭日志切片" >&2
    fi
fi

# 把上一个测试组测量期间的日志增量追加到它的切片文件。
# 只追加 OFFSET 之后的新内容, 因此同一组内的多次运行不会重复。
flush_log_slice() {
    [ "$LOG_CAPTURE_ENABLED" -eq 1 ] || return 0
    [ -n "$LOG_SLICE_PENDING" ] || return 0
    # 给服务端日志落盘留一点时间, 避免跨进程读不到最后几行
    sleep 0.5
    local size
    size=$(stat -c %s "$LOG_PATH" 2>/dev/null || echo 0)
    if [ "$size" -gt "$LOG_SLICE_OFFSET" ]; then
        tail -c +$((LOG_SLICE_OFFSET + 1)) "$LOG_PATH" >> "$LOG_SLICE_PENDING" 2>/dev/null || true
        LOG_SLICE_OFFSET=$size
    elif [ "$size" -lt "$LOG_SLICE_OFFSET" ]; then
        # 日志被截断/轮转: 放弃旧偏移, 从当前内容重新开始
        LOG_SLICE_OFFSET=0
    fi
}

# 开始一个新测试组:
#   1) 先把上一组的日志增量落盘到它的切片;
#   2) 执行一次预热查询 (此时日志里只有预热记录);
#   3) 清空日志, 后续正式测量从这里开始;
#   4) 切换 PENDING 切片并登记到 manifest.tsv (供 loop/分析脚本按元数据读取)。
# 参数: $1=切片路径 $2=SQL 文件 $3=plan_mode $4=表 $5=sql_type $6=count
#       $7=concurrency (可选, 写进 manifest 第 6 列; 并发在最外层后必须区分)
begin_group_capture() {
    local slice="$1" sql_file="$2" plan_mode="$3"
    local table="$4" sql_type="$5" count="$6" concurrency="${7:-}"
    # 启动时日志文件可能还没创建; 每组开始时再检查一次, 能写则启用切片
    if [ -n "$LOG_SLICE_DIR" ] && [ "$LOG_CAPTURE_ENABLED" -eq 0 ] \
        && [ -n "$LOG_PATH" ] && [ -w "$LOG_PATH" ]; then
        mkdir -p "$LOG_SLICE_DIR" 2>/dev/null || true
        LOG_CAPTURE_ENABLED=1
    fi
    flush_log_slice
    WARMUP_SEQ=$((WARMUP_SEQ + 1))
    run_group_warmup "$sql_file" "$plan_mode" "${WORK_DIR}/warmup_${WARMUP_SEQ}"
    if [ "$LOG_CAPTURE_ENABLED" -eq 1 ]; then
        if ! : > "$LOG_PATH" 2>/dev/null; then
            echo "提示: 清空日志失败 ($LOG_PATH), 关闭日志切片" >&2
            LOG_CAPTURE_ENABLED=0
        fi
    fi
    LOG_SLICE_PENDING="$slice"
    LOG_SLICE_OFFSET=0
    if [ "$LOG_CAPTURE_ENABLED" -eq 1 ]; then
        mkdir -p "$LOG_SLICE_DIR" 2>/dev/null || true
        printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$table" "$sql_type" "$plan_mode" "$count" "$slice" "$concurrency" \
            >> "${LOG_SLICE_DIR}/manifest.tsv" 2>/dev/null || true
    fi
}
WARMUP_SEQ=0

# ============ 主逻辑 ============

echo "=============================================="
echo " MyScale 向量查询基准测试"
echo "=============================================="
echo "引擎:   $ENGINE"
echo "二进制: $CLICKHOUSE"
echo "目标:   $HOST:$PORT"
echo "时长:   ${TIMELIMIT}s / 次"
echo "重复:   $REPEAT 次 (去掉最大最小值取均值)"
echo "并发:   ${CONCURRENCIES[*]}"
echo "类型:   ${SQL_TYPES[*]}"
echo "行数:   ${ROW_COUNTS[*]}"
echo "缓存模式 plan modes: ${PLAN_MODES[*]} (raw=原始内联 / prepare=向量参数化)"
echo "缓存档位 cache_level: ${CACHE_LEVEL} (仅记录; 缓存开关由服务端配置决定)"

echo "输出:   $OUTPUT_CSV"
echo "=============================================="
echo ""

# -x 检查文件存在且有执行权限; 提前失败比跑到一半才发现更清晰
if [ ! -x "$CLICKHOUSE" ]; then
    echo "错误: 找不到 clickhouse 可执行文件: $CLICKHOUSE"
    exit 1
fi

# ---- 连接预检 + 内部查询的结果缓存开关 ----
# 连接失败时直接给出服务端返回的错误, 避免后续把"连不上/没权限"误报成"没有向量表"。
# 注意: clickhouse 客户端会在 stderr 打印 jemalloc 之类的启动警告, 因此 stdout 与
# stderr 必须分开收集, 只比较 stdout 并去掉空白, 不能把警告当成查询结果。
CONN_ERR=$(mktemp)
CONN_TEST=$("$CLICKHOUSE" client --host "$HOST" --port "$PORT" --query "SELECT 1" 2>"$CONN_ERR") || true
CONN_TEST=$(printf '%s' "$CONN_TEST" | tr -d '[:space:]')
if [ "$CONN_TEST" != "1" ]; then
    echo "错误: 无法连接 $HOST:$PORT" >&2
    if [ -s "$CONN_ERR" ]; then
        tail -5 "$CONN_ERR" | sed 's/^/    /' >&2
    fi
    rm -f "$CONN_ERR"
    exit 1
fi
rm -f "$CONN_ERR"
# users.xml 把 use_query_cache 设为 1 时, 访问 system.* 的查询会直接报
# QUERY_CACHE_USED_WITH_SYSTEM_TABLE (结果缓存不允许缓存系统表); 采样查询也不应
# 被结果缓存命中。因此内部元数据/采样查询统一追加 SETTINGS use_query_cache=0。
# 用一次 --use_query_cache=0 的探测判断服务端是否支持该设置, 不支持就不加子句。
QC_SETTING_CLAUSE=""
if "$CLICKHOUSE" client --host "$HOST" --port "$PORT" --use_query_cache=0 --query "SELECT 1" >/dev/null 2>&1; then
    QC_SETTING_CLAUSE=" SETTINGS use_query_cache=0"
fi

# ---- benchmark 会话显式下发 allow_experimental_analyzer ----
# clickhouse-benchmark 用编译期默认 Settings 构造上下文 (Benchmark.cpp:
# "Settings settings; addProgramOptions(...)" 后 setSettings), 未在命令行指定的
# setting 会按编译默认值下发, 覆盖 users.xml profile。该构建默认值为 0, 会让
# benchmark 会话里的分析器被关掉, 日志缺少 before build query plan /
# build query plan 两个阶段。这里在服务端注册了该 setting 时, 对所有 benchmark
# 调用显式下发 1。
BENCH_EXTRA_OPTS=()
ALLOW_ANALYZER=$("$CLICKHOUSE" client --host "$HOST" --port "$PORT" \
    --query "SELECT value FROM system.settings WHERE name='allow_experimental_analyzer'${QC_SETTING_CLAUSE}" \
    2>/dev/null | tr -d '[:space:]') || true
if [ -n "$ALLOW_ANALYZER" ]; then
    BENCH_EXTRA_OPTS+=("--allow_experimental_analyzer=1")
fi


# ---- 关键设置核对: 服务端实际值 vs users.xml 配置 ----
# 用途: 解释"计划阶段消失": before build query plan / build query plan 只在
#       计划缓存未命中时打印; 命中时走 reuse 分支, 日志里就没有这两个阶段。
#       本脚本每组正式测量前会先跑一条预热查询, 它会先填充计划缓存。
print_effective_settings() {
    local keys="enable_query_plan_cache use_query_cache enable_cast_vector only_cache_query_plan enable_query_tree_cache enable_vector_performance_test"
    local users_conf="${MS_USERS_CONF:-/etc/myscale-server/users.xml}"
    local effective profile_vals k v eff filev status
    echo "--- 关键设置核对 (实际值 vs users.xml: $users_conf) ---"
    effective=$("$CLICKHOUSE" client --host "$HOST" --port "$PORT" \
        --query "SELECT name, value FROM system.settings WHERE name IN ('enable_query_plan_cache','use_query_cache','enable_cast_vector','only_cache_query_plan','enable_query_tree_cache','enable_vector_performance_test') FORMAT TSVRaw${QC_SETTING_CLAUSE}" 2>/dev/null) || true
    profile_vals=""
    if [ -r "$users_conf" ]; then
        profile_vals=$(python3 - "$users_conf" $keys <<'PY' 2>/dev/null
import sys
import xml.etree.ElementTree as ET
path, keys = sys.argv[1], sys.argv[2:]
try:
    root = ET.parse(path).getroot()
    prof = root.find("./profiles/default")
except Exception:
    sys.exit(0)
if prof is None:
    sys.exit(0)
for k in keys:
    e = prof.find(k)
    print(f"{k}\t{(e.text or '').strip() if e is not None else ''}")
PY
)
    fi
    while IFS=$'\t' read -r k v; do
        [ -z "$k" ] && continue
        eff="$v"
        filev=$(printf '%s\n' "$profile_vals" | awk -F'\t' -v k="$k" '$1 == k { print $2; exit }')
        [ -z "$filev" ] && filev="(未配置)"
        if [ "$filev" = "(未配置)" ] || [ "$filev" = "$eff" ]; then
            status="OK"
        else
            status="不一致"
        fi
        printf '  %-40s 实际=%-6s users.xml=%-8s %s\n' "$k" "${eff:--}" "$filev" "$status"
    done <<< "$effective"
}
print_effective_settings


# ---- 命令行参数解析 (数据表序号 / 随机抽样条数的数值输入) ----
usage() {
    local self; self=$(basename "$0")
    cat >&2 <<EOF
用法: $self [选项] [表名 ...]

选项:
  -t, --tables <序号序列>     数据表序号, 空格/逗号分隔 (如 "1 3 5" 或 "1,3,5")
  -n, --row-counts <数值序列> 随机抽样向量条数, 空格/逗号分隔 (如 "100 1000")
  -l, --list                 列出库中含向量列的表及序号后退出
  -h, --help                 显示本帮助
  位置参数                    表名 (与 -t 二选一, 可混用)

示例:
  $self -l
  $self -t "1 2" -n "100 1000"
  $self -n "100 1000" benchmark_1536_1m benchmark_768_1m

说明: 计划缓存/结果缓存等开关不再由本脚本下发, 而是由 run-benchmark-loop.sh
      修改服务端 users.xml 后重启生效; 本脚本只通过 CACHE_LEVEL 记录档位名。
SQL 层对比维度为 PLAN_MODES: raw(原始内联) / prepare(向量参数化)。
EOF
    exit "${1:-0}"
}

# 列出 default 库含向量列的表/字段/维度并带行号 (供 -l 与 -t 序号使用)。
# stdout 只输出编号行, 便于 $(...) 捕获; -l 分支直接原样打印给用户。
list_tables_numbered() {
    local tables i=0 tname tcol dim err_file
    local -a pat_num=() pat_skip=()
    err_file=$(mktemp)
    tables=$("$CLICKHOUSE" client --host "$HOST" --port "$PORT" \
        --query "SELECT DISTINCT table FROM system.columns WHERE database='default' AND type LIKE 'Array(Float%)' ORDER BY table${QC_SETTING_CLAUSE}" 2>"$err_file") || true
    if [ -z "$tables" ]; then
        echo "错误: 未找到任何含向量列 (Array(Float%)) 的表" >&2
        # 把客户端/服务端的真实报错打出来, 避免"连接失败/权限不足"被误报成"没有表"
        if [ -s "$err_file" ]; then
            tail -3 "$err_file" | sed 's/^/    /' >&2
        fi
        rm -f "$err_file"
        return 1
    fi
    rm -f "$err_file"
    # 只对基准数据集表 (Benchmark_<维度>_<条数>[km]) 编号; 其余表 (如 MyScale 库里的
    # 历史手工表 "Benchmark") 只提示不编号 —— 该表按字典序排在最前, 曾导致 -t 1
    # 选中它而非 Benchmark_128_10m。被跳过的表仍可用表名作位置参数选择。
    while IFS= read -r tname; do
        [ -z "$tname" ] && continue
        if printf '%s' "$tname" | grep -qiE '^Benchmark_[0-9]+_[0-9]+[km]$'; then
            pat_num+=("$tname")
        else
            pat_skip+=("$tname")
        fi
    done <<< "$tables"
    # 没有任何表匹配数据集命名时退回全量编号, 保留对任意表的 -t 可用性
    if [ "${#pat_num[@]}" -eq 0 ]; then
        pat_num=("${pat_skip[@]}")
        pat_skip=()
    fi
    for tname in "${pat_num[@]}"; do
        i=$((i+1))
        tcol=$(detect_vector_column "$tname")
        dim=$(detect_vector_dimension "$tname" "$tcol")
        printf '%3d. %s (col=%s dim=%s)\n' "$i" "$tname" "$tcol" "${dim:-?}"
    done
    if [ "${#pat_skip[@]}" -gt 0 ]; then
        echo "(已跳过非基准数据集表: ${pat_skip[*]}; 如需测试请用表名作位置参数)" >&2
    fi
}

# 按序号序列解析出表名列表 (空格分隔写到 stdout); 序号不合法/越界时提示并忽略,
# 无有效表时输出为空。与 pgvector-benchmark.sh 的 resolve_table_numbers 同一套规则。
resolve_table_numbers() {
    local tables_info="$1" nums="$2" out="" n line total
    total=$(printf '%s\n' "$tables_info" | grep -c . || true)
    [ "$total" -eq 0 ] && { echo "错误: 未找到任何含向量列的表" >&2; return 1; }
    for n in $(echo "$nums" | tr ',' ' '); do
        case "$n" in
            ''|*[!0-9]*) echo "  ⚠ 忽略非法序号: '$n'" >&2 ;;
            *)
                if [ "$n" -ge 1 ] && [ "$n" -le "$total" ] 2>/dev/null; then
                    line=$(printf '%s\n' "$tables_info" | awk -v n="$n" 'NR==n' | awk '{print $2}')
                    [ -n "$line" ] && out="${out:+$out }$line"
                else
                    echo "  ⚠ 序号 $n 超出范围 (1-$total), 已忽略" >&2
                fi ;;
        esac
    done
    echo "$out"
}

TABLE_NUMS="" ROW_COUNTS_CLI="" DO_LIST=0
POS_TABLES=()
while [ "$#" -gt 0 ]; do
    case "$1" in
        -t|--tables)
            if [ -z "${2:-}" ]; then echo "错误: -t 缺少序号序列" >&2; usage 1; fi
            TABLE_NUMS="$2"; shift 2 ;;
        -n|--row-counts)
            if [ -z "${2:-}" ]; then echo "错误: -n 缺少数值序列" >&2; usage 1; fi
            ROW_COUNTS_CLI="$2"; shift 2 ;;
        -l|--list)   DO_LIST=1; shift ;;
        -h|--help)   usage 0 ;;
        --)          shift; POS_TABLES+=("$@"); break ;;
        -*)          echo "未知选项: $1" >&2; usage 1 ;;
        *)           POS_TABLES+=("$1"); shift ;;
    esac
done

if [ "$DO_LIST" -eq 1 ]; then
    echo "库中含向量列的表:" >&2
    list_tables_numbered || exit 1
    exit 0
fi

# 随机抽样条数数值输入 (-n): 优先级高于 ROW_COUNTS/ROW_COUNTS_OVERRIDE
if [ -n "$ROW_COUNTS_CLI" ]; then
    ROW_COUNTS=()
    for n in $(echo "$ROW_COUNTS_CLI" | tr ',' ' '); do
        case "$n" in
            ''|*[!0-9]*) echo "  ⚠ 忽略非法抽样数量: '$n'" >&2 ;;
            *) if [ "$n" -gt 0 ] 2>/dev/null; then ROW_COUNTS+=("$n"); else
                   echo "  ⚠ 忽略非正整数抽样数量: '$n'" >&2
               fi ;;
        esac
    done
    [ "${#ROW_COUNTS[@]}" -eq 0 ] && { echo "错误: -n 未提供有效抽样条数" >&2; usage 1; }
fi

# 数据表序号数值输入 (-t): 解析为表名, 与位置参数表名可混用
if [ -n "$TABLE_NUMS" ]; then
    tables_info=$(list_tables_numbered) || exit 1
    resolved=$(resolve_table_numbers "$tables_info" "$TABLE_NUMS")
    if [ -z "$resolved" ]; then echo "错误: -t 未解析出任何有效表" >&2; exit 1; fi
    for t in $resolved; do POS_TABLES+=("$t"); done
fi

# ---- Step 1: 输入表名 ----
echo ">>> Step 1: 输入测试表名"
echo ""

# 表名统一收进数组: -t 序号解析结果与位置参数表名合并 (见上方解析循环)。
TABLES=()

if [ "${#POS_TABLES[@]}" -gt 0 ]; then
    for t in "${POS_TABLES[@]}"; do
        TABLES+=("$t")
    done
    echo "从命令行参数获取表名: ${TABLES[*]}"
else
    echo "错误: 未指定任何表 (用 -t <序号> 或 <表名>, -l 查看序号, -h 帮助)" >&2
    usage 1
fi

echo ""

# 关联数组 (declare -A): 以表名为 key 缓存向量列名/维度/索引类型/索引度量,
# 避免后续反复查询 system 表; 索引信息供 Step 2 自动选择距离函数使用。
declare -A TABLE_VEC_COL
declare -A TABLE_DIM
declare -A TABLE_INDEX_TYPE
declare -A TABLE_INDEX_METRIC
declare -A TABLE_INDEX_METRIC_NAME

for table in "${TABLES[@]}"; do
    vec_col=$(detect_vector_column "$table")
    if [ -z "$vec_col" ]; then
        echo "错误: 表 '$table' 中未找到 Array(Float*) 类型的向量列"
        exit 1
    fi
    dim=$(detect_vector_dimension "$table" "$vec_col")
    IFS='|' read -r idx_type idx_metric_choice idx_metric_name <<< "$(detect_table_index "$table")"
    TABLE_VEC_COL["$table"]="$vec_col"
    TABLE_DIM["$table"]="$dim"
    TABLE_INDEX_TYPE["$table"]="$idx_type"
    TABLE_INDEX_METRIC["$table"]="$idx_metric_choice"
    TABLE_INDEX_METRIC_NAME["$table"]="$idx_metric_name"
    echo "  表: $table  向量列: $vec_col  维度: $dim"
    if [ -n "$idx_type" ]; then
        echo "    索引类型: $idx_type  索引度量: ${idx_metric_name:-未识别}"
    else
        echo "    索引类型: 未检测到 (表上没有向量索引, 查询将全表扫描)"
    fi
done

echo ""

# ---- Step 2: 选择距离函数 ----
# 自动选择: 按表名 Benchmark_<维度>_<条数> 到 datasets/datasets.json 匹配数据集,
# 取其 distance 字段映射选项 (l2→2, cosine→1, ip→3); 未匹配到则回落默认 1。
# 参数: $1=表名; 输出 "选项|数据集名|distance" 或空串。
auto_dist_choice() {
    local tbl="$1" tag dim_num cnt cnt_num out
    tag=$(printf '%s' "$tbl" | grep -iEo 'Benchmark_[0-9]+_[0-9]+[km]' | head -1)
    [ -n "$tag" ] || return 0
    dim_num=${tag#Benchmark_}; dim_num=${dim_num%%_*}
    cnt=${tag##*_}
    case "$cnt" in
        *[mM]) cnt_num=${cnt%[mM]}000000 ;;
        *[kK]) cnt_num=${cnt%[kK]}000 ;;
        *)     cnt_num=$cnt ;;
    esac
    out=$(python3 - "${SCRIPT_DIR}/../datasets/datasets.json" "$dim_num" "$cnt_num" <<'PY' 2>/dev/null
import json, sys
try:
    ds = json.load(open(sys.argv[1]))
    dim, cnt = int(sys.argv[2]), int(sys.argv[3])
    cands = [d for d in ds if d.get("vector_size") == dim]
    if not cands:
        sys.exit(0)
    best = next((d for d in cands if d.get("vector_count") == cnt), cands[0])
    dist = (best.get("distance") or "").lower()
    print({"l2": 2, "cosine": 1, "ip": 3}.get(dist, ""), best.get("name", ""), dist, sep="|")
except Exception:
    pass
PY
)
    printf '%s' "$out"
}

# 交互选择 1/2/3; 直接回车时优先用"表索引里绑定的度量", 其次 datasets.json,
# 都没有则默认 1。case 的 *) 分支同时覆盖 "1" 和空值/非法输入, 统一退回 cosineDistance。
echo ">>> Step 2: 选择距离函数"
echo ""
echo "  (MyScale: 检索统一走 distance('ef_s=…')(vector, q) 家族, 命中 ANN 索引;"
echo "   实际度量由建表时的向量索引决定, 下方默认值已按所选表的索引自动选择,"
echo "   与 benchmark/run.py 的 MyScale 客户端行为一致)"
echo "  1) cosineDistance (余弦距离, 默认)"
echo "  2) L2Distance (欧氏距离)"
echo "  3) dotProduct (点积, 排序方向为 DESC)"
echo ""
# 自动选择优先级: 所选表 DDL 里索引绑定的度量 (最可靠, 保证能命中索引)
#                 > datasets.json 的 distance 字段 > 默认余弦。
# 多表运行时脚本只有全局一个距离函数, 因此以第一张表为准; 其余表度量不同则告警。
AUTO_CHOICE=""; AUTO_DS=""; AUTO_DIST=""
first_tbl="${TABLES[0]:-}"
if [ -n "$first_tbl" ]; then
    if [ -n "${TABLE_INDEX_METRIC[$first_tbl]:-}" ]; then
        AUTO_CHOICE="${TABLE_INDEX_METRIC[$first_tbl]}"
        echo "  自动选择: $first_tbl ← 索引类型 ${TABLE_INDEX_TYPE[$first_tbl]} 的度量 ${TABLE_INDEX_METRIC_NAME[$first_tbl]} → 选项 $AUTO_CHOICE"
        # 同时对照 datasets.json, 便于发现数据集元数据与实际索引不一致
        if ds_out=$(auto_dist_choice "$first_tbl") && [ -n "$ds_out" ]; then
            IFS='|' read -r ds_choice ds_name ds_dist <<< "$ds_out"
            if [ -n "$ds_choice" ] && [ "$ds_choice" != "$AUTO_CHOICE" ]; then
                echo "  ⚠ datasets.json 匹配 $ds_name (distance=$ds_dist, 选项 $ds_choice) 与索引度量不一致, 以索引为准"
            fi
        fi
    elif ds_out=$(auto_dist_choice "$first_tbl") && [ -n "$ds_out" ]; then
        IFS='|' read -r AUTO_CHOICE AUTO_DS AUTO_DIST <<< "$ds_out"
        if [ -n "$AUTO_CHOICE" ]; then
            echo "  自动选择: $first_tbl ← 数据集 $AUTO_DS (distance=$AUTO_DIST) → 选项 $AUTO_CHOICE"
        fi
    fi
    # 多表: 其余表的索引度量与首表不一致时提示 (本次运行仍统一使用首表的距离函数)
    for t in "${TABLES[@]:1}"; do
        idx_choice="${TABLE_INDEX_METRIC[$t]:-}"
        if [ -n "$AUTO_CHOICE" ] && [ -n "$idx_choice" ] && [ "$idx_choice" != "$AUTO_CHOICE" ]; then
            echo "  ⚠ 表 $t 的索引度量 ${TABLE_INDEX_METRIC_NAME[$t]:-?} 与首表不同; 本次运行所有表统一使用选项 $AUTO_CHOICE"
        fi
    done
fi
# EOF 安全: 非交互运行 (stdin 关闭) 时回落自动/默认选项, 不中断脚本
if [ -n "$AUTO_CHOICE" ]; then
    read -p "请选择 (1/2/3, 回车=自动 $AUTO_CHOICE): " dist_choice || dist_choice=""
    dist_choice=${dist_choice:-$AUTO_CHOICE}
else
    read -p "请选择 (1/2/3, 默认 1): " dist_choice || dist_choice=""
    dist_choice=${dist_choice:-1}
fi

case "$dist_choice" in
    2) DISTANCE_FUNC="L2Distance"; SORT_DIR="ASC" ;;
    3) DISTANCE_FUNC="dotProduct"; SORT_DIR="DESC" ;;
    *) DISTANCE_FUNC="cosineDistance"; SORT_DIR="ASC" ;;
esac

# MyScale 检索函数名固定为 distance, 实际度量取索引上配置的
DISTANCE_FUNC="distance"
if [ "$dist_choice" = "3" ]; then
    echo "    注意: MyScale distance() 要求非 IP 度量按 ASC 排序; 仅当表的向量索引为 IP 度量时 ORDER BY dis DESC 才可用, 否则服务端会报错"
fi

echo "  距离函数: $DISTANCE_FUNC  排序方向: $SORT_DIR"
echo ""

# ---- Step 2.5: 检测向量索引 ----
# 索引检测结果只用于提示与 TABLE_INDEX_STATUS 记录; 写入 CSV 的 index_status
# 列并不使用这里的结果 (见下方说明, 恒写 index_active)。
echo ">>> Step 2.5: 检测向量索引状态"
echo ""

declare -A TABLE_INDEX_STATUS
HAS_INDEX_ISSUE=false
for table in "${TABLES[@]}"; do
    vec_col="${TABLE_VEC_COL[$table]}"
    # 只要退出码非 0 就进入 else, 视为不可用
    if check_vector_index "$table" "$vec_col"; then
        TABLE_INDEX_STATUS["$table"]="index_active"
    else
        TABLE_INDEX_STATUS["$table"]="full_scan"
        HAS_INDEX_ISSUE=true
    fi
done

if [ "$HAS_INDEX_ISSUE" = true ]; then
    echo ""
    echo "  ⚠ 部分表的向量索引未生效，查询将使用全表扫描，性能可能较差"
    # -n 非空; 正则 ^[Yy]$ 只接受单字符 y/Y, 其余 (含直接回车) 都算取消
    # EOF 安全: 非交互运行时视为未确认, 沿用 y/N 的默认分支 (N=中止)
    read -p "  是否继续测试? (y/N): " continue_choice || continue_choice=""
    if [[ ! "$continue_choice" =~ ^[Yy]$ ]]; then
        echo "已取消测试"
        exit 0
    fi
fi

echo ""

# ---- Step 3: 生成SQL文件 ----
echo ">>> Step 3: 生成SQL文件"
echo ""

# -p 允许目录已存在, 并递归创建父目录
mkdir -p "$SQL_DIR"

for table in "${TABLES[@]}"; do
    vec_col="${TABLE_VEC_COL[$table]}"
    # SQL 文件生成策略由 SQL_REGEN 控制 (默认 1):
    #   * SQL_REGEN=1: 不做校验, 全部重新采样生成, 确保查询与当前索引一致。
    #   * auto: 逐 row_count 粒度处理 —— n=1 每次重新采样生成; n>1 复用已有文件,
    #     具体校验在 generate_sql_for_table 内逐文件进行。
    #   * SQL_REGEN=0: 仅当该表下所有 sql_type × row_count 的 raw + prepare 文件
    #     都存在、非空、内容匹配时才整表复用。
    sql_files_exist=true
    if [ "$SQL_REGEN" = "0" ]; then
        for row_count in "${ROW_COUNTS[@]}"; do
            if ! sql_files_ready_for_count "$table" "$row_count"; then
                sql_files_exist=false
                break
            fi
        done
    else
        sql_files_exist=false
    fi

    if [ "$sql_files_exist" = true ]; then
        echo "  表 $table: 复用已有 SQL 文件 (SQL_REGEN=0)"
    else
        generate_sql_for_table "$table" "$vec_col" "$SORT_DIR"
    fi
done

echo ""

# 临时目录: 存放 benchmark stderr 日志等。trap ... EXIT 在脚本任何正常/异常退出时
# 执行; 双引号让 $WORK_DIR 在注册时即展开, 避免 trap 执行时变量已失效。
WORK_DIR=$(mktemp -d)
# 退出前先把最后一组测量日志追加到切片, 再清理临时目录。
cleanup_on_exit() {
    flush_log_slice
    rm -rf "$WORK_DIR"
}
trap cleanup_on_exit EXIT

# ---- Step 4: 运行基准测试 ----
echo ">>> Step 4: 运行基准测试"
echo ""

# 结果 CSV: 维度列 -> REPEAT 个 run_N -> 汇总列 -> 时间戳。
# 说明: 缓存开关不再由本脚本控制, 只用 cache_level 记录当前服务端档位;
#       plan_mode 区分 raw / prepare 两类 SQL。
NEW_HEADER="engine,table_name,distance_func,index_status,cache_level"
NEW_HEADER="${NEW_HEADER},sql_type,plan_mode,row_count,concurrency"
for i in $(seq 1 "$REPEAT"); do
    NEW_HEADER="${NEW_HEADER},run_${i}"
done
NEW_HEADER="${NEW_HEADER},qps_avg,qps_min,qps_max,mean_time_ms,p95_time_ms,p99_time_ms"
# 末列记录该组合的完成时间, 便于按时间区分多轮/多次运行的结果
NEW_HEADER="${NEW_HEADER},timestamp"

# 输出目录可能不存在 (默认相对路径 ../results/), 先建目录再写文件
mkdir -p "$(dirname "$OUTPUT_CSV")"

if [ ! -f "$OUTPUT_CSV" ]; then
    echo "$NEW_HEADER" > "$OUTPUT_CSV"
    echo "创建新的 CSV 文件: $OUTPUT_CSV"
else
    # 已有文件: 表头一致就继续追加; 不一致说明是旧版结构 (含 settings_profile /
    # 5 个缓存开关列等), 备份后重建。旧结构无法无损映射到新列, 因此不做逐行迁移。
    existing_header=$(head -1 "$OUTPUT_CSV")
    if [ "$existing_header" != "$NEW_HEADER" ]; then
        backup_file="${OUTPUT_CSV}.$(date '+%Y%m%d%H%M%S').bak"
        cp "$OUTPUT_CSV" "$backup_file"
        echo "CSV 表头不匹配，已备份旧文件到: $backup_file"
        echo "$NEW_HEADER" > "$OUTPUT_CSV"
        echo "已按新表头重建 CSV (cache_level/plan_mode 取代旧的 profile 列)"
    fi
    echo "追加到现有 CSV 文件: $OUTPUT_CSV ($(wc -l < "$OUTPUT_CSV") 行)"
fi
echo ""

echo "开始测试 ($(date '+%Y-%m-%d %H:%M:%S'))"
echo ""

# 循环嵌套顺序 (从外到内): concurrency -> sql_type -> plan_mode -> table
#   -> row_count -> repeat。每个最内层组合写 CSV 一行。
# 并发放在最外层: 先把一个并发下的全部 sql_type/plan_mode/表/条数跑完, 再换下一个
# 并发档位; 每个 (并发 × 表 × 形态 × 模式 × 条数) 组开始时都先执行一条
# 预热查询并清空日志, 见 begin_group_capture。
for concurrency in "${CONCURRENCIES[@]}"; do
    echo "############################################################"
    echo "# 并发数: $concurrency (重复 $REPEAT 次)"
    echo "############################################################"
    echo ""

for sql_type in "${SQL_TYPES[@]}"; do
    echo "############################################################"
    echo "# SQL 类型: $sql_type"
    echo "############################################################"
    echo ""
    for plan_mode in "${PLAN_MODES[@]}"; do
        echo "############################################################"
        echo "# plan_mode: $plan_mode  (raw=原始内联 / prepare=向量参数化)"
        echo "############################################################"
        echo ""

        for table in "${TABLES[@]}"; do
            echo "╔══════════════════════════════════════════════════════════════╗"
            echo "║ 引擎: $ENGINE"
            echo "║ 表: $table"
            echo "║   向量列: ${TABLE_VEC_COL[$table]}"
            echo "║   维度: ${TABLE_DIM[$table]}"
            echo "║   距离函数: $DISTANCE_FUNC"
            echo "║   plan_mode: $plan_mode"
            echo "║   cache_level: $CACHE_LEVEL (服务端配置)"
            echo "╚══════════════════════════════════════════════════════════════╝"
            echo ""

            for row_count in "${ROW_COUNTS[@]}"; do
                    if [ "$plan_mode" = "prepare" ]; then
                        sql_file="$SQL_DIR/${table}_${sql_type}_prepare_${row_count}.sql"
                    else
                        sql_file="$SQL_DIR/${table}_${sql_type}_${row_count}.sql"
                    fi

                    if [ ! -f "$sql_file" ]; then
                        echo "警告: SQL 文件不存在，跳过: $sql_file"
                        continue
                    fi

                    actual_queries=$(grep -c '^SELECT ' "$sql_file" || true)
                    if [ "${actual_queries:-0}" -eq 0 ]; then
                        echo "警告: SQL 文件没有 SELECT 语句，跳过: $sql_file"
                        continue
                    fi

                    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
                    echo " 表: $table  plan_mode: $plan_mode  cache_level: $CACHE_LEVEL  并发: $concurrency"
                    echo " SQL: $(basename "$sql_file") ($actual_queries 条 SELECT$( [ "$plan_mode" = prepare ] && echo ", $(wc -l < "$sql_file") 行含 SET 绑定" ))"
                    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

                    # 新测试组 (表/形态/模式/条数变化): 先跑一条预热查询, 再清空日志,
                    # 然后才开始正式测量。日志切片以本组为单位落盘。
                    group_slice=""
                    if [ -n "$LOG_SLICE_DIR" ]; then
                        # 切片名带并发数: 并发在最外层后, 每个并发档位各有一份切片,
                        # 不能共用一个文件名 (否则不同并发的日志会混在一起)。
                        group_slice="${LOG_SLICE_DIR}/${table}_${sql_type}_${plan_mode}_${row_count}_c${concurrency}.log"
                    fi
                    begin_group_capture "$group_slice" "$sql_file" "$plan_mode" \
                        "$table" "$sql_type" "$row_count" "$concurrency"

                        echo ""
                        echo "  并发数: $concurrency (重复 $REPEAT 次)"

                        # 每次运行的 QPS 与三项延迟 (毫秒) 分别收集。
                        qps_values=()
                        mean_ms_values=()
                        p95_ms_values=()
                        p99_ms_values=()

                        for run in $(seq 1 "$REPEAT"); do
                            echo -n "    第 ${run}/${REPEAT} 次... "
                            set +e
                            measure_out=$(measure_once "$sql_file" "$plan_mode" "$concurrency" \
                                "$WORK_DIR/run_${table}_${sql_type}_${plan_mode}_${row_count}_${concurrency}_${run}")
                            exit_code=$?
                            set -e

                            if [ "$exit_code" -ne 0 ] || [ -z "$measure_out" ]; then
                                echo "错误 (exit=$exit_code)，记录 QPS=0"
                                qps_values+=(0)
                                continue
                            fi

                            IFS=$'\t' read -r qps mean_ms p95_ms p99_ms <<< "$measure_out"
                            if [ -z "$qps" ] || [ "$qps" = "0.000" ]; then
                                echo "警告: 无法解析 QPS，记录为 0"
                                qps_values+=(0)
                            else
                                # 三项延迟各自独立纳入统计
                                mean_ms_values+=("$mean_ms")
                                if [ -n "$p95_ms" ]; then p95_ms_values+=("$p95_ms"); fi
                                if [ -n "$p99_ms" ]; then p99_ms_values+=("$p99_ms"); fi
                                echo "QPS = $qps (mean=${mean_ms}ms, p95=${p95_ms:-?}ms, p99=${p99_ms:-?}ms)"
                                qps_values+=("$qps")
                            fi
                        done

                        # 汇总 QPS: 样本数 >2 时去掉一个最大、一个最小值后取均值;
                        # <=2 时直接平均。sort -n 按数值排序, 不能按字典序。
                        sorted_qps=$(printf '%s\n' "${qps_values[@]}" | sort -n)
                        count=${#qps_values[@]}

                        if [ "$count" -le 2 ]; then
                            qps_avg=$(printf '%s\n' "${qps_values[@]}" | awk '{sum+=$1; n++} END {printf "%.3f", sum/n}')
                            qps_min=$(printf '%s\n' "${qps_values[@]}" | sort -n | head -1)
                            qps_max=$(printf '%s\n' "${qps_values[@]}" | sort -n | tail -1)
                        else
                            qps_min=$(echo "$sorted_qps" | head -1)
                            qps_max=$(echo "$sorted_qps" | tail -1)
                            qps_avg=$(echo "$sorted_qps" | sed '1d;$d' | awk '{sum+=$1; n++} END {printf "%.3f", sum/n}')
                        fi

                        mean_time_ms=$(aggregate_mean "${mean_ms_values[@]}")
                        p95_time_ms=$(aggregate_mean "${p95_ms_values[@]}")
                        p99_time_ms=$(aggregate_mean "${p99_ms_values[@]}")

                        echo "  ─────────────────────────────────────"
                        echo "  结果: 均值=$qps_avg  最小=$qps_min  最大=$qps_max"
                        echo "  延迟 (ms): mean=$mean_time_ms  p95=$p95_time_ms  p99=$p99_time_ms  (有效: mean ${#mean_ms_values[@]}, p95 ${#p95_ms_values[@]}, p99 ${#p99_ms_values[@]} / ${REPEAT} 次)"
                        echo ""

                        # 拼一行 CSV: 维度列 + 每次运行的 QPS + 汇总列。
                        # 字段未做引号/转义, 依赖取值中无逗号。
                        csv_line="${ENGINE},${table},${DISTANCE_FUNC},index_active,${CACHE_LEVEL},${sql_type},${plan_mode},${row_count},${concurrency}"
                        for v in "${qps_values[@]}"; do
                            csv_line="${csv_line},${v}"
                        done
                        # 若样本数不足 REPEAT (正常流程不会, 数组总是追加), 用空字段补齐 run 列
                        for _ in $(seq $((count + 1)) $REPEAT); do
                            csv_line="${csv_line},"
                        done
                        csv_line="${csv_line},${qps_avg},${qps_min},${qps_max},${mean_time_ms},${p95_time_ms},${p99_time_ms}"
                        csv_line="${csv_line},$(date '+%Y-%m-%d %H:%M:%S')"
                        echo "$csv_line" >> "$OUTPUT_CSV"

                    echo ""
                done    # for row_count
        done    # for table
    done    # for plan_mode
done    # for sql_type
done    # for concurrency

echo "=============================================="
echo " 测试完成! ($(date '+%Y-%m-%d %H:%M:%S'))"
echo " 结果文件: $OUTPUT_CSV"
echo "=============================================="
echo " "
echo "--- CSV 内容预览 (最后20行) ---"
# column -t 按列对齐, -s',' 指定逗号分隔; 系统没有 column 时 (或执行失败) 回退为原文输出。
tail -20 "$OUTPUT_CSV" | column -t -s',' 2>/dev/null || tail -20 "$OUTPUT_CSV"
