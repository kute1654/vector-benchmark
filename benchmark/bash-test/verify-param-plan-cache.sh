#!/bin/bash
# 参数化物理计划缓存的正确性验证。
# 用法: bash verify-param-plan-cache.sh          (需服务端已启动)
#
# 关注三件事:
#   1) 缓存开/关结果必须逐条一致;
#   2) 同一形状换值必须真的命中 (QueryPlanCacheHits > 0);
#   3) 值参与计划结构 (LIMIT)、同值裸字面量冲突、含不可克隆 step (聚合) 的形态必须不缓存。
set -u

CH="${CH:-/home/clickhouse/build/programs/clickhouse}"
HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-9100}"
DB=qc_test
T=$DB.vt
COMMON="--multiquery --allow_experimental_analyzer=1 --use_query_cache=0"

qq() { "$CH" client --host "$HOST" --port "$PORT" --query "$1" 2>&1; }
events() { qq "SELECT event, value FROM system.events WHERE event LIKE 'QueryPlanCache%' AND value>0 FORMAT TSVRaw"; }

echo "== 建表 (16 维数组, 5 万行) =="
qq "DROP DATABASE IF EXISTS $DB SYNC" >/dev/null
qq "CREATE DATABASE $DB"
qq "CREATE TABLE $T (id UInt64, v Array(Float32)) ENGINE = MergeTree ORDER BY id"
qq "INSERT INTO $T SELECT number, arrayMap(x -> toFloat32(x + number), range(16)) FROM numbers(50000)" || exit 1

Q1="SELECT id, L2Distance(v, {vec:Array(Float32)}) AS d FROM $T ORDER BY d ASC LIMIT 5"
Q2="SELECT id, L2Distance(v, {vec:Array(Float32)}) AS d FROM $T WHERE L2Distance(v, {vec:Array(Float32)}) > {th:Float64} ORDER BY d ASC LIMIT 3"
V1="[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]"
V2="[100,101,102,103,104,105,106,107,108,109,110,111,112,113,114,115]"
V3="[15,14,13,12,11,10,9,8,7,6,5,4,3,2,1,0]"

# 一个会话内 3 次同形状不同值 + 2 次双参数同形状不同值。
# 每条语句都必须以 ; 结尾, 否则 clickhouse-client 的多语句切分会把 SELECT 和下一条 SET 连成一句。
pairs() {
    printf "SET param_vec = '%s';\n%s;\n" "$V1" "$Q1"
    printf "SET param_vec = '%s';\n%s;\n" "$V2" "$Q1"
    printf "SET param_vec = '%s';\n%s;\n" "$V3" "$Q1"
    printf "SET param_vec = '%s';\nSET param_th = '1000';\n%s;\n" "$V1" "$Q2"
    printf "SET param_vec = '%s';\nSET param_th = '300';\n%s;\n" "$V1" "$Q2"
}

echo
echo "== 缓存关闭 =="
pairs | "$CH" client --host "$HOST" --port "$PORT" $COMMON --enable_query_plan_cache=0 --queries-file /dev/stdin > /tmp/pc_off.txt 2>&1
cat /tmp/pc_off.txt

echo
echo "== 缓存开启 =="
pairs | "$CH" client --host "$HOST" --port "$PORT" $COMMON --enable_query_plan_cache=1 --queries-file /dev/stdin > /tmp/pc_on.txt 2>&1
cat /tmp/pc_on.txt

echo
echo "== 命中情况 =="
events

echo
if diff -q /tmp/pc_off.txt /tmp/pc_on.txt >/dev/null; then
    echo "OK: 缓存开/关结果逐条一致"
else
    echo "MISMATCH:"; diff -u /tmp/pc_off.txt /tmp/pc_on.txt
fi

echo
echo "== 负向: LIMIT 参数化 =="
for n in 3 7; do
    printf "SET param_n = '%s';\nSELECT id FROM $T ORDER BY id LIMIT {n:UInt64};\n" "$n" \
      | "$CH" client --host "$HOST" --port "$PORT" $COMMON --enable_query_plan_cache=1 --queries-file /dev/stdin 2>&1 | tail -2
done
events

echo
echo "== 负向: 同值裸字面量 (WHERE id={x} AND id=5) =="
for x in 5 9; do
    printf "SET param_x = '%s';\nSELECT id FROM $T WHERE id = {x:UInt64} AND id = 5;\n" "$x" \
      | "$CH" client --host "$HOST" --port "$PORT" $COMMON --enable_query_plan_cache=1 --queries-file /dev/stdin 2>&1 | tail -1
done
events

echo
echo "== 负向: 聚合查询 (AggregatingStep 未实现 clone) =="
for k in 3 7; do
    printf "SET param_k = '%s';\nSELECT countIf(id > {k:UInt64}) FROM $T;\n" "$k" \
      | "$CH" client --host "$HOST" --port "$PORT" $COMMON --enable_query_plan_cache=1 --queries-file /dev/stdin 2>&1 | tail -1
done
events

echo
echo "== 文本+cast 形态 (prepare cast): 换值后结果必须不同 =="
for v in "$V1" "$V2"; do
    printf "SET param_vec_text = '%s';\nSELECT id, L2Distance(v, cast({vec_text:String}, 'Array(Float32)')) AS d FROM $T ORDER BY d ASC LIMIT 3;\n" "$v" \
      | "$CH" client --host "$HOST" --port "$PORT" $COMMON --enable_query_plan_cache=1 --queries-file /dev/stdin 2>&1 | tail -3
done
events

qq "DROP DATABASE IF EXISTS $DB SYNC" >/dev/null
echo
echo "done"
