# -*- coding: utf-8 -*-
"""CK / MyScale 多缓存档 QPS 对比图（每张图上下两个子图）。

数据读取、轮内/轮间平均、维度簇布局、配色与 EPS 导出全部复用 gen_qps_report.py：
- 数据源：results/csv/clickhouse-benchmark-results.csv / myscale-benchmark-results.csv
- 每个 (表, profile, sql_type) 的 QPS = 每轮 run_1..run_N 的均值，再对各轮均值取平均
- 每张图：上子图 ClickHouse，下子图 MyScale；横轴按 sql_type 分组，
  组内按 5 个数据集（维度升序）分簇，簇内并排各缓存档位

默认输出到 results/charts/：
  ck_ms_qps_2states_3types_c8.eps
  ck_ms_qps_4states_4types_c8.eps
  ck_ms_qps_4states_3types_c8.eps

sql_type 按各库实际数据绘制：完全缺失的 sql_type 仍保留组位置并标注 no data
（当前 ClickHouse 没有 normal_random；MyScale 的 normal_random 仅 3 个数据集）。

用法：
  python gen_qps_cache_compare.py
  python gen_qps_cache_compare.py -c 8 --no-title
"""

import argparse
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
# 脚本可能放在 benchmark/（analysis 目录不可写时），也可能放在 benchmark/analysis/。
for _dir in (HERE, os.path.join(HERE, 'analysis')):
    if os.path.isdir(_dir) and _dir not in sys.path:
        sys.path.insert(0, _dir)

try:
    import gen_qps_report as q
except ImportError:          # 支持 python -m benchmark.gen_qps_cache_compare
    from benchmark.analysis import gen_qps_report as q


# 缓存档位按 pflag 布尔量匹配，避免把 MyScale 的 off/plan_cache/... 与 CK 的
# ck_off/ck_plan_cache/... 写死成两套名字。name 仅用于提示信息。
OFF = {'name': 'ck_off', 'plan': False, 'only': False, 'cast': False}
FULL = {'name': 'ck_plan_cache', 'plan': True, 'only': False, 'cast': False}
ONLY = {'name': 'ck_only_plan_cache', 'plan': True, 'only': True, 'cast': False}
ONLY_CAST = {'name': 'ck_only_plan_cast', 'plan': True, 'only': True, 'cast': True}

FIGURES = [
    {
        'out': 'ck_ms_qps_2states_3types_c%s.eps',
        'profiles': [OFF, FULL],
        'types': ['normal', 'cast', 'cast_array'],
        'desc': 'off / full plan cache',
    },
    {
        'out': 'ck_ms_qps_4states_4types_c%s.eps',
        'profiles': [OFF, FULL, ONLY, ONLY_CAST],
        'types': ['normal', 'normal_random', 'cast', 'cast_array'],
        'desc': 'four cache states',
    },
    {
        'out': 'ck_ms_qps_4states_3types_c%s.eps',
        'profiles': [OFF, FULL, ONLY, ONLY_CAST],
        'types': ['normal', 'cast', 'cast_array'],
        'desc': 'four cache states',
    },
]


def resolve_profile(meta, spec):
    """按 (plan, only, cast) 布尔组合在数据中定位档位；同名优先。"""
    pf = meta['pflag']
    want = (spec['plan'], spec['only'], spec['cast'])
    matches = []
    for p in meta['order']:
        f = pf[p]
        if f['rc'] or f.get('ovec'):
            continue
        if (bool(f['plan']), bool(f['only']), bool(f['cast'])) == want:
            matches.append(p)
    if not matches:
        return None
    return spec['name'] if spec['name'] in matches else matches[0]


def profile_color(meta, profile, spec):
    """沿用 gen_qps_report 的 LEVEL_COLOR；cast 档使用未占用的 (0, 3) 槽位。

    color_of() 只看 (是否结果缓存, cache_level)，cache_level 不含 cast，
    因此 only_plan_cache 与 only_plan_cast 会得到同一种颜色；这里用
    LEVEL_COLOR 中现成的紫色槽位把 cast 档区分开。
    """
    if spec['cast']:
        return q.LEVEL_COLOR.get((0, 3), '#b07aa1')
    return q.color_of(meta['pflag'][profile])


def profile_label(meta, profile, spec):
    """沿用 gen_qps_report 的 cn_of()，cast 档追加 + cast。"""
    text = q.cn_of(meta['pflag'][profile])
    return text + 'R' if spec['cast'] else text


def prepare_panel(db, meta, specs, wanted_types):
    """选中档位、sql_type 与数据集；缺失项按 gen_qps_report 的方式跳过。"""
    if meta is None:
        return None

    resolved = []
    for spec in specs:
        p = resolve_profile(meta, spec)
        if p is None:
            print('[warn] %s 缺少缓存档 %s，跳过该柱' % (db, spec['name']),
                  file=sys.stderr)
            continue
        resolved.append((p, spec, profile_color(meta, p, spec),
                         profile_label(meta, p, spec)))
    if not resolved or resolved[0][1]['name'] != specs[0]['name']:
        print('[warn] %s 缺少基准档 %s，跳过该子图' % (db, specs[0]['name']),
              file=sys.stderr)
        return None

    base = resolved[0][0]
    types = list(wanted_types)
    for st in types:
        if st not in meta['types']:
            print('[info] %s 无 sql_type=%s，该组标注 no data' % (db, st),
                  file=sys.stderr)
    dims = q.dims_with_base(meta['recs'], meta['tables'], base, types)
    if not dims:
        return None
    if len(dims) < len(meta['tables']):
        print('[info] %s 仅 %d/%d 个数据集有基准数据'
              % (db, len(dims), len(meta['tables'])), file=sys.stderr)
    for st in types:
        if st not in meta['types']:
            continue
        have = sum(1 for t in dims
                   if any((t, p, st) in meta['recs'] for p, _, _, _ in resolved))
        if have == 0:
            print('[info] %s %s 无任何档位数据，该组标注 no data' % (db, st),
                  file=sys.stderr)
        elif have < len(dims):
            print('[info] %s %s 仅 %d/%d 个数据集有数据，缺失柱按 0 绘制'
                  % (db, st, have, len(dims)), file=sys.stderr)
    return {'profiles': resolved, 'types': types, 'dims': dims}


def draw_dim_qps_ax(ax, recs, panel, title, xlim_span=None):
    """把 gen_qps_report._draw_dim_qps 的布局画到指定 ax 上（不创建/保存图）。

    结构保持一致：sql_type 组 × 维度簇 × 缓存档位柱；维度数字标在簇下，
    SQL 类型标在组中心，图例单行靠右。唯一区别是支持外部传入 ax 和
    两个子图共用同一横向跨度，避免 CK/MS 柱宽不一致。
    """
    from matplotlib.transforms import blended_transform_factory

    profiles = panel['profiles']
    dims, types = panel['dims'], panel['types']
    n, nd = len(profiles), len(dims)
    group_w = nd * q.CLUSTER_W + q.GROUP_GAP
    span = len(types) * group_w - q.GROUP_GAP
    bw = q.CLUSTER_W * 0.80 / n
    tr = blended_transform_factory(ax.transData, ax.transAxes)

    maxv = 0.0
    legend_done = False
    missing_groups = []
    for g, st in enumerate(types):
        group_has_data = any(recs.get((t, p, st), 0.0) > 0
                             for t in dims for p, _, _, _ in profiles)
        if not group_has_data:
            missing_groups.append(g)
            continue
        for j, t in enumerate(dims):
            cx = g * group_w + (j + 0.5) * q.CLUSTER_W
            ax.text(cx, -0.012, str(q._dim_num(t)), transform=tr,
                    ha='center', va='top', fontsize=20, color='#182230')
            for i, (p, _spec, color, label) in enumerate(profiles):
                v = recs.get((t, p, st), 0.0)
                ax.bar(cx + (i - (n - 1) / 2.0) * bw, v, bw * 0.80,
                       color=color, zorder=3,
                       label=(label if not legend_done else None))
                maxv = max(maxv, v)
            legend_done = True

    top = maxv * (1.15 if q.SUPPRESS_TITLES else 1.3)
    ax.set_ylim(0, top if top > 0 else 1.0)
    for g in missing_groups:
        cx = g * group_w + nd * q.CLUSTER_W / 2.0
        ax.text(cx, (top if top > 0 else 1.0) * 0.5, 'no data',
                ha='center', va='center', fontsize=20, color='#5f6f84')
    ax.set_xlim(-0.2, (xlim_span if xlim_span is not None else span) + 0.2)
    ax.set_xticks([g * group_w + nd * q.CLUSTER_W / 2.0 for g in range(len(types))])
    ax.set_xticklabels(types, fontsize=24)
    ax.tick_params(axis='x', pad=26)
    ax.set_ylabel('QPS (queries/sec)', fontsize=17)
    if not q.SUPPRESS_TITLES:
        ax.set_title(title, fontsize=28)
    ax.grid(axis='y', color='#dfe6f0', lw=0.8, zorder=0)
    for s in ('top', 'right'):
        ax.spines[s].set_visible(False)
    ax.legend(fontsize=17, ncol=n, frameon=False, loc='upper right', reverse=True,
              columnspacing=1.0, handlelength=1.2, handletextpad=0.5)


def draw_combined(fig_spec, metas, concurrency, out_path):
    """一张图上下两个子图：ClickHouse 在上、MyScale 在下。"""
    plt = q._plt()
    panels = []
    for db in ('ClickHouse', 'MyScale'):
        panels.append((db, prepare_panel(db, metas.get(db), fig_spec['profiles'],
                                         fig_spec['types']), metas.get(db)))
    if not any(panel for _, panel, _ in panels):
        print('[warn] 无可用数据，跳过 %s' % out_path, file=sys.stderr)
        return None

    spans = []
    for _, panel, _ in panels:
        if panel:
            nd = len(panel['dims'])
            spans.append(len(panel['types']) * (nd * q.CLUSTER_W + q.GROUP_GAP)
                         - q.GROUP_GAP)
    common_span = max(spans) if spans else 0.0
    fig_w = max(12.5, common_span * 1.05)
    fig, axes = plt.subplots(2, 1, figsize=(fig_w, 9.2), dpi=200)

    for ax, (db, panel, meta) in zip(axes, panels):
        if panel is None:
            ax.axis('off')
            ax.text(0.5, 0.5, '%s: missing QPS data' % db,
                    transform=ax.transAxes, ha='center', va='center',
                    fontsize=20, color='#c0392b')
            continue
        # title = ('%s · concurrency=%s · avg of %s · baseline=no plan cache · %d dims'
        #          % (db, concurrency, q.runs_txt(meta.get('rounds')), len(panel['dims'])))
        title = ('%s' % (db))
        draw_dim_qps_ax(ax, meta['recs'], panel, title, xlim_span=common_span)

    fig.tight_layout()
    fig.subplots_adjust(hspace=0.55)      # 给上方子图的维度/SQL 类型标注留出空间
    q.save_chart(fig, out_path, bbox_inches='tight')
    plt.close(fig)
    print('[OK] %s  (%s)' % (out_path, fig_spec['desc']))
    return out_path


def parse_args():
    ap = argparse.ArgumentParser(
        description='CK/MyScale 多缓存档 QPS 对比：每张图 CK/MS 上下两个子图')
    ap.add_argument('-c', '--concurrency', default=q.DEFAULT_CONCURRENCY,
                    help='并发数（默认 %s）' % q.DEFAULT_CONCURRENCY)
    ap.add_argument('--no-title', action='store_true',
                    help='图内不画子图标题（坐标轴、维度标注和图例保留）')
    return ap.parse_args()


def main():
    args = parse_args()
    q.SUPPRESS_TITLES = args.no_title
    q._plt()
    os.makedirs(q.CHART_DIR, exist_ok=True)

    metas = {}
    for db, src in (('ClickHouse', q.CK_SRC), ('MyScale', q.MS_SRC)):
        try:
            metas[db] = q.load_ckms(src, args.concurrency)
        except FileNotFoundError:
            print('[warn] 缺少 %s，%s 子图留空' % (src, db), file=sys.stderr)
            metas[db] = None
    if not any(metas.values()):
        raise SystemExit('[ERR] 没有可用的 CK/MS QPS 数据')

    made = []
    for spec in FIGURES:
        fname = spec['out'] % args.concurrency
        out_path = os.path.normpath(os.path.join(q.CHART_DIR, fname))
        if draw_combined(spec, metas, args.concurrency, out_path):
            made.append(fname)

    print('charts saved to', os.path.normpath(q.CHART_DIR))
    for fname in made:
        print('  ', fname)


if __name__ == '__main__':
    main()