#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Generate an EPS version of the vector-query comparison figure.

The layout follows ``纯向量查询.png``: two columns comparing the SQL form used
by relational databases with the API form used by dedicated vector databases.

Code lines are syntax-highlighted token by token: keywords, function/method
names, aliases, API parameter names, strings and numbers each get their own
color, while comment lines stay gray.

By default the figure is redrawn with vector text, which stays sharp in LaTeX.
Pass ``--raster`` to wrap the original PNG bitmap into an EPS instead.

Usage:
  python3 draw_vector_query_modes.py
  python3 draw_vector_query_modes.py -o vector_query_modes.eps
  python3 draw_vector_query_modes.py --raster
"""

from __future__ import annotations

import argparse
import os
import sys
import re

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
SOURCE_PNG = os.path.join(HERE, "纯向量查询.png")

HEADER_FONT = dict(family=["DejaVu Serif", "Liberation Serif", "serif"],
                   fontsize=13.5, color="#111111")
CODE_FONT = dict(family=["DejaVu Sans Mono", "Liberation Mono", "monospace"],
                 fontsize=12.2, color="#111111")
SQL_FONT = dict(CODE_FONT, fontweight="bold")
LABEL_FONT = dict(family=["DejaVu Serif", "Liberation Serif", "serif"],
                  fontsize=12.5, color="#111111")
BG_COLOR = "none"   # soft warm off-white

# ---- syntax colors ----
C_KW    = "#1F6FB2"   # keywords
C_FUNC  = "#7A3CA3"   # function / method names
C_ALIAS = "#B5651D"   # alias identifiers
C_PARAM = "#0F7B6C"   # API parameter names
C_STR   = "#2E7D32"   # strings
C_NUM   = "#C0392B"   # numbers
C_COM   = "#6B7280"   # comments
C_DEF   = "#111111"   # default

SQL_KW = {"SELECT", "FROM", "AS", "ORDER", "BY", "ASC", "DESC",
          "LIMIT", "WHERE", "AND", "OR", "IN", "ON", "JOIN"}
FUNCS  = {"cast", "distance", "search"}
ALIAS  = {"dis", "dist"}
PARAMS = {"collection_name", "data", "anns_field", "search_params",
          "limit", "output_fields", "metric_type", "params", "ef", "Array(Float32)"}

LEFT_HEADER = "Relational Databases: Vector Queries via SQL"
LEFT_CODE = [
    "# MyScaleDB cast",
    "SELECT id, distance(embedding, ",
    "   cast('[...]', 'Array(Float32)')) AS dist",
    "FROM items ORDER BY dist ASC LIMIT 10;",
    "# MyScaleDB cast_array",
    "SELECT id, distance(embedding, ",
    "   cast([...] AS Array(Float32))) AS dist",
    "FROM items ORDER BY dist ASC LIMIT 10;",
    "# MyScaleDB normal",
    "SELECT id, distance(embedding, [...]) AS",
    "dist FROM items ORDER BY dist ASC LIMIT 10;",
]

RIGHT_HEADER = "Vector Databases: Vector Queries via API"
RIGHT_CODE = [
    "# Milvus",
    "client.search(",
    "    collection_name=\"items\",",
    "    data=[query_vec],",
    "    anns_field=\"embedding\",",
    "    search_params={\"metric_type\":",
    "\"COSINE\", \"params\": {\"ef\": 100}},",
    "    limit=10,",
    "    output_fields=[\"id\", \"category\"])",
]

W_UNITS = 560
H_UNITS = 720

HEADER_TO_CODE = 52
LINE_STEP = 30
LABEL_GAP = 55
TOP_MARGIN = 32
X_LEFT = 35

_TOKEN_RE = re.compile(
    r'("(?:[^"\\]|\\.)*"|\'(?:[^\'\\]|\\.)*\'|\d+|[A-Za-z_][A-Za-z0-9_]*|[^A-Za-z0-9_"\']+)'
)


def _color_for(tok: str) -> str:
    if not tok:
        return C_DEF
    if (tok[0] in "\"'") and tok[-1:] == tok[0]:
        return C_STR
    if tok.isdigit():
        return C_NUM
    if tok.upper() in SQL_KW and tok.isalpha():
        return C_KW
    if tok in FUNCS:
        return C_FUNC
    if tok in ALIAS:
        return C_ALIAS
    if tok in PARAMS:
        return C_PARAM
    return C_DEF

def draw_vector_figure(out_path: str, png_path: str | None = None) -> None:
    matplotlib.rcParams["ps.fonttype"] = 42
    matplotlib.rcParams["ps.useafm"] = False
    matplotlib.rcParams["pdf.fonttype"] = 42

    fig = plt.figure(figsize=(10.34, 5.15), dpi=150)
    fig.patch.set_facecolor(BG_COLOR)

    # monospace char width in figure fraction (measured once)
    fig.canvas.draw()
    rend = fig.canvas.get_renderer()
    probe = fig.text(0.0, 0.5, "0" * 10, **SQL_FONT)
    bb = probe.get_window_extent(rend)
    char_adv = (bb.width / fig.bbox.width) / 10.0
    probe.remove()

    def draw_code_line(x, y, line, font):
        font_kwargs = {k: v for k, v in font.items() if k != "color"}
        cx = x
        for tok in _TOKEN_RE.findall(line):
            if tok.strip():
                fig.text(cx, y, tok, ha="left", va="top",
                         color=_color_for(tok), **font_kwargs)
            cx += len(tok) * char_adv

    def column(x, header, code, label, label_x, bold_code=False):
        fig.text(x, 0.965, header, ha="left", va="top", **HEADER_FONT)
        y = 0.902
        for line in code:
            if line.startswith("#"):
                fig.text(x, y, line, ha="left", va="top", color=C_COM,
                         **{k: v for k, v in CODE_FONT.items() if k != "color"})
            else:
                draw_code_line(x, y, line, SQL_FONT if bold_code else CODE_FONT)
            y -= 0.0525
        fig.text(label_x, 0.329, label, ha="center", va="top", **LABEL_FONT)

    column(0.012, LEFT_HEADER, LEFT_CODE, "(a)", 0.245, bold_code=True)
    column(0.518, RIGHT_HEADER, RIGHT_CODE, "(b)", 0.755, bold_code=True)

    fig.savefig(out_path, format="eps", facecolor=BG_COLOR,
                transparent=True, bbox_inches="tight", pad_inches=0.02)
    if png_path:
        fig.savefig(png_path, dpi=200, facecolor=BG_COLOR,
                    transparent=True, bbox_inches="tight", pad_inches=0.02)
        print(f"Wrote {png_path}")
    plt.close(fig)
    print(f"Wrote {out_path}")


def wrap_raster(source: str, out_path: str) -> None:
    """Embed the source PNG bitmap into an EPS (exact pixel reproduction)."""
    import matplotlib.image as mpimg

    if not os.path.exists(source):
        raise SystemExit(f"[ERR] source image not found: {source}")
    img = mpimg.imread(source)
    h, w = img.shape[:2]
    fig = plt.figure(figsize=(w / 100.0, h / 100.0), dpi=150)
    ax = fig.add_axes([0, 0, 1, 1])
    ax.imshow(img)
    ax.axis("off")
    fig.savefig(out_path, format="eps", facecolor="white")
    plt.close(fig)
    print(f"Wrote {out_path}")


def main() -> None:
    ap = argparse.ArgumentParser(
        description="Generate an EPS of the vector-query comparison figure")
    ap.add_argument("-o", "--out", default=os.path.join(HERE, "vector_query_modes_v.eps"),
                    help="EPS output path (default: vector_query_modes_v.eps)")
    ap.add_argument("--raster", action="store_true",
                    help="wrap 纯向量查询.png as a bitmap EPS instead of redrawing")
    ap.add_argument("--png", metavar="PATH",
                    help="also export a PNG preview of the redrawn figure")
    args = ap.parse_args()

    if args.raster:
        wrap_raster(SOURCE_PNG, args.out)
    else:
        draw_vector_figure(args.out, args.png)


if __name__ == "__main__":
    main()
