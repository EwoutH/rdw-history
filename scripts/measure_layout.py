"""Compare two layouts of the event files of a built store.

A: sorted by (key_id, col), written by DuckDB (dictionary-encoded key_id).
B: sorted by (col, key_id), written by pyarrow with key_id delta-encoded.

Sizes are measured with 1M-row row groups (as in a full store). Query times are measured with row
groups of `--rg` rows, so that a sample store has about as many row groups per column as a full store
(1M / sample modulus), which is what row-group skipping depends on.

Queries: the state of 3 columns as of the newest source; decoding the widest source (all columns).

Usage: python scripts/measure_layout.py <store> [--rg 10000] [--repeat 3]
"""

from __future__ import annotations

import argparse
import json
import shutil
import time
from pathlib import Path

import pyarrow.parquet as pq

from rdwhist.store import Store

FEW = {"voertuigen": ["merk", "voertuigsoort", "datum_eerste_toelating"],
       "brandstof": ["emissiecode_omschrijving", "brandstof_volgnummer", "nettomaximumvermogen"]}


def write(st: Store, src: Path, out: Path, layout: str, rg: int) -> None:
    if layout == "A":
        st.con.sql(f"COPY (SELECT * FROM read_parquet('{src}') ORDER BY key_id, col) TO '{out}' "
                   f"(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {rg})")
    else:
        t = st.con.sql(f"SELECT * FROM read_parquet('{src}') ORDER BY col, key_id").to_arrow_table()
        pq.write_table(t, out, compression="zstd", row_group_size=rg, use_dictionary=["col", "v"],
                       column_encoding={"key_id": "DELTA_BINARY_PACKED"})


def relayout(base: Path, dst: Path, layout: str, rg: int) -> Store:
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(base, dst)
    st = Store(dst)
    for ds in ("voertuigen", "brandstof"):
        for s in st.sources(ds):
            p = st._events(ds, s["id"])
            tmp = p.with_name(p.name + ".tmp")
            write(st, p, tmp, layout, rg)
            tmp.replace(p)
    return st


def row_groups(files: list[Path], cols: list[str]) -> tuple[int, int]:
    hit = total = 0
    for f in files:
        md = pq.ParquetFile(f).metadata
        ci = md.schema.names.index("col")
        for i in range(md.num_row_groups):
            st = md.row_group(i).column(ci).statistics
            total += 1
            if st is None or not st.has_min_max or any(st.min <= c <= st.max for c in cols):
                hit += 1
    return hit, total


def timed(fn, repeat: int) -> float:
    best = float("inf")
    for _ in range(repeat):
        t0 = time.perf_counter()
        fn()
        best = min(best, time.perf_counter() - t0)
    return round(best, 3)


def measure(st: Store, repeat: int) -> dict:
    out = {}
    for ds in ("voertuigen", "brandstof"):
        srcs = st.sources(ds)
        files = [st._events(ds, s["id"]) for s in srcs]
        few = FEW[ds]
        hit, total = row_groups(files, few)
        widest = max(srcs, key=lambda s: len(s["columns"]))
        states = [st._col_state(ds, c, len(srcs) - 1, strict=False) for c in few]
        state_q = " UNION ALL ".join(f"SELECT count(*) FROM {x}" for x in states if x)
        out[ds] = {
            "event_bytes": sum(f.stat().st_size for f in files),
            "row_groups_read_3_cols": f"{hit}/{total}",
            "t_state_3_cols_s": timed(lambda: st.con.sql(state_q).fetchall(), repeat),
            "t_decode_widest_s": timed(lambda: st.content_sha256(widest["id"]), repeat),
            "widest": widest["id"],
        }
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("store", type=Path)
    ap.add_argument("--rg", type=int, default=10_000)
    ap.add_argument("--repeat", type=int, default=3)
    args = ap.parse_args()
    res = {}
    for layout in ("A", "B"):
        big = relayout(args.store, args.store.with_name(f"{args.store.name}_layout{layout}_1M"), layout, 1_000_000)
        size = {ds: sum(big._events(ds, s["id"]).stat().st_size for s in big.sources(ds))
                for ds in ("voertuigen", "brandstof")}
        small = relayout(args.store, args.store.with_name(f"{args.store.name}_layout{layout}_rg"), layout, args.rg)
        res[layout] = {"event_bytes_rg1M": size, "timing_rg": args.rg, **measure(small, args.repeat)}
        print(layout, json.dumps(res[layout]), flush=True)
    print(json.dumps(res, indent=1))


if __name__ == "__main__":
    main()
