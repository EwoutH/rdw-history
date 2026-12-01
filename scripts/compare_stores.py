"""Check that two stores hold the same content, independent of key ids and insertion order.

Compares, per dataset: the source log (minus nothing: ids, hashes, event and exception counts must be
equal), every event and exception as (key, source, col, v), membership as (key, sources), and the
latest table by key.

Usage: python scripts/compare_stores.py <store A> <store B>
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import duckdb

from rdwhist.columns import DATASETS, STORE_KEYS
from rdwhist.store import Store


def lit(p) -> str:
    return "'" + str(p).replace("'", "''") + "'"


def tall(st: Store, ds: str, kind: str) -> str:
    """Events or exceptions of all sources as (key columns, sid, col, v)."""
    kc = ", ".join(f"k.{k}" for k in STORE_KEYS[ds])
    parts = []
    for s in st.sources(ds):
        p = st._events(ds, s["id"]) if kind == "events" else st._exceptions(ds, s["id"])
        if p.exists():
            parts.append(f"SELECT {kc}, {lit(s['id'])} AS sid, e.col, e.v FROM read_parquet({lit(p)}) e "
                         f"JOIN read_parquet({lit(st._keys(ds))}) k USING (key_id)")
    return " UNION ALL ".join(parts) if parts else None


def membership(st: Store, ds: str) -> str:
    ids = [s["id"] for s in st.sources(ds)]
    kc = ", ".join(f"k.{k}" for k in STORE_KEYS[ds])
    ids_sql = "[" + ", ".join(lit(i) for i in ids) + "]"
    return (f"SELECT {kc}, list_filter({ids_sql}::VARCHAR[], lambda x, i: substr(m.bits, i, 1) = '1') AS srcs "
            f"FROM read_parquet({lit(st._membership(ds))}) m JOIN read_parquet({lit(st._keys(ds))}) k USING (key_id)")


def diff(con, a: str, b: str) -> tuple[int, int]:
    n1 = con.sql(f"SELECT count(*) FROM (({a}) EXCEPT ALL ({b}))").fetchall()[0][0]
    n2 = con.sql(f"SELECT count(*) FROM (({b}) EXCEPT ALL ({a}))").fetchall()[0][0]
    return n1, n2


def main() -> None:
    a, b = Store(Path(sys.argv[1])), Store(Path(sys.argv[2]))
    con = duckdb.connect()
    ok = True
    la = sorted(json.dumps(s, sort_keys=True) for s in a.log())
    lb = sorted(json.dumps(s, sort_keys=True) for s in b.log())
    print("source log equal:", la == lb)
    ok &= la == lb
    for ds in DATASETS:
        if not a._keys(ds).exists():
            continue
        for kind in ("events", "exceptions"):
            ta, tb = tall(a, ds, kind), tall(b, ds, kind)
            d = diff(con, ta, tb) if ta and tb else (0, 0) if ta == tb else (-1, -1)
            n = con.sql(f"SELECT count(*) FROM ({ta})").fetchall()[0][0] if ta else 0
            print(f"{ds} {kind}: {n:,} rows, only in A / only in B: {d}")
            ok &= d == (0, 0)
        d = diff(con, membership(a, ds), membership(b, ds))
        print(f"{ds} membership only in A / only in B: {d}")
        ok &= d == (0, 0)
        la_ = f"SELECT * EXCLUDE (key_id) FROM read_parquet({lit(a._latest(ds))})"
        lb_ = f"SELECT * EXCLUDE (key_id) FROM read_parquet({lit(b._latest(ds))})"
        d = diff(con, la_, lb_)
        print(f"{ds} latest only in A / only in B: {d}")
        ok &= d == (0, 0)
    print("SAME" if ok else "DIFFERENT")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
