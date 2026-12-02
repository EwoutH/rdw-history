"""Build a store from the historical sources in historical.toml, then rebuild and verify every source.

Usage:
    python scripts/build_historical.py --raw-dir <RDW folder> --store build/sample100 --sample 100
        [--order date|registry|reverse|shuffle:<seed>] [--report report.json] [--memory-limit 8GB]
        [--threads 8] [--resume] [--verify all|none|<n>]
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
import tomllib
from pathlib import Path

from rdwhist.store import Store, file_snapshot_date

ROOT = Path(__file__).resolve().parent.parent


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", type=Path, required=True)
    ap.add_argument("--store", type=Path, required=True)
    ap.add_argument("--sample", type=int)
    ap.add_argument("--order", default="date",
                    help="date: by download date, so every source is the newest when added (the fast path)")
    ap.add_argument("--report", type=Path)
    ap.add_argument("--memory-limit", help="DuckDB memory limit (reading and checking files)")
    ap.add_argument("--threads", type=int, help="columns processed at once (default: up to 8)")
    ap.add_argument("--staging", type=Path, default=ROOT / "build" / "staging",
                    help="cache of staged source files, shared between builds")
    ap.add_argument("--registry", type=Path, default=ROOT / "historical.toml")
    ap.add_argument("--verify", default="all",
                    help="rebuild and re-read: all sources, none, or <n> sources spread over the datasets")
    ap.add_argument("--resume", action="store_true", help="skip sources whose file is already in the store")
    args = ap.parse_args()

    reg = tomllib.loads(args.registry.read_text("utf-8"))["source"]
    st = Store(args.store, sample=args.sample, memory_limit=args.memory_limit, staging=args.staging,
               threads=args.threads)
    report = {"store": str(args.store), "sample": args.sample, "order": args.order, "sources": [], "verify": []}

    # snapshot dates of the voertuigen files that brandstof sources are paired with
    pairs = {}
    for r in reg:
        if "pair" in r and r["pair"] not in pairs:
            pv = next(x for x in reg if x["file"] == r["pair"])
            pairs[r["pair"]] = file_snapshot_date(args.raw_dir / pv["file"], "voertuigen", pv.get("download_date"),
                                                  args.staging, args.memory_limit)
    order = list(range(len(reg)))
    if args.order == "date":
        order.sort(key=lambda i: (reg[i].get("download_date") or "", i))
    elif args.order == "reverse":
        order.reverse()
    elif args.order.startswith("shuffle:"):
        random.Random(int(args.order.split(":")[1])).shuffle(order)

    done = {(s["dataset"], s["file"]) for s in st.log()} if args.resume else set()
    t_all = time.time()
    for i in order:
        r = reg[i]
        if (r["dataset"], Path(r["file"]).name) in done:
            print(f"   skip  {Path(r['file']).name} (already in the store)", flush=True)
            continue
        t0 = time.time()
        line = st.add(args.raw_dir / r["file"], r["dataset"], tag=r.get("tag"), scope=r["scope"],
                      download_date=r.get("download_date"), snapshot_date=pairs.get(r.get("pair")),
                      notes=r.get("notes"), key_map=r.get("key_map"), drop=r.get("drop"))
        dt_s = round(time.time() - t0, 1)
        report["sources"].append({"id": line["id"], "add_s": dt_s, "rows": line["rows"],
                                  "sample_rows": line.get("sample", {}).get("rows"),
                                  "events": line["events"], "exceptions": line["exceptions"],
                                  "derived": sorted(line["derived"])})
        print(f"{dt_s:7.1f}s  {line['id']:42} {line['rows']:>11,} rows  {line['events']:>10,} events  "
              f"{line['exceptions']:>6,} exc", flush=True)
    report["add_total_s"] = round(time.time() - t_all, 1)

    log = st.log()
    if args.verify == "all":
        check = log
    elif args.verify == "none":
        check = []
    else:  # n sources spread evenly over the log
        n = min(int(args.verify), len(log))
        check = [log[round(i * (len(log) - 1) / max(n - 1, 1))] for i in range(n)] if n else []
    for s in check:
        t0 = time.time()
        res = st.verify(s["id"])
        res["verify_s"] = round(time.time() - t0, 1)
        report["verify"].append(res)
        print(f"{res['verify_s']:7.1f}s  verify {s['id']:42} content_ok={res['content_ok']} "
              f"file_identical={res['file_identical']}", flush=True)

    files = {str(p.relative_to(st.root)).replace("\\", "/"): p.stat().st_size for p in st.files()}
    report["files"] = files
    report["log"] = st.log()
    if args.report:
        args.report.write_text(json.dumps(report, indent=1, ensure_ascii=False), "utf-8")
    bad = [v["id"] for v in report["verify"] if not v["content_ok"]]
    if bad:
        print("FAILED:", bad)
        sys.exit(1)


if __name__ == "__main__":
    main()
