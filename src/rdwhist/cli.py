"""Command line interface: rdwhist add | rebuild | verify | sources | manifest | sync."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .store import Store
from .sync import REPO, release_assets, sync


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="rdwhist", description=__doc__)
    ap.add_argument("--store", type=Path, default=Path("store"), help="store folder (default: store)")
    ap.add_argument("--memory-limit", help="DuckDB memory limit for reading files, e.g. 8GB")
    ap.add_argument("--threads", type=int, help="columns processed at once (default: up to 8)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    a = sub.add_parser("add", help="add a source file")
    a.add_argument("file", type=Path)
    a.add_argument("--dataset", required=True, choices=["voertuigen", "brandstof"])
    a.add_argument("--tag")
    a.add_argument("--scope", default="full", help="full, 'subset: ...' or 'truncated: ...'")
    a.add_argument("--download-date")
    a.add_argument("--snapshot-date")
    a.add_argument("--api-rows", type=int, help="row count reported by the API at download time")
    a.add_argument("--sample", type=int, help="create the store with a 1/N kenteken sample")
    a.add_argument("--note", action="append", default=[])

    r = sub.add_parser("rebuild", help="write a source file back out")
    r.add_argument("source")
    r.add_argument("--out", type=Path)

    v = sub.add_parser("verify", help="rebuild sources and check their content hash")
    v.add_argument("source", nargs="*", help="default: all sources")

    sub.add_parser("sources", help="print the source log")
    sub.add_parser("manifest", help="write manifest.json: every store file's size and SHA-256")

    y = sub.add_parser("sync", help="download the files of a release that differ from the --store folder")
    y.add_argument("--release", help="release tag (default: the latest)")
    y.add_argument("--repo", default=REPO)

    args = ap.parse_args(argv)
    if args.cmd == "sync":  # needs no Store: the folder may be empty
        tag, assets = release_assets(args.repo, args.release)
        r = sync(args.store, assets)
        print(f"{args.store} is at {tag}: {len(r['downloaded'])} files downloaded ({r['bytes'] / 1e6:,.0f} MB), "
              f"{r['kept']} kept, {len(r['removed'])} removed")
        return
    st = Store(args.store, sample=getattr(args, "sample", None), memory_limit=args.memory_limit,
               threads=args.threads)
    if args.cmd == "add":
        line = st.add(args.file, args.dataset, tag=args.tag, scope=args.scope, download_date=args.download_date,
                      snapshot_date=args.snapshot_date, api_rows=args.api_rows, notes=args.note)
        print(f"added {line['id']}: {line['rows']:,} rows, {line['events']:,} events, "
              f"{line['exceptions']:,} exceptions")
    elif args.cmd == "rebuild":
        s = st.source(args.source)
        out = args.out or Path(args.source + (".csv" if s["format"] == "csv" else ".parquet"))
        st.rebuild(args.source, out)
        print(out)
    elif args.cmd == "verify":
        ids = args.source or [s["id"] for s in st.log()]
        bad = 0
        for sid in ids:
            res = st.verify(sid)
            bad += not res["content_ok"]
            print(json.dumps(res))
        raise SystemExit(1 if bad else 0)
    elif args.cmd == "manifest":
        print(st.write_manifest())
    elif args.cmd == "sources":
        for s in st.log():
            print(f"{s['id']:45} {s['scope'][:40]:40} {s['rows']:>12,} rows {s['events']:>12,} events")
