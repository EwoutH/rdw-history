"""Keep a local copy of the store in step with a release: download only the files that changed.

The release's manifest.json lists every file with its size and SHA-256. A local file that matches is
kept; the others are downloaded into a temporary folder and checked first, then moved into place
together. Store files that the release no longer has are removed; other files in the folder are left
alone.
"""

from __future__ import annotations

import json
import shutil
import urllib.error
import urllib.request
from pathlib import Path

from .store import file_sha256

REPO = "EwoutH/rdw-history"
OWN = ("store.json", "sources.jsonl", "manifest.json", "rdw.sql")  # besides *.parquet


class SyncError(Exception):
    pass


def release_assets(repo: str = REPO, tag: str | None = None) -> tuple[str, dict[str, str]]:
    """The tag of a release (default: the latest) and its assets, name -> download URL."""
    url = f"https://api.github.com/repos/{repo}/releases/" + (f"tags/{tag}" if tag else "latest")
    req = urllib.request.Request(url, headers={"Accept": "application/vnd.github+json", "User-Agent": "rdwhist"})
    try:
        with urllib.request.urlopen(req) as r:
            rel = json.load(r)
    except urllib.error.HTTPError as e:
        raise SyncError(f"no release {tag or 'marked latest'} in {repo} ({e.code})") from None
    return rel["tag_name"], {a["name"]: a["browser_download_url"] for a in rel["assets"]}


def _download(url: str, out: Path) -> None:
    req = urllib.request.Request(url, headers={"User-Agent": "rdwhist"})
    with urllib.request.urlopen(req) as r, open(out, "wb") as f:
        shutil.copyfileobj(r, f, 1 << 24)


def _owned(p: Path) -> bool:
    return p.is_file() and (p.suffix == ".parquet" or p.name in OWN)


def sync(folder: Path, assets: dict[str, str], log=print) -> dict:
    """Make folder hold exactly the files of the release with these assets (name -> URL)."""
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    tmp = folder / ".sync"
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir()
    try:
        if "manifest.json" not in assets:
            raise SyncError("the release has no manifest.json")
        _download(assets["manifest.json"], tmp / "manifest.json")
        files = json.loads((tmp / "manifest.json").read_text("utf-8"))["files"]
        absent = [f["name"] for f in files if f["name"] not in assets]
        if absent:
            raise SyncError(f"the release lacks files its manifest lists: {absent}")

        def current(f: dict) -> bool:
            p = folder / f["name"]
            return p.is_file() and p.stat().st_size == f["bytes"] and file_sha256(p) == f["sha256"]

        todo = [f for f in files if not current(f)]
        for i, f in enumerate(todo, 1):
            log(f"downloading {i}/{len(todo)}: {f['name']} ({f['bytes'] / 1e6:,.0f} MB)")
            p = tmp / f["name"]
            _download(assets[f["name"]], p)
            if p.stat().st_size != f["bytes"] or file_sha256(p) != f["sha256"]:
                raise SyncError(f"{f['name']}: the download doesn't match the manifest")
        # every download checks out: move them into place, then drop what the release no longer has
        for f in todo + [{"name": "manifest.json"}]:
            (tmp / f["name"]).replace(folder / f["name"])
        keep = {f["name"] for f in files} | {"manifest.json"}
        removed = sorted(p.name for p in folder.iterdir() if _owned(p) and p.name not in keep)
        for name in removed:
            (folder / name).unlink()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return {"downloaded": [f["name"] for f in todo], "bytes": sum(f["bytes"] for f in todo),
            "kept": len(files) - len(todo), "removed": removed}
