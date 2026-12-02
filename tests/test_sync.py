"""rdwhist sync: download only what differs from a release, check it, remove what the release dropped."""

from __future__ import annotations

import json
import shutil

import pytest

from rdwhist.sync import SyncError, sync
from test_queries import RDW_SQL
from test_store import build, make_sources


def release(tmp_path, n):
    """A store of n sources as a release: its files, rdw.sql and manifest.json, as file:// assets."""
    rel = tmp_path / f"rel{n}"
    sources = make_sources(tmp_path, "voertuigen", 3, 21)
    st = build(rel, sources, list(range(n)))
    shutil.copy(RDW_SQL, rel / "rdw.sql")
    st.write_manifest()
    return rel, {p.name: p.as_uri() for p in rel.iterdir() if p.is_file()}


def files(folder):
    return {p.name: p.read_bytes() for p in folder.iterdir() if p.is_file()}


def test_sync(tmp_path):
    rel2, assets2 = release(tmp_path, 2)
    rel3, assets3 = release(tmp_path, 3)
    local = tmp_path / "local"
    r = sync(local, assets2, log=lambda *a: None)
    assert files(local) == files(rel2) and r["kept"] == 0 and not r["removed"]

    # to the next release: only changed files come down; a file it dropped goes, a user's file stays
    (local / "voertuigen__events__gone.parquet").write_bytes(b"x")
    (local / "notes.txt").write_text("mine")
    r = sync(local, assets3, log=lambda *a: None)
    names = json.loads((rel3 / "manifest.json").read_text("utf-8"))["files"]
    assert files(local) == files(rel3) | {"notes.txt": b"mine"}
    assert 0 < len(r["downloaded"]) < len(names) and r["removed"] == ["voertuigen__events__gone.parquet"]
    assert sync(local, assets3, log=lambda *a: None)["downloaded"] == []

    # a download that doesn't match the manifest changes nothing
    (local / "sources.jsonl").write_text("changed locally")
    before = files(local)
    bad = tmp_path / "bad.jsonl"
    bad.write_text("not the release")
    with pytest.raises(SyncError, match="doesn't match"):
        sync(local, assets3 | {"sources.jsonl": bad.as_uri()}, log=lambda *a: None)
    assert files(local) == before
