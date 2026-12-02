"""The history store (format 2): sources encoded as cell-change events, decoded back.

Files in the store folder, which is flat so that a release is a store as is; per dataset
(voertuigen, brandstof):

    <dataset>__events__<source>.parquet      col, key, v, sorted by (col, key): where the source's
                                             value differs from the state just before it in order o.
                                             The pseudo-column @in holds membership changes ('1': the
                                             key is in this source and wasn't in the one before;
                                             null: the reverse).
    <dataset>__exceptions__<source>.parquet  col, key, v: derived-column cells where the rule fails
    <dataset>__latest.parquet                key, key columns, latest value per column, last_seen, alive
    brandstof__fuels.parquet                 code, brandstof_omschrijving: codes used in brandstof keys
    sources.jsonl                            one line per source
    store.json                               format version and sample modulus

`key` is a uint64 that sorts like the key itself (see `kenteken_codes`), and every file is sorted by it,
so adding, decoding and hashing walk sorted columns side by side, one column at a time.

A source observes column c of key k if k is in the file and c is in its header (and c is not derived
by a rule). The value of (k, c) in source S is the value of the latest event with order <= o(S), or
null if there is none. So the first observation of a key/column is an event unless it is null.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import shutil
import tempfile
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .checks import CheckError, check
from .columns import DATASETS, OCCURRENCE_ORDER, STORE_KEYS, canonical, column_order
from .columns import key_map as columns_key_map
from .content import BATCH, column_hash, content_hash, write_csv, write_parquet
from .derived import detect, lit
from .prof import phase
from .readers import Staged, serialize_fields, stage, staged_rel

FORMAT = 2
IN = "@in"  # the membership pseudo-column
EVENT_ROW_GROUP = 1_000_000
LATEST_BATCH = 500_000  # rows per row group of latest
EVENT_SCHEMA = pa.schema([("col", pa.string()), ("key", pa.uint64()), ("v", pa.string())])
S = pa.large_string()


class StoreError(Exception):
    pass


# --- keys ----------------------------------------------------------------------------------------

ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
_DIGIT = np.zeros(256, np.uint8)
for _i, _ch in enumerate(ALPHABET):
    _DIGIT[ord(_ch)] = _i + 1
_CHAR = np.frombuffer(b"\0" + ALPHABET.encode(), np.uint8)
KENTEKEN_SHIFT, FUEL_SHIFT, FUEL_MASK = 32, 8, 0xFFFFFF


def fuel_code(omschrijving: str | None) -> int:
    """A brandstof omschrijving as 24 bits of its SHA-256 (0 for null): the same in every store."""
    if omschrijving is None:
        return 0
    return int.from_bytes(hashlib.sha256(omschrijving.encode("utf-8")).digest()[:3], "big") or 1


def _fuel_part(keys: np.ndarray) -> np.ndarray:
    return (keys >> np.uint64(FUEL_SHIFT)) & np.uint64(FUEL_MASK)


def _omschrijving(keys: np.ndarray, fuels: dict[str | None, int]) -> pa.Array:
    """brandstof_omschrijving of brandstof keys."""
    items = sorted((c, v) for v, c in fuels.items())
    codes = np.array([c for c, _ in items], np.uint64)
    return pa.array([v for _, v in items], S).take(pa.array(np.searchsorted(codes, _fuel_part(keys))))


def _strings(arr) -> pa.Array:
    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks() if arr.num_chunks != 1 else arr.chunk(0)
    return arr if arr.type == S else arr.cast(S)


def kenteken_codes(arr) -> np.ndarray:
    """A kenteken of 1-6 characters [0-9A-Z] as a base-37 number with digits 1-36 and 0 as padding
    at the end: it sorts exactly like the string. Raises ValueError for any other kenteken."""
    arr = _strings(arr)
    n = len(arr)
    if arr.null_count:
        raise ValueError(f"{arr.null_count:,} empty kentekens")
    off = np.frombuffer(arr.buffers()[1], np.int64)[arr.offset:arr.offset + n + 1]
    data = np.frombuffer(arr.buffers()[2], np.uint8) if arr.buffers()[2] else np.zeros(0, np.uint8)
    length = np.diff(off)
    pos = off[:-1, None] + np.arange(6)
    inside = np.arange(6) < length[:, None]
    d = np.where(inside, _DIGIT[data[np.minimum(pos, len(data) - 1)]], 0) if len(data) else np.zeros((n, 6), np.uint8)
    bad = (length < 1) | (length > 6) | ((d == 0) & inside).any(axis=1)
    if bad.any():
        ex = arr.filter(pa.array(bad)).slice(0, 5).to_pylist()
        raise ValueError(f"{int(bad.sum()):,} kentekens are not 1-6 characters [0-9A-Z], e.g. {ex}")
    code = np.zeros(n, np.uint64)
    for i in range(6):
        code = code * np.uint64(37) + d[:, i].astype(np.uint64)
    return code


def kentekens(codes: np.ndarray) -> pa.Array:
    """The kenteken strings of codes (inverse of kenteken_codes)."""
    codes = np.asarray(codes, np.uint64)
    d = np.empty((len(codes), 6), np.uint8)
    c = codes.copy()
    for i in range(5, -1, -1):
        d[:, i] = (c % np.uint64(37)).astype(np.uint8)
        c //= np.uint64(37)
    keep = d != 0
    off = np.zeros(len(codes) + 1, np.int64)
    np.cumsum(keep.sum(axis=1), out=off[1:])
    data = _CHAR[d[keep]]
    return pa.Array.from_buffers(S, len(codes), [None, pa.py_buffer(off), pa.py_buffer(data.tobytes())])


def _isin(a: np.ndarray, b: np.ndarray) -> np.ndarray:
    """For sorted unique b: which elements of a are in b."""
    if not len(b):
        return np.zeros(len(a), bool)
    i = np.minimum(np.searchsorted(b, a), len(b) - 1)
    return b[i] == a


def _align(keys: np.ndarray, vals: pa.Array | None, target: np.ndarray) -> pa.Array:
    """Values of `keys` (sorted unique) at `target`; null where a target key has none."""
    if vals is None or not len(keys):
        return pa.nulls(len(target), S if vals is None else vals.type)
    i = np.minimum(np.searchsorted(keys, target), len(keys) - 1)
    return vals.take(pa.array(i, mask=keys[i] != target))


def _repeat(value: str | None, n: int) -> pa.Array:
    return pa.array([value], S).take(pa.array(np.zeros(n, np.int64)))


def _membership_events(before: np.ndarray, after: np.ndarray) -> tuple[np.ndarray, pa.Array]:
    """@in events between two sorted key sets: '1' for keys that came, null for keys that went."""
    came = np.setdiff1d(after, before, assume_unique=True)
    gone = np.setdiff1d(before, after, assume_unique=True)
    k = np.concatenate([came, gone])
    o = np.argsort(k, kind="stable")
    return k[o], pa.concat_arrays([_repeat("1", len(came)), pa.nulls(len(gone), S)]).take(pa.array(o))


def _distinct(a: pa.Array, b: pa.Array) -> np.ndarray:
    """a IS DISTINCT FROM b, as a numpy bool array."""
    ne = pc.fill_null(pc.not_equal(a, b), False)
    return np.asarray(pc.or_(ne, pc.not_equal(a.is_null(), b.is_null())))


# --- snapshot dates ------------------------------------------------------------------------------

def snapshot_date(con: duckdb.DuckDBPyConnection, ds: str, rel: str, cmap: dict, download_date: str | None) -> str:
    """The date a source describes: for voertuigen the latest datum_tenaamstelling up to the download
    date, otherwise the download date - 1."""
    if ds == "voertuigen" and "datum_tenaamstelling" in cmap:
        c = cmap["datum_tenaamstelling"]
        d = f"coalesce(try_strptime({c}, '%Y%m%d'), try_strptime({c}, '%d/%m/%Y'))::DATE"
        cond = f" WHERE {d} <= {lit(download_date)}::DATE" if download_date else ""
        r = con.sql(f"SELECT max({d}) FROM {rel}{cond}").fetchall()[0][0]
        if r:
            return r.isoformat()
    if download_date:
        return (dt.date.fromisoformat(download_date) - dt.timedelta(days=1)).isoformat()
    raise StoreError("cannot tell the snapshot date: give snapshot_date or download_date")


def file_snapshot_date(path: Path, ds: str, download_date: str | None, work: Path,
                       memory_limit: str | None = None) -> str:
    """Snapshot date of a source file (stages it)."""
    con = duckdb.connect()
    if memory_limit:
        con.sql(f"SET memory_limit = '{memory_limit}'")
    s = stage(Path(path), work, con)
    cmap = {canonical(ds, h): f"c{i}" for i, h in enumerate(s.header)}
    return snapshot_date(con, ds, staged_rel(con, s), cmap, download_date)


# --- a source in key order ---------------------------------------------------------------------

class _Sorted:
    """A staged source in key order: `keys` (sorted uint64), `rows` (the staged row of each), and its
    columns read one at a time. `content` is the permutation to content order (brandstof only)."""

    def __init__(self, con: duckdb.DuckDBPyConnection, s: Staged, ds: str, cmap: dict[str, str],
                 fuels: dict[str | None, int], sample: int | None):
        self.path, self.cmap, self.ds = s.path, cmap, ds
        rel = staged_rel(con, s)
        kt = pq.read_table(s.path, columns=[cmap["kenteken"]]).column(0)
        rows = np.arange(len(kt), dtype=np.int64)
        if sample:
            keep = con.sql(f"SELECT md5_number({cmap['kenteken']}) % {sample} = 0 FROM {rel}").arrow().read_all().column(0)
            rows = rows[np.asarray(pc.fill_null(keep, False))]
            kt = kt.take(pa.array(rows))
        try:
            code = kenteken_codes(kt)
        except ValueError as e:
            raise CheckError(s.file, [str(e)]) from None
        if ds == "brandstof":
            om = _strings(pq.read_table(s.path, columns=[cmap["brandstof_omschrijving"]]).column(0).take(pa.array(rows)))
            for v in pc.unique(om).to_pylist():
                if v not in fuels:
                    c = fuel_code(v)
                    if c in fuels.values():
                        raise StoreError(f"fuel code {c} of {v!r} is already taken")
                    fuels[v] = c
            names = [v for v in fuels if v is not None]
            codes = np.array([0] + [fuels[v] for v in names], np.uint64)
            fcode = codes[np.asarray(pc.fill_null(pc.index_in(om, pa.array(names, S)), -1)).astype(np.int64) + 1]
            occ = self._occurrence(con, rel, code, fcode, rows)
            key = (code << np.uint64(KENTEKEN_SHIFT)) | (fcode << np.uint64(FUEL_SHIFT)) | occ
        else:
            key = code
        order = np.argsort(key, kind="stable")
        self.keys = key[order]
        if len(self.keys) > 1 and (self.keys[1:] == self.keys[:-1]).any():
            raise StoreError("duplicate keys")  # the checks reject these first
        self.rows = pa.array(rows[order])
        self.content = content_order(ds, self.keys, fuels) if ds == "brandstof" else None

    def _occurrence(self, con, rel, code, fcode, rows) -> np.ndarray:
        """1 for the first row of a (kenteken, omschrijving) in volgnummer order, 2 for the second, ..."""
        occ = np.ones(len(code), np.uint64)
        pair = (code << np.uint64(24)) | fcode  # fuel codes are 24 bits
        o = np.argsort(pair, kind="stable")
        sp = pair[o]
        dup = np.zeros(len(sp), bool)
        if len(sp) > 1:
            same = sp[1:] == sp[:-1]
            dup[1:] |= same
            dup[:-1] |= same
        if not dup.any():
            return occ
        idx = o[dup]
        cols = list(self.cmap.values())
        got = con.sql(f"SELECT file_row_number, {', '.join(cols)} FROM read_parquet({lit(str(self.path))}, "
                      f"file_row_number = true) WHERE file_row_number IN ({', '.join(str(int(r)) for r in rows[idx])})"
                      ).fetchall()
        by_row = {r[0]: r[1:] for r in got}
        vn = cols.index(self.cmap[OCCURRENCE_ORDER]) if OCCURRENCE_ORDER in self.cmap else None

        def sort_key(i):
            r = by_row[int(rows[i])]
            num = None
            if vn is not None and r[vn] is not None:
                try:
                    num = int(r[vn].strip())
                except ValueError:
                    num = None
            return ((num is None, num or 0),) + tuple((v is None, v or "") for v in r)
        groups: dict[int, list[int]] = {}
        for i in idx:
            groups.setdefault(int(pair[i]), []).append(int(i))
        for members in groups.values():
            for n, i in enumerate(sorted(members, key=sort_key), 1):
                occ[i] = n
        return occ

    def column(self, c: str) -> pa.Array:
        """Canonical column c, in key order."""
        return _strings(pq.read_table(self.path, columns=[self.cmap[c]]).column(0)).take(self.rows)

    def in_content_order(self, v: pa.Array) -> pa.Array:
        """A column in key order, put in content order."""
        return v if self.content is None else v.take(pa.array(self.content))


def content_order(ds: str, keys: np.ndarray, fuels: dict[str | None, int]) -> np.ndarray | None:
    """Permutation from key order to content order: (kenteken, omschrijving nulls first, occurrence).
    None if they are the same (voertuigen)."""
    if ds != "brandstof":
        return None
    items = sorted((c, v) for v, c in fuels.items())
    codes = np.array([c for c, _ in items], np.uint64)
    by_name = sorted(range(len(items)), key=lambda i: (items[i][1] is not None, (items[i][1] or "").encode("utf-8")))
    rank = np.empty(len(items), np.int64)
    rank[by_name] = np.arange(len(items))
    kc = keys >> np.uint64(KENTEKEN_SHIFT)
    fr = rank[np.searchsorted(codes, _fuel_part(keys))]
    occ = keys & np.uint64(0xFF)
    return np.lexsort((occ, fr, kc))


# --- writing -----------------------------------------------------------------------------------

class _EventWriter:
    """Writes (col, key, v) blocks to parquet in row groups of EVENT_ROW_GROUP rows."""

    def __init__(self, path: Path):
        self.w = pq.ParquetWriter(path, EVENT_SCHEMA, compression="zstd", use_dictionary=["col", "v"],
                                  column_encoding={"key": "DELTA_BINARY_PACKED"})
        self.buf: list[pa.Table] = []
        self.n = 0
        self.total = 0

    def write(self, col: str, keys: np.ndarray, vals: pa.Array) -> None:
        if not len(keys):
            return
        t = pa.table([_repeat(col, len(keys)).cast(pa.string()), pa.array(keys, pa.uint64()),
                      vals.cast(pa.string())], schema=EVENT_SCHEMA)
        self.buf.append(t)
        self.n += len(keys)
        self.total += len(keys)
        if self.n >= EVENT_ROW_GROUP:
            self._flush()

    def _flush(self) -> None:
        if self.buf:
            self.w.write_table(pa.concat_tables(self.buf), row_group_size=EVENT_ROW_GROUP)
            self.buf, self.n = [], 0

    def close(self) -> None:
        self._flush()
        self.w.close()


class _Stream:
    """One column of a parquet file, read in exact slices; nulls after its end (or with no file)."""

    def __init__(self, path: Path | None, column: str, batch: int = BATCH):
        self.pf = pq.ParquetFile(path) if path else None
        self.it = self.pf.iter_batches(batch_size=batch, columns=[column]) if path else None
        self.type = self.pf.schema_arrow.field(column).type if path else pa.string()
        self.chunks: list[pa.Array] = []
        self.have = 0

    def take(self, n: int) -> pa.Array:
        while self.it is not None and self.have < n:
            b = next(self.it, None)
            if b is None:
                self.close()
                break
            self.chunks.append(b.column(0))
            self.have += b.num_rows
        if self.have < n:
            self.chunks.append(pa.nulls(n - self.have, self.type))
            self.have = n
        arr = self.chunks[0] if len(self.chunks) == 1 else pa.concat_arrays(self.chunks)
        out, rest = arr.slice(0, n), arr.slice(n)
        self.chunks = [rest] if len(rest) else []
        self.have = len(rest)
        return out

    def close(self) -> None:
        self.it = None
        if self.pf is not None:
            self.pf.close()
            self.pf = None


def _lockstep(streams: list[tuple[str, _Stream]], n: int, batch: int = BATCH) -> Iterator[pa.RecordBatch]:
    """Record batches of `n` rows in total, one column from each stream."""
    names = [name for name, _ in streams]
    done = 0
    try:
        while done < n:
            k = min(batch, n - done)
            yield pa.RecordBatch.from_arrays([s.take(k) for _, s in streams], names=names)
            done += k
    finally:
        for _, s in streams:
            s.close()


def _write_column(arr: pa.Array, out: Path) -> Path:
    pq.write_table(pa.table({"v": arr}), out, compression="zstd", row_group_size=BATCH)
    return out


def _rule(rule: dict, base: pa.Array | None, n: int) -> pa.Array:
    """The values a derived-column rule generates from its base column."""
    if rule["rule"] == "constant":
        return _repeat(rule["value"], n)
    if rule["rule"] == "date_dt":
        if base is None:
            return pa.nulls(n, S)
        t = pa.table({"v": base})  # noqa: F841 (read by DuckDB)
        con = duckdb.connect()
        try:
            r = con.sql(f"SELECT strftime(try_strptime(v, '%Y%m%d'), {lit(rule['format'])}) FROM t").arrow().read_all()
        finally:
            con.close()
        return _strings(r.column(0))
    raise ValueError(f"unknown rule {rule['rule']}")


def file_sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        while chunk := f.read(1 << 24):
            h.update(chunk)
    return h.hexdigest()


# --- the store ---------------------------------------------------------------------------------

class Store:
    def __init__(self, root: Path, *, sample: int | None = None, work: Path | None = None,
                 staging: Path | None = None, memory_limit: str | None = None, threads: int | None = None):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        meta = self.root / "store.json"
        if meta.exists():
            m = json.loads(meta.read_text("utf-8"))
            if m["format"] != FORMAT:
                raise StoreError(f"store format {m['format']}, this code reads {FORMAT}")
            if sample is not None and sample != m.get("sample"):
                raise StoreError(f"store has sample={m.get('sample')}, asked for {sample}")
            self.sample = m.get("sample")
        else:
            self.sample = sample
            meta.write_text(json.dumps({"format": FORMAT, "sample": sample}) + "\n", "utf-8")
        self.work = Path(work) if work else self.root.parent / (self.root.name + ".work")
        self.work.mkdir(parents=True, exist_ok=True)
        self.staging = Path(staging) if staging else self.work
        self.memory_limit = memory_limit
        self.threads = threads or min(8, os.cpu_count() or 4)
        self.con = duckdb.connect()
        tmp = self.work / "duckdb_tmp"
        tmp.mkdir(exist_ok=True)
        self.con.sql(f"SET temp_directory = {lit(str(tmp))}")
        if memory_limit:
            self.con.sql(f"SET memory_limit = '{memory_limit}'")
        self._tx = None

    # --- source log -------------------------------------------------------------------------------

    @property
    def log_file(self) -> Path:
        return self.root / "sources.jsonl"

    def log(self) -> list[dict]:
        if not self.log_file.exists():
            return []
        return [json.loads(line) for line in self.log_file.read_text("utf-8").splitlines() if line]

    def _write_log(self, log: list[dict]) -> None:
        self._backup(self.log_file)
        log = sorted(log, key=lambda s: (s["dataset"], s["snapshot_date"], s["id"]))
        text = "".join(json.dumps(s, ensure_ascii=False) + "\n" for s in log)
        self.log_file.write_text(text, "utf-8", newline="\n")

    def sources(self, dataset: str) -> list[dict]:
        """Sources of a dataset in order o = (snapshot date, id)."""
        return sorted((s for s in self.log() if s["dataset"] == dataset),
                      key=lambda s: (s["snapshot_date"], s["id"]))

    def source(self, sid: str) -> dict:
        for s in self.log():
            if s["id"] == sid:
                return s
        raise StoreError(f"no source {sid}")

    # --- paths ------------------------------------------------------------------------------------

    def _events(self, ds: str, sid: str) -> Path:
        return self.root / f"{ds}__events__{sid}.parquet"

    def _exceptions(self, ds: str, sid: str) -> Path:
        return self.root / f"{ds}__exceptions__{sid}.parquet"

    def _latest(self, ds: str) -> Path:
        return self.root / f"{ds}__latest.parquet"

    @property
    def _fuels_file(self) -> Path:
        return self.root / "brandstof__fuels.parquet"

    def files(self) -> list[Path]:
        out = [self.root / "store.json", self.log_file] + sorted(self.root.glob("*.parquet"))
        return [p for p in out if p.exists()]

    def write_manifest(self) -> Path:
        """Write manifest.json: the format version and the name, size and SHA-256 of every file of a
        release: the store files and rdw.sql, if it is in the folder."""
        paths = self.files() + [p for p in [self.root / "rdw.sql"] if p.exists()]
        files = [{"name": p.name, "bytes": p.stat().st_size, "sha256": file_sha256(p)} for p in paths]
        out = self.root / "manifest.json"
        out.write_text(json.dumps({"format": FORMAT, "files": files}, indent=1) + "\n", "utf-8", newline="\n")
        return out

    def fuels(self) -> dict[str | None, int]:
        """Brandstof omschrijving -> code (None -> 0)."""
        f = {None: 0}
        if self._fuels_file.exists():
            t = pq.read_table(self._fuels_file)
            f |= dict(zip(t.column("brandstof_omschrijving").to_pylist(), t.column("code").to_pylist()))
        return f

    # --- transactions -----------------------------------------------------------------------------

    def _backup(self, p: Path) -> None:
        """Inside a transaction, keep the old version of a file before it is overwritten."""
        tx = self._tx
        if tx is None or p in tx["seen"] or not p.is_relative_to(self.root):
            return
        tx["seen"].add(p)
        if p.exists():
            dst = tx["dir"] / p.relative_to(self.root)
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(p, dst)
            tx["saved"].append(p)
        else:
            tx["created"].append(p)

    def _replace(self, tmp: Path, out: Path) -> None:
        self._backup(out)
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp.replace(out)

    @contextmanager
    def _transaction(self):
        """Restore every store file the block overwrote or created if it fails."""
        backup = Path(tempfile.mkdtemp(dir=self.work, prefix="tx-"))
        self._tx = {"dir": backup, "seen": set(), "saved": [], "created": []}
        try:
            yield
        except BaseException:
            for p in self._tx["created"]:
                p.unlink(missing_ok=True)
            for p in self._tx["saved"]:
                shutil.copy2(backup / p.relative_to(self.root), p)
            raise
        finally:
            self._tx = None
            shutil.rmtree(backup, ignore_errors=True)

    @contextmanager
    def _scratch(self):
        d = Path(tempfile.mkdtemp(dir=self.work, prefix="scratch-"))
        try:
            yield d
        finally:
            shutil.rmtree(d, ignore_errors=True)

    def _map(self, fn, items):
        with ThreadPoolExecutor(self.threads) as ex:
            return list(ex.map(fn, items))

    # --- reading events ---------------------------------------------------------------------------

    @staticmethod
    def _observes(s: dict, c: str) -> bool:
        if c == IN:
            return True
        return (c not in s["derived"] and c not in STORE_KEYS[s["dataset"]]
                and any(x["col"] == c for x in s["columns"]))

    def _col_events(self, ds: str, sid: str, c: str) -> tuple[np.ndarray, pa.Array]:
        p = self._events(ds, sid)
        if not p.exists():
            return np.zeros(0, np.uint64), pa.array([], S)
        t = pq.read_table(p, columns=["key", "v"], filters=[("col", "=", c)])
        return t.column("key").to_numpy(), _strings(t.column("v"))

    def _state(self, ds: str, c: str, srcs: list[dict]) -> tuple[np.ndarray, pa.Array | None]:
        """(keys, values): the value of column c after the sources `srcs` (in order), for every key with
        an event in c."""
        runs = [self._col_events(ds, s["id"], c) for s in srcs if self._observes(s, c)]
        runs = [r for r in runs if len(r[0])]
        if not runs:
            return np.zeros(0, np.uint64), None
        if len(runs) == 1:
            return runs[0]
        keys = np.concatenate([r[0] for r in runs])
        vals = pa.concat_arrays([r[1] for r in runs])
        order = np.argsort(keys, kind="stable")
        ks = keys[order]
        last = np.ones(len(ks), bool)
        last[:-1] = ks[1:] != ks[:-1]
        return ks[last], vals.take(pa.array(order[last]))

    def _members(self, ds: str, srcs: list[dict]) -> np.ndarray:
        """Sorted keys in the last of `srcs` (in order)."""
        k, v = self._state(ds, IN, srcs)
        return k if v is None else k[np.asarray(v.is_valid())]

    # --- add --------------------------------------------------------------------------------------

    def add(self, path: Path, dataset: str, *, tag: str | None = None, scope: str = "full",
            download_date: str | None = None, snapshot_date: str | None = None,
            api_rows: int | None = None, notes: list[str] | None = None,
            key_map: str | None = None, drop: list[str] | None = None) -> dict:
        """Read, check, encode and verify a source file. Returns its log line. `key_map` names a map
        from the file's column names to API field names (for sources with renamed columns). `drop`
        lists headers that are not stored: the source then rebuilds without them, by design."""
        if dataset not in DATASETS:
            raise StoreError(f"unknown dataset {dataset}")
        with phase("stage"):
            s = stage(Path(path), self.staging, self.con)
        kmap = columns_key_map(key_map) if key_map else {}
        dropped = list(drop or [])
        if missing := [h for h in dropped if h not in s.header]:
            raise StoreError(f"columns to drop not in the header: {missing}")
        with phase("check"):
            notes = list(notes or []) + check(self.con, s, dataset, scope, api_rows, kmap, dropped)
        keep = [i for i, h in enumerate(s.header) if h not in dropped]
        header = [s.header[i] for i in keep]
        canon = [canonical(dataset, kmap.get(h, h)) for h in header]
        cmap = {c: f"c{i}" for i, c in zip(keep, canon)}
        rel = staged_rel(self.con, s)
        if snapshot_date is None:
            snapshot_date = self._snapshot_date(dataset, rel, cmap, download_date)
        sid = f"{dataset}-{snapshot_date}" + (f"-{tag}" if tag else "")
        if any(x["id"] == sid for x in self.log()):
            raise StoreError(f"source {sid} is already in the store")
        if any(x["sha256"] == s.sha256 for x in self.log()):
            raise StoreError(f"{s.file} is already in the store")

        fuels = self.fuels()
        n_fuels = len(fuels)
        with phase("sort"):
            src = _Sorted(self.con, s, dataset, cmap, fuels, self.sample)
        with phase("detect"):
            rules = detect(self.con, rel, cmap, s.rows)
        line = {
            "id": sid, "dataset": dataset, "file": s.file, "bytes": s.bytes, "sha256": s.sha256,
            "format": s.format, "reader": s.reader, "profile": s.profile,
            "columns": [{"header": h, "col": c} for h, c in zip(header, canon)],
            "derived": rules, "rows": s.rows, "snapshot_date": snapshot_date, "download_date": download_date,
            "scope": scope, "content_hash": None, "events": None, "exceptions": None, "notes": notes,
        }
        if key_map:
            line["key_map"] = key_map
        if dropped:
            line["dropped_columns"] = dropped
        if self.sample:
            line["sample"] = {"modulus": self.sample, "rows": len(src.keys)}
        with self._transaction():
            if len(fuels) != n_fuels:
                self._write_fuels(fuels)
            with phase("encode"):
                touched, checked = self._encode(line, src)
            if not checked:  # a middle insert: decode it and every source it changed from all events
                with phase("decode_check"):
                    for t in [sid] + touched:
                        got = self.content_hash(t)
                        want = self.source(t)["content_hash"]
                        if got != want:
                            raise StoreError(f"{t}: decoded content {got[:12]} != source content {want[:12]}")
        return line

    def _snapshot_date(self, ds: str, rel: str, cmap: dict, download_date: str | None) -> str:
        return snapshot_date(self.con, ds, rel, cmap, download_date)

    def _write_fuels(self, fuels: dict[str | None, int]) -> None:
        items = sorted((c, v) for v, c in fuels.items() if v is not None)
        tmp = self._fuels_file.with_suffix(".tmp")
        tmp.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table({"code": pa.array([c for c, _ in items], pa.uint32()),
                                 "brandstof_omschrijving": pa.array([v for _, v in items], pa.string())}), tmp)
        self._replace(tmp, self._fuels_file)

    def _encode(self, line: dict, src: _Sorted) -> tuple[list[str], bool]:
        """Write the events, exceptions and latest for a new source; fix the events of later sources
        after a middle insert. Returns the ids of other sources whose events changed, and whether the
        source was checked to decode to its content (always for the newest source)."""
        ds, sid = line["dataset"], line["id"]
        olds = self.sources(ds)
        o = (line["snapshot_date"], sid)
        pos = sum((x["snapshot_date"], x["id"]) < o for x in olds)
        before, after = olds[:pos], olds[pos:]
        K = src.keys
        keys = set(STORE_KEYS[ds])
        cols = [x["col"] for x in line["columns"]]
        header = [x["header"] for x in line["columns"]]
        rules = line["derived"]
        observed = sorted(c for c in cols if c not in keys and c not in rules)
        lp = self._latest(ds)
        latest_keys = pq.read_table(lp, columns=["key"]).column(0).to_numpy() if lp.exists() else np.zeros(0, np.uint64)
        new_latest_keys = np.union1d(latest_keys, K)

        with self._scratch() as d:
            # members of the later sources, for the next observers of a middle insert
            members_prev = self._members(ds, before)
            later: list[Path] = []
            m = members_prev
            for j, s in enumerate(after):
                k, v = self._col_events(ds, s["id"], IN)
                gone = k[~np.asarray(v.is_valid())] if len(k) else k
                came = k[np.asarray(v.is_valid())] if len(k) else k
                m = np.union1d(np.setdiff1d(m, gone, assume_unique=True), came)
                f = d / f"members_{j}.npy"
                np.save(f, m)
                later.append(f)

            # for latest after a middle insert: which of its keys no later source has with a column.
            # Columns are grouped by the later sources that have them (nearly all share one group).
            groups: dict[tuple[int, ...], Path] = {}
            if after:
                for c in observed:
                    g = tuple(j for j, s in enumerate(after) if self._observes(s, c))
                    groups.setdefault(g, d / f"keep_{len(groups)}.npy")

                def keep_mask(g):
                    keep = np.ones(len(K), bool)
                    for j in g:
                        keep &= ~_isin(K, np.load(later[j], mmap_mode="r"))
                    np.save(groups[g], keep)
                self._map(keep_mask, list(groups))

            # events, exceptions, fix-ups and the column hash: one column at a time
            def one(c):
                fixes: list[int] = []
                h = None
                if c == IN:
                    ek, evals = _membership_events(members_prev, K)
                    pq.write_table(pa.table({"key": pa.array(ek, pa.uint64()), "v": evals}), d / f"ev_{c}.parquet")
                    if after:  # the next source's membership changes are now relative to this one
                        fk, fv = _membership_events(K, np.load(later[0]))
                        pq.write_table(pa.table({"key": pa.array(fk, pa.uint64()), "v": fv,
                                                 "op": pa.array(["set"] * len(fk), pa.string())}),
                                       d / f"fix_0_{c}.parquet")
                        fixes.append(0)
                    return c, len(ek), fixes, h
                v = src.column(c)
                h = column_hash(src.in_content_order(v))
                if c in keys:
                    return c, 0, fixes, h
                if c in rules:
                    rule = rules[c]
                    base = src.column(rule["from"]) if "from" in rule else None
                    gen = _rule(rule, base, len(K))
                    mask = _distinct(v, gen)
                    pq.write_table(pa.table({"key": pa.array(K[mask], pa.uint64()), "v": v.filter(pa.array(mask))}),
                                   d / f"exc_{c}.parquet")
                    return c, int(mask.sum()), fixes, h
                if after:  # latest: this source's value where no later source stores the key and column
                    g = tuple(j for j, s in enumerate(after) if self._observes(s, c))
                    keep = np.load(groups[g])
                    pq.write_table(pa.table({"key": pa.array(K[keep], pa.uint64()), "v": v.filter(pa.array(keep))}),
                                   d / f"upd_{c}.parquet")
                # an observed column: the state just before this source, aligned to its keys. For a
                # newest source, latest holds it
                if not after:
                    prev = (_align(latest_keys, _strings(pq.read_table(lp, columns=[c]).column(0)), K)
                            if lp.exists() and c in pq.read_schema(lp).names else pa.nulls(len(K), S))
                else:
                    sk, sv = self._state(ds, c, before)
                    prev = _align(sk, sv, K)
                mask = _distinct(v, prev)
                pk, pn = K[mask], v.filter(pa.array(mask))
                pq.write_table(pa.table({"key": pa.array(pk, pa.uint64()), "v": pn}), d / f"ev_{c}.parquet")
                n_ev = len(pk)
                if after:
                    po = prev.filter(pa.array(mask))
                    for j, s in enumerate(after):
                        if not len(pk):
                            break
                        if not self._observes(s, c):
                            continue
                        hit = _isin(pk, np.load(later[j], mmap_mode="r"))
                        if not hit.any():
                            continue
                        hm = pa.array(hit)
                        hk, hn, ho = pk[hit], pn.filter(hm), po.filter(hm)
                        ek, ev = self._col_events(ds, s["id"], c)
                        had = _isin(hk, ek)
                        vt = _align(ek, ev, hk)
                        drop_ = had & ~_distinct(vt, hn)
                        add_ = ~had & _distinct(ho, hn)
                        if drop_.any() or add_.any():
                            fk = np.concatenate([hk[drop_], hk[add_]])
                            fv = pa.concat_arrays([pa.nulls(int(drop_.sum()), S), ho.filter(pa.array(add_))])
                            op = np.array(["drop"] * int(drop_.sum()) + ["add"] * int(add_.sum()), object)
                            pq.write_table(pa.table({"key": pa.array(fk, pa.uint64()), "v": fv, "op": op}),
                                           d / f"fix_{j}_{c}.parquet")
                            fixes.append(j)
                        keep_ = pa.array(~hit)
                        pk, pn, po = pk[~hit], pn.filter(keep_), po.filter(keep_)
                return c, n_ev, fixes, h

            with phase("columns"):
                res = self._map(one, cols + [IN])
            n_events = sum(n for c, n, _, _ in res if c in observed)
            n_exc = sum(n for c, n, _, _ in res if c in rules)
            hashes = {c: h for c, _, _, h in res}
            line["content_hash"] = content_hash(header, [hashes[c] for c in cols])

            with phase("write_events"):
                tmp = d / "events.parquet"
                w = _EventWriter(tmp)
                for c in sorted(observed + [IN]):
                    t = pq.read_table(d / f"ev_{c}.parquet")
                    w.write(c, t.column("key").to_numpy(), _strings(t.column("v")))
                w.close()
                self._replace(tmp, self._events(ds, sid))
                if rules:
                    tmp = d / "exceptions.parquet"
                    w = _EventWriter(tmp)
                    for c in sorted(rules):
                        t = pq.read_table(d / f"exc_{c}.parquet")
                        w.write(c, t.column("key").to_numpy(), _strings(t.column("v")))
                    w.close()
                    self._replace(tmp, self._exceptions(ds, sid))
                line["events"], line["exceptions"] = n_events, n_exc

            touched = sorted({j for _, _, fx, _ in res for j in fx})
            log = self.log() + [line]
            with phase("fix_later"):
                for j in touched:
                    n = self._apply_fixes(ds, after[j], d, j)
                    for s in log:
                        if s["id"] == after[j]["id"]:
                            s["events"] = n
            self._write_log(log)
            if after:
                with phase("latest"):
                    self._write_latest(ds, new_latest_keys, latest_keys, set(observed), d)
            else:
                with phase("latest_and_check"):
                    self._latest_and_check(line, src, hashes, members_prev, latest_keys, new_latest_keys, d)
        return [after[j]["id"] for j in touched], not after

    def _apply_fixes(self, ds: str, s: dict, d: Path, j: int) -> int:
        """Rewrite the events of a later source with the fix-ups in scratch files fix_<j>_<col>."""
        p = self._events(ds, s["id"])
        cols = {x["col"] for x in s["columns"] if self._observes(s, x["col"])} | {IN}
        fixes = {f.name[len(f"fix_{j}_"):-len(".parquet")]: f for f in d.glob(f"fix_{j}_*.parquet")}
        tmp = d / f"events_{j}.parquet"
        w = _EventWriter(tmp)
        n = 0
        for c in sorted(cols | set(fixes)):
            k, v = self._col_events(ds, s["id"], c)
            if c in fixes:
                f = pq.read_table(fixes[c])
                fk, fv, op = f.column("key").to_numpy(), _strings(f.column("v")), np.asarray(f.column("op"))
                if (op == "set").all():
                    k, v = fk, fv
                else:
                    keep = ~_isin(k, np.sort(fk[op == "drop"]))
                    add = op == "add"
                    k = np.concatenate([k[keep], fk[add]])
                    v = pa.concat_arrays([v.filter(pa.array(keep)), fv.filter(pa.array(add))])
                    o = np.argsort(k, kind="stable")
                    k, v = k[o], v.take(pa.array(o))
            w.write(c, k, v)
            if c != IN:
                n += len(k)
        w.close()
        self._replace(tmp, p)
        return n

    def _latest_cols(self, ds: str) -> list[str]:
        """The columns of latest: every column a source stores (not key columns, not derived ones). A
        key's value is the one in the newest source that stores the column and has the key, which is
        the state the events give."""
        cols = set()
        for s in self.sources(ds):
            cols |= {x["col"] for x in s["columns"] if self._observes(s, x["col"])}
        return column_order(ds, cols)

    def _write_latest(self, ds: str, keys: np.ndarray, old_keys: np.ndarray, changed: set[str], d: Path) -> None:
        """Rewrite latest for the key set `keys`: every column re-aligned, the new latest values of the
        `changed` columns (scratch files upd_<col>: key, v) applied, then last_seen and alive."""
        lp = self._latest(ds)
        srcs = self.sources(ds)
        cols = self._latest_cols(ds)
        have = set(pq.read_schema(lp).names) if lp.exists() else set()

        def one(c):
            old = _align(old_keys, _strings(pq.read_table(lp, columns=[c]).column(0)), keys) if c in have \
                else pa.nulls(len(keys), S)
            if c in changed:
                u = pq.read_table(d / f"upd_{c}.parquet")
                if u.num_rows:
                    mask = np.zeros(len(keys), bool)
                    mask[np.searchsorted(keys, u.column("key").to_numpy())] = True
                    old = pc.replace_with_mask(old, pa.array(mask), _strings(u.column("v")))
            return _write_column(old, d / f"latest_{c}.parquet")
        files = dict(zip(cols, self._map(one, cols)))

        # last_seen and alive
        dates = [s["snapshot_date"] for s in srcs]
        full = [i for i, s in enumerate(srcs) if s["scope"] == "full"]
        f = full[-1] if full else None
        first = np.full(len(keys), -1, np.int32)
        last = np.full(len(keys), -1, np.int32)
        present = np.zeros(len(keys), bool)
        in_f = np.zeros(len(keys), bool)
        for i, s in enumerate(srcs):
            k, v = self._col_events(ds, s["id"], IN)
            if len(k):
                at = np.searchsorted(keys, k)
                came = np.asarray(v.is_valid())
                present[at[came]] = True
                present[at[~came]] = False
                new = at[came][first[at[came]] < 0]
                first[new] = i
            last[present] = i
            if i == f:
                in_f = present.copy()
        alive = (in_f | (first > f)) if f is not None else first >= 0
        last_seen = pa.array([dt.date.fromisoformat(x) for x in dates], pa.date32()).take(
            pa.array(np.maximum(last, 0), mask=last < 0))
        self._assemble_latest(ds, keys, cols, files, last_seen, pa.array(alive), d)

    def _latest_and_check(self, line: dict, src: _Sorted, hashes: dict[str, bytes], members_prev: np.ndarray,
                          old_keys: np.ndarray, keys: np.ndarray, d: Path) -> None:
        """For a new newest source: decode it from the old latest (the state just before it) plus the
        events and exceptions just written, check every column against the file, and write the new
        latest from the same arrays. last_seen and alive follow from the old ones."""
        ds, sid, rules = line["dataset"], line["id"], line["derived"]
        K = src.keys
        lp = self._latest(ds)
        have = set(pq.read_schema(lp).names) if lp.exists() else set()
        cols = self._latest_cols(ds)
        cols_src = [x["col"] for x in line["columns"]]
        observed = {c for c in cols_src if self._observes(line, c)}
        bases = {r["from"] for r in rules.values() if "from" in r}
        at = np.searchsorted(keys, K)
        in_src = np.zeros(len(keys), bool)
        in_src[at] = True
        in_src_a = pa.array(in_src)

        def check(c, v):
            if column_hash(src.in_content_order(v)) != hashes[c]:
                raise StoreError(f"{sid}: column {c} does not decode to the source")

        def old_column(c):
            return _align(old_keys, _strings(pq.read_table(lp, columns=[c]).column(0)), keys) if c in have \
                else pa.nulls(len(keys), S)

        def one(c):
            old = old_column(c)
            if c in observed:  # the state just before this source is latest
                dec = old.take(pa.array(at))
                ek, ev = self._col_events(ds, sid, c)
                if len(ek):
                    mask = np.zeros(len(K), bool)
                    mask[np.searchsorted(K, ek)] = True
                    dec = pc.replace_with_mask(dec, pa.array(mask), ev)
                check(c, dec)
                if c in bases:
                    _write_column(dec, d / f"dec_{c}.parquet")
                old = pc.replace_with_mask(old, in_src_a, dec)
            return _write_column(old, d / f"latest_{c}.parquet")
        files = dict(zip(cols, self._map(one, cols)))

        def other(c):  # key and derived columns: checked, not in latest
            if c in rules:
                f = d / f"dec_{rules[c].get('from')}.parquet"
                base = _strings(pq.read_table(f).column(0)) if f.exists() else None
                check(c, self._derived(ds, sid, c, rules[c], base, K))
            else:
                check(c, self._key_column(ds, c, K))
        self._map(other, [c for c in cols_src if c not in observed])
        ek, ev = self._col_events(ds, sid, IN)
        came = np.asarray(ev.is_valid())
        members = np.union1d(np.setdiff1d(members_prev, ek[~came], assume_unique=True), ek[came])
        if not np.array_equal(members, K):
            raise StoreError(f"{sid}: membership does not decode to the source's keys")

        date = pa.array([dt.date.fromisoformat(line["snapshot_date"])], pa.date32())
        if lp.exists():
            t = pq.read_table(lp, columns=["last_seen", "alive"])
            last_seen = _align(old_keys, t.column("last_seen").combine_chunks(), keys)
            alive = _align(old_keys, t.column("alive").combine_chunks(), keys)
        else:
            last_seen, alive = pa.nulls(len(keys), pa.date32()), pa.nulls(len(keys), pa.bool_())
        last_seen = pc.replace_with_mask(last_seen, in_src_a, date.take(pa.array(np.zeros(len(K), np.int64))))
        # alive: in the newest full source, or first seen after it
        alive = in_src_a if line["scope"] == "full" else pc.fill_null(alive, True)
        self._assemble_latest(ds, keys, cols, files, last_seen, alive, d)

    def _key_column(self, ds: str, c: str, K: np.ndarray) -> pa.Array:
        if c == "kenteken":
            return kentekens(K >> np.uint64(KENTEKEN_SHIFT) if ds == "brandstof" else K)
        if c == "brandstof_omschrijving":
            return _omschrijving(K, self.fuels())
        raise ValueError(c)

    def _derived(self, ds: str, sid: str, c: str, rule: dict, base: pa.Array | None, K: np.ndarray) -> pa.Array:
        """A derived column of source sid: its rule on the base column, then the exceptions."""
        v = _rule(rule, base, len(K))
        ep = self._exceptions(ds, sid)
        if ep.exists():
            t = pq.read_table(ep, columns=["key", "v"], filters=[("col", "=", c)])
            if t.num_rows:
                mask = np.zeros(len(K), bool)
                mask[np.searchsorted(K, t.column("key").to_numpy())] = True
                v = pc.replace_with_mask(v, pa.array(mask), _strings(t.column("v")))
        return v

    def _assemble_latest(self, ds: str, keys: np.ndarray, cols: list[str], files: dict[str, Path],
                         last_seen: pa.Array, alive: pa.Array, d: Path) -> None:
        """Write latest from its key columns, one scratch file per column, last_seen and alive."""
        meta = d / "latest_meta.parquet"
        kcols = {"key": pa.array(keys, pa.uint64())}
        if ds == "brandstof":
            kcols["kenteken"] = kentekens(keys >> np.uint64(KENTEKEN_SHIFT))
            kcols["brandstof_omschrijving"] = _omschrijving(keys, self.fuels())
            kcols["occurrence"] = pa.array((keys & np.uint64(0xFF)).astype(np.uint8))
        else:
            kcols["kenteken"] = kentekens(keys)
        pq.write_table(pa.table(kcols | {"last_seen": last_seen, "alive": alive}), meta, row_group_size=LATEST_BATCH)
        streams = [(k, _Stream(meta, k, LATEST_BATCH)) for k in kcols]
        streams += [(c, _Stream(files[c], "v", LATEST_BATCH)) for c in cols]
        streams += [("last_seen", _Stream(meta, "last_seen", LATEST_BATCH)), ("alive", _Stream(meta, "alive", LATEST_BATCH))]
        schema = pa.schema([(k, pa.string() if a.type == S else a.type) for k, a in kcols.items()]
                           + [(c, pa.string()) for c in cols] + [("last_seen", pa.date32()), ("alive", pa.bool_())])
        tmp = d / "latest.parquet"
        with pq.ParquetWriter(tmp, schema, compression="zstd") as writer:
            for b in _lockstep(streams, len(keys), LATEST_BATCH):
                writer.write_batch(pa.RecordBatch.from_arrays(
                    [a.cast(f.type) for a, f in zip(b.columns, schema)], schema=schema))
        self._replace(tmp, self._latest(ds))

    # --- decode -----------------------------------------------------------------------------------

    def _decode_columns(self, sid: str, fn) -> tuple[list, list[str]]:
        """Decode a source one column at a time (in content order) and return fn(i, column) for each,
        with the header."""
        s = self.source(sid)
        ds = s["dataset"]
        srcs = self.sources(ds)
        pos = [x["id"] for x in srcs].index(sid)
        upto = srcs[:pos + 1]
        K = self._members(ds, upto)
        order = content_order(ds, K, self.fuels())
        perm = pa.array(order) if order is not None else None
        rules = s["derived"]
        cols = [x["col"] for x in s["columns"]]

        def one(ic):
            i, c = ic
            if c in ("kenteken", "brandstof_omschrijving"):
                v = self._key_column(ds, c, K)
            elif c in rules:
                rule = rules[c]
                base = _align(*self._state(ds, rule["from"], upto), K) if "from" in rule else None
                v = self._derived(ds, sid, c, rule, base, K)
            else:
                v = _align(*self._state(ds, c, upto), K)
            if perm is not None:
                v = v.take(perm)
            return fn(i, v)
        return self._map(one, list(enumerate(cols))), [x["header"] for x in s["columns"]]

    def content_hash(self, sid: str) -> str:
        hashes, header = self._decode_columns(sid, lambda i, v: column_hash(v))
        return content_hash(header, hashes)

    def rebuild(self, sid: str, out: Path) -> Path:
        """Write a source as a file: CSV with its profile, parquet, or (for .sav) parquet."""
        s = self.source(sid)
        out = Path(out)
        with self._scratch() as d:
            files, header = self._decode_columns(sid, lambda i, v: (_write_column(v, d / f"c{i}.parquet"), len(v)))
            n = files[0][1] if files else 0
            batches = _lockstep([(f"c{i}", _Stream(f, "v")) for i, (f, _) in enumerate(files)], n)
            if s["format"] == "csv":
                prof = s["profile"]
                if s.get("dropped_columns"):
                    prof = prof | {"header_line": serialize_fields(header, prof["sep"],
                                                                   prof.get("quoting") == "all_nonempty")}
                write_csv(batches, prof, out)
            elif s["format"] == "parquet":
                write_parquet(batches, header, out, [c["type"] for c in s["profile"]["columns"]])
            else:
                write_parquet(batches, header, out)
        return out

    def verify(self, sid: str, rebuild_dir: Path | None = None) -> dict:
        """Rebuild a source, read the file back with the reader and compare its content hash. For a
        CSV that was sorted by key (and a store without sampling) the file must be byte-identical."""
        s = self.source(sid)
        d = Path(rebuild_dir or tempfile.mkdtemp(dir=self.work, prefix="rebuild-"))
        suffix = ".csv" if s["format"] == "csv" else ".parquet"
        out = self.rebuild(sid, d / (sid + suffix))
        st = stage(out, d / "work", self.con)
        ds = s["dataset"]
        cmap = {x["col"]: f"c{i}" for i, x in enumerate(s["columns"])}
        src = _Sorted(self.con, st, ds, cmap, self.fuels(), None)

        def hash_col(c):
            return column_hash(src.in_content_order(src.column(c)))
        got = content_hash([x["header"] for x in s["columns"]], self._map(hash_col, [x["col"] for x in s["columns"]]))
        res = {"id": sid, "content_ok": got == s["content_hash"], "file_identical": st.sha256 == s["sha256"],
               "bytes": st.bytes}
        if not rebuild_dir:
            shutil.rmtree(d, ignore_errors=True)
        return res
