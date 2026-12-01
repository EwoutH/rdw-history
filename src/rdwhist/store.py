"""The history store: encode sources as cell-change events, decode them back.

Layout under the store root, per dataset (voertuigen, brandstof):

    <dataset>/keys.parquet              key_id, kenteken[, brandstof_omschrijving]
    <dataset>/events/<source>.parquet   key_id, col, v: where the source's value differs from the
                                        previous observation of (key, col) in order o
    <dataset>/exceptions/<source>.parquet  key_id, col, v: derived-column cells where the rule fails
    <dataset>/membership.parquet        key_id, bits: '1' at position i if the i-th source (order o)
                                        contains the key
    <dataset>/latest.parquet            key_id, key columns, latest value per column, last_seen, alive
    sources.jsonl                       one line per source
    store.json                          format version and sample modulus

A source observes column c of key k if k is in the file and c is in its header (and c is not derived
by a rule). The value of (k, c) in source S is the value of the latest event with order <= o(S), or
null if there is none. So the first observation of a key/column is an event unless it is null.
"""

from __future__ import annotations

import datetime as dt
import json
import shutil
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from .checks import check
from .columns import DATASETS, KEYS, OCCURRENCE_ORDER, STORE_KEYS, canonical, column_order
from .columns import key_map as columns_key_map
from .content import BATCH, content_sha256, query_batches, write_csv, write_parquet
from .derived import detect, lit, q, rule_sql
from .readers import Staged, stage, staged_rel

FORMAT = 1
# Events are sorted by column, then key, so that a query on a few columns can skip the row groups of
# the others; key_id is delta-encoded (measured on the 1% sample: 30-45% smaller than (key_id, col)
# with DuckDB's dictionary encoding, and 9% of the row groups read for three voertuigen columns).
EVENT_SORT = ("col", "key_id")
EVENT_ROW_GROUP = 1_000_000
ROW_GROUP = 122_880
EVENT_SCHEMA = pa.schema([("key_id", pa.uint32()), ("col", pa.string()), ("v", pa.string())])


def _sql_list(items) -> str:
    return "[" + ", ".join(lit(x) for x in items) + "]"


def _path(p: Path) -> str:
    return lit(str(p))


def source_sql(rel: str, ds: str, cmap: dict[str, str], sample: int | None = None) -> tuple[str, dict[str, str]]:
    """The source as SQL (staged columns c0..cN), with the brandstof `occurrence` key column, and the
    sample filter. Returns the SQL and the column map extended with the occurrence column."""
    cmap = dict(cmap)
    extra = ""
    if "occurrence" in STORE_KEYS[ds]:
        part = ", ".join(cmap[k] for k in KEYS[ds])
        order = ", ".join(v for c, v in cmap.items() if c != "occurrence")
        if OCCURRENCE_ORDER in cmap:
            v = cmap[OCCURRENCE_ORDER]
            order = f"try_cast({v} AS BIGINT) NULLS LAST, {order}"
        extra = f", row_number() OVER (PARTITION BY {part} ORDER BY {order})::UTINYINT AS occ"
        cmap["occurrence"] = "occ"
    where = f" WHERE md5_number({cmap['kenteken']}) % {sample} = 0" if sample else ""
    return f"(SELECT *{extra} FROM {rel}{where})", cmap


KEY_TYPES = {"kenteken": "VARCHAR", "brandstof_omschrijving": "VARCHAR", "occurrence": "UTINYINT"}


class StoreError(Exception):
    pass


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


def file_snapshot_date(path: Path, ds: str, download_date: str | None, work: Path) -> str:
    """Snapshot date of a source file (stages it)."""
    con = duckdb.connect()
    s = stage(Path(path), work, con)
    cmap = {canonical(ds, h): f"c{i}" for i, h in enumerate(s.header)}
    return snapshot_date(con, ds, staged_rel(con, s), cmap, download_date)


class Store:
    def __init__(self, root: Path, *, sample: int | None = None, work: Path | None = None,
                 staging: Path | None = None, memory_limit: str | None = None):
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
        self.con = duckdb.connect()
        tmp = self.work / "duckdb_tmp"
        tmp.mkdir(exist_ok=True)
        self.con.sql(f"SET temp_directory = {_path(tmp)}")
        self.con.sql("SET preserve_insertion_order = false")
        if memory_limit:
            self.con.sql(f"SET memory_limit = '{memory_limit}'")

    # --- source log ----------------------------------------------------------------------------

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

    # --- paths ---------------------------------------------------------------------------------

    def _ds(self, dataset: str) -> Path:
        return self.root / dataset

    def _keys(self, ds: str) -> Path:
        return self._ds(ds) / "keys.parquet"

    def _membership(self, ds: str) -> Path:
        return self._ds(ds) / "membership.parquet"

    def _latest(self, ds: str) -> Path:
        return self._ds(ds) / "latest.parquet"

    def _events(self, ds: str, sid: str) -> Path:
        return self._ds(ds) / "events" / f"{sid}.parquet"

    def _exceptions(self, ds: str, sid: str) -> Path:
        return self._ds(ds) / "exceptions" / f"{sid}.parquet"

    def files(self) -> list[Path]:
        out = [self.root / "store.json", self.log_file]
        for ds in DATASETS:
            d = self._ds(ds)
            if d.exists():
                out += sorted(p for p in d.rglob("*.parquet"))
        return [p for p in out if p.exists()]

    # --- writing -------------------------------------------------------------------------------

    def _backup(self, p: Path) -> None:
        """Inside a transaction, keep the old version of a file before it is overwritten."""
        tx = getattr(self, "_tx", None)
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

    def _copy(self, query: str, out: Path, order: str | None = None) -> None:
        out.parent.mkdir(parents=True, exist_ok=True)
        self._backup(out)
        tmp = out.with_name(out.name + ".tmp")
        if order:
            query = f"SELECT * FROM ({query}) ORDER BY {order}"
        self.con.sql(f"COPY ({query}) TO {_path(tmp)} (FORMAT parquet, COMPRESSION zstd, "
                     f"ROW_GROUP_SIZE {ROW_GROUP})")
        tmp.replace(out)

    def _write_events(self, query: str, out: Path) -> None:
        """Write an event table (sorted here by col, key_id)."""
        out.parent.mkdir(parents=True, exist_ok=True)
        self._backup(out)
        tmp = out.with_name(out.name + ".tmp")
        with _EventWriter(tmp) as w:
            for batch in query_batches(self.con, f"SELECT key_id, col, v FROM ({query}) ORDER BY col, key_id"):
                w.write(batch)
        tmp.replace(out)

    def _write_batches(self, batches: Iterator[pa.RecordBatch], out: Path) -> None:
        out.parent.mkdir(parents=True, exist_ok=True)
        self._backup(out)
        tmp = out.with_name(out.name + ".tmp")
        writer = None
        for b in batches:
            if writer is None:
                writer = pq.ParquetWriter(tmp, b.schema, compression="zstd")
            writer.write_batch(b, row_group_size=ROW_GROUP)
        if writer is None:
            raise StoreError(f"nothing to write to {out.name}")
        writer.close()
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

    # --- reading pieces ------------------------------------------------------------------------

    def _key_join(self, ds: str, a: str, b: str) -> str:
        return " AND ".join(f"{a}.{k} IS NOT DISTINCT FROM {b}.{k}" if k != "kenteken" else f"{a}.{k} = {b}.{k}"
                            for k in STORE_KEYS[ds])

    def _key_order(self, ds: str, prefix: str = "") -> str:
        return ", ".join(f"{prefix}{k} NULLS FIRST" for k in STORE_KEYS[ds])

    def _members(self, ds: str, pos: int) -> str:
        """Keys in the source at (0-based) position pos."""
        return (f"(SELECT key_id FROM read_parquet({_path(self._membership(ds))}) "
                f"WHERE substr(bits, {pos + 1}, 1) = '1')")

    @staticmethod
    def _observes(s: dict, c: str) -> bool:
        return (c not in s["derived"] and c not in STORE_KEYS[s["dataset"]]
                and any(x["col"] == c for x in s["columns"]))

    def _col_state(self, ds: str, c: str, upto: int, strict: bool, srcs: list[dict] | None = None) -> str | None:
        """(key_id, v): the value of column c as of the source at position `upto` (strict: before it),
        for every key with an event in c; None if there are none. Reads only c's row groups."""
        srcs = self.sources(ds) if srcs is None else srcs
        last = upto if strict else upto + 1
        parts = [f"SELECT key_id, v, {i} AS r FROM read_parquet({_path(self._events(ds, s['id']))}) "
                 f"WHERE col = {lit(c)}" for i, s in enumerate(srcs[:last]) if self._observes(s, c)]
        if not parts:
            return None
        if len(parts) == 1:
            return f"(SELECT key_id, v FROM ({parts[0]}))"
        return f"(SELECT key_id, arg_max_null(v, r) AS v FROM ({' UNION ALL '.join(parts)}) GROUP BY key_id)"

    def _dense(self, base: str, order: str, value: str, joins: str, out: Path) -> Path:
        """Write one column `v` for every row of `base`, in `order`."""
        self.con.sql(f"COPY (SELECT {value} AS v FROM {base} {joins} ORDER BY {order}) TO {_path(out)} "
                     f"(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {ROW_GROUP})")
        return out

    # --- add -----------------------------------------------------------------------------------

    def add(self, path: Path, dataset: str, *, tag: str | None = None, scope: str = "full",
            download_date: str | None = None, snapshot_date: str | None = None,
            api_rows: int | None = None, notes: list[str] | None = None,
            key_map: str | None = None, drop: list[str] | None = None) -> dict:
        """Read, check, encode and verify a source file. Returns its log line. `key_map` names a map
        from the file's column names to API field names (for sources with renamed columns). `drop`
        lists headers that are not stored: the source then rebuilds without them, by design."""
        if dataset not in DATASETS:
            raise StoreError(f"unknown dataset {dataset}")
        s = stage(Path(path), self.staging, self.con)
        kmap = columns_key_map(key_map) if key_map else {}
        dropped = list(drop or [])
        if missing := [h for h in dropped if h not in s.header]:
            raise StoreError(f"columns to drop not in the header: {missing}")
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

        src, cmap = source_sql(rel, dataset, cmap, self.sample)
        sample_file = self.work / "source.parquet"
        if self.sample or src != f"(SELECT * FROM {rel})":
            # materialise the sample or the occurrence column once, rather than in every query
            self.con.sql(f"COPY {src} TO {_path(sample_file)} (FORMAT parquet, COMPRESSION zstd)")
            src = f"read_parquet({_path(sample_file)})"
        key_order = ", ".join(f"{cmap[k]} NULLS FIRST" for k in STORE_KEYS[dataset])
        sample_rows = self.con.sql(f"SELECT count(*) FROM {src}").fetchall()[0][0]
        content, _ = content_sha256(
            query_batches(self.con, f"SELECT {', '.join(f'c{i}' for i in keep)} FROM {src} ORDER BY {key_order}"),
            header)
        rules = detect(self.con, src, {c: v for c, v in cmap.items() if c != "occurrence"}, sample_rows)
        line = {
            "id": sid, "dataset": dataset, "file": s.file, "bytes": s.bytes, "sha256": s.sha256,
            "format": s.format, "reader": s.reader, "profile": s.profile,
            "columns": [{"header": h, "col": c} for h, c in zip(header, canon)],
            "derived": rules, "rows": s.rows, "snapshot_date": snapshot_date, "download_date": download_date,
            "scope": scope, "content_sha256": content, "events": None, "exceptions": None, "notes": notes,
        }
        if key_map:
            line["key_map"] = key_map
        if dropped:
            line["dropped_columns"] = dropped
        if self.sample:
            line["sample"] = {"modulus": self.sample, "rows": sample_rows}
        with self._transaction():
            touched = self._encode(line, src, cmap)
            # every source whose events changed must still decode to its content
            log = self.log() + [line]
            self._write_log(log)
            for t in [sid] + touched:
                got = self.content_sha256(t)
                want = self.source(t)["content_sha256"]
                if got != want:
                    raise StoreError(f"{t}: decoded content {got[:12]} != source content {want[:12]}")
        sample_file.unlink(missing_ok=True)
        return line

    def _snapshot_date(self, ds: str, rel: str, cmap: dict, download_date: str | None) -> str:
        return snapshot_date(self.con, ds, rel, cmap, download_date)

    def _encode(self, line: dict, src: str, cmap: dict[str, str]) -> list[str]:
        """Write the events, exceptions, keys, membership and latest for a new source.
        Returns the ids of other sources whose events were changed.

        Everything is done one column at a time, so memory depends on the number of keys, not on
        keys x columns."""
        ds, sid = line["dataset"], line["id"]
        con = self.con
        keys = STORE_KEYS[ds]
        rules = line["derived"]
        observed = sorted(c for c in cmap if c not in keys and c not in rules)
        olds = self.sources(ds)
        o = (line["snapshot_date"], sid)
        pos = sum((x["snapshot_date"], x["id"]) < o for x in olds)
        newest = pos == len(olds)
        n_old = len(olds)

        # keys: append new keys, in key order
        kp = self._keys(ds)
        kcols = ", ".join(keys)
        if kp.exists():
            con.sql(f"CREATE OR REPLACE TEMP TABLE keys_old AS SELECT * FROM read_parquet({_path(kp)})")
        else:
            cols = ", ".join(f"NULL::{KEY_TYPES[k]} AS {k}" for k in keys)
            con.sql(f"CREATE OR REPLACE TEMP TABLE keys_old AS SELECT NULL::UINTEGER AS key_id, {cols} WHERE false")
        sk = ", ".join(f"{cmap[k]} AS {k}" for k in keys)
        con.sql(f"""CREATE OR REPLACE TEMP TABLE keys_new AS
            WITH s AS (SELECT {sk} FROM {src}),
                 n AS (SELECT * FROM s WHERE NOT EXISTS
                       (SELECT 1 FROM keys_old o WHERE {self._key_join(ds, 'o', 's')}))
            SELECT ((SELECT coalesce(max(key_id) + 1, 0) FROM keys_old)
                    + row_number() OVER (ORDER BY {self._key_order(ds)}) - 1)::UINTEGER AS key_id, {kcols} FROM n""")
        self._copy("SELECT * FROM keys_old UNION ALL SELECT * FROM keys_new", kp, "key_id")
        con.sql("DROP TABLE keys_old; DROP TABLE keys_new")

        # the source with key ids, as a temp parquet file. Not sorted: every query on it sorts or
        # joins one column at a time, and a sort of the whole source is a keys x columns operation.
        allc = [c for c in cmap if c not in keys]
        tsel = ", ".join(f"s.{cmap[c]} AS {q(c)}" for c in allc)
        tfile = self.work / "t.parquet"
        on = " AND ".join(f"k.{k} = s.{cmap[k]}" if k == "kenteken" else f"k.{k} IS NOT DISTINCT FROM s.{cmap[k]}"
                          for k in keys)
        self._copy(f"SELECT k.key_id{', ' + tsel if tsel else ''} FROM {src} s "
                   f"JOIN read_parquet({_path(kp)}) k ON {on}", tfile)
        t = f"read_parquet({_path(tfile)})"

        # new events, column by column (which is also the order of the event file)
        lp = self._latest(ds)
        have = set(con.sql(f"SELECT * FROM read_parquet({_path(lp)}) LIMIT 0").columns) if lp.exists() else set()
        if not newest:
            con.sql("CREATE OR REPLACE TEMP TABLE pend (key_id UINTEGER, col VARCHAR, vs VARCHAR, vp VARCHAR)")
        ep_new = self._events(ds, sid)
        ep_new.parent.mkdir(parents=True, exist_ok=True)
        self._backup(ep_new)
        tmp_ev = ep_new.with_name(ep_new.name + ".tmp")
        with _EventWriter(tmp_ev) as w:
            for c in observed:
                if newest:
                    prev = f"(SELECT key_id, {q(c)} AS v FROM read_parquet({_path(lp)}))" if c in have else None
                else:
                    prev = self._col_state(ds, c, pos, strict=True, srcs=olds)
                pv = "p.v" if prev else "NULL::VARCHAR"
                pj = f"LEFT JOIN {prev} p USING (key_id)" if prev else ""
                sel = (f"SELECT t.key_id, {lit(c)} AS col, t.{q(c)} AS v, {pv} AS prev "
                       f"FROM (SELECT key_id, {q(c)} FROM {t}) t {pj} WHERE t.{q(c)} IS DISTINCT FROM {pv}")
                if newest:
                    for b in query_batches(con, f"{sel} ORDER BY t.key_id"):
                        w.write(b)
                else:
                    con.sql(f"INSERT INTO pend SELECT key_id, col, v, prev FROM ({sel})")
                    for b in query_batches(con, f"SELECT key_id, col, vs AS v FROM pend WHERE col = {lit(c)} "
                                                f"ORDER BY key_id"):
                        w.write(b)
        tmp_ev.replace(ep_new)
        line["events"] = w.total

        # exceptions to the derived-column rules
        exc = [f"SELECT key_id, {lit(c)} AS col, {q(c)} AS v FROM {t} "
               f"WHERE {q(c)} IS DISTINCT FROM {rule_sql(r, {k: q(k) for k in cmap})}" for c, r in rules.items()]
        if exc:
            self._copy(" UNION ALL ".join(exc), self._exceptions(ds, sid), "col, key_id")
            line["exceptions"] = con.sql(
                f"SELECT count(*) FROM read_parquet({_path(self._exceptions(ds, sid))})").fetchall()[0][0]
        else:
            line["exceptions"] = 0

        # a middle insert: fix the events of the next observer of each (key, col) the source changed
        touched = self._fix_next_observers(ds, olds, pos, observed) if not newest else []

        # membership: insert a bit at position pos
        mp = self._membership(ds)
        old_m = (f"read_parquet({_path(mp)})" if mp.exists()
                 else "(SELECT NULL::UINTEGER AS key_id, NULL::VARCHAR AS bits WHERE false)")
        zeros = "0" * n_old
        self._copy(f"""
            SELECT k.key_id,
                   substr(coalesce(m.bits, '{zeros}'), 1, {pos})
                   || CASE WHEN t.key_id IS NULL THEN '0' ELSE '1' END
                   || substr(coalesce(m.bits, '{zeros}'), {pos + 1}) AS bits
            FROM read_parquet({_path(kp)}) k
            LEFT JOIN {old_m} m USING (key_id)
            LEFT JOIN (SELECT key_id FROM {t}) t USING (key_id)""", mp, "key_id")

        # latest: the source's own values if it is the newest, else the changes no later source observes
        self._update_latest(ds, line, t if newest else None, observed)
        if not newest:
            con.sql("DROP TABLE pend; DROP TABLE upd")
        tfile.unlink()
        return touched

    def _fix_next_observers(self, ds: str, olds: list[dict], pos: int, observed: list[str]) -> list[str]:
        """After a middle insert at `pos` (new events in temp table pend): for each (key, col) the new
        source changed, the next source that observes it gets an event (if it had none, and its value
        now differs from the one before it) or loses one (if its event now repeats the new value).
        (key, col)s no later source observes go to temp table upd: they are the new latest values."""
        con = self.con
        con.sql("CREATE OR REPLACE TEMP TABLE upd (key_id UINTEGER, col VARCHAR, vs VARCHAR)")
        con.sql("CREATE OR REPLACE TEMP TABLE fix_del (i INTEGER, key_id UINTEGER, col VARCHAR)")
        con.sql("CREATE OR REPLACE TEMP TABLE fix_add (i INTEGER, key_id UINTEGER, col VARCHAR, v VARCHAR)")
        members: dict[int, str] = {}
        for c in observed:
            con.sql(f"CREATE OR REPLACE TEMP TABLE pc AS SELECT key_id, vs, vp FROM pend WHERE col = {lit(c)}")
            for i in range(pos, len(olds)):
                if not self._observes(olds[i], c):
                    continue
                if con.sql("SELECT count(*) FROM pc").fetchall()[0][0] == 0:
                    break
                if i not in members:
                    members[i] = f"mem_{i}"
                    con.sql(f"CREATE OR REPLACE TEMP TABLE mem_{i} AS {self._members(ds, i)}")
                ep = self._events(ds, olds[i]["id"])
                con.sql(f"""CREATE OR REPLACE TEMP TABLE hit AS
                    SELECT p.*, e.key_id IS NOT NULL AS had, e.v AS vt
                    FROM pc p JOIN {members[i]} USING (key_id)
                    LEFT JOIN (SELECT key_id, v FROM read_parquet({_path(ep)}) WHERE col = {lit(c)}) e
                    USING (key_id)""")
                con.sql(f"INSERT INTO fix_del SELECT {i}, key_id, {lit(c)} FROM hit "
                        f"WHERE had AND vt IS NOT DISTINCT FROM vs")
                con.sql(f"INSERT INTO fix_add SELECT {i}, key_id, {lit(c)}, vp FROM hit "
                        f"WHERE NOT had AND vp IS DISTINCT FROM vs")
                con.sql("DELETE FROM pc WHERE key_id IN (SELECT key_id FROM hit)")
            con.sql(f"INSERT INTO upd SELECT key_id, {lit(c)}, vs FROM pc")
        touched = []
        fixed = con.sql("SELECT DISTINCT i FROM (SELECT i FROM fix_del UNION ALL SELECT i FROM fix_add) ORDER BY i")
        for (i,) in fixed.fetchall():
            ep = self._events(ds, olds[i]["id"])
            self._write_events(f"""
                SELECT e.key_id, e.col, e.v FROM read_parquet({_path(ep)}) e
                WHERE NOT EXISTS (SELECT 1 FROM fix_del d WHERE d.i = {i} AND d.key_id = e.key_id AND d.col = e.col)
                UNION ALL SELECT key_id, col, v FROM fix_add WHERE i = {i}""", ep)
            n_del = con.sql(f"SELECT count(*) FROM fix_del WHERE i = {i}").fetchall()[0][0]
            n_add = con.sql(f"SELECT count(*) FROM fix_add WHERE i = {i}").fetchall()[0][0]
            self._adjust_count(olds[i]["id"], n_add - n_del)
            touched.append(olds[i]["id"])
        con.sql("DROP TABLE IF EXISTS pc; DROP TABLE IF EXISTS hit; DROP TABLE fix_del; DROP TABLE fix_add")
        for m in members.values():
            con.sql(f"DROP TABLE {m}")
        return touched

    def _adjust_count(self, sid: str, delta: int) -> None:
        log = self.log()
        for s in log:
            if s["id"] == sid:
                s["events"] += delta
        self._write_log(log)

    def _update_latest(self, ds: str, line: dict, newest: str | None, observed: list[str]) -> None:
        """Rewrite latest, one column at a time, in key_id order. The new last values are the new
        source's own values if it is the newest (`newest`: its table), else the rows of temp table
        upd (key_id, col, vs)."""
        con = self.con
        srcs = sorted(self.sources(ds) + [line], key=lambda s: (s["snapshot_date"], s["id"]))
        keys = STORE_KEYS[ds]
        allcols = set()
        for s in srcs:
            allcols |= {x["col"] for x in s["columns"] if x["col"] not in keys and x["col"] not in s["derived"]}
        cols = column_order(ds, allcols)
        lp = self._latest(ds)
        have = set(con.sql(f"SELECT * FROM read_parquet({_path(lp)}) LIMIT 0").columns) if lp.exists() else set()
        kfile = _path(self._keys(ds))
        n = con.sql(f"SELECT count(*) FROM read_parquet({kfile})").fetchall()[0][0]
        changed = set(observed) if newest else {r[0] for r in con.sql("SELECT DISTINCT col FROM upd").fetchall()}
        dates = _sql_list([s["snapshot_date"] for s in srcs])
        full = [i + 1 for i, s in enumerate(srcs) if s["scope"] == "full"]
        if full:
            f = full[-1]
            alive = f"(substr(bits, {f}, 1) = '1' OR strpos(bits, '1') > {f})"
        else:
            alive = "strpos(bits, '1') > 0"
        last = f"{dates}[length(bits) - strpos(reverse(bits), '1') + 1]::DATE"
        with self._scratch() as d:
            meta = d / "meta.parquet"
            con.sql(f"COPY (SELECT {last} AS last_seen, {alive} AS alive "
                    f"FROM read_parquet({_path(self._membership(ds))}) ORDER BY key_id) TO {_path(meta)} "
                    f"(FORMAT parquet)")
            streams = [(k, _Stream(self._keys(ds), k)) for k in ["key_id", *keys]]
            for i, c in enumerate(cols):
                if c in changed:
                    u = (f"(SELECT key_id, {q(c)} AS v FROM {newest})" if newest
                         else f"(SELECT key_id, vs AS v FROM upd WHERE col = {lit(c)})")
                    old = (f"LEFT JOIN (SELECT key_id, {q(c)} AS ov FROM read_parquet({_path(lp)})) l USING (key_id)"
                           if c in have else "")
                    ov = "l.ov" if c in have else "NULL::VARCHAR"
                    dense = self._dense(f"read_parquet({kfile}) k", "k.key_id",
                                        f"CASE WHEN u.key_id IS NOT NULL THEN u.v ELSE {ov} END",
                                        f"LEFT JOIN {u} u USING (key_id) {old}", d / f"c{i}.parquet")
                    streams.append((c, _Stream(dense, "v")))
                elif c in have:
                    # unchanged: the old column, padded with nulls for the new keys (ids are dense)
                    streams.append((c, _Stream(lp, c)))
                else:
                    streams.append((c, _Stream(None, c)))
            streams += [("last_seen", _Stream(meta, "last_seen")), ("alive", _Stream(meta, "alive"))]
            self._write_batches(_lockstep(streams, n), lp)

    # --- decode --------------------------------------------------------------------------------

    def decode(self, sid: str) -> tuple[Iterator[pa.RecordBatch], list[str]]:
        """The source's content as record batches (columns in header order, rows sorted by key), and
        its header. Each column is decoded on its own into a scratch file in output order; the batches
        put them side by side."""
        s = self.source(sid)
        return self._decode_batches(s), [x["header"] for x in s["columns"]]

    def _decode_batches(self, s: dict) -> Iterator[pa.RecordBatch]:
        ds = s["dataset"]
        srcs = self.sources(ds)
        pos = [x["id"] for x in srcs].index(s["id"])
        keys = STORE_KEYS[ds]
        rules = s["derived"]
        cols = [x["col"] for x in s["columns"]]
        con = self.con
        ep = self._exceptions(ds, s["id"])
        with self._scratch() as d:
            rank = d / "rank.parquet"
            con.sql(f"""COPY (SELECT row_number() OVER (ORDER BY {self._key_order(ds, 'k.')}) AS rank, k.*
                        FROM {self._members(ds, pos)} m JOIN read_parquet({_path(self._keys(ds))}) k USING (key_id)
                        ORDER BY rank) TO {_path(rank)} (FORMAT parquet, ROW_GROUP_SIZE {ROW_GROUP})""")
            n = con.sql(f"SELECT count(*) FROM read_parquet({_path(rank)})").fetchall()[0][0]
            base = f"read_parquet({_path(rank)}) r"
            streams = []
            for i, c in enumerate(cols):
                if c in keys:
                    streams.append((c, _Stream(rank, c)))
                elif c in rules:
                    rule = rules[c]
                    joins, b = "", "NULL::VARCHAR"
                    st = self._col_state(ds, rule["from"], pos, strict=False, srcs=srcs) if "from" in rule else None
                    if st:
                        joins, b = f"LEFT JOIN {st} b USING (key_id)", "b.v"
                    gen = rule_sql(rule, {rule.get("from", ""): b})
                    if ep.exists():
                        joins += (f" LEFT JOIN (SELECT key_id, v FROM read_parquet({_path(ep)}) "
                                  f"WHERE col = {lit(c)}) x USING (key_id)")
                        gen = f"CASE WHEN x.key_id IS NOT NULL THEN x.v ELSE {gen} END"
                    dense = self._dense(base, "r.rank", gen, joins, d / f"c{i}.parquet")
                    streams.append((c, _Stream(dense, "v")))
                else:
                    st = self._col_state(ds, c, pos, strict=False, srcs=srcs)
                    dense = (self._dense(base, "r.rank", "s.v", f"LEFT JOIN {st} s USING (key_id)",
                                         d / f"c{i}.parquet") if st else None)
                    streams.append((c, _Stream(dense, "v")))
            yield from _lockstep(streams, n)

    def content_sha256(self, sid: str) -> str:
        batches, header = self.decode(sid)
        return content_sha256(batches, header)[0]

    def rebuild(self, sid: str, out: Path) -> Path:
        """Write a source as a file: CSV with its profile, parquet, or (for .sav) parquet."""
        s = self.source(sid)
        batches, header = self.decode(sid)
        out = Path(out)
        if s["format"] == "csv":
            write_csv(batches, s["profile"], out)
        elif s["format"] == "parquet":
            types = [c["type"] for c in s["profile"]["columns"]]
            write_parquet(batches, header, out, types)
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
        src, cmap = source_sql(staged_rel(self.con, st), ds, cmap)
        order = ", ".join(f"{cmap[k]} NULLS FIRST" for k in STORE_KEYS[ds])
        got, _ = content_sha256(
            query_batches(self.con, f"SELECT {', '.join(st.cols)} FROM {src} ORDER BY {order}"),
            [x["header"] for x in s["columns"]])
        res = {"id": sid, "content_ok": got == s["content_sha256"], "file_identical": st.sha256 == s["sha256"],
               "bytes": st.bytes}
        if not rebuild_dir:
            shutil.rmtree(d, ignore_errors=True)
        return res


class _EventWriter:
    """Writes event batches to parquet in row groups of EVENT_ROW_GROUP rows."""

    def __init__(self, path: Path):
        self.w = pq.ParquetWriter(path, EVENT_SCHEMA, compression="zstd", use_dictionary=["col", "v"],
                                  column_encoding={"key_id": "DELTA_BINARY_PACKED"})
        self.buf: list[pa.RecordBatch] = []
        self.n = 0
        self.total = 0

    def write(self, batch: pa.RecordBatch) -> None:
        b = pa.RecordBatch.from_arrays([batch.column(f.name).cast(f.type) for f in EVENT_SCHEMA],
                                       schema=EVENT_SCHEMA)
        self.buf.append(b)
        self.n += b.num_rows
        self.total += b.num_rows
        if self.n >= EVENT_ROW_GROUP:
            self._flush()

    def _flush(self) -> None:
        if self.buf:
            self.w.write_table(pa.Table.from_batches(self.buf), row_group_size=EVENT_ROW_GROUP)
            self.buf, self.n = [], 0

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self._flush()
        self.w.close()


class _Stream:
    """One column of a parquet file, read in exact slices; nulls after the end of the file (or for
    no file at all)."""

    def __init__(self, path: Path | None, column: str):
        self.pf = pq.ParquetFile(path) if path else None
        self.it = self.pf.iter_batches(batch_size=BATCH, columns=[column]) if path else None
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
        if not len(arr):
            return arr
        out, rest = arr.slice(0, n), arr.slice(n)
        self.chunks = [rest] if len(rest) else []
        self.have = len(rest)
        return out


    def close(self) -> None:
        self.it = None
        if self.pf is not None:
            self.pf.close()
            self.pf = None


def _lockstep(streams: list[tuple[str, _Stream]], n: int) -> Iterator[pa.RecordBatch]:
    """Record batches of `n` rows in total, one column from each stream."""
    names = [name for name, _ in streams]
    done = 0
    try:
        while done < n:
            k = min(BATCH, n - done)
            yield pa.RecordBatch.from_arrays([s.take(k) for _, s in streams], names=names)
            done += k
    finally:
        for _, s in streams:
            s.close()
