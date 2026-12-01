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
from contextlib import contextmanager
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from .checks import check
from .columns import DATASETS, KEYS, OCCURRENCE_ORDER, STORE_KEYS, canonical, column_order
from .content import content_sha256, write_csv, write_parquet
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
        order = ", ".join(f"c{i}" for i in range(len([c for c in cmap if c != "occurrence"])))
        if OCCURRENCE_ORDER in cmap:
            v = cmap[OCCURRENCE_ORDER]
            order = f"try_cast({v} AS BIGINT) NULLS LAST, {order}"
        extra = f", row_number() OVER (PARTITION BY {part} ORDER BY {order})::UTINYINT AS occ"
        cmap["occurrence"] = "occ"
    where = f" WHERE md5_number({cmap['kenteken']}) % {sample} = 0" if sample else ""
    return f"(SELECT *{extra} FROM {rel}{where})", cmap


STRUCT_VS = "{'v': vs}"
KEY_TYPES = {"kenteken": "VARCHAR", "brandstof_omschrijving": "VARCHAR", "occurrence": "UTINYINT"}


def _pivot(tall: str, cols: list[str], value: str) -> str:
    """Wide relation key_id, cols from a tall relation (key_id, col, ...) with one row per (key_id, col)."""
    return f"(PIVOT {tall} ON col IN ({', '.join(lit(c) for c in cols)}) USING first({value}) GROUP BY key_id)"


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
                 staging: Path | None = None, memory_limit: str | None = None,
                 event_sort: tuple[str, str] = EVENT_SORT):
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
        self.event_sort = event_sort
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
        """Write an event table sorted by the event order, in row groups of EVENT_ROW_GROUP rows."""
        out.parent.mkdir(parents=True, exist_ok=True)
        self._backup(out)
        tmp = out.with_name(out.name + ".tmp")
        order = ", ".join(self.event_sort)
        reader = self.con.sql(f"SELECT key_id::UINTEGER AS key_id, col, v FROM ({query}) ORDER BY {order}")             .to_arrow_reader(EVENT_ROW_GROUP)
        with pq.ParquetWriter(tmp, EVENT_SCHEMA, compression="zstd", use_dictionary=["col", "v"],
                              column_encoding={"key_id": "DELTA_BINARY_PACKED"}) as w:
            buf, n = [], 0
            for batch in reader:
                buf.append(batch.cast(EVENT_SCHEMA))
                n += batch.num_rows
                if n >= EVENT_ROW_GROUP:
                    w.write_table(pa.Table.from_batches(buf), row_group_size=EVENT_ROW_GROUP)
                    buf, n = [], 0
            if buf:
                w.write_table(pa.Table.from_batches(buf), row_group_size=EVENT_ROW_GROUP)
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

    # --- reading pieces ------------------------------------------------------------------------

    def _key_join(self, ds: str, a: str, b: str) -> str:
        return " AND ".join(f"{a}.{k} IS NOT DISTINCT FROM {b}.{k}" if k != "kenteken" else f"{a}.{k} = {b}.{k}"
                            for k in STORE_KEYS[ds])

    def _key_order(self, ds: str, prefix: str = "") -> str:
        return ", ".join(f"{prefix}{k} NULLS FIRST" for k in STORE_KEYS[ds])

    def _members(self, ds: str, pos: int) -> str:
        """Keys in the source at (0-based) position pos."""
        return f"(SELECT key_id FROM read_parquet({_path(self._membership(ds))}) WHERE substr(bits, {pos + 1}, 1) = '1')"

    def _state(self, ds: str, upto: int, cols: list[str], strict: bool) -> str:
        """Wide relation key_id, cols: the value of each column as of the source at position `upto`
        (strict: before it), for every key with at least one event."""
        srcs = self.sources(ds)
        last = upto if strict else upto + 1
        parts = []
        for i, s in enumerate(srcs[:last]):
            p = self._events(ds, s["id"])
            parts.append(f"SELECT key_id, col, v, {i} AS r FROM read_parquet({_path(p)}) "
                         f"WHERE col IN ({', '.join(lit(c) for c in cols)})")
        if not parts or not cols:
            nulls = ", ".join(f"NULL::VARCHAR AS {q(c)}" for c in cols)
            return f"(SELECT NULL::UINTEGER AS key_id{', ' + nulls if nulls else ''} WHERE false)"
        tall = f"(SELECT key_id, col, arg_max_null(v, r) AS v FROM ({' UNION ALL '.join(parts)}) GROUP BY key_id, col)"
        return _pivot(tall, cols, "v")

    # --- add -----------------------------------------------------------------------------------

    def add(self, path: Path, dataset: str, *, tag: str | None = None, scope: str = "full",
            download_date: str | None = None, snapshot_date: str | None = None,
            api_rows: int | None = None, notes: list[str] | None = None) -> dict:
        """Read, check, encode and verify a source file. Returns its log line."""
        if dataset not in DATASETS:
            raise StoreError(f"unknown dataset {dataset}")
        s = stage(Path(path), self.staging, self.con)
        notes = list(notes or []) + check(self.con, s, dataset, scope, api_rows)
        canon = [canonical(dataset, h) for h in s.header]
        cmap = {c: f"c{i}" for i, c in enumerate(canon)}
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
        content, _ = content_sha256(self.con, f"SELECT {', '.join(s.cols)} FROM {src} ORDER BY {key_order}",
                                    s.header)
        rules = detect(self.con, src, {c: v for c, v in cmap.items() if c != "occurrence"}, sample_rows)
        line = {
            "id": sid, "dataset": dataset, "file": s.file, "bytes": s.bytes, "sha256": s.sha256,
            "format": s.format, "reader": s.reader, "profile": s.profile,
            "columns": [{"header": h, "col": c} for h, c in zip(s.header, canon)],
            "derived": rules, "rows": s.rows, "snapshot_date": snapshot_date, "download_date": download_date,
            "scope": scope, "content_sha256": content, "events": None, "exceptions": None, "notes": notes,
        }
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
        Returns the ids of other sources whose events were changed."""
        ds, sid = line["dataset"], line["id"]
        con = self.con
        keys = STORE_KEYS[ds]
        rules = line["derived"]
        observed = [c for c in cmap if c not in keys and c not in rules]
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
                 n AS (SELECT * FROM s WHERE NOT EXISTS (SELECT 1 FROM keys_old o WHERE {self._key_join(ds, 'o', 's')}))
            SELECT ((SELECT coalesce(max(key_id) + 1, 0) FROM keys_old)
                    + row_number() OVER (ORDER BY {self._key_order(ds)}) - 1)::UINTEGER AS key_id, {kcols} FROM n""")
        self._copy(f"SELECT * FROM keys_old UNION ALL SELECT * FROM keys_new", kp, "key_id")

        # the source with key ids, as a temp parquet file
        allc = [c for c in cmap if c not in keys]
        tsel = ", ".join(f"s.{cmap[c]} AS {q(c)}" for c in allc)
        tfile = self.work / "t.parquet"
        on = " AND ".join(f"k.{k} = s.{cmap[k]}" if k == "kenteken" else f"k.{k} IS NOT DISTINCT FROM s.{cmap[k]}"
                          for k in keys)
        self._copy(f"SELECT k.key_id{', ' + tsel if tsel else ''} FROM {src} s "
                   f"JOIN read_parquet({_path(kp)}) k ON {on}", tfile)
        t = f"read_parquet({_path(tfile)})"

        # previous value of every observed (key, col)
        if newest:
            lp = self._latest(ds)
            have = set(con.sql(f"SELECT * FROM read_parquet({_path(lp)}) LIMIT 0").columns) if lp.exists() else set()
            sel = ", ".join(q(c) if c in have else f"NULL::VARCHAR AS {q(c)}" for c in observed)
            prev = (f"(SELECT key_id{', ' + sel if sel else ''} FROM read_parquet({_path(lp)}))" if lp.exists()
                    else self._state(ds, 0, observed, strict=True))
        else:
            prev = self._state(ds, pos, observed, strict=True)

        # new events, with the previous value
        joined = ", ".join(f"t.{q(c)} AS {q('n:' + c)}, p.{q(c)} AS {q('p:' + c)}" for c in observed)
        branches = [f"SELECT key_id, {lit(c)} AS col, {q('n:' + c)} AS v, {q('p:' + c)} AS prev FROM j "
                    f"WHERE {q('n:' + c)} IS DISTINCT FROM {q('p:' + c)}" for c in observed]
        if branches:
            con.sql(f"""CREATE OR REPLACE TEMP TABLE newev AS
                WITH j AS MATERIALIZED (SELECT t.key_id, {joined} FROM {t} t LEFT JOIN {prev} p USING (key_id))
                {' UNION ALL '.join(branches)}""")
        else:
            con.sql("CREATE OR REPLACE TEMP TABLE newev AS SELECT NULL::UINTEGER AS key_id, NULL::VARCHAR AS col, "
                    "NULL::VARCHAR AS v, NULL::VARCHAR AS prev WHERE false")
        self._write_events("SELECT key_id, col, v FROM newev", self._events(ds, sid))
        line["events"] = con.sql("SELECT count(*) FROM newev").fetchall()[0][0]

        # exceptions to the derived-column rules
        exc = [f"SELECT key_id, {lit(c)} AS col, {q(c)} AS v FROM {t} "
               f"WHERE {q(c)} IS DISTINCT FROM {rule_sql(r, {k: q(k) for k in cmap})}" for c, r in rules.items()]
        if exc:
            self._copy(" UNION ALL ".join(exc), self._exceptions(ds, sid), "key_id, col")
            line["exceptions"] = con.sql(
                f"SELECT count(*) FROM read_parquet({_path(self._exceptions(ds, sid))})").fetchall()[0][0]
        else:
            line["exceptions"] = 0

        # a middle insert: fix the events of the next observer of each (key, col) S changed
        touched = []
        con.sql("CREATE OR REPLACE TEMP TABLE pending AS SELECT key_id, col, v AS vs, prev AS vp FROM newev")
        if not newest:
            for i in range(pos, n_old):
                tsrc = olds[i]
                tcols = [x["col"] for x in tsrc["columns"]
                         if x["col"] not in keys and x["col"] not in tsrc["derived"]]
                if not tcols or con.sql("SELECT count(*) FROM pending").fetchall()[0][0] == 0:
                    continue
                ep = self._events(ds, tsrc["id"])
                con.sql(f"""CREATE OR REPLACE TEMP TABLE hit AS
                    SELECT p.*, e.key_id IS NOT NULL AS had, e.v AS vt
                    FROM pending p
                    JOIN {self._members(ds, i)} m USING (key_id)
                    LEFT JOIN read_parquet({_path(ep)}) e USING (key_id, col)
                    WHERE p.col IN ({', '.join(lit(c) for c in tcols)})""")
                n_del = con.sql("SELECT count(*) FROM hit WHERE had AND vt IS NOT DISTINCT FROM vs").fetchall()[0][0]
                n_add = con.sql("SELECT count(*) FROM hit WHERE NOT had AND vp IS DISTINCT FROM vs").fetchall()[0][0]
                if n_del or n_add:
                    self._write_events(f"""
                        SELECT e.* FROM read_parquet({_path(ep)}) e
                        WHERE NOT EXISTS (SELECT 1 FROM hit h WHERE h.had AND h.vt IS NOT DISTINCT FROM h.vs
                                          AND h.key_id = e.key_id AND h.col = e.col)
                        UNION ALL
                        SELECT key_id, col, vp AS v FROM hit WHERE NOT had AND vp IS DISTINCT FROM vs""", ep)
                    touched.append(tsrc["id"])
                    self._adjust_count(tsrc["id"], n_add - n_del)
                con.sql("DELETE FROM pending p WHERE EXISTS (SELECT 1 FROM hit h WHERE h.key_id = p.key_id AND h.col = p.col)")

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

        # latest: apply the changes that are now the last observation of their (key, col)
        self._update_latest(ds, line, "pending", t if newest else None, observed)
        tfile.unlink()
        return touched

    def _adjust_count(self, sid: str, delta: int) -> None:
        log = self.log()
        for s in log:
            if s["id"] == sid:
                s["events"] += delta
        self._write_log(log)

    def _update_latest(self, ds: str, line: dict, upd: str, newest: str | None = None,
                       observed: list[str] | None = None) -> None:
        """Rewrite latest from the old latest plus the new last values: for the newest source, its
        own values (`newest`, wide, columns `observed`); otherwise `upd` (key_id, col, vs)."""
        srcs = sorted(self.sources(ds) + [line], key=lambda s: (s["snapshot_date"], s["id"]))
        keys = STORE_KEYS[ds]
        allcols = set()
        for s in srcs:
            allcols |= {x["col"] for x in s["columns"] if x["col"] not in keys and x["col"] not in s["derived"]}
        cols = column_order(ds, allcols)
        lp = self._latest(ds)
        have = set(self.con.sql(f"SELECT * FROM read_parquet({_path(lp)}) LIMIT 0").columns) if lp.exists() else set()
        old = (f"read_parquet({_path(lp)})" if lp.exists() else "(SELECT NULL::UINTEGER AS key_id WHERE false)")
        def old_val(c: str) -> str:
            return "l." + q(c) if c in have else "NULL::VARCHAR"

        if newest is not None:
            obs = set(observed or [])
            sel = ", ".join(f"CASE WHEN t.key_id IS NOT NULL THEN t.{q(c)} ELSE {old_val(c)} END AS {q(c)}"
                            if c in obs else f"{old_val(c)} AS {q(c)}" for c in cols)
            upd_join = f"LEFT JOIN {newest} t USING (key_id)"
        else:
            # updates are pivoted as structs, so that "set to null" differs from "not updated"
            sel = ", ".join(f"CASE WHEN u.{q(c)} IS NOT NULL THEN u.{q(c)}.v ELSE {old_val(c)} END AS {q(c)}"
                            for c in cols)
            upd_join = f"LEFT JOIN {_pivot(upd, cols, STRUCT_VS)} u USING (key_id)" if cols else ""
        dates = _sql_list([s["snapshot_date"] for s in srcs])
        full = [i + 1 for i, s in enumerate(srcs) if s["scope"] == "full"]
        if full:
            f = full[-1]
            alive = f"(substr(m.bits, {f}, 1) = '1' OR strpos(m.bits, '1') > {f})"
        else:
            alive = "strpos(m.bits, '1') > 0"
        last = f"{dates}[length(m.bits) - strpos(reverse(m.bits), '1') + 1]::DATE"
        self._copy(f"""
            SELECT k.key_id, {', '.join('k.' + c for c in keys)}, {sel + ',' if sel else ''}
                   {last} AS last_seen, {alive} AS alive
            FROM read_parquet({_path(self._membership(ds))}) m
            JOIN read_parquet({_path(self._keys(ds))}) k USING (key_id)
            LEFT JOIN {old} l USING (key_id)
            {upd_join}""",
                   lp, "key_id")

    # --- decode --------------------------------------------------------------------------------

    def decode_sql(self, sid: str) -> tuple[str, list[str]]:
        """SQL that yields the source's content (columns c0..cN in header order, rows sorted by key),
        and its header."""
        s = self.source(sid)
        ds = s["dataset"]
        srcs = self.sources(ds)
        pos = [x["id"] for x in srcs].index(sid)
        keys = STORE_KEYS[ds]
        rules = s["derived"]
        cols = [x["col"] for x in s["columns"]]
        observed = [c for c in cols if c not in keys and c not in rules]
        state = self._state(ds, pos, observed, strict=False)
        ep = self._exceptions(ds, sid)
        exc = ""
        if rules and ep.exists():
            piv = _pivot(f"read_parquet({_path(ep)})", list(rules), "{'v': v}")
            exc = f" LEFT JOIN {piv} x USING (key_id)"
        colsql = {k: f"k.{k}" for k in keys}
        colsql |= {c: f"w.{q(c)}" for c in observed}
        out = []
        for i, c in enumerate(cols):
            if c in rules:
                gen = rule_sql(rules[c], colsql)
                if exc:
                    gen = f"CASE WHEN x.{q(c)} IS NOT NULL THEN x.{q(c)}.v ELSE {gen} END"
                out.append(f"{gen} AS c{i}")
            else:
                out.append(f"{colsql[c]} AS c{i}")
        sql = (f"SELECT {', '.join(out)} FROM {self._members(ds, pos)} m "
               f"JOIN read_parquet({_path(self._keys(ds))}) k USING (key_id) "
               f"LEFT JOIN {state} w USING (key_id){exc} "
               f"ORDER BY {self._key_order(ds, 'k.')}")
        return sql, [x["header"] for x in s["columns"]]

    def content_sha256(self, sid: str) -> str:
        sql, header = self.decode_sql(sid)
        return content_sha256(self.con, sql, header)[0]

    def rebuild(self, sid: str, out: Path) -> Path:
        """Write a source as a file: CSV with its profile, parquet, or (for .sav) parquet."""
        s = self.source(sid)
        sql, header = self.decode_sql(sid)
        out = Path(out)
        if s["format"] == "csv":
            write_csv(self.con, sql, s["profile"], out)
        elif s["format"] == "parquet":
            types = [c["type"] for c in s["profile"]["columns"]]
            write_parquet(self.con, sql, header, out, types)
        else:
            write_parquet(self.con, sql, header, out)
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
        got, _ = content_sha256(self.con, f"SELECT {', '.join(st.cols)} FROM {src} ORDER BY {order}",
                                [x["header"] for x in s["columns"]])
        res = {"id": sid, "content_ok": got == s["content_sha256"], "file_identical": st.sha256 == s["sha256"],
               "bytes": st.bytes}
        if not rebuild_dir:
            shutil.rmtree(d, ignore_errors=True)
        return res
