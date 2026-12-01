"""Readers: stage a source file as an all-text parquet file plus a format profile.

Every reader yields the cells of a source as strings or null, with the original header names. The
staged parquet file has positional column names (c0, c1, ...) so that any header survives; the
header names are in the metadata. Staging reads the whole file once; everything after it (checks,
encoding, sampling) works on the staged copy.

- CSV: DuckDB read_csv with explicit options and every column VARCHAR. An empty field is null, a
  quoted empty field ("") is the empty string.
- Parquet: DuckDB, every column cast to VARCHAR.
- SPSS .sav: pyreadstat. Strings that are empty or only spaces are null; numbers are written in the
  shortest form that reads back to the same double, without a trailing ".0".
"""

from __future__ import annotations

import hashlib
import io
import json
import math
import shutil
import subprocess
import zlib
from dataclasses import asdict, dataclass, field
from importlib.metadata import version
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

CHUNK = 16 << 20
HEAD = 1 << 20


@dataclass
class Staged:
    """A source file read into an all-text parquet file (columns c0..cN)."""

    path: Path  # the staged parquet file
    file: str  # original file name
    bytes: int
    sha256: str
    format: str  # csv | parquet | sav
    reader: str
    header: list[str]
    rows: int
    profile: dict = field(default_factory=dict)
    nul_bytes: int = 0
    first_nul: int | None = None

    @property
    def cols(self) -> list[str]:
        return [f"c{i}" for i in range(len(self.header))]

    def meta(self) -> dict:
        d = asdict(self)
        d["path"] = str(self.path)
        return d


def detect_format(path: Path) -> tuple[str, str | None]:
    """(format, compression) from the file name."""
    name = path.name.lower()
    for ext, fmt in ((".csv", "csv"), (".txt", "csv"), (".jsonl", "jsonl"), (".ndjson", "jsonl"),
                     (".parquet", "parquet"), (".sav", "sav")):
        if name.endswith(ext):
            return fmt, None
        if name.endswith(ext + ".gz"):
            return fmt, "gzip"
    if name.endswith(".7z"):
        return "jsonl", "7z"  # the only 7z source so far holds SODA JSON lines
    raise ValueError(f"unknown file format: {path.name}")


def gunzip(src: Path, dst: Path) -> bool:
    """Decompress a gzip file, keeping what can be read if it ends early. Returns whether the
    stream was complete."""
    d = zlib.decompressobj(16 + zlib.MAX_WBITS)
    with open(src, "rb") as f, open(dst, "wb") as o:
        while chunk := f.read(CHUNK):
            while chunk:
                o.write(d.decompress(chunk))
                if d.eof and d.unused_data:  # next gzip member
                    chunk = d.unused_data
                    d = zlib.decompressobj(16 + zlib.MAX_WBITS)
                else:
                    chunk = b""
        o.write(d.flush())
    return d.eof


def seven_zip() -> str:
    for exe in ("7z", "7za", "C:/Program Files/7-Zip/7z.exe"):
        found = shutil.which(exe)
        if found:
            return found
    raise FileNotFoundError("7-Zip (7z) is needed to read .7z sources")


def un7z(src: Path, dst: Path) -> str:
    """Extract the single file in a 7z archive. Returns its name."""
    exe = seven_zip()
    listing = subprocess.run([exe, "l", "-slt", str(src)], capture_output=True, text=True, check=True).stdout
    members = [line[7:] for line in listing.splitlines() if line.startswith("Path = ")][1:]
    if len(members) != 1:
        raise ValueError(f"{src.name}: expected one file in the archive, found {members}")
    with open(dst, "wb") as o:
        subprocess.run([exe, "e", "-so", str(src), members[0]], stdout=o, check=True, stderr=subprocess.DEVNULL)
    return members[0]


def _stage_jsonl(con: duckdb.DuckDBPyConnection, path: Path, out: Path) -> tuple[list[str], dict, int]:
    """JSON lines with one flat object per row. Columns are the keys in the order of the first row,
    then the other keys by name; a missing key is null; values as text (strings unquoted)."""
    p = lit_path(path)
    first = con.sql(f"SELECT json_keys(json) FROM read_ndjson_objects({p}) LIMIT 1").fetchall()[0][0]
    keys = [r[0] for r in con.sql(f"SELECT DISTINCT unnest(json_keys(json)) FROM read_ndjson_objects({p})").fetchall()]
    header = list(first) + sorted(set(keys) - set(first))
    sel = ", ".join(f"json ->> {lit_path('$.' + json.dumps(k))} AS c{i}" for i, k in enumerate(header))
    con.sql(f"COPY (SELECT {sel} FROM read_ndjson_objects({p})) TO {lit_path(out)} (FORMAT parquet, COMPRESSION zstd)")
    rows = con.sql(f"SELECT count(*) FROM {lit_path(out)}").fetchall()[0][0]
    return header, {"record_format": "ndjson", "keys_in_first_row": len(first)}, rows


def _stage_parquet(path: Path, out: Path) -> int:
    """Every column cast to text, by position (DuckDB would match names case-insensitively)."""
    pf = pq.ParquetFile(path)
    schema = pa.schema([(f"c{i}", pa.string()) for i in range(len(pf.schema_arrow))])
    rows = 0
    with pq.ParquetWriter(out, schema, compression="zstd") as w:
        for b in pf.iter_batches(batch_size=200_000):
            w.write_batch(pa.RecordBatch.from_arrays([b.column(i).cast(pa.string()) for i in range(b.num_columns)],
                                                     schema=schema))
            rows += b.num_rows
    pf.close()
    return rows


def lit_path(p) -> str:
    return "'" + str(p).replace("'", "''") + "'"


def scan_bytes(path: Path) -> tuple[str, int, int | None]:
    """SHA-256 of the file, the number of NUL bytes and the offset of the first one."""
    h = hashlib.sha256()
    nul, first, pos = 0, None, 0
    with open(path, "rb") as f:
        while chunk := f.read(CHUNK):
            h.update(chunk)
            if b"\x00" in chunk:
                n = chunk.count(b"\x00")
                if first is None:
                    first = pos + chunk.index(b"\x00")
                nul += n
            pos += len(chunk)
    return h.hexdigest(), nul, first


# --- CSV ---------------------------------------------------------------------------------------

def serialize_fields(fields: list[str | None], sep: str, quote_all_nonempty: bool) -> str:
    """One CSV record as RDW writes it: null as an empty field, "" for the empty string."""
    out = []
    for v in fields:
        if v is None:
            out.append("")
        elif v == "" or quote_all_nonempty or any(ch in v for ch in (sep, '"', "\n", "\r")):
            out.append('"' + v.replace('"', '""') + '"')
        else:
            out.append(v)
    return sep.join(out)


def _parse(text: str, sep: str) -> list[list[str | None]]:
    """Parse CSV text the way the reader sees it: an unquoted empty field is null, "" is ''.

    Records end at LF or CRLF outside quotes; a final record without a line ending is included.
    Raises ValueError on a quote that is not closed or is followed by something other than a
    separator or line ending.
    """
    rows: list[list[str | None]] = []
    row: list[str | None] = []
    i, n = 0, len(text)
    while i < n:
        if text[i] == '"':
            parts, j = [], i + 1
            while True:
                k = text.find('"', j)
                if k < 0:
                    raise ValueError("unterminated quoted field")
                parts.append(text[j:k])
                if text.startswith('"', k + 1):
                    parts.append('"')
                    j = k + 2
                    continue
                i = k + 1
                break
            row.append("".join(parts))
            if i < n and text[i] not in (sep, "\r", "\n"):
                raise ValueError(f"text after a closing quote at offset {i}")
        else:
            m = i
            while m < n and text[m] not in (sep, "\n"):
                m += 1
            v = text[i:m]
            if m < n and text[m] == "\n" and v.endswith("\r"):
                v = v[:-1]
            row.append(v if v else None)
            i = m
        if i >= n:
            break
        if text[i] == sep:
            i += 1
            if i == n:
                row.append(None)
            continue
        if text.startswith("\r\n", i):
            i += 2
        elif text[i] == "\n":
            i += 1
        else:
            raise ValueError(f"unexpected character at offset {i}")
        rows.append(row)
        row = []
    if row:
        rows.append(row)
    return rows


def _quoting(lines_text: str, sep: str, eol: str) -> str | None:
    """Which quoting rule reproduces the first lines byte for byte: 'minimal', 'all_nonempty' or None."""
    records = _parse(lines_text, sep)
    for name, flag in (("minimal", False), ("all_nonempty", True)):
        text = eol.join(serialize_fields(rec, sep, flag) for rec in records) + eol
        if text == lines_text:
            return name
    return None


def csv_profile(path: Path) -> dict:
    """Format profile of a CSV file: BOM, line ending, separator, quoting, header, last line."""
    size = path.stat().st_size
    with open(path, "rb") as f:
        head = f.read(HEAD)
        f.seek(max(0, size - 65536))
        tail = f.read()
    bom = head.startswith(b"\xef\xbb\xbf")
    body = head[3:] if bom else head
    nl = body.find(b"\n")
    if nl < 0:
        raise ValueError(f"{path.name}: no line ending in the first {HEAD} bytes")
    eol = "\r\n" if body[nl - 1:nl] == b"\r" else "\n"
    header_line = body[:nl + 1 - len(eol)].decode("utf-8")
    sep = ";" if header_line.count(";") > header_line.count(",") else ","
    header = _parse(header_line, sep)[0]
    # quoting rule from whole lines in the head
    cut = body.rfind(eol.encode())
    lines_text = body[:cut + len(eol)].decode("utf-8", errors="replace")
    quoting = _quoting(lines_text, sep, eol)
    trailing_eol = tail.endswith(eol.encode())
    last_row_fields = None
    if not trailing_eol:
        last = tail[tail.rfind(b"\n") + 1:].decode("utf-8", errors="replace")
        try:
            last_row_fields = len(_parse(last, sep)[0]) if last else 0
        except ValueError:  # cut inside a quoted field
            last_row_fields = len(_parse(last + '"', sep)[0])
    return {
        "bom": bom, "eol": eol, "sep": sep, "quote": '"',
        "quoting": quoting, "header_line": header_line, "trailing_eol": trailing_eol,
        "last_row_fields": last_row_fields,
    }


def read_csv_sql(path: Path, prof: dict, ncols: int) -> str:
    """The DuckDB read_csv call for a CSV file with this profile."""
    cols = ", ".join(f"'c{i}': 'VARCHAR'" for i in range(ncols))
    sep = prof["sep"].replace("'", "''")
    p = str(path).replace("'", "''")
    pad = "true" if prof["last_row_fields"] is not None else "false"
    return (f"read_csv('{p}', header=true, delim='{sep}', quote='\"', escape='\"', "
            f"columns={{{cols}}}, auto_detect=false, allow_quoted_nulls=false, null_padding={pad}, "
            f"strict_mode=true, encoding='utf-8')")


# --- SPSS ---------------------------------------------------------------------------------------

def sav_cell(v) -> str | None:
    if v is None:
        return None
    if isinstance(v, str):
        return None if v.strip() == "" else v
    if isinstance(v, float):
        if math.isnan(v):
            return None
        if v.is_integer() and abs(v) < 1e15:
            return str(int(v))
        return repr(v)
    if isinstance(v, int):
        return str(v)
    raise TypeError(f"unexpected .sav value {v!r} ({type(v).__name__})")


def _stage_sav(path: Path, out: Path) -> tuple[list[str], dict, int]:
    import pyreadstat

    writer, rows, header, meta = None, 0, None, None
    for chunk, meta in pyreadstat.read_file_in_chunks(pyreadstat.read_sav, str(path), chunksize=500_000,
                                                      output_format="dict"):
        if header is None:
            header = list(chunk.keys())
        arrays = [pa.array([sav_cell(v) for v in chunk[h]], pa.string()) for h in header]
        tbl = pa.Table.from_arrays(arrays, names=[f"c{i}" for i in range(len(header))])
        if writer is None:
            writer = pq.ParquetWriter(out, tbl.schema, compression="zstd")
        writer.write_table(tbl)
        rows += tbl.num_rows
    if writer is None:
        raise ValueError(f"{path.name}: no rows")
    writer.close()
    prof = {"encoding": meta.file_encoding, "variable_types": meta.original_variable_types}
    return header, prof, rows


# --- staging ------------------------------------------------------------------------------------

def reader_name(fmt: str) -> str:
    if fmt == "parquet":
        return f"pyarrow {pa.__version__}, cast to string"
    if fmt == "sav":
        return f"pyreadstat {version('pyreadstat')}, strings blank->null, numbers shortest repr"
    if fmt == "jsonl":
        return f"duckdb {duckdb.__version__}, json ->> as text"
    return f"duckdb {duckdb.__version__}, all varchar"


def stage(path: Path, work: Path, con: duckdb.DuckDBPyConnection | None = None) -> Staged:
    """Read `path` into `work/staged/<sha>/data.parquet`, reusing an earlier staging of the same file."""
    path = Path(path)
    st = path.stat()
    index_file = work / "staged" / "index.json"
    index = json.loads(index_file.read_text("utf-8")) if index_file.exists() else {}
    stamp = f"{path.resolve()}|{st.st_size}|{st.st_mtime_ns}"
    if stamp in index:
        meta_file = work / "staged" / index[stamp] / "meta.json"
        if meta_file.exists():
            m = json.loads(meta_file.read_text("utf-8"))
            m["path"] = Path(m["path"])
            if m["reader"] == reader_name(m["format"]):
                return Staged(**m)

    fmt, compression = detect_format(path)
    sha, nul, first_nul = scan_bytes(path)
    d = work / "staged" / sha[:16]
    d.mkdir(parents=True, exist_ok=True)
    out = d / "data.parquet"
    con = con or duckdb.connect()
    original, extra = path, {}
    if compression == "gzip":
        path = d / ("unpacked." + fmt)
        extra = {"compression": "gzip", "compressed_complete": gunzip(original, path)}
    elif compression == "7z":
        path = d / ("unpacked." + fmt)
        extra = {"compression": "7z", "member": un7z(original, path)}
    if compression and fmt == "csv":
        _, nul, first_nul = scan_bytes(path)
    if fmt == "csv":
        prof = csv_profile(path)
        header = _parse(prof["header_line"], prof["sep"])[0]
        if nul:
            # A file with NUL bytes is rejected by the checks; don't try to parse it.
            rows = -1
            pq.write_table(pa.table({f"c{i}": pa.array([], pa.string()) for i in range(len(header))}), out)
        else:
            con.sql(f"COPY (SELECT * FROM {read_csv_sql(path, prof, len(header))}) TO '{out}' "
                        f"(FORMAT parquet, COMPRESSION zstd)")
            rows = con.sql(f"SELECT count(*) FROM '{out}'").fetchall()[0][0]
    elif fmt == "parquet":
        schema = pq.read_schema(path)
        header = schema.names
        prof = {"columns": [{"name": n, "type": str(t)} for n, t in zip(schema.names, schema.types)]}
        rows = _stage_parquet(path, out)
    elif fmt == "jsonl":
        header, prof, rows = _stage_jsonl(con, path, out)
    else:
        header, prof, rows = _stage_sav(path, out)
    if compression:
        path.unlink()
        prof = extra | prof
    path = original
    s = Staged(path=out, file=path.name, bytes=st.st_size, sha256=sha, format=fmt, reader=reader_name(fmt),
               header=header, rows=rows, profile=prof, nul_bytes=nul, first_nul=first_nul)
    (d / "meta.json").write_text(json.dumps(s.meta(), ensure_ascii=False, indent=1), "utf-8")
    index[stamp] = sha[:16]
    index_file.write_text(json.dumps(index, indent=1), "utf-8")
    return s


def staged_rel(con: duckdb.DuckDBPyConnection, s: Staged) -> str:
    """SQL expression for the staged table."""
    return f"read_parquet('{str(s.path).replace(chr(39), chr(39) * 2)}')"

