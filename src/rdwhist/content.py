"""Content hash and file writers, streamed from DuckDB queries in Arrow batches."""

from __future__ import annotations

import hashlib
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

BATCH = 200_000
FS, RS, NUL = "\x1f", "\x1e", "\x00"


def _concat_bytes(arr: pa.Array) -> memoryview:
    """The concatenated values of a string array, without copying."""
    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks()
    if arr.type != pa.large_string():
        arr = arr.cast(pa.large_string())
    offsets = np.frombuffer(arr.buffers()[1], dtype=np.int64)
    start, end = int(offsets[arr.offset]), int(offsets[arr.offset + len(arr)])
    return memoryview(arr.buffers()[2]).cast("B")[start:end]


def _batches(con: duckdb.DuckDBPyConnection, query: str):
    reader = con.sql(query).to_arrow_reader(BATCH)
    for batch in reader:
        if batch.num_rows:
            yield batch


def content_sha256(con: duckdb.DuckDBPyConnection, query: str, header: list[str]) -> tuple[str, int]:
    """Hash of a table in the fixed form: header, then rows (in query order), fields joined by \\x1f,
    rows ended by \\x1e, null written as \\x00. The query must yield the columns in header order."""
    h = hashlib.sha256()
    h.update((FS.join(header) + RS).encode("utf-8"))
    n = 0
    for batch in _batches(con, query):
        cols = [pc.fill_null(batch.column(i).cast(pa.string()), NUL) for i in range(batch.num_columns)]
        rows = pc.binary_join_element_wise(*cols, FS)
        h.update(_concat_bytes(pc.binary_join_element_wise(rows, RS, "")))
        n += batch.num_rows
    return h.hexdigest(), n


def _csv_field(arr: pa.Array, sep: str, quote_all_nonempty: bool) -> pa.Array:
    arr = arr.cast(pa.string())
    quoted = pc.binary_join_element_wise('"', pc.replace_substring(arr, '"', '""'), '"', "")
    if quote_all_nonempty:
        need = pc.is_valid(arr)
    else:
        special = pc.match_substring_regex(arr, "[" + "".join({sep, '"', "\n", "\r"}) + "]")
        need = pc.or_(special, pc.equal(arr, ""))
    out = pc.if_else(need, quoted, arr)
    return pc.fill_null(out, "")


def write_csv(con: duckdb.DuckDBPyConnection, query: str, profile: dict, out: Path) -> int:
    """Write a query result as CSV with the profile of the source: BOM, header line, separator,
    quoting and line ending. Rows are written in query order."""
    sep, eol = profile["sep"], profile["eol"]
    quote_all = profile.get("quoting") == "all_nonempty"
    n = 0
    with open(out, "wb") as f:
        if profile.get("bom"):
            f.write(b"\xef\xbb\xbf")
        f.write((profile["header_line"] + eol).encode("utf-8"))
        for batch in _batches(con, query):
            cols = [_csv_field(batch.column(i), sep, quote_all) for i in range(batch.num_columns)]
            lines = pc.binary_join_element_wise(*cols, sep)
            lines = pc.binary_join_element_wise(lines, pa.scalar(eol), "")
            f.write(_concat_bytes(lines))
            n += batch.num_rows
    return n


def write_parquet(con: duckdb.DuckDBPyConnection, query: str, header: list[str], out: Path,
                  types: list[str] | None = None) -> int:
    """Write a query result as parquet with the original column names (all text)."""
    writer, n = None, 0
    for batch in _batches(con, query):
        arrays = []
        for i in range(batch.num_columns):
            t = pa.large_string() if types and types[i] == "large_string" else pa.string()
            arrays.append(batch.column(i).cast(t))
        tbl = pa.Table.from_arrays(arrays, names=header)
        if writer is None:
            writer = pq.ParquetWriter(out, tbl.schema, compression="zstd")
        writer.write_table(tbl)
        n += tbl.num_rows
    if writer is None:
        fields = [pa.field(h, pa.large_string() if types and types[i] == "large_string" else pa.string())
                  for i, h in enumerate(header)]
        pq.write_table(pa.schema(fields).empty_table(), out)
    else:
        writer.close()
    return n
