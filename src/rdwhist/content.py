"""Content hash and file writers, on streams of Arrow record batches."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Iterator
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

BATCH = 200_000
FS, RS = "\x1f", "\x1e"


def _concat_bytes(arr: pa.Array) -> memoryview:
    """The concatenated values of a string array, without copying."""
    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks()
    if arr.type != pa.large_string():
        arr = arr.cast(pa.large_string())
    offsets = np.frombuffer(arr.buffers()[1], dtype=np.int64)
    start, end = int(offsets[arr.offset]), int(offsets[arr.offset + len(arr)])
    return memoryview(arr.buffers()[2]).cast("B")[start:end]


def query_batches(con: duckdb.DuckDBPyConnection, query: str) -> Iterator[pa.RecordBatch]:
    """The result of a query as Arrow record batches."""
    for batch in con.sql(query).to_arrow_reader(BATCH):
        if batch.num_rows:
            yield batch


def column_hash(arr: pa.Array | pa.ChunkedArray) -> bytes:
    """SHA-256(SHA-256(L) + SHA-256(D)) of a text column: L the byte length of each value as int64
    little-endian (-1 for null), D the values' UTF-8 bytes concatenated."""
    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks()
    nulls = np.asarray(arr.is_null())
    arr = pc.fill_null(arr.cast(pa.large_string()), "")
    off = np.frombuffer(arr.buffers()[1], dtype=np.int64)[arr.offset:arr.offset + len(arr) + 1]
    lengths = np.diff(off).astype("<i8")
    lengths[nulls] = -1
    data = memoryview(arr.buffers()[2] or b"").cast("B")[off[0]:off[-1]] if len(arr) else b""
    return hashlib.sha256(hashlib.sha256(lengths.tobytes()).digest() + hashlib.sha256(data).digest()).digest()


def content_hash(header: list[str], hashes: list[bytes]) -> str:
    """Hash of a table: its header names joined by 0x1f and ended by 0x1e, then the column hashes of
    the columns in header order, with the rows sorted by key."""
    return hashlib.sha256((FS.join(header) + RS).encode("utf-8") + b"".join(hashes)).hexdigest()


def _csv_field(arr: pa.Array, sep: str, quote_all_nonempty: bool) -> pa.Array:
    arr = arr.cast(pa.string())
    quoted = pc.binary_join_element_wise('"', pc.replace_substring(arr, '"', '""'), '"', "")
    if quote_all_nonempty:
        need = pc.is_valid(arr)
    else:
        special = pc.match_substring_regex(arr, "[" + re.escape(sep) + '"\n\r]')
        need = pc.or_(special, pc.equal(arr, ""))
    return pc.fill_null(pc.if_else(need, quoted, arr), "")


def write_csv(batches: Iterable[pa.RecordBatch], profile: dict, out: Path) -> int:
    """Write record batches as CSV with the profile of the source: BOM, header line, separator,
    quoting and line ending."""
    sep, eol = profile["sep"], profile["eol"]
    quote_all = profile.get("quoting") == "all_nonempty"
    n = 0
    with open(out, "wb") as f:
        if profile.get("bom"):
            f.write(b"\xef\xbb\xbf")
        f.write((profile["header_line"] + eol).encode("utf-8"))
        for batch in batches:
            cols = [_csv_field(batch.column(i), sep, quote_all) for i in range(batch.num_columns)]
            lines = pc.binary_join_element_wise(*cols, sep)
            f.write(_concat_bytes(pc.binary_join_element_wise(lines, eol, "")))
            n += batch.num_rows
    return n


def write_parquet(batches: Iterable[pa.RecordBatch], header: list[str], out: Path,
                  types: list[str] | None = None) -> int:
    """Write record batches as parquet with the original column names (all text)."""
    fields = [pa.field(h, pa.large_string() if types and types[i] == "large_string" else pa.string())
              for i, h in enumerate(header)]
    schema = pa.schema(fields)
    n = 0
    with pq.ParquetWriter(out, schema, compression="zstd") as writer:
        for batch in batches:
            arrays = [batch.column(i).cast(f.type) for i, f in enumerate(fields)]
            writer.write_batch(pa.RecordBatch.from_arrays(arrays, schema=schema))
            n += batch.num_rows
    return n
