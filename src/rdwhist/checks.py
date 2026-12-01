"""Checks a staged source must pass before it is added."""

from __future__ import annotations

from collections import Counter

import duckdb

from .columns import KEYS, canonical, is_known
from .readers import Staged, staged_rel

MAX_SHORTFALL = 0.005  # a full source may be at most 0.5% below the API row count


class CheckError(Exception):
    def __init__(self, file: str, problems: list[str]):
        self.problems = problems
        super().__init__(f"{file}: " + "; ".join(problems))


def check(con: duckdb.DuckDBPyConnection, s: Staged, dataset: str, scope: str,
          api_rows: int | None = None, key_map: dict[str, str] | None = None,
          drop: list[str] | None = None) -> list[str]:
    """Raise CheckError if the source fails a check; return notes (unknown columns and the like)."""
    problems, notes = [], []
    if s.format == "csv" and s.nul_bytes:
        problems.append(f"{s.nul_bytes:,} NUL bytes, the first at offset {s.first_nul:,}")
        raise CheckError(s.file, problems)

    # dropped columns are not stored, so not checked either
    km, drop = key_map or {}, set(drop or ())
    canon = [None if h in drop else canonical(dataset, km.get(h, h)) for h in s.header]
    dup = [c for c, n in Counter(canon).items() if n > 1 and c is not None]
    if dup:
        problems.append(f"headers map to the same column: {dup}")
    missing = [k for k in KEYS[dataset] if k not in canon]
    if missing:
        problems.append(f"key column(s) {missing} not in the header")
    unknown = [h for h, c in zip(s.header, canon) if c is not None and not is_known(dataset, c)]
    kept = sum(c is not None for c in canon)
    if len(unknown) * 2 > kept:
        problems.append(f"header doesn't match dataset {dataset}: {len(unknown)} of {kept} unknown")
    elif unknown:
        notes.append(f"unknown columns, stored under their own name: {unknown}")

    prof = s.profile
    if prof.get("compressed_complete") is False and not scope.startswith("truncated"):
        problems.append("the compressed file ends early; register the source with scope 'truncated: ...'")
    if s.format == "csv" and not prof.get("trailing_eol", True) and not scope.startswith("truncated"):
        problems.append(f"the last line is cut off ({prof['last_row_fields']} of {len(s.header)} fields); "
                        "register the source with scope 'truncated: ...' if that is known")
    if scope == "full" and api_rows is not None and s.rows < api_rows * (1 - MAX_SHORTFALL):
        problems.append(f"{s.rows:,} rows, more than {MAX_SHORTFALL:.1%} below the API count {api_rows:,}")
    if problems:
        raise CheckError(s.file, problems)

    rel = staged_rel(con, s)
    kcols = [f"c{canon.index(k)}" for k in KEYS[dataset]]
    nulls = con.sql(f"SELECT count(*) FROM {rel} WHERE {kcols[0]} IS NULL").fetchall()[0][0]
    if nulls:
        problems.append(f"{nulls:,} rows without kenteken")
    dups = con.sql(f"SELECT count(*) FROM (SELECT 1 FROM {rel} GROUP BY {', '.join(kcols)} "
                   f"HAVING count(*) > 1)").fetchall()[0][0]
    if dups and len(kcols) == 1:
        problems.append(f"key {KEYS[dataset]} not unique: {dups:,} duplicated keys")
    elif dups:
        notes.append(f"{dups:,} values of {KEYS[dataset]} occur more than once; told apart by `occurrence` "
                     "(volgnummer order)")
    if problems:
        raise CheckError(s.file, problems)
    return notes
