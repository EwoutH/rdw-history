"""Derived columns: `*_dt` columns are their 8-digit date column in another notation, `api_*` columns are
a constant URL. Neither is stored as events. A rule is recorded per source; cells where it doesn't
hold are stored as exceptions.
"""

from __future__ import annotations

import duckdb

# Notations of the `*_dt` columns seen so far, as DuckDB strftime formats.
DT_FORMATS = [
    "%m/%d/%Y %I:%M:%S %p",  # CSV export 2022-2025: 08/16/2022 12:00:00 AM
    "%Y %b %d %I:%M:%S %p",  # CSV export 2026: 2026 May 31 12:00:00 AM
    "%Y-%m-%dT%H:%M:%S.000",  # SODA JSON: 2021-11-30T00:00:00.000
    "%Y-%m-%d",
    "%d/%m/%Y",
]
SAMPLE = 5000
MIN_SHARE = 0.5


def q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def lit(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def rule_sql(rule: dict, cols: dict[str, str]) -> str:
    """SQL expression that generates a derived column; `cols` maps canonical names to SQL columns."""
    if rule["rule"] == "date_dt":
        return f"strftime(try_strptime({cols[rule['from']]}, '%Y%m%d'), {lit(rule['format'])})"
    if rule["rule"] == "constant":
        return lit(rule["value"])
    raise ValueError(f"unknown rule {rule['rule']}")


def detect(con: duckdb.DuckDBPyConnection, rel: str, cols: dict[str, str], rows: int) -> dict[str, dict]:
    """Rules for the derived columns of a source.

    `rel` is a SQL relation, `cols` maps canonical column names to its SQL columns. A `*_dt` column
    gets a rule if its date column is in the source and one notation matches more than half of a
    sample of rows where both are filled. An `api_*` column gets a rule if one value fills at least
    half the rows.
    """
    rules: dict[str, dict] = {}
    for c, sc in cols.items():
        if c.endswith("_dt") and c[:-3] in cols:
            base = cols[c[:-3]]
            checks = ", ".join(
                f"count(*) FILTER (WHERE strftime(try_strptime({base}, '%Y%m%d'), {lit(f)}) = {sc})"
                for f in DT_FORMATS)
            sample = (f"(SELECT {base}, {sc} FROM {rel} WHERE {base} IS NOT NULL AND {sc} IS NOT NULL "
                      f"LIMIT {SAMPLE})")
            res = con.sql(f"SELECT count(*), {checks} FROM {sample}").fetchall()[0]
            n, hits = res[0], res[1:]
            if n == 0:
                continue
            best = max(range(len(DT_FORMATS)), key=lambda i: hits[i])
            if hits[best] > MIN_SHARE * n:
                rules[c] = {"rule": "date_dt", "from": c[:-3], "format": DT_FORMATS[best]}
        elif c.startswith("api_"):
            r = con.sql(f"SELECT {sc}, count(*) AS n FROM {rel} WHERE {sc} IS NOT NULL GROUP BY 1 "
                            f"ORDER BY n DESC, 1 LIMIT 1").fetchall()
            r = r[0] if r else None
            if r and r[1] * 2 >= rows:
                rules[c] = {"rule": "constant", "value": r[0]}
    return rules
