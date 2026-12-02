"""The SQL macros in rdw.sql, checked against the generated source rows at every source date."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from test_store import B_COLS, V_COLS, build, make_sources

RDW_SQL = Path(__file__).parents[1] / "rdw.sql"
COLS = {"voertuigen": ["voertuigsoort", "merk", "zuinigheidslabel", "iets_nieuws"],
        "brandstof": ["brandstof_volgnummer", "emissiecode_omschrijving"]}


def connect(root: Path) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute(f"SET VARIABLE rdw_store = '{root.as_posix()}'")
    con.execute(RDW_SQL.read_text("utf-8"))
    return con


def observations(sources: list[dict], dataset: str) -> list[tuple[dict, dict]]:
    """Per source in date order: the source and {key: {canonical column: value}}."""
    canon = dict(V_COLS if dataset == "voertuigen" else B_COLS)
    nk = 1 if dataset == "voertuigen" else 2
    out = []
    for s in sorted(sources, key=lambda s: s["snapshot_date"]):
        cols = [canon.get(h) for h in s["header"][nk:]]
        out.append((s, {tuple(r[:nk]): {c: v for c, v in zip(cols, r[nk:]) if c in COLS[dataset]}
                        for r in s["rows"]}))
    return out


@pytest.mark.parametrize("dataset,seed", [("voertuigen", 11), ("voertuigen", 12), ("brandstof", 13)])
def test_macros(tmp_path, dataset, seed):
    sources = make_sources(tmp_path, dataset, 7, seed)
    build(tmp_path / "store", sources, list(range(len(sources)))[::-1])
    con = connect(tmp_path / "store")
    nk = 1 if dataset == "voertuigen" else 2
    keys = "kenteken" if nk == 1 else "kenteken, brandstof_omschrijving"
    obs = observations(sources, dataset)
    cols = COLS[dataset]

    for i, (s, _) in enumerate(obs):
        d = s["snapshot_date"]
        upto = obs[:i + 1]
        fulls = [j for j, (x, _) in enumerate(upto) if x["scope"] == "full"]
        if not fulls:
            assert con.sql(f"FROM rdw_fleet('{dataset}', '{d}')").fetchall() == []
            continue
        f = fulls[-1]
        alive = set(upto[f][1])
        for _, rows in upto[f + 1:]:
            alive |= {k for k in rows if not any(k in r for _, r in upto[:f])}
        seen = {k: max(x["snapshot_date"] for x, r in upto if k in r) for k in alive}
        fleet = {tuple(r[:nk]): (str(r[nk]), r[nk + 1]) for r in con.sql(
            f"SELECT {keys}, last_seen, inferred FROM rdw_fleet('{dataset}', '{d}')").fetchall()}
        assert fleet == {k: (seen[k], k not in upto[f][1]) for k in alive}, d

        cov = con.sql(f"SELECT source, role FROM rdw_coverage('{dataset}', '{d}')").fetchall()
        assert [r[1] for r in cov] == ["base"] + ["adds keys"] * (len(upto) - 1 - f)

        # the value of a column is the one in the newest source that has the key and the column
        ref = {}
        for _, rows in upto:
            for k, vals in rows.items():
                for c, v in vals.items():
                    ref[k + (c,)] = v
        # one row per alive key and column, null where no source had a value
        ref = {k + (c,): ref.get(k + (c,)) for k in alive for c in cols}
        rows = con.sql(f"SELECT {keys}, col, v FROM rdw_values('{dataset}', '{d}', {cols})").fetchall()
        got = {tuple(r[:-1]): r[-1] for r in rows}
        assert len(rows) == len(got) and got == ref, d

    # every change over the whole period, with the value before it
    ref, last = set(), {}
    for s, rows in obs:
        for k, vals in rows.items():
            for c, v in vals.items():
                if last.get(k + (c,)) != v:
                    ref.add(k + (c, s["snapshot_date"], last.get(k + (c,)), v))
                last[k + (c,)] = v
    got = set(con.sql(f"SELECT {keys}, col, snapshot_date::VARCHAR, before, after "
                      f"FROM rdw_changes('{dataset}', '1900-01-01', '2100-01-01', {cols})").fetchall())
    assert got == ref
    mid = obs[len(obs) // 2][0]["snapshot_date"]
    part = con.sql(f"SELECT count(*) FROM rdw_changes('{dataset}', '{mid}', '2100-01-01', {cols})").fetchall()[0][0]
    assert part == sum(r[nk + 1] > mid for r in ref)


@pytest.mark.parametrize("dataset,seed", [("voertuigen", 15), ("brandstof", 16)])
def test_vehicle(tmp_path, dataset, seed):
    build(tmp_path / "store", make_sources(tmp_path, dataset, 5, seed), list(range(5)))
    con = connect(tmp_path / "store")
    assert con.sql(f"SELECT count(*) FROM rdw_latest('{dataset}') "
                   f"WHERE key // {2 ** 32 if dataset == 'brandstof' else 1} <> rdw_key(lower(kenteken))"
                   ).fetchall() == [(0,)]
    cols = [r[0] for r in con.sql(f"SELECT DISTINCT col FROM rdw_events('{dataset}')").fetchall()]
    ks = "kenteken" if dataset == "voertuigen" else "kenteken, brandstof_omschrijving"
    for (k,) in con.sql(f"SELECT DISTINCT kenteken FROM rdw_latest('{dataset}')").fetchall():
        q = f"SELECT {ks}, col, source, before, after FROM "
        assert sorted(con.sql(q + f"rdw_vehicle('{dataset}', '{k}')").fetchall(), key=str) == sorted(
            con.sql(q + f"rdw_changes('{dataset}', '1900-01-01', '2100-01-01', {cols}) WHERE kenteken = '{k}'"
                    ).fetchall(), key=str), k


def test_parsing(tmp_path):
    """rdw_date and rdw_number on every notation the historical sources use."""
    build(tmp_path / "store", make_sources(tmp_path, "voertuigen", 1, 17), [0])
    con = connect(tmp_path / "store")
    dates = [("20241125", "2024-11-25"), ("12/05/2004", "2004-05-12"), ("2024-11-25", None), ("", None), (None, None)]
    for v, want in dates:
        got = con.execute("SELECT rdw_date(?)::VARCHAR", [v]).fetchall()[0][0]
        assert got == want, v
    numbers = [
        ("1476", "voertuigen-2026-09-28-api", 1476), ("5.8", "brandstof-2019-07-20", 5.8),
        ("5.123", "brandstof-2024-09-12", 5.123), ("1,476", "brandstof-2026-06-17", 1.476),
        ("2,320", "voertuigen-2019-07-20", 2320), ("120,500", "voertuigen-2019-07-20", 120500),
        ("0.01", "voertuigen-2019-07-20", 0.01), ("8.252", "voertuigen-2026-09-02", 8252),
        ("0,04", "voertuigen-2026-09-02", 0.04), ("1.968", "voertuigen-2017-11-30-sav", 1968),
        ("1.16", "voertuigen-2017-11-30-sav", 1160), ("99.6", "voertuigen-2017-11-30-sav", 99600),
        ("499", "voertuigen-2017-11-30-sav", 499), ("N.v.t.", "voertuigen-2024-09-12", None),
        (None, "voertuigen-2024-09-12", None),
    ]
    for v, source, want in numbers:
        assert con.execute("SELECT rdw_number(?, ?)", [v, source]).fetchall()[0][0] == want, (v, source)
