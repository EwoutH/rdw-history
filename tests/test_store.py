"""Encoder and decoder: lossless rebuilds, order independence, middle inserts, rollback."""

from __future__ import annotations

import datetime as dt
import itertools
import json
import random
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from rdwhist.checks import CheckError
from rdwhist.columns import KEYS, canonical
from rdwhist.content import column_hash
from rdwhist.readers import serialize_fields
from rdwhist.store import Store, StoreError, fuel_code, kenteken_codes, kentekens

API = "https://opendata.rdw.nl/resource/3huj-srit.json"
# (display header, canonical name) pool for voertuigen; some sources use the old header names
V_COLS = [
    ("Voertuigsoort", "voertuigsoort"),
    ("Merk", "merk"),
    ("Datum eerste afgifte Nederland", "datum_eerste_tenaamstelling_in_nederland"),
    ("Datum eerste tenaamstelling in Nederland", "datum_eerste_tenaamstelling_in_nederland"),
    ("Vervaldatum APK", "vervaldatum_apk"),
    ("Vervaldatum APK DT", "vervaldatum_apk_dt"),
    ("Datum tenaamstelling", "datum_tenaamstelling"),
    ("Zuinigheidslabel", "zuinigheidslabel"),
    ("Iets nieuws", "iets_nieuws"),
    ("API Gekentekende_voertuigen_assen", "api_gekentekende_voertuigen_assen"),
]
B_COLS = [
    ("Brandstof volgnummer", "brandstof_volgnummer"),
    ("Emissieklasse", "emissiecode_omschrijving"),
    ("Brandstof verbruik gecombineerd wltp", "brandstof_verbruik_gecombineerd_wltp"),
]
PROFILES = [
    {"bom": True, "eol": "\n", "sep": ",", "quoting": "minimal"},
    {"bom": False, "eol": "\r\n", "sep": ",", "quoting": "minimal"},
    {"bom": False, "eol": "\n", "sep": ";", "quoting": "all_nonempty"},
]


def _date(rng: random.Random) -> str:
    d = dt.date(2000, 1, 1) + dt.timedelta(days=rng.randrange(9000))
    return d.strftime("%Y%m%d")


def make_sources(tmp: Path, dataset: str, n: int, seed: int) -> list[dict]:
    """Random sources of one dataset: keys come and go, values change, columns are added and
    retired, some sources are partial. Rows are written sorted by key."""
    rng = random.Random(seed)
    plates = sorted({"".join(rng.choice("0123456789ABCDFGHJKL") for _ in range(6)) for _ in range(40)})
    if dataset == "brandstof":
        fuels = ["Benzine", "Diesel", "Elektriciteit", None]
        universe = sorted({(p, f) for p in plates for f in rng.sample(fuels, rng.randint(1, 2))},
                          key=lambda k: (k[0], (k[1] is not None, k[1] or "")))
        pool = B_COLS
    else:
        universe = [(p,) for p in plates]
        pool = V_COLS
    state = {k: {} for k in universe}
    out = []
    for i in range(n):
        date = (dt.date(2017, 1, 1) + dt.timedelta(days=200 * i + rng.choice([0, 0, 50]))).isoformat()
        full = rng.random() < 0.6
        keys = [k for k in universe if rng.random() < (0.85 if full else 0.3)]
        names = [h for h in pool if rng.random() < 0.7]
        canon_seen, cols = set(), []
        for h, c in names:
            if c not in canon_seen:
                canon_seen.add(c)
                cols.append((h, c))
        if dataset == "voertuigen":
            header = ["Kenteken"] + [h for h, _ in cols]
        else:
            header = ["Kenteken", "Brandstof omschrijving"] + [h for h, _ in cols]
        rows = []
        for k in keys:
            st = state[k]
            row = list(k)
            for h, c in cols:
                if c == "vervaldatum_apk_dt":
                    continue
                if c not in st or rng.random() < 0.3:
                    st[c] = rng.choice([None, "", "x", "y", "Ja", "Nee", "1,5", 'a "q"', " sp ", _date(rng)]) \
                        if c != "api_gekentekende_voertuigen_assen" else rng.choice([API] * 8 + [None, "other"])
                row.append(st[c])
            # the _dt column follows its date column, with a few exceptions
            vals = dict(zip([c for _, c in cols if c != "vervaldatum_apk_dt"], row[len(k):]))
            full_row = list(k)
            for h, c in cols:
                if c == "vervaldatum_apk_dt":
                    base = vals.get("vervaldatum_apk")
                    v = None
                    if base and base.isdigit() and len(base) == 8:
                        d = dt.datetime.strptime(base, "%Y%m%d")
                        v = d.strftime("%m/%d/%Y 12:00:00 AM")
                    if rng.random() < 0.1:
                        v = rng.choice([None, "rommel"])
                    full_row.append(v)
                else:
                    full_row.append(vals[c])
            rows.append(full_row)
        fmt = rng.choice(["csv", "csv", "csv", "parquet"])
        f = tmp / f"{dataset}_{i}.{fmt}"
        if fmt == "csv":
            prof = rng.choice(PROFILES)
            text = serialize_fields(header, prof["sep"], prof["quoting"] == "all_nonempty") + prof["eol"]
            text += "".join(serialize_fields(r, prof["sep"], prof["quoting"] == "all_nonempty") + prof["eol"]
                            for r in rows)
            f.write_bytes((b"\xef\xbb\xbf" if prof["bom"] else b"") + text.encode("utf-8"))
        else:
            pq.write_table(pa.table({h: pa.array([r[j] for r in rows], pa.string())
                                     for j, h in enumerate(header)}), f)
        out.append({"path": f, "dataset": dataset, "snapshot_date": date, "tag": f"s{i}",
                    "scope": "full" if full else "subset: random", "header": header, "rows": rows})
    return out


def build(root: Path, sources: list[dict], order: list[int], **kw) -> Store:
    st = Store(root, **kw)
    for i in order:
        s = sources[i]
        st.add(s["path"], s["dataset"], tag=s.get("tag"), scope=s["scope"], snapshot_date=s["snapshot_date"])
    return st


def store_bytes(st: Store) -> dict:
    """Every store file's bytes: keys don't depend on insertion order, so neither do the files."""
    return {str(p.relative_to(st.root)): p.read_bytes() for p in st.files()}


def store_events(st: Store, ds: str) -> set:
    """Cell events as (source id, key columns, col, v), with the keys read back through latest."""
    lat = pq.read_table(st._latest(ds))
    keys = dict(zip(lat.column("key").to_pylist(), zip(*(lat.column(k).to_pylist() for k in KEYS[ds]))))
    out = set()
    for s in st.sources(ds):
        t = pq.read_table(st._events(ds, s["id"]))
        for c, k, v in zip(*(t.column(x).to_pylist() for x in ("col", "key", "v"))):
            if c != "@in":
                out.add((s["id"], keys[k], c, v))
    return out


def reference_events(sources: list[dict], derived: dict[str, dict]) -> set:
    """Events straight from the definition, in pure Python. `derived` maps source ids to the
    columns the store derives by rule (those are not events)."""
    srcs = sorted(sources, key=lambda s: (s["snapshot_date"], f"{s['dataset']}-{s['snapshot_date']}-{s['tag']}"))
    last: dict = {}
    events = set()
    for s in srcs:
        ds = s["dataset"]
        sid = f"{ds}-{s['snapshot_date']}-{s['tag']}"
        nk = len(KEYS[ds])
        canon = [canonical(ds, h) for h in s["header"]]
        for row in s["rows"]:
            k = tuple(row[:nk])
            for c, v in zip(canon[nk:], row[nk:]):
                if c in derived[sid]:
                    continue
                if last.get((k, c)) != v:
                    events.add((sid, k, c, v))
                last[(k, c)] = v
    return events


@pytest.mark.parametrize("dataset,seed", [("voertuigen", 1), ("voertuigen", 2), ("brandstof", 3)])
def test_roundtrip_and_reference(tmp_path, dataset, seed):
    sources = make_sources(tmp_path, dataset, 6, seed)
    st = build(tmp_path / "store", sources, list(range(len(sources))))
    for s in st.sources(dataset):
        r = st.verify(s["id"])
        assert r["content_ok"], s["id"]
        assert r["file_identical"] or s["format"] == "parquet", s["id"]
    assert store_events(st, dataset) == reference_events(sources, {s["id"]: s["derived"] for s in st.log()})
    assert any(s["derived"] for s in st.log()) or dataset == "brandstof"


@pytest.mark.parametrize("seed", [4, 5])
def test_order_independence(tmp_path, seed):
    sources = make_sources(tmp_path, "voertuigen", 5, seed) + make_sources(tmp_path / "..", "brandstof", 3, seed)
    n = len(sources)
    ref = store_bytes(build(tmp_path / "ref", sources, list(range(n))))
    rng = random.Random(seed)
    orders = [list(reversed(range(n)))] + [rng.sample(range(n), n) for _ in range(3)]
    for j, order in enumerate(orders):
        st = build(tmp_path / f"s{j}", sources, order)
        assert store_bytes(st) == ref, order
        for s in st.log():
            assert st.content_hash(s["id"]) == s["content_hash"]


def test_every_middle_position(tmp_path):
    sources = make_sources(tmp_path, "voertuigen", 4, 7)
    ref = store_bytes(build(tmp_path / "ref", sources, [0, 1, 2, 3]))
    for j, perm in enumerate(itertools.permutations(range(4))):
        if j % 3:
            continue
        assert store_bytes(build(tmp_path / f"p{j}", sources, list(perm))) == ref, perm


def test_sample_store(tmp_path):
    sources = make_sources(tmp_path, "voertuigen", 3, 8)
    st = build(tmp_path / "store", sources, [2, 0, 1], sample=3)
    for s in st.log():
        assert s["sample"]["modulus"] == 3 and s["sample"]["rows"] < s["rows"]
        assert st.verify(s["id"])["content_ok"]
    with pytest.raises(StoreError, match="sample"):
        Store(tmp_path / "store", sample=5)


def test_rejected_source_leaves_store_unchanged(tmp_path, fixtures):
    sources = make_sources(tmp_path, "voertuigen", 2, 9)
    st = build(tmp_path / "store", sources, [0, 1])
    before = {p: p.read_bytes() for p in st.files()}
    with pytest.raises(CheckError, match="NUL"):
        st.add(fixtures / "nul.csv", "voertuigen", snapshot_date="2030-01-01")
    with pytest.raises(StoreError, match="already"):
        st.add(sources[0]["path"], "voertuigen", tag="again", snapshot_date="2030-01-01")
    # a failure in the middle of encoding rolls back
    orig = st._assemble_latest
    st._assemble_latest = lambda *a: (_ for _ in ()).throw(RuntimeError("boom"))
    for date in ("2018-01-01", "2030-01-01"):  # a middle insert and the newest source
        with pytest.raises(RuntimeError):
            st.add(fixtures / "bom_lf.csv", "voertuigen", snapshot_date=date)
    st._assemble_latest = orig
    assert {p: p.read_bytes() for p in st.files()} == before


def test_latest_and_alive(tmp_path):
    def write(name, rows):
        p = tmp_path / name
        p.write_text("Kenteken,Merk\n" + "".join(f"{k},{m}\n" for k, m in rows), "utf-8")
        return p
    st = Store(tmp_path / "store")
    st.add(write("a.csv", [("AA", "x"), ("BB", "y")]), "voertuigen", snapshot_date="2020-01-01")
    st.add(write("b.csv", [("AA", "x2"), ("CC", "z")]), "voertuigen", snapshot_date="2021-01-01")
    st.add(write("c.csv", [("DD", "w"), ("BB", "y3")]), "voertuigen", snapshot_date="2022-01-01",
           scope="subset: test")
    st.add(write("d.csv", [("AA", "x0")]), "voertuigen", snapshot_date="2019-01-01", tag="old",
           scope="subset: test")
    rows = {r[0]: r[1:] for r in st.con.sql(
        f"SELECT kenteken, merk, last_seen::VARCHAR, alive FROM '{st._latest('voertuigen')}'").fetchall()}
    assert rows == {
        "AA": ("x2", "2021-01-01", True),
        "BB": ("y3", "2022-01-01", False),  # not in the latest full source; only seen before it
        "CC": ("z", "2021-01-01", True),
        "DD": ("w", "2022-01-01", True),  # first seen in a partial source after the latest full one
    }


def test_repeated_brandstof_key(tmp_path):
    """(kenteken, omschrijving) repeats under different volgnummers in the 2019 and 2020 files."""
    head = "Kenteken,Brandstof volgnummer,Brandstof omschrijving,Emissieklasse\n"
    a = tmp_path / "a.csv"
    a.write_text(head + "ZF557V,1,Benzine,Euro 4\nZF557V,2,LPG,\nZF557V,3,LPG,x\nZZ11ZZ,1,,\n", "utf-8")
    b = tmp_path / "b.csv"
    b.write_text(head + "ZF557V,1,Benzine,4\nZF557V,2,LPG,y\nZZ11ZZ,1,,5\n", "utf-8")
    c = tmp_path / "c.csv"
    c.write_text("Kenteken,Brandstof omschrijving\nZF557V,Benzine\nZF557V,LPG\nZF557V,LPG\n", "utf-8")
    srcs = [{"path": p, "dataset": "brandstof", "snapshot_date": d, "tag": None, "scope": "full"}
            for p, d in [(a, "2019-07-20"), (b, "2020-01-26"), (c, "2021-01-01")]]
    ref = None
    for j, order in enumerate([[0, 1, 2], [2, 1, 0], [1, 2, 0]]):
        st = build(tmp_path / f"s{j}", srcs, order)
        for s in st.log():
            assert st.verify(s["id"])["content_ok"], s["id"]
        assert any("occur more than once" in n for n in st.source("brandstof-2019-07-20")["notes"])
        cs = store_bytes(st)
        assert ref is None or cs == ref
        ref = cs
    rows = st.con.sql(f"SELECT kenteken, brandstof_omschrijving, occurrence, brandstof_volgnummer "
                      f"FROM '{st._latest('brandstof')}' ORDER BY ALL").fetchall()
    assert ("ZF557V", "LPG", 2, "3") in rows


def test_jsonl_source_with_key_map(tmp_path):
    """A SODA JSON source with the uploader's short keys, between two CSV sources."""
    a = tmp_path / "a.csv"
    a.write_text("Kenteken,Merk,Datum tenaamstelling,Vermogen massarijklaar\n01AB23,KIA,20250101,0.1\n"
                 "02CD34,OPEL,20250102,0\n", "utf-8")
    j = tmp_path / "j.jsonl"
    j.write_text('{"i":"row-1","u":"2026-09-01T00:00:00.000Z","k":"01AB23","m":"KIA","d":"20260927","M":"0.10",'
                 '"S":"2026-09-27T00:00:00.000"}\n{"i":"row-2","k":"02CD34","d":"20250102","M":"0.00"}\n', "utf-8")
    c = tmp_path / "c.csv"
    c.write_text("Kenteken,Merk,Datum tenaamstelling\n01AB23,KIA,20260930\n", "utf-8")
    for order in ([a, j, c], [c, a, j]):
        st = Store(tmp_path / f"s{order[0].stem}")
        for p in order:
            kw = {"key_map": "hf_flexan", "drop": ["i"]} if p == j else {}
            st.add(p, "voertuigen", download_date={"a": "2025-01-03", "j": "2026-09-29", "c": "2026-10-01"}[p.stem],
                   scope="full" if p != c else "subset: test", **kw)
        js = st.source("voertuigen-2026-09-27")
        assert js["dropped_columns"] == ["i"]  # soda_id: one random string per row
        assert {x["header"]: x["col"] for x in js["columns"]} == {
            "u": "soda_updated_at", "k": "kenteken", "m": "merk", "d": "datum_tenaamstelling",
            "M": "vermogen_massarijklaar", "S": "datum_tenaamstelling_dt"}
        assert js["derived"]["datum_tenaamstelling_dt"]["format"] == "%Y-%m-%dT%H:%M:%S.000"
        for s in st.log():
            assert st.verify(s["id"])["content_ok"], s["id"]


def test_kenteken_codes():
    plates = ["0", "00", "000000", "09", "0A", "A", "AA", "AA0000", "AB", "ZZZZZZ", "Z", "12AB34", "1"]
    codes = kenteken_codes(pa.array(plates))
    assert [plates[i] for i in codes.argsort()] == sorted(plates)  # the same order as the strings
    assert kentekens(codes).to_pylist() == plates
    assert codes.max() < 2**32
    for bad in ["", "AAAAAAA", "ab1234", "AB-123", None]:
        with pytest.raises(ValueError):
            kenteken_codes(pa.array(["AA", bad]))


def test_fuel_code_and_column_hash():
    assert fuel_code(None) == 0 and 0 < fuel_code("Benzine") < 2**24
    assert fuel_code("Benzine") != fuel_code("Diesel")
    # null, empty string and a value with the separator bytes all hash differently
    hs = {column_hash(pa.array(x, pa.string())) for x in ([None], [""], ["a"], ["a", None], ["a", ""], [None, "a"])}
    assert len(hs) == 6


def test_brandstof_keys_many_fuels(tmp_path):
    """Every (kenteken, omschrijving) pair of a large source is its own key, with occurrence 1."""
    rng = random.Random(10)
    fuels = ["Benzine", "Diesel", "Elektriciteit", "LPG", "CNG", "Alcohol", "LNG", "Waterstof"]
    pairs = sorted({("".join(rng.choice("0123456789BDFGHJKLNPRSTVXZ") for _ in range(6)), rng.choice(fuels))
                    for _ in range(20000)})
    p = tmp_path / "b.csv"
    p.write_text("Kenteken,Brandstof omschrijving\n" + "".join(f"{k},{f}\n" for k, f in pairs), "utf-8")
    st = Store(tmp_path / "store")
    st.add(p, "brandstof", snapshot_date="2020-01-01")
    occ = pq.read_table(st._latest("brandstof"), columns=["occurrence"]).column(0)
    assert len(occ) == len(pairs) and set(occ.to_pylist()) == {1}


def test_newest_check_catches_bad_events(tmp_path):
    """The check of a newest source reads its events back: one lost event fails the add."""
    sources = make_sources(tmp_path, "voertuigen", 3, 11)
    st = build(tmp_path / "store", sources, [0, 1])
    before = {p: p.read_bytes() for p in st.files()}
    orig = st._col_events

    def lossy(ds, sid, c):
        k, v = orig(ds, sid, c)
        return (k[1:], v.slice(1)) if sid == st.log()[-1]["id"] and c != "@in" and len(k) else (k, v)
    st._col_events = lossy
    with pytest.raises(StoreError, match="does not decode"):
        st.add(sources[2]["path"], "voertuigen", tag="s2", scope=sources[2]["scope"],
               snapshot_date=sources[2]["snapshot_date"])
    assert {p: p.read_bytes() for p in st.files()} == before


def test_latest_has_stored_columns_only(tmp_path):
    """latest holds the stored columns, from the newest source that stores the column and has the key.
    A column every source derives (api_*) is not in it; a column some source stores is, with the
    stored values only."""
    head = "Kenteken,Vervaldatum APK,Vervaldatum APK DT,API Gekentekende_voertuigen_assen\n"
    a = tmp_path / "a.csv"  # the _dt column doesn't follow its rule here, so it is stored
    a.write_text(head + f"01AB23,20200101,rommel,{API}\n02CD34,20200202,rommel,{API}\n", "utf-8")
    b = tmp_path / "b.csv"  # here it does, so it is derived
    b.write_text(head + f"01AB23,20210101,01/01/2021 12:00:00 AM,{API}\n", "utf-8")
    srcs = [{"path": a, "dataset": "voertuigen", "snapshot_date": "2020-03-01", "tag": None, "scope": "full"},
            {"path": b, "dataset": "voertuigen", "snapshot_date": "2021-03-01", "tag": None, "scope": "full"}]
    for j, order in enumerate([[0, 1], [1, 0]]):
        st = build(tmp_path / f"s{j}", srcs, order)
        assert "vervaldatum_apk_dt" in st.source("voertuigen-2021-03-01")["derived"]
        assert "vervaldatum_apk_dt" not in st.source("voertuigen-2020-03-01")["derived"]
        lp = st._latest("voertuigen")
        assert "api_gekentekende_voertuigen_assen" not in pq.read_schema(lp).names
        rows = {r[0]: r[1:] for r in st.con.sql(
            f"SELECT kenteken, vervaldatum_apk, vervaldatum_apk_dt FROM '{lp}'").fetchall()}
        assert rows == {"01AB23": ("20210101", "rommel"), "02CD34": ("20200202", "rommel")}, order
        for s in st.log():
            assert st.verify(s["id"])["content_ok"], s["id"]


def test_empty_source(tmp_path):
    e = tmp_path / "e.csv"
    e.write_text("Kenteken,Merk\n", "utf-8")
    f = tmp_path / "f.csv"
    f.write_text("Kenteken,Merk\n01AB23,KIA\n", "utf-8")
    st = Store(tmp_path / "store")
    st.add(e, "voertuigen", snapshot_date="2020-01-01")
    st.add(f, "voertuigen", snapshot_date="2021-01-01")
    for s in st.log():
        assert st.verify(s["id"])["content_ok"], s["id"]


def test_dropped_csv_column_rebuilds(tmp_path):
    f = tmp_path / "f.csv"
    f.write_text("Kenteken,Merk,Datum tenaamstelling\n01AB23,KIA,20210101\n02CD34,,20210102\n", "utf-8")
    st = Store(tmp_path / "store")
    sid = st.add(f, "voertuigen", snapshot_date="2021-01-02", drop=["Merk"])["id"]
    out = st.rebuild(sid, tmp_path / "out.csv")
    assert out.read_text("utf-8") == "Kenteken,Datum tenaamstelling\n01AB23,20210101\n02CD34,20210102\n"
    r = st.verify(sid)
    assert r["content_ok"] and not r["file_identical"]


def test_manifest(tmp_path):
    sources = make_sources(tmp_path, "voertuigen", 2, 14)
    st = build(tmp_path / "store", sources, [0, 1])
    m = json.loads(st.write_manifest().read_text("utf-8"))
    assert [f["name"] for f in m["files"]] == [p.name for p in st.files()]
    assert all(f["bytes"] == (st.root / f["name"]).stat().st_size for f in m["files"])
    assert "manifest.json" not in [f["name"] for f in m["files"]]
