"""Readers, profiles, checks and derived-column rules on fixtures for every format variant."""

from __future__ import annotations

import hashlib
import struct

import pyarrow as pa
import pytest
from conftest import API, CSV_FIXTURES, SAV_ROWS

from rdwhist.checks import CheckError, check
from rdwhist.columns import canonical
from rdwhist.content import column_hash, content_hash, query_batches, write_csv
from rdwhist.derived import detect
from rdwhist.readers import _parse, sav_cell, stage, staged_rel


def cells(con, s):
    return [list(r) for r in con.sql(f"SELECT * FROM {staged_rel(con, s)}").fetchall()]


def sorted_query(con, s, keys=("c0",)):
    return f"SELECT * FROM {staged_rel(con, s)} ORDER BY {', '.join(k + ' NULLS FIRST' for k in keys)}"


def test_parse_distinguishes_null_and_empty():
    assert _parse('a,,"",x\r\n"q""x",b\n', ",") == [["a", None, "", "x"], ['q"x', "b"]]
    assert _parse("a;b;", ";") == [["a", "b", None]]
    with pytest.raises(ValueError):
        _parse('"open', ",")


def test_bom_lf(con, fixtures, tmp_path):
    s = stage(fixtures / "bom_lf.csv", tmp_path / "work", con)
    assert s.profile | {"header_line": None} == {
        "bom": True, "eol": "\n", "sep": ",", "quote": '"', "quoting": "minimal", "header_line": None,
        "trailing_eol": True, "last_row_fields": None}
    assert s.header[0] == "Kenteken" and s.rows == 3
    assert cells(con, s)[0] == ["01AB23", "Personenauto", "VOLKSWAGEN", "POLO; 55 KW", "1,968", "20190712",
                                "20050310"]
    assert cells(con, s)[1][-1] is None
    assert cells(con, s)[2][2] == " OPEL "  # whitespace is kept
    assert canonical("voertuigen", s.header[6]) == "datum_eerste_tenaamstelling_in_nederland"


@pytest.mark.parametrize("name", ["bom_lf.csv", "crlf.csv", "semicolon.csv", "brandstof.csv"])
def test_rebuild_is_byte_identical(con, fixtures, tmp_path, name):
    s = stage(fixtures / name, tmp_path / "work", con)
    out = tmp_path / ("out_" + name)
    keys = ("c0", "c2") if name == "brandstof.csv" else ("c0",)
    write_csv(query_batches(con, sorted_query(con, s, keys)), s.profile, out)
    assert out.read_bytes() == CSV_FIXTURES[name]
    assert hashlib.sha256(out.read_bytes()).hexdigest() == s.sha256


def test_semicolon_quoted(con, fixtures, tmp_path):
    s = stage(fixtures / "semicolon.csv", tmp_path / "work", con)
    assert (s.profile["sep"], s.profile["quoting"]) == (";", "all_nonempty")
    rows = cells(con, s)
    assert rows[0][2:4] == ["8.013", "0,04"] and rows[0][6] is None
    assert rows[2][4:6] == ["", ""]  # "" is the empty string, not null


def test_truncated(con, fixtures, tmp_path):
    s = stage(fixtures / "truncated.csv", tmp_path / "work", con)
    assert s.profile["trailing_eol"] is False and s.profile["last_row_fields"] == 3
    assert s.profile["eol"] == "\r\n"
    assert cells(con, s)[-1] == ["03EF45", "Personenauto", "VOLKS", None]
    with pytest.raises(CheckError, match="cut off"):
        check(con, s, "voertuigen", "full")
    check(con, s, "voertuigen", "truncated: test")


def test_parquet(con, fixtures, tmp_path):
    s = stage(fixtures / "source.parquet", tmp_path / "work", con)
    assert s.format == "parquet" and s.header == ["Kenteken", "Merk", "Datum tenaamstelling"]
    assert cells(con, s) == [["01AB23", "KIA", "20261014"], ["02CD34", None, "20250101"]]


def test_sav(con, fixtures, tmp_path):
    s = stage(fixtures / "source.sav", tmp_path / "work", con)
    assert s.format == "sav" and s.header == list(SAV_ROWS)
    assert cells(con, s) == [
        ["01AB23", "VOLKSWAGEN", "05/09/2017", "1.968", "0.07"],
        ["02CD34", None, "27/03/2007", "499", "0"],
        ["03EF45", "OPEL", None, None, "12345678"],
    ]
    assert [canonical("voertuigen", h) for h in s.header] == [
        "kenteken", "merk", "datum_tenaamstelling", "cilinderinhoud", "vermogen_massarijklaar"]


def test_sav_cell():
    assert [sav_cell(v) for v in (None, "", "  ", "x ", 2.0, 1.968, 1e20, float("nan"), -0.0)] == [
        None, None, None, "x ", "2", "1.968", "1e+20", None, "0"]


def test_staging_is_reused(con, fixtures, tmp_path):
    a = stage(fixtures / "crlf.csv", tmp_path / "work", con)
    b = stage(fixtures / "crlf.csv", tmp_path / "work", con)
    assert a == b


def test_checks(con, fixtures, tmp_path):
    w = tmp_path / "work"
    with pytest.raises(CheckError, match="NUL"):
        check(con, stage(fixtures / "nul.csv", w, con), "voertuigen", "full")
    with pytest.raises(CheckError, match="not unique"):
        check(con, stage(fixtures / "dupkey.csv", w, con), "voertuigen", "full")
    with pytest.raises(CheckError, match="doesn't match"):
        check(con, stage(fixtures / "other.csv", w, con), "voertuigen", "full")
    with pytest.raises(CheckError, match="key column"):
        check(con, stage(fixtures / "crlf.csv", w, con), "brandstof", "full")
    s = stage(fixtures / "bom_lf.csv", w, con)
    with pytest.raises(CheckError, match="below the API count"):
        check(con, s, "voertuigen", "full", api_rows=100)
    assert check(con, s, "voertuigen", "full", api_rows=3) == []
    check(con, s, "voertuigen", "subset: test", api_rows=100)
    check(con, stage(fixtures / "brandstof.csv", w, con), "brandstof", "full")


def test_derived_rules(con, fixtures, tmp_path):
    w = tmp_path / "work"
    s = stage(fixtures / "crlf.csv", w, con)
    cols = {canonical("voertuigen", h): f"c{i}" for i, h in enumerate(s.header)}
    rules = detect(con, staged_rel(con, s), cols, s.rows)
    assert rules == {
        "vervaldatum_apk_dt": {"rule": "date_dt", "from": "vervaldatum_apk", "format": "%m/%d/%Y %I:%M:%S %p"},
        "datum_tenaamstelling_dt": {"rule": "date_dt", "from": "datum_tenaamstelling",
                                    "format": "%m/%d/%Y %I:%M:%S %p"},
        "api_gekentekende_voertuigen_assen": {"rule": "constant", "value": API},
    }
    s = stage(fixtures / "semicolon.csv", w, con)
    cols = {canonical("voertuigen", h): f"c{i}" for i, h in enumerate(s.header)}
    assert detect(con, staged_rel(con, s), cols, s.rows)["vervaldatum_apk_dt"]["format"] == "%Y %b %d %I:%M:%S %p"


def test_content_hash(con, fixtures, tmp_path):
    s = stage(fixtures / "truncated.csv", tmp_path / "work", con)
    rows = cells(con, s)
    t = pa.table({c: pa.array([r[i] for r in rows], pa.string()) for i, c in enumerate(s.cols)})
    got = content_hash(s.header, [column_hash(t.column(c)) for c in s.cols])

    def col(values):  # the definition, in plain Python
        lengths = b"".join(struct.pack("<q", -1 if v is None else len(v.encode())) for v in values)
        data = b"".join(v.encode() for v in values if v is not None)
        return hashlib.sha256(hashlib.sha256(lengths).digest() + hashlib.sha256(data).digest()).digest()
    want = hashlib.sha256(("\x1f".join(s.header) + "\x1e").encode()
                          + b"".join(col([r[i] for r in rows]) for i in range(len(s.header)))).hexdigest()
    assert got == want and len(rows) == 3


def test_gzip(con, fixtures, tmp_path):
    import gzip
    data = gzip.compress(CSV_FIXTURES["crlf.csv"])
    (fixtures / "whole.csv.gz").write_bytes(data)
    (fixtures / "cut.csv.gz").write_bytes(data[:-30])  # an archived download that ends early
    whole = stage(fixtures / "whole.csv.gz", tmp_path / "work", con)
    plain = stage(fixtures / "crlf.csv", tmp_path / "work", con)
    assert whole.profile["compression"] == "gzip" and whole.profile["compressed_complete"] is True
    assert cells(con, whole) == cells(con, plain)
    cut = stage(fixtures / "cut.csv.gz", tmp_path / "work", con)
    assert cut.profile["compressed_complete"] is False and cut.rows < plain.rows + 1
    with pytest.raises(CheckError, match="ends early|cut off"):
        check(con, cut, "voertuigen", "full")
    check(con, cut, "voertuigen", "truncated: test")


JSONL = (
    '{"i":"row-1","k":"01AB23","m":"KIA","d":"20260927","S":"2026-09-27T00:00:00.000"}\n'
    '{"i":"row-2","k":"02CD34","d":"20260101","M":"0.10","S":"2026-01-01T00:00:00.000"}\n'
)


def test_jsonl(con, fixtures, tmp_path):
    (fixtures / "api.jsonl").write_text(JSONL, "utf-8")
    s = stage(fixtures / "api.jsonl", tmp_path / "work", con)
    assert s.format == "jsonl" and s.header == ["i", "k", "m", "d", "S", "M"]
    assert cells(con, s)[1] == ["row-2", "02CD34", None, "20260101", "2026-01-01T00:00:00.000", "0.10"]


def test_7z(con, fixtures, tmp_path):
    import subprocess

    from rdwhist.readers import seven_zip
    try:
        exe = seven_zip()
    except FileNotFoundError:
        pytest.skip("no 7z")
    (fixtures / "api.jsonl").write_text(JSONL, "utf-8")
    subprocess.run([exe, "a", str(fixtures / "api.7z"), str(fixtures / "api.jsonl")], check=True,
                   capture_output=True)
    s = stage(fixtures / "api.7z", tmp_path / "work", con)
    assert s.profile["compression"] == "7z" and s.profile["member"] == "api.jsonl" and s.rows == 2
