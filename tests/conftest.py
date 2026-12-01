"""Fixtures: small source files for every format variant, written from literals at test time."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

API = "https://opendata.rdw.nl/resource/3huj-srit.json"

# Each fixture is sorted by key, so a rebuild must give the same bytes.
CSV_FIXTURES: dict[str, bytes] = {
    # 2019 style: BOM, LF, thousands comma inside quotes, a quoted field with a comma
    "bom_lf.csv": (
        "﻿Kenteken,Voertuigsoort,Merk,Handelsbenaming,Cilinderinhoud,Datum tenaamstelling,"
        "Datum eerste afgifte Nederland\n"
        '01AB23,Personenauto,VOLKSWAGEN,POLO; 55 KW,"1,968",20190712,20050310\n'
        '02CD34,Motorfiets,KAWASAKI,"ER-5, 25KW",499,20190720,\n'
        "03EF45,Personenauto, OPEL ,ASTRA,,20180101,20180101\n"
    ).encode("utf-8"),
    # 2022/2025 style: CRLF, _dt columns, api_ columns (one exception each)
    "crlf.csv": (
        "Kenteken,Merk,Vervaldatum APK,Datum tenaamstelling,Vervaldatum APK DT,Datum tenaamstelling DT,"
        "API Gekentekende_voertuigen_assen\r\n"
        f"01AB23,KIA,20220816,20110816,08/16/2022 12:00:00 AM,08/16/2011 12:00:00 AM,{API}\r\n"
        f"02CD34,MINI,,20210401,,04/01/2021 12:00:00 AM,{API}\r\n"
        f"03EF45,OPEL,20250705,20241004,07/05/2025 12:00:00 AM,10/04/2024 12:00:00 PM,{API}\r\n"
        "04GH56,DAF,20230101,20220101,01/01/2023 12:00:00 AM,01/01/2022 12:00:00 AM,\r\n"
    ).encode("utf-8"),
    # 2026-09 style: ';', every non-empty field quoted, Dutch numbers, dates as '2026 May 31'
    "semicolon.csv": (
        '"Kenteken";"Merk";"Massa rijklaar";"Vermogen massarijklaar";"Vervaldatum APK";"Vervaldatum APK DT";'
        '"Datum tenaamstelling"\n'
        '"00BFS8";"DAF";"8.013";"0,04";"20260516";"2026 May 16 12:00:00 AM";\n'
        '"00BJL3";"DAF";"8.252";"0,04";"20260531";"2026 May 31 12:00:00 AM";"20251001"\n'
        '"01XYZ1";"SCANIA";"1.000";"0,1";"";"";"20260902"\n'
    ).encode("utf-8"),
    # 2025 style: interrupted download, the last line is cut off mid-row
    "truncated.csv": (
        "Kenteken,Voertuigsoort,Merk,Datum tenaamstelling\r\n"
        "01AB23,Personenauto,KIA,20250105\r\n"
        "02CD34,Personenauto,MINI,20250101\r\n"
        "03EF45,Personenauto,VOLKS"
    ).encode("utf-8"),
    # brandstof, keyed on (kenteken, omschrijving)
    "brandstof.csv": (
        "Kenteken,Brandstof volgnummer,Brandstof omschrijving,Emissieklasse,Brandstof verbruik gecombineerd wltp\n"
        "01AB23,1,Benzine,Euro 5,\n"
        "01AB23,2,Elektriciteit,,\n"
        "02CD34,1,Diesel,6,\"4,9\"\n"
    ).encode("utf-8"),
}


@pytest.fixture
def con():
    c = duckdb.connect()
    yield c
    c.close()


@pytest.fixture
def fixtures(tmp_path) -> Path:
    d = tmp_path / "fixtures"
    d.mkdir()
    for name, data in CSV_FIXTURES.items():
        (d / name).write_bytes(data)
    # broken download: the second half is NUL
    (d / "nul.csv").write_bytes(CSV_FIXTURES["bom_lf.csv"] + b"\x00" * 4096)
    # duplicate key
    (d / "dupkey.csv").write_bytes(b"Kenteken,Merk\n01AB23,KIA\n01AB23,OPEL\n")
    # not a voertuigen file
    (d / "other.csv").write_bytes(b"Kenteken,Foo,Bar,Baz\n01AB23,1,2,3\n")
    # parquet source (all text)
    import pyarrow as pa
    import pyarrow.parquet as pq
    pq.write_table(pa.table({"Kenteken": ["01AB23", "02CD34"], "Merk": ["KIA", None],
                             "Datum tenaamstelling": ["20261014", "20250101"]}), d / "source.parquet")
    write_sav(d / "source.sav")
    return d


SAV_ROWS = {
    "Kenteken": ["01AB23", "02CD34", "03EF45"],
    "Merk": ["VOLKSWAGEN", "", "OPEL"],
    "Datumtenaamstelling": ["05/09/2017", "27/03/2007", ""],
    "Cilinderinhoud": [1.968, 499.0, float("nan")],
    "Vermogenmassarijklaar": [0.07, 0.0, 12345678.0],
}


def write_sav(path: Path) -> None:
    import pandas as pd
    import pyreadstat

    pyreadstat.write_sav(pd.DataFrame(SAV_ROWS), str(path))
