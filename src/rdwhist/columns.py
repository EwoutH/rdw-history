"""Datasets, keys and canonical column names.

A canonical column name is the current API field name. Headers that were renamed map to it through
ALIASES; retired and unknown headers keep their own snake-case name. The API field list is a snapshot
of the dataset views (data/api_columns.json); a column that is new to it needs no migration, it is just
stored under its snake-case name and flagged as unknown.
"""

from __future__ import annotations

import json
import re
from functools import cache
from importlib import resources

DATASETS = ("voertuigen", "brandstof")

# Key columns per dataset, canonical names, as they appear in the header. Brandstof is keyed on the
# description, not the volgnummer: two sources have no volgnummer.
KEYS = {
    "voertuigen": ("kenteken",),
    "brandstof": ("kenteken", "brandstof_omschrijving"),
}
# The key in the store. (kenteken, brandstof_omschrijving) repeats in a few rows (three in the 2019
# and 2020 files, under different volgnummers), so brandstof has a third part: `occurrence`, 1 for
# the first row of a (kenteken, omschrijving) in volgnummer order, 2 for the second, and so on.
STORE_KEYS = {
    "voertuigen": ("kenteken",),
    "brandstof": ("kenteken", "brandstof_omschrijving", "occurrence"),
}
OCCURRENCE_ORDER = "brandstof_volgnummer"

# Headers (snake case) that were renamed, mapped to the current API field name.
ALIASES = {
    "voertuigen": {
        "datum_eerste_afgifte_nederland": "datum_eerste_tenaamstelling_in_nederland",
        "datum_eerste_afgifte_nederland_dt": "datum_eerste_tenaamstelling_in_nederland_dt",
        "maximale_constructiesnelheid_brom_snorfiets": "maximale_constructiesnelheid",
    },
    "brandstof": {},
}

# Columns that are no longer in the API. They keep their own name; listed so that the squashed
# header names of the 2017 .sav ("Retrofitroetfilter") map to the same name as the CSV headers.
RETIRED = {
    "voertuigen": ["retrofit_roetfilter", "zuinigheidslabel", "vermogen_brom_snorfiets"],
    "brandstof": [
        "brandstofverbruik_buiten_de_stad", "brandstofverbruik_stad", "roetuitstoot",
        "actie_radius_enkel_elektrisch_stad_wltp", "actie_radius_extern_opladen_stad_wltp",
        "max_vermogen_60_minuten",
    ],
}


def snake(name: str) -> str:
    s = name.strip().lstrip("﻿").lower()
    return re.sub(r"[^a-z0-9]+", "_", s).strip("_")


@cache
def api_columns(dataset: str) -> list[tuple[str, str]]:
    """(field name, display name) of the dataset's API columns, in API order."""
    data = json.loads(resources.files("rdwhist").joinpath("data/api_columns.json").read_text("utf-8"))
    return [tuple(c) for c in data[dataset]["columns"]]


@cache
def _lookup(dataset: str) -> tuple[dict[str, str], dict[str, str]]:
    exact: dict[str, str] = {}
    for field, name in api_columns(dataset):
        exact[field] = field
        exact[snake(name)] = field
    for old, new in ALIASES[dataset].items():
        exact[old] = new
    for r in RETIRED[dataset]:
        exact.setdefault(r, r)
    squashed = {k.replace("_", ""): v for k, v in exact.items()}
    return exact, squashed


def canonical(dataset: str, header: str) -> str:
    """Canonical column name of a header in a source of `dataset`."""
    exact, squashed = _lookup(dataset)
    s = snake(header)
    if s in exact:
        return exact[s]
    # The SPSS export dropped the spaces from the display names ("Datumeerstetoelating").
    return squashed.get(s.replace("_", ""), s)


def is_known(dataset: str, col: str) -> bool:
    """Whether a canonical name is a current API field or a known retired column."""
    exact, _ = _lookup(dataset)
    return col in exact.values()


def column_order(dataset: str, cols) -> list[str]:
    """Sort canonical names: API order first, then the others alphabetically."""
    pos = {f: i for i, (f, _) in enumerate(api_columns(dataset))}
    return sorted(cols, key=lambda c: (pos.get(c, len(pos)), c))


@cache
def key_map(name: str) -> dict[str, str]:
    """A named map from a source's own column names to API field names (data/key_maps/<name>.json)."""
    data = json.loads(resources.files("rdwhist").joinpath(f"data/key_maps/{name}.json").read_text("utf-8"))
    return data["keys"]
