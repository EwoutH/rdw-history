---
license: cc-by-4.0
pretty_name: RDW vehicle register history
language:
- nl
tags:
- transport
- vehicles
- netherlands
size_categories:
- 10M<n<100M
configs:
- config_name: voertuigen_latest
  data_files: voertuigen__latest.parquet
- config_name: brandstof_latest
  data_files: brandstof__latest.parquet
---

# rdw-history

The history of the RDW open datasets [Gekentekende voertuigen](https://opendata.rdw.nl/d/m9d7-ebf2) and [Gekentekende voertuigen brandstof](https://opendata.rdw.nl/d/8ys7-d773) in one compact store. RDW publishes only the current state of these datasets. This store holds every past copy that could be found, from 2017 on, and will add a new snapshot every month. You can query it for the fleet on any date, or for the changes over any period. Every source file it was built from can be rebuilt from it, exactly.

The store is 3.5 GB of parquet files, published as the Hugging Face dataset [EwoutH/rdw-history](https://huggingface.co/datasets/EwoutH/rdw-history). It is queried with [DuckDB](https://duckdb.org) through the macros in `rdw.sql` (DuckDB 2.0 or later), which comes with the data. The code that builds it is on GitHub: [EwoutH/rdw-history](https://github.com/EwoutH/rdw-history).

## Download

Keep one copy of the store in a central folder and use it from any project. The [Hugging Face CLI](https://huggingface.co/docs/huggingface_hub/guides/cli) downloads it, and on later runs only the files that changed:

```sh
hf download EwoutH/rdw-history --type dataset --local-dir ~/data/rdw-history
```

Every update is tagged `store-YYYY-MM-DD`, and every version stays available: add `--revision store-2026-12-02` to get that one.

## Query

Open DuckDB in any project, point it at the folder and load the macros:

```sql
SET VARIABLE rdw_store = '/path/to/rdw-history';
.read /path/to/rdw-history/rdw.sql
```

From Python:

```python
import duckdb
from pathlib import Path

store = Path("/path/to/rdw-history")
con = duckdb.connect()
con.execute(f"SET VARIABLE rdw_store = '{store.as_posix()}'")
con.execute((store / "rdw.sql").read_text("utf-8"))
con.sql("FROM rdw_coverage('voertuigen', '2023-12-31')").show()
```

Without downloading the store, DuckDB can also read it from Hugging Face. Set `rdw_store` to `hf://datasets/EwoutH/rdw-history` (or `...rdw-history@store-2026-12-02` for a fixed version) and load `rdw.sql` from a download of that one file. A query for one vehicle then takes a few seconds; queries over the whole fleet read gigabytes, so for those a local copy is faster.

The datasets are `'voertuigen'` (one row per kenteken) and `'brandstof'` (one row per kenteken and fuel). The macros:

| Macro | Gives |
|---|---|
| `rdw_fleet(ds, date)` | The vehicles registered on a date: `kenteken` (and for brandstof `brandstof_omschrijving`), `last_seen`, `inferred` |
| `rdw_values(ds, date, cols)` | The value of each column in `cols` on that date, one row per vehicle and column, with `since` and `source`: the date and id of the source that set it |
| `rdw_changes(ds, date1, date2, cols)` | Every change of these columns after `date1` up to `date2`, with the value `before` and `after` and the source of each |
| `rdw_vehicle(ds, kenteken)` | The full history of one vehicle: every change of every column, with `before` and `after` and their sources, in a second |
| `rdw_coverage(ds, date)` | The sources a date rests on and their age on that date |
| `rdw_sources()` | The sources, with their snapshot date, scope, row count and columns |
| `rdw_latest(ds)` | Every vehicle ever seen, with the latest value of each column |

Passenger cars on 31 December 2023 by fuel:

```sql
WITH cars AS (
    SELECT kenteken FROM rdw_values('voertuigen', '2023-12-31', ['voertuigsoort'])
    WHERE v = 'Personenauto')
SELECT brandstof_omschrijving, count(*) AS n
FROM rdw_fleet('brandstof', '2023-12-31') JOIN cars USING (kenteken)
GROUP BY ALL ORDER BY n DESC;
```

Several columns as a table:

```sql
PIVOT (SELECT kenteken, col, v
       FROM rdw_values('voertuigen', '2020-06-30', ['merk', 'handelsbenaming', 'datum_eerste_toelating']))
ON col USING first(v);
```

The colour history of one vehicle:

```sql
SELECT snapshot_date, before, after FROM rdw_vehicle('voertuigen', '06DFJH') WHERE col = 'eerste_kleur';
```

On the full store, a query for one vehicle takes about a second; a query over the whole fleet for one column takes 20–40 seconds on a laptop. Ask a few columns at a time: with many columns in one query, DuckDB aggregates them all at once, runs out of memory and stalls. For a wide table, write each column to a table or file and join them on `key`. To reuse a result, write it to a file: `COPY (...) TO 'fleet_2023.parquet'`.

Column names are those of the current RDW API (`merk`, `datum_eerste_toelating`, …); older headers are mapped to them. The derived columns (`*_dt` and `api_*`) are not stored: compute them from their base column.

Every value is text, exactly as in the source file, and the notation differs between sources: `1,476` is 1476 kg in the export of 2019 but 1.476 in the brandstof export of June 2026, and the 2017 file writes dates as `30/08/2017`. `rdw_date(v)` and `rdw_number(v, source)` parse every notation in the store, given the `source` that `rdw_values`, `rdw_changes` and `rdw_vehicle` return with each value (and `before_source` for the value before a change):

```sql
SELECT kenteken, rdw_number(v, source) AS massa_rijklaar
FROM rdw_values('voertuigen', '2024-09-12', ['massa_rijklaar']);
```

Parse before comparing: of the 17 million changes of `massa_rijklaar`, 99% are only a new notation. `rdw_latest` has no source per value, so parse values from `rdw_values` instead.

## What a date means

The store holds snapshots, not a register of events, so a date's answer is only as good as the sources around it. `rdw_coverage` shows what it rests on.

- A date uses the sources with a snapshot date on or before it. Between sources, nothing is known of what changed.
- The vehicles registered on a date are those in the newest *full* source on or before it, plus the vehicles that first appear in a partial source after it (`inferred`). A vehicle missing from a partial source means nothing.
- A value is the one in the newest source that had the vehicle and the column. Some sources have only a few columns, so `since` can be much older than the date.
- Changes include changes of format by RDW, such as a new notation for a date. They are stored as observed: the store never corrects values.

On 31 December 2023, for example, the voertuigen fleet rests on the full export of 25 January 2022, 705 days old, plus the vehicles new in a partial copy of 7 May 2023.

For characteristics that don't change, such as mass or the date of first registration, a nearby full source can be a better basis than the one before your date. Then query on that source's date (`rdw_sources()` lists them) and keep the vehicles first registered before your date. For 1 January 2024, the full export of 12 September 2024 is closer than that of January 2022; it misses only the vehicles that left in between.

Registered is not the same as on the road: a full source includes exported and uninsured vehicles. `export_indicator = 'Nee'` and `wam_verzekerd = 'Ja'` select the vehicles in use; in the export of 12 September 2024 that leaves 9.4 of 10.4 million passenger cars.

## Sources

| Source | Scope | Rows | Columns |
|---|---|---:|---:|
| voertuigen-2017-11-30-sav | full | 13,834,374 | 60 |
| voertuigen-2019-07-20 | full | 14,283,591 | 64 |
| voertuigen-2020-12-05 | full | 14,569,116 | 63 |
| voertuigen-2022-01-25 | full | 14,794,126 | 90 |
| voertuigen-2023-05-07-wayback | truncated: the first 3.24M rows of the export, all vehicle kinds | 3,242,126 | 96 |
| voertuigen-2024-09-12 | full | 16,442,514 | 96 |
| voertuigen-2025-01-05 | truncated: subset of personenauto | 4,150,652 | 96 |
| voertuigen-2026-08-28-wayback | truncated: the first 2.41M rows of the export, all vehicle kinds | 2,412,693 | 98 |
| voertuigen-2026-09-02 | subset: bedrijfsauto N2 and N3 | 159,720 | 98 |
| voertuigen-2026-09-28-api | full | 16,861,804 | 94 |
| voertuigen-2026-10-14 | subset: unknown filter, all vehicle kinds, 11 columns | 8,659,992 | 11 |
| brandstof-2019-07-20 | full | 13,529,216 | 19 |
| brandstof-2020-01-26 | full | 13,686,986 | 19 |
| brandstof-2020-12-05 | full | 13,870,849 | 34 |
| brandstof-2022-01-25 | full | 14,006,867 | 36 |
| brandstof-2023-01-12 | full | 14,300,339 | 36 |
| brandstof-2024-09-12 | full | 15,926,250 | 36 |
| brandstof-2025-01-06 | full | 16,140,812 | 2 |
| brandstof-2025-09-15 | full | 16,456,204 | 8 |
| brandstof-2025-09-15-elektriciteit | subset: brandstof_omschrijving Elektriciteit | 2,344,808 | 19 |
| brandstof-2026-06-17 | full | 16,863,305 | 36 |
| brandstof-2026-09-02-api | full | 16,964,810 | 3 |
| brandstof-2026-10-14 | full | 17,017,180 | 20 |
| brandstof-2026-11-30 | full | 17,080,809 | 36 |

The date in a source's name is its snapshot date: the date the data describes. Most files are bulk exports downloaded from RDW. The `notes` in [sources.jsonl](sources.jsonl) say where the others came from, and what is odd about a file. If you have a copy of either dataset from a date that is missing here, please [open an issue](https://github.com/EwoutH/rdw-history/issues).

## Rebuild a source file

The `rdwhist` tool rebuilds any source file from the store:

```sh
uv tool install git+https://github.com/EwoutH/rdw-history
rdwhist --store ~/data/rdw-history rebuild voertuigen-2019-07-20
```

A CSV source comes back with the same header, cells, separator, quoting and line endings as the original, with rows sorted by kenteken. The tool also adds new sources (`rdwhist add`); the monthly update uses it. How the store works is in [docs/design.md](https://github.com/EwoutH/rdw-history/blob/main/docs/design.md).

## License and credits

The code is MIT licensed (see [LICENSE](https://github.com/EwoutH/rdw-history/blob/main/LICENSE)). The data is published by RDW as open data under CC0. The two sources of 12 September 2024 are from [Zenodo record 13765581](https://zenodo.org/records/13765581) by Matteo De Felice (CC BY 4.0), so the store as a whole is CC BY 4.0: credit those as stated here. Two others are captures by the [Internet Archive](https://web.archive.org), and the voertuigen source of 28 September 2026 is from the Hugging Face dataset Flexan/All-Dutch-Vehicles-compressed.
