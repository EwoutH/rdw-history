-- Query macros for an rdw-history store, DuckDB 2.0 or later.
--
--   SET VARIABLE rdw_store = 'path/to/store';   -- the store folder, or 'hf://datasets/EwoutH/rdw-history[@tag]'
--   .read rdw.sql                               -- or run this file's text from any DuckDB client;
--                                                  this file is read locally, also for an hf:// store
--
-- ds is 'voertuigen' or 'brandstof'; d, d1, d2 are dates; cols is a list of column names, e.g. ['merk'].
-- Every value is text, as in the source files; rdw_date and rdw_number (at the end) parse them.
-- Derived columns (*_dt, api_*) are not stored: compute them from their base column. A date uses the
-- sources with a snapshot date on or before it.

-- The source log: one row per source, with its order o within the dataset and its column names.
CREATE OR REPLACE MACRO rdw_sources() AS TABLE
    SELECT id, dataset, snapshot_date::DATE AS snapshot_date, scope, rows,
           [c.col FOR c IN columns] AS columns,
           row_number() OVER (PARTITION BY dataset ORDER BY snapshot_date, id) AS o
    FROM read_json(getvariable('rdw_store') || '/sources.jsonl', format = 'newline_delimited',
                   columns = {id: 'VARCHAR', dataset: 'VARCHAR', snapshot_date: 'VARCHAR', scope: 'VARCHAR',
                              rows: 'BIGINT', columns: 'STRUCT(header VARCHAR, col VARCHAR)[]'});

-- Every key ever seen, its key columns, the latest stored value of each column, last_seen and alive.
CREATE OR REPLACE MACRO rdw_latest(ds) AS TABLE
    FROM read_parquet(getvariable('rdw_store') || '/' || ds || '__latest.parquet');

-- Every cell change: the value v of column col of key that the source observed, where it differs from
-- the value before. col '@in' is membership: '1' where the key enters, null where it leaves.
CREATE OR REPLACE MACRO rdw_events(ds) AS TABLE
    SELECT s.id AS source, s.snapshot_date, s.o, e.col, e.key, e.v
    FROM read_parquet(getvariable('rdw_store') || '/' || ds || '__events__*.parquet', filename = true) e
    JOIN rdw_sources() s
      ON s.dataset = ds AND s.id = regexp_extract(e.filename, '__events__(.*)\.parquet$', 1);

-- What a date rests on: the newest full source on or before d (role 'base'), and the partial sources
-- after it, which can only add keys. age_days is how old each source is on d.
CREATE OR REPLACE MACRO rdw_coverage(ds, d) AS TABLE
    WITH s AS (FROM rdw_sources() WHERE dataset = ds AND snapshot_date <= d::DATE),
         f AS (SELECT max(o) AS o FROM s WHERE scope = 'full')
    SELECT s.id AS source, s.snapshot_date, d::DATE - s.snapshot_date AS age_days, s.scope,
           CASE WHEN s.o = f.o THEN 'base' ELSE 'adds keys' END AS role
    FROM s, f WHERE s.o >= f.o ORDER BY s.o;

-- The keys alive on d: those in the base source, plus those that first appear in a partial source
-- after it. inferred: alive only because of such a partial source. last_seen: the snapshot date of the
-- newest source on or before d that has the key.
CREATE OR REPLACE MACRO rdw_fleet(ds, d) AS TABLE
    WITH s AS (FROM rdw_sources() WHERE dataset = ds AND snapshot_date <= d::DATE),
         f AS (SELECT max(o) AS o FROM s WHERE scope = 'full'),
         m AS (SELECT key,
                      arg_max_null(v, o) AS v_last,
                      max(o) AS o_last,
                      arg_max_null(v, o) FILTER (o <= (SELECT o FROM f)) AS v_base,
                      min(o) FILTER (v = '1') AS o_first
               FROM rdw_events(ds) WHERE col = '@in' AND snapshot_date <= d::DATE GROUP BY key)
    SELECT COLUMNS(lambda c: c IN ('key', 'kenteken', 'brandstof_omschrijving', 'occurrence')),
           seen.snapshot_date AS last_seen,
           m.v_base IS DISTINCT FROM '1' AS inferred
    FROM m
    JOIN rdw_latest(ds) l USING (key)
    JOIN s seen ON seen.o = CASE WHEN m.v_last = '1' THEN (SELECT max(o) FROM s) ELSE m.o_last - 1 END
    WHERE m.v_base = '1' OR m.o_first > (SELECT o FROM f);

-- The values on d of the keys alive on d, one row per key and column in cols (PIVOT for a table).
-- since and source: the snapshot date and id of the source that set the value. A value is null if no
-- source had it; since and source are then null too.
-- With many columns over the whole fleet this can run out of memory and stall: DuckDB aggregates every
-- column at once. Ask a few columns at a time and join the results on key (see docs/design.md).
CREATE OR REPLACE MACRO rdw_values(ds, d, cols) AS TABLE
    WITH v AS (SELECT key, col, arg_max_null(v, o) AS v, max(snapshot_date) AS since, arg_max(source, o) AS source
               FROM rdw_events(ds) WHERE list_contains(cols, col) AND snapshot_date <= d::DATE
               GROUP BY key, col)
    SELECT f.* EXCLUDE (last_seen, inferred), c.col, v.v, v.since, v.source
    FROM rdw_fleet(ds, d) f
    CROSS JOIN (SELECT unnest(cols) AS col) c
    LEFT JOIN v ON v.key = f.key AND v.col = c.col;

-- Every change of a column in cols by a source with a snapshot date in (d1, d2], with the value
-- before it (null for a key or column seen for the first time) and the source of that value. Changes
-- of format by RDW show up too: parse before and after, each with its own source, to see real changes.
CREATE OR REPLACE MACRO rdw_changes(ds, d1, d2, cols) AS TABLE
    WITH e AS (SELECT key, col, source, snapshot_date, v,
                      lag(v) OVER (PARTITION BY key, col ORDER BY o) AS before,
                      lag(source) OVER (PARTITION BY key, col ORDER BY o) AS before_source
               FROM rdw_events(ds) WHERE list_contains(cols, col) AND snapshot_date <= d2::DATE)
    SELECT COLUMNS(lambda c: c IN ('key', 'kenteken', 'brandstof_omschrijving', 'occurrence')),
           e.col, e.source, e.snapshot_date, e.before, e.before_source, e.v AS after
    FROM e JOIN rdw_latest(ds) l USING (key)
    WHERE e.snapshot_date > d1::DATE;

-- The store key of a kenteken: a base-37 number that sorts like the string (see docs/design.md).
-- A brandstof key is this code times 2^32 plus the fuel and occurrence, so it lies in
-- [code * 2^32, (code + 1) * 2^32).
CREATE OR REPLACE MACRO rdw_key(kenteken) AS
    list_sum([CASE WHEN i <= length(kenteken)
                   THEN instr('0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ', upper(kenteken)[i]) * 37 ** (6 - i)
                   ELSE 0 END
              FOR i IN range(1, 7)])::UBIGINT;

-- The full history of one vehicle: every change of every column, with the value before it. col '@in'
-- is membership: after '1' where the vehicle enters a source, null where it is missing from one.
-- Reads only the row groups of that key, so it takes a second or so.
CREATE OR REPLACE MACRO rdw_vehicle(ds, kenteken) AS TABLE
    WITH e AS (SELECT key, col, source, snapshot_date, v,
                      lag(v) OVER (PARTITION BY key, col ORDER BY o) AS before,
                      lag(source) OVER (PARTITION BY key, col ORDER BY o) AS before_source
               FROM rdw_events(ds)
               WHERE key BETWEEN rdw_key(kenteken) * (CASE WHEN ds = 'brandstof' THEN 4294967296 ELSE 1 END)::UBIGINT
                             AND (rdw_key(kenteken) + 1) * (CASE WHEN ds = 'brandstof' THEN 4294967296 ELSE 1 END)::UBIGINT - 1)
    SELECT COLUMNS(lambda c: c IN ('kenteken', 'brandstof_omschrijving', 'occurrence')),
           e.col, e.source, e.snapshot_date, e.before, e.before_source, e.v AS after
    FROM e JOIN rdw_latest(ds) l USING (key)
    ORDER BY ALL;

-- A date value as a DATE: yyyymmdd, or dd/mm/yyyy (the 2017 .sav source). Anything else gives null.
CREATE OR REPLACE MACRO rdw_date(v) AS
    CASE WHEN regexp_full_match(v, '\d{8}') THEN try_strptime(v, '%Y%m%d')
         WHEN regexp_full_match(v, '\d{2}/\d{2}/\d{4}') THEN try_strptime(v, '%d/%m/%Y') END::DATE;

-- A number value as a DOUBLE, read in the notation of the source it came from (the source or
-- before_source column of the macros above). Sources write a decimal point or comma and no thousands
-- separator, except three: voertuigen-2019-07-20 has a comma for thousands (2,320); voertuigen-2026-09-02
-- has a point for thousands and a comma for decimals (8.252, 0,04); in voertuigen-2017-11-30-sav the
-- thousands comma was read as a decimal point, so there a value with a point is in thousands (1.16 is
-- 1160; its only numbers with a point are whole numbers). Anything that isn't a number gives null.
CREATE OR REPLACE MACRO rdw_number(v, source) AS
    CASE source
        WHEN 'voertuigen-2019-07-20' THEN try_cast(replace(v, ',', '') AS DOUBLE)
        WHEN 'voertuigen-2026-09-02' THEN try_cast(replace(replace(v, '.', ''), ',', '.') AS DOUBLE)
        WHEN 'voertuigen-2017-11-30-sav'
            THEN (try_cast(v AS DECIMAL(38, 10)) * CASE WHEN contains(v, '.') THEN 1000 ELSE 1 END)::DOUBLE
        ELSE try_cast(replace(v, ',', '.') AS DOUBLE)
    END;
