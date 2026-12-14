# Verification

Three layers, all of which must pass before anything is hosted. Any failure stops the run; the fix is to
understand the cause, never to loosen the check.

## 1. Structural (`verify_structure.py`)

Runs hats-import's own verification pipeline
(https://hats-import.readthedocs.io/en/stable/guide/verification.html) on the collection:

- the catalog is valid (`hats.io.validation.is_valid_catalog(strict=True)`, and the collection as a whole);
- the set of files listed in `_metadata` equals the files on disk;
- row counts agree between the file footers, `_metadata`, `hats_nrows` and the truth count
  (`[source].expected_total_rows`);
- every file's schema equals the truth schema (`_common_metadata`, or a schema file you pass).

Then a HATS-note compliance check (required files and required properties per table type, and, as this skill's
policy beyond the note's recommendations, a thumbnail, `partition_info.csv` and `skymap.fits`; both property files
identical, `hats_col_healpix` present and first, thumbnail present with the partition schema, VOParquet metadata
consistent across partitions, margin and index back-pointers resolving, default columns existing, down-sampled
skymaps present) and the Parquet encoding sweep: every column chunk of every data file uses the configured codec,
the offset index is present when `write_page_index` is on (a chunk with an offset index but no column index is
counted as a note, not a failure: pyarrow omits the column index for pages full of NaN), every float leaf is BYTE_STREAM_SPLIT and
`_healpix_29` is DELTA_BINARY_PACKED (the hats >= 0.11.1 defaults, unless `[writer]` overrides them), encodings and
row-group counts are recorded, and the hats version in `hats_builder` matches the installed one. The compression level cannot be read from Parquet metadata, so it is
taken from `[writer]` and recorded as provenance; `--spot-check` re-encodes one row group at the configured level
and compares the size.

It also checks for the defects found when the catalogs served from data.lsdb.io were audited (2026-10-23). The
sampled checks read up to 3 partitions (the first, the median-size one and the last); a check that cannot run is
reported as WARN "check skipped: <reason>".

| Check | Result | What the defect means |
|---|---|---|
| `stray-columns` | FAIL | `Norder`/`Dir`/`Npix`/`_hipscat_index`/`__index_level_*` columns in the files (pre-0.5 hipscat builds); they clash with the hive keys of the path. |
| `hive-read` | FAIL | a sampled file cannot be read with `pq.read_table(path)` or as a member of the hive-partitioned dataset ("Field Norder has incompatible types"). |
| `pandas-index-metadata` | WARN | the `pandas` schema metadata declares a real index column, so `to_pandas()` moves that column into the index. |
| `coordinate-dtype` | FAIL | `hats_col_ra`/`hats_col_dec` are float32 or narrower: sub-arcsecond precision is lost. |
| `margin-schema-matches` | FAIL / WARN | margin column names (ignoring `margin_Norder/Dir/Npix`) differ from the catalog's (FAIL), or the names agree and a type or the order differs (WARN). |
| `margin-pixels-subset` | WARN | the margin has pixels the catalog lacks (small margin files for empty catalog pixels; harmless). |
| `default-margin-declared` | FAIL | `all_margins` is set but `default_margin` is not, so lsdb never loads a margin. |
| `point-map-order` | WARN | `point_map.fits` above order 8: `open_catalog` rebuilds the MOC from it on every open (order 10 = 100 MB; order 12 ~95 s). The `skymap.fits` order is recorded only. |
| `point-map-sum` | FAIL | a point map or skymap does not sum to `hats_nrows`. |
| `sampled-duplicate-ids` | WARN / FAIL | repeated `hats_cols_survey_id` (else `[columns].id`) values; FAIL only for an object catalog above 0.1 % of sampled rows (source tables repeat ids legitimately). |
| `sampled-all-null-columns` | WARN | columns null in every sampled row (null-typed columns are marked); often a dropped or mis-mapped source column. |
| `sampled-sorted` | WARN | `_healpix_29` decreases within a partition (written by lsdb without sorting). |
| `sampled-coordinates` | FAIL | non-finite or out-of-range ra/dec, or the recomputed `_healpix_29` differs from the stored one for more than 0.01 % of rows (float32 coordinates fail this). |
| `properties-present` | FAIL | `hats.properties` is missing (a table with only the legacy `properties` file fails too). |
| `properties-files-identical` | FAIL | a legacy `properties` copy (hats < 0.12) exists and differs from `hats.properties`; the message lists the drifting keys. Not run when there is no copy. |
| `margins-present`, `indexes-present` | FAIL | fewer margins or index tables than `[margins]` and `[index]` configure. |
| `coordinate-epoch` | FAIL / WARN | with `[columns].epoch` set: the column holds one value and `hats_coordinate_epoch` is missing or different, or it holds several values and the property is set (row-group statistics; FAIL). With `[source.positions_from]` and no epoch column: the property differs from the one of the reference catalog, or the reference has none (FAIL). Otherwise: the property is set and the table has a column named like an epoch that is not in `[columns].epoch` (WARN). |
| `time-coverage` | FAIL / WARN | with `[columns].time` set: `t_min`/`t_max` are missing or do not cover the smallest and largest value of those columns (row-group statistics, plus `[columns].time_mjd_offset`); the message gives the values to set (FAIL). Without time columns: `t_min` or `t_max` is a whole MJD, which is a date at 00:00 (WARN). |

`vocabulary:obs_regime` accepts a space-separated list ("Infrared Optical") as long as every word is in the vocabulary.

The main catalog is taken from `hats_primary_table_url` in collection.properties, so a trial collection
(`trial_<collection>/trial_<catalog>`) is verified without extra arguments. Pass `--trial` for a trial build
(`import_collection.py --trial-file`, which writes no margins, indexes or thumbnail): `thumbnail-present`,
`per-partition-statistics`, `skymap-alt-order`, `margins-present` and `indexes-present` then report WARN with
"(trial build)" instead of FAIL. The data checks (stray columns, coordinates, duplicates, encodings) keep their full
strength; the trial exists to catch those.

Run it again on every hosted copy (hats-import recommends verification after copying); the publish scripts do so
where Python is available and fall back to a checksum manifest otherwise.

## 2. Value-level (`build_verify_notebook.py` + `run_verify.sh`)

A notebook that compares the HATS collection with the source files themselves, using the same loader as the
small import route so the comparison is against exactly what was imported:

| Section | Check |
|---|---|
| provenance | source checksums match the ones recorded at download |
| schema | column names and order equal the source; types equal the expected Arrow types (FITS `TFORM` map, Parquet schema, or the CSV dtype map); the only extra column is the spatial index |
| rows | source rows = `hats_nrows` = `_metadata` = computed; id sets identical (multiset on spatial index when ids are not unique) |
| values | every column exact after aligning on id: integers and strings equal, floats bit-equal with NaN matching NaN; strings compared after stripping FITS padding; list columns by length and element; struct (nested, struct-of-lists) columns field by field, a row counting as one mismatch when any of its fields differs (lsdb reads a null list inside a non-null nested row as an empty list, so such a source row shows as a mismatch) |
| spatial index | recomputed from the position columns named in the properties and equal to the stored column; every row inside its partition pixel |
| margin | row count, membership (every margin row exists in the main partition that owns it), values equal to the main rows, rows outside their own pixel, completeness: every pair within the threshold found by a brute-force search around rows near partition borders is also found by the lsdb self-crossmatch (the margin may contain more rows, never fewer), and pairs that cross a partition boundary are found only with the margin |
| metadata | partition list consistent (files, `partition_info.csv`, pixel tree); per-partition statistics equal the data; order-8 skymap counts equal the histogram of source positions; the MOC contains every source |
| defaults | opening without a column list yields `hats_cols_default` |
| copies | data and metadata files checksum-identical between the build and the hosted copy; property files compared apart from the per-copy keys (`hats_status`, `hats_service_url`, `hats_primary_table_url`); the public URL serves the same properties and the same cone-search result |
| cell errors | any notebook cell that raised is recorded as a failed check, so a crash cannot end in a passing verdict |

Every check ends PASS, FAIL or SKIP. SKIP carries a reason (nothing to compare: fewer than 50 brute-force pairs,
no recorded checksums, no matching statistics) and never counts as a pass; a FAIL stops the run.

The margin completeness test compares a bounded number of pairs, `[verify].all_pairs_budget` (20 M by default), because
the cost follows the number of pairs within the margin radius and not the number of rows: a catalog of repeated visits
has hundreds to thousands of rows within 10 arcsec of each row. The left side is a random subset of the source rows near
a partition border (chosen from positions and the partition list, never from the margin), or of all rows when none is
near a border; the notebook prints the measured rows per radius and the subset size. Pairs are held as integer arrays.
The neighbour cap of the lsdb crossmatch is the measured maximum plus one; in sample mode, where the whole partitions
are denser than the rows read, it starts 1.5 times above the scaled maximum and is raised when a left row reaches it.
The notebook writes `verify_<catalog>.progress.log` (cell start and end, kernel memory): a kernel killed for memory
leaves no executed notebook, and `run_verify.sh` prints the last lines of that log.
Regions built from different inputs (north/south halves, survey fields with different bands or companion files)
are where an import goes wrong, and a random sample over the whole sky can miss a few hundred bad partitions: run
the sampled notebook once per region (a copy of `catalog.toml` whose `[source].files` lists that region's
files first: the sampled loader reads the first files), and for any rule the data must obey everywhere (a column
present wherever its band exists, a flag set by a fixed rule) scan every partition and the margin with a short
script rather than a sample.
The executed notebook is kept with the run; its progress bars are stored as text so it renders anywhere.

## Comparing with an existing version (`compare_versions.py`)

For a re-import, or to validate the skill's output against a published copy of the same data: schema
differences (columns only on one side, type changes, with numeric narrowing flagged separately), partitioning
and writer settings on both sides, row and id sets in the sky region covered by the new catalog, and per-column
value equality on the shared rows (exact for integers, strings and booleans; for floats also the largest absolute
and relative difference, so a float64 → float32 narrowing shows as a bounded relative difference). The old side can
be far larger than the new one: only the overlapping partitions are read, with rows selected by position inside
the compared pixels on both sides, so a coarser previous version compares cleanly. The verdict is "identical",
"identical up to type narrowing" (only narrowings), or "DIFFERENT" with the reasons (one-sided columns, widened or
changed types, row or value differences).

## 3. Review checklist (a person)

- Missing values: one convention per column (null or NaN, not a mix of sentinels).
- Identifier naming consistent with the survey and with the team's other catalogs.
- Skymaps present and plausible; the density map on the page shows the expected footprint.
- Default columns sufficient for the common use (for time series, the light-curve column is included).
- README and page text name the release, the citation and the acknowledgment.
- `hats_cols_default`, `obs_regime`, `hats_frame` and the epoch are right.
- For a re-import: the new version has at least the rows and columns of the old one, or the difference is explained.

## Running it safely

- A smoke run must use the production configuration: every non-default option of the full run (temporary-directory
  layout, readers, writer settings, margins) is exercised on the small catalog first.
- Steps that hold data in one Python process (the notebook, the comparison) need a bounded memory plan: sample mode
  reads only the partitions that hold the sampled rows; on a shared node run `memwatch.sh <GB> <pidfile>` next to the
  step so a runaway process is killed before it harms other users.
  Sample mode is requested with `run_verify.sh --sample-rows N`. Without the flag the builder (and the job script)
  applies `_common.verify_mode`: every row only when the catalog has at most 20 M rows, at most 8 GB of data files,
  and rows × columns × 100 bytes fits in half the memory the step may use (a full comparison peaks at about 100
  bytes per cell: 5.6 M rows × 123 columns reached 66 GB); `--sample-rows 0` forces the full comparison. The sample
  is spread over the input: `--sample-files k` (default 16) files chosen evenly across the sorted file list, about
  N / k rows from the start of each, so the check touches many partitions instead of the first few. `run_verify.sh`
  always rebuilds the notebook from its arguments, so flags given to a separate `build_verify_notebook.py` call are lost.
  For FITS sources the sampled loader reads row ranges with `fitsio` when it is installed (`pip install fitsio`);
  astropy reads a whole binary table into memory even when memory-mapped, so without fitsio a sampled run of a
  20 GB FITS file still needs 20 GB in the kernel.
  fitsio keeps the blank padding of fixed-width strings that astropy and hats-import strip, so set
  `[reader].strip_strings = true` (recommended for FITS anyway) to keep the source and HATS sides comparable.
- `compare_versions.py` holds both sides in memory with every common column: it takes partitions in order
  until `--max-rows` (default 5 000 000) is reached; the job script also runs it under the watchdog on a shared node.
- Section 9b (nested products): nested rows + unmatched rows = flat rows; list lengths agree with the count column; a
  sample of objects has arrays identical to the reference catalog's (looked up with `id_search`).
- Check a running step on the node that started it (`run_host.txt` in the work directory); process listings are
  per node.

## Reporting

`verify_structure.py` writes `verify_results.csv` (`--results-file` for a second copy, used for the mirror re-check)
and `hats_import_verifier_results.csv`; the notebook prints a PASS/FAIL/SKIP table and asserts at the end; both
append to the run log with `status = fail` on any failure. `compare_versions.py` exits 0 when the versions are
identical, 3 when they differ only by numeric narrowing, and 1 when columns, types, rows or values differ. A failure is reported with the failing check, the offending files or columns, and the
counts, never summarised as "mostly fine".
