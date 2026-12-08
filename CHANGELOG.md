# Changelog

## 1.0.0 — first public release

Changes from the version used internally before publication:

**Fixed**
- The manifest no longer loses the rows of earlier runs: a run for other
  tiles or dates used to overwrite `scenes.parquet` with its own products only.
- `md5_verified` is carried over when a run is resumed.
- A product listed as complete whose files are gone is downloaded again
  (it used to stay `complete`).
- Zip download: a redirect after a renewed token is followed; relative
  redirects are resolved; network errors, 429 and 5xx answers are retried.
- Catalogue queries with more than about 10 000 results are no longer cut
  short (the catalogue stops paging there).
- Zip mode: the manifest records the real folder when a zip unpacks to a
  differently named top-level folder.

**Added**
- `--layout` (folder template below `--dest`); `--migrate-layout` moves an
  archive to a new layout.
- `--no-md5-check`, `--retries`, `--version`; column `md5_local`.
- Tile ids are accepted as `35TPK`, `T35TPK` or lower case, and checked.
- S3 mode resumes inside a product (files with the right size are skipped).
- A warning when the pending volume exceeds the free disk space.
- The login token is sent only to `dataspace.copernicus.eu` hosts.
- Tests, `pyproject.toml` (installable, commands `s2census`/`s2download`), CI.

**Changed**
- Agricultural seasons are gone: products are organised by calendar year
  only. `s2census.py` counts per calendar year, the manifest has no `season`
  column, and folders named after a season are no longer looked up (an
  archive downloaded that way is still found through its manifest).
- Manifest columns `season_dir` / `year_dir` are gone; `local_path` holds the
  location.
- `--keep-zips` outside `--mode zip` is an error instead of being ignored.
- Errors go to stderr; bad arguments and missing credentials exit with code 2.
