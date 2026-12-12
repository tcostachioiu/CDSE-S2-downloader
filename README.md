# cdse-s2-downloader

Bulk, resumable download of full Sentinel-2 products from the
[Copernicus Data Space Ecosystem](https://dataspace.copernicus.eu) (CDSE),
for building a local archive of one or more MGRS tiles over many years.

Two command-line scripts:

| Script | What it does | Login needed |
|---|---|---|
| `s2census.py` | Read-only survey: which tiles and relative orbits cover an area, how many acquisitions per year, cloud cover, processing baselines, download volume | No |
| `s2download.py` | Downloads the products, verifies each one, and keeps a manifest (`scenes.parquet`) that records what was downloaded, from where and when | Yes |
| `s2download_v2.py` | The same, for completing an archive that already exists: it first scans the destination and never downloads a product that is already there | Yes |

What it takes care of:

- **One product per acquisition.** The catalogue often lists the same
  acquisition several times (original processing plus later reprocessings).
  Only the newest processing baseline is downloaded unless you ask for all.
- **Resuming.** A product counts as complete only after it passed
  verification. Re-running the same command skips what is complete and
  retries what failed, so a multi-day transfer can be interrupted at any time.
- **Two transfer routes**: the S3 archive (fast, unpacked `.SAFE` folders) or
  the zip download endpoint (MD5-checked zips, extracted or kept as zips).
- **A predictable folder layout**, by calendar year by default, configurable
  with `--layout`.
- **Provenance.** The manifest keeps the catalogue id, checksums, baseline,
  orbit, cloud cover and S3 path of every product, plus the local path and
  download time.

## Installation

Python 3.9 or newer.

```bash
pip install -r requirements.txt        # requests, pandas, pyarrow
```

Then run the scripts from this folder (`python s2download.py ...`). Or install
the folder as a package, which adds the commands `s2census` and `s2download`:

```bash
pip install .
```

For `--mode s3`, install [s5cmd](https://github.com/peak/s5cmd/releases)
(a single binary; put it on your `PATH`). Without it the script falls back to
`boto3` (`pip install boto3`), which works but transfers one file at a time.

## Credentials

Credentials are read from environment variables only. Do not put them in
scripts or in files you commit.

| Mode | Variables | Where they come from |
|---|---|---|
| `--mode s3` (default) | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | S3 keys generated at <https://eodata-s3keysmanager.dataspace.copernicus.eu> (log in with your CDSE account; the secret is shown once) |
| `--mode zip` | `CDSE_USERNAME`, `CDSE_PASSWORD` | Your dataspace.copernicus.eu login |

```bash
export AWS_ACCESS_KEY_ID=...          # S3 mode
export AWS_SECRET_ACCESS_KEY=...

export CDSE_USERNAME='you@example.org'   # zip mode
export CDSE_PASSWORD='...'
```

Accounts with two-factor authentication cannot log in with user name and
password from a script; use `--mode s3` with S3 keys instead.

`s2census.py` and `s2download.py --dry-run` need no credentials: the catalogue
is public.

## Quick start

### 1. Survey the area

```bash
python s2census.py --tiles 35TPK 35TPL --start 2016-01-01 --end 2025-12-31
# or by bounding box (min_lon min_lat max_lon max_lat):
python s2census.py --bbox 28.6 44.7 29.8 45.5 --start 2016-01-01 --end 2025-12-31
```

The output lists acquisitions per tile, relative orbit and year, the cloud
cover distribution, the processing baselines and the total volume. Use it to
decide which tiles and orbits you need. `--out census.parquet` saves the
per-product listing.

### 2. Dry run

```bash
python s2download.py --tiles 35TPK --start 2025-01-01 --end 2025-12-31 \
    --dest /data/s2_archive --dry-run
```

Queries the catalogue, prints how many products and how many GB are involved,
and writes the manifest with every product `pending`. Nothing is downloaded.

### 3. Download

```bash
python s2download.py --tiles 35TPK --start 2025-01-01 --end 2025-12-31 \
    --dest /data/s2_archive
```

For a long transfer, run it inside `tmux`/`screen` or with
`nohup ... >> download.log 2>&1 &`. If it stops, run the same command again.

## Download modes

| | `--mode s3` (default) | `--mode zip` | `--mode zip --no-extract` |
|---|---|---|---|
| Result on disk | `<NAME>.SAFE/` folder | `<NAME>.SAFE/` folder | `<NAME>.zip` |
| Transfer | parallel (`--workers`, s5cmd) | one product at a time | one product at a time |
| Verification | `MTD_MSIL2A.xml` present, files counted | catalogue MD5 of the zip, then as S3 | catalogue MD5 of the zip, zip listing holds `MTD_MSIL2A.xml` |
| Completion marker | `.done` file inside the folder | `.done` file inside the folder | the zip itself (it gets its final name only after the checks) |
| Works with 2FA accounts | yes | no | no |

Zip mode options: `--keep-zips` keeps the zip next to the extracted folder;
`--no-md5-check` skips the comparison with the catalogue MD5 (the MD5 of the
downloaded file is still written to the manifest); `--retries N` sets the
attempts per product on network errors (default 3).

S3 mode options: `--engine s5cmd|boto3` forces an engine; `--engine runfile`
writes an `s5cmd run` batch file (`DEST/s5cmd_run.txt`) and exits, for driving
s5cmd yourself. Products fetched that way are not verified or marked complete.

GDAL-based tools read bands directly from a product zip through `/vsizip/`,
so `--no-extract` is a reasonable way to store a large archive.

## Folder layout

By default a product goes to `DEST/<year>/`, the calendar year (UTC) of its
sensing date:

```
/data/s2_archive/
├── scenes.parquet
├── 2024/
│   └── ...
└── 2025/
    └── S2C_MSIL2A_20250717T084701_N0511_R107_T35TPK_20250717T135814.SAFE/
```

`--layout` changes the folder below `DEST`. It is a template with the
placeholders `{year}`, `{month}`, `{tile}`, `{orbit}`, `{satellite}` and
`{level}` (`{month}` has two digits, `{orbit}` is the three-digit relative
orbit):

```bash
# one folder per tile, then per year:  DEST/T35TPK/2025/<NAME>.zip
python s2download.py --tiles 35TPK 35TPL --start 2016-01-01 --end 2025-12-31 \
    --dest /data/s2_archive --mode zip --no-extract --layout "T{tile}/{year}"
```

An empty template (`--layout ""`) puts every product directly in `DEST`.

If you change the layout of an existing archive, completed products are found
through the manifest and stay where they are; add `--migrate-layout` to move
them to their place in the new layout (a rename on the same disk, no
download). Use `--dry-run` first to see how many products are affected.

## Completing an existing archive (`s2download_v2.py`)

`s2download.py` recognises a finished product only at the exact place the
layout gives it (`DEST/<year>/<NAME>.zip` or `<NAME>.SAFE/` with its `.done`
marker), or where its own manifest recorded it. An archive built by other
means (browser downloads, another tool, another folder scheme, zips named
`<NAME>.SAFE.zip`) would be downloaded a second time.

`s2download_v2.py` takes the same options and differs in one step: before
planning, it walks every folder under `--dest` and collects the products
already there.

- A product counts when it is a `<NAME>.zip` or `<NAME>.SAFE.zip` file, or a
  `<NAME>.SAFE` folder holding a `.done` marker, in any folder below `--dest`.
  Other files are ignored; symbolic links to folders are not followed.
- Each zip found is opened once to check that it is a readable product zip;
  a cut-off download fails this check, is listed, and the product is
  downloaded again. Zips verified by an earlier run are not reopened.
  `--trust-existing` skips the check.
- An acquisition that is on disk in another processing version than the
  catalogue's newest is left as it is. `--include-duplicates` downloads every
  version the catalogue lists.
- Products found outside their place in the layout stay where they are, and
  the manifest records their real path. `--migrate-layout` moves them into
  place (and renames `<NAME>.SAFE.zip` to `<NAME>.zip`); try it with
  `--dry-run` first.

```bash
# what is missing from an existing archive of tile 35TNK? (no login needed)
python s2download_v2.py --tiles 35TNK --start 2015-06-01 --end 2026-12-31 \
    --dest /data/s2_archive --mode zip --no-extract --dry-run
```

The dry run prints how many products are on disk and how many are pending,
and writes the manifest; the rows with `status == "pending"` are the missing
products.

## Which products are downloaded

Products are selected by tile (`--tiles`), sensing date (`--start` and `--end`,
both inclusive, UTC: `--end 2025-12-31` takes the images of 31 December too)
and product type (`--product-type`, default `S2MSI2A`
for Level-2A; `S2MSI1C` for Level-1C). Optional filters: `--orbits` (relative
orbit numbers) and `--max-cloud` (tile-level cloud cover in percent).

For each tile, relative orbit and sensing date, one product is *canonical*:
the one with the highest processing baseline; baseline `N9999` loses to any
regular baseline, and ties go to the most recently generated product. The
other versions stay in the census listing with `canonical = False` and are
downloaded only with `--include-duplicates`.

## The manifest

`DEST/scenes.parquet` (or `--manifest PATH`; a `.csv` path writes CSV) has one
row per product. It is rewritten after every product, and rows from earlier
runs with other tiles or dates are kept.

| Column | Meaning |
|---|---|
| `product_id`, `name` | Catalogue id and product name |
| `satellite`, `level`, `tile`, `rel_orbit` | Parsed from the product name |
| `sensing_utc`, `sensing_date`, `year` | Sensing time (UTC) and its calendar year |
| `baseline`, `generated_utc` | Processing baseline and processing time |
| `canonical`, `duplicate_of` | Result of the deduplication |
| `cloud_cover` | Tile-level cloud cover from the catalogue (%) |
| `s3_path`, `s3_uri` | Location in the CDSE S3 archive |
| `content_length_zip`, `md5_zip`, `blake3_zip` | Size and checksums of the product as listed in the catalogue |
| `attr_*` | All other catalogue attributes, unchanged |
| `status` | `pending`, `complete` or `failed` |
| `local_path` | Where the product is (or will be) on disk |
| `local_files`, `local_bytes` | Files and bytes found at verification |
| `downloaded_at` | UTC time the product was completed |
| `md5_local`, `md5_verified` | Zip mode: MD5 of the downloaded zip, and whether it matched `md5_zip` |

```python
import pandas as pd
scenes = pd.read_parquet("/data/s2_archive/scenes.parquet")
clear = scenes[(scenes.status == "complete") & (scenes.cloud_cover < 20)]
```

## Resuming and exit codes

- A product is complete when its `.done` file (extracted) or its zip
  (`--no-extract`) exists. The manifest is a record, not the source of truth:
  if you delete the manifest, the next run recognises what is on disk; if you
  delete a product, the next run downloads it again and says so.
- A failed product (network error, checksum mismatch, incomplete folder) is
  marked `failed`, leaves no partial zip behind, and does not stop the run.
- In S3 mode, files already on disk with the right size are not fetched again.

| Exit code | Meaning |
|---|---|
| 0 | Everything requested is complete |
| 1 | The catalogue returned no products |
| 2 | Wrong arguments, missing credentials, or the catalogue rejected the query |
| 3 | Some products failed; run the same command again |
| 130 | Interrupted with Ctrl-C |

## CDSE limits

As documented by CDSE in December 2026
([Quotas & Limitations](https://documentation.dataspace.copernicus.eu/Quotas.html)),
a general user gets 4 concurrent connections at 20 MB/s each and 12 TB of
transfer per rolling 30 days; above that the speed drops to 1 MB/s on one
connection. `--workers` defaults to 4 for that reason. Check the page for
current values.

The catalogue returns at most 1000 products per page and does not page past
10 000 results; the scripts continue such a query from the sensing time of
the last product received.

## Troubleshooting

| Message | What to do |
|---|---|
| `AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY not set` | Generate S3 keys (see Credentials) and export them |
| `CDSE login failed: 401` | Wrong user name or password, or the account uses two-factor authentication (use `--mode s3`) |
| `MD5 mismatch` | The transfer was damaged; run again. If every product fails this way, download with `--no-md5-check` and compare `md5_local` with `md5_zip` in the manifest |
| `verification failed ... MTD_MSIL2A.xml missing?` | The folder is incomplete; run again |
| `the catalogue rejected the request (400)` | Check the dates (`YYYY-MM-DD`) and tile ids (`35TPK`) |
| Very slow transfer | You may be over the monthly transfer quota (see CDSE limits) |
| `WARNING: about N GB pending but only M GB free` | Free disk space or choose another `--dest` before the disk fills |

## Use from Python

```python
from cdse_odata import build_filter, fetch_records

records = fetch_records(build_filter("2025-06-01", "2025-07-01", tiles=["35TPK"]))
for r in records:
    if r["canonical"]:
        print(r["name"], r["cloud_cover"], r["s3_uri"])
```

## Tests

```bash
pip install -e ".[dev]"
pytest
ruff check .
```

The tests do not contact CDSE. The catalogue and the zip download are
replaced by fakes; S3 mode runs against a local S3 server
([moto](https://github.com/getmoto/moto)) with the real `boto3` code and, if
`s5cmd` is installed, the real `s5cmd` command.

## Data terms and disclaimer

Copernicus Sentinel data are free and open under the Copernicus data policy;
when you publish results, credit them as required there (for example
"Contains modified Copernicus Sentinel data [year]"). This project is not
affiliated with or endorsed by ESA, the European Commission or the CDSE
operators. Use of the CDSE services is subject to their terms and quotas.

## License

MIT, see [LICENSE](LICENSE).
