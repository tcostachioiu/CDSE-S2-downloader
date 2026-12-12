#!/usr/bin/env python3
"""
s2download_v2.py — bulk, resumable download of full Sentinel-2 products from
the Copernicus Data Space Ecosystem (CDSE), with a provenance manifest.

Version 2 never downloads what is already on disk: before anything else it
scans --dest, in every folder, for products (<NAME>.zip, <NAME>.SAFE.zip or a
finished <NAME>.SAFE folder) and leaves those out, whatever folder they are in
and whether or not a manifest lists them. An acquisition held in another
processing version than the newest one is left out as well.

Flow
----
1. Query the public OData catalogue for the requested tiles + date range.
2. Deduplicate to one canonical product per (tile, orbit, sensing date)
   — highest nominal processing baseline wins.
3. Scan DEST for products already there and drop them from the list.
   Download each remaining product into DEST/<layout>/ (default layout: the
   calendar year of sensing), either
     --mode s3   the SAFE directory tree from the eodata S3 archive
                 (s5cmd, or boto3 as a fallback), or
     --mode zip  the product zip from the OData download endpoint, checked
                 against the catalogue MD5, then extracted (or kept as a zip
                 with --no-extract).
4. Verify, mark the product complete and update the manifest
   (DEST/scenes.parquet). Re-running the same command resumes.

Credentials (environment variables; never passed on the command line)
---------------------------------------------------------------------
--mode s3    AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY: CDSE S3 keys from
             https://eodata-s3keysmanager.dataspace.copernicus.eu
--mode zip   CDSE_USERNAME / CDSE_PASSWORD: your dataspace.copernicus.eu login
The catalogue query itself needs no credentials, so --dry-run works bare.

Examples
--------
# See what would be downloaded (no credentials needed):
python s2download_v2.py --tiles 35TPK --start 2025-01-01 --end 2025-12-31 \\
    --dest /data/s2_archive --dry-run

# SAFE trees over S3, 4 parallel transfers:
python s2download_v2.py --tiles 35TPK --start 2025-01-01 --end 2025-12-31 \\
    --dest /data/s2_archive

# MD5-verified zips, kept zipped, one folder per tile and year:
python s2download_v2.py --tiles 35TPK 35TPL --start 2016-01-01 --end 2025-12-31 \\
    --dest /data/s2_archive --mode zip --no-extract --layout "T{tile}/{year}"

Exit codes: 0 all done, 1 nothing found, 2 usage/credentials/catalogue error,
3 some products failed (re-run to retry), 130 interrupted.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import os
import re
import shutil
import subprocess
import sys
import time
import zipfile
from pathlib import Path, PurePosixPath
from typing import Any, Dict, List, Mapping, Optional, Tuple
from urllib.parse import urljoin, urlparse

import pandas as pd
import requests

from cdse_odata import (
    CdseError,
    __version__,
    build_filter,
    fetch_records,
    parse_product_name,
)

S3_ENDPOINT = os.environ.get("CDSE_S3_ENDPOINT",
                             "https://eodata.dataspace.copernicus.eu")
TOKEN_URL = ("https://identity.dataspace.copernicus.eu/auth/realms/CDSE/"
             "protocol/openid-connect/token")
ZIP_URL = "https://download.dataspace.copernicus.eu/odata/v1/Products({pid})/$value"
TRUSTED_DOMAIN = "dataspace.copernicus.eu"   # hosts that may see the token
REDIRECT_CODES = (301, 302, 303, 307, 308)
MAX_REDIRECTS = 8

DEFAULT_LAYOUT = "{year}"
LAYOUT_FIELDS = ("year", "month", "tile", "orbit", "satellite", "level")
LAYOUT_PLACEHOLDERS = ", ".join("{" + f + "}" for f in LAYOUT_FIELDS)

# Columns the downloader adds to the catalogue record, with their dtypes.
STATE_COLUMNS = {
    "local_files": "Int64",
    "local_bytes": "Int64",
    "md5_verified": "boolean",
    "md5_local": "object",
    "downloaded_at": "object",
}
OBSOLETE_COLUMNS = ("season", "season_dir", "year_dir")  # of earlier versions

# A product on disk: <NAME>.zip, <NAME>.SAFE.zip (file) or <NAME>.SAFE (folder)
PRODUCT_ON_DISK = re.compile(
    r"^(S2[A-D]_MSI(?:L1C|L2A)_\d{8}T\d{6}_N\d{4}_R\d{3}_T[0-9]{2}[A-Z]{3}"
    r"_\d{8}T\d{6})(\.SAFE)?(\.zip)?$", re.IGNORECASE)


# --------------------------------------------------------------------------- #
# Zip mode: OAuth2 token + OData download endpoint (same zips as the web UI)
# --------------------------------------------------------------------------- #
class CdseToken:
    """CDSE access token with automatic refresh (tokens live ~10 minutes)."""

    def __init__(self, username: str, password: str):
        self._user, self._pass = username, password
        self._tok: Optional[str] = None
        self._refresh: Optional[str] = None
        self._exp = 0.0

    def _request(self, data: Dict[str, str]) -> None:
        r = requests.post(TOKEN_URL, data={**data, "client_id": "cdse-public"},
                          timeout=30)
        r.raise_for_status()
        j = r.json()
        self._tok = j["access_token"]
        self._refresh = j.get("refresh_token")
        self._exp = time.time() + float(j.get("expires_in", 600))

    def get(self, force_new: bool = False) -> str:
        if not force_new and self._tok and time.time() < self._exp - 60:
            return self._tok
        if self._refresh and not force_new:
            try:
                self._request({"grant_type": "refresh_token",
                               "refresh_token": self._refresh})
                return self._tok  # type: ignore[return-value]
            except requests.RequestException:
                pass  # fall through to password grant
        self._request({"grant_type": "password",
                       "username": self._user, "password": self._pass})
        return self._tok  # type: ignore[return-value]


def _may_see_token(url: str) -> bool:
    u = urlparse(url)
    host = (u.hostname or "").lower()
    return u.scheme == "https" and (
        host == TRUSTED_DOMAIN or host.endswith("." + TRUSTED_DOMAIN))


def _fetch_once(product_id: str, out_path: Path, token: CdseToken,
                chunk: int) -> str:
    """One attempt at streaming a product zip; returns the MD5 of the bytes."""
    url = ZIP_URL.format(pid=product_id)
    md5 = hashlib.md5(usedforsecurity=False)
    refreshed = False
    hops = 0
    with requests.Session() as sess:
        # Redirects are followed by hand: the Authorization header has to
        # survive a change of host inside CDSE (requests would drop it), and
        # must not be sent to a host outside it.
        while True:
            headers = ({"Authorization": f"Bearer {token.get()}"}
                       if _may_see_token(url) else {})
            r = sess.get(url, headers=headers, stream=True,
                         allow_redirects=False, timeout=(30, 300))
            if r.status_code in REDIRECT_CODES:
                location = r.headers.get("Location")
                r.close()
                hops += 1
                if not location or hops > MAX_REDIRECTS:
                    raise RuntimeError("too many redirects from the download "
                                       "service")
                url = urljoin(url, location)
                continue
            if r.status_code == 401 and not refreshed:
                r.close()
                token.get(force_new=True)
                refreshed = True
                continue
            break
        try:
            r.raise_for_status()
            with open(out_path, "wb") as f:
                for part in r.iter_content(chunk):
                    f.write(part)
                    md5.update(part)
        finally:
            r.close()
    return md5.hexdigest()


def fetch_product_zip(product_id: str, out_path: Path, token: CdseToken,
                      chunk: int = 8 * 1024 * 1024, retries: int = 3) -> str:
    """
    Stream one product zip to out_path and return the MD5 hex digest of the
    downloaded bytes. Network errors, 429 and 5xx answers are retried.
    """
    retries = max(1, retries)
    for attempt in range(1, retries + 1):
        try:
            return _fetch_once(product_id, out_path, token, chunk)
        except requests.RequestException as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            permanent = (status is not None and 400 <= status < 500
                         and status not in (408, 429))
            if permanent or attempt == retries:
                raise
            wait = min(15 * 2 ** (attempt - 1), 120)
            print(f"  [retry {attempt}/{retries - 1}] {exc} — waiting {wait}s")
            time.sleep(wait)
    raise AssertionError("unreachable")  # pragma: no cover


def extract_product_zip(zip_path: Path, folder: Path, expect_safe: str) -> Path:
    """Extract the product zip into folder; return the .SAFE directory."""
    with zipfile.ZipFile(zip_path) as z:
        names = z.namelist()
        for n in names:
            if n.startswith(("/", "\\")) or ".." in PurePosixPath(n).parts:
                raise RuntimeError(f"suspicious path in zip: {n}")
        z.extractall(folder)
    safe_dir = folder / expect_safe
    if not safe_dir.is_dir():
        # some zips wrap the SAFE under a single top-level dir with other name
        tops = {PurePosixPath(n).parts[0] for n in names if PurePosixPath(n).parts}
        if len(tops) == 1:
            safe_dir = folder / tops.pop()
    if not safe_dir.is_dir():
        raise RuntimeError("could not locate extracted .SAFE directory")
    return safe_dir


# --------------------------------------------------------------------------- #
# S3 mode engines
# --------------------------------------------------------------------------- #
def have_s5cmd() -> bool:
    return shutil.which("s5cmd") is not None


def download_s5cmd(s3_uri: str, dest: Path, workers: int) -> None:
    """Download one SAFE prefix with s5cmd, preserving its directory tree."""
    dest.mkdir(parents=True, exist_ok=True)
    cmd = [
        "s5cmd",
        "--endpoint-url", S3_ENDPOINT,
        "--numworkers", str(workers),
        "cp",
        # resume: skip files already on disk unless their size differs
        "--no-clobber", "--if-size-differ",
        s3_uri.rstrip("/") + "/*",
        str(dest) + os.sep,
    ]
    subprocess.run(cmd, check=True)


def download_boto3(s3_uri: str, dest: Path) -> None:
    """Fallback: sequential download of a SAFE prefix with boto3."""
    try:
        import boto3  # imported lazily so s5cmd users don't need it
    except ImportError:
        raise CdseError(
            "neither s5cmd nor boto3 is available. Install s5cmd "
            "(https://github.com/peak/s5cmd) or `pip install boto3`.") from None

    bucket, _, prefix = s3_uri.removeprefix("s3://").partition("/")
    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
        region_name=os.environ.get("AWS_REGION", "default"),
    )
    paginator = s3.get_paginator("list_objects_v2")
    prefix = prefix.rstrip("/") + "/"
    n = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            rel = obj["Key"].removeprefix(prefix)
            if not rel or rel.endswith("/"):
                continue
            n += 1
            target = dest / rel
            if target.is_file() and target.stat().st_size == obj["Size"]:
                continue  # resume: already there
            target.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(bucket, obj["Key"], str(target))
    if n == 0:
        raise RuntimeError(f"no objects found under {s3_uri}")


# --------------------------------------------------------------------------- #
# Verification
# --------------------------------------------------------------------------- #
def product_level(product_type: str) -> str:
    return "L2A" if product_type.upper().endswith("2A") else "L1C"


def verify_safe(safe_dir: Path, level: str) -> Dict[str, Any]:
    """Check an extracted product: main metadata file present, files counted."""
    mtd = safe_dir / f"MTD_MSI{level}.xml"
    files = [p for p in safe_dir.rglob("*") if p.is_file()]
    return {
        "verified": mtd.exists() and len(files) > 5,
        "local_files": len(files),
        "local_bytes": sum(p.stat().st_size for p in files),
    }


def verify_zip(zip_path: Path, level: str) -> Dict[str, Any]:
    """Check a product zip without extracting it (reads the central directory)."""
    try:
        with zipfile.ZipFile(zip_path) as z:
            names = [i.filename for i in z.infolist() if not i.is_dir()]
    except zipfile.BadZipFile:
        names = []
    mtd = f"MTD_MSI{level}.xml"
    return {
        "verified": len(names) > 5 and any(
            PurePosixPath(n).name == mtd for n in names),
        "local_files": len(names),
        "local_bytes": zip_path.stat().st_size,
    }


# --------------------------------------------------------------------------- #
# Archive layout
# --------------------------------------------------------------------------- #
def validate_layout(layout: str) -> str:
    """Check a --layout template; returns it with forward slashes."""
    layout = layout.strip().replace("\\", "/").strip("/")
    try:
        sample = layout.format(**{f: "x" for f in LAYOUT_FIELDS})
    except (KeyError, IndexError, ValueError):
        raise CdseError(
            f"invalid --layout {layout!r}: use folders separated by '/' and "
            f"the placeholders {LAYOUT_PLACEHOLDERS}"
        ) from None
    if ".." in PurePosixPath(sample).parts or ":" in sample:
        raise CdseError("--layout must be a relative path inside --dest.")
    return layout


def layout_dir(layout: str, rec: Mapping[str, Any]) -> Path:
    """Folder (relative to DEST) of a product under a layout template."""
    rel = layout.format(
        year=str(int(rec["year"])),
        month=str(rec["sensing_date"])[5:7],
        tile=rec["tile"],
        orbit=f"{int(rec['rel_orbit']):03d}",
        satellite=rec["satellite"],
        level=rec["level"],
    )
    return Path(*PurePosixPath(rel).parts)


def item_name(product_name: str, as_zip: bool) -> str:
    return product_name.removesuffix(".SAFE") + (".zip" if as_zip else ".SAFE")


def is_present(path: Path) -> bool:
    """
    A zip gets its final name only after it passed the checks, so the file
    is its own completion marker; an extracted product carries a .done file.
    """
    if path.suffix == ".zip":
        return path.is_file()
    return (path / ".done").exists()


def _same_path(a: Path, b: Path) -> bool:
    return a.resolve() == b.resolve()


def scan_existing(dest: Path, known_good: Optional[set] = None,
                  trust: bool = False) -> Tuple[Dict[str, List[Path]], Dict[str, List[Path]]]:
    """
    Walk every folder under dest and collect the products already there.

    Returns (found, skipped): found maps a product name (no extension) to the
    paths holding it; skipped lists what looked like a product but does not
    count: 'bad_zip' (the zip cannot be read or lacks its metadata file, e.g.
    a cut-off download) and 'unfinished_safe' (a .SAFE folder with no .done
    marker). Zips are opened to check them unless `trust` is set or the path
    is in `known_good` (verified by an earlier run). Symbolic links to
    folders are not followed.
    """
    known_good = known_good or set()
    found: Dict[str, List[Path]] = {}
    skipped: Dict[str, List[Path]] = {"bad_zip": [], "unfinished_safe": []}
    for root, dirs, files in os.walk(dest):
        here = Path(root)
        keep = []
        for d in sorted(dirs):
            m = PRODUCT_ON_DISK.match(d)
            if m and m.group(2) and not m.group(3):      # <NAME>.SAFE folder
                path = here / d
                if (path / ".done").exists():
                    found.setdefault(m.group(1), []).append(path)
                else:
                    skipped["unfinished_safe"].append(path)
            else:
                keep.append(d)
        dirs[:] = keep                                    # never look inside a product
        for f in sorted(files):
            m = PRODUCT_ON_DISK.match(f)
            if not (m and m.group(3)):
                continue
            path = here / f
            level = "L1C" if "_MSIL1C_" in m.group(1).upper() else "L2A"
            if (trust or str(path.resolve()) in known_good
                    or verify_zip(path, level)["verified"]):
                found.setdefault(m.group(1), []).append(path)
            else:
                skipped["bad_zip"].append(path)
    return found, skipped


def pick_copy(copies: List[Path], target: Path) -> Path:
    """Of several copies of one product: the one in place, else the wanted form."""
    for c in copies:
        if _same_path(c, target):
            return c
    same_form = [c for c in copies if is_zip(c) == is_zip(target)]
    return (same_form or copies)[0]


def is_zip(path: Path) -> bool:
    return path.suffix.lower() == ".zip"


def acquisition_key(product_name: str) -> Optional[Tuple[str, int, str]]:
    p = parse_product_name(re.sub(r"(\.SAFE)?(\.zip)?$", "", product_name,
                                  flags=re.IGNORECASE))
    return (p["tile"], p["rel_orbit"], p["sensing_date"]) if p else None


def select_products(records: List[Dict[str, Any]], on_disk: Dict[str, List[Path]],
                    include_duplicates: bool) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """
    Choose the products of this run, one per acquisition: the catalogue's
    newest processing version, unless another version of that acquisition is
    already on disk — then the version on disk stands for it and nothing is
    downloaded. With include_duplicates every catalogue entry is selected.
    """
    stats = {"other_version": 0, "unlisted_version": 0}
    if include_duplicates:
        return list(records), stats
    stem = lambda r: r["name"].removesuffix(".SAFE")       # noqa: E731
    disk_keys = {acquisition_key(n) for n in on_disk}
    groups: Dict[Any, List[Dict[str, Any]]] = {}
    for r in records:
        groups.setdefault((r["tile"], r["rel_orbit"], r["sensing_date"]), []).append(r)
    chosen: List[Dict[str, Any]] = []
    for key, group in groups.items():
        canon = next(r for r in group if r["canonical"])
        if stem(canon) in on_disk:
            chosen.append(canon)
            continue
        held = [r for r in group if stem(r) in on_disk]
        if held:
            chosen.append(max(held, key=lambda r: (r["baseline_num"], r["generated_utc"])))
            stats["other_version"] += 1
        elif key in disk_keys:        # on disk in a version the catalogue no longer lists
            stats["unlisted_version"] += 1
        else:
            chosen.append(canon)
    chosen.sort(key=lambda r: (r["tile"], r["sensing_utc"], r["rel_orbit"]))
    return chosen, stats


def move_product(found: Path, target: Path) -> None:
    """Rename a completed product into the current layout (same filesystem)."""
    target.parent.mkdir(parents=True, exist_ok=True)
    found.rename(target)
    if not is_zip(found):
        kept_zip = found.with_suffix(".zip")  # left by --keep-zips
        new_zip = target.with_suffix(".zip")
        if kept_zip.is_file() and not new_zip.exists():
            kept_zip.rename(new_zip)
    try:
        found.parent.rmdir()  # only succeeds once the folder is empty
    except OSError:
        pass


# --------------------------------------------------------------------------- #
# Manifest
# --------------------------------------------------------------------------- #
def save_manifest(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    if path.suffix == ".csv":
        df.to_csv(tmp, index=False)
    else:
        df.to_parquet(tmp, index=False)
    tmp.replace(path)


def load_manifest(path: Path) -> Optional[pd.DataFrame]:
    if not path.exists():
        return None
    df = pd.read_csv(path) if path.suffix == ".csv" else pd.read_parquet(path)
    if "name" not in df.columns:
        raise CdseError(f"{path} exists but is not a manifest written by this "
                        "tool (no 'name' column). Use another --manifest path.")
    return df.drop(columns=[c for c in OBSOLETE_COLUMNS if c in df.columns])


def _typed(df: pd.DataFrame) -> pd.DataFrame:
    for col, dtype in STATE_COLUMNS.items():
        if col in df.columns:
            df[col] = df[col].astype(dtype)
        else:
            df[col] = pd.Series([None] * len(df), index=df.index, dtype=dtype)
    return df


def plan_manifest(todo: List[Dict[str, Any]], prev: Optional[pd.DataFrame],
                  dest: Path, layout: str, as_zip: bool, migrate: bool,
                  dry_run: bool, on_disk: Dict[str, List[Path]]
                  ) -> Tuple[pd.DataFrame, Dict[str, int]]:
    """
    Build the manifest for this run: one row per selected product, 'complete'
    when a copy was found on disk (anywhere under dest, zip or finished SAFE
    folder) and 'pending' otherwise, followed by the rows of earlier runs
    that this query does not cover (other tiles or dates), carried over
    unchanged.
    """
    prev_rows: Dict[str, Dict[str, Any]] = {}
    if prev is not None:
        prev_rows = (prev.drop_duplicates("name", keep="last")
                     .set_index("name").to_dict("index"))
    stats = {"moved": 0, "elsewhere": 0, "vanished": 0}
    rows: List[Dict[str, Any]] = []
    for rec in todo:
        row = dict(rec)
        old = prev_rows.get(rec["name"], {})
        was_complete = old.get("status") == "complete"
        target = dest / layout_dir(layout, rec) / item_name(rec["name"], as_zip)
        copies = on_disk.get(rec["name"].removesuffix(".SAFE"), [])
        found = pick_copy(copies, target) if copies else None
        if found is None and was_complete and isinstance(old.get("local_path"), str):
            recorded = Path(old["local_path"])      # an archive kept outside dest
            if is_present(recorded):
                found = recorded
        if found is None:
            row.update(local_path=str(target), status="pending")
            stats["vanished"] += int(was_complete)
        else:
            if not _same_path(found, target):
                inside = dest.resolve() in found.resolve().parents
                same_form = is_zip(found) == is_zip(target)
                if (migrate and not dry_run and inside and same_form
                        and not target.exists()):
                    move_product(found, target)
                    found = target
                    stats["moved"] += 1
                else:
                    stats["elsewhere"] += 1
            row.update(local_path=str(found), status="complete")
            row.update({c: old[c] for c in STATE_COLUMNS if c in old})
        rows.append(row)

    df = pd.DataFrame(rows)
    if prev is not None:
        others = prev[~prev["name"].isin(df["name"])]
        if len(others):
            df = pd.concat([df, others], ignore_index=True)
    return _typed(df), stats


# --------------------------------------------------------------------------- #
# One product
# --------------------------------------------------------------------------- #
def download_product(rec: Mapping[str, Any], target: Path, engine: str, *,
                     level: str, token: Optional[CdseToken] = None,
                     workers: int = 4, no_extract: bool = False,
                     keep_zips: bool = False, check_md5: bool = True,
                     retries: int = 3) -> Dict[str, Any]:
    """
    Download and verify one product. Returns the final path plus the values
    for the manifest; raises on any failure (nothing is marked complete).
    """
    out: Dict[str, Any] = {"md5_verified": None, "md5_local": None}
    if engine == "zip":
        assert token is not None
        folder = target.parent
        folder.mkdir(parents=True, exist_ok=True)
        zip_path = folder / item_name(rec["name"], as_zip=True)
        part = zip_path.with_name(zip_path.name + ".part")
        try:
            digest = fetch_product_zip(rec["product_id"], part, token,
                                       retries=retries).lower()
            out["md5_local"] = digest
            expected = rec.get("md5_zip")
            expected = expected.lower() if isinstance(expected, str) else ""
            if not expected:
                print("  (no MD5 in the catalogue for this product — "
                      "checksum not compared)")
            elif check_md5:
                out["md5_verified"] = digest == expected
                if digest != expected:
                    raise RuntimeError(
                        f"MD5 mismatch: got {digest}, catalogue says "
                        f"{expected} — zip deleted, will retry on re-run")
            if no_extract:
                v = verify_zip(part, level)
                if not v["verified"]:
                    raise RuntimeError(
                        f"zip check failed ({v['local_files']} entries, "
                        f"MTD_MSI{level}.xml expected) — zip deleted, will "
                        "retry on re-run")
                part.replace(zip_path)
                return {**out, **v, "path": zip_path}
            part.replace(zip_path)
        finally:
            part.unlink(missing_ok=True)  # no-op once renamed
        safe_dir = extract_product_zip(zip_path, folder, target.name)
        if not keep_zips:
            zip_path.unlink()
    else:
        s3_uri = rec.get("s3_uri")
        if not isinstance(s3_uri, str) or not s3_uri:
            raise RuntimeError("the catalogue gives no S3 path for this "
                               "product; try --mode zip")
        if engine == "s5cmd":
            download_s5cmd(s3_uri, target, workers)
        else:
            download_boto3(s3_uri, target)
        safe_dir = target

    v = verify_safe(safe_dir, level)
    if not v["verified"]:
        raise RuntimeError(
            f"verification failed ({v['local_files']} files) — "
            f"MTD_MSI{level}.xml missing?")
    (safe_dir / ".done").touch()
    return {**out, **v, "path": safe_dir}


# --------------------------------------------------------------------------- #
# Command line
# --------------------------------------------------------------------------- #
def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tiles", nargs="+", required=True, metavar="TILE",
                    help="MGRS tiles, e.g. 35TPK 35TPL (a leading T is accepted)")
    ap.add_argument("--start", required=True, help="YYYY-MM-DD (inclusive)")
    ap.add_argument("--end", required=True, help="YYYY-MM-DD (inclusive: the whole day)")
    ap.add_argument("--orbits", nargs="*", type=int, default=None,
                    help="keep only these relative orbits (e.g. 93 136)")
    ap.add_argument("--product-type", default="S2MSI2A",
                    help="default S2MSI2A (L2A); use S2MSI1C for L1C")
    ap.add_argument("--dest", required=True, help="archive root directory")
    ap.add_argument("--layout", default=DEFAULT_LAYOUT, metavar="TEMPLATE",
                    help="folder of a product below --dest (default: "
                         "'{year}', the calendar year of sensing). "
                         f"Placeholders: {LAYOUT_PLACEHOLDERS}; "
                         "e.g. 'T{tile}/{year}' or '{tile}/{year}/{month}'")
    ap.add_argument("--manifest", default=None,
                    help="parquet/csv manifest path "
                         "(default: <dest>/scenes.parquet)")
    ap.add_argument("--mode", choices=["s3", "zip"], default="s3",
                    help="s3 (default): SAFE tree from the eodata S3 archive, "
                         "needs AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY. "
                         "zip: product zips from the OData download endpoint "
                         "(same as the web UI), verified against the catalogue "
                         "MD5, then extracted; needs CDSE_USERNAME/"
                         "CDSE_PASSWORD. zip mode is sequential.")
    ap.add_argument("--no-extract", action="store_true",
                    help="zip mode: keep each verified product as "
                         "<NAME>.zip and do not extract it "
                         "(local_path in the manifest points at the zip)")
    ap.add_argument("--keep-zips", action="store_true",
                    help="zip mode: keep the verified .zip next to the "
                         "extracted .SAFE instead of deleting it")
    ap.add_argument("--no-md5-check", action="store_true",
                    help="zip mode: do not compare the downloaded zip with "
                         "the catalogue MD5 (the local MD5 is still recorded)")
    ap.add_argument("--retries", type=int, default=3,
                    help="zip mode: attempts per product on network errors "
                         "(default 3)")
    ap.add_argument("--engine", choices=["auto", "s5cmd", "boto3", "runfile"],
                    default="auto",
                    help="s3 mode only; 'runfile' writes an s5cmd batch file "
                         "and exits")
    ap.add_argument("--workers", type=int, default=4,
                    help="parallel transfer streams for s5cmd (default 4, "
                         "the CDSE limit of concurrent connections)")
    ap.add_argument("--include-duplicates", action="store_true",
                    help="download every processing version of an "
                         "acquisition (default: one per acquisition, and none "
                         "when any version of it is already on disk)")
    ap.add_argument("--trust-existing", action="store_true",
                    help="count every product zip found under --dest as "
                         "complete without opening it (default: each zip not "
                         "verified by an earlier run is opened and checked, "
                         "which catches cut-off downloads)")
    ap.add_argument("--max-cloud", type=float, default=None,
                    help="skip products with tile-level cloudCover above this "
                         "percentage (archive builders usually keep everything)")
    ap.add_argument("--migrate-layout", action="store_true",
                    help="move the products found under --dest in another "
                         "folder, or named <NAME>.SAFE.zip, to their place "
                         "and name in the current layout. A rename, no "
                         "re-download.")
    ap.add_argument("--dry-run", action="store_true",
                    help="query + manifest only, no downloads")
    ap.add_argument("--version", action="version", version=__version__)
    return ap


def resolve_engine(args: argparse.Namespace) -> str:
    if args.mode == "zip":
        return "zip"
    if args.engine == "auto":
        return "s5cmd" if have_s5cmd() else "boto3"
    if args.engine == "s5cmd" and not have_s5cmd():
        raise CdseError("s5cmd was not found on PATH "
                        "(https://github.com/peak/s5cmd/releases).")
    return args.engine


def login_from_env() -> CdseToken:
    user = os.environ.get("CDSE_USERNAME")
    password = os.environ.get("CDSE_PASSWORD")
    if not (user and password):
        raise CdseError(
            "zip mode needs CDSE_USERNAME / CDSE_PASSWORD (your "
            "dataspace.copernicus.eu login) in the environment.\n"
            "Accounts with two-factor authentication cannot use the password "
            "grant — use --mode s3 instead.")
    token = CdseToken(user, password)
    try:
        token.get()
    except requests.RequestException as exc:
        raise CdseError(
            f"CDSE login failed: {exc}\nCheck CDSE_USERNAME / CDSE_PASSWORD; "
            "accounts with two-factor authentication must use --mode s3."
        ) from None
    return token


def require_s3_keys() -> None:
    if not (os.environ.get("AWS_ACCESS_KEY_ID")
            and os.environ.get("AWS_SECRET_ACCESS_KEY")):
        raise CdseError(
            "AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY not set.\n"
            "Generate CDSE S3 keys at "
            "https://eodata-s3keysmanager.dataspace.copernicus.eu "
            "and export them, then re-run.")


def write_runfile(pending: pd.DataFrame, dest: Path, workers: int) -> Path:
    runfile = dest / "s5cmd_run.txt"
    with open(runfile, "w", encoding="utf-8") as f:
        for _, r in pending.iterrows():
            f.write(f'cp --no-clobber --if-size-differ "{r["s3_uri"]}/*" '
                    f'"{r["local_path"]}/"\n')
    print(f"\ns5cmd batch file written: {runfile}\nRun it with:\n"
          f"  s5cmd --endpoint-url {S3_ENDPOINT} "
          f"--numworkers {workers} run {runfile}\n"
          "Products fetched this way are not verified or marked complete.")
    return runfile


def run(args: argparse.Namespace) -> int:
    layout = validate_layout(args.layout)
    dest = Path(args.dest)
    manifest_path = Path(args.manifest) if args.manifest else dest / "scenes.parquet"

    # ---- 1. catalogue query + dedupe ----------------------------------------
    filt = build_filter(args.start, args.end, tiles=args.tiles,
                        product_type=args.product_type,
                        max_cloud=args.max_cloud)
    print("OData filter:\n ", filt, "\n\nQuerying catalogue…")
    records = fetch_records(filt)
    if args.orbits:
        records = [r for r in records if r["rel_orbit"] in set(args.orbits)]
    if not records:
        print("No products found.")
        return 1
    n_canon = sum(r["canonical"] for r in records)
    print(f"\nCatalogue entries: {len(records)}  |  acquisitions: {n_canon}")

    # ---- 2. what is already on disk, anywhere under dest ----------------------
    dest.mkdir(parents=True, exist_ok=True)
    prev = load_manifest(manifest_path)
    known_good: set = set()
    if prev is not None and {"status", "local_path"} <= set(prev.columns):
        ok = prev[(prev["status"] == "complete") & prev["local_path"].notna()]
        known_good = {str(Path(p).resolve()) for p in ok["local_path"]}
    print(f"Scanning {dest} for products already on disk…")
    on_disk, skipped = scan_existing(dest, known_good, args.trust_existing)
    print(f"  {len(on_disk)} products found on disk.")
    for kind, label in (("bad_zip", "zip files cannot be read as a product "
                                    "(cut-off download?) and are not counted"),
                        ("unfinished_safe", ".SAFE folders have no .done "
                                            "marker and are not counted")):
        if skipped[kind]:
            print(f"  NOTE: {len(skipped[kind])} {label}:")
            for path in skipped[kind][:10]:
                print(f"    {path}")
            if len(skipped[kind]) > 10:
                print(f"    … and {len(skipped[kind]) - 10} more")

    todo, held = select_products(records, on_disk, args.include_duplicates)
    if held["other_version"] or held["unlisted_version"]:
        n = held["other_version"] + held["unlisted_version"]
        print(f"  {n} acquisitions are on disk in another processing version "
              "than the catalogue's newest; they are kept as they are "
              "(--include-duplicates downloads every version).")

    # ---- 3. manifest: what is complete, what is pending ------------------------
    df, stats = plan_manifest(todo, prev, dest, layout, args.no_extract,
                              args.migrate_layout, args.dry_run, on_disk)
    current = df["name"].isin({r["name"] for r in todo})
    n_done = int((current & (df["status"] == "complete")).sum())
    n_done += held["unlisted_version"]
    n_all = len(todo) + held["unlisted_version"]
    print(f"Already on disk: {n_done} of {n_all}  |  to download: {n_all - n_done}")
    if stats["moved"]:
        print(f"Layout migration: moved {stats['moved']} products into "
              f"'{layout}' folders.")
    if stats["elsewhere"]:
        print(f"NOTE: {stats['elsewhere']} of the products on disk are not at "
              f"their place in the '{layout}' layout (another folder, or "
              "another name or form); they stay where they are and the "
              "manifest points at them. "
              + ("--dry-run: nothing moved." if args.migrate_layout else
                 "--migrate-layout moves those of the same form."))
    if stats["vanished"]:
        print(f"NOTE: {stats['vanished']} products marked complete in the "
              "manifest were not found on disk; they are pending again.")
    save_manifest(df, manifest_path)
    print(f"Manifest written: {manifest_path}")

    pending = df[current & (df["status"] == "pending")]
    need = pd.to_numeric(pending["content_length_zip"], errors="coerce").sum()
    if args.dry_run:
        print(f"\n--dry-run: {len(pending)} products pending "
              f"(~{need/1e9:,.0f} GB by catalogue size), nothing downloaded.")
        return 0
    if pending.empty:
        print("\nNothing to download.")
        return 0
    print(f"To download: {len(pending)} products, ~{need/1e9:,.0f} GB by "
          "catalogue size.")

    free = shutil.disk_usage(dest).free
    if need > free:
        print(f"WARNING: about {need/1e9:,.0f} GB pending but only "
              f"{free/1e9:,.0f} GB free under {dest}.")

    # ---- 4. engine + credentials ---------------------------------------------
    engine = resolve_engine(args)
    if engine == "runfile":
        write_runfile(pending, dest, args.workers)
        return 0
    token = login_from_env() if engine == "zip" else None
    if engine != "zip":
        require_s3_keys()
    level = product_level(args.product_type)

    # ---- 5. download + verify, one product at a time --------------------------
    n_ok = n_fail = 0
    finished: set = set()
    for i, (_, r) in enumerate(pending.iterrows(), 1):
        target = Path(r["local_path"])
        mask = df["name"] == r["name"]
        print(f"\n[{i}/{len(pending)}] {r['name']}  "
              f"(orbit R{int(r['rel_orbit']):03d}, N{r['baseline']})")
        if r["name"] in finished:  # one name listed twice by the catalogue
            print("  already complete — skipping.")
            continue
        try:
            res = download_product(
                r, target, engine, level=level, token=token,
                workers=args.workers, no_extract=args.no_extract,
                keep_zips=args.keep_zips, check_md5=not args.no_md5_check,
                retries=args.retries)
            df.loc[mask, "status"] = "complete"
            df.loc[mask, "local_path"] = str(res["path"])
            df.loc[mask, "local_files"] = res["local_files"]
            df.loc[mask, "local_bytes"] = res["local_bytes"]
            df.loc[mask, "downloaded_at"] = dt.datetime.now(
                dt.timezone.utc).isoformat(timespec="seconds")
            if res["md5_local"] is not None:
                df.loc[mask, "md5_local"] = res["md5_local"]
            if res["md5_verified"] is not None:
                df.loc[mask, "md5_verified"] = res["md5_verified"]
            n_ok += 1
            finished.add(r["name"])
            print(f"  OK — {res['local_files']} files, "
                  f"{res['local_bytes']/1e9:.2f} GB")
        except CdseError:
            raise
        except Exception as exc:  # noqa: BLE001 — one bad product must not stop the run
            n_fail += 1
            df.loc[mask, "status"] = "failed"
            print(f"  FAILED: {exc}")
        save_manifest(df, manifest_path)

    print(f"\nDone. complete: {n_ok}  failed: {n_fail}  "
          f"(re-run the same command to retry failures — it resumes).")
    return 0 if n_fail == 0 else 3


def main(argv: Optional[List[str]] = None) -> int:
    ap = build_parser()
    args = ap.parse_args(argv)
    if args.mode != "zip":
        for flag in ("no_extract", "keep_zips", "no_md5_check"):
            if getattr(args, flag):
                ap.error(f"--{flag.replace('_', '-')} only applies to --mode zip")
    try:
        return run(args)
    except CdseError as exc:
        print(f"\nERROR: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("\nInterrupted — re-run the same command to resume.",
              file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
