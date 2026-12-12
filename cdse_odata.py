"""
cdse_odata.py — shared helpers for querying the Copernicus Data Space Ecosystem
(CDSE) OData catalogue and parsing Sentinel-2 product names.

The catalogue is public (no authentication) at:
    https://catalogue.dataspace.copernicus.eu/odata/v1/Products

Design notes
------------
* The fields that matter for the manifest (tile, relative orbit, processing
  baseline, satellite, sensing time) are parsed from the *product name*,
  which has a stable, documented structure:

      S2B_MSIL2A_20230605T090559_N0509_R050_T35TMK_20230605T121623.SAFE
      ^^^ ^^^^^^^ ^^^^^^^^^^^^^^ ^^^^^ ^^^^ ^^^^^^
      sat  level   sensing start  base  rel.  MGRS tile
                                  line  orbit

  OData "Attributes" are also stored (as extra columns) but are never the
  only source of a critical field, so the scripts keep working even if CDSE
  renames an attribute.
* Pagination follows '@odata.nextLink'. The catalogue stops handing out next
  links once $skip would pass 10 000, so a longer result set is continued
  with a new query whose lower time bound is the sensing time of the last
  product seen.
"""

from __future__ import annotations

import datetime as dt
import re
import time
from typing import Any, Dict, Iterable, Iterator, List, Optional, Sequence

import requests

__version__ = "1.0.0"

ODATA_URL = "https://catalogue.dataspace.copernicus.eu/odata/v1/Products"
PAGE_SIZE = 1000          # CDSE maximum for $top
REQUEST_TIMEOUT = 120     # seconds
MAX_RETRIES = 5

# S2B_MSIL2A_20230605T090559_N0509_R050_T35TMK_20230605T121623
NAME_RE = re.compile(
    r"^(?P<sat>S2[A-D])_MSI(?P<level>L1C|L2A)_"
    r"(?P<sensing>\d{8}T\d{6})_"
    r"N(?P<baseline>\d{4})_"
    r"R(?P<orbit>\d{3})_"
    r"T(?P<tile>[0-9]{2}[A-Z]{3})_"
    r"(?P<generated>\d{8}T\d{6})"
)
TILE_RE = re.compile(r"^[0-9]{2}[A-Z]{3}$")
PRODUCT_TYPE_RE = re.compile(r"^[A-Za-z0-9_]+$")


class CdseError(RuntimeError):
    """A problem the user can act on: bad argument, rejected query, no login."""


# --------------------------------------------------------------------------- #
# Product names
# --------------------------------------------------------------------------- #
def parse_product_name(name: str) -> Optional[Dict[str, Any]]:
    """Parse a Sentinel-2 SAFE product name. Returns None if it doesn't match."""
    m = NAME_RE.match(name.removesuffix(".SAFE"))
    if not m:
        return None
    g = m.groupdict()
    sensing = dt.datetime.strptime(g["sensing"], "%Y%m%dT%H%M%S").replace(
        tzinfo=dt.timezone.utc
    )
    baseline_num = int(g["baseline"]) / 100.0  # N0509 -> 5.09
    return {
        "satellite": g["sat"],
        "level": g["level"],
        "sensing_utc": sensing,
        "sensing_date": sensing.date().isoformat(),
        "baseline": f"{baseline_num:05.2f}",
        "baseline_num": baseline_num,
        "rel_orbit": int(g["orbit"]),
        "tile": g["tile"],
        "generated_utc": dt.datetime.strptime(
            g["generated"], "%Y%m%dT%H%M%S"
        ).replace(tzinfo=dt.timezone.utc),
    }


def normalize_tile(tile: str) -> str:
    """'t35tpk', 'T35TPK' or '35TPK' -> '35TPK'; anything else is an error."""
    t = tile.strip().upper()
    if len(t) == 6 and t.startswith("T"):
        t = t[1:]
    if not TILE_RE.match(t):
        raise CdseError(
            f"{tile!r} is not an MGRS tile id (expected e.g. 35TPK or T35TPK)."
        )
    return t


def normalize_tiles(tiles: Optional[Iterable[str]]) -> Optional[List[str]]:
    if not tiles:
        return None
    out: List[str] = []
    for t in tiles:
        n = normalize_tile(t)
        if n not in out:
            out.append(n)
    return out


# --------------------------------------------------------------------------- #
# Query construction
# --------------------------------------------------------------------------- #
def _validate_date(label: str, value: str) -> str:
    """Require strict YYYY-MM-DD; a malformed date makes OData return 400."""
    try:
        # strptime alone accepts "2019-6-3"; require zero-padded round-trip
        if dt.datetime.strptime(value, "%Y-%m-%d").strftime("%Y-%m-%d") != value:
            raise ValueError
    except ValueError:
        raise CdseError(
            f"--{label} must be YYYY-MM-DD with two-digit month/day "
            f"(got {value!r}; e.g. 2019-06-03, not 2019-6-3)."
        ) from None
    return value


def bbox_to_wkt(bbox: Sequence[float]) -> str:
    """bbox = [min_lon, min_lat, max_lon, max_lat] -> closed WKT POLYGON."""
    x0, y0, x1, y1 = bbox
    if not (-180 <= x0 < x1 <= 180 and -90 <= y0 < y1 <= 90):
        raise CdseError(
            "--bbox must be MIN_LON MIN_LAT MAX_LON MAX_LAT in degrees, with "
            f"min < max (got {x0} {y0} {x1} {y1})."
        )
    return f"POLYGON(({x0} {y0},{x1} {y0},{x1} {y1},{x0} {y1},{x0} {y0}))"


def build_filter(
    start: str,
    end: str,
    tiles: Optional[Sequence[str]] = None,
    aoi_wkt: Optional[str] = None,
    product_type: str = "S2MSI2A",
    max_cloud: Optional[float] = None,
) -> str:
    """
    Build the OData $filter string (a plain conjunction of clauses).

    start / end : ISO dates (YYYY-MM-DD), both inclusive, in UTC: every product
                  sensed from 00:00 of `start` to the end of the `end` day.
    tiles       : MGRS tiles like ['35TMK'] (a leading 'T' is accepted);
                  OR-combined.
    aoi_wkt     : WKT POLYGON in lon/lat (EPSG:4326); used when tiles is None.
    """
    start = _validate_date("start", start)
    end = _validate_date("end", end)
    if start > end:
        raise CdseError(f"--start ({start}) must not be later than --end ({end}).")
    # the end day is included: the upper bound is the following midnight
    after_end = (dt.date.fromisoformat(end) + dt.timedelta(days=1)).isoformat()
    if not PRODUCT_TYPE_RE.match(product_type):
        raise CdseError(f"invalid product type {product_type!r} (e.g. S2MSI2A).")
    if max_cloud is not None and not 0 <= max_cloud <= 100:
        raise CdseError("--max-cloud is a percentage between 0 and 100.")
    tiles = normalize_tiles(tiles)

    parts = [
        "Collection/Name eq 'SENTINEL-2'",
        "Attributes/OData.CSC.StringAttribute/any("
        "att:att/Name eq 'productType' and "
        f"att/OData.CSC.StringAttribute/Value eq '{product_type}')",
        f"ContentDate/Start ge {start}T00:00:00.000Z",
        f"ContentDate/Start lt {after_end}T00:00:00.000Z",
    ]
    if tiles:
        tile_clauses = [
            "Attributes/OData.CSC.StringAttribute/any("
            "att:att/Name eq 'tileId' and "
            f"att/OData.CSC.StringAttribute/Value eq '{t}')"
            for t in tiles
        ]
        parts.append("(" + " or ".join(tile_clauses) + ")")
    elif aoi_wkt:
        parts.append(f"OData.CSC.Intersects(area=geography'SRID=4326;{aoi_wkt}')")
    if max_cloud is not None:
        parts.append(
            "Attributes/OData.CSC.DoubleAttribute/any("
            "att:att/Name eq 'cloudCover' and "
            f"att/OData.CSC.DoubleAttribute/Value le {max_cloud:.2f})"
        )
    return " and ".join(parts)


# --------------------------------------------------------------------------- #
# Querying
# --------------------------------------------------------------------------- #
def _get_json(session: requests.Session, url: str,
              params: Optional[Dict[str, str]], verbose: bool) -> Dict[str, Any]:
    """GET one catalogue page, retrying transient failures."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = session.get(url, params=params, timeout=REQUEST_TIMEOUT)
            resp.raise_for_status()
            return resp.json()
        except (requests.RequestException, ValueError) as exc:
            # 4xx (except 429) is a malformed request — retrying can't fix it
            response = getattr(exc, "response", None)
            status = getattr(response, "status_code", None)
            if status is not None and 400 <= status < 500 and status != 429:
                raise CdseError(
                    f"the catalogue rejected the request ({status}). Check the "
                    "filter parameters (dates must be YYYY-MM-DD, tiles like "
                    f"35TNK). Server said: {getattr(response, 'text', '')[:300]}"
                ) from None
            if attempt == MAX_RETRIES:
                raise CdseError(
                    f"the catalogue could not be reached after {MAX_RETRIES} "
                    f"attempts: {exc}"
                ) from exc
            wait = min(2 ** attempt, 30)
            if verbose:
                print(f"  [retry {attempt}/{MAX_RETRIES}] {exc} — waiting {wait}s")
            time.sleep(wait)
    raise AssertionError("unreachable")  # pragma: no cover


def _floor_to_second(stamp: Optional[str]) -> Optional[str]:
    """'2025-07-17T08:47:01.025000Z' -> '2025-07-17T08:47:01.000Z'."""
    m = re.match(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})", stamp or "")
    return m.group(1) + ".000Z" if m else None


_START_GE = re.compile(r"ContentDate/Start ge [0-9T:.\-]+Z")


def _resume_filter(filter_str: str, stamp: str) -> str:
    """
    The same filter with its lower time bound moved to `stamp`. The bound is
    replaced, not added: the catalogue was seen (Dec 2026) to return unrelated
    products for a filter holding two 'ContentDate/Start ge' clauses.
    """
    clause = f"ContentDate/Start ge {stamp}"
    if _START_GE.search(filter_str):
        return _START_GE.sub(clause, filter_str, count=1)
    return f"{filter_str} and {clause}"


def query_products(
    filter_str: str,
    expand_attributes: bool = True,
    verbose: bool = True,
) -> Iterator[Dict[str, Any]]:
    """
    Yield raw OData product dicts for `filter_str`, each product once.

    `filter_str` must be a conjunction (clauses joined by 'and', as produced
    by build_filter): a result set too long for the catalogue's $skip limit is
    continued by moving its 'ContentDate/Start ge ...' bound forward.
    """
    session = requests.Session()
    seen: set = set()
    current_filter = filter_str
    page = 0
    while True:
        query = {
            "$filter": current_filter,
            "$top": str(PAGE_SIZE),
            "$orderby": "ContentDate/Start asc",
        }
        if expand_attributes:
            query["$expand"] = "Attributes"
        params: Optional[Dict[str, str]] = query
        url: Optional[str] = ODATA_URL
        last_start: Optional[str] = None
        new_in_run = 0
        cut_short = False
        while url:
            data = _get_json(session, url, params, verbose)
            params = None  # a next link already carries the whole query
            items = data.get("value", []) or []
            page += 1
            if verbose:
                print(f"  page {page}: {len(items)} products")
            for item in items:
                pid = item.get("Id") or item.get("Name")
                if pid in seen:
                    continue
                seen.add(pid)
                new_in_run += 1
                yield item
            if items:
                last_start = (items[-1].get("ContentDate") or {}).get("Start")
            url = data.get("@odata.nextLink")
            # A full page with no next link is either the exact end of the
            # results or the $skip limit; only another query can tell.
            cut_short = not url and len(items) == PAGE_SIZE
        resume_at = _floor_to_second(last_start)
        if not cut_short or resume_at is None or new_in_run == 0:
            return
        current_filter = _resume_filter(filter_str, resume_at)


# --------------------------------------------------------------------------- #
# Records
# --------------------------------------------------------------------------- #
def flatten_attributes(product: Dict[str, Any]) -> Dict[str, Any]:
    """Flatten the OData Attributes array into attr_<name> keys."""
    out: Dict[str, Any] = {}
    for att in product.get("Attributes", []) or []:
        name = att.get("Name")
        if name:
            out[f"attr_{name}"] = att.get("Value")
    return out


def checksum_of(product: Dict[str, Any], algo: str = "MD5") -> Optional[str]:
    for c in product.get("Checksum", []) or []:
        if (c.get("Algorithm") or "").upper() == algo.upper():
            return c.get("Value")
    return None


def product_record(p: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Convert one raw OData product into a flat manifest record."""
    name = p.get("Name", "")
    parsed = parse_product_name(name)
    if parsed is None:
        return None  # not a standard S2 product name (rare auxiliary items)
    s3path = p.get("S3Path") or ""
    rec: Dict[str, Any] = {
        "product_id": p.get("Id"),
        "name": name,
        **parsed,
        "year": parsed["sensing_utc"].year,  # calendar year of sensing (UTC)
        "s3_path": s3path,
        "s3_uri": "s3://eodata" + s3path.removeprefix("/eodata") if s3path else "",
        "content_length_zip": p.get("ContentLength"),
        "md5_zip": checksum_of(p, "MD5"),
        "blake3_zip": checksum_of(p, "BLAKE3"),
        "online": p.get("Online"),
        "publication_date": p.get("PublicationDate"),
        "modification_date": p.get("ModificationDate"),
    }
    rec.update(flatten_attributes(p))
    # Friendly aliases for commonly used attributes, whichever name CDSE uses.
    rec["cloud_cover"] = rec.get("attr_cloudCover")
    rec["baseline_attr"] = rec.get("attr_processorVersion") or rec.get(
        "attr_processingBaseline"
    )
    return rec


def dedupe_canonical(records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Keep one canonical product per (tile, rel_orbit, sensing_date):
    the highest numeric baseline, except that baseline 99.99 (special/NRT
    reprocessing marker) loses to any nominal baseline; ties go to the most
    recently generated product.

    Every record gets:  canonical = True/False
                        duplicate_of = name of the canonical product (if not it)
    """
    def rank(r: Dict[str, Any]):
        b = r["baseline_num"]
        special = b >= 99.0
        return (not special, b, r["generated_utc"])  # nominal first, then newest

    groups: Dict[tuple, List[Dict[str, Any]]] = {}
    for r in records:
        key = (r["tile"], r["rel_orbit"], r["sensing_date"])
        groups.setdefault(key, []).append(r)

    out: List[Dict[str, Any]] = []
    for grp in groups.values():
        grp.sort(key=rank, reverse=True)
        canon = grp[0]
        for i, r in enumerate(grp):
            r["canonical"] = i == 0
            r["duplicate_of"] = None if i == 0 else canon["name"]
            out.append(r)
    out.sort(key=lambda r: (r["tile"], r["sensing_utc"], r["rel_orbit"]))
    return out


def fetch_records(filter_str: str, verbose: bool = True) -> List[Dict[str, Any]]:
    """Query the catalogue and return flat records, flagged canonical or not."""
    records = [
        rec for p in query_products(filter_str, verbose=verbose)
        if (rec := product_record(p)) is not None
    ]
    return dedupe_canonical(records)
