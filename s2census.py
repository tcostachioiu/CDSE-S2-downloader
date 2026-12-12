#!/usr/bin/env python3
"""
s2census.py — read-only census of Sentinel-2 coverage for an AOI or tiles.

Answers, per calendar year: which MGRS tiles and relative orbits cover the
area, how many acquisitions each contributes, the cloud-cover distribution,
the processing baselines and the download volume.
No authentication needed.

Examples
--------
# By bounding box (lon/lat):
python s2census.py --bbox 28.6 44.7 29.8 45.5 --start 2016-01-01 --end 2025-12-31

# By explicit tiles:
python s2census.py --tiles 35TPK 35TPL --start 2016-01-01 --end 2025-12-31

# Save the per-product listing too:
python s2census.py --tiles 35TPK --start ... --end ... --out census_products.parquet
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import List, Optional

import pandas as pd

from cdse_odata import (
    CdseError,
    __version__,
    bbox_to_wkt,
    build_filter,
    fetch_records,
)


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--bbox", nargs=4, type=float,
                   metavar=("MIN_LON", "MIN_LAT", "MAX_LON", "MAX_LAT"))
    g.add_argument("--tiles", nargs="+", metavar="TILE",
                   help="MGRS tiles, e.g. 35TPK 35TPL (a leading T is accepted)")
    ap.add_argument("--start", required=True, help="YYYY-MM-DD (inclusive)")
    ap.add_argument("--end", required=True, help="YYYY-MM-DD (inclusive: the whole day)")
    ap.add_argument("--product-type", default="S2MSI2A",
                    help="default S2MSI2A (L2A); use S2MSI1C for L1C")
    ap.add_argument("--out", default=None,
                    help="optional parquet/csv path for the per-product listing")
    ap.add_argument("--version", action="version", version=__version__)
    return ap


def report(df: pd.DataFrame) -> None:
    """Print the census tables for a frame of catalogue records."""
    canon = df[df["canonical"]].copy()

    print(f"\nTotal catalogue entries: {len(df)}  "
          f"(canonical acquisitions: {len(canon)}, "
          f"superseded duplicates: {(~df['canonical']).sum()})\n")

    # ---- acquisitions per tile × orbit × year -------------------------------
    pivot = (
        canon.groupby(["tile", "rel_orbit", "year"])
        .size()
        .unstack("year", fill_value=0)
        .sort_index()
    )
    print("Canonical acquisitions per tile × relative orbit × year")
    print("(calendar year of sensing, UTC)\n")
    print(pivot.to_string())

    # ---- cloud cover --------------------------------------------------------
    cc = pd.to_numeric(canon["cloud_cover"], errors="coerce")
    if cc.notna().any():
        print("\nTile-level cloud cover (canonical products):")
        print(f"  median {cc.median():.1f}%   mean {cc.mean():.1f}%   "
              f"<=20%: {(cc <= 20).mean()*100:.0f}% of acquisitions   "
              f">=90%: {(cc >= 90).mean()*100:.0f}%")

    # ---- baselines ----------------------------------------------------------
    bl = canon.groupby("baseline").size().sort_index()
    print("\nProcessing baselines among canonical products "
          "(05.xx = Collection-1 reprocessing):")
    for b, n in bl.items():
        print(f"  N{b}: {n}")

    # ---- volume hint --------------------------------------------------------
    gb = pd.to_numeric(canon["content_length_zip"], errors="coerce").sum() / 1e9
    print(f"\nApprox. download volume (catalogue sizes of canonical products): "
          f"{gb:,.0f} GB")


def run(args: argparse.Namespace) -> int:
    filt = build_filter(
        start=args.start,
        end=args.end,
        tiles=args.tiles,
        aoi_wkt=bbox_to_wkt(args.bbox) if args.bbox else None,
        product_type=args.product_type,
    )
    print("OData filter:\n ", filt, "\n\nQuerying catalogue…")
    records = fetch_records(filt)
    if not records:
        print("No products found — check the AOI/tiles and the date range.")
        return 1

    df = pd.DataFrame(records)
    report(df)

    if args.out:
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        if out.suffix == ".csv":
            df.to_csv(out, index=False)
        else:
            df.to_parquet(out, index=False)
        print(f"\nPer-product listing written to {out}")
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return run(args)
    except CdseError as exc:
        print(f"\nERROR: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("\nInterrupted.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
