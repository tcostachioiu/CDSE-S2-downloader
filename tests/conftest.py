"""Shared fixtures: a fake catalogue, so no test touches the network."""

from __future__ import annotations

import hashlib
import io
import zipfile
from typing import Dict, Iterable, List, Optional

import pytest

import cdse_odata


def product_name(sensing: str, tile: str = "35TPK", baseline: str = "0511",
                 orbit: int = 93, sat: str = "S2A",
                 generated: Optional[str] = None) -> str:
    """product_name('20251103') -> S2A_MSIL2A_20251103T091201_N0511_R093_T35TPK_...SAFE"""
    generated = generated or f"{sensing}T120000"
    return (f"{sat}_MSIL2A_{sensing}T091201_N{baseline}_R{orbit:03d}_T{tile}_"
            f"{generated}.SAFE")


def odata_product(name: str, md5: Optional[str] = None, size: int = 10**9,
                  cloud: float = 12.5) -> Dict:
    """A raw catalogue entry shaped like the real OData answer."""
    s = name.split("_")[2]
    stamp = f"{s[0:4]}-{s[4:6]}-{s[6:8]}T{s[9:11]}:{s[11:13]}:{s[13:15]}.025000Z"
    return {
        "Id": "id-" + name.removesuffix(".SAFE"),
        "Name": name,
        "ContentLength": size,
        "S3Path": f"/eodata/Sentinel-2/MSI/L2A/{s[0:4]}/{s[4:6]}/{s[6:8]}/{name}",
        "Online": True,
        "Checksum": [{"Algorithm": "MD5", "Value": md5}] if md5 else [],
        "ContentDate": {"Start": stamp, "End": stamp},
        "PublicationDate": stamp,
        "ModificationDate": stamp,
        "Attributes": [
            {"Name": "cloudCover", "Value": cloud},
            {"Name": "processorVersion", "Value": "05.11"},
            {"Name": "tileId", "Value": name.split("_")[5][1:]},
        ],
    }


def product_zip(name: str, valid: bool = True) -> bytes:
    """Bytes of a miniature product zip (7 files when valid)."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        if valid:
            z.writestr(f"{name}/MTD_MSIL2A.xml", "<xml/>")
        for k in range(6):
            z.writestr(f"{name}/GRANULE/L2A_T/IMG_DATA/R20m/band{k}.jp2", "x")
    return buf.getvalue()


def md5_of(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()


class Catalogue:
    """Stands in for cdse_odata.query_products."""

    def __init__(self) -> None:
        self.products: List[Dict] = []
        self.filters: List[str] = []

    def set(self, products: Iterable[Dict]) -> None:
        self.products = list(products)

    def __call__(self, filter_str: str, **_kw):
        self.filters.append(filter_str)
        yield from self.products


@pytest.fixture
def catalogue(monkeypatch) -> Catalogue:
    cat = Catalogue()
    monkeypatch.setattr(cdse_odata, "query_products", cat)
    return cat
