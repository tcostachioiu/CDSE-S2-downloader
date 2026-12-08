"""
S3 mode against a local S3 server (moto), with the real boto3 and s5cmd code
paths. Skipped when moto/boto3 (or the s5cmd binary) are not installed.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pandas as pd
import pytest

import s2download as dl
from conftest import odata_product, product_name

boto3 = pytest.importorskip("boto3")
moto_server = pytest.importorskip("moto.server")

NAME = product_name("20250717", sat="S2C")
PREFIX = f"Sentinel-2/MSI/L2A/2025/07/17/{NAME}"
FILES = {
    "MTD_MSIL2A.xml": b"<xml/>",
    "manifest.safe": b"m",
    "GRANULE/L2A_T35TPK/MTD_TL.xml": b"t",
    "GRANULE/L2A_T35TPK/IMG_DATA/R20m/B04_20m.jp2": b"4" * 2048,
    "GRANULE/L2A_T35TPK/IMG_DATA/R20m/B8A_20m.jp2": b"8" * 4096,
    "GRANULE/L2A_T35TPK/IMG_DATA/R20m/SCL_20m.jp2": b"s" * 1024,
    "DATASTRIP/DS/MTD_DS.xml": b"d",
}


@pytest.fixture
def eodata(monkeypatch, catalogue):
    server = moto_server.ThreadedMotoServer(port=0, verbose=False)
    server.start()
    host, port = server.get_host_and_port()
    endpoint = f"http://{host}:{port}"
    monkeypatch.setattr(dl, "S3_ENDPOINT", endpoint)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    client = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1")
    client.create_bucket(Bucket="eodata")
    for rel, body in FILES.items():
        client.put_object(Bucket="eodata", Key=f"{PREFIX}/{rel}", Body=body)
    catalogue.set([odata_product(NAME)])
    yield client
    server.stop()


def check_tree(dest: Path) -> None:
    safe = dest / "2025" / NAME
    got = {p.relative_to(safe).as_posix(): p.read_bytes()
           for p in safe.rglob("*") if p.is_file() and p.name != ".done"}
    assert got == FILES
    assert (safe / ".done").exists()
    m = pd.read_parquet(dest / "scenes.parquet")
    assert list(m["status"]) == ["complete"] and m["local_files"][0] == len(FILES)


def args(dest, engine):
    return ["--tiles", "35TPK", "--start", "2025-07-01", "--end", "2025-08-01",
            "--dest", str(dest), "--engine", engine]


def test_boto3_engine_downloads_and_resumes(tmp_path, eodata):
    # a half-finished earlier attempt: one file complete, one truncated
    safe = tmp_path / "2025" / NAME
    (safe / "GRANULE/L2A_T35TPK/IMG_DATA/R20m").mkdir(parents=True)
    (safe / "manifest.safe").write_bytes(b"m")
    (safe / "GRANULE/L2A_T35TPK/IMG_DATA/R20m/B04_20m.jp2").write_bytes(b"4" * 10)
    assert dl.main(args(tmp_path, "boto3")) == 0
    check_tree(tmp_path)


@pytest.mark.skipif(shutil.which("s5cmd") is None, reason="s5cmd not installed")
def test_s5cmd_engine_downloads_and_resumes(tmp_path, eodata):
    safe = tmp_path / "2025" / NAME
    (safe / "GRANULE/L2A_T35TPK/IMG_DATA/R20m").mkdir(parents=True)
    (safe / "GRANULE/L2A_T35TPK/IMG_DATA/R20m/B04_20m.jp2").write_bytes(b"4" * 10)
    assert dl.main(args(tmp_path, "s5cmd")) == 0
    check_tree(tmp_path)
