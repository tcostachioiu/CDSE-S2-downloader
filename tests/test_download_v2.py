"""s2download_v2: products already on disk are never downloaded again."""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
import pytest

import s2download_v2 as v2
from conftest import md5_of, odata_product, product_name, product_zip

SEP_21 = product_name("20210915")
NOV_21 = product_name("20211103")
DEC_21 = product_name("20211231", sat="S2B")
JAN_22 = product_name("20220102")
NAMES = [SEP_21, NOV_21, DEC_21, JAN_22]


def stem(name: str) -> str:
    return name.removesuffix(".SAFE")


def put_zip(path: Path, name: str, valid: bool = True) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(product_zip(name) if valid else product_zip(name)[:200])
    return path


def put_safe(folder: Path, done: bool = True) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "MTD_MSIL2A.xml").write_text("<xml/>")
    for k in range(6):
        (folder / f"band{k}.jp2").write_text("x")
    if done:
        (folder / ".done").touch()
    return folder


@pytest.fixture
def cdse(monkeypatch, catalogue):
    """Zip mode: the catalogue lists NAMES; downloads are served from memory."""
    class Fetched(list):
        serve = None

    fetched = Fetched()
    blobs = {}

    def serve(names=NAMES):
        products = []
        for n in names:
            p = odata_product(n, md5=md5_of(product_zip(n)))
            blobs[p["Id"]] = product_zip(n)
            products.append(p)
        catalogue.set(products)

    def fake_fetch(product_id, out_path, token, chunk=0, retries=3):
        fetched.append(product_id.removeprefix("id-") + ".SAFE")
        Path(out_path).write_bytes(blobs[product_id])
        return md5_of(blobs[product_id])

    monkeypatch.setattr(v2, "fetch_product_zip", fake_fetch)
    monkeypatch.setattr(v2.CdseToken, "get", lambda self, force_new=False: "tok")
    monkeypatch.setenv("CDSE_USERNAME", "user")
    monkeypatch.setenv("CDSE_PASSWORD", "pass")
    serve()
    fetched.serve = serve
    return fetched


def run(dest, *extra):
    return v2.main(["--tiles", "35TPK", "--start", "2021-09-01", "--end", "2022-02-01",
                    "--dest", str(dest), "--mode", "zip", "--no-extract", *extra])


def files(dest: Path):
    return sorted(p.relative_to(dest).as_posix() for p in dest.rglob("*.zip"))


def manifest(dest: Path) -> pd.DataFrame:
    return pd.read_parquet(dest / "scenes.parquet").set_index("name")


# ---- found wherever they are, whatever the zip is called ---------------------------
def test_products_in_other_folders_and_named_safe_zip_are_not_downloaded(tmp_path, cdse):
    put_zip(tmp_path / "2021" / f"{stem(SEP_21)}.zip", SEP_21)              # in place
    put_zip(tmp_path / "2021" / f"{NOV_21}.zip", NOV_21)                    # <NAME>.SAFE.zip
    put_zip(tmp_path / "2022" / f"{stem(DEC_21)}.zip", DEC_21)              # wrong year
    put_zip(tmp_path / "old" / "deep" / f"{JAN_22}.zip", JAN_22)            # elsewhere
    before = files(tmp_path)
    assert run(tmp_path) == 0
    assert cdse == [] and files(tmp_path) == before
    m = manifest(tmp_path)
    assert (m["status"] == "complete").all()
    assert all(Path(p).is_file() for p in m["local_path"])
    assert m.loc[DEC_21, "local_path"].endswith(f"2022/{stem(DEC_21)}.zip")


def test_only_what_is_missing_is_downloaded(tmp_path, cdse):
    put_zip(tmp_path / "2022" / f"{NOV_21}.zip", NOV_21)
    put_zip(tmp_path / "2021" / f"{stem(DEC_21)}.zip", DEC_21)
    assert run(tmp_path) == 0
    assert sorted(cdse) == sorted([SEP_21, JAN_22])
    assert f"2021/{stem(SEP_21)}.zip" in files(tmp_path)
    assert len(files(tmp_path)) == 4
    cdse.clear()
    assert run(tmp_path) == 0 and cdse == []


def test_finished_safe_folder_counts_and_unfinished_does_not(tmp_path, cdse, capsys):
    put_safe(tmp_path / "extracted" / NOV_21, done=True)
    put_safe(tmp_path / "extracted" / DEC_21, done=False)
    assert run(tmp_path) == 0
    assert NOV_21 not in cdse and DEC_21 in cdse and len(cdse) == 3
    assert "1 .SAFE folders have no .done marker" in capsys.readouterr().out
    assert manifest(tmp_path).loc[NOV_21, "local_path"].endswith(NOV_21)


def test_other_files_and_links_are_ignored(tmp_path, cdse):
    (tmp_path / "Film").mkdir()
    (tmp_path / "Film" / f"subset_0_of_{stem(NOV_21)}_RGB.tif").write_bytes(b"tif")
    (tmp_path / "2021").mkdir()
    (tmp_path / "2021" / f"{stem(NOV_21)}.zip.part").write_bytes(b"partial")
    outside = tmp_path.parent / (tmp_path.name + "_outside")
    put_zip(outside / f"{stem(NOV_21)}.zip", NOV_21)
    try:
        os.symlink(outside, tmp_path / "link", target_is_directory=True)
    except OSError:
        pass                                   # no symlinks on this system
    assert run(tmp_path) == 0
    assert sorted(cdse) == sorted(NAMES)       # nothing on disk counted


# ---- zips that are not whole --------------------------------------------------------
def test_cut_off_zip_is_reported_and_downloaded_again(tmp_path, cdse, capsys):
    bad_in_place = put_zip(tmp_path / "2021" / f"{stem(NOV_21)}.zip", NOV_21, valid=False)
    bad_elsewhere = put_zip(tmp_path / "2022" / f"{DEC_21}.zip", DEC_21, valid=False)
    put_zip(tmp_path / "2021" / f"{stem(SEP_21)}.zip", SEP_21)
    assert run(tmp_path, "--dry-run") == 0
    out = capsys.readouterr().out
    assert "2 zip files cannot be read as a product" in out
    assert str(bad_in_place) in out and str(bad_elsewhere) in out
    assert run(tmp_path) == 0
    assert sorted(cdse) == sorted([NOV_21, DEC_21, JAN_22])
    assert bad_in_place.read_bytes() == product_zip(NOV_21)        # replaced
    assert bad_elsewhere.exists()                                  # left for the user
    assert (manifest(tmp_path)["status"] == "complete").all()


def test_trust_existing_counts_zips_without_opening_them(tmp_path, cdse, monkeypatch):
    for n in NAMES:
        put_zip(tmp_path / "2021" / f"{stem(n)}.zip", n, valid=False)
    monkeypatch.setattr(v2, "verify_zip", lambda *a, **k: pytest.fail("zip opened"))
    assert run(tmp_path, "--trust-existing") == 0
    assert cdse == []


def test_zips_verified_by_an_earlier_run_are_not_opened_again(tmp_path, cdse, monkeypatch):
    assert run(tmp_path) == 0 and len(cdse) == 4
    cdse.clear()
    opened = []
    real = v2.verify_zip
    monkeypatch.setattr(v2, "verify_zip", lambda p, lvl: opened.append(p) or real(p, lvl))
    put_zip(tmp_path / "new" / f"{stem(product_name('20211120'))}.zip", product_name("20211120"))
    assert run(tmp_path) == 0
    assert cdse == [] and [p.parent.name for p in opened] == ["new"]


# ---- one image per acquisition ------------------------------------------------------
def test_acquisition_held_in_another_version_is_not_downloaded(tmp_path, cdse, capsys):
    older = product_name("20211103", baseline="0400")              # listed, superseded
    unlisted = product_name("20211231", sat="S2B", baseline="0300")  # gone from catalogue
    cdse.serve(NAMES + [older])
    put_zip(tmp_path / "2021" / f"{stem(older)}.zip", older)
    put_zip(tmp_path / "2021" / f"{stem(unlisted)}.zip", unlisted)
    assert run(tmp_path) == 0
    assert sorted(cdse) == sorted([SEP_21, JAN_22])
    out = capsys.readouterr().out
    assert "2 acquisitions are on disk in another processing version" in out
    assert "Already on disk: 2 of 4  |  to download: 2" in out
    m = manifest(tmp_path)
    assert m.loc[older, "status"] == "complete" and NOV_21 not in m.index


def test_include_duplicates_fetches_every_listed_version(tmp_path, cdse):
    older = product_name("20211103", baseline="0400")
    cdse.serve(NAMES + [older])
    put_zip(tmp_path / "2021" / f"{stem(older)}.zip", older)
    assert run(tmp_path, "--include-duplicates") == 0
    assert sorted(cdse) == sorted(NAMES)
    assert len(files(tmp_path)) == 5


# ---- tidying an existing archive ----------------------------------------------------
def test_migrate_layout_moves_and_renames_into_place(tmp_path, cdse):
    put_zip(tmp_path / "2022" / f"{NOV_21}.zip", NOV_21)           # wrong year, .SAFE.zip
    put_zip(tmp_path / "2021" / f"{stem(DEC_21)}.zip", DEC_21)     # copy in place …
    put_zip(tmp_path / "2022" / f"{stem(DEC_21)}.zip", DEC_21)     # … and a second copy
    put_safe(tmp_path / "2022" / JAN_22)                           # other form: stays
    before = files(tmp_path)
    assert run(tmp_path, "--migrate-layout", "--dry-run") == 0
    assert files(tmp_path) == before
    assert run(tmp_path, "--migrate-layout") == 0
    assert cdse == [SEP_21]
    assert files(tmp_path) == sorted([
        f"2021/{stem(SEP_21)}.zip", f"2021/{stem(NOV_21)}.zip",
        f"2021/{stem(DEC_21)}.zip", f"2022/{stem(DEC_21)}.zip"])
    assert (tmp_path / "2022" / JAN_22 / ".done").exists()
    m = manifest(tmp_path)
    assert m.loc[NOV_21, "local_path"].endswith(f"2021/{stem(NOV_21)}.zip")
    assert m.loc[DEC_21, "local_path"].endswith(f"2021/{stem(DEC_21)}.zip")
