"""s2download end to end, with a fake catalogue and fake transfers."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest
import requests

import s2download as dl
from conftest import md5_of, odata_product, product_name, product_zip

SEP_21 = product_name("20210915")
NOV_21 = product_name("20211103")
DEC_21 = product_name("20211231", sat="S2B")
JAN_22 = product_name("20220102")
NAMES = [SEP_21, NOV_21, DEC_21, JAN_22]


def fake_safe(folder: Path, done: bool = False) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "MTD_MSIL2A.xml").write_text("<xml/>")
    for k in range(6):
        (folder / f"band{k}.jp2").write_text("x")
    if done:
        (folder / ".done").touch()


@pytest.fixture
def s3(monkeypatch):
    """S3 mode with the boto3 engine replaced by a local writer."""
    calls = []

    def fake_download(s3_uri, dest):
        calls.append(Path(dest).name)
        fake_safe(Path(dest))

    monkeypatch.setattr(dl, "download_boto3", fake_download)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    return calls


@pytest.fixture
def zips(monkeypatch):
    """Zip mode with the HTTP download replaced by canned bytes."""
    state = {"blobs": {}, "calls": []}

    def fake_fetch(product_id, out_path, token, chunk=0, retries=3):
        state["calls"].append(product_id)
        data = state["blobs"][product_id]
        Path(out_path).write_bytes(data)
        return md5_of(data)

    monkeypatch.setattr(dl, "fetch_product_zip", fake_fetch)
    monkeypatch.setattr(dl.CdseToken, "get", lambda self, force_new=False: "tok")
    monkeypatch.setenv("CDSE_USERNAME", "user")
    monkeypatch.setenv("CDSE_PASSWORD", "pass")
    return state


def run(dest, *extra, start="2021-09-01", end="2022-02-01", tiles=("35TPK",)):
    return dl.main(["--tiles", *tiles, "--start", start, "--end", end,
                    "--dest", str(dest), *extra])


def s3run(dest, *extra, **kw):
    return run(dest, "--engine", "boto3", *extra, **kw)


def tree(dest: Path, pattern: str = "*.SAFE"):
    return sorted(p.relative_to(dest).as_posix() for p in dest.rglob(pattern))


def manifest(dest: Path) -> pd.DataFrame:
    return pd.read_parquet(dest / "scenes.parquet").set_index("name")


# ---- layout -------------------------------------------------------------------
def test_products_go_to_calendar_year_folders(tmp_path, catalogue, s3):
    catalogue.set(odata_product(n) for n in NAMES)
    assert s3run(tmp_path) == 0
    assert tree(tmp_path) == [f"2021/{SEP_21}", f"2021/{NOV_21}",
                              f"2021/{DEC_21}", f"2022/{JAN_22}"]
    m = manifest(tmp_path)
    assert (m["status"] == "complete").all()
    assert list(m.loc[NAMES, "year"]) == [2021, 2021, 2021, 2022]
    assert "season" not in m.columns
    assert (m["local_files"] == 7).all() and m["downloaded_at"].notna().all()
    assert all((Path(p) / ".done").exists() for p in m["local_path"])


def test_custom_layout_by_tile_and_year(tmp_path, catalogue, s3):
    other = product_name("20211103", tile="35TPL")
    catalogue.set([odata_product(NOV_21), odata_product(other)])
    assert s3run(tmp_path, "--layout", "T{tile}/{year}/{month}",
                 tiles=("T35TPK", "35tpl")) == 0
    assert tree(tmp_path) == [f"T35TPK/2021/11/{NOV_21}", f"T35TPL/2021/11/{other}"]


@pytest.mark.parametrize("layout", ["{nope}", "../{year}", "{year", "C:/x/{year}"])
def test_bad_layout_is_refused(tmp_path, catalogue, s3, layout):
    catalogue.set([odata_product(NOV_21)])
    assert s3run(tmp_path, "--layout", layout) == 2
    assert s3 == []


# ---- resume and manifest --------------------------------------------------------
def test_rerun_downloads_nothing_and_keeps_the_record(tmp_path, catalogue, s3):
    catalogue.set(odata_product(n) for n in NAMES)
    assert s3run(tmp_path) == 0
    first = manifest(tmp_path)
    s3.clear()
    assert s3run(tmp_path) == 0
    assert s3 == []
    again = manifest(tmp_path)
    for col in ("local_path", "local_files", "local_bytes", "downloaded_at"):
        assert list(again[col]) == list(first[col])


def test_manifest_keeps_rows_of_other_queries(tmp_path, catalogue, s3):
    catalogue.set([odata_product(JAN_22)])
    assert s3run(tmp_path, start="2022-01-01", end="2023-01-01") == 0
    catalogue.set([odata_product(SEP_21), odata_product(NOV_21)])
    assert s3run(tmp_path, start="2021-01-01", end="2022-01-01") == 0
    m = manifest(tmp_path)
    assert sorted(m.index) == sorted([SEP_21, NOV_21, JAN_22])
    assert m.loc[JAN_22, "status"] == "complete" and m.loc[JAN_22, "local_files"] == 7


def test_csv_manifest_round_trip(tmp_path, catalogue, s3):
    catalogue.set(odata_product(n) for n in NAMES[:2])
    csv = tmp_path / "log" / "scenes.csv"
    assert s3run(tmp_path, "--manifest", str(csv)) == 0
    catalogue.set(odata_product(n) for n in NAMES)
    s3.clear()
    assert s3run(tmp_path, "--manifest", str(csv)) == 0
    assert sorted(s3) == sorted(NAMES[2:])
    m = pd.read_csv(csv)
    assert len(m) == 4 and (m["status"] == "complete").all()


def test_product_gone_from_disk_is_downloaded_again(tmp_path, catalogue, s3, capsys):
    catalogue.set(odata_product(n) for n in NAMES)
    assert s3run(tmp_path) == 0
    (tmp_path / "2021" / NOV_21 / ".done").unlink()
    s3.clear()
    assert s3run(tmp_path, "--dry-run") == 0
    assert "1 products marked complete" in capsys.readouterr().out
    assert s3 == [] and manifest(tmp_path).loc[NOV_21, "status"] == "pending"
    assert s3run(tmp_path) == 0
    assert s3 == [NOV_21]


def test_failed_product_does_not_stop_the_run(tmp_path, catalogue, s3, monkeypatch):
    catalogue.set(odata_product(n) for n in NAMES)

    def flaky(s3_uri, dest):
        if NOV_21 in s3_uri:
            raise RuntimeError("connection lost")
        fake_safe(Path(dest))

    monkeypatch.setattr(dl, "download_boto3", flaky)
    assert s3run(tmp_path) == 3
    m = manifest(tmp_path)
    assert m.loc[NOV_21, "status"] == "failed"
    assert (m.drop(NOV_21)["status"] == "complete").all()


def test_incomplete_safe_is_not_marked_done(tmp_path, catalogue, s3, monkeypatch):
    catalogue.set([odata_product(NOV_21)])
    monkeypatch.setattr(dl, "download_boto3",
                        lambda uri, dest: Path(dest).mkdir(parents=True))
    assert s3run(tmp_path) == 3
    assert not (tmp_path / "2021" / NOV_21 / ".done").exists()


def test_duplicates_only_on_request(tmp_path, catalogue, s3):
    old = product_name("20211103", baseline="0400")
    catalogue.set([odata_product(NOV_21), odata_product(old)])
    assert s3run(tmp_path / "a") == 0
    assert tree(tmp_path / "a") == [f"2021/{NOV_21}"]
    assert s3run(tmp_path / "b", "--include-duplicates") == 0
    assert len(tree(tmp_path / "b")) == 2
    assert not manifest(tmp_path / "b").loc[old, "canonical"]


def test_orbit_filter_and_empty_result(tmp_path, catalogue, s3):
    catalogue.set([odata_product(NOV_21), odata_product(product_name("20211104", orbit=50))])
    assert s3run(tmp_path, "--orbits", "50") == 0
    assert len(tree(tmp_path)) == 1 and "_R050_" in tree(tmp_path)[0]
    assert s3run(tmp_path / "none", "--orbits", "7") == 1


def test_manifest_of_an_older_version_is_taken_over(tmp_path, catalogue, s3):
    """Fewer columns, the obsolete year_dir, and rows this query does not cover."""
    catalogue.set(odata_product(n) for n in NAMES)
    assert s3run(tmp_path) == 0
    old = pd.read_parquet(tmp_path / "scenes.parquet")
    old = old.drop(columns=["md5_local", "md5_verified", "attr_tileId", "online"])
    old["year_dir"] = old["year"].astype(str)
    old["season"] = old["year"] + 1
    old.to_parquet(tmp_path / "scenes.parquet", index=False)

    extra = product_name("20211120")
    catalogue.set([odata_product(NOV_21), odata_product(extra)])
    s3.clear()
    assert s3run(tmp_path, start="2021-11-01", end="2021-12-01") == 0
    assert s3 == [extra]
    m = manifest(tmp_path)
    assert len(m) == 5 and (m["status"] == "complete").all()
    assert not {"year_dir", "season"} & set(m.columns)
    assert (m["local_files"] == 7).all()


def test_empty_layout_puts_products_directly_in_dest(tmp_path, catalogue, s3):
    catalogue.set([odata_product(NOV_21)])
    assert s3run(tmp_path, "--layout", "") == 0
    assert tree(tmp_path) == [NOV_21]


# ---- changing the layout of an existing archive ---------------------------------
def test_changed_layout_leaves_products_in_place_by_default(tmp_path, catalogue, s3, capsys):
    catalogue.set(odata_product(n) for n in NAMES)
    assert s3run(tmp_path) == 0
    before = tree(tmp_path)
    s3.clear()
    capsys.readouterr()
    assert s3run(tmp_path, "--layout", "T{tile}/{year}") == 0
    assert s3 == [] and tree(tmp_path) == before
    assert "4 completed products sit in folders of another scheme" in capsys.readouterr().out
    m = manifest(tmp_path)
    assert (m["status"] == "complete").all()
    assert all(Path(p).is_dir() for p in m["local_path"])


def test_migrate_layout_takes_kept_zips_along(tmp_path, catalogue, s3):
    catalogue.set([odata_product(NOV_21)])
    assert s3run(tmp_path) == 0
    stem = NOV_21.removesuffix(".SAFE")
    (tmp_path / "2021" / f"{stem}.zip").write_bytes(b"kept")
    assert s3run(tmp_path, "--layout", "T{tile}/{year}", "--migrate-layout", "--dry-run") == 0
    assert tree(tmp_path) == [f"2021/{NOV_21}"]
    assert s3run(tmp_path, "--layout", "T{tile}/{year}", "--migrate-layout") == 0
    assert tree(tmp_path) == [f"T35TPK/2021/{NOV_21}"]
    assert tree(tmp_path, "*.zip") == [f"T35TPK/2021/{stem}.zip"]


def test_folders_named_after_a_season_are_not_looked_up(tmp_path, catalogue, s3):
    """Nov 2021 under 2022/ (the scheme of early versions) is just another folder."""
    fake_safe(tmp_path / "2022" / NOV_21, done=True)
    catalogue.set([odata_product(NOV_21)])
    assert s3run(tmp_path) == 0
    assert s3 == [NOV_21] and f"2021/{NOV_21}" in tree(tmp_path)


def test_migrate_layout_follows_a_changed_layout(tmp_path, catalogue, s3):
    catalogue.set(odata_product(n) for n in NAMES)
    assert s3run(tmp_path) == 0
    s3.clear()
    assert s3run(tmp_path, "--layout", "T{tile}/{year}") == 0      # found via manifest
    assert s3 == [] and tree(tmp_path)[0].startswith("2021/")
    assert s3run(tmp_path, "--layout", "T{tile}/{year}", "--migrate-layout") == 0
    assert s3 == []
    assert tree(tmp_path) == [f"T35TPK/2021/{SEP_21}", f"T35TPK/2021/{NOV_21}",
                              f"T35TPK/2021/{DEC_21}", f"T35TPK/2022/{JAN_22}"]
    assert not (tmp_path / "2021").exists()


# ---- zip mode ----------------------------------------------------------------------
def zip_catalogue(catalogue, zips, names, with_md5=True):
    products = []
    for n in names:
        data = product_zip(n)
        p = odata_product(n, md5=md5_of(data) if with_md5 else None)
        zips["blobs"][p["Id"]] = data
        products.append(p)
    catalogue.set(products)
    return products


def test_no_extract_keeps_verified_zips(tmp_path, catalogue, zips):
    zip_catalogue(catalogue, zips, NAMES)
    assert run(tmp_path, "--mode", "zip", "--no-extract",
               "--layout", "T{tile}/{year}") == 0
    stems = [n.removesuffix(".SAFE") for n in NAMES]
    assert tree(tmp_path, "*.zip") == sorted(
        f"T35TPK/{y}/{s}.zip" for s, y in zip(stems, (2021, 2021, 2021, 2022)))
    assert tree(tmp_path) == [] and tree(tmp_path, "*.part") == []
    m = manifest(tmp_path)
    assert m["md5_verified"].all() and (m["local_files"] == 7).all()
    assert all(p.endswith(".zip") for p in m["local_path"])
    assert list(m["md5_local"]) == list(m["md5_zip"])


def test_corrupted_zip_is_deleted_and_retried_on_rerun(tmp_path, catalogue, zips):
    products = zip_catalogue(catalogue, zips, NAMES)
    bad = products[1]["Id"]
    good = zips["blobs"][bad]
    zips["blobs"][bad] = b"truncated"
    assert run(tmp_path, "--mode", "zip", "--no-extract") == 3
    assert len(tree(tmp_path, "*.zip")) == 3 and tree(tmp_path, "*.part") == []
    assert manifest(tmp_path).loc[NOV_21, "status"] == "failed"

    zips["blobs"][bad] = good
    zips["calls"].clear()
    assert run(tmp_path, "--mode", "zip", "--no-extract") == 0
    assert zips["calls"] == [bad]
    m = manifest(tmp_path)
    assert (m["status"] == "complete").all() and m["md5_verified"].all()


def test_zip_without_catalogue_md5_is_still_checked(tmp_path, catalogue, zips):
    products = zip_catalogue(catalogue, zips, [NOV_21, DEC_21], with_md5=False)
    zips["blobs"][products[0]["Id"]] = product_zip(NOV_21, valid=False)
    assert run(tmp_path, "--mode", "zip", "--no-extract") == 3
    m = manifest(tmp_path)
    assert m.loc[NOV_21, "status"] == "failed" and m.loc[DEC_21, "status"] == "complete"
    assert pd.isna(m.loc[DEC_21, "md5_verified"]) and m.loc[DEC_21, "md5_local"]


def test_no_md5_check_accepts_a_differing_checksum(tmp_path, catalogue, zips):
    p = odata_product(NOV_21, md5="0" * 32)
    zips["blobs"][p["Id"]] = product_zip(NOV_21)
    catalogue.set([p])
    assert run(tmp_path / "strict", "--mode", "zip", "--no-extract") == 3
    assert run(tmp_path / "lax", "--mode", "zip", "--no-extract", "--no-md5-check") == 0
    m = manifest(tmp_path / "lax")
    assert pd.isna(m.loc[NOV_21, "md5_verified"])
    assert m.loc[NOV_21, "md5_local"] == md5_of(zips["blobs"][p["Id"]])


def test_zip_mode_extracts_and_removes_the_zip(tmp_path, catalogue, zips):
    zip_catalogue(catalogue, zips, [NOV_21])
    assert run(tmp_path / "a", "--mode", "zip") == 0
    assert tree(tmp_path / "a") == [f"2021/{NOV_21}"]
    assert (tmp_path / "a" / "2021" / NOV_21 / ".done").exists()
    assert tree(tmp_path / "a", "*.zip") == []
    assert run(tmp_path / "b", "--mode", "zip", "--keep-zips") == 0
    assert len(tree(tmp_path / "b", "*.zip")) == 1 and len(tree(tmp_path / "b")) == 1


def test_zips_on_disk_are_recognised_without_a_manifest(tmp_path, catalogue, zips):
    zip_catalogue(catalogue, zips, NAMES)
    assert run(tmp_path, "--mode", "zip", "--no-extract") == 0
    (tmp_path / "scenes.parquet").unlink()
    zips["calls"].clear()
    assert run(tmp_path, "--mode", "zip", "--no-extract") == 0
    assert zips["calls"] == [] and (manifest(tmp_path)["status"] == "complete").all()


# ---- credentials and usage -----------------------------------------------------------
def test_missing_credentials(tmp_path, catalogue, monkeypatch, capsys):
    for var in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
                "CDSE_USERNAME", "CDSE_PASSWORD"):
        monkeypatch.delenv(var, raising=False)
    catalogue.set([odata_product(NOV_21)])
    assert s3run(tmp_path) == 2
    assert "AWS_ACCESS_KEY_ID" in capsys.readouterr().err
    assert run(tmp_path, "--mode", "zip") == 2
    assert "CDSE_USERNAME" in capsys.readouterr().err
    assert run(tmp_path, "--dry-run") == 0          # the query needs no login


@pytest.mark.parametrize("flag", ["--no-extract", "--keep-zips", "--no-md5-check"])
def test_zip_only_flags_are_refused_in_s3_mode(tmp_path, flag):
    with pytest.raises(SystemExit) as exc:
        run(tmp_path, flag)
    assert exc.value.code == 2


def test_runfile_lists_pending_products(tmp_path, catalogue):
    catalogue.set(odata_product(n) for n in NAMES[:2])
    assert run(tmp_path, "--engine", "runfile") == 0
    lines = (tmp_path / "s5cmd_run.txt").read_text().splitlines()
    assert len(lines) == 2 and all(line.startswith("cp ") for line in lines)
    assert f's3://eodata/Sentinel-2/MSI/L2A/2021/11/03/{NOV_21}/*"' in lines[1]


# ---- the HTTP download itself ----------------------------------------------------------
class Reply:
    def __init__(self, status=200, body=b"", location=None):
        self.status_code, self.body = status, body
        self.headers = {"Location": location} if location else {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code), response=self)

    def iter_content(self, chunk):
        yield self.body

    def close(self):
        pass


class ScriptedSession:
    """Answers GETs from a script and records url + Authorization header."""

    def __init__(self, script):
        self.script, self.seen = list(script), []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def get(self, url, headers=None, **_kw):
        self.seen.append((url, (headers or {}).get("Authorization")))
        answer = self.script.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


class Token:
    def __init__(self):
        self.n = 0

    def get(self, force_new=False):
        self.n += int(force_new)
        return f"tok{self.n}"


def scripted(monkeypatch, script):
    session = ScriptedSession(script)
    monkeypatch.setattr(dl.requests, "Session", lambda: session)
    monkeypatch.setattr(dl.time, "sleep", lambda s: None)
    return session


def test_token_follows_redirects_inside_cdse_only(tmp_path, monkeypatch):
    s = scripted(monkeypatch, [
        Reply(302, location="https://zipper.dataspace.copernicus.eu/odata/x"),
        Reply(307, location="https://storage.example.org/presigned?sig=1"),
        Reply(200, b"payload"),
    ])
    out = tmp_path / "p.zip.part"
    assert dl.fetch_product_zip("pid", out, Token()) == md5_of(b"payload")
    assert out.read_bytes() == b"payload"
    assert [auth for _, auth in s.seen] == ["Bearer tok0", "Bearer tok0", None]


def test_expired_token_is_renewed_once(tmp_path, monkeypatch):
    s = scripted(monkeypatch, [Reply(401), Reply(200, b"ok")])
    assert dl.fetch_product_zip("pid", tmp_path / "p", Token()) == md5_of(b"ok")
    assert [auth for _, auth in s.seen] == ["Bearer tok0", "Bearer tok1"]


def test_network_errors_are_retried_but_404_is_not(tmp_path, monkeypatch):
    s = scripted(monkeypatch, [requests.ConnectionError("reset"), Reply(503),
                               Reply(200, b"ok")])
    assert dl.fetch_product_zip("pid", tmp_path / "p", Token()) == md5_of(b"ok")
    assert len(s.seen) == 3

    s = scripted(monkeypatch, [Reply(404), Reply(200, b"never")])
    with pytest.raises(requests.HTTPError):
        dl.fetch_product_zip("pid", tmp_path / "p", Token())
    assert len(s.seen) == 1


def test_redirect_loop_gives_up(tmp_path, monkeypatch):
    scripted(monkeypatch, [Reply(302, location="/again")] * 20)
    with pytest.raises(RuntimeError, match="redirects"):
        dl.fetch_product_zip("pid", tmp_path / "p", Token())


def test_extract_refuses_paths_outside_the_folder(tmp_path):
    import zipfile
    evil = tmp_path / "evil.zip"
    with zipfile.ZipFile(evil, "w") as z:
        z.writestr("../outside.txt", "x")
    with pytest.raises(RuntimeError, match="suspicious"):
        dl.extract_product_zip(evil, tmp_path / "out", "X.SAFE")
    assert not (tmp_path / "outside.txt").exists()
