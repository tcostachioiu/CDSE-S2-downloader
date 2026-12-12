"""Catalogue helpers: names, filters, deduplication, pagination."""

from __future__ import annotations

import datetime as dt
import re

import pytest
import requests

import cdse_odata as co
from conftest import odata_product, product_name


# ---- names ------------------------------------------------------------------
def test_parse_product_name():
    p = co.parse_product_name(
        "S2B_MSIL2A_20230605T090559_N0509_R050_T35TMK_20230605T121623.SAFE")
    assert p["satellite"] == "S2B" and p["level"] == "L2A"
    assert p["tile"] == "35TMK" and p["rel_orbit"] == 50
    assert p["baseline"] == "05.09" and p["baseline_num"] == pytest.approx(5.09)
    assert p["sensing_date"] == "2023-06-05"
    assert p["sensing_utc"] == dt.datetime(2023, 6, 5, 9, 5, 59,
                                           tzinfo=dt.timezone.utc)


@pytest.mark.parametrize("name", ["", "S1A_IW_GRDH_1SDV_20230605", "S2B_OPER_AUX"])
def test_parse_product_name_rejects_other_names(name):
    assert co.parse_product_name(name) is None


@pytest.mark.parametrize("given", ["35TPK", "T35TPK", "t35tpk", " 35tpk "])
def test_normalize_tile(given):
    assert co.normalize_tile(given) == "35TPK"


@pytest.mark.parametrize("bad", ["35TP", "TPK35", "35TPKX", "3STPK", ""])
def test_normalize_tile_rejects(bad):
    with pytest.raises(co.CdseError):
        co.normalize_tile(bad)


def test_product_record():
    rec = co.product_record(odata_product(product_name("20211103"), md5="abc"))
    assert rec["year"] == 2021 and "season" not in rec
    assert rec["s3_uri"].startswith("s3://eodata/Sentinel-2/MSI/L2A/2021/11/03/")
    assert rec["md5_zip"] == "abc" and rec["cloud_cover"] == 12.5
    assert rec["baseline_attr"] == "05.11"


# ---- filters ----------------------------------------------------------------
def test_build_filter():
    f = co.build_filter("2025-01-01", "2025-12-31", tiles=["T35TPK", "35tpl"],
                        max_cloud=40)
    assert "ContentDate/Start ge 2025-01-01T00:00:00.000Z" in f
    assert "ContentDate/Start lt 2026-01-01T00:00:00.000Z" in f
    assert "Value eq '35TPK')" in f and "Value eq '35TPL')" in f
    assert "Value eq 'S2MSI2A')" in f and "Value le 40.00)" in f


@pytest.mark.parametrize("end, upper", [
    ("2025-12-31", "2026-01-01"),      # the year's last day is included
    ("2024-02-28", "2024-02-29"),      # leap year
    ("2024-02-29", "2024-03-01"),
    ("2025-06-30", "2025-07-01"),
])
def test_end_date_is_inclusive(end, upper):
    f = co.build_filter("2024-01-01", end)
    assert f"ContentDate/Start lt {upper}T00:00:00.000Z" in f
    assert f.count("ContentDate/Start lt") == 1


def test_single_day_range_is_allowed():
    f = co.build_filter("2025-12-31", "2025-12-31")
    assert "ContentDate/Start ge 2025-12-31T00:00:00.000Z" in f
    assert "ContentDate/Start lt 2026-01-01T00:00:00.000Z" in f


def test_build_filter_with_bbox():
    f = co.build_filter("2025-01-01", "2025-02-01",
                        aoi_wkt=co.bbox_to_wkt([28.6, 44.7, 29.8, 45.5]))
    assert "OData.CSC.Intersects(area=geography'SRID=4326;POLYGON((28.6 44.7," in f


@pytest.mark.parametrize("kwargs", [
    dict(start="2025-1-01", end="2026-01-01"),
    dict(start="2026-01-01", end="2025-01-01"),
    dict(start="2025-01-01", end="2026-01-01", tiles=["nope"]),
    dict(start="2025-01-01", end="2026-01-01", max_cloud=140),
    dict(start="2025-01-01", end="2026-01-01", product_type="S2' or 1 eq 1"),
])
def test_build_filter_rejects_bad_input(kwargs):
    with pytest.raises(co.CdseError):
        co.build_filter(**kwargs)


def test_bbox_must_be_ordered():
    with pytest.raises(co.CdseError):
        co.bbox_to_wkt([29.8, 44.7, 28.6, 45.5])


# ---- deduplication ----------------------------------------------------------
def _records(*names):
    return [co.product_record(odata_product(n)) for n in names]


def test_dedupe_highest_baseline_wins():
    old = product_name("20220610", baseline="0400")
    new = product_name("20220610", baseline="0510", generated="20240101T000000")
    other_day = product_name("20220615", baseline="0400")
    recs = {r["name"]: r for r in co.dedupe_canonical(_records(old, new, other_day))}
    assert recs[new]["canonical"] and recs[other_day]["canonical"]
    assert not recs[old]["canonical"] and recs[old]["duplicate_of"] == new


def test_dedupe_special_baseline_loses_and_ties_go_to_newest():
    special = product_name("20220610", baseline="9999")
    nominal = product_name("20220610", baseline="0400")
    recs = {r["name"]: r for r in co.dedupe_canonical(_records(special, nominal))}
    assert recs[nominal]["canonical"] and not recs[special]["canonical"]

    first = product_name("20220620", generated="20220620T120000")
    second = product_name("20220620", generated="20220621T080000")
    recs = {r["name"]: r for r in co.dedupe_canonical(_records(first, second))}
    assert recs[second]["canonical"] and not recs[first]["canonical"]


def test_dedupe_keeps_different_orbits_and_tiles_apart():
    names = [product_name("20220610", orbit=93), product_name("20220610", orbit=50),
             product_name("20220610", tile="35TPL")]
    assert all(r["canonical"] for r in co.dedupe_canonical(_records(*names)))


# ---- pagination -------------------------------------------------------------
class FakeResponse:
    def __init__(self, data=None, status=200, text=""):
        self._data, self.status_code, self.text = data, status, text

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}", response=self)

    def json(self):
        return self._data


class FakeCatalogueSession:
    """Serves `items` like the catalogue: pages, next links, a $skip limit."""

    def __init__(self, items, page, skip_limit):
        self.items, self.page, self.skip_limit = items, page, skip_limit
        self.links = {}
        self.requests = 0

    def get(self, url, params=None, timeout=None):
        self.requests += 1
        filt, skip = (params["$filter"], 0) if params else self.links[url]
        bounds = re.findall(r"ContentDate/Start ge (\S+)", filt)
        assert len(bounds) == 1, "the live catalogue mishandles two lower bounds"
        low = bounds[0][:19]
        matching = [i for i in self.items if i["ContentDate"]["Start"][:19] >= low]
        data = {"value": matching[skip: skip + self.page]}
        nxt = skip + self.page
        if nxt < len(matching) and nxt <= self.skip_limit:
            link = f"next://{len(self.links)}"
            self.links[link] = (filt, nxt)
            data["@odata.nextLink"] = link
        return FakeResponse(data)


def _many(n):
    """n products, several per second so that a resumed query overlaps."""
    base = dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc)
    out = []
    for i in range(n):
        t = base + dt.timedelta(seconds=i // 7)
        out.append({"Id": f"id{i}", "Name": f"p{i}", "ContentDate": {
            "Start": t.strftime("%Y-%m-%dT%H:%M:%S") + f".{i % 7:03d}000Z"}})
    return out


@pytest.mark.parametrize("n", [0, 1, 99, 100, 101, 400, 1234, 3000])
def test_query_goes_past_the_skip_limit(monkeypatch, n):
    session = FakeCatalogueSession(_many(n), page=100, skip_limit=300)
    monkeypatch.setattr(co, "PAGE_SIZE", 100)
    monkeypatch.setattr(co.requests, "Session", lambda: session)
    got = list(co.query_products(
        "ContentDate/Start ge 2025-01-01T00:00:00.000Z", verbose=False))
    assert [g["Id"] for g in got] == [f"id{i}" for i in range(n)]


def test_client_error_is_reported_not_retried(monkeypatch):
    class Rejecting:
        calls = 0

        def get(self, *a, **k):
            Rejecting.calls += 1
            return FakeResponse(status=400, text="Invalid filter")

    monkeypatch.setattr(co.requests, "Session", Rejecting)
    with pytest.raises(co.CdseError, match="Invalid filter"):
        list(co.query_products("x", verbose=False))
    assert Rejecting.calls == 1


def test_transient_errors_are_retried(monkeypatch):
    answers = [requests.ConnectionError("reset"), FakeResponse(status=503),
               FakeResponse({"value": [{"Id": "a", "Name": "a"}]})]

    class Flaky:
        def get(self, *a, **k):
            r = answers.pop(0)
            if isinstance(r, Exception):
                raise r
            return r

    monkeypatch.setattr(co.requests, "Session", Flaky)
    monkeypatch.setattr(co.time, "sleep", lambda s: None)
    assert [p["Id"] for p in co.query_products("x", verbose=False)] == ["a"]


def test_resume_filter_replaces_the_lower_bound():
    f = co.build_filter("2025-01-01", "2025-12-31", tiles=["35TPK"])
    moved = co._resume_filter(f, "2025-07-17T08:47:01.000Z")
    assert moved.count("ContentDate/Start ge") == 1
    assert "ContentDate/Start ge 2025-07-17T08:47:01.000Z" in moved
    assert "ContentDate/Start lt 2026-01-01T00:00:00.000Z" in moved
    assert co._resume_filter("x eq 1", "2025-07-17T08:47:01.000Z") == (
        "x eq 1 and ContentDate/Start ge 2025-07-17T08:47:01.000Z")
