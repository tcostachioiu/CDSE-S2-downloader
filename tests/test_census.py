"""s2census with a fake catalogue."""

from __future__ import annotations

import pandas as pd

import s2census
from conftest import odata_product, product_name


def products():
    names = [product_name("20210915"), product_name("20211103"),
             product_name("20211103", baseline="0400"),          # superseded
             product_name("20220102", orbit=50), product_name("20220110", tile="35TPL")]
    return [odata_product(n, size=2 * 10**9, cloud=c)
            for n, c in zip(names, (5, 95, 95, 30, 10))]


def census(*extra):
    return s2census.main(["--tiles", "35TPK", "35TPL", "--start", "2021-01-01",
                          "--end", "2023-01-01", *extra])


def test_census_counts_per_year(catalogue, capsys):
    catalogue.set(products())
    assert census() == 0
    out = capsys.readouterr().out
    assert "canonical acquisitions: 4, superseded duplicates: 1" in out
    assert "tile × relative orbit × year" in out
    rows = [line.split() for line in out.splitlines()]
    assert ["93", "2", "0"] in rows               # 35TPK R093: 2 in 2021, 0 in 2022
    assert "N05.11: 4" in out and "8 GB" in out


def test_census_listing_and_errors(catalogue, tmp_path, capsys):
    catalogue.set(products())
    out = tmp_path / "sub" / "census.csv"
    assert census("--out", str(out)) == 0
    assert len(pd.read_csv(out)) == 5
    catalogue.set([])
    assert census() == 1
    assert s2census.main(["--bbox", "30", "44", "28", "45", "--start", "2021-01-01",
                          "--end", "2022-01-01"]) == 2
    assert "--bbox" in capsys.readouterr().err
