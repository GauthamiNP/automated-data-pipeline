import csv
from itertools import pairwise

from pipeline import config


def rows(name):
    with open(config.ROOT / "dbt" / "seeds" / f"{name}.csv", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_every_station_has_a_city_and_every_city_a_station():
    assert {s.city_id for s in config.stations()} == {c.city_id for c in config.cities()}


def test_station_ids_are_unique():
    ids = [s.station_id for s in config.stations()]
    assert len(ids) == len(set(ids))


def test_pollutant_seed_matches_what_is_ingested():
    assert {r["pollutant"] for r in rows("pollutants")} == set(config.POLLUTANTS)


def test_breakpoints_cover_every_concentration_without_gaps():
    for pollutant in config.POLLUTANTS:
        bands = [r for r in rows("aqi_breakpoints") if r["pollutant"] == pollutant]
        assert (bands[0]["conc_low"], bands[0]["index_low"]) == ("0", "0")
        assert bands[-1]["index_high"] == "500"
        for low, high in pairwise(bands):
            assert low["conc_high"] == high["conc_low"]
            assert low["index_high"] == high["index_low"]
