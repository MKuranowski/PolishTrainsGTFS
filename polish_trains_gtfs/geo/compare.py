# SPDX-FileCopyrightText: 2026 Mikołaj Kuranowski
# SPDX-License-Identifier: MIT

from collections.abc import Generator
from dataclasses import dataclass
from itertools import chain

from impuls.tools.geo import earth_distance_m
from impuls.tools.types import StrPath

from ..static.util import json
from . import loader

MAX_DISTANCE_M = 500.0


@dataclass
class SimplifiedStation:
    id: str
    name: str
    lat: float
    lon: float


def load_geo_osm_stations(file: StrPath) -> Generator[SimplifiedStation]:
    for s in loader.load_stations(file).values():
        for id in s.all_ids():
            yield SimplifiedStation(id, s.name, s.lat, s.lon)


def load_plk_stations(file: StrPath) -> Generator[SimplifiedStation]:
    with open(file, "rb") as f:
        for _, stop in json.object_iter(f, "dc.st"):
            yield SimplifiedStation(
                id=str(stop["id"]),
                name=stop.get("nm") or "",
                lat=stop.get("lat") or 0.0,
                lon=stop.get("lon") or 0.0,
            )


def compare_stations(ours: SimplifiedStation | None, theirs: SimplifiedStation | None) -> list[str]:
    match ours, theirs:
        case None, None:
            return []

        case _, None:
            return ["station not present in PKP PLK data"]

        case None, _:
            return ["station not present in geo.osm"]

        case _, _:
            issues = list[str]()
            if ours.name.casefold() != theirs.name.casefold():
                issues.append(f"different name in PKP PLK: {theirs.name!r}")

            if (theirs.lat or theirs.lon) and (
                d := earth_distance_m(ours.lat, ours.lon, theirs.lat, theirs.lon)
            ) > MAX_DISTANCE_M:
                issues.append(f"{d:.0f} m away from PKP PLK coords ({theirs.lat}, {theirs.lon})")

            return issues


if __name__ == "__main__":
    from argparse import ArgumentParser

    arg_parser = ArgumentParser()
    arg_parser.add_argument("-u", "--us", default="data/geo.osm", help="path to ours geo osm file")
    arg_parser.add_argument(
        "-t",
        "--them",
        default="_impuls_workspace/schedules.json",
        help="path theirs schedules json file",
    )
    args = arg_parser.parse_args()

    us = {i.id: i for i in load_geo_osm_stations(args.us)}
    them = {i.id: i for i in load_plk_stations(args.them)}
    all_ids = sorted(set(chain(us.keys(), them.keys())))

    for id in all_ids:
        ours = us.get(id)
        theirs = them.get(id)
        base = ours or theirs
        assert base

        if issues := compare_stations(ours, theirs):
            print(f"{id} {base.name} ({base.lat}, {base.lon})")
            for issue in issues:
                print("\t", issue, sep="")
