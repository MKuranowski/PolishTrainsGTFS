# SPDX-FileCopyrightText: 2026 Mikołaj Kuranowski
# SPDX-License-Identifier: MIT

from collections.abc import Container, Generator
from enum import Enum
from typing import Literal, NamedTuple, Self, cast

from impuls import DBConnection, Task, TaskRuntime

from .util import json

GTFSBool = Literal["", "0", "1", "2"]


class _Category(NamedTuple):
    id: str
    class_: str
    ac_availability: GTFSBool
    wifi_availability: GTFSBool
    has_couchette: GTFSBool
    has_sleeping_rooms: GTFSBool


class _GoogleSeatingArrangement(NamedTuple):
    seat_type: Literal["0", "1", "2"]
    service_class: Literal["0", "1", "2"]
    service_class_code: str = ""


class _SeatingArrangement(Enum):
    SECOND_CLASS = "2"
    FIRST_CLASS = "1"
    COUCHETTE = "C"
    SLEEPING = "S"

    @classmethod
    def of(cls, category: _Category) -> Generator["_SeatingArrangement"]:
        if "2" in category.class_:
            yield cls.SECOND_CLASS
        if "1" in category.class_:
            yield cls.FIRST_CLASS
        if category.has_couchette == "1":
            yield cls.COUCHETTE
        if category.has_sleeping_rooms == "1":
            yield cls.SLEEPING

    def to_google(self) -> _GoogleSeatingArrangement:
        match self:
            case _SeatingArrangement.SECOND_CLASS:
                return _GoogleSeatingArrangement("0", "2")
            case _SeatingArrangement.FIRST_CLASS:
                return _GoogleSeatingArrangement("0", "1")
            case _SeatingArrangement.COUCHETTE:
                return _GoogleSeatingArrangement("1", "2", "kuszetka")
            case _SeatingArrangement.SLEEPING:
                return _GoogleSeatingArrangement("1", "1", "wagon sypialny")
            case _:
                raise RuntimeError(f"_SeatingArrangement.to_google: unhandled {self}")


class _Amenity(NamedTuple):
    seating: _SeatingArrangement
    ac_availability: GTFSBool
    wifi_availability: GTFSBool

    @classmethod
    def combine(cls, c: _Category, s: _SeatingArrangement) -> Self:
        return cls(s, c.ac_availability, c.wifi_availability)

    @classmethod
    def of(cls, c: _Category) -> Generator[Self]:
        for s in _SeatingArrangement.of(c):
            yield cls.combine(c, s)

    def get_id(self) -> str:
        return f"{self.seating.value}{self.ac_availability}{self.wifi_availability}"

    def to_gtfs(self) -> dict[str, str]:
        seat, class_, class_code = self.seating.to_google()
        return {
            "vehicle_amenity_id": self.get_id(),
            "ac_availability": self.ac_availability,
            "wifi_availability": self.wifi_availability,
            "seat_type": seat,
            "service_class": class_,
            "service_class_code": class_code,
        }


class GenerateVehicleAmenities(Task):
    """Generates vehicle_amenities.txt and vehicle_category_amenities.txt specifically
    for Google Transit. See https://developers.google.com/transit/gtfs/reference#google_transit-supported_extensions_in_static_feeds.

    Those files are included only for compatibility with Google Transit. Extra columns are
    won't be provided (unless there's a very compelling reason for this). Consumers
    should use vehicle_categories.txt directly.

    vehicle_amenities.txt is effectively a cross join of (some) amenity flags over
    seating arrangements.
    """

    def __init__(self) -> None:
        super().__init__()
        self.inserted_amenities = set[str]()
        self.amenity_order = 0
        self.cross_order = 0

    def clear(self) -> None:
        self.inserted_amenities.clear()
        self.amenity_order = 0
        self.cross_order = 0

    def execute(self, r: TaskRuntime) -> None:
        self.clear()
        ignored_ids = self.get_child_categories(r.db)
        categories = self.get_categories(r.db, ignored_ids)
        with r.db.transaction():
            for category in categories:
                self.insert_amenities(r.db, category)

    def get_child_categories(self, db: DBConnection) -> set[str]:
        with db.raw_execute("""
            SELECT json_extract(fields_json, '$.child_id')
            FROM extra_table_rows
            WHERE table_name = 'vehicle_couplings.txt'
        """) as q:
            return {cast(str, i[0]) for i in q}

    def get_categories(self, db: DBConnection, ignored_ids: Container[str] = ()) -> list[_Category]:
        with db.raw_execute("""
            SELECT
                json_extract(fields_json, '$.vehicle_category_id'),
                json_extract(fields_json, '$.carriage_class'),
                json_extract(fields_json, '$.ac_availability'),
                json_extract(fields_json, '$.wifi_availability'),
                json_extract(fields_json, '$.has_couchette'),
                json_extract(fields_json, '$.has_sleeping_rooms')
            FROM extra_table_rows
            WHERE table_name = 'vehicle_categories.txt'
            ORDER BY row_sort_order
        """) as q:
            return [_Category(*row) for row in q if row[0] not in ignored_ids]  # type: ignore

    def insert_amenities(self, db: DBConnection, category: _Category) -> None:
        for amenity in _Amenity.of(category):
            self.insert_amenity(db, category.id, amenity)

    def insert_amenity(self, db: DBConnection, category_id: str, amenity: _Amenity) -> None:
        amenity_id = amenity.get_id()

        if amenity_id not in self.inserted_amenities:
            db.raw_execute(
                "INSERT INTO extra_table_rows (table_name, row_sort_order, fields_json) "
                "VALUES ('vehicle_amenities.txt', ?, ?)",
                (self.amenity_order, json.dumps(amenity.to_gtfs())),
            )
            self.amenity_order += 1
            self.inserted_amenities.add(amenity_id)

        db.raw_execute(
            "INSERT INTO extra_table_rows (table_name, row_sort_order, fields_json) VALUES "
            "('vehicle_category_amenities.txt', ?, json_object('vehicle_category_id', ?,"
            "                                                  'vehicle_amenity_id', ?))",
            (self.cross_order, category_id, amenity_id),
        )
        self.cross_order += 1
