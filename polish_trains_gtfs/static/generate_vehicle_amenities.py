# SPDX-FileCopyrightText: 2026 Mikołaj Kuranowski
# SPDX-License-Identifier: MIT

from collections.abc import Container, Generator
from enum import Enum
from typing import Literal, NamedTuple, cast

from impuls import DBConnection, Task, TaskRuntime


class _Category(NamedTuple):
    id: str
    class_: str
    ac_availability: str
    wifi_availability: str
    has_couchette: str
    has_sleeping_rooms: str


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
        self.order = 0

    def clear(self) -> None:
        self.order = 0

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
        """) as q:
            return [_Category(*row) for row in q if row[0] not in ignored_ids]  # type: ignore

    def insert_amenities(self, db: DBConnection, category: _Category) -> None:
        for seating in _SeatingArrangement.of(category):
            self.insert_amenity(db, category, seating)

    def insert_amenity(
        self,
        db: DBConnection,
        category: _Category,
        seating: _SeatingArrangement,
    ) -> None:
        id = f"{category.id}_{seating.value}"
        db.raw_execute(
            "INSERT INTO extra_table_rows (table_name, row_sort_order, fields_json) VALUES "
            "('vehicle_amenities.txt', ?, json_object("
            "  'vehicle_amenity_id', ?,"
            "  'ac_availability', ?,"
            "  'wifi_availability', ?,"
            "  'seat_type', ?,"
            "  'service_class', ?,"
            "  'service_class_code', ?))",
            (
                self.order,
                id,
                category.ac_availability,
                category.wifi_availability,
                *seating.to_google(),
            ),
        )
        db.raw_execute(
            "INSERT INTO extra_table_rows (table_name, row_sort_order, fields_json) VALUES "
            "('vehicle_category_amenities.txt', ?, json_object('vehicle_category_id', ?,"
            "                                                  'vehicle_amenity_id', ?))",
            (self.order, category.id, id),
        )
        self.order += 1
