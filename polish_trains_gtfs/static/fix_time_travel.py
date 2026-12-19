# SPDX-FileCopyrightText: 2026 Mikołaj Kuranowski
# SPDX-License-Identifier: MIT

from typing import cast

from impuls import DBConnection, Task, TaskRuntime

DAY = 86_400


class FixTimeTravel(Task):
    """Adjust times of trips which travel backwards in time between stops.

    Note that raw PKP PLK data provides times in local time, so this must be run after
    normalizing times to agency_timezone (after FixEasternEuropeanTime). Also of note is that
    LoadSchedules fixes negative dwell times on the fly, so there's no need to look for this
    kind of error.
    """

    def execute(self, r: TaskRuntime) -> None:
        trip_ids = self.find_candidate_trips(r.db)

        if trip_ids:
            with r.db.transaction():
                for trip_id in trip_ids:
                    self.fix_trip(r.db, trip_id)
        self.logger.info(
            "Fixed time travel on %d trip%s",
            len(trip_ids),
            "" if len(trip_ids) == 1 else "s",
        )

    def find_candidate_trips(self, db: DBConnection) -> list[str]:
        return [
            cast(str, i[0])
            for i in db.raw_execute(
                "SELECT DISTINCT a.trip_id "
                "FROM stop_times a "
                "INNER JOIN stop_times b ON "
                " (a.trip_id = b.trip_id AND a.stop_sequence + 1 = b.stop_sequence) "
                "WHERE b.arrival_time < a.departure_time"
            )
        ]

    def fix_trip(self, db: DBConnection, trip_id: str) -> None:
        updates = list[tuple[int, int, str, int]]()  # arr, dep, trip_id, stop_sequence
        prev_dep = 0

        for row in db.raw_execute(
            "SELECT stop_sequence, arrival_time, departure_time "
            "FROM stop_times "
            "WHERE trip_id = ? "
            "ORDER BY stop_sequence ASC",
            parameters=(trip_id,),
        ):
            seq = cast(int, row[0])
            arr = cast(int, row[1])
            dep = cast(int, row[2])

            while arr < prev_dep:
                arr += DAY

            while dep < arr:
                dep += DAY

            updates.append((arr, dep, trip_id, seq))
            prev_dep = dep

        db.raw_execute_many(
            "UPDATE stop_times SET arrival_time = ?, departure_time = ? "
            "WHERE trip_id = ? AND stop_sequence = ?",
            updates,
        )
