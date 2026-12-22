# SPDX-FileCopyrightText: 2026 Mikołaj Kuranowski
# SPDX-License-Identifier: MIT

from impuls import DBConnection, TaskRuntime
from impuls.tasks import RemoveUnusedEntities as BaseRemoveUnusedEntities


class RemoveUnusedEntities(BaseRemoveUnusedEntities):
    def __init__(self, preserve_fallback_stops: bool = False) -> None:
        super().__init__()
        self.preserve_fallback_stops = preserve_fallback_stops

    def execute(self, r: TaskRuntime) -> None:
        super().execute(r)
        self.drop_unused_vehicle_categories(r.db)

    def drop_stops_without_stop_times(self, db: DBConnection) -> None:
        if self.preserve_fallback_stops:
            r = db.raw_execute(
                "DELETE FROM stops WHERE location_type = 0 AND stop_id NOT LIKE '%FALLBACK%' AND "
                "NOT EXISTS (SELECT 1 FROM stop_times WHERE stop_times.stop_id = stops.stop_id)"
            )
            self.logger.info("Dropped %d non-fallback stops without stop times", r.rowcount)
        else:
            return super().drop_stops_without_stop_times(db)

    def drop_unused_vehicle_categories(self, db: DBConnection) -> None:
        r = db.raw_execute("""
            WITH used_parent_categories AS (
                SELECT json_extract(extra_fields_json, '$.vehicle_category_id')
                FROM trips
                WHERE json_extract(extra_fields_json, '$.vehicle_category_id') != ''
            ), used_child_categories AS (
                SELECT json_extract(fields_json, '$.child_id')
                FROM extra_table_rows
                WHERE table_name = 'vehicle_couplings.txt'
                AND json_extract(fields_json, '$.parent_id') IN used_parent_categories
            ), unused_categories AS (
                SELECT json_extract(fields_json, '$.vehicle_category_id')
                FROM extra_table_rows
                WHERE table_name = 'vehicle_categories.txt'
                AND json_extract(fields_json, '$.vehicle_category_id') NOT IN used_parent_categories
                AND json_extract(fields_json, '$.vehicle_category_id') NOT IN used_child_categories
            ) DELETE FROM extra_table_rows
            WHERE (table_name = 'vehicle_categories.txt'
                AND json_extract(fields_json, '$.vehicle_category_id') IN unused_categories)
            OR (table_name = 'vehicle_couplings.txt'
                AND json_extract(fields_json, '$.parent_id') IN unused_categories)
            OR (table_name = 'vehicle_couplings.txt'
                AND json_extract(fields_json, '$.child_id') IN unused_categories)
        """)
        self.logger.info("Dropped %d unused vehicle categories and couplings", r.rowcount)
