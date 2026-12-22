# SPDX-FileCopyrightText: 2025-2026 Mikołaj Kuranowski
# SPDX-License-Identifier: MIT

from argparse import ArgumentParser, Namespace
from typing import cast

from impuls import App, HTTPResource, LocalResource, Pipeline, PipelineOptions
from impuls.model import Date, Stop
from impuls.tasks import AddEntity, ExecuteSQL, GenerateTripHeadsign, SaveGTFS

from . import external
from .add_train_names import AddTrainNames
from .assign_direction_id import AssignDirectionID
from .curate_routes import CurateRoutes
from .deduplicate_consecutive_times import DeduplicateConsecutiveTimes
from .extract_routes import ExtractRoutes
from .fix_berlin_bus_replacement import FixBerlinBusReplacement
from .fix_time_travel import FixTimeTravel
from .generate_shapes import GenerateBusShapes, GenerateShapes
from .generate_vehicle_amenities import GenerateVehicleAmenities
from .load_bus_stops import LoadBusStops
from .load_schedules import LoadSchedules
from .load_stations import LoadStations
from .remove_unused_entities import RemoveUnusedEntities
from .remove_waypoints import RemoveWaypoints
from .renumber_stop_times import RenumberStopTimes
from .shift_negative_times import ShiftNegativeTimes
from .split_bus_legs import SplitBusLegs
from .util.apikey import get_apikey

GTFS_HEADERS = {
    "agency.txt": (
        "agency_id",
        "agency_name",
        "agency_url",
        "agency_timezone",
        "agency_phone",
        "agency_lang",
    ),
    "attributions.txt": (
        "attribution_id",
        "organization_name",
        "attribution_url",
        "is_producer",
        "is_operator",
        "is_authority",
        "is_data_source",
    ),
    "calendar_dates.txt": ("date", "service_id", "exception_type"),
    "feed_info.txt": (
        "feed_publisher_name",
        "feed_publisher_url",
        "feed_lang",
        "feed_version",
        "feed_start_date",
        "feed_end_date",
    ),
    "routes.txt": (
        "route_id",
        "agency_id",
        "route_short_name",
        "route_long_name",
        "route_type",
        "route_color",
        "route_text_color",
    ),
    "stops.txt": (
        "stop_id",
        "stop_name",
        "platform_code",
        "stop_lat",
        "stop_lon",
        "location_type",
        "parent_station",
        "stop_timezone",
        "wheelchair_boarding",
        "stop_access",
        "country",
        "plk_secondary_id",
        "only_platforms",
    ),
    "stop_times.txt": (
        "trip_id",
        "stop_sequence",
        "stop_id",
        "arrival_time",
        "departure_time",
        "shape_dist_traveled",
        "pickup_type",
        "drop_off_type",
        "platform",
        "track",
        "plk_category_code",
        "plk_sequence",
    ),
    "transfers.txt": ("from_stop_id", "to_stop_id", "from_trip_id", "to_trip_id", "transfer_type"),
    "trips.txt": (
        "trip_id",
        "route_id",
        "service_id",
        "direction_id",
        "shape_id",
        "trip_short_name",
        "trip_headsign",
        "wheelchair_accessible",
        "bikes_allowed",
        "vehicle_category_id",
        "plk_category_code",
        "plk_train_number",
        "plk_train_name",
    ),
    "vehicle_categories.txt": (
        "vehicle_category_id",
        "vehicle_type",
        "carriage_count",
        "carriage_class",
        "wheelchair_boarding",
        "bike_boarding",
        "luggage_boarding",
        "ac_availability",
        "wifi_availability",
        "dining_availability",
        "vending_machine_availability",
        "quiet_zone_availability",
        "child_zone_availability",
        "on_board_ticket_sale_availability",
        "has_couchette",
        "has_sleeping_rooms",
        "mandatory_seat_reservation",
    ),
    "vehicle_couplings.txt": ("parent_id", "child_id", "child_sequence", "child_label"),
    "vehicle_amenities.txt": (
        "vehicle_amenity_id",
        "ac_availability",
        "wifi_availability",
        "seat_type",
        "service_class",
        "service_class_code",
    ),
    "vehicle_category_amenities.txt": ("vehicle_category_id", "vehicle_amenity_id"),
    "shapes.txt": (
        "shape_id",
        "shape_pt_sequence",
        "shape_pt_lat",
        "shape_pt_lon",
        "shape_dist_traveled",
    ),
}


class PolishTrainsGTFS(App):
    def add_arguments(self, parser: ArgumentParser) -> None:
        parser.add_argument("-o", "--output", default="polish_trains.zip", help="output file path")
        parser.add_argument(
            "-d",
            "--start-date",
            type=Date.from_ymd_str,
            default=Date.today(),
            help="start date for the schedules",
        )
        parser.add_argument(
            "-e",
            "--external",
            action="store_true",
            help="load extra data from external, non-plk sources",
        )

    def prepare(self, args: Namespace, options: PipelineOptions) -> Pipeline:
        apikey = get_apikey("PKP_PLK_APIKEY")

        # NOTE: We need to fetch schedules from start_date-1 to properly show night trains.
        start_date = cast(Date, args.start_date).add_days(-1)
        end_date = start_date.add_days(31)

        if args.external:
            external_resources = external.get_resources()
            external_tasks = external.get_tasks()
        else:
            external_resources = {}
            external_tasks = []

        return Pipeline(
            options=options,
            resources={
                **external_resources,
                "schedules.json": HTTPResource.get(
                    "https://pdp-api.plk-sa.pl/api/v1/schedules/shortened",
                    headers={"X-Api-Key": apikey},
                    params={
                        "dateFrom": start_date.isoformat(),
                        "dateTo": end_date.isoformat(),
                        "withCompositions": "true",
                    },
                ),
                "geo.osm": LocalResource("data/geo.osm"),
                "bus_routes.yaml": LocalResource("data/bus_routes.yaml"),
                "directions.yaml": LocalResource("data/directions.yaml"),
                "routes.yaml": LocalResource("data/routes.yaml"),
                "route_extract.yaml": LocalResource("data/route_extract.yaml"),
                "shapes.yaml": LocalResource("data/shapes.yaml"),
            },
            tasks=[
                LoadSchedules(),
                *external_tasks,
                ExecuteSQL(
                    statement="DELETE FROM agencies WHERE agency_id IN ('WKD', 'ODEG')",
                    task_name="DropUnusedAgencies",
                ),
                RemoveUnusedEntities(),
                ShiftNegativeTimes(),
                DeduplicateConsecutiveTimes(),
                ExecuteSQL(
                    statement=(
                        "UPDATE stop_times SET platform = 'BUS' "
                        "WHERE platform = '' AND json_extract(extra_fields_json, '$.plk_category_code') = 'BUS'"
                    ),
                    task_name="FixMissingBusPlatformsFromCategory",
                ),
                ExecuteSQL(
                    statement=(
                        "UPDATE stop_times SET platform = 'BUS' "
                        # where there's no platform at a disembarking-only station
                        "WHERE platform = '' AND json_extract(extra_fields_json, '$.plk_stop_type') = '2' "
                        # and the previous defined platform was "BUS"
                        "AND ("
                        "  SELECT platform FROM stop_times alt"
                        "  WHERE alt.trip_id = stop_times.trip_id"
                        "  AND alt.stop_sequence < stop_times.stop_sequence"
                        "  AND alt.platform != ''"
                        "  ORDER BY alt.stop_sequence DESC LIMIT 1"
                        ") = 'BUS' "
                        # and the next defined platform is "BUS" or does not exist
                        "AND COALESCE(("
                        "  SELECT platform FROM stop_times alt"
                        "  WHERE alt.trip_id = stop_times.trip_id"
                        "  AND alt.stop_sequence > stop_times.stop_sequence"
                        "  AND alt.platform != ''"
                        "  ORDER BY alt.stop_sequence ASC LIMIT 1"
                        "), 'BUS') = 'BUS'"
                    ),
                    task_name="FixMissingBusPlatformsForDisembarkingOnly",
                ),
                AddEntity(
                    entity=Stop("34868", "Warszawa Zachodnia (Peron 9)", 0, 0),
                    task_name="AddWarszawaZachodniaPeron9Stop",
                ),
                ExecuteSQL(
                    statement=(
                        "UPDATE stop_times SET stop_id = '34868' "
                        "WHERE stop_id = '33506' AND platform = '9'"
                    ),
                    task_name="MoveDeparturesToWarszawaZachodniaPeron9",
                ),
                FixBerlinBusReplacement(),
                ExtractRoutes(),
                CurateRoutes(),
                LoadStations(),
                ExecuteSQL(
                    statement=(
                        "UPDATE stop_times SET arrival_time = arrival_time - 3600, "
                        "departure_time = departure_time - 3600 WHERE stop_id IN ("
                        "  SELECT stop_id FROM stops"
                        "  WHERE json_extract(extra_fields_json, '$.country') IN ('LT', 'BY', 'UA')"
                        ")"
                    ),
                    task_name="FixEasternEuropeanTime",
                ),
                FixTimeTravel(),
                AddTrainNames(),
                GenerateTripHeadsign(),
                AssignDirectionID(),
                SplitBusLegs(),
                LoadBusStops(),
                RemoveUnusedEntities(preserve_fallback_stops=True),
                ExecuteSQL(
                    statement=(
                        "UPDATE stops SET extra_fields_json = json_set("
                        "  extra_fields_json,"
                        "  '$.stop_timezone',"
                        "  CASE json_extract(extra_fields_json, '$.country')"
                        "    WHEN 'BY' THEN 'Europe/Minsk'"
                        "    WHEN 'LT' THEN 'Europe/Vilnius'"
                        "    WHEN 'UA' THEN 'Europe/Kyiv'"
                        "    ELSE ''"
                        "  END"
                        ")"
                    ),
                    task_name="SetStopTimezone",
                ),
                GenerateShapes("geo.osm", "shapes.yaml"),
                GenerateBusShapes("geo.osm"),
                RemoveWaypoints(),
                RenumberStopTimes(),
                ExecuteSQL(
                    statement="UPDATE stop_times SET drop_off_type = 1 WHERE stop_sequence = 0",
                    task_name="SetNoDropOffAtFirstStops",
                ),
                ExecuteSQL(
                    statement=(
                        "UPDATE stop_times SET pickup_type = 1 WHERE NOT EXISTS ("
                        "  SELECT 1 FROM stop_times alt"
                        "  WHERE stop_times.trip_id = alt.trip_id"
                        "  AND alt.stop_sequence > stop_times.stop_sequence"
                        ")"
                    ),
                    task_name="SetNoPickupAtLastStops",
                ),
                GenerateVehicleAmenities(),
                SaveGTFS(GTFS_HEADERS, args.output, ensure_order=True),
            ],
        )
