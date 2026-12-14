import json
import os
import sys
import unittest
from pathlib import Path
from unittest import mock

import pandas as pd

SRC = Path(__file__).parent.parent
sys.path.insert(0, str(SRC))

COLUMNS = [
    "_id", "phone_trunc", "identity_key", "operator_user_id", "operator_trip_id",
    "operator_journey_id", "start_datetime", "end_datetime", "datetime", "duration",
    "operator_id", "is_driver", "other_phone_trunc", "other_identity_key",
    "other_operator_user_id", "start_wkt", "end_wkt", "start_position",
    "operator_class", "distance", "start_x", "start_y", "end_x", "end_y",
]
ENV = {
    "UPDATE_CARPOOL_STATUS": "false",
    "PG_CONNECTION_STRING": "postgresql://u:p@localhost/db",
    "DELAY": "24",
    "FRAME": "24",
    "OSRM_URL": "http://osrm.invalid",
}


def empty_frame():
    # read_sql_query types every column as object on an empty result
    return pd.DataFrame({c: pd.Series(dtype=object) for c in COLUMNS})


def run_notebook(name, frame):
    """Execute every code cell with a stubbed DB. Return (exit code or None, to_sql calls)."""
    cells = json.loads((SRC / f"{name}.ipynb").read_text())["cells"]
    namespace = {"__name__": "__main__"}
    exit_code = None
    with mock.patch.dict(os.environ, ENV), \
            mock.patch("sqlalchemy.create_engine"), \
            mock.patch("pandas.read_sql_query", return_value=frame), \
            mock.patch.object(pd.DataFrame, "to_sql") as to_sql:
        try:
            for cell in cells:
                if cell["cell_type"] == "code":
                    exec("".join(cell["source"]), namespace)
        except SystemExit as e:
            exit_code = e.code
    return exit_code, to_sql.call_count


class TestTooManyTripsEmptyFrame(unittest.TestCase):

    def test_too_many_trips_should_exit_on_empty_frame(self):
        self.assertEqual(run_notebook("interoperators_too_many_trips_per_day", empty_frame()), (0, 0))


class TestTooManyTripsWithoutTarget(unittest.TestCase):

    def test_should_exit_when_no_identity_exceeds_the_threshold(self):
        frame = empty_frame()
        frame.loc[0] = {
            "_id": 1, "identity_key": "a", "operator_trip_id": "t1", "operator_id": 1,
            "start_datetime": pd.Timestamp("2026-12-01 10:00", tz="UTC"),
        }
        frame["start_datetime"] = pd.to_datetime(frame["start_datetime"], utc=True)
        self.assertEqual(run_notebook("interoperators_too_many_trips_per_day", frame), (0, 0))


class TestEmptyFrameAlreadySafe(unittest.TestCase):
    """No early exit: these run to the end on an empty frame (pending cleanup, no-op writes)."""

    def assert_runs_to_the_end(self, name):
        exit_code, _ = run_notebook(name, empty_frame())
        self.assertIsNone(exit_code)

    def test_overlap_trip(self):
        self.assert_runs_to_the_end("interoperators_overlap_trip")

    def test_too_close_trip(self):
        self.assert_runs_to_the_end("interoperators_too_close_trip")

    def test_distance_duration(self):
        self.assert_runs_to_the_end("distance_duration_anomalycheck")

    def test_temporal_overlap(self):
        self.assert_runs_to_the_end("temporal_overlap_anomalycheck")


if __name__ == "__main__":
    unittest.main()
