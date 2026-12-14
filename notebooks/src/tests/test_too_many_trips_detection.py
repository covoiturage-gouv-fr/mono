import json
import os
import re
import sys
import unittest
import warnings
from pathlib import Path
from unittest import mock

import pandas as pd

SRC = Path(__file__).parent.parent
sys.path.insert(0, str(SRC))

from tests.test_notebooks_empty_frame import COLUMNS, ENV

NOTEBOOK = "interoperators_too_many_trips_per_day"


def empty_frame():
    return pd.DataFrame({c: pd.Series(dtype=object) for c in COLUMNS})


def run(frame, env=None):
    """Execute the notebook with a stubbed DB. Return (queries, frames written by to_sql)."""
    cells = json.loads((SRC / f"{NOTEBOOK}.ipynb").read_text())["cells"]
    queries, written = [], []
    namespace = {"__name__": "__main__"}

    def read_sql_query(query, *args, **kwargs):
        queries.append(str(query))
        return frame

    def to_sql(df, *args, **kwargs):
        written.append(df)

    with mock.patch.dict(os.environ, {**ENV, **(env or {})}), \
            mock.patch("sqlalchemy.create_engine"), \
            mock.patch("pandas.read_sql_query", side_effect=read_sql_query), \
            mock.patch.object(pd.DataFrame, "to_sql", autospec=True, side_effect=to_sql):
        try:
            for cell in cells:
                if cell["cell_type"] == "code":
                    exec("".join(cell["source"]), namespace)
        except SystemExit:
            pass
    return queries, written


def trips(identity_key, starts, operators):
    rows = [
        {**dict.fromkeys(COLUMNS), "_id": i, "identity_key": identity_key,
         "operator_trip_id": f"t{i}", "operator_id": operators[i % len(operators)],
         "start_datetime": pd.Timestamp(start, tz="UTC")}
        for i, start in enumerate(starts, start=1)
    ]
    frame = pd.DataFrame(rows, columns=COLUMNS)
    frame["start_datetime"] = pd.to_datetime(frame["start_datetime"], utc=True)
    return frame


def output_columns(branch):
    select = re.search(r"SELECT(.*?)\bFROM\b", branch, re.S | re.I).group(1)
    items, depth, current = [], 0, ""
    for char in select:
        depth += char == "("
        depth -= char == ")"
        if char == "," and depth == 0:
            items.append(current)
            current = ""
        else:
            current += char
    items.append(current)
    return [re.split(r"\bAS\s+|\.", i.strip(), flags=re.I)[-1].split()[-1].upper() for i in items]


class TestUnionColumnOrder(unittest.TestCase):

    def test_both_branches_select_the_same_columns_in_the_same_order(self):
        queries, _ = run(empty_frame())
        driver, passenger = re.split(r"UNION ALL", queries[0], flags=re.I)
        self.assertEqual(output_columns(driver), output_columns(passenger))


class TestParameters(unittest.TestCase):

    def test_window_is_one_day_whatever_the_shared_secret_says(self):
        queries, _ = run(empty_frame(), {"DELAY": "12", "FRAME": "6"})
        self.assertNotIn("'12 hours'", queries[0])
        self.assertNotIn("'6 hours'", queries[0])
        self.assertIn("NOW() - '24 hours'::interval - '24 hours'::interval", queries[0])


class TestDetection(unittest.TestCase):

    def test_trips_beyond_the_fourth_across_operators_are_flagged(self):
        frame = trips("p", [f"2026-12-01 1{h}:00" for h in range(6)], [1, 2])
        _, written = run(frame)
        self.assertEqual(written[0]["carpool_id"].tolist(), [5, 6])

    def test_day_is_bucketed_in_paris_time(self):
        # 23:30 and 00:30 UTC are the same Paris day (2 Dec) in winter
        starts = ["2026-12-01 23:30"] * 3 + ["2026-12-02 00:30"] * 3
        _, written = run(trips("p", starts, [1, 2]))
        self.assertEqual(len(written), 1)
        self.assertEqual(written[0]["carpool_id"].tolist(), [5, 6])

    def test_groupby_apply_raises_no_deprecation_warning(self):
        frame = trips("p", [f"2026-12-01 1{h}:00" for h in range(6)], [1, 2])
        with warnings.catch_warnings():
            warnings.simplefilter("error", DeprecationWarning)
            run(frame)


if __name__ == "__main__":
    unittest.main()
