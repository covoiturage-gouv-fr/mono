import json
import unittest
from pathlib import Path

NOTEBOOK = Path(__file__).parent.parent / "distance_duration_anomalycheck.ipynb"


def code_cells():
    cells = json.loads(NOTEBOOK.read_text())["cells"]
    return ["".join(c["source"]) for c in cells if c["cell_type"] == "code"]


def first_cell(predicate):
    return next(i for i, source in enumerate(code_cells()) if predicate(source))


class TestNotebookOrder(unittest.TestCase):

    def test_should_check_osrm_error_rate_before_any_write(self):
        check = first_cell(lambda s: "assert_error_rate(osrm_counts)" in s)
        write = first_cell(lambda s: "sa.update(" in s or ".to_sql(" in s)
        self.assertLess(check, write)


if __name__ == "__main__":
    unittest.main()
