import pytest
from fastapi.testclient import TestClient

from api_datalake.config import Settings
from api_datalake.main import create_app

ROBOTS = "User-agent: *\nDisallow: /\n"


@pytest.mark.parametrize("maintenance", [False, True])
def test_robots_txt_disallows_everything(maintenance):
    app = create_app()
    app.state.settings = Settings(maintenance_mode=maintenance)
    r = TestClient(app).get("/robots.txt")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/plain")
    assert r.text == ROBOTS
